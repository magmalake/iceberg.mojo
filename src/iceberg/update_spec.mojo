"""Partition spec evolution: add, remove and rename partition fields.

    var u = UpdateSpec()
    u.add_field("ts", "day")                   # named ts_day
    u.add_field("id", "bucket[16]", "shard")   # named shard
    u.remove_field("region")
    u.rename_field("ts_day", "day")
    _ = table.update_spec(u)                   # a filesystem table
    _ = rest.update_spec("db", "orders", u)    # or through a catalog

The shape is `UpdateSchema`'s, and the semantics are Java's
`BaseUpdatePartitionSpec`: the changes are recorded now and applied to the
table's default spec when the commit is prepared, so a commit that loses a
race re-applies them to whatever spec won.

* A new partition field's id comes from `last-partition-id`, which moves up;
  ids are never reused for another field. On format v2 and later, adding a
  field some earlier spec already had — same source column, same transform —
  brings back that field's id (Java's `recycleOrCreatePartitionField`).
* A removed field is dropped on v2 and later. On v1, whose readers number
  partition fields by position, it stays in place as a `void` transform.
* The result is a **new** spec under the next free `spec-id`, made the
  default. A result compatible with a spec the table already has (same
  source, transform and name, field by field) makes that one the default
  again instead; a result compatible with the default commits nothing.
* Through a REST catalog the request carries `assert-table-uuid`,
  `assert-last-assigned-partition-id` and `assert-default-spec-id`, and the
  updates are `add-spec` then `set-default-spec` with `-1`.

Refused, as Java refuses them: a field with the same source and transform as
one in the spec (or one this update already adds); two time transforms of one
column added in one update; a partition name used twice, or one that names a
schema column other than an identity (or void) field's own source; removing
or renaming a field the spec does not have, one this update adds, or one it
already renames (or removes); a transform the source type cannot take; a
source that is not a primitive reachable through structs alone; and any
change to a spec holding a transform this build does not know.

Nothing here rewrites a data file. Files keep the spec they were written with;
reads and deletes already work per manifest spec.

**Where PyIceberg differs** (0.11.1), this follows Java: PyIceberg brings an
old field id back only on v2, not v3; and removing a field and adding the
same source and transform back in one update cancels the removal here, where
PyIceberg moves the field to the end.
"""

from std.collections import Dict

from .json import json_quote
from .metadata import MetadataLogEntry, TableMetadata
from .schema import Schema
from .transforms import (
    PartitionField,
    PartitionSpec,
    Transform,
    T_BUCKET,
    T_DAY,
    T_HOUR,
    T_IDENTITY,
    T_MONTH,
    T_TRUNCATE,
    T_UNKNOWN,
    T_VOID,
    T_YEAR,
    parse_transform,
)
from .types import (
    TK_PRIMITIVE,
    P_BINARY,
    P_DATE,
    P_DECIMAL,
    P_FIXED,
    P_GEOGRAPHY,
    P_GEOMETRY,
    P_INT,
    P_LONG,
    P_STRING,
    P_TIME,
    P_TIMESTAMP,
    P_TIMESTAMP_NS,
    P_TIMESTAMPTZ,
    P_TIMESTAMPTZ_NS,
    P_UNKNOWN,
    P_UUID,
    P_VARIANT,
)
from .util import now_ms


comptime _ADD = 0
comptime _REMOVE = 1
comptime _RENAME = 2


@fieldwise_init
struct _SpecOp(Copyable, Movable):
    var kind: Int
    var target: String
    """An add's source column (dotted); the field removed or renamed."""
    var transform: String
    """An add's transform, as Iceberg spells it."""
    var name: String
    """An add's partition field name ("" to generate one, as Java does), or a
    rename's new name."""


struct UpdateSpec(Copyable, Defaultable, Movable):
    """Partition spec changes, recorded now and applied at commit time."""

    var ops: List[_SpecOp]

    def __init__(out self):
        self.ops = []

    def is_empty(self) -> Bool:
        return len(self.ops) == 0

    def add_field(
        mut self,
        source: String,
        transform: String = String("identity"),
        name: String = String(""),
    ) raises:
        """Partition by `transform` of column `source` (`ts`, `addr.city`).

        `transform` is any the writer applies: `identity`, `bucket[N]`,
        `truncate[W]`, `year`, `month`, `day`, `hour` or `void`. Without a
        `name` the field is named the way Java and PyIceberg name it:
        `ts_day`, `id_bucket_16`, `name_trunc_4`, the column itself for
        `identity`.
        """
        var t = parse_transform(String(transform.strip()))
        if t.kind == T_UNKNOWN:
            raise Error(
                "iceberg: unknown partition transform '" + transform + "'"
            )
        self.ops.append(_SpecOp(_ADD, source, _canonical(t), name))

    def remove_field(mut self, name: String):
        """Stop partitioning by the field called `name`. Files already
        written keep their partition values."""
        self.ops.append(_SpecOp(_REMOVE, name, String(""), String("")))

    def rename_field(mut self, name: String, new_name: String) raises:
        """Rename a partition field. Its id, and so every file, is
        unaffected."""
        if new_name == "":
            raise Error("iceberg: a partition field name cannot be empty")
        self.ops.append(_SpecOp(_RENAME, name, String(""), new_name))

    def apply(
        self, metadata: TableMetadata
    ) raises -> Tuple[PartitionSpec, Int]:
        """The changes applied to `metadata`'s default spec: the new spec
        (carrying the default spec's id) and the new `last-partition-id`."""
        var state = _Builder(metadata)
        for k in range(len(self.ops)):
            ref op = self.ops[k]
            if op.kind == _ADD:
                state.add(metadata, op.target, op.transform, op.name)
            elif op.kind == _REMOVE:
                state.remove(op.target)
            else:
                state.rename(op.target, op.name)
        return (state.build(metadata), state.last_id)


@fieldwise_init
struct SpecCommit(Copyable, Movable):
    """What committing an `UpdateSpec` would do to one table metadata."""

    var metadata: TableMetadata
    """The table metadata after the change. Not persisted."""
    var spec: PartitionSpec
    """The new default spec."""
    var added: Bool
    """A new spec was appended to `partition-specs` (else an existing one is
    the default again)."""
    var changed: Bool
    """False when the changes leave the default spec as it was; there is
    then nothing to commit."""


def prepare_spec_update(
    metadata: TableMetadata, update: UpdateSpec
) raises -> SpecCommit:
    """Apply `update` to `metadata`'s default spec and build the metadata a
    commit would write. Nothing is persisted: the caller commits it."""
    var current = metadata.spec()
    var applied = update.apply(metadata)
    var spec = applied[0].copy()
    if _compatible(spec, current):
        return SpecCommit(metadata.copy(), current^, False, False)

    # Java's `reuseOrCreateNewSpecId`: the first compatible spec, else one
    # past the highest id.
    var id = 0
    var added = True
    for k in range(len(metadata.partition_specs)):
        ref other = metadata.partition_specs[k]
        if _compatible(spec, other):
            id = other.spec_id
            added = False
            spec = other.copy()
            break
        if id <= other.spec_id:
            id = other.spec_id + 1
    spec.spec_id = id

    var out = metadata.copy()
    if added:
        out.partition_specs.append(spec.copy())
        out.last_partition_id = max(applied[1], metadata.last_partition_id)
    out.default_spec_id = id
    out.last_updated_ms = now_ms()
    if metadata.metadata_file_location != "":
        out.metadata_log.append(
            MetadataLogEntry(
                metadata.last_updated_ms, metadata.metadata_file_location
            )
        )
    return SpecCommit(out^, spec^, added, True)


def spec_update_body(
    namespace: String,
    table: String,
    current: TableMetadata,
    commit: SpecCommit,
) raises -> String:
    """The REST `CommitTableRequest` for a partition spec change.

    The requirements are Java's and PyIceberg's: the table is the one we
    read, no partition field id has been handed out since, and the default
    spec is still the one the changes were applied to — so a concurrent spec
    change is a 409, not two fields with the same id.
    """
    var out = String('{"identifier":{"namespace":[')
    var parts = namespace.split(".")
    for k in range(len(parts)):
        if k > 0:
            out += ","
        out += json_quote(String(parts[k]))
    out += '],"name":' + json_quote(table) + "}"
    out += ',"requirements":['
    out += (
        '{"type":"assert-table-uuid","uuid":'
        + json_quote(current.table_uuid)
        + "}"
    )
    out += (
        ',{"type":"assert-last-assigned-partition-id",'
        + '"last-assigned-partition-id":'
        + String(current.last_partition_id)
        + "}"
    )
    out += (
        ',{"type":"assert-default-spec-id","default-spec-id":'
        + String(current.default_spec_id)
        + "}"
    )
    out += '],"updates":['
    if commit.added:
        out += '{"action":"add-spec","spec":' + commit.spec.to_json() + "},"
        # -1 is "the spec this request just added", as for schemas.
        out += '{"action":"set-default-spec","spec-id":-1}'
    else:
        out += (
            '{"action":"set-default-spec","spec-id":'
            + String(commit.spec.spec_id)
            + "}"
        )
    out += "]}"
    return out^


# ── applying the changes ───────────────────────────────────────────────────


def _canonical(t: Transform) -> String:
    """The transform's spelling, the same however it was written."""
    if t.kind == T_BUCKET:
        return "bucket[" + String(t.param) + "]"
    if t.kind == T_TRUNCATE:
        return "truncate[" + String(t.param) + "]"
    return t.raw


def _key(source_id: Int, t: Transform) -> String:
    return String(source_id) + ":" + _canonical(t)


def _describe(f: PartitionField) -> String:
    return (
        f.name + "=" + _canonical(f.transform) + "(" + String(f.source_id) + ")"
    )


def _is_time(t: Transform) -> Bool:
    return t.is_time()


def _compatible(a: PartitionSpec, b: PartitionSpec) -> Bool:
    """Java's `PartitionSpec.compatibleWith`: field by field, the same source,
    transform and name. Field ids are not compared."""
    if len(a.fields) != len(b.fields):
        return False
    for k in range(len(a.fields)):
        ref x = a.fields[k]
        ref y = b.fields[k]
        if (
            x.source_id != y.source_id
            or x.name != y.name
            or _canonical(x.transform) != _canonical(y.transform)
        ):
            return False
    return True


def _contains(ids: List[Int], id: Int) -> Bool:
    for k in range(len(ids)):
        if ids[k] == id:
            return True
    return False


def _can_transform(t: Transform, prim: UInt8) -> Bool:
    """Which source types each transform takes, as in Java and PyIceberg."""
    if t.kind == T_VOID:
        return True
    if t.kind == T_IDENTITY:
        return (
            prim != P_UNKNOWN
            and prim != P_VARIANT
            and prim != P_GEOMETRY
            and prim != P_GEOGRAPHY
        )
    if t.kind == T_BUCKET:
        return (
            prim == P_INT
            or prim == P_LONG
            or prim == P_DECIMAL
            or prim == P_DATE
            or prim == P_TIME
            or prim == P_TIMESTAMP
            or prim == P_TIMESTAMPTZ
            or prim == P_TIMESTAMP_NS
            or prim == P_TIMESTAMPTZ_NS
            or prim == P_STRING
            or prim == P_UUID
            or prim == P_FIXED
            or prim == P_BINARY
        )
    if t.kind == T_TRUNCATE:
        return (
            prim == P_INT
            or prim == P_LONG
            or prim == P_DECIMAL
            or prim == P_STRING
            or prim == P_BINARY
        )
    var stamp = (
        prim == P_TIMESTAMP
        or prim == P_TIMESTAMPTZ
        or prim == P_TIMESTAMP_NS
        or prim == P_TIMESTAMPTZ_NS
    )
    if t.kind == T_HOUR:
        return stamp
    return stamp or prim == P_DATE


def _default_name(source: String, t: Transform) -> String:
    """Java's and PyIceberg's `PartitionNameGenerator`."""
    if t.kind == T_IDENTITY:
        return source
    if t.kind == T_BUCKET:
        return source + "_bucket_" + String(t.param)
    if t.kind == T_TRUNCATE:
        return source + "_trunc_" + String(t.param)
    if t.kind == T_YEAR:
        return source + "_year"
    if t.kind == T_MONTH:
        return source + "_month"
    if t.kind == T_DAY:
        return source + "_day"
    if t.kind == T_HOUR:
        return source + "_hour"
    return source + "_null"


def _exact_index(s: Schema, path: String) -> Int:
    for k in range(len(s.flat)):
        if s.flat[k].name == path:
            return k
    return -1


struct _Builder(Movable):
    """Java's `BaseUpdatePartitionSpec` state, built up one change at a
    time against the default spec."""

    var base: PartitionSpec
    var format_version: Int
    var last_id: Int
    var deletes: List[Int]
    """Field ids of the default spec this update removes."""
    var renames: Dict[String, String]
    var adds: List[PartitionField]
    var added_time_sources: List[Int]
    """Source ids a time transform was added for: Java refuses a second."""

    def __init__(out self, metadata: TableMetadata) raises:
        self.base = metadata.spec()
        self.format_version = metadata.format_version
        self.last_id = metadata.last_partition_id
        self.deletes = []
        self.renames = Dict[String, String]()
        self.adds = []
        self.added_time_sources = []
        for k in range(len(self.base.fields)):
            if self.base.fields[k].transform.kind == T_UNKNOWN:
                raise Error(
                    "iceberg: cannot update a partition spec with an unknown"
                    " transform: "
                    + _describe(self.base.fields[k])
                )

    def _named(self, name: String) -> Int:
        """Position in the default spec of the field called `name`, or -1."""
        for k in range(len(self.base.fields)):
            if self.base.fields[k].name == name:
                return k
        return -1

    def _with_key(self, key: String) -> Int:
        for k in range(len(self.base.fields)):
            ref f = self.base.fields[k]
            if _key(f.source_id, f.transform) == key:
                return k
        return -1

    def _added_named(self, name: String) -> Int:
        for k in range(len(self.adds)):
            if self.adds[k].name == name:
                return k
        return -1

    def _added_with_key(self, key: String) -> Int:
        for k in range(len(self.adds)):
            if _key(self.adds[k].source_id, self.adds[k].transform) == key:
                return k
        return -1

    def add(
        mut self,
        metadata: TableMetadata,
        source: String,
        transform: String,
        name: String,
    ) raises:
        if name != "" and self._added_named(name) >= 0:
            raise Error(
                "iceberg: cannot add duplicate partition field: "
                + _describe(self.adds[self._added_named(name)])
            )
        var schema = metadata.schema()
        var at = _exact_index(schema, source)
        if at < 0:
            raise Error(
                "iceberg: cannot find source column '"
                + source
                + "' to partition by"
            )
        var source_id = schema.flat[at].id
        ref node = schema.store.nodes[schema.flat[at].type]
        if node.kind != TK_PRIMITIVE or node.prim == P_VARIANT:
            raise Error(
                "iceberg: cannot partition by '"
                + source
                + "': a "
                + schema.store.type_name(schema.flat[at].type)
                + " is not a primitive"
            )
        if not schema.in_struct_only(source_id):
            raise Error(
                "iceberg: cannot partition by '"
                + source
                + "': it is inside a list or a map"
            )
        var t = parse_transform(transform)
        if (t.kind == T_BUCKET or t.kind == T_TRUNCATE) and t.param <= 0:
            raise Error(
                "iceberg: invalid partition transform '" + transform + "'"
            )
        if not _can_transform(t, node.prim):
            raise Error(
                "iceberg: "
                + transform
                + " cannot transform "
                + schema.store.type_name(schema.flat[at].type)
                + " values from '"
                + source
                + "'"
            )
        var key = _key(source_id, t)

        var existing = self._with_key(key)
        if existing >= 0 and _contains(
            self.deletes, self.base.fields[existing].field_id
        ):
            # Removed earlier in this update and added back: the removal is
            # undone and the field keeps its place (Java's
            # `rewriteDeleteAndAddField`).
            for k in range(len(self.deletes)):
                if self.deletes[k] == self.base.fields[existing].field_id:
                    _ = self.deletes.pop(k)
                    break
            var had = self.base.fields[existing].name
            if name != "" and name != had:
                self.rename(had, name)
            return
        if existing >= 0:
            raise Error(
                "iceberg: cannot add duplicate partition field "
                + transform
                + "("
                + source
                + "), conflicts with "
                + _describe(self.base.fields[existing])
            )
        var added = self._added_with_key(key)
        if added >= 0:
            raise Error(
                "iceberg: cannot add duplicate partition field "
                + transform
                + "("
                + source
                + "), already added: "
                + _describe(self.adds[added])
            )

        var field = self._recycle_or_create(metadata, source_id, t, name)
        if field.name == "":
            field.name = _default_name(source, t)

        if _is_time(t):
            for k in range(len(self.adds)):
                ref other = self.adds[k]
                if other.source_id == source_id and _is_time(other.transform):
                    raise Error(
                        "iceberg: cannot add redundant partition field: "
                        + _describe(field)
                        + " conflicts with "
                        + _describe(other)
                    )

        var same_name = self._named(field.name)
        if same_name >= 0:
            var clash = self.base.fields[same_name].copy()
            var aside = clash.name + "_" + String(clash.field_id)
            if not _contains(self.deletes, clash.field_id):
                if clash.transform.kind == T_VOID:
                    # v1: the void left by an earlier removal steps aside.
                    self.rename(clash.name, aside)
                else:
                    raise Error(
                        "iceberg: cannot add duplicate partition field name: "
                        + field.name
                    )
            else:
                self.renames[clash.name] = aside
        self.adds.append(field^)

    def _recycle_or_create(
        mut self,
        metadata: TableMetadata,
        source_id: Int,
        t: Transform,
        name: String,
    ) -> PartitionField:
        """A field some earlier spec had with this source and transform (and
        this name, when one is given) comes back with its id, on v2+; else a
        fresh id past `last-partition-id`."""
        if self.format_version >= 2:
            var want = _canonical(t)
            for s in range(len(metadata.partition_specs)):
                ref fields = metadata.partition_specs[s].fields
                for k in range(len(fields)):
                    ref f = fields[k]
                    if (
                        f.source_id == source_id
                        and _canonical(f.transform) == want
                        and (name == "" or f.name == name)
                    ):
                        return PartitionField.single(
                            source_id, f.field_id, f.name, t.copy()
                        )
        self.last_id += 1
        return PartitionField.single(source_id, self.last_id, name, t.copy())

    def remove(mut self, name: String) raises:
        if self._added_named(name) >= 0:
            raise Error(
                "iceberg: cannot delete newly added partition field: " + name
            )
        if name in self.renames:
            raise Error(
                "iceberg: cannot rename and delete partition field: " + name
            )
        var at = self._named(name)
        if at < 0:
            raise Error(
                "iceberg: cannot find partition field to remove: " + name
            )
        self.deletes.append(self.base.fields[at].field_id)

    def rename(mut self, name: String, new_name: String) raises:
        var clash = self._named(new_name)
        if clash >= 0 and self.base.fields[clash].transform.kind == T_VOID:
            self.rename(
                name, name + "_" + String(self.base.fields[clash].field_id)
            )
            return
        if self._added_named(name) >= 0:
            raise Error(
                "iceberg: cannot rename newly added partition field: " + name
            )
        var at = self._named(name)
        if at < 0:
            raise Error(
                "iceberg: cannot find partition field to rename: " + name
            )
        if _contains(self.deletes, self.base.fields[at].field_id):
            raise Error(
                "iceberg: cannot delete and rename partition field: " + name
            )
        self.renames[name] = new_name

    def build(self, metadata: TableMetadata) raises -> PartitionSpec:
        """Java's `apply`: the default spec's fields less the removed ones
        (`void` in their place on v1), renamed, then the added ones; every
        name checked as `PartitionSpec.Builder` checks it."""
        var fields = List[PartitionField]()
        for k in range(len(self.base.fields)):
            var f = self.base.fields[k].copy()
            var removed = _contains(self.deletes, f.field_id)
            if removed and self.format_version > 1:
                continue
            if f.name in self.renames:
                f.name = self.renames[f.name]
            if removed:
                f.transform = Transform.void()
            fields.append(f^)
        for k in range(len(self.adds)):
            fields.append(self.adds[k].copy())

        var schema = metadata.schema()
        var seen = List[String]()
        for k in range(len(fields)):
            ref f = fields[k]
            if f.name == "":
                raise Error("iceberg: cannot use an empty partition name")
            for j in range(len(seen)):
                if seen[j] == f.name:
                    raise Error(
                        "iceberg: cannot use partition name more than once: "
                        + f.name
                    )
            seen.append(f.name)
            var column = _exact_index(schema, f.name)
            if column < 0:
                continue
            var same_source = schema.flat[column].id == f.source_id
            var kind = f.transform.kind
            if kind == T_IDENTITY or kind == T_VOID:
                if not same_source:
                    raise Error(
                        "iceberg: cannot create identity partition sourced"
                        " from a different field in the schema: "
                        + f.name
                    )
            else:
                raise Error(
                    "iceberg: cannot create partition from name that exists"
                    " in schema: "
                    + f.name
                )
        return PartitionSpec(self.base.spec_id, fields^)
