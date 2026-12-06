"""Schema evolution: add, rename, widen, delete and move columns, make them
optional, and set their defaults.

    var u = UpdateSchema()
    u.add_column("note", "string")
    u.add_column("qty", "int", required=True, default=Datum.int_(1))  # v3
    u.set_column_default("note", Datum.string_("n/a"))                # v3
    u.add_nested_column("addr", "zip", "int")
    u.rename_column("amount", "total")
    u.make_column_optional("region")
    u.update_column_type("qty", "long")
    u.delete_column("legacy")
    u.move_after("note", "id")
    _ = table.update_schema(u)                 # a filesystem table
    _ = rest.update_schema("db", "orders", u)  # or through a catalog

The shape is Java's and PyIceberg's `UpdateSchema`: a list of changes that
is applied to the table's current schema when the commit is prepared, so a
commit that loses a race re-applies the same changes to whatever schema won.
What it produces is what the spec asks for:

* every new field — the column itself, then the fields, elements, keys and
  values inside its type — gets a fresh id above the table's
  `last-column-id`, which moves up to the highest id handed out;
* the result is a **new** schema with the next free `schema-id`, appended to
  `schemas`, and `current-schema-id` points at it. A result equal to a
  schema the table already has reuses that schema's id instead, as Java does;
  a result equal to the current schema commits nothing at all;
* through a REST catalog the request carries `assert-table-uuid`,
  `assert-current-schema-id` and `assert-last-assigned-field-id`, and the
  updates are `add-schema` then `set-current-schema` with `-1` ("the schema
  just added").

Nothing here rewrites a data file. A file written before a column existed has
no column with that id, and the reader's projection by field id already
produces its `initial-default` for it, else null; a widened column is read at
the file's width and cast.
A deleted column is simply not projected any more, and a moved one is
projected in its new place: field ids never change, and a deleted column's id
is never handed out again (`last-column-id` does not go down).

**Only compatible changes.** An added column is optional unless it has a
default: rows already in the table have no value for it, so a required column
needs one. A default (format v3 only) sets both the column's `initial-default`
— what rows written before it existed read — and its `write-default` — what an
append writes when a batch leaves the column out. `set_column_default` changes
the `write-default` alone: the `initial-default` never changes once set.
Defaults are primitive values, stored in the spec's JSON single-value form; a
struct, list or map default is refused, as are defaults for `unknown`,
`variant`, `geometry` and `geography`, which the spec says must be null.
Type changes are the spec's promotions only: `int`→`long`, `float`→`double`,
and `decimal(P, S)`→`decimal(P', S)` with `P' > P`. Columns
`union_by_name` refuses any type difference rather than promoting, so a
caller handing it a schema always learns about a type change instead of
having it applied.

**Deletes and moves refuse what Java and PyIceberg refuse:** a field that is
not there; a column that this same update renames, widens, makes optional or
adds to (or one it adds); a change to a column after the update deleted it; an
identifier field; a list element or a map key or value; a column the current
partition spec or sort order uses (checked when the commit is prepared); and
a move relative to a field of another struct, or to the field itself.
"""

from .json import format_double, json_quote, parse_json
from .schema import Schema, _copy_type
from .metadata import MetadataLogEntry, TableMetadata
from .transforms import T_VOID
from .types import (
    NestedField,
    TypeStore,
    TK_LIST,
    TK_MAP,
    TK_PRIMITIVE,
    TK_STRUCT,
    P_BINARY,
    P_BOOLEAN,
    P_DECIMAL,
    P_DOUBLE,
    P_FIXED,
    P_FLOAT,
    P_INT,
    P_LONG,
    P_STRING,
    P_TIME,
    P_UNRECOGNIZED,
    P_UUID,
    is_time_like,
    primitive_name,
)
from .util import now_ms
from .values import Datum, datum_from_json_prim, decimal_text
from .variant import check_variant_rules


comptime _ADD = 0
comptime _RENAME = 1
comptime _OPTIONAL = 2
comptime _UNION = 3
comptime _PROMOTE = 4
comptime _DELETE = 5
comptime _MOVE_FIRST = 6
comptime _MOVE_BEFORE = 7
comptime _MOVE_AFTER = 8
comptime _SET_DEFAULT = 9

comptime DEFAULTS_MIN_FORMAT_VERSION = 3
"""Column defaults arrived in format v3, as Java's `Schema` says."""


struct _SchemaOp(Copyable, Movable):
    var kind: Int
    var path: String
    """The parent for an add ("" for a top-level column); the field for the
    rest. Dotted, as `Schema.flat` names fields."""
    var name: String
    """The new column's name, a renamed field's new name, or the field a
    move is relative to."""
    var text: String
    """An add's or a promotion's type as Iceberg JSON, or a union's schema."""
    var doc: String
    var has_doc: Bool
    var required: Bool
    """An add: the new field is required."""
    var value: Datum
    """An add's default, or the new `write-default`; invalid for none."""

    def __init__(
        out self,
        kind: Int,
        path: String,
        name: String,
        text: String,
        doc: String,
        has_doc: Bool,
        required: Bool = False,
        var value: Datum = Datum.none(),
    ):
        self.kind = kind
        self.path = path
        self.name = name
        self.text = text
        self.doc = doc
        self.has_doc = has_doc
        self.required = required
        self.value = value^


struct UpdateSchema(Copyable, Defaultable, Movable):
    """Schema changes, recorded now and applied at commit time."""

    var ops: List[_SchemaOp]

    def __init__(out self):
        self.ops = []

    def is_empty(self) -> Bool:
        return len(self.ops) == 0

    def add_column(
        mut self,
        name: String,
        type: String,
        doc: String = String(""),
        required: Bool = False,
        default: Optional[Datum] = None,
    ) raises:
        """Add a top-level column, optional unless `required`.

        `type` is the Iceberg JSON type: a primitive's spelling (`long`,
        `decimal(10, 2)`, quoted or not) or a `struct`/`list`/`map` object.
        Field ids inside a nested type are placeholders; they are replaced by
        fresh ones.

        `default` (format v3 only) becomes both the `initial-default`, which
        rows already in the table read, and the `write-default`. It must suit
        the column's type: the same kind of value, an `int` for a `long` or a
        `float` for a `double`, or a string in the type's JSON single-value
        form (`"2024-05-01"` for a date, `"14.20"` for a `decimal(9, 2)`). A
        required column needs one.
        """
        _check_name(name)
        self.ops.append(
            _add_op(String(""), name, type, doc, required, default, name)
        )

    def add_nested_column(
        mut self,
        parent: String,
        name: String,
        type: String,
        doc: String = String(""),
        required: Bool = False,
        default: Optional[Datum] = None,
    ) raises:
        """Add a field to the struct at `parent` (`addr`, `a.b`), optional
        unless `required`; `default` as in `add_column`.

        A `parent` that is a list adds to its element struct, and a map to its
        value struct, the way Java resolves a parent.
        """
        _check_name(name)
        if parent == "":
            raise Error("iceberg: add_nested_column needs a parent")
        self.ops.append(
            _add_op(
                parent, name, type, doc, required, default, parent + "." + name
            )
        )

    def set_column_default(mut self, path: String, value: Datum):
        """Change a field's `write-default` — what an append writes when its
        batch has no value for the field (format v3 only). Its
        `initial-default` stays as it is. `Datum.none()` clears it, which
        only an optional field allows: a required field needs a default."""
        self.ops.append(
            _SchemaOp(
                _SET_DEFAULT,
                path,
                String(""),
                String(""),
                String(""),
                False,
                False,
                value.copy(),
            )
        )

    def sets_defaults(self) -> Bool:
        """Whether any change sets a default, which needs format v3."""
        for k in range(len(self.ops)):
            if self.ops[k].kind == _SET_DEFAULT or self.ops[k].value.valid:
                return True
        return False

    def rename_column(mut self, path: String, new_name: String) raises:
        """Rename a field. Its id, and so every data file, is unaffected."""
        _check_name(new_name)
        self.ops.append(
            _SchemaOp(_RENAME, path, new_name, String(""), String(""), False)
        )

    def make_column_optional(mut self, path: String):
        """Let a required field (or a list element, or a map value) be null."""
        self.ops.append(
            _SchemaOp(
                _OPTIONAL, path, String(""), String(""), String(""), False
            )
        )

    def update_column_type(mut self, path: String, new_type: String) raises:
        """Widen a primitive the way the spec allows: `int`→`long`,
        `float`→`double`, `decimal(P, S)`→`decimal(P', S)` with `P' > P`."""
        self.ops.append(
            _SchemaOp(
                _PROMOTE,
                path,
                String(""),
                _type_text(new_type),
                String(""),
                False,
            )
        )

    def union_by_name(mut self, schema: Schema):
        """Make the table's schema hold every field of `schema`, matched by
        name: a missing field is added (it must be optional), a field
        `schema` marks optional becomes optional, a changed `doc` is taken,
        and fields `schema` does not mention are kept. Structs are merged at
        any depth, including a list's element and a map's value. A field
        whose type differs raises: no promotion, no replacement.

        `schema`'s own field ids are ignored — only names count.
        """
        self.ops.append(
            _SchemaOp(
                _UNION, String(""), String(""), schema.to_json(), "", False
            )
        )

    def delete_column(mut self, path: String):
        """Delete a field, at any depth (`legacy`, `addr.zip`,
        `tags.element.k`). Its id is not reused, and no data file changes:
        the column is just not read any more. A scan of a snapshot written
        before the delete still returns it."""
        self.ops.append(
            _SchemaOp(_DELETE, path, String(""), String(""), String(""), False)
        )

    def move_first(mut self, path: String):
        """Make a field the first of its struct."""
        self.ops.append(
            _SchemaOp(
                _MOVE_FIRST, path, String(""), String(""), String(""), False
            )
        )

    def move_before(mut self, path: String, before: String):
        """Put a field just before `before`, a field of the same struct."""
        self.ops.append(
            _SchemaOp(_MOVE_BEFORE, path, before, String(""), String(""), False)
        )

    def move_after(mut self, path: String, after: String):
        """Put a field just after `after`, a field of the same struct."""
        self.ops.append(
            _SchemaOp(_MOVE_AFTER, path, after, String(""), String(""), False)
        )

    def apply(
        self, base: Schema, last_column_id: Int
    ) raises -> Tuple[Schema, Int]:
        """The changes applied to `base`: the new schema (still carrying
        `base`'s id) and the new `last-column-id`."""
        var s = base.copy()
        var next_id = last_column_id
        var seen = _Touched(last_column_id)
        for k in range(len(self.ops)):
            ref op = self.ops[k]
            _check_not_deleted(s, seen, op)
            if op.kind == _ADD:
                _apply_add(s, op, next_id, seen)
            elif op.kind == _RENAME:
                seen.updated.append(s.flat[_field_at(s, op.path)].id)
                _apply_rename(s, op)
            elif op.kind == _OPTIONAL:
                seen.updated.append(s.flat[_field_at(s, op.path)].id)
                _apply_optional(s, op.path)
            elif op.kind == _PROMOTE:
                seen.updated.append(s.flat[_field_at(s, op.path)].id)
                _apply_promote(s, op)
            elif op.kind == _DELETE:
                _apply_delete(s, op.path, seen)
            elif op.kind == _SET_DEFAULT:
                seen.updated.append(s.flat[_field_at(s, op.path)].id)
                _apply_set_default(s, op)
            elif op.kind == _UNION:
                var other = Schema.parse(op.text)
                _union_struct(s, s.root, "", other, other.root, next_id)
            else:
                _apply_move(s, op)
            s._index()
        for k in range(len(s.identifier_field_ids)):
            if not s.has_field(s.identifier_field_ids[k]):
                raise Error(
                    "iceberg: cannot delete identifier field "
                    + base.name_of(s.identifier_field_ids[k])
                    + "; identifier fields must stay in the schema"
                )
        return (s^, next_id)


@fieldwise_init
struct SchemaCommit(Copyable, Movable):
    """What committing an `UpdateSchema` would do to one table metadata."""

    var metadata: TableMetadata
    """The table metadata after the change. Not persisted."""
    var schema: Schema
    """The new current schema."""
    var added: Bool
    """A new schema was appended to `schemas` (else an existing one is
    current again)."""
    var changed: Bool
    """False when the changes leave the current schema as it was; there is
    then nothing to commit."""


def prepare_schema_update(
    metadata: TableMetadata, update: UpdateSchema
) raises -> SchemaCommit:
    """Apply `update` to `metadata`'s current schema and build the metadata a
    commit would write. Nothing is persisted: the caller commits it."""
    if (
        metadata.format_version < DEFAULTS_MIN_FORMAT_VERSION
        and update.sets_defaults()
    ):
        raise Error(
            "iceberg: column defaults need format version 3, and this table"
            " is v"
            + String(metadata.format_version)
        )
    var current = metadata.schema()
    var applied = update.apply(current, metadata.last_column_id)
    var schema = applied[0].copy()
    var last_column_id = max(applied[1], metadata.last_column_id)
    _check_still_sourced(metadata, current, schema)
    check_variant_rules(
        schema, metadata.format_version, metadata.spec(), metadata.sort_orders
    )
    if _same_schema(schema, current):
        return SchemaCommit(metadata.copy(), current^, False, False)

    var out = metadata.copy()
    var added = True
    var id = -1
    var highest = -1
    for k in range(len(out.schemas)):
        if out.schemas[k].schema_id > highest:
            highest = out.schemas[k].schema_id
        if id < 0 and _same_schema(schema, out.schemas[k]):
            id = out.schemas[k].schema_id
    if id >= 0:
        added = False
    else:
        id = highest + 1
    schema.schema_id = id
    if added:
        out.schemas.append(schema.copy())
    out.current_schema_id = id
    out.last_column_id = last_column_id
    out.last_updated_ms = now_ms()
    if metadata.metadata_file_location != "":
        out.metadata_log.append(
            MetadataLogEntry(
                metadata.last_updated_ms, metadata.metadata_file_location
            )
        )
    return SchemaCommit(out^, schema^, added, True)


def schema_update_body(
    namespace: String,
    table: String,
    current: TableMetadata,
    commit: SchemaCommit,
) raises -> String:
    """The REST `CommitTableRequest` for a schema change.

    The requirements are Java's: the table is the one we read, its current
    schema is the one the changes were applied to, and no column id has been
    handed out since — so a concurrent schema change is a 409, not two columns
    with the same id.
    """
    var out = String('{"identifier":{"namespace":[')
    var parts = namespace.split(".")
    for k in range(len(parts)):
        if k > 0:
            out += ","
        out += _quote(String(parts[k]))
    out += '],"name":' + _quote(table) + "}"
    out += ',"requirements":['
    out += (
        '{"type":"assert-table-uuid","uuid":' + _quote(current.table_uuid) + "}"
    )
    out += (
        ',{"type":"assert-current-schema-id","current-schema-id":'
        + String(current.current_schema_id)
        + "}"
    )
    out += (
        ',{"type":"assert-last-assigned-field-id","last-assigned-field-id":'
        + String(current.last_column_id)
        + "}"
    )
    out += '],"updates":['
    if commit.added:
        out += (
            '{"action":"add-schema","schema":'
            + commit.schema.to_json()
            + ',"last-column-id":'
            + String(commit.metadata.last_column_id)
            + "},"
        )
        # -1 is "the schema this request just added": a server may number
        # schemas itself, and this is how the spec lets a client not care.
        out += '{"action":"set-current-schema","schema-id":-1}'
    else:
        out += (
            '{"action":"set-current-schema","schema-id":'
            + String(commit.schema.schema_id)
            + "}"
        )
    out += "]}"
    return out^


# ── applying one change ────────────────────────────────────────────────────


def _quote(s: String) -> String:
    return json_quote(s)


def _check_name(name: String) raises:
    if name == "":
        raise Error("iceberg: a column name cannot be empty")
    if "." in name:
        raise Error(
            "iceberg: '"
            + name
            + "' has a dot in it, which a dotted path could not tell apart"
            " from nesting; add it to its parent with add_nested_column"
        )


def _add_op(
    parent: String,
    name: String,
    type: String,
    doc: String,
    required: Bool,
    default: Optional[Datum],
    label: String,
) raises -> _SchemaOp:
    var value = default.value().copy() if default else Datum.none()
    if required and not value.valid:
        # Java's words; PyIceberg refuses the same.
        raise Error(
            "iceberg: incompatible change: cannot add required column without"
            " a default value: "
            + label
        )
    return _SchemaOp(
        _ADD, parent, name, _type_text(type), doc, doc != "", required, value^
    )


def _type_text(type: String) raises -> String:
    """`long` and `"long"` both mean the primitive; an object stays as is."""
    var t = String(type.strip())
    if t.startswith("{") or t.startswith('"'):
        return t^
    return '"' + t + '"'


def _exact_index(s: Schema, path: String) -> Int:
    """Position in `s.flat` of the field named exactly `path`, or -1."""
    for k in range(len(s.flat)):
        if s.flat[k].name == path:
            return k
    return -1


def _field_at(s: Schema, path: String) raises -> Int:
    var k = _exact_index(s, path)
    if k < 0:
        raise Error("iceberg: the schema has no field '" + path + "'")
    return k


def _owner_struct(s: Schema, k: Int) -> Int:
    """The struct node that holds `s.flat[k]` as one of its fields."""
    var p = s.flat[k].parent
    if p < 0:
        return s.root
    return s.flat[p].type


def _is_identifier(s: Schema, id: Int) -> Bool:
    for k in range(len(s.identifier_field_ids)):
        if s.identifier_field_ids[k] == id:
            return True
    return False


def _struct_target(s: Schema, parent: String) raises -> Int:
    """The struct node a field added under `parent` goes into."""
    if parent == "":
        return s.root
    var k = _field_at(s, parent)
    var t = s.flat[k].type
    ref n = s.store.nodes[t]
    if n.kind == TK_LIST:
        t = n.element
    elif n.kind == TK_MAP:
        t = n.value
    if s.store.nodes[t].kind != TK_STRUCT:
        raise Error(
            "iceberg: cannot add a field to '"
            + parent
            + "', which is a "
            + s.store.type_name(t)
            + ", not a struct"
        )
    return t


def _field_named(store: TypeStore, node: Int, name: String) -> Int:
    ref fields = store.nodes[node].fields
    for k in range(len(fields)):
        if fields[k].name == name:
            return k
    return -1


def _assign_fresh_ids(mut store: TypeStore, t: Int, mut next_id: Int):
    """Give every field, element, key and value under type `t` a new id.

    A struct's own fields are numbered before anything inside them, which is
    the order Java's `AssignFreshIds` and PyIceberg's use.
    """
    var kind = store.nodes[t].kind
    if kind == TK_STRUCT:
        var n = len(store.nodes[t].fields)
        for k in range(n):
            next_id += 1
            store.nodes[t].fields[k].id = next_id
        for k in range(n):
            _assign_fresh_ids(store, store.nodes[t].fields[k].type, next_id)
    elif kind == TK_LIST:
        next_id += 1
        store.nodes[t].element_id = next_id
        _assign_fresh_ids(store, store.nodes[t].element, next_id)
    elif kind == TK_MAP:
        next_id += 1
        store.nodes[t].key_id = next_id
        next_id += 1
        store.nodes[t].value_id = next_id
        _assign_fresh_ids(store, store.nodes[t].key, next_id)
        _assign_fresh_ids(store, store.nodes[t].value, next_id)


def _check_known(store: TypeStore, t: Int) raises:
    """Refuse a type spelling this build does not recognise, at any depth —
    a typo would otherwise be committed as an opaque type."""
    ref n = store.nodes[t]
    if n.kind == TK_PRIMITIVE:
        if n.prim == P_UNRECOGNIZED:
            raise Error("iceberg: unknown type '" + n.raw + "'")
        return
    if n.kind == TK_STRUCT:
        for k in range(len(n.fields)):
            _check_known(store, n.fields[k].type)
    elif n.kind == TK_LIST:
        _check_known(store, n.element)
    else:
        _check_known(store, n.key)
        _check_known(store, n.value)


def _append_field(
    mut s: Schema,
    struct_node: Int,
    name: String,
    type: Int,
    doc: String,
    has_doc: Bool,
    label: String,
    mut next_id: Int,
    required: Bool = False,
    default_json: String = String(""),
) raises:
    if _field_named(s.store, struct_node, name) >= 0:
        raise Error(
            "iceberg: cannot add '" + label + "': a field with that name exists"
        )
    next_id += 1
    var f = NestedField.simple(next_id, name, required, type)
    if has_doc:
        f.doc = doc
        f.has_doc = True
    if default_json != "":
        f.initial_default = default_json
        f.has_initial_default = True
        f.write_default = default_json
        f.has_write_default = True
    _assign_fresh_ids(s.store, type, next_id)
    s.store.nodes[struct_node].fields.append(f^)


def _apply_add(
    mut s: Schema, op: _SchemaOp, mut next_id: Int, mut seen: _Touched
) raises:
    var target = _struct_target(s, op.path)
    if op.path != "":
        seen.added_to.append(_struct_target_id(s, op.path))
    var doc = parse_json(op.text)
    var t = s.store.parse_type(doc, doc.root)
    _check_known(s.store, t)
    var label = op.name if op.path == "" else op.path + "." + op.name
    var default_json = String("")
    if op.value.valid:
        default_json = default_json_for(s.store, t, op.value, label)
    _append_field(
        s,
        target,
        op.name,
        t,
        op.doc,
        op.has_doc,
        label,
        next_id,
        op.required,
        default_json,
    )


def _apply_set_default(mut s: Schema, op: _SchemaOp) raises:
    var k = _field_at(s, op.path)
    var pos = s.flat[k].child_pos
    if pos < 0:
        raise Error(
            "iceberg: '"
            + op.path
            + "' is a list element or a map key or value, which has no"
            " default of its own"
        )
    var owner = _owner_struct(s, k)
    var ftype = s.store.nodes[owner].fields[pos].type
    if not op.value.valid:
        if s.store.nodes[owner].fields[pos].required:
            # PyIceberg's refusal: a required field must keep a default.
            raise Error(
                "iceberg: cannot clear the default of required column '"
                + op.path
                + "'"
            )
        s.store.nodes[owner].fields[pos].write_default = String("")
        s.store.nodes[owner].fields[pos].has_write_default = False
        return
    var text = default_json_for(s.store, ftype, op.value, op.path)
    s.store.nodes[owner].fields[pos].write_default = text
    s.store.nodes[owner].fields[pos].has_write_default = True


# ── default values ─────────────────────────────────────────────────────────


def default_json_for(
    store: TypeStore, t: Int, value: Datum, label: String
) raises -> String:
    """`value` as a default for a field of type `t`, in the spec's JSON
    single-value form — what goes into `initial-default` / `write-default`.

    The value is converted to the field's type the way Java's `Literal.to`
    does where that is lossless: `int` and `long` into each other while in
    range, `float` to `double` (and back only when exact), an integer into a
    date, time or timestamp as its raw days or micros (nanos), `fixed` and
    `binary` into each other at the right length, and a string in the type's
    JSON form into any primitive. A decimal must have the column's scale
    (Java's single-value parser insists) and fit its precision. Anything
    else raises.
    """
    ref n = store.nodes[t]
    if n.kind != TK_PRIMITIVE:
        raise Error(
            "iceberg: '"
            + label
            + "' is a "
            + store.type_name(t)
            + "; only a primitive column takes a default"
        )
    var prim = n.prim
    var tname = store.type_name(t)
    if not _defaultable(prim):
        raise Error(
            "iceberg: '"
            + label
            + "' is "
            + tname
            + ", and a "
            + tname
            + " column must default to null"
        )
    var d = value.copy()
    if d.kind == P_STRING and prim != P_STRING:
        d = _from_text(n.prim, n.precision, n.scale, n.length, d.s, label)
    if prim == P_BOOLEAN:
        if d.kind != P_BOOLEAN:
            raise _misfit(value, label, tname)
        return d.to_json()
    if prim == P_INT or prim == P_LONG:
        if d.kind != P_INT and d.kind != P_LONG:
            raise _misfit(value, label, tname)
        if prim == P_INT and (d.i < -2147483648 or d.i > 2147483647):
            raise _misfit(value, label, tname)
        return String(d.i)
    if prim == P_FLOAT or prim == P_DOUBLE:
        if d.kind != P_FLOAT and d.kind != P_DOUBLE:
            raise _misfit(value, label, tname)
        if d.f != d.f or d.f - d.f != 0.0:
            # Not finite: JSON has no number for it, and Java's parser takes
            # numbers only.
            raise Error(
                "iceberg: a default for '"
                + label
                + "' must be a finite number, not "
                + d.repr_()
            )
        if prim == P_FLOAT:
            var narrow = Float32(d.f)
            if d.kind == P_DOUBLE and Float64(narrow) != d.f:
                raise _misfit(value, label, tname)
            # The float's own shortest form: `1.1`, not the double nearest it.
            return String(narrow)
        return format_double(d.f)
    if is_time_like(prim):
        if d.kind == P_INT or d.kind == P_LONG:
            d = Datum.integral(prim, d.i)
        if d.kind != prim:
            raise _misfit(value, label, tname)
        if prim == P_TIME and (d.i < 0 or d.i >= 86400000000):
            raise _misfit(value, label, tname)
        return d.to_json()
    if prim == P_STRING:
        if d.kind != P_STRING:
            raise _misfit(value, label, tname)
        return d.to_json()
    if prim == P_UUID:
        if d.kind != P_UUID or len(d.b) != 16:
            raise _misfit(value, label, tname)
        return d.to_json()
    if prim == P_FIXED or prim == P_BINARY:
        if d.kind != P_FIXED and d.kind != P_BINARY:
            raise _misfit(value, label, tname)
        if prim == P_FIXED and len(d.b) != n.length:
            raise _misfit(value, label, tname)
        return Datum.binary_(d.b.copy()).to_json()
    # A decimal.
    if d.kind != P_DECIMAL or d.scale != n.scale:
        raise _misfit(value, label, tname)
    var text = decimal_text(d.b, d.scale)
    if _decimal_digits(text) > n.precision:
        raise _misfit(value, label, tname)
    return json_quote(text)


def _misfit(value: Datum, label: String, tname: String) -> Error:
    return Error(
        "iceberg: a "
        + primitive_name(value.kind)
        + " default ("
        + value.repr_()
        + ") does not fit '"
        + label
        + "', which is "
        + tname
    )


def _defaultable(prim: UInt8) -> Bool:
    return (
        prim == P_BOOLEAN
        or prim == P_INT
        or prim == P_LONG
        or prim == P_FLOAT
        or prim == P_DOUBLE
        or prim == P_DECIMAL
        or is_time_like(prim)
        or prim == P_STRING
        or prim == P_UUID
        or prim == P_FIXED
        or prim == P_BINARY
    )


def _from_text(
    prim: UInt8,
    precision: Int,
    scale: Int,
    length: Int,
    text: String,
    label: String,
) raises -> Datum:
    """A string default read as the type's JSON single-value form."""
    if prim == P_DECIMAL:
        # Exact: the text's own scale must be the column's, as Java's parser
        # checks — `datum_from_json_prim` would pad or cut it.
        var t = String(text.strip())
        var dot = t.find(".").or_else(-1)
        var digits_after = 0 if dot < 0 else t.byte_length() - dot - 1
        if digits_after != scale:
            raise Error(
                "iceberg: the default '"
                + text
                + "' for '"
                + label
                + "' has scale "
                + String(digits_after)
                + "; the column's is "
                + String(scale)
            )
    try:
        # A number or a boolean is its own JSON text; everything else is a
        # JSON string.
        var numeric = (
            prim == P_BOOLEAN
            or prim == P_INT
            or prim == P_LONG
            or prim == P_FLOAT
            or prim == P_DOUBLE
        )
        var doc = parse_json(text if numeric else json_quote(text))
        # Exactly the JSON kind the spec gives the type: `1.5` is no int.
        var k = doc.kind(doc.root)
        if prim == P_BOOLEAN and k != 1:
            raise Error("not a JSON boolean")
        if (prim == P_INT or prim == P_LONG) and k != 2:
            raise Error("not a JSON integer")
        if (prim == P_FLOAT or prim == P_DOUBLE) and k != 2 and k != 3:
            raise Error("not a JSON number")
        return datum_from_json_prim(
            prim, precision, scale, length, doc, doc.root
        )
    except e:
        raise Error(
            "iceberg: the default '"
            + text
            + "' for '"
            + label
            + "' is not a valid "
            + primitive_name(prim)
            + ": "
            + String(e)
        )


def _decimal_digits(text: String) -> Int:
    """Significant digits of a decimal's text: what its precision counts."""
    var n = 0
    var leading = True
    var b = text.as_bytes()
    for k in range(len(b)):
        var c = Int(b[k])
        if c < 48 or c > 57:
            continue
        if leading and c == 48:
            continue
        leading = False
        n += 1
    return n


def _apply_rename(mut s: Schema, op: _SchemaOp) raises:
    var k = _field_at(s, op.path)
    var pos = s.flat[k].child_pos
    if pos < 0:
        raise Error(
            "iceberg: '"
            + op.path
            + "' is a list element or a map key or value, which has no name"
            " of its own to change"
        )
    var owner = _owner_struct(s, k)
    var clash = _field_named(s.store, owner, op.name)
    if clash >= 0 and clash != pos:
        raise Error(
            "iceberg: cannot rename '"
            + op.path
            + "' to '"
            + op.name
            + "': a field with that name exists"
        )
    s.store.nodes[owner].fields[pos].name = op.name


def _apply_optional(mut s: Schema, path: String) raises:
    var k = _field_at(s, path)
    if _is_identifier(s, s.flat[k].id):
        raise Error(
            "iceberg: '"
            + path
            + "' is an identifier field, and identifier fields are required"
        )
    var pos = s.flat[k].child_pos
    if pos >= 0:
        s.store.nodes[_owner_struct(s, k)].fields[pos].required = False
        return
    var container = s.flat[s.flat[k].parent].type
    if s.store.nodes[container].kind == TK_LIST:
        s.store.nodes[container].element_required = False
    elif path.endswith(".value"):
        s.store.nodes[container].value_required = False
    else:
        raise Error("iceberg: a map key is always required: '" + path + "'")


def _can_promote(
    store: TypeStore, from_t: Int, to: TypeStore, to_t: Int
) -> Bool:
    ref a = store.nodes[from_t]
    ref b = to.nodes[to_t]
    if a.kind != TK_PRIMITIVE or b.kind != TK_PRIMITIVE:
        return False
    if a.prim == P_INT and b.prim == P_LONG:
        return True
    if a.prim == P_FLOAT and b.prim == P_DOUBLE:
        return True
    if a.prim == P_DECIMAL and b.prim == P_DECIMAL:
        return b.scale == a.scale and b.precision > a.precision
    return False


def _apply_promote(mut s: Schema, op: _SchemaOp) raises:
    var k = _field_at(s, op.path)
    var t = s.flat[k].type
    var store = TypeStore()
    var doc = parse_json(op.text)
    var want = store.parse_type(doc, doc.root)
    if _same_type(s.store, t, store, want):
        return
    if not _can_promote(s.store, t, store, want):
        raise Error(
            "iceberg: cannot change '"
            + op.path
            + "' from "
            + s.store.type_name(t)
            + " to "
            + store.type_name(want)
            + "; the spec allows int to long, float to double and a wider"
            " decimal precision"
        )
    ref w = store.nodes[want]
    s.store.nodes[t].prim = w.prim
    s.store.nodes[t].precision = w.precision
    s.store.nodes[t].scale = w.scale


# ── deleting and moving ────────────────────────────────────────────────────


struct _Touched(Movable):
    """What the changes applied so far did, for the refusals Java's and
    PyIceberg's `UpdateSchema` make: no delete of a field that was changed
    or added to, and no change to one that was deleted."""

    var base_last_id: Int
    """The table's `last-column-id`: ids above it were added by this update."""
    var updated: List[Int]
    """Ids renamed, made optional or widened."""
    var added_to: List[Int]
    """Ids of the structs (or list elements, or map values) added to."""
    var deleted: List[String]
    """Paths deleted, as they were named when deleted."""

    def __init__(out self, base_last_id: Int):
        self.base_last_id = base_last_id
        self.updated = []
        self.added_to = []
        self.deleted = []


def _contains_id(ids: List[Int], id: Int) -> Bool:
    for k in range(len(ids)):
        if ids[k] == id:
            return True
    return False


def _under_deleted(seen: _Touched, path: String) -> Bool:
    """`path` is a field this update deleted, or inside one."""
    for k in range(len(seen.deleted)):
        ref d = seen.deleted[k]
        if path == d or path.startswith(d + "."):
            return True
    return False


def _check_not_deleted(s: Schema, seen: _Touched, op: _SchemaOp) raises:
    """Refuse a change to a field an earlier delete removed. A name that is
    there again (deleted, then added anew) is a different field and fine."""
    if op.kind == _UNION or op.kind == _DELETE:
        return
    var paths = List[String]()
    if op.path != "":
        paths.append(op.path)
    if op.kind == _MOVE_BEFORE or op.kind == _MOVE_AFTER:
        paths.append(op.name)
    for k in range(len(paths)):
        if _exact_index(s, paths[k]) < 0 and _under_deleted(seen, paths[k]):
            raise Error(
                "iceberg: cannot change '"
                + paths[k]
                + "': this update deletes it"
            )


def _struct_target_id(s: Schema, parent: String) raises -> Int:
    """The id an add under `parent` is recorded against: the field's, or its
    list element's, or its map value's, as PyIceberg keys `_adds`."""
    var k = _field_at(s, parent)
    ref n = s.store.nodes[s.flat[k].type]
    if n.kind == TK_LIST:
        return n.element_id
    if n.kind == TK_MAP:
        return n.value_id
    return s.flat[k].id


def _apply_delete(mut s: Schema, path: String, mut seen: _Touched) raises:
    var k = _exact_index(s, path)
    if k < 0:
        raise Error("iceberg: cannot delete missing column '" + path + "'")
    var id = s.flat[k].id
    if id > seen.base_last_id:
        raise Error(
            "iceberg: cannot delete '"
            + path
            + "': this same update adds it, and the table has no such column"
        )
    if _contains_id(seen.added_to, id):
        raise Error(
            "iceberg: cannot delete a column that has additions: '" + path + "'"
        )
    if _contains_id(seen.updated, id):
        raise Error(
            "iceberg: cannot delete a column that has updates: '" + path + "'"
        )
    var pos = s.flat[k].child_pos
    if pos < 0:
        raise Error(
            "iceberg: cannot delete '"
            + path
            + "': a list element or a map key or value goes only with its list"
            " or map"
        )
    _ = s.store.nodes[_owner_struct(s, k)].fields.pop(pos)
    seen.deleted.append(path)


def _apply_move(mut s: Schema, op: _SchemaOp) raises:
    var k = _exact_index(s, op.path)
    if k < 0:
        raise Error("iceberg: cannot move missing column '" + op.path + "'")
    var pos = s.flat[k].child_pos
    if pos < 0:
        raise Error(
            "iceberg: cannot move '"
            + op.path
            + "': a list element or a map key or value has no place to move"
            " to"
        )
    var owner = _owner_struct(s, k)
    var id = s.flat[k].id
    var other_id = -1
    if op.kind != _MOVE_FIRST:
        var where = String("before") if op.kind == _MOVE_BEFORE else String(
            "after"
        )
        var j = _exact_index(s, op.name)
        if j < 0:
            raise Error(
                "iceberg: cannot move '"
                + op.path
                + "' "
                + where
                + " missing column '"
                + op.name
                + "'"
            )
        other_id = s.flat[j].id
        if other_id == id:
            raise Error(
                "iceberg: cannot move '" + op.path + "' " + where + " itself"
            )
        if s.flat[j].child_pos < 0 or _owner_struct(s, j) != owner:
            raise Error(
                "iceberg: cannot move '"
                + op.path
                + "' to a different struct: '"
                + op.name
                + "' is not its sibling"
            )
    var f = s.store.nodes[owner].fields.pop(pos)
    var at = 0
    if other_id >= 0:
        ref fields = s.store.nodes[owner].fields
        for m in range(len(fields)):
            if fields[m].id == other_id:
                at = m if op.kind == _MOVE_BEFORE else m + 1
                break
    s.store.nodes[owner].fields.insert(at, f^)


def _check_still_sourced(
    metadata: TableMetadata, before: Schema, after: Schema
) raises:
    """Refuse a delete that takes away a column the current partition spec or
    the default sort order reads, as Java's metadata builder does. A `void`
    partition field reads nothing and does not count."""
    var spec = metadata.spec()
    for k in range(len(spec.fields)):
        ref f = spec.fields[k]
        if f.transform.kind == T_VOID:
            continue
        for m in range(len(f.source_ids)):
            _check_source(before, after, f.source_ids[m], "partition spec")
        _check_source(before, after, f.source_id, "partition spec")
    for k in range(len(metadata.sort_orders)):
        ref o = metadata.sort_orders[k]
        if o.order_id != metadata.default_sort_order_id:
            continue
        for m in range(len(o.fields)):
            ref f = o.fields[m]
            for j in range(len(f.source_ids)):
                _check_source(before, after, f.source_ids[j], "sort order")
            _check_source(before, after, f.source_id, "sort order")


def _check_source(
    before: Schema, after: Schema, id: Int, what: String
) raises:
    if before.has_field(id) and not after.has_field(id):
        raise Error(
            "iceberg: cannot delete '"
            + before.name_of(id)
            + "': the table's current "
            + what
            + " uses it"
        )


# ── union by name ──────────────────────────────────────────────────────────


def _same_type(a: TypeStore, x: Int, b: TypeStore, y: Int) -> Bool:
    """Structural equality across two stores, by name, ignoring field ids."""
    ref p = a.nodes[x]
    ref q = b.nodes[y]
    if p.kind != q.kind:
        return False
    if p.kind == TK_PRIMITIVE:
        return a.type_name(x) == b.type_name(y)
    if p.kind == TK_LIST:
        return p.element_required == q.element_required and _same_type(
            a, p.element, b, q.element
        )
    if p.kind == TK_MAP:
        return (
            p.value_required == q.value_required
            and _same_type(a, p.key, b, q.key)
            and _same_type(a, p.value, b, q.value)
        )
    if len(p.fields) != len(q.fields):
        return False
    for k in range(len(p.fields)):
        if (
            p.fields[k].name != q.fields[k].name
            or p.fields[k].required != q.fields[k].required
            or not _same_type(a, p.fields[k].type, b, q.fields[k].type)
        ):
            return False
    return True


def _join(prefix: String, name: String) -> String:
    return name if prefix == "" else prefix + "." + name


def _type_clash(path: String, have: String, want: String) -> Error:
    return Error(
        "iceberg: cannot change the type of '"
        + path
        + "' from "
        + have
        + " to "
        + want
        + " by name; promote it explicitly with update_column_type, or"
        " write it as a new column"
    )


def _union_struct(
    mut s: Schema,
    node: Int,
    prefix: String,
    other: Schema,
    other_node: Int,
    mut next_id: Int,
) raises:
    var n_other = len(other.store.nodes[other_node].fields)
    for j in range(n_other):
        var f = other.store.nodes[other_node].fields[j].copy()
        var path = _join(prefix, f.name)
        var k = _field_named(s.store, node, f.name)
        if k < 0:
            if f.required:
                raise Error(
                    "iceberg: cannot add '"
                    + path
                    + "' as a required column: the rows already in the table"
                    " have no value for it. Make it optional"
                )
            var t = _copy_type(other.store, f.type, s.store)
            _append_field(s, node, f.name, t, f.doc, f.has_doc, path, next_id)
            continue
        var mine = s.store.nodes[node].fields[k].copy()
        if mine.required and not f.required:
            if _is_identifier(s, mine.id):
                raise Error(
                    "iceberg: '"
                    + path
                    + "' is an identifier field, and identifier fields are"
                    " required"
                )
            s.store.nodes[node].fields[k].required = False
        if f.has_doc and (not mine.has_doc or mine.doc != f.doc):
            s.store.nodes[node].fields[k].doc = f.doc
            s.store.nodes[node].fields[k].has_doc = True
        _union_type(s, mine.type, path, other, f.type, next_id)


def _union_type(
    mut s: Schema,
    t: Int,
    path: String,
    other: Schema,
    ot: Int,
    mut next_id: Int,
) raises:
    var kind = s.store.nodes[t].kind
    var okind = other.store.nodes[ot].kind
    if kind != okind:
        raise _type_clash(path, s.store.type_name(t), other.store.type_name(ot))
    if kind == TK_STRUCT:
        _union_struct(s, t, path, other, ot, next_id)
    elif kind == TK_LIST:
        if (
            s.store.nodes[t].element_required
            and not other.store.nodes[ot].element_required
        ):
            s.store.nodes[t].element_required = False
        _union_type(
            s,
            s.store.nodes[t].element,
            path + ".element",
            other,
            other.store.nodes[ot].element,
            next_id,
        )
    elif kind == TK_MAP:
        if not _same_type(
            s.store,
            s.store.nodes[t].key,
            other.store,
            other.store.nodes[ot].key,
        ):
            raise _type_clash(
                path + ".key",
                s.store.type_name(s.store.nodes[t].key),
                other.store.type_name(other.store.nodes[ot].key),
            )
        if (
            s.store.nodes[t].value_required
            and not other.store.nodes[ot].value_required
        ):
            s.store.nodes[t].value_required = False
        _union_type(
            s,
            s.store.nodes[t].value,
            path + ".value",
            other,
            other.store.nodes[ot].value,
            next_id,
        )
    elif not _same_type(s.store, t, other.store, ot):
        raise _type_clash(path, s.store.type_name(t), other.store.type_name(ot))


def _same_schema(a: Schema, b: Schema) -> Bool:
    """The same fields, ids, types and identifier fields; ids of the schemas
    themselves aside."""
    if len(a.identifier_field_ids) != len(b.identifier_field_ids):
        return False
    for k in range(len(a.identifier_field_ids)):
        if a.identifier_field_ids[k] != b.identifier_field_ids[k]:
            return False
    var x = a.copy()
    var y = b.copy()
    x.schema_id = 0
    y.schema_id = 0
    return x.to_json() == y.to_json()
