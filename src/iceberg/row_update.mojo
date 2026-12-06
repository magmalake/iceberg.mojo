"""Row-level UPDATE and MERGE: rows that change, in one `overwrite` snapshot.

* **`UPDATE t SET <assignments> WHERE <filter>`** — `plan_update` and
  friends. The rows the filter matches get new values for the named columns;
  every other column keeps its value.
* **`MERGE INTO t USING <batch> ON <keys>`**, the upsert case — `plan_merge`
  and friends. A table row whose key columns equal a source row's is
  replaced by that source row; a source row that matches nothing is
  appended. `WHEN MATCHED THEN DELETE` and per-clause conditions are not
  here.

Both run in the two modes a delete has, chosen the same way, by
`write.update.mode` and `write.merge.mode` (Java's names; copy-on-write when
unset):

* **copy-on-write** rewrites every data file that holds a matched row: the
  rows that did not change, then the changed ones, and marks the original
  `DELETED`;
* **merge-on-read** deletes the matched rows where they are — a deletion
  vector on v3, a position delete file on v2, exactly as a merge-on-read
  delete does — and appends their new versions in new data files.

Either way it is one snapshot, operation `overwrite`, with the summary counts
`iceberg.commit` writes for any commit that adds and removes files.

**Row lineage (v3).** A changed row keeps its `_row_id` and gets a new
`_last_updated_sequence_number`: the file it is written to stores its
`_row_id` explicitly and leaves `_last_updated_sequence_number` null, which a
reader inherits from the commit's data sequence number. A row a copy-on-write
rewrite carries across unchanged stores both, so neither moves. A merged row
that matched nothing gets a fresh id, as an appended row does.

**Isolation.** Planned once and committed on whatever the head is, with the
checks Spark turns on for UPDATE and MERGE (`iceberg.isolation`): at
`write.update.isolation-level` / `write.merge.isolation-level`. Copy-on-write
runs `BaseOverwriteFiles`' (as a copy-on-write delete does); merge-on-read
runs `BaseRowDelta`'s with `validateDeletedFiles` and
`validateNoConflictingDeleteFiles`, which Spark sets for UPDATE and MERGE but
not for DELETE.
"""

from std.collections import Dict

from parquet import RecordBatch
from parquet.arrow import ArrayData

from .append import AppendResult
from .batch import ColumnBuilder, batch_of_columns
from .commit import FileChanges, OP_OVERWRITE, RemovedFile, prepare_commit
from .delete import (
    MODE_COPY_ON_WRITE,
    MODE_MERGE_ON_READ,
    RowDelete,
    _delete_changes,
    concat_batches,
    plan_row_deletes,
    row_delete_for,
    split_rows,
    write_rows,
)
from .io import FileIO
from .isolation import (
    ISOLATION_SERIALIZABLE,
    ConflictCheck,
    PlannedChange,
    merge_isolation_level,
    parse_isolation_level,
    update_isolation_level,
)
from .json import JSON_OBJECT, json_quote, parse_json
from .kernels import append_key, constant_array, extract_datum, int_at
from .metadata import TableMetadata
from .nested import filter_tree
from .read import (
    META_POS,
    META_ROW_ID,
    ROW_ID_FIELD_ID,
    NameMapping,
    ScanOptions,
    read_data_file,
)
from .scan import TableScan
from .schema import Schema
from .transforms import PartitionSpec
from .types import P_LONG, TK_PRIMITIVE
from .values import Datum, datum_from_json_prim, hex_text
from .write import align_batch


comptime PROP_UPDATE_MODE = String("write.update.mode")
comptime PROP_MERGE_MODE = String("write.merge.mode")


def _mode_of(properties: Dict[String, String], key: String) raises -> String:
    if key not in properties:
        return MODE_COPY_ON_WRITE
    return _checked_mode(properties[key], key)


def _checked_mode(mode: String, what: String) raises -> String:
    var m = mode.lower()
    if m == MODE_COPY_ON_WRITE or m == MODE_MERGE_ON_READ:
        return m^
    raise Error(
        "iceberg: "
        + what
        + " must be 'copy-on-write' or 'merge-on-read', not '"
        + mode
        + "'"
    )


def update_mode_of(properties: Dict[String, String]) raises -> String:
    """`write.update.mode`, defaulting to copy-on-write as Java does."""
    return _mode_of(properties, PROP_UPDATE_MODE)


def merge_mode_of(properties: Dict[String, String]) raises -> String:
    """`write.merge.mode`, defaulting to copy-on-write as Java does."""
    return _mode_of(properties, PROP_MERGE_MODE)


def _level(
    isolation_level: String, metadata: TableMetadata, merge: Bool
) raises -> String:
    if isolation_level != "":
        return parse_isolation_level(isolation_level)
    if merge:
        return merge_isolation_level(metadata.properties)
    return update_isolation_level(metadata.properties)


def _spec_of(metadata: TableMetadata, spec_id: Int) raises -> PartitionSpec:
    if metadata.has_spec(spec_id):
        return metadata.spec_by_id(spec_id)
    return PartitionSpec.unpartitioned(spec_id)


# ── assignments ─────────────────────────────────────────────────────────────
@fieldwise_init
struct Assignment(Copyable, Movable):
    """One `SET column = value`: a top-level primitive column and the value,
    typed as the column is."""

    var field_id: Int
    var name: String
    var kind: UInt8
    var precision: Int
    var scale: Int
    var length: Int
    var value: Datum


def parse_assignments(
    schema: Schema, assignments_json: String
) raises -> List[Assignment]:
    """`{"column": value, ...}` against `schema`.

    Each value is the column's JSON single-value form (the spec's Appendix
    D, as the filter DSL's literals are): a number, a string, an ISO date or
    timestamp, a decimal as a string, hex for binary, or `null`. Only
    top-level primitive columns can be assigned; a required one cannot be
    set to null."""
    var doc = parse_json(assignments_json)
    if doc.kind(doc.root) != JSON_OBJECT:
        raise Error(
            "iceberg: update assignments must be a JSON object of column to"
            " value, not "
            + assignments_json
        )
    if doc.size(doc.root) == 0:
        raise Error("iceberg: an update needs at least one assignment")
    var out = List[Assignment]()
    for k in range(doc.size(doc.root)):
        var f = schema.find_by_name(doc.key_at(doc.root, k))
        if not schema.is_top_level(f.id):
            raise Error(
                "iceberg: update can assign top-level columns only, not '"
                + f.name
                + "'"
            )
        ref t = schema.store.nodes[f.type]
        if t.kind != TK_PRIMITIVE or schema.store.is_variant(f.type):
            raise Error(
                "iceberg: update can assign primitive columns only, not '"
                + f.name
                + "'"
            )
        for j in range(len(out)):
            if out[j].field_id == f.id:
                raise Error(
                    "iceberg: column '" + f.name + "' is assigned twice"
                )
        var at = doc.at(doc.root, k)
        var d = datum_from_json_prim(
            t.prim, t.precision, t.scale, t.length, doc, at
        )
        if not d.valid and not doc.is_null(at):
            raise Error(
                "iceberg: cannot assign "
                + doc.dump(at)
                + " to '"
                + f.name
                + "'"
            )
        if not d.valid and f.required:
            raise Error(
                "iceberg: cannot assign null to required column '"
                + f.name
                + "'"
            )
        out.append(
            Assignment(f.id, f.name, t.prim, t.precision, t.scale, t.length, d^)
        )
    return out^


def _assign(
    var batch: RecordBatch, assigns: List[Assignment]
) raises -> RecordBatch:
    """`batch` with each assigned column replaced by its new value."""
    for k in range(len(assigns)):
        ref a = assigns[k]
        var at = -1
        for c in range(batch.num_columns()):
            if Int(batch.column(c).field_id) == a.field_id:
                at = c
                break
        if at < 0:
            raise Error("iceberg: update read no column '" + a.name + "'")
        batch.roots[at] = batch.arena.add(
            constant_array(
                a.name,
                a.field_id,
                a.kind,
                a.precision,
                a.scale,
                a.length,
                a.value,
                batch.num_rows,
            )
        )
    return batch^


# ── the isolation check both operations share ───────────────────────────────
def _row_level_check(
    metadata: TableMetadata,
    plans: List[RowDelete],
    filter_dsl: String,
    level: String,
    mode: String,
    changes: FileChanges,
) -> ConflictCheck:
    """Spark's validations for an UPDATE or a MERGE.

    Copy-on-write (`SparkWrite.CopyOnWriteOperation` on
    `BaseOverwriteFiles`): `validateNoConflictingData` at serializable and
    `validateNoConflictingDeletes`, which for files removed directly is
    `validateNoNewDeletesForDataFiles` — the same as a copy-on-write delete.

    Merge-on-read (`SparkPositionDeltaWrite` on `BaseRowDelta`):
    `validateDataFilesExist` *with* `validateDeletedFiles` (a `delete`
    snapshot that removed a file this change writes deletes against is a
    conflict too: the old row would come back as its new version),
    `validateNoConflictingDeleteFiles` (no new delete file that can apply to
    rows matching the filter, nor to a file this change removes),
    `validateAddedDVs` on v3, and `validateNoConflictingDataFiles` at
    serializable.
    """
    var check = ConflictCheck()
    check.level = level
    check.start_at(metadata)
    check.filter_dsl = filter_dsl
    check.added_data = level == ISOLATION_SERIALIZABLE
    for k in range(len(plans)):
        ref df = plans[k].task.data_file
        var removed = RemovedFile(
            df.file_path, plans[k].task.spec_id, df.partition.copy()
        )
        if mode == MODE_MERGE_ON_READ and not plans[k].whole_file:
            check.required_files.append(df.file_path)
            if metadata.format_version >= 3:
                check.dv_files.append(df.file_path)
        else:
            check.replaced_files.append(removed^)
    if mode == MODE_MERGE_ON_READ:
        check.required_skip_deletes = False
        check.new_deletes = True
    for k in range(len(changes.removed_files)):
        check.removed_files.append(changes.removed_files[k].path)
    return check^


def _removal_changes(
    io: FileIO,
    metadata: TableMetadata,
    plans: List[RowDelete],
    mode: String,
    options: ScanOptions,
) raises -> FileChanges:
    """How the matched rows go: their deletes (merge-on-read) or their
    files (copy-on-write)."""
    if mode == MODE_MERGE_ON_READ:
        return _delete_changes(
            io, metadata, plans, MODE_MERGE_ON_READ, options
        ).files.copy()
    var changes = FileChanges()
    for k in range(len(plans)):
        changes.remove(plans[k].task.data_file, plans[k].task.spec_id)
    return changes^


# ── UPDATE ──────────────────────────────────────────────────────────────────
def _update_changes(
    io: FileIO,
    metadata: TableMetadata,
    plans: List[RowDelete],
    assigns: List[Assignment],
    mode: String,
    options: ScanOptions,
) raises -> FileChanges:
    var schema = metadata.schema()
    var lineage = metadata.format_version >= 3
    var mapping = NameMapping()
    var batches = List[RecordBatch]()
    for k in range(len(plans)):
        var rows = split_rows(
            io,
            plans[k],
            schema,
            _spec_of(metadata, plans[k].task.spec_id),
            mapping,
            options,
            lineage,
        )
        var changed = _assign(rows.take_matched(), assigns)
        var out: RecordBatch
        if mode == MODE_COPY_ON_WRITE:
            out = concat_batches(rows.take_kept(), changed)
        else:
            out = changed^
        if out.num_rows > 0:
            batches.append(out^)
    var changes = _removal_changes(io, metadata, plans, mode, options)
    if len(batches) > 0:
        var written = write_rows(io, metadata, batches)
        for k in range(len(written)):
            changes.added_data.append(written[k].copy())
    changes.added_data_spec_id = metadata.default_spec_id
    return changes^


def plan_update(
    io: FileIO,
    metadata: TableMetadata,
    plans: List[RowDelete],
    filter_dsl: String,
    assignments_json: String,
    mode: String = String(""),
    isolation_level: String = String(""),
    options: ScanOptions = ScanOptions(),
) raises -> PlannedChange:
    """`UPDATE t SET <assignments_json> WHERE <filter_dsl>`, the rows found
    by `plan_row_deletes` on `metadata`'s current snapshot, its files
    written, ready for `isolation.apply_planned` on that snapshot or a newer
    one.

    `mode` overrides `write.update.mode`, `isolation_level` overrides
    `write.update.isolation-level` (`serializable` when unset); see the
    module docstring for what each checks."""
    var assigns = parse_assignments(metadata.schema(), assignments_json)
    var level = _level(isolation_level, metadata, False)
    var chosen = update_mode_of(metadata.properties)
    if mode != "":
        chosen = _checked_mode(mode, String("the update mode"))
    if len(plans) == 0:
        raise Error("iceberg: an update needs at least one matched row")
    var changes = _update_changes(io, metadata, plans, assigns, chosen, options)
    var check = _row_level_check(
        metadata, plans, filter_dsl, level, chosen, changes
    )
    return PlannedChange(OP_OVERWRITE, changes^, check^)


def plan_update_where(
    io: FileIO,
    metadata: TableMetadata,
    filter_dsl: String,
    assignments_json: String,
    mode: String = String(""),
    isolation_level: String = String(""),
    options: ScanOptions = ScanOptions(),
) raises -> PlannedChange:
    """`plan_row_deletes` then `plan_update`, on `metadata`'s current
    snapshot. Raises when the filter matches nothing, as
    `plan_delete_where` does."""
    _ = parse_assignments(metadata.schema(), assignments_json)
    var scan = TableScan(metadata.copy(), io.copy())
    var plans = plan_row_deletes(scan, filter_dsl, options)
    if len(plans) == 0:
        raise Error(
            "iceberg: the filter " + filter_dsl + " matches no live row"
        )
    return plan_update(
        io,
        metadata,
        plans,
        filter_dsl,
        assignments_json,
        mode,
        isolation_level,
        options,
    )


def prepare_update(
    io: FileIO,
    metadata: TableMetadata,
    filter_dsl: String,
    assignments_json: String,
    mode: String = String(""),
    options: ScanOptions = ScanOptions(),
) raises -> AppendResult:
    """`UPDATE t SET <assignments_json> WHERE <filter_dsl>`, as one prepared
    `overwrite` snapshot on `metadata`'s current snapshot. Raises when the
    filter matches nothing."""
    var planned = plan_update_where(
        io, metadata, filter_dsl, assignments_json, mode, String(""), options
    )
    return prepare_commit(
        io,
        metadata,
        OP_OVERWRITE,
        planned.files.copy(),
        Dict[String, String](),
    )


# ── MERGE ───────────────────────────────────────────────────────────────────
@fieldwise_init
struct MergeResult(Copyable, Movable, Writable):
    """What a merge did: table rows replaced, source rows appended."""

    var updated: Int64
    var inserted: Int64


struct MergeMatches(Copyable, Movable):
    """Which table rows a merge's source rows match, found on one snapshot.

    `plans[k]` is a data file and the positions of its matched rows;
    `sources[k][j]` is the source row that matched `plans[k].positions[j]`.
    """

    var plans: List[RowDelete]
    var sources: List[List[Int]]
    var source_rows: Int
    var matched: List[Bool]
    """Per source row: whether it matched at least one table row."""
    var filter_dsl: String
    """The source's keys as a filter (`in` per key column): what found the
    candidate files, and the merge's conflict-detection filter."""

    def __init__(out self, source_rows: Int, var filter_dsl: String):
        self.plans = []
        self.sources = []
        self.source_rows = source_rows
        self.matched = List[Bool](length=source_rows, fill=False)
        self.filter_dsl = filter_dsl^

    def updated(self) -> Int64:
        """Table rows replaced."""
        var n: Int64 = 0
        for k in range(len(self.plans)):
            n += Int64(len(self.plans[k].positions))
        return n

    def inserted(self) -> Int64:
        """Source rows appended: the ones that matched no table row."""
        var n: Int64 = 0
        for k in range(len(self.matched)):
            if not self.matched[k]:
                n += 1
        return n


def _key_ids(schema: Schema, on: List[String]) raises -> List[Int]:
    if len(on) == 0:
        raise Error("iceberg: a merge needs at least one key column")
    var out = List[Int]()
    for k in range(len(on)):
        var f = schema.find_by_name(on[k])
        if not schema.is_top_level(f.id):
            raise Error(
                "iceberg: a merge key must be a top-level column, not '"
                + f.name
                + "'"
            )
        ref t = schema.store.nodes[f.type]
        if t.kind != TK_PRIMITIVE or schema.store.is_variant(f.type):
            raise Error(
                "iceberg: a merge key must be a primitive column, not '"
                + f.name
                + "'"
            )
        for j in range(len(out)):
            if out[j] == f.id:
                raise Error("iceberg: merge key '" + f.name + "' given twice")
        out.append(f.id)
    return out^


def _append_row_key(a: ArrayData, r: Int, mut key: List[UInt8]) raises -> Bool:
    """Appends row `r` of `a` to a key; False when it is null, which equals
    nothing (SQL's `ON t.k = s.k`)."""
    if not a.is_valid(r):
        return False
    append_key(key, a, r)
    return True


def _key_filter(names: List[String], literals: List[List[String]]) -> String:
    """`["in", key, [...]]` per key column, and-ed: every table row that can
    match a source row matches it."""
    var parts = List[String]()
    for j in range(len(names)):
        var p = String('["in",') + json_quote(names[j]) + ",["
        for k in range(len(literals[j])):
            if k > 0:
                p += ","
            p += literals[j][k]
        p += "]]"
        parts.append(p^)
    if len(parts) == 1:
        return parts[0]
    var out = String('["and"')
    for j in range(len(parts)):
        out += ","
        out += parts[j]
    out += "]"
    return out^


def plan_merge_matches(
    scan: TableScan,
    batch: RecordBatch,
    on: List[String],
    options: ScanOptions = ScanOptions(),
) raises -> MergeMatches:
    """Which live table rows the source rows of `batch` match on the key
    columns `on`, on `scan`'s snapshot.

    A key with a null in it matches nothing. Two source rows with the same
    key are refused, as SQL refuses a MERGE whose target row matches more
    than one source row; two table rows with one key both match it. Only the
    files the keys' `in` filter cannot rule out are read, and of them only
    the key columns."""
    var schema = scan.metadata.schema()
    var key_ids = _key_ids(schema, on)
    var aligned = align_batch(batch, schema)
    var cols = schema.columns()
    var slots = List[Int]()
    var names = List[String]()
    for j in range(len(key_ids)):
        for k in range(len(cols)):
            if cols[k].id == key_ids[j]:
                slots.append(k)
                names.append(cols[k].name)
    var keys = Dict[String, Int]()
    var literals = List[List[String]]()
    var seen = List[Dict[String, Bool]]()
    for _ in range(len(key_ids)):
        literals.append(List[String]())
        seen.append(Dict[String, Bool]())
    var key = List[UInt8]()
    for r in range(batch.num_rows):
        key.clear()
        var whole = True
        for j in range(len(slots)):
            if not _append_row_key(aligned[slots[j]].node(), r, key):
                whole = False
                break
        if not whole:
            continue
        var h = hex_text(key)
        if h in keys:
            raise Error(
                "iceberg: the merge source has two rows with one key (rows "
                + String(keys[h])
                + " and "
                + String(r)
                + "); a table row can match one source row at most"
            )
        keys[h] = r
        for j in range(len(slots)):
            ref t = schema.store.nodes[cols[slots[j]].type]
            var lit = extract_datum(
                aligned[slots[j]].node(),
                r,
                t.prim,
                t.precision,
                t.scale,
                t.length,
            ).to_json()
            if lit not in seen[j]:
                seen[j][lit] = True
                literals[j].append(lit)

    var filter = String('["false"]')
    if len(keys) > 0:
        filter = _key_filter(names, literals)
    var out = MergeMatches(batch.num_rows, filter)
    if len(keys) == 0:
        return out^
    var planned = scan.filter(filter)
    var tasks = planned.plan_files()
    var mapping = planned.name_mapping()
    var done = Dict[String, Bool]()
    for k in range(len(tasks)):
        ref task = tasks[k]
        # A file split into several tasks is read whole, once.
        if task.data_file.file_path in done:
            continue
        done[task.data_file.file_path] = True
        var parts = read_data_file(
            scan.io,
            task.data_file,
            task.delete_files,
            task.data_sequence_number,
            _spec_of(scan.metadata, task.spec_id),
            schema,
            key_ids,
            [META_POS],
            mapping,
            task.residual,
            scan.case_sensitive,
            options,
        )
        var positions = List[UInt64]()
        var sources = List[Int]()
        for p in range(len(parts)):
            ref part = parts[p]
            if part.num_rows() == 0:
                continue
            var pos_at = -1
            var at = List[Int]()
            for j in range(len(key_ids)):
                for c in range(part.num_columns()):
                    if part.columns[c].field_id == key_ids[j]:
                        at.append(c)
                        break
            for c in range(part.num_columns()):
                if part.name(c) == META_POS:
                    pos_at = c
            if pos_at < 0 or len(at) != len(key_ids):
                raise Error("iceberg: a merge read no key or _pos column")
            for r in range(part.num_rows()):
                key.clear()
                var whole = True
                for j in range(len(at)):
                    if not _append_row_key(part.columns[at[j]].array(), r, key):
                        whole = False
                        break
                if not whole:
                    continue
                var h = hex_text(key)
                if h not in keys:
                    continue
                var s = keys[h]
                positions.append(
                    UInt64(int_at(part.columns[pos_at].array(), r))
                )
                sources.append(s)
                out.matched[s] = True
        if len(positions) == 0:
            continue
        out.plans.append(row_delete_for(scan, task, positions^, options))
        out.sources.append(sources^)
    return out^


def plan_merge(
    io: FileIO,
    metadata: TableMetadata,
    batch: RecordBatch,
    matches: MergeMatches,
    mode: String = String(""),
    isolation_level: String = String(""),
    options: ScanOptions = ScanOptions(),
) raises -> PlannedChange:
    """`MERGE INTO t USING batch ON <keys> WHEN MATCHED THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *`, with the rows `plan_merge_matches`
    found on `metadata`'s current snapshot, its files written, ready for
    `isolation.apply_planned`.

    `mode` overrides `write.merge.mode`, `isolation_level` overrides
    `write.merge.isolation-level` (`serializable` when unset). The
    conflict-detection filter is the source keys' (`MergeMatches.filter_dsl`).
    """
    var level = _level(isolation_level, metadata, True)
    var chosen = merge_mode_of(metadata.properties)
    if mode != "":
        chosen = _checked_mode(mode, String("the merge mode"))
    var n = batch.num_rows
    if n == 0:
        raise Error("iceberg: a merge needs at least one source row")
    if matches.source_rows != n:
        raise Error("iceberg: these merge matches are for another batch")
    var schema = metadata.schema()
    var lineage = metadata.format_version >= 3
    var mapping = NameMapping()

    # The surviving rows of each copy-on-write file, and each matched table
    # row's `_row_id`, in position order.
    var counts = List[Int](length=n, fill=0)
    var plan_ids = List[List[Int64]]()
    var batches = List[RecordBatch]()
    for k in range(len(matches.plans)):
        ref plan = matches.plans[k]
        var ids = List[Int64]()
        if lineage or chosen == MODE_COPY_ON_WRITE:
            var rows = split_rows(
                io,
                plan,
                schema,
                _spec_of(metadata, plan.task.spec_id),
                mapping,
                options,
                lineage,
            )
            if len(rows.matched_positions) != len(plan.positions):
                raise Error(
                    "iceberg: "
                    + plan.task.data_file.file_path
                    + " no longer holds the rows this merge matched"
                )
            if lineage:
                for c in range(rows.matched.num_columns()):
                    ref a = rows.matched.column(c)
                    if Int(a.field_id) != ROW_ID_FIELD_ID:
                        continue
                    for j in range(rows.matched.num_rows):
                        ids.append(int_at(a, j) if a.is_valid(j) else -1)
            if chosen == MODE_COPY_ON_WRITE and rows.kept.num_rows > 0:
                batches.append(rows.take_kept())
        plan_ids.append(ids^)
        for j in range(len(matches.sources[k])):
            counts[matches.sources[k][j]] += 1

    # Each source row's matches, grouped by source row.
    var offsets = List[Int](length=n + 1, fill=0)
    var rounds = 1
    for s in range(n):
        offsets[s + 1] = offsets[s] + counts[s]
        if counts[s] > rounds:
            rounds = counts[s]
    var fill = offsets.copy()
    var occ_ids = List[Int64](length=offsets[n], fill=-1)
    for k in range(len(matches.plans)):
        for j in range(len(matches.sources[k])):
            var s = matches.sources[k][j]
            if lineage and j < len(plan_ids[k]):
                occ_ids[fill[s]] = plan_ids[k][j]
            fill[s] += 1

    # The new rows: every source row once — carrying the `_row_id` of the
    # table row it replaces, or none when it is an insert — and again for
    # every further table row with its key. Usually one round.
    var source = batch_of_columns(align_batch(batch, schema))
    for r in range(rounds):
        var keep = List[Bool](length=n, fill=False)
        var kept = 0
        var row_ids = ColumnBuilder(
            META_ROW_ID, ROW_ID_FIELD_ID, P_LONG, 0, 0, 0, True
        )
        for s in range(n):
            if r > 0 and counts[s] <= r:
                continue
            keep[s] = True
            kept += 1
            if counts[s] > r and occ_ids[offsets[s] + r] >= 0:
                row_ids.add(Datum.long_(occ_ids[offsets[s] + r]))
            else:
                row_ids.add_null()
        if kept == 0:
            continue
        var round = RecordBatch()
        round.num_rows = kept
        for c in range(source.num_columns()):
            round.roots.append(
                filter_tree(
                    source.arena, source.roots[c], keep, kept, round.arena
                )
            )
        if lineage:
            round.roots.append(round.arena.add(row_ids.build()))
        batches.append(round^)

    var changes = _removal_changes(io, metadata, matches.plans, chosen, options)
    var written = write_rows(io, metadata, batches)
    for k in range(len(written)):
        changes.added_data.append(written[k].copy())
    changes.added_data_spec_id = metadata.default_spec_id
    var check = _row_level_check(
        metadata, matches.plans, matches.filter_dsl, level, chosen, changes
    )
    return PlannedChange(OP_OVERWRITE, changes^, check^)


def plan_merge_on(
    io: FileIO,
    metadata: TableMetadata,
    batch: RecordBatch,
    on: List[String],
    mode: String = String(""),
    isolation_level: String = String(""),
    options: ScanOptions = ScanOptions(),
) raises -> PlannedChange:
    """`plan_merge_matches` then `plan_merge`, on `metadata`'s current
    snapshot."""
    var matches = plan_merge_matches(
        TableScan(metadata.copy(), io.copy()), batch, on, options
    )
    return plan_merge(
        io, metadata, batch, matches, mode, isolation_level, options
    )


def prepare_merge(
    io: FileIO,
    metadata: TableMetadata,
    batch: RecordBatch,
    on: List[String],
    mode: String = String(""),
    options: ScanOptions = ScanOptions(),
) raises -> AppendResult:
    """`MERGE INTO t USING batch ON <on>` (upsert), as one prepared
    `overwrite` snapshot on `metadata`'s current snapshot."""
    var planned = plan_merge_on(
        io, metadata, batch, on, mode, String(""), options
    )
    return prepare_commit(
        io,
        metadata,
        OP_OVERWRITE,
        planned.files.copy(),
        Dict[String, String](),
    )
