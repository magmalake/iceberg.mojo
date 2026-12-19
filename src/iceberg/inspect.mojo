"""Metadata tables: a table's own metadata as Arrow record batches.

The same views Java's metadata tables and PyIceberg's `table.inspect` give,
with their column names and Arrow types, so a batch goes out over the C Data
Interface exactly like a scan's does:

| table | one row per | from |
|---|---|---|
| `snapshots` | snapshot | the table metadata |
| `history` | `snapshot-log` entry | the table metadata |
| `refs` | branch or tag | the table metadata |
| `metadata_log_entries` | `metadata-log` entry, plus the current file | the table metadata |
| `manifests` | manifest of the current snapshot | the manifest list |
| `files` | live data or delete file of the current snapshot | the manifests |

```mojo
from iceberg.inspect import metadata_table, batch_json

var batch = metadata_table("files", table.metadata, table.io,
                           table.metadata_location)
print(batch_json(batch))
```

`files` has a `partition` struct with one field per partition field of
*every* spec the table has had, ordered by partition field id — the union,
as Java and PyIceberg build it — and a file written under an older spec has
nulls in the fields its spec did not have. PyIceberg's `readable_metrics`
column is not produced.

The column types follow PyIceberg 0.11.1 to the letter, including where it
differs from what the Iceberg types alone would suggest: the commit times are
`timestamp[ms]` with no time zone, `content` is `int8`, `refs.type` and
`files.file_format` are dictionary-encoded strings, and strings inside
`partition` are `large_string`.
"""

from std.memory import bitcast

from arrow_mlake.arrow import (
    AT_BINARY,
    AT_BOOL,
    AT_DATE32,
    AT_DECIMAL128,
    AT_DICTIONARY,
    AT_FIXED_SIZE_BINARY,
    AT_FLOAT32,
    AT_FLOAT64,
    AT_INT8,
    AT_INT16,
    AT_INT32,
    AT_INT64,
    AT_LARGE_BINARY,
    AT_LARGE_LIST,
    AT_LARGE_UTF8,
    AT_LIST,
    AT_MAP,
    AT_NULL,
    AT_STRUCT,
    AT_TIME32,
    AT_TIME64,
    AT_TIMESTAMP,
    AT_UTF8,
    TU_MICRO,
    TU_MILLI,
    TU_NANO,
    ArrayArena,
    ArrayData,
    ArrowType,
    bit_set,
    load_f32,
    load_f64,
    load_i32,
    load_i64,
)
from arrow_mlake.batch import RecordBatch
from parquet.variant import VARIANT_EXTENSION

from .batch import finish_tree
from .io import FileIO
from .json import format_double, json_quote
from .kernels import arrow_type_for, decimal_le16
from .manifest import (
    MANIFEST_CONTENT_DATA,
    MANIFEST_CONTENT_DELETES,
    ManifestFile,
    read_manifest_bytes,
    read_manifest_list_io,
    read_manifest_metric_keys,
)
from .metadata import MAIN_BRANCH, TableMetadata
from .transforms import PartitionField, PartitionSpec
from .types import P_BINARY, P_FIXED
from .values import Datum, datum_from_bytes_prim
from .variant import variant_cell_json
from .write import human_partition_value

comptime METADATA_TABLES = String(
    "snapshots,history,refs,metadata_log_entries,manifests,files"
)
"""Every name `metadata_table` answers to, comma-separated."""

comptime _ITEM = String("item")
"""pyarrow's name for a list's element field (`pa.list_`)."""


# ── the entry point ─────────────────────────────────────────────────────────
def metadata_table(
    name: String,
    metadata: TableMetadata,
    io: FileIO,
    metadata_location: String,
) raises -> RecordBatch:
    """The metadata table called `name`, one of `METADATA_TABLES`.

    `io` reads the manifest list and the manifests (for `manifests` and
    `files`); `metadata_location` is the current metadata file, which is the
    last row of `metadata_log_entries`.
    """
    if name == "snapshots":
        return snapshots_table(metadata)
    if name == "history":
        return history_table(metadata)
    if name == "refs":
        return refs_table(metadata)
    if name == "metadata_log_entries":
        return metadata_log_entries_table(metadata, metadata_location)
    if name == "manifests":
        return manifests_table(metadata, io)
    if name == "files":
        return files_table(metadata, io)
    raise Error(
        "iceberg: no metadata table '"
        + name
        + "'; there are "
        + METADATA_TABLES
    )


# ── the tables ──────────────────────────────────────────────────────────────
def snapshots_table(m: TableMetadata) raises -> RecordBatch:
    """`committed_at`, `snapshot_id`, `parent_id`, `operation`,
    `manifest_list`, `summary` — one row per snapshot, in metadata order.

    `summary` is the snapshot summary without `operation`, which has its own
    column. A snapshot with no summary at all (v1 allows it) has a null
    `operation` and a null `summary`."""
    var b = _Builder()
    var committed_at = b.column(_ms_timestamp(), "committed_at", False)
    var snapshot_id = b.column(ArrowType(AT_INT64), "snapshot_id", False)
    var parent_id = b.column(ArrowType(AT_INT64), "parent_id", True)
    var operation = b.column(ArrowType(AT_UTF8), "operation", True)
    var manifest_list = b.column(ArrowType(AT_UTF8), "manifest_list", False)
    var summary = b.map_column(
        "summary", ArrowType(AT_UTF8), ArrowType(AT_UTF8), True
    )
    for ref s in m.snapshots:
        b.int(committed_at, s.timestamp_ms)
        b.int(snapshot_id, s.snapshot_id)
        b.opt_int(parent_id, s.parent_snapshot_id, s.has_parent)
        var has_summary = len(s.summary) > 0
        if has_summary:
            b.str(operation, s.operation())
        else:
            b.null(operation)
        b.str(manifest_list, s.manifest_list)
        if has_summary:
            var entries = b.open(summary)
            for e in s.summary.items():
                if e.key == "operation":
                    continue
                b.entry(entries)
                b.str(b.key_of(entries), e.key)
                b.str(b.value_of(entries), e.value)
            b.close(summary)
        else:
            b.null(summary)
        b.row()
    return b^.finish()


def history_table(m: TableMetadata) raises -> RecordBatch:
    """`made_current_at`, `snapshot_id`, `parent_id`, `is_current_ancestor`
    — one row per `snapshot-log` entry, oldest first."""
    var ancestors = _current_ancestors(m)
    var b = _Builder()
    var made_current_at = b.column(_ms_timestamp(), "made_current_at", False)
    var snapshot_id = b.column(ArrowType(AT_INT64), "snapshot_id", False)
    var parent_id = b.column(ArrowType(AT_INT64), "parent_id", True)
    var is_ancestor = b.column(ArrowType(AT_BOOL), "is_current_ancestor", False)
    for ref e in m.snapshot_log:
        b.int(made_current_at, e.timestamp_ms)
        b.int(snapshot_id, e.snapshot_id)
        var k = m.snapshot_index(e.snapshot_id)
        if k >= 0:
            ref s = m.snapshots[k]
            b.opt_int(parent_id, s.parent_snapshot_id, s.has_parent)
        else:
            b.null(parent_id)
        b.bool(is_ancestor, e.snapshot_id in ancestors)
        b.row()
    return b^.finish()


def refs_table(m: TableMetadata) raises -> RecordBatch:
    """`name`, `type` (`BRANCH` or `TAG`), `snapshot_id` and the three
    retention settings — one row per ref.

    A table with a current snapshot and no `main` in `refs` gets a `main`
    branch row for it, last: the spec says `current-snapshot-id` *is* the
    head of `main`, and PyIceberg and Java both add it."""
    var b = _Builder()
    var name = b.column(ArrowType(AT_UTF8), "name", False)
    var type = b.dictionary_column("type", False)
    var snapshot_id = b.column(ArrowType(AT_INT64), "snapshot_id", False)
    var max_ref_age = b.column(
        ArrowType(AT_INT64), "max_reference_age_in_ms", True
    )
    var min_snapshots = b.column(
        ArrowType(AT_INT32), "min_snapshots_to_keep", True
    )
    var max_snapshot_age = b.column(
        ArrowType(AT_INT64), "max_snapshot_age_in_ms", True
    )
    var has_main = False
    for ref r in m.refs:
        if r.name == MAIN_BRANCH:
            has_main = True
        b.str(name, r.name)
        b.dict_str(type, r.type.upper())
        b.int(snapshot_id, r.snapshot_id)
        b.opt_int(max_ref_age, r.max_ref_age_ms, r.has_max_ref_age_ms)
        b.opt_int(
            min_snapshots,
            r.min_snapshots_to_keep,
            r.has_min_snapshots_to_keep,
        )
        b.opt_int(
            max_snapshot_age, r.max_snapshot_age_ms, r.has_max_snapshot_age_ms
        )
        b.row()
    if not has_main and m.has_current_snapshot and m.current_snapshot_id >= 0:
        b.str(name, MAIN_BRANCH)
        b.dict_str(type, "BRANCH")
        b.int(snapshot_id, m.current_snapshot_id)
        b.null(max_ref_age)
        b.null(min_snapshots)
        b.null(max_snapshot_age)
        b.row()
    return b^.finish()


def metadata_log_entries_table(
    m: TableMetadata, metadata_location: String
) raises -> RecordBatch:
    """`timestamp`, `file`, `latest_snapshot_id`, `latest_schema_id`,
    `latest_sequence_number` — one row per `metadata-log` entry and a last
    one for the current metadata file (`metadata_location`, stamped with
    `last-updated-ms`).

    The `latest_*` columns describe the snapshot that was current at that
    moment by `snapshot-log`, and are null when none was (or it has expired).
    """
    var b = _Builder()
    var timestamp = b.column(_ms_timestamp(), "timestamp", False)
    var file = b.column(ArrowType(AT_UTF8), "file", False)
    var snapshot_id = b.column(ArrowType(AT_INT64), "latest_snapshot_id", True)
    var schema_id = b.column(ArrowType(AT_INT32), "latest_schema_id", True)
    var sequence = b.column(ArrowType(AT_INT64), "latest_sequence_number", True)
    var n = len(m.metadata_log)
    for k in range(n + 1):
        var ts = m.last_updated_ms
        var path = metadata_location
        if k < n:
            ts = m.metadata_log[k].timestamp_ms
            path = m.metadata_log[k].metadata_file
        b.int(timestamp, ts)
        b.str(file, path)
        var at = _snapshot_at(m, ts)
        if at >= 0:
            ref s = m.snapshots[at]
            b.int(snapshot_id, s.snapshot_id)
            b.opt_int(schema_id, Int64(s.schema_id), s.has_schema_id)
            b.int(sequence, s.sequence_number)
        else:
            b.null(snapshot_id)
            b.null(schema_id)
            b.null(sequence)
        b.row()
    return b^.finish()


def manifests_table(m: TableMetadata, io: FileIO) raises -> RecordBatch:
    """One row per manifest in the current snapshot's manifest list.

    The file counts are split by content, as in Java: a data manifest's
    counts land in the `*_data_files_count` columns and zeros in the
    `*_delete_files_count` ones, and the other way round. Each
    `partition_summaries` element carries its bounds as human-readable
    strings, the way the partition path would spell them."""
    var b = _Builder()
    var content = b.column(ArrowType(AT_INT8), "content", False)
    var path = b.column(ArrowType(AT_UTF8), "path", False)
    var length = b.column(ArrowType(AT_INT64), "length", False)
    var spec_id = b.column(ArrowType(AT_INT32), "partition_spec_id", False)
    var added_snapshot = b.column(
        ArrowType(AT_INT64), "added_snapshot_id", False
    )
    var counts = List[Int]()
    for c in [
        "added_data_files_count",
        "existing_data_files_count",
        "deleted_data_files_count",
        "added_delete_files_count",
        "existing_delete_files_count",
        "deleted_delete_files_count",
    ]:
        counts.append(b.column(ArrowType(AT_INT32), c, False))
    var summary_fields = List[Int]()
    summary_fields.append(b.leaf(ArrowType(AT_BOOL), "contains_null", False))
    summary_fields.append(b.leaf(ArrowType(AT_BOOL), "contains_nan", True))
    summary_fields.append(b.leaf(ArrowType(AT_UTF8), "lower_bound", True))
    summary_fields.append(b.leaf(ArrowType(AT_UTF8), "upper_bound", True))
    var summary = b.struct_leaf(_ITEM, summary_fields, True)
    var summaries = b.list_column("partition_summaries", summary, False)

    var schema = m.schema()
    for mf in _current_manifests(m, io):
        b.int(content, Int64(mf.content))
        b.str(path, mf.manifest_path)
        b.int(length, mf.manifest_length)
        b.int(spec_id, Int64(mf.partition_spec_id))
        b.int(added_snapshot, mf.added_snapshot_id)
        var data = mf.content == MANIFEST_CONTENT_DATA
        var deletes = mf.content == MANIFEST_CONTENT_DELETES
        var values: List[Int] = [
            mf.added_files_count,
            mf.existing_files_count,
            mf.deleted_files_count,
        ]
        for k in range(3):
            b.int(counts[k], Int64(values[k] if data else 0))
            b.int(counts[k + 3], Int64(values[k] if deletes else 0))
        _ = b.open(summaries)
        if len(mf.partitions) > 0:
            var spec = m.spec_by_id(mf.partition_spec_id)
            var ptype = spec.partition_type(schema)
            ref root = ptype.store.nodes[ptype.root]
            for k in range(len(mf.partitions)):
                ref fs = mf.partitions[k]
                b.valid(summary)
                b.bool(summary_fields[0], fs.contains_null)
                b.opt_bool(
                    summary_fields[1], fs.contains_nan, fs.has_contains_nan
                )
                var kind = spec.fields[k].transform.kind
                ref t = ptype.store.nodes[root.fields[k].type]
                for side in range(2):
                    var node = summary_fields[2 + side]
                    var has = fs.has_lower if side == 0 else fs.has_upper
                    if not has:
                        b.null(node)
                        continue
                    var raw = (
                        fs.lower_bound.copy() if side
                        == 0 else fs.upper_bound.copy()
                    )
                    if len(raw) == 0:
                        b.null(node)
                        continue
                    var d = datum_from_bytes_prim(
                        t.prim, t.precision, t.scale, t.length, raw
                    )
                    b.str(node, _human_bound(d, kind))
        b.close(summaries)
        b.row()
    return b^.finish()


def files_table(m: TableMetadata, io: FileIO) raises -> RecordBatch:
    """One row per live data or delete file of the current snapshot, in
    manifest-list order and then manifest order (`DELETED` entries are left
    out).

    The metric maps are keyed by field id in the order the manifest lists
    them (`read_manifest_metric_keys`); a file with no metrics has an empty map. `equality_ids` is null for
    a file without any, and `key_metadata` and `sort_order_id` are null when
    the manifest leaves them out."""
    var schema = m.schema()
    var all_parts = _partition_union(m)
    var ptype = all_parts.partition_type(schema)
    ref proot = ptype.store.nodes[ptype.root]

    var b = _Builder()
    var content = b.column(ArrowType(AT_INT8), "content", False)
    var file_path = b.column(ArrowType(AT_UTF8), "file_path", False)
    var file_format = b.dictionary_column("file_format", False)
    var spec_id = b.column(ArrowType(AT_INT32), "spec_id", False)
    var part_fields = List[Int]()
    for k in range(len(proot.fields)):
        ref f = proot.fields[k]
        ref t = ptype.store.nodes[f.type]
        part_fields.append(
            b.leaf(
                _partition_arrow_type(t.prim, t.precision, t.scale, t.length),
                f.name,
                True,
            )
        )
    var partition = b.struct_column("partition", part_fields, False)
    var record_count = b.column(ArrowType(AT_INT64), "record_count", False)
    var file_size = b.column(ArrowType(AT_INT64), "file_size_in_bytes", False)
    var column_sizes = _id_map(b, "column_sizes", ArrowType(AT_INT64))
    var value_counts = _id_map(b, "value_counts", ArrowType(AT_INT64))
    var null_counts = _id_map(b, "null_value_counts", ArrowType(AT_INT64))
    var nan_counts = _id_map(b, "nan_value_counts", ArrowType(AT_INT64))
    var lower_bounds = _id_map(b, "lower_bounds", ArrowType(AT_BINARY))
    var upper_bounds = _id_map(b, "upper_bounds", ArrowType(AT_BINARY))
    var key_metadata = b.column(ArrowType(AT_BINARY), "key_metadata", True)
    var split_offsets = b.list_column(
        "split_offsets", b.leaf(ArrowType(AT_INT64), _ITEM, True), True
    )
    var equality_ids = b.list_column(
        "equality_ids", b.leaf(ArrowType(AT_INT32), _ITEM, True), True
    )
    var sort_order_id = b.column(ArrowType(AT_INT32), "sort_order_id", True)

    var maps = [
        value_counts,
        null_counts,
        nan_counts,
        lower_bounds,
        upper_bounds,
    ]
    for mf in _current_manifests(m, io):
        var data = io.read_all(mf.manifest_path)
        var manifest = read_manifest_bytes(data.copy(), mf)
        var keys = read_manifest_metric_keys(data^, mf)
        var spec = m.spec_by_id(mf.partition_spec_id)
        # Where each of this spec's fields sits in the union struct.
        var slot = List[Int]()
        for k in range(len(spec.fields)):
            slot.append(all_parts.field_index(spec.fields[k].field_id))
        for e_at in range(len(manifest.entries)):
            ref e = manifest.entries[e_at]
            if not e.is_live():
                continue
            ref df = e.data_file
            b.int(content, Int64(df.content))
            b.str(file_path, df.file_path)
            b.dict_str(file_format, df.file_format.upper())
            b.int(spec_id, Int64(mf.partition_spec_id))
            b.valid(partition)
            for u in range(len(part_fields)):
                var d = Datum.none()
                for k in range(len(slot)):
                    if slot[k] == u and k < len(df.partition):
                        d = df.partition[k].copy()
                b.datum(part_fields[u], d)
            b.int(record_count, df.record_count)
            b.int(file_size, df.file_size_in_bytes)

            # Each map in the manifest's own order: `keys[e][j]` lists map
            # j's field ids for entry e, and the values come from `df` by id.
            ref ids = keys[e_at]
            var entries = b.open(column_sizes)
            for fid in ids[0]:
                for ref c in df.column_sizes:
                    if c.field_id == fid:
                        b.entry(entries)
                        b.int(b.key_of(entries), Int64(fid))
                        b.int(b.value_of(entries), c.value_count)
                        break
            b.close(column_sizes)
            for which in range(5):
                var col = maps[which]
                entries = b.open(col)
                for fid in ids[which + 1]:
                    var at = -1
                    for k in range(len(df.metrics)):
                        if df.metrics[k].field_id == fid:
                            at = k
                            break
                    if at < 0:
                        continue
                    ref c = df.metrics[at]
                    b.entry(entries)
                    b.int(b.key_of(entries), Int64(fid))
                    if which == 0:
                        b.int(b.value_of(entries), c.value_count)
                    elif which == 1:
                        b.int(b.value_of(entries), c.null_value_count)
                    elif which == 2:
                        b.int(b.value_of(entries), c.nan_value_count)
                    elif which == 3:
                        b.bytes(b.value_of(entries), Span(c.lower_bound))
                    else:
                        b.bytes(b.value_of(entries), Span(c.upper_bound))
                b.close(col)

            if df.has_key_metadata:
                b.bytes(key_metadata, Span(df.key_metadata))
            else:
                b.null(key_metadata)
            var offsets = b.open(split_offsets)
            for o in df.split_offsets:
                b.int(offsets, o)
            b.close(split_offsets)
            if len(df.equality_ids) > 0:
                var ids = b.open(equality_ids)
                for i in df.equality_ids:
                    b.int(ids, Int64(i))
                b.close(equality_ids)
            else:
                b.null(equality_ids)
            b.opt_int(
                sort_order_id, Int64(df.sort_order_id), df.has_sort_order_id
            )
            b.row()
    return b^.finish()


# ── what the tables share ───────────────────────────────────────────────────
def _ms_timestamp() -> ArrowType:
    var t = ArrowType(AT_TIMESTAMP)
    t.unit = TU_MILLI
    return t^


def _id_map(mut b: _Builder, name: String, var value: ArrowType) -> Int:
    return b.map_column(name, ArrowType(AT_INT32), value^, True)


def _current_ancestors(m: TableMetadata) -> List[Int64]:
    """The current snapshot and its ancestors, as far as they still exist."""
    var out = List[Int64]()
    if not m.has_current_snapshot or m.current_snapshot_id < 0:
        return out^
    var k = m.snapshot_index(m.current_snapshot_id)
    while k >= 0:
        ref s = m.snapshots[k]
        out.append(s.snapshot_id)
        if not s.has_parent or len(out) > len(m.snapshots):
            break
        k = m.snapshot_index(s.parent_snapshot_id)
    return out^


def _snapshot_at(m: TableMetadata, timestamp_ms: Int64) -> Int:
    """The index of the snapshot `snapshot-log` says was current at
    `timestamp_ms` — the last entry at or before it — or -1."""
    var k = len(m.snapshot_log) - 1
    while k >= 0:
        if m.snapshot_log[k].timestamp_ms <= timestamp_ms:
            return m.snapshot_index(m.snapshot_log[k].snapshot_id)
        k -= 1
    return -1


def _current_manifests(
    m: TableMetadata, io: FileIO
) raises -> List[ManifestFile]:
    if not m.has_current_snapshot or m.current_snapshot_id < 0:
        return List[ManifestFile]()
    var s = m.current_snapshot()
    if s.manifest_list == "":
        raise Error(
            "iceberg: snapshot "
            + String(s.snapshot_id)
            + " lists its manifests inline (v1), which the metadata tables"
            " do not read"
        )
    return read_manifest_list_io(io, s.manifest_list)


def _partition_union(m: TableMetadata) -> PartitionSpec:
    """Every partition field of every spec, by field id, ascending; where two
    specs share a field id the later spec's field wins, as in PyIceberg."""
    var fields = List[PartitionField]()
    for ref spec in m.partition_specs:
        for ref f in spec.fields:
            var at = -1
            for k in range(len(fields)):
                if fields[k].field_id == f.field_id:
                    at = k
            if at >= 0:
                fields[at] = f.copy()
            else:
                fields.append(f.copy())
    # Insertion sort: a table has a handful of partition fields.
    for i in range(1, len(fields)):
        var j = i
        while j > 0 and fields[j - 1].field_id > fields[j].field_id:
            fields.swap_elements(j - 1, j)
            j -= 1
    return PartitionSpec(-1, fields^)


def _partition_arrow_type(
    prim: UInt8, precision: Int, scale: Int, length: Int
) raises -> ArrowType:
    """The Arrow type of one partition value, as PyIceberg's
    `schema_to_pyarrow` spells it: strings and binary are the `large_`
    kinds."""
    var t = arrow_type_for(prim, precision, scale, length)
    if t.id == AT_UTF8:
        return ArrowType(AT_LARGE_UTF8)
    if t.id == AT_BINARY:
        return ArrowType(AT_LARGE_BINARY)
    return t^


comptime _B64 = String(
    "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"
)


def _base64(b: List[UInt8]) -> String:
    var out = String()
    var k = 0
    while k < len(b):
        var n = min(3, len(b) - k)
        var v = Int(b[k]) << 16
        if n > 1:
            v |= Int(b[k + 1]) << 8
        if n > 2:
            v |= Int(b[k + 2])
        for j in range(4):
            if j <= n:
                out += String(_B64[byte=(v >> (18 - 6 * j)) & 0x3F])
            else:
                out += "="
        k += 3
    return out^


def _human_bound(d: Datum, transform_kind: UInt8) raises -> String:
    """A partition bound as the partition path spells it, except binary,
    which PyIceberg writes as base64 rather than hex."""
    if d.valid and (d.kind == P_BINARY or d.kind == P_FIXED):
        return _base64(d.b)
    return human_partition_value(d, transform_kind)


# ── building the arrays ─────────────────────────────────────────────────────
struct _Builder(Movable):
    """Appends rows to a set of Arrow arrays in one arena.

    Every array is an index into `arena`. A top-level column takes exactly one
    value per row; a child of a struct, list or map takes its values when its
    parent is opened. Nothing here checks that a row filled every column:
    `finish` does, once, by length."""

    var arena: ArrayArena
    var roots: List[Int]
    var rows: Int

    def __init__(out self):
        self.arena = ArrayArena()
        self.roots = []
        self.rows = 0

    def __init__(out self, *, deinit move: Self):
        self.arena = move.arena^
        self.roots = move.roots^
        self.rows = move.rows

    # ── shape ──────────────────────────────────────────────────────────────
    def leaf(mut self, var t: ArrowType, name: String, nullable: Bool) -> Int:
        """An array that is not (yet) a column: a child to hang somewhere."""
        var a = ArrayData(t^, name)
        a.nullable = nullable
        if a.type.id == AT_LARGE_UTF8 or a.type.id == AT_LARGE_BINARY:
            a.large_offsets.append(0)
        elif (
            a.type.id == AT_UTF8
            or a.type.id == AT_BINARY
            or a.type.id == AT_LIST
            or a.type.id == AT_MAP
        ):
            a.offsets.append(0)
        return self.arena.add(a^)

    def column(mut self, var t: ArrowType, name: String, nullable: Bool) -> Int:
        var n = self.leaf(t^, name, nullable)
        self.roots.append(n)
        return n

    def struct_leaf(
        mut self, name: String, children: List[Int], nullable: Bool
    ) -> Int:
        var n = self.leaf(ArrowType(AT_STRUCT), name, nullable)
        self.arena.nodes[n].children = children.copy()
        return n

    def struct_column(
        mut self, name: String, children: List[Int], nullable: Bool
    ) -> Int:
        var n = self.struct_leaf(name, children, nullable)
        self.roots.append(n)
        return n

    def list_column(
        mut self, name: String, element: Int, nullable: Bool
    ) -> Int:
        var n = self.leaf(ArrowType(AT_LIST), name, nullable)
        self.arena.nodes[n].children = [element]
        self.roots.append(n)
        return n

    def map_column(
        mut self,
        name: String,
        var key: ArrowType,
        var value: ArrowType,
        nullable: Bool,
    ) -> Int:
        """A `map<key, value>` column: `entries` struct of a non-null `key`
        and a nullable `value`, as `pa.map_` makes it."""
        var k = self.leaf(key^, "key", False)
        var v = self.leaf(value^, "value", True)
        var entries = self.struct_leaf("entries", [k, v], False)
        var n = self.leaf(ArrowType(AT_MAP), name, nullable)
        self.arena.nodes[n].children = [entries]
        self.roots.append(n)
        return n

    def dictionary_column(mut self, name: String, nullable: Bool) -> Int:
        """A `dictionary<values=string, indices=int32>` column."""
        var values = self.leaf(ArrowType(AT_UTF8), "", False)
        var n = self.leaf(ArrowType(AT_DICTIONARY), name, nullable)
        self.arena.nodes[n].type.index_id = AT_INT32
        self.arena.nodes[n].children = [values]
        self.roots.append(n)
        return n

    # ── values ─────────────────────────────────────────────────────────────
    def valid(mut self, n: Int):
        """One more slot in `n`, present. The value itself is the caller's."""
        ref a = self.arena.nodes[n]
        bit_set(a.validity, a.length, True)
        a.length += 1

    def null(mut self, n: Int):
        """One null slot in `n`, with whatever placeholder its layout needs;
        a struct's children get a null each, so they stay aligned."""
        var t = self.arena.nodes[n].type.id
        var kids = self.arena.nodes[n].children.copy()
        ref a = self.arena.nodes[n]
        var r = a.length
        bit_set(a.validity, r, False)
        a.null_count += 1
        a.length = r + 1
        if t == AT_LARGE_UTF8 or t == AT_LARGE_BINARY:
            a.large_offsets.append(Int64(len(a.values)))
        elif t == AT_UTF8 or t == AT_BINARY:
            a.offsets.append(Int32(len(a.values)))
        elif t == AT_LIST or t == AT_MAP:
            a.offsets.append(a.offsets[len(a.offsets) - 1])
        elif t == AT_BOOL:
            while len(a.values) <= r // 8:
                a.values.append(0)
        elif t == AT_STRUCT:
            for k in kids:
                self.null(k)
        elif t == AT_DICTIONARY:
            _put_le(a.values, 0, 4)
        elif t != AT_NULL:
            for _ in range(a.type.fixed_width()):
                a.values.append(0)

    def int(mut self, n: Int, v: Int64):
        """An integer, a date or a timestamp, at the array's own width."""
        self.valid(n)
        ref a = self.arena.nodes[n]
        # A dictionary array's values are its int32 indices.
        var width = 4 if a.type.id == AT_DICTIONARY else a.type.fixed_width()
        _put_le(a.values, UInt64(v), width)

    def opt_int(mut self, n: Int, v: Int64, present: Bool):
        if present:
            self.int(n, v)
        else:
            self.null(n)

    def bool(mut self, n: Int, v: Bool):
        var r = self.arena.nodes[n].length
        self.valid(n)
        ref a = self.arena.nodes[n]
        while len(a.values) <= r // 8:
            a.values.append(0)
        if v:
            a.values[r // 8] |= UInt8(1) << UInt8(r % 8)

    def opt_bool(mut self, n: Int, v: Bool, present: Bool):
        if present:
            self.bool(n, v)
        else:
            self.null(n)

    def bytes(mut self, n: Int, v: Span[UInt8, _]):
        self.valid(n)
        ref a = self.arena.nodes[n]
        a.values.extend(v)
        if a.type.id == AT_LARGE_UTF8 or a.type.id == AT_LARGE_BINARY:
            a.large_offsets.append(Int64(len(a.values)))
        else:
            a.offsets.append(Int32(len(a.values)))

    def str(mut self, n: Int, v: String):
        self.bytes(n, v.as_bytes())

    def dict_str(mut self, n: Int, v: String):
        """A value of a dictionary column: its index, adding it to the
        dictionary the first time it is seen."""
        var values = self.arena.nodes[n].children[0]
        var index = -1
        ref d = self.arena.nodes[values]
        var bytes = v.as_bytes()
        for k in range(d.length):
            var lo = Int(d.offsets[k])
            var hi = Int(d.offsets[k + 1])
            if hi - lo != len(bytes):
                continue
            var same = True
            for j in range(hi - lo):
                if d.values[lo + j] != bytes[j]:
                    same = False
                    break
            if same:
                index = k
                break
        if index < 0:
            index = d.length
            self.str(values, v)
        self.int(n, Int64(index))

    def datum(mut self, n: Int, d: Datum) raises:
        """One partition value, into an array typed by `_partition_arrow_type`.
        """
        if not d.valid:
            self.null(n)
            return
        var t = self.arena.nodes[n].type.id
        if t == AT_BOOL:
            self.bool(n, d.i != 0)
        elif t == AT_LARGE_UTF8 or t == AT_UTF8:
            self.str(n, d.s)
        elif t == AT_LARGE_BINARY or t == AT_BINARY:
            self.bytes(n, Span(d.b))
        elif t == AT_FIXED_SIZE_BINARY:
            self.valid(n)
            ref a = self.arena.nodes[n]
            for k in range(a.type.byte_width):
                a.values.append(d.b[k] if k < len(d.b) else 0)
        elif t == AT_DECIMAL128:
            self.valid(n)
            self.arena.nodes[n].values.extend(Span(decimal_le16(d)))
        elif t == AT_FLOAT32:
            self.valid(n)
            var bits = UInt64(UInt32(bitcast[DType.uint32](Float32(d.f))))
            _put_le(self.arena.nodes[n].values, bits, 4)
        elif t == AT_FLOAT64:
            self.valid(n)
            _put_le(self.arena.nodes[n].values, bitcast[DType.uint64](d.f), 8)
        else:
            self.int(n, d.i)

    # ── containers ─────────────────────────────────────────────────────────
    def open(mut self, n: Int) -> Int:
        """Start a present list or map value in `n`; returns the child to
        append its elements (a list) or entries (a map) to. `close` ends it.
        """
        self.valid(n)
        return self.arena.nodes[n].children[0]

    def close(mut self, n: Int):
        var child = self.arena.nodes[n].children[0]
        var end = self.arena.nodes[child].length
        self.arena.nodes[n].offsets.append(Int32(end))

    def entry(mut self, entries: Int):
        """One more map entry; fill `key_of` and `value_of` next."""
        self.valid(entries)

    def key_of(self, entries: Int) -> Int:
        return self.arena.nodes[entries].children[0]

    def value_of(self, entries: Int) -> Int:
        return self.arena.nodes[entries].children[1]

    def row(mut self):
        self.rows += 1

    def finish(deinit self) raises -> RecordBatch:
        var batch = RecordBatch()
        batch.arena = self.arena^
        batch.num_rows = self.rows
        for n in self.roots:
            if batch.arena.nodes[n].length != self.rows:
                raise Error(
                    "iceberg.inspect: column '"
                    + batch.arena.nodes[n].name
                    + "' has "
                    + String(batch.arena.nodes[n].length)
                    + " values for "
                    + String(self.rows)
                    + " rows"
                )
            finish_tree(batch.arena, n)
        batch.roots = self.roots^
        return batch^


def _put_le(mut out: List[UInt8], v: UInt64, width: Int):
    for k in range(width):
        out.append(UInt8((v >> UInt64(8 * k)) & 0xFF))


# ── reading them back: types and cells as text ──────────────────────────────
def arrow_type_name(arena: ArrayArena, n: Int) -> String:
    """The type of array `n`, spelled the way pyarrow's `str(type)` spells
    it — `int64`, `timestamp[ms]`, `map<int32, binary>`,
    `list<item: struct<contains_null: bool not null, …>>`."""
    ref a = arena.nodes[n]
    var id = a.type.id
    if id == AT_NULL:
        return "null"
    if id == AT_BOOL:
        return "bool"
    if id == AT_INT8:
        return "int8"
    if id == AT_INT16:
        return "int16"
    if id == AT_INT32:
        return "int32"
    if id == AT_INT64:
        return "int64"
    if id == AT_FLOAT32:
        return "float"
    if id == AT_FLOAT64:
        return "double"
    if id == AT_UTF8:
        return "string"
    if id == AT_LARGE_UTF8:
        return "large_string"
    if id == AT_BINARY:
        return "binary"
    if id == AT_LARGE_BINARY:
        return "large_binary"
    if id == AT_FIXED_SIZE_BINARY:
        return "fixed_size_binary[" + String(a.type.byte_width) + "]"
    if id == AT_DECIMAL128:
        return (
            "decimal128("
            + String(a.type.precision)
            + ", "
            + String(a.type.scale)
            + ")"
        )
    if id == AT_DATE32:
        return "date32[day]"
    if id == AT_TIME32 or id == AT_TIME64:
        return (
            ("time32[" if id == AT_TIME32 else "time64[")
            + _unit(a.type.unit)
            + "]"
        )
    if id == AT_TIMESTAMP:
        var s = "timestamp[" + _unit(a.type.unit)
        if a.type.tz != "":
            s += ", tz=" + a.type.tz
        return s + "]"
    if id == AT_LIST or id == AT_LARGE_LIST:
        return (
            ("list<" if id == AT_LIST else "large_list<")
            + _field_name(arena, a.children[0])
            + ">"
        )
    if id == AT_STRUCT and a.type.extension == VARIANT_EXTENSION:
        return "extension<" + a.type.extension + ">"
    if id == AT_STRUCT:
        var s = String("struct<")
        for k in range(len(a.children)):
            if k > 0:
                s += ", "
            s += _field_name(arena, a.children[k])
        return s + ">"
    if id == AT_MAP:
        ref entries = arena.nodes[a.children[0]]
        return (
            "map<"
            + arrow_type_name(arena, entries.children[0])
            + ", "
            + arrow_type_name(arena, entries.children[1])
            + ">"
        )
    if id == AT_DICTIONARY:
        var index = ArrayData(ArrowType(a.type.index_id), "")
        var arena1 = ArrayArena()
        var i = arena1.add(index^)
        return (
            "dictionary<values="
            + arrow_type_name(arena, a.children[0])
            + ", indices="
            + arrow_type_name(arena1, i)
            + ", ordered="
            + ("1" if a.type.ordered else "0")
            + ">"
        )
    return String(a.type)


def _unit(unit: Int) -> String:
    """pyarrow's spelling of a time unit: `s`, `ms`, `us`, `ns`."""
    if unit == TU_MILLI:
        return "ms"
    if unit == TU_MICRO:
        return "us"
    if unit == TU_NANO:
        return "ns"
    return "s"


def _field_name(arena: ArrayArena, n: Int) -> String:
    ref a = arena.nodes[n]
    var s = a.name + ": " + arrow_type_name(arena, n)
    if not a.nullable:
        s += " not null"
    return s^


def arrow_cell_json(arena: ArrayArena, n: Int, row: Int) raises -> String:
    """One cell of array `n` as compact JSON.

    Integers, dates (days) and timestamps (in their unit) are numbers, binary
    is lower-case hex in a string, a dictionary value is the value, a struct
    an object in field order, a list an array and a map an array of
    `[key, value]` pairs in the array's own order."""
    ref a = arena.nodes[n]
    if not a.is_valid(row):
        return "null"
    var id = a.type.id
    var vals = Span(a.values)
    if id == AT_BOOL:
        return "true" if (a.values[row // 8] >> UInt8(row % 8)) & 1 else "false"
    if id == AT_INT8:
        var v = Int(a.values[row])
        return String(v - 256 if v > 127 else v)
    if id == AT_INT16:
        var u = Int(a.values[2 * row]) | (Int(a.values[2 * row + 1]) << 8)
        return String(u - 65536 if u > 32767 else u)
    if id == AT_INT32 or id == AT_DATE32 or id == AT_TIME32:
        return String(load_i32(vals, row))
    if id == AT_INT64 or id == AT_TIMESTAMP or id == AT_TIME64:
        return String(load_i64(vals, row))
    if id == AT_FLOAT32:
        return format_double(Float64(load_f32(vals, row)))
    if id == AT_FLOAT64:
        return format_double(load_f64(vals, row))
    if id == AT_UTF8 or id == AT_LARGE_UTF8:
        var lo: Int
        var hi: Int
        if id == AT_UTF8:
            lo = Int(a.offsets[row])
            hi = Int(a.offsets[row + 1])
        else:
            lo = Int(a.large_offsets[row])
            hi = Int(a.large_offsets[row + 1])
        return json_quote(String(unsafe_from_utf8=vals[lo:hi]))
    if id == AT_BINARY or id == AT_LARGE_BINARY or id == AT_FIXED_SIZE_BINARY:
        var lo: Int
        var hi: Int
        if id == AT_BINARY:
            lo = Int(a.offsets[row])
            hi = Int(a.offsets[row + 1])
        elif id == AT_LARGE_BINARY:
            lo = Int(a.large_offsets[row])
            hi = Int(a.large_offsets[row + 1])
        else:
            lo = row * a.type.byte_width
            hi = lo + a.type.byte_width
        return '"' + _hex(vals[lo:hi]) + '"'
    if id == AT_DICTIONARY:
        return arrow_cell_json(arena, a.children[0], Int(load_i32(vals, row)))
    if id == AT_STRUCT and a.type.extension == VARIANT_EXTENSION:
        return variant_cell_json(arena, n, row)
    if id == AT_STRUCT:
        var s = String("{")
        for k in range(len(a.children)):
            if k > 0:
                s += ","
            s += json_quote(arena.nodes[a.children[k]].name) + ":"
            s += arrow_cell_json(arena, a.children[k], row)
        return s + "}"
    if id == AT_LIST or id == AT_MAP:
        var lo = Int(a.offsets[row])
        var hi = Int(a.offsets[row + 1])
        var s = String("[")
        for e in range(lo, hi):
            if e > lo:
                s += ","
            if id == AT_LIST:
                s += arrow_cell_json(arena, a.children[0], e)
            else:
                ref entries = arena.nodes[a.children[0]]
                s += "[" + arrow_cell_json(arena, entries.children[0], e)
                s += "," + arrow_cell_json(arena, entries.children[1], e) + "]"
        return s + "]"
    raise Error("iceberg.inspect: cannot render a " + arrow_type_name(arena, n))


comptime _HEXD = String("0123456789abcdef")


def _hex(b: Span[UInt8, _]) -> String:
    var out = String()
    for k in range(len(b)):
        out += String(_HEXD[byte=Int(b[k] >> 4)])
        out += String(_HEXD[byte=Int(b[k] & 0xF)])
    return out^


def batch_json(batch: RecordBatch) raises -> String:
    """The whole batch as a JSON array of row objects, one row per line,
    each cell as `arrow_cell_json` renders it."""
    var out = String("[")
    for r in range(batch.num_rows):
        out += "\n {" if r == 0 else ",\n {"
        for k in range(len(batch.roots)):
            if k > 0:
                out += ","
            var n = batch.roots[k]
            out += json_quote(batch.arena.nodes[n].name) + ":"
            out += arrow_cell_json(batch.arena, n, r)
        out += "}"
    return out + ("\n]" if batch.num_rows > 0 else "]")


def batch_schema(batch: RecordBatch) -> String:
    """`name: type` per column, one per line, with ` not null` where the
    column is required — pyarrow's `Schema` printout."""
    var out = String()
    for n in batch.roots:
        out += _field_name(batch.arena, n) + "\n"
    return out^
