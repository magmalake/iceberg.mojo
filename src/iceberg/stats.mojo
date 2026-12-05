"""Table statistics: NDV theta sketches in a Puffin file, attached to a snapshot.

`write_table_stats` does what Spark's `ComputeTableStatsSparkAction` does:

1. Read the chosen columns of the current snapshot (deletes applied), with
   that snapshot's schema.
2. Feed every non-null value's **Appendix-D single-value serialization** to a
   theta sketch per column — the bytes Java's `Conversions.toByteBuffer`
   produces and Iceberg's `ThetaSketchAgg` hashes. A decimal is its *minimal*
   big-endian two's-complement unscaled value, as `BigInteger.toByteArray()`
   gives it; an empty string or binary is skipped, as DataSketches skips an
   empty buffer.
3. Write one Puffin file, `<location>/metadata/<snapshot-id>-<uuid>.stats`,
   with one ZSTD-compressed `apache-datasketches-theta-v1` blob per column
   carrying the `ndv` property (`PuffinWriter.add_theta_sketch`).
4. Return the `StatisticsFile` entry for it; `with_statistics` puts it in the
   metadata (replacing that snapshot's previous one, as `set-statistics`
   does) and `set_statistics_body` is the REST `CommitTableRequest`.

`column_ndv` reads the estimate back: the `ndv` property of the column's blob
in the current snapshot's statistics file, from the table metadata when it is
there, from the Puffin footer otherwise, and from the sketch itself last.
"""

from .io import FileIO, join_path
from .json import json_quote
from .metadata import (
    BlobMetadata as StatisticsBlob,
    StatisticsFile,
    TableMetadata,
)
from .puffin import (
    BLOB_THETA_V1,
    NDV_PROPERTY,
    PuffinFile,
    PuffinWriter,
    read_theta_sketch,
)
from .scan import TableScan
from .schema import Schema
from .theta import CompactThetaSketch, ThetaSketch
from .types import P_DECIMAL
from .util import now_ms, uuid4
from .values import Datum, datum_to_bytes


def stats_field_ids(schema: Schema, columns: List[String]) raises -> List[Int]:
    """The field ids of `columns`; with none named, every top-level primitive
    column (Spark's default). A nested column is refused, as Spark refuses
    it."""
    var ids = List[Int]()
    if len(columns) == 0:
        var top = schema.columns()
        for k in range(len(top)):
            if schema.store.is_primitive(
                top[k].type
            ) and not schema.store.is_variant(top[k].type):
                ids.append(top[k].id)
        if len(ids) == 0:
            raise Error("iceberg: no primitive columns to compute stats on")
        return ids^
    for k in range(len(columns)):
        var f = schema.find_by_name(columns[k])
        if not schema.store.is_primitive(f.type) or schema.store.is_variant(
            f.type
        ):
            raise Error(
                "iceberg: cannot compute stats on non-primitive column '"
                + columns[k]
                + "'"
            )
        ids.append(f.id)
    return ids^


def _minimal_twos(b: List[UInt8]) -> List[UInt8]:
    """Drop redundant sign bytes from a big-endian two's-complement integer."""
    var start = 0
    while start + 1 < len(b):
        var lead = b[start]
        var next_neg = (b[start + 1] & 0x80) != 0
        if (lead == 0 and not next_neg) or (lead == 0xFF and next_neg):
            start += 1
        else:
            break
    var out = List[UInt8](capacity=len(b) - start)
    for k in range(start, len(b)):
        out.append(b[k])
    return out^


def sketch_bytes(d: Datum) raises -> List[UInt8]:
    """A value's Appendix-D bytes, as the sketch hashes them."""
    if d.kind == P_DECIMAL:
        return _minimal_twos(d.b)
    return datum_to_bytes(d)


def sketch_columns(
    io: FileIO, metadata: TableMetadata, snapshot_id: Int64, ids: List[Int]
) raises -> List[ThetaSketch]:
    """One sketch per field id, over the snapshot's rows."""
    var schema = metadata.schema_for_snapshot(
        metadata.snapshot_by_id(snapshot_id)
    )
    var names = List[String]()
    for k in range(len(ids)):
        names.append(schema.name_of(ids[k]))
    var rows = (
        TableScan(metadata.copy(), io.copy())
        .use_snapshot(snapshot_id)
        .select(names.copy())
        .to_table()
    )
    var sketches = List[ThetaSketch]()
    for k in range(len(ids)):
        var col = -1
        for j in range(rows.num_columns()):
            if rows.name(j) == names[k]:
                col = j
                break
        if col < 0:
            col = k
        var s = ThetaSketch()
        for r in range(rows.num_rows()):
            var d = rows.value(r, col)
            if not d.valid:
                continue
            var b = sketch_bytes(d)
            s.update(Span(b))
        sketches.append(s^)
    return sketches^


def write_table_stats(
    io: FileIO,
    metadata: TableMetadata,
    columns: List[String] = List[String](),
) raises -> StatisticsFile:
    """Sketch `columns` over the current snapshot and write the Puffin file.

    Returns the `StatisticsFile` entry to commit; nothing is committed here.
    """
    if not metadata.has_current_snapshot:
        raise Error("iceberg: no snapshot to compute stats for")
    var snap = metadata.current_snapshot()
    var schema = metadata.schema_for_snapshot(snap)
    var ids = stats_field_ids(schema, columns)
    var sketches = sketch_columns(io, metadata, snap.snapshot_id, ids)
    var w = PuffinWriter()
    var blobs = List[StatisticsBlob]()
    for k in range(len(ids)):
        var c = sketches[k].compact()
        var i = w.add_theta_sketch(
            ids[k], snap.snapshot_id, snap.sequence_number, c
        )
        ref b = w.blobs[i]
        var props = Dict[String, String]()
        for j in range(len(b.property_keys)):
            props[b.property_keys[j]] = b.property_values[j]
        blobs.append(
            StatisticsBlob(
                b.type,
                b.snapshot_id,
                b.sequence_number,
                b.fields.copy(),
                props^,
            )
        )
    var bytes = w.finish()
    var footer = len(bytes) - len(w.body)
    var name = String(snap.snapshot_id) + "-" + uuid4() + ".stats"
    var path = join_path(join_path(metadata.location, "metadata"), name)
    io.write_all(path, Span(bytes))
    return StatisticsFile(
        snap.snapshot_id,
        path^,
        Int64(len(bytes)),
        Int64(footer),
        "",
        False,
        blobs^,
    )


def with_statistics(
    metadata: TableMetadata, stats: StatisticsFile
) -> TableMetadata:
    """The metadata with `stats` as its snapshot's statistics file, replacing
    any previous one for that snapshot (`set-statistics`)."""
    var out = metadata.copy()
    out.statistics = List[StatisticsFile]()
    for k in range(len(metadata.statistics)):
        if metadata.statistics[k].snapshot_id != stats.snapshot_id:
            out.statistics.append(metadata.statistics[k].copy())
    out.statistics.append(stats.copy())
    out.last_updated_ms = now_ms()
    return out^


def set_statistics_body(
    namespace: String,
    table: String,
    current: TableMetadata,
    stats: StatisticsFile,
) -> String:
    """The REST `CommitTableRequest` for one `set-statistics` update.

    `snapshot-id` is sent beside `statistics` as well: newer specs deprecate
    it, older servers require it, and both read the same value.
    """
    var out = String('{"identifier":{"namespace":[')
    var parts = namespace.split(".")
    for k in range(len(parts)):
        if k > 0:
            out += ","
        out += json_quote(String(parts[k]))
    out += '],"name":' + json_quote(table) + "}"
    out += (
        ',"requirements":[{"type":"assert-table-uuid","uuid":'
        + json_quote(current.table_uuid)
        + "}]"
    )
    out += ',"updates":[{"action":"set-statistics","snapshot-id":'
    out += String(stats.snapshot_id)
    out += ',"statistics":' + stats.to_json() + "}]}"
    return out^


def _theta_blob(stats: StatisticsFile, field_id: Int) -> Int:
    for k in range(len(stats.blob_metadata)):
        ref b = stats.blob_metadata[k]
        if (
            b.type == BLOB_THETA_V1
            and len(b.fields) == 1
            and b.fields[0] == field_id
        ):
            return k
    return -1


def _current_stats(metadata: TableMetadata) -> Int:
    if not metadata.has_current_snapshot:
        return -1
    for k in range(len(metadata.statistics)):
        if metadata.statistics[k].snapshot_id == metadata.current_snapshot_id:
            return k
    return -1


def _field_id(metadata: TableMetadata, name: String) raises -> Int:
    var schema = metadata.schema_for_snapshot(metadata.current_snapshot())
    return schema.find_by_name(name).id


def read_column_sketch(
    io: FileIO, metadata: TableMetadata, name: String
) raises -> CompactThetaSketch:
    """The theta sketch the current snapshot's statistics file holds for a
    column — to union with another, say. Raises when there is none."""
    var si = _current_stats(metadata)
    if si < 0:
        raise Error("iceberg: the current snapshot has no statistics file")
    var id = _field_id(metadata, name)
    ref stats = metadata.statistics[si]
    var pf = PuffinFile.open(io, stats.statistics_path)
    for k in range(len(pf.blobs)):
        ref b = pf.blobs[k]
        if b.type == BLOB_THETA_V1 and len(b.fields) == 1 and b.fields[0] == id:
            return read_theta_sketch(io, stats.statistics_path, b)
    raise Error("iceberg: no theta sketch for column '" + name + "'")


def column_ndv(
    io: FileIO, metadata: TableMetadata, name: String
) raises -> Int64:
    """The current snapshot's distinct-value estimate for a column, or -1
    when its statistics file has none (or there is no statistics file)."""
    var si = _current_stats(metadata)
    if si < 0:
        return -1
    var id = _field_id(metadata, name)
    ref stats = metadata.statistics[si]
    var bi = _theta_blob(stats, id)
    if bi >= 0:
        var v = stats.blob_metadata[bi].properties.get(NDV_PROPERTY, "")
        if v != "":
            return Int64(Int(v))
    var pf = PuffinFile.open(io, stats.statistics_path)
    for k in range(len(pf.blobs)):
        ref b = pf.blobs[k]
        if b.type == BLOB_THETA_V1 and len(b.fields) == 1 and b.fields[0] == id:
            var v = b.property(NDV_PROPERTY)
            if v != "":
                return Int64(Int(v))
            return read_theta_sketch(io, stats.statistics_path, b).ndv()
    return -1
