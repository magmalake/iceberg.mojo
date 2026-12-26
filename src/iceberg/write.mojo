"""Writing data files: Arrow in, Parquet out, a `DataFile` record back.

`write_data_files` takes Arrow `RecordBatch`es, aligns their columns to the
table's schema **by name** (falling back to the field id when the batch carries
one), partitions each batch by the spec's transforms, writes one Parquet file
per partition per batch through parquet.mojo's writer, and returns the
`data_file` records a manifest needs — record count, file size, split offsets,
and the per-column sizes, value counts, null counts and Appendix-D bounds that
`InclusiveMetricsEvaluator` prunes on.

The statistics come from the Parquet footer the writer just produced rather
than from a second pass over the values: whatever the writer decided the
min and max were is what the manifest reports, which is the only way the two
can agree. Bounds are truncated the way `write.metadata.metrics.default`'s
`truncate(16)` says — a lower bound is cut, an upper bound is cut and then
incremented so it stays an upper bound, and dropped when it cannot be.
"""

from std.collections import Dict
from std.memory import bitcast

from parquet import (
    BloomFilterOptions,
    ByteSink,
    ListSink,
    ParquetWriter,
    RecordBatch,
    WriterOptions,
    WrittenFile,
    build_schema,
)
from parquet.arrow import (
    AT_BINARY,
    AT_BOOL,
    AT_DATE32,
    AT_DECIMAL128,
    AT_FLOAT32,
    AT_FLOAT64,
    AT_INT16,
    AT_INT32,
    AT_INT64,
    AT_INT8,
    AT_TIME64,
    AT_TIMESTAMP,
    AT_UTF8,
    TU_MICRO,
    TU_NANO,
    ArrayArena,
    ArrayData,
)
from parquet.codec import AllCodecs
from parquet.schema import REP_REPEATED, ParquetSchema
from parquet.variant import (
    VT_BINARY,
    VT_DATE,
    VT_DOUBLE,
    VT_FLOAT,
    VT_INT16,
    VT_INT32,
    VT_INT64,
    VT_INT8,
    VT_STRING,
    VT_TIME_NTZ,
    VT_TRUE,
    VariantBuilder,
    encode_binary,
    encode_bool,
    encode_date,
    encode_decimal,
    encode_double,
    encode_float,
    encode_int_as,
    encode_string,
    encode_time,
    encode_timestamp,
)
from parquet.variant_shred import VariantShredding
from parquet.stats import (
    SV_BYTES,
    SV_FLOAT,
    SV_NONE,
    SV_UINT,
    ScalarValue,
)
from parquet.stats import decode_stats
from thrift import CompressionCodec, FileMetaData, read_footer

from .expressions import ColumnMetrics
from .io import FileIO, join_path
from .nested import (
    ColumnTree,
    cast_tree,
    default_tree,
    filter_tree,
    find_struct_path,
    flatten_leaf,
    subtree_copy,
    tree_matches,
)
from .manifest import CONTENT_DATA, DataFile
from .read import _extract
from .schema import Schema
from .transforms import (
    PartitionSpec,
    T_DAY,
    T_HOUR,
    T_MONTH,
    T_YEAR,
)
from .types import (
    NestedField,
    P_BINARY,
    P_BOOLEAN,
    P_DATE,
    P_DECIMAL,
    P_DOUBLE,
    P_FIXED,
    P_FLOAT,
    P_STRING,
    P_UUID,
    TK_LIST,
    TK_MAP,
    TK_PRIMITIVE,
    TK_STRUCT,
    TypeStore,
)
from .util import uuid4, zero_pad
from .variant import parse_variant_shredding
from .variant_shred import (
    DEFAULT_INFERENCE_ROWS,
    infer_variant_shredding,
    java_string_less,
    shred_sites,
    variant_sites,
)
from .values import (
    Datum,
    civil_from_days,
    datum_to_bytes,
    floor_div,
    int64_to_be_twos,
)


comptime DEFAULT_METRICS_TRUNCATE = 16
comptime HIVE_NULL = String("__HIVE_DEFAULT_PARTITION__")

comptime PROP_COMPRESSION = String("write.parquet.compression-codec")
comptime PROP_COMPRESSION_LEVEL = String("write.parquet.compression-level")
"""Iceberg's name for the codec level. Honoured for ZSTD (1 to 22); the other
codecs have no level here and ignore it."""
comptime PROP_DICT_SIZE = String("write.parquet.dict-size-bytes")
"""Iceberg's dictionary-page cap. parquet.mojo sizes its dictionary by value
count rather than bytes, so only the one answer that means the same thing in
both is honoured: `0` switches dictionary encoding off, anything else leaves it
on, as the writer decides per column chunk whether a dictionary pays."""
comptime PROP_PAGE_SIZE = String("write.parquet.page-size-bytes")
comptime PROP_ROW_GROUP_ROWS = String("write.parquet.row-group-size-rows")
"""Not an Iceberg property.

Iceberg spells the row-group target in *bytes*
(`write.parquet.row-group-size-bytes`), and parquet.mojo's writer splits a
batch by a *row count*. Converting between them means guessing a compression
ratio before compressing, which would make the setting mean something
different from what it says, so the byte property is ignored and this one —
under a name no reader will mistake for the spec's — is honoured instead."""
comptime PROP_VARIANT_SHREDDING_PREFIX = String(
    "write.parquet.variant-shredding."
)
"""Not an Iceberg property. `write.parquet.variant-shredding.<column>` set to
a shape such as `struct<id: long, tags: list<string>>` (see
`iceberg.variant.parse_variant_shredding`) writes the top-level variant
column `<column>` shredded to that shape. Unset, variants are written
unshredded. Iceberg Java's `write.parquet.shred-variants` infers a shape from
the data instead; see `PROP_SHRED_VARIANTS`.

`<column>` is the variant's full dotted name, as `Schema` gives it: `v` at
the top level, `s.inner` in a struct, `l.element` for the elements of a
list, `m.key` and `m.value` for a map's keys and values."""
comptime PROP_SHRED_VARIANTS = String("write.parquet.shred-variants")
"""Iceberg's property: `true` infers a shredding shape for each variant
column with no `PROP_VARIANT_SHREDDING_PREFIX` shape, per data file, from
the file's first rows, as Iceberg Java does (`iceberg.variant_shred`).
Anything other than `true` (in any case) is false, as Java's
`Boolean.parseBoolean` reads it."""
comptime PROP_VARIANT_INFERENCE_ROWS = String(
    "write.parquet.variant-inference-buffer-size"
)
"""Iceberg's property: how many of a data file's first rows the shape is
inferred from (100)."""


comptime PROP_BLOOM_PREFIX = String(
    "write.parquet.bloom-filter-enabled.column."
)
"""Iceberg's property: `true` writes a Parquet bloom filter for the column
named after the prefix (its full dotted name, as `Schema` gives it) into every
data file. Anything but `true` (in any case) is false, as in Java. A name that
is not a column is ignored, so that a dropped one never stops a write."""
comptime PROP_BLOOM_FPP_PREFIX = String(
    "write.parquet.bloom-filter-fpp.column."
)
"""Iceberg's property: the false-positive rate of that column's filters,
between 0 and 1 (0.01). Read for enabled columns only, as in Java."""
comptime PROP_BLOOM_NDV_PREFIX = String(
    "write.parquet.bloom-filter-ndv.column."
)
"""Iceberg's property: the distinct values a row group is expected to hold.
Unset, each filter is sized for the values its row group turns out to have."""
comptime PROP_BLOOM_MAX_BYTES = String("write.parquet.bloom-filter-max-bytes")
"""Iceberg's property: the largest filter, in bytes (1 MiB). Past that, the
false-positive rate rises instead."""


def codec_value(name: String) raises -> Int32:
    var n = name.lower()
    if n == "zstd":
        return CompressionCodec.ZSTD.value
    if n == "snappy":
        return CompressionCodec.SNAPPY.value
    if n == "gzip":
        return CompressionCodec.GZIP.value
    if n == "lz4":
        return CompressionCodec.LZ4_RAW.value
    if n == "uncompressed" or n == "none":
        return CompressionCodec.UNCOMPRESSED.value
    raise Error(
        "iceberg: '"
        + name
        + "' is not a Parquet codec this build can write (zstd, snappy, gzip,"
        " lz4, uncompressed)"
    )


@fieldwise_init
struct WriteOptions(Copyable, Defaultable, Movable):
    """How to write data files."""

    var codec: String
    var row_group_rows: Int
    """Rows per row group, which is what parquet.mojo's writer splits on."""
    var page_size: Int
    """Target *uncompressed* bytes of values per data page."""
    var compression_level: Int
    """The codec's level: `0` is the codec's own default. ZSTD takes 1 to 22
    and is the only codec that reads it. A higher level writes a smaller file
    more slowly and changes nothing for readers."""
    var use_dictionary: Bool
    """Whether column chunks may be dictionary-encoded. On, the writer still
    falls back to plain for any chunk where a dictionary would not pay."""
    var truncate: Int
    """`write.metadata.metrics.default = truncate(N)`; 0 disables truncation."""
    var num_workers: Int
    """Threads that encode each data file's pages (parquet.mojo's
    `WriterOptions.num_workers`): 1, the default, encodes on the calling
    thread, 0 on every core. The files are the same either way."""
    var variant_shredding: Dict[String, VariantShredding]
    """Variant columns to write shredded, by full dotted name, each with its
    shape; empty, the default, writes every variant unshredded. Set from
    `PROP_VARIANT_SHREDDING_PREFIX` properties."""
    var shred_variants: Bool
    """Infer a shape for every other variant column (`PROP_SHRED_VARIANTS`).
    Off by default."""
    var variant_inference_rows: Int
    """Rows of each file a shape is inferred from
    (`PROP_VARIANT_INFERENCE_ROWS`)."""
    var bloom_filters: List[BloomFilterOptions]
    """The columns to write bloom filters for, by full dotted Iceberg name.
    None by default. Set from the `PROP_BLOOM_PREFIX` properties; see
    `bloom_filter_leaves` for the columns that get none all the same."""

    def __init__(out self):
        self.codec = String("zstd")
        self.row_group_rows = 1024 * 1024
        self.page_size = 1024 * 1024
        self.compression_level = 0
        self.use_dictionary = True
        self.truncate = DEFAULT_METRICS_TRUNCATE
        self.num_workers = 1
        self.variant_shredding = Dict[String, VariantShredding]()
        self.shred_variants = False
        self.variant_inference_rows = DEFAULT_INFERENCE_ROWS
        self.bloom_filters = List[BloomFilterOptions]()

    @staticmethod
    def from_properties(properties: Dict[String, String]) raises -> Self:
        var o = Self()
        if PROP_COMPRESSION in properties:
            o.codec = properties[PROP_COMPRESSION]
        if PROP_ROW_GROUP_ROWS in properties:
            o.row_group_rows = Int(properties[PROP_ROW_GROUP_ROWS])
        if PROP_PAGE_SIZE in properties:
            o.page_size = Int(properties[PROP_PAGE_SIZE])
        if PROP_COMPRESSION_LEVEL in properties:
            o.compression_level = Int(properties[PROP_COMPRESSION_LEVEL])
        if PROP_DICT_SIZE in properties:
            o.use_dictionary = Int(properties[PROP_DICT_SIZE]) != 0
        if PROP_SHRED_VARIANTS in properties:
            o.shred_variants = properties[PROP_SHRED_VARIANTS].lower() == "true"
        if PROP_VARIANT_INFERENCE_ROWS in properties:
            var raw = properties[PROP_VARIANT_INFERENCE_ROWS]
            var n: Int
            try:
                n = Int(raw)
            except:
                n = 0
            if n < 1:
                raise Error(
                    "iceberg: table property '"
                    + PROP_VARIANT_INFERENCE_ROWS
                    + "' must be a positive number of rows, not '"
                    + raw
                    + "'"
                )
            o.variant_inference_rows = n
        for entry in properties.items():
            if entry.key.startswith(PROP_VARIANT_SHREDDING_PREFIX):
                var column = String(
                    entry.key.removeprefix(PROP_VARIANT_SHREDDING_PREFIX)
                )
                try:
                    o.variant_shredding[column] = parse_variant_shredding(
                        entry.value
                    )
                except e:
                    raise Error(
                        "iceberg: table property '"
                        + entry.key
                        + "': "
                        + String(e)
                    )
        o.bloom_filters = _bloom_properties(properties)
        return o^

    def for_deletes(self) -> Self:
        """These options for a delete file, which gets no bloom filters:
        nothing probes one, and the properties name the table's columns."""
        var o = self.copy()
        o.bloom_filters = List[BloomFilterOptions]()
        return o^


def _bloom_properties(
    properties: Dict[String, String]
) raises -> List[BloomFilterOptions]:
    var out = List[BloomFilterOptions]()
    for entry in properties.items():
        if not entry.key.startswith(PROP_BLOOM_PREFIX):
            continue
        if entry.value.lower() != "true":
            continue
        var column = String(entry.key.removeprefix(PROP_BLOOM_PREFIX))
        var o = BloomFilterOptions(column)
        var fpp = PROP_BLOOM_FPP_PREFIX + column
        if fpp in properties:
            var v = -1.0
            try:
                v = Float64(properties[fpp])
            except:
                pass
            if not (v > 0 and v < 1):
                raise _bad_property(
                    fpp, properties[fpp], "a number between 0 and 1"
                )
            o.fpp = v
        var ndv = PROP_BLOOM_NDV_PREFIX + column
        if ndv in properties:
            o.ndv = _positive(ndv, properties[ndv])
        if PROP_BLOOM_MAX_BYTES in properties:
            o.max_bytes = _positive(
                PROP_BLOOM_MAX_BYTES, properties[PROP_BLOOM_MAX_BYTES]
            )
        out.append(o^)
    return out^


def _positive(name: String, raw: String) raises -> Int:
    var n = 0
    try:
        n = Int(raw)
    except:
        pass
    if n < 1:
        raise _bad_property(name, raw, "a positive number")
    return n


def _bad_property(name: String, raw: String, wanted: String) -> Error:
    return Error(
        "iceberg: table property '"
        + name
        + "' must be "
        + wanted
        + ", not '"
        + raw
        + "'"
    )


# ── bound truncation ────────────────────────────────────────────────────────
def truncate_lower(raw: List[UInt8], kind: UInt8, n: Int) -> List[UInt8]:
    """A lower bound cut to `n` units — code points for a string, bytes
    otherwise. Cutting a lower bound can only lower it, which is safe."""
    if n <= 0:
        return raw.copy()
    var limit = _unit_cut(raw, kind, n)
    if limit >= len(raw):
        return raw.copy()
    var out = List[UInt8](capacity=limit)
    for k in range(limit):
        out.append(raw[k])
    return out^


def truncate_upper(
    raw: List[UInt8], kind: UInt8, n: Int
) raises -> Tuple[List[UInt8], Bool]:
    """An upper bound cut to `n` units and then incremented.

    Truncation lowers a value, so an upper bound has to be nudged back up or
    it stops bounding. For a string that means incrementing the last code
    point that is not the maximum; for binary, the last byte that is not
    `0xFF`. When every unit is at its maximum the bound cannot be truncated at
    all and the second element of the result is `False` — the spec's answer is
    to omit it.
    """
    if n <= 0:
        return (raw.copy(), True)
    var limit = _unit_cut(raw, kind, n)
    if limit >= len(raw):
        return (raw.copy(), True)
    var cut = List[UInt8](capacity=limit)
    for k in range(limit):
        cut.append(raw[k])
    if kind == P_STRING:
        return _increment_utf8(cut)
    for k in range(len(cut) - 1, -1, -1):
        if cut[k] != 0xFF:
            cut[k] += 1
            var out = List[UInt8](capacity=k + 1)
            for j in range(k + 1):
                out.append(cut[j])
            return (out^, True)
    return (List[UInt8](), False)


def _unit_cut(raw: List[UInt8], kind: UInt8, n: Int) -> Int:
    """The byte length of the first `n` units of `raw`."""
    if kind != P_STRING:
        return n
    var seen = 0
    var k = 0
    while k < len(raw):
        if seen == n:
            return k
        var c = raw[k]
        var width = 1
        if c >= 0xF0:
            width = 4
        elif c >= 0xE0:
            width = 3
        elif c >= 0xC0:
            width = 2
        k += width
        seen += 1
    return len(raw)


def _increment_utf8(cut: List[UInt8]) raises -> Tuple[List[UInt8], Bool]:
    """Increment the last code point of a UTF-8 string, dropping any that are
    already at the maximum."""
    var starts = List[Int]()
    var k = 0
    while k < len(cut):
        starts.append(k)
        var c = cut[k]
        if c >= 0xF0:
            k += 4
        elif c >= 0xE0:
            k += 3
        elif c >= 0xC0:
            k += 2
        else:
            k += 1
    for s in range(len(starts) - 1, -1, -1):
        var start = starts[s]
        var end = starts[s + 1] if s + 1 < len(starts) else len(cut)
        var cp = _decode_cp(cut, start, end)
        if cp < 0x10FFFF and not (cp >= 0xD7FF and cp < 0xE000):
            var next = cp + 1
            if next == 0xD800:
                next = 0xE000
            var out = List[UInt8](capacity=start + 4)
            for j in range(start):
                out.append(cut[j])
            _encode_cp(out, next)
            return (out^, True)
    return (List[UInt8](), False)


def _decode_cp(b: List[UInt8], start: Int, end: Int) -> Int:
    var c = Int(b[start])
    if c < 0x80:
        return c
    var cp: Int
    var n: Int
    if c >= 0xF0:
        cp = c & 0x07
        n = 3
    elif c >= 0xE0:
        cp = c & 0x0F
        n = 2
    else:
        cp = c & 0x1F
        n = 1
    for k in range(1, n + 1):
        if start + k >= end:
            break
        cp = (cp << 6) | Int(b[start + k] & 0x3F)
    return cp


def _encode_cp(mut out: List[UInt8], cp: Int):
    if cp < 0x80:
        out.append(UInt8(cp))
    elif cp < 0x800:
        out.append(UInt8(0xC0 | (cp >> 6)))
        out.append(UInt8(0x80 | (cp & 0x3F)))
    elif cp < 0x10000:
        out.append(UInt8(0xE0 | (cp >> 12)))
        out.append(UInt8(0x80 | ((cp >> 6) & 0x3F)))
        out.append(UInt8(0x80 | (cp & 0x3F)))
    else:
        out.append(UInt8(0xF0 | (cp >> 18)))
        out.append(UInt8(0x80 | ((cp >> 12) & 0x3F)))
        out.append(UInt8(0x80 | ((cp >> 6) & 0x3F)))
        out.append(UInt8(0x80 | (cp & 0x3F)))


# ── a Parquet statistic as an Appendix-D bound ──────────────────────────────
def bound_bytes(
    v: ScalarValue, kind: UInt8, precision: Int, scale: Int
) raises -> Tuple[List[UInt8], Bool]:
    if v.kind == SV_NONE:
        return (List[UInt8](), False)
    if kind == P_BOOLEAN:
        var out = List[UInt8]()
        out.append(UInt8(1) if v.i != 0 else UInt8(0))
        return (out^, True)
    if kind == P_FLOAT:
        return (datum_to_bytes(Datum.float_(v.f)), True)
    if kind == P_DOUBLE:
        return (datum_to_bytes(Datum.double_(v.f)), True)
    if kind == P_STRING:
        return (v.b.copy(), True)
    if kind == P_BINARY or kind == P_FIXED or kind == P_UUID:
        return (v.b.copy(), True)
    if kind == P_DECIMAL:
        if v.kind == SV_BYTES:
            return (_minimal_be(v.b), True)
        return (int64_to_be_twos(v.i), True)
    if v.kind == SV_BYTES:
        return (v.b.copy(), True)
    if v.kind == SV_FLOAT:
        return (datum_to_bytes(Datum.integral(kind, Int64(v.f))), True)
    return (datum_to_bytes(Datum.integral(kind, v.i)), True)


def _minimal_be(b: List[UInt8]) -> List[UInt8]:
    """Strip redundant sign bytes from a big-endian two's complement value."""
    var start = 0
    while start + 1 < len(b):
        var lead = b[start]
        var next = b[start + 1]
        if lead == 0 and (next & 0x80) == 0:
            start += 1
            continue
        if lead == 0xFF and (next & 0x80) != 0:
            start += 1
            continue
        break
    var out = List[UInt8](capacity=len(b) - start)
    for k in range(start, len(b)):
        out.append(b[k])
    return out^


# ── partition paths ─────────────────────────────────────────────────────────
def human_partition_value(d: Datum, transform_kind: UInt8) raises -> String:
    """The Hive-style rendering of one partition value."""
    if not d.valid:
        return HIVE_NULL
    if transform_kind == T_YEAR:
        return zero_pad(Int(d.i) + 1970, 4)
    if transform_kind == T_MONTH:
        var y = 1970 + Int(floor_div(d.i, 12))
        var m = Int(d.i - floor_div(d.i, 12) * 12) + 1
        return zero_pad(y, 4) + "-" + zero_pad(m, 2)
    if transform_kind == T_DAY:
        var ymd = civil_from_days(d.i)
        return (
            zero_pad(Int(ymd[0]), 4)
            + "-"
            + zero_pad(Int(ymd[1]), 2)
            + "-"
            + zero_pad(Int(ymd[2]), 2)
        )
    if transform_kind == T_HOUR:
        var days = floor_div(d.i, 24)
        var hour = d.i - days * 24
        var ymd = civil_from_days(days)
        return (
            zero_pad(Int(ymd[0]), 4)
            + "-"
            + zero_pad(Int(ymd[1]), 2)
            + "-"
            + zero_pad(Int(ymd[2]), 2)
            + "-"
            + zero_pad(Int(hour), 2)
        )
    if d.kind == P_STRING:
        return d.s
    if d.kind == P_BOOLEAN:
        return String("true") if d.i != 0 else String("false")
    if d.kind == P_DATE:
        var ymd = civil_from_days(d.i)
        return (
            zero_pad(Int(ymd[0]), 4)
            + "-"
            + zero_pad(Int(ymd[1]), 2)
            + "-"
            + zero_pad(Int(ymd[2]), 2)
        )
    if d.kind == P_FLOAT or d.kind == P_DOUBLE:
        return String(d.f)
    if d.kind == P_BINARY or d.kind == P_FIXED or d.kind == P_UUID:
        return _hex(d.b)
    return String(d.i)


comptime _HEXD = String("0123456789abcdef")


def _hex(b: List[UInt8]) -> String:
    var out = String("")
    for k in range(len(b)):
        out += _HEXD[byte=Int(b[k] >> 4)]
        out += _HEXD[byte=Int(b[k] & 0x0F)]
    return out^


def escape_path(s: String) -> String:
    """Percent-escape everything a Hive path may not contain."""
    var out = String("")
    var b = s.as_bytes()
    for k in range(len(b)):
        var c = b[k]
        var ok = (
            (c >= 48 and c <= 57)
            or (c >= 65 and c <= 90)
            or (c >= 97 and c <= 122)
            or c == 95
            or c == 45
            or c == 46
        )
        if ok:
            out += String(StringSpan(unsafe_from_utf8=Span(b)[k : k + 1]))
        else:
            out += "%"
            out += _HEXD[byte=Int(c >> 4)].upper()
            out += _HEXD[byte=Int(c & 0x0F)].upper()
    return out^


def partition_path(spec: PartitionSpec, values: List[Datum]) raises -> String:
    var out = String("")
    for k in range(len(spec.fields)):
        if k > 0:
            out += "/"
        var d = values[k].copy() if k < len(values) else Datum.none()
        out += escape_path(spec.fields[k].name)
        out += "="
        out += escape_path(
            human_partition_value(d, spec.fields[k].transform.kind)
        )
    return out^


# ── aligning a batch to the table's schema ──────────────────────────────────
def _column_for(
    batch: RecordBatch, field: NestedField, name: String
) raises -> Int:
    for c in range(batch.num_columns()):
        if batch.column(c).field_id == Int32(field.id):
            return c
    for c in range(batch.num_columns()):
        if batch.name(c) == name:
            return c
    return -1


def align_batch(batch: RecordBatch, schema: Schema) raises -> List[ColumnTree]:
    """The batch's columns in the table's schema order, at the table's types.

    A nested column is matched child by child **by field id**, so a batch
    whose struct has its fields in another order, under other names, or one
    field short still lines up with the table — the same resolution the read
    path does, run the other way.

    Every column comes back in an arena of its own, so this copies each one
    once. `write_data_files` does not go through here: it uses `_align`,
    which leaves a column that already matches where it is.
    """
    var out = List[ColumnTree]()
    var cols = schema.columns()
    for k in range(len(cols)):
        ref f = cols[k]
        var at = _column_for(batch, f, f.name)
        var arena = ArrayArena()
        var r: Int
        if at < 0:
            r = _missing_column(arena, schema, f, batch.num_rows)
        else:
            r = cast_tree(
                batch.arena,
                batch.roots[at],
                schema.store,
                f.type,
                f.name,
                f.id,
                not f.required,
                arena,
                write=True,
            )
        out.append(ColumnTree(arena^, r))
    return out^


def _missing_column(
    mut arena: ArrayArena, schema: Schema, f: NestedField, rows: Int
) raises -> Int:
    """A column the batch leaves out: the field's `write-default` in every
    row, else null; a required field without one is an error."""
    return default_tree(arena, schema.store, f, rows, write=True)


struct _Aligned(Movable):
    """A batch lined up with the table, copying only what had to change.

    Column `k` is `roots[k]` in the batch's own arena when `borrowed[k]`, and
    in `own` otherwise: a column whose names, ids and types already match the
    schema (`tree_matches`) is written from where it is, and only a column
    that has to be cast, or is missing and gets its default, is built anew.
    """

    var own: ArrayArena
    var borrowed: List[Bool]
    var roots: List[Int]

    def __init__(out self):
        self.own = ArrayArena()
        self.borrowed = List[Bool]()
        self.roots = List[Int]()

    def __init__(out self, *, deinit move: Self):
        self.own = move.own^
        self.borrowed = move.borrowed^
        self.roots = move.roots^

    def all_borrowed(self) -> Bool:
        for b in self.borrowed:
            if not b:
                return False
        return True

    def none_borrowed(self) -> Bool:
        for b in self.borrowed:
            if b:
                return False
        return True

    def adopt_borrowed(mut self, batch: RecordBatch) raises:
        """Copy the borrowed columns into `own`, so that every column is in
        one arena — what a single Parquet file needs when some columns had
        to be cast and some did not. Only the borrowed columns are copied."""
        for k in range(len(self.roots)):
            if self.borrowed[k]:
                self.roots[k] = subtree_copy(
                    batch.arena, self.roots[k], self.own
                )
                self.borrowed[k] = False


def _align(
    batch: RecordBatch, schema: Schema, borrow: Bool = True
) raises -> _Aligned:
    """`align_batch` without the copies: see `_Aligned`. `borrow=False` casts
    every column, which is the reference the borrowing path is tested
    against."""
    var out = _Aligned()
    var cols = schema.columns()
    for k in range(len(cols)):
        ref f = cols[k]
        var at = _column_for(batch, f, f.name)
        if at < 0:
            out.roots.append(
                _missing_column(out.own, schema, f, batch.num_rows)
            )
            out.borrowed.append(False)
            continue
        var src = batch.roots[at]
        if borrow and tree_matches(
            batch.arena,
            src,
            schema.store,
            f.type,
            f.name,
            f.id,
            not f.required,
        ):
            out.roots.append(src)
            out.borrowed.append(True)
            continue
        out.roots.append(
            cast_tree(
                batch.arena,
                src,
                schema.store,
                f.type,
                f.name,
                f.id,
                not f.required,
                out.own,
                write=True,
            )
        )
        out.borrowed.append(False)
    return out^


# ── writing one Parquet file ────────────────────────────────────────────────
def write_parquet(
    columns: List[ColumnTree], schema: Schema, options: WriteOptions
) raises -> List[UInt8]:
    var arena = ArrayArena()
    var roots = List[Int]()
    for k in range(len(columns)):
        roots.append(subtree_copy(columns[k].arena, columns[k].root, arena))
    return encode_parquet(arena, roots, schema, options)


def encode_parquet(
    arena: ArrayArena, roots: List[Int], schema: Schema, options: WriteOptions
) raises -> List[UInt8]:
    """One Parquet file of the arrays at `roots`, which are already aligned
    to `schema`. The arena may hold other arrays too; only `roots` and what
    they reach are written."""
    var sink = ListSink()
    _ = write_parquet_to(arena, roots, schema, options, sink)
    var out = List[UInt8]()
    swap(out, sink.bytes)
    return out^


def write_parquet_to[
    S: ByteSink
](
    arena: ArrayArena,
    roots: List[Int],
    schema: Schema,
    options: WriteOptions,
    mut sink: S,
) raises -> WrittenFile:
    """`encode_parquet`, handing each row group to `sink` as soon as it is
    encoded, and returning the footer the writer wrote — which is what the
    `data_file` is built from.

    A variant column named in `options.variant_shredding`, or any other
    when `options.shred_variants` is on and inference finds a shape for
    it, is written shredded: the columns are then copied into an arena of
    their own with those shredded, as the writer takes one arena. With
    neither, the arrays are written as they are."""
    if len(options.variant_shredding) == 0 and not options.shred_variants:
        return _write_parquet_to(arena, roots, schema, options, sink)
    var sites = variant_sites(
        arena, roots, schema, options.variant_inference_rows
    )
    var shapes = List[Optional[VariantShredding]]()
    var any_shredded = False
    for k in range(len(sites)):
        var name = schema.name_of(sites[k].field_id)
        if name in options.variant_shredding:
            shapes.append(options.variant_shredding[name].copy())
        elif options.shred_variants:
            shapes.append(
                infer_variant_shredding(arena, sites[k].node, sites[k].sample)
            )
        else:
            shapes.append(None)
        any_shredded = any_shredded or Bool(shapes[k])
    if not any_shredded:
        return _write_parquet_to(arena, roots, schema, options, sink)
    var own = ArrayArena()
    var own_roots = List[Int]()
    for k in range(len(roots)):
        own_roots.append(subtree_copy(arena, roots[k], own))
    var own_sites = variant_sites(own, own_roots, schema, 0)
    if len(own_sites) != len(sites):
        raise Error("iceberg: variant columns changed while being copied")
    shred_sites(own, own_roots, own_sites, shapes)
    return _write_parquet_to(own, own_roots, schema, options, sink)


def check_variant_shredding(schema: Schema, options: WriteOptions) raises:
    """Raise if a column `options.variant_shredding` names is in `schema` but
    is not a variant. A name that is not a column at all — one since
    dropped, say — is ignored, so that it never stops a write."""
    if len(options.variant_shredding) == 0:
        return
    for entry in options.variant_shredding.items():
        for k in range(len(schema.flat)):
            if schema.flat[k].name == entry.key and not schema.store.is_variant(
                schema.flat[k].type
            ):
                raise Error(
                    "iceberg: cannot shred '"
                    + entry.key
                    + "': only a variant column can be shredded"
                )


def bloom_filter_leaves(
    schema: Schema, wanted: List[BloomFilterOptions]
) raises -> List[BloomFilterOptions]:
    """`wanted`, from Iceberg column names to the paths of the Parquet leaves
    they are written as.

    Left out, without an error:

    - a name that is not a column, or is a struct, a list, a map or a variant;
    - `boolean`, for which Parquet has no filter;
    - `decimal` of precision up to 36. Every decimal is written here as 16
      fixed bytes, and a filter hashes what is stored; Iceberg Java hashes the
      fewest bytes the precision needs, whatever the file says, and would take
      a value that is there for absent.
    """
    var out = List[BloomFilterOptions]()
    if len(wanted) == 0 or schema.root < 0:
        return out^
    var names = List[String]()
    var paths = List[String]()
    var types = List[Int]()
    _leaf_paths(schema.store, schema.root, "", "", names, paths, types)
    for ref w in wanted:
        for k in range(len(names)):
            if names[k] != w.column:
                continue
            ref t = schema.store.nodes[types[k]]
            if (
                schema.store.is_variant(types[k])
                or t.prim == P_BOOLEAN
                or (t.prim == P_DECIMAL and t.precision <= 36)
            ):
                break
            var o = w.copy()
            o.column = paths[k]
            out.append(o^)
            break
    return out^


def _leaf_paths(
    store: TypeStore,
    ti: Int,
    name: String,
    path: String,
    mut names: List[String],
    mut paths: List[String],
    mut types: List[Int],
):
    """Every primitive under type `ti`: its Iceberg name, its Parquet path and
    its type. The two differ under a list and a map."""
    ref t = store.nodes[ti]
    if t.kind == TK_PRIMITIVE:
        names.append(name)
        paths.append(path)
        types.append(ti)
    elif t.kind == TK_STRUCT:
        var dot = "" if name == "" else "."
        for k in range(len(t.fields)):
            ref f = t.fields[k]
            _leaf_paths(
                store,
                f.type,
                String(name, dot, f.name),
                String(path, dot, f.name),
                names,
                paths,
                types,
            )
    elif t.kind == TK_LIST:
        _leaf_paths(
            store,
            t.element,
            name + ".element",
            path + ".list.element",
            names,
            paths,
            types,
        )
    elif t.kind == TK_MAP:
        for part in [(String(".key"), t.key), (String(".value"), t.value)]:
            _leaf_paths(
                store,
                part[1],
                name + part[0],
                path + ".key_value" + part[0],
                names,
                paths,
                types,
            )


def _write_parquet_to[
    S: ByteSink
](
    arena: ArrayArena,
    roots: List[Int],
    schema: Schema,
    options: WriteOptions,
    mut sink: S,
) raises -> WrittenFile:
    var opts = WriterOptions()
    opts.codec = codec_value(options.codec)
    opts.row_group_size = options.row_group_rows
    opts.data_page_size = options.page_size
    opts.compression_level = options.compression_level
    opts.use_dictionary = options.use_dictionary
    opts.num_workers = options.num_workers
    opts.bloom_filters = bloom_filter_leaves(schema, options.bloom_filters)
    var writer = ParquetWriter[AllCodecs](opts^)
    writer.add_metadata("iceberg.schema", schema.to_json())
    writer.write_batch_to(arena, roots, sink)
    return writer^.finish_to(sink)


def data_file_from_parquet(
    data: List[UInt8],
    path: String,
    schema: Schema,
    spec: PartitionSpec,
    partition: List[Datum],
    sort_order_id: Int,
    options: WriteOptions,
) raises -> DataFile:
    """Read back the footer of a file already in memory and turn it into a
    `data_file`. Only the footer is parsed, from `data` where it lies."""
    return data_file_from_footer(
        read_footer(Span(data)),
        len(data),
        path,
        schema,
        spec,
        partition,
        sort_order_id,
        options,
    )


def data_file_from_footer(
    meta: FileMetaData,
    file_size: Int,
    path: String,
    schema: Schema,
    spec: PartitionSpec,
    partition: List[Datum],
    sort_order_id: Int,
    options: WriteOptions,
) raises -> DataFile:
    """A `data_file` from a Parquet footer: the one the writer hands back
    from `finish_to`, so nothing is read back out of the file at all."""
    var leaves = build_schema(meta.schema).leaves.copy()
    var sizes = List[ColumnMetrics]()
    var metrics = List[ColumnMetrics]()
    for leaf in range(len(leaves)):
        ref lc = leaves[leaf]
        var fid = Int(lc.field_id)
        if fid < 0:
            continue
        if not schema.has_field(fid):
            continue
        var af = schema.find_field(fid)
        ref t = schema.store.nodes[af.type]
        var size: Int64 = 0
        var values: Int64 = 0
        var nulls: Int64 = 0
        var has_nulls = False
        var lo = ScalarValue()
        var hi = ScalarValue()
        var have_bounds = False
        for rg in range(len(meta.row_groups)):
            ref chunk = meta.row_groups[rg].columns[leaf]
            if not chunk.meta_data:
                continue
            ref cm = chunk.meta_data.value()
            size += cm.total_compressed_size
            values += cm.num_values
            if not cm.statistics:
                continue
            var st = decode_stats(lc, cm.statistics.value())
            if st.has_null_count:
                nulls += st.null_count
                has_nulls = True
            if st.has_min_max:
                if not have_bounds:
                    lo = st.min.copy()
                    hi = st.max.copy()
                    have_bounds = True
                else:
                    if _scalar_less(st.min, lo):
                        lo = st.min.copy()
                    if _scalar_less(hi, st.max):
                        hi = st.max.copy()
        var cs = ColumnMetrics.blank(fid)
        cs.value_count = size
        cs.has_value_count = True
        sizes.append(cs^)

        var m = ColumnMetrics.blank(fid)
        m.value_count = values
        m.has_value_count = True
        if has_nulls:
            m.null_value_count = nulls
            m.has_null_value_count = True
        if have_bounds:
            var lower = bound_bytes(lo, t.prim, t.precision, t.scale)
            if lower[1]:
                m.lower_bound = truncate_lower(
                    lower[0], t.prim, options.truncate
                )
                m.has_lower = True
            var upper = bound_bytes(hi, t.prim, t.precision, t.scale)
            if upper[1]:
                var cut = truncate_upper(upper[0], t.prim, options.truncate)
                if cut[1]:
                    m.upper_bound = cut[0].copy()
                    m.has_upper = True
        metrics.append(m^)
    _variant_metrics(meta, schema, sizes, metrics, options.truncate)

    return DataFile(
        CONTENT_DATA,
        path,
        String("PARQUET"),
        partition.copy(),
        Int64(meta.num_rows),
        Int64(file_size),
        sizes^,
        metrics^,
        List[UInt8](),
        False,
        _split_offsets(meta),
        List[Int](),
        sort_order_id,
        True,
        0,
        False,
        String(""),
        False,
        0,
        False,
        0,
        False,
    )


def _variant_metrics(
    meta: FileMetaData,
    schema: Schema,
    mut sizes: List[ColumnMetrics],
    mut metrics: List[ColumnMetrics],
    truncate: Int,
) raises:
    """Metrics for each variant column: the field id is on the Parquet group,
    and its `metadata` and `value` leaves have none, so the leaf loop above
    never sees them. The size is every leaf under the group; the value and
    null counts are the `metadata` leaf's, which is null exactly where the
    variant is — a variant null inside a present value is not a null value,
    as the spec says. A shredded column also gets the spec's per-path
    bounds (`_variant_bounds`); an unshredded one has none."""
    var ps = build_schema(meta.schema)
    for g in range(len(ps.nodes)):
        ref group = ps.nodes[g]
        var fid = Int(group.field_id)
        if group.is_leaf or fid < 0 or not schema.has_field(fid):
            continue
        if not schema.store.is_variant(schema.find_field(fid).type):
            continue
        var size: Int64 = 0
        var values: Int64 = 0
        var nulls: Int64 = 0
        var has_values = False
        var has_nulls = False
        for leaf in range(len(ps.leaves)):
            var up = ps.leaves[leaf].node
            while up >= 0 and up != g:
                up = ps.nodes[up].parent
            if up != g:
                continue
            var counts = (
                ps.nodes[ps.leaves[leaf].node].parent == g
                and ps.nodes[ps.leaves[leaf].node].name == "metadata"
            )
            for rg in range(len(meta.row_groups)):
                ref chunk = meta.row_groups[rg].columns[leaf]
                if not chunk.meta_data:
                    continue
                ref cm = chunk.meta_data.value()
                size += cm.total_compressed_size
                if not counts:
                    continue
                values += cm.num_values
                has_values = True
                if cm.statistics:
                    var st = decode_stats(
                        ps.leaves[leaf], cm.statistics.value()
                    )
                    if st.has_null_count:
                        nulls += st.null_count
                        has_nulls = True
        var cs = ColumnMetrics.blank(fid)
        cs.value_count = size
        cs.has_value_count = True
        sizes.append(cs^)
        var m = ColumnMetrics.blank(fid)
        if has_values:
            m.value_count = values
            m.has_value_count = True
        if has_nulls:
            m.null_value_count = nulls
            m.has_null_value_count = True
        var bounds = _variant_bounds(meta, ps, g, truncate)
        if bounds:
            m.lower_bound = bounds.value()[0].copy()
            m.upper_bound = bounds.value()[1].copy()
            m.has_lower = True
            m.has_upper = True
        metrics.append(m^)


# ── per-path bounds of a shredded variant ───────────────────────────────────
@fieldwise_init
struct _PathBound(Copyable, Movable):
    var path: String
    """The normalized JSON path, `$['a']['b']`, or `$` for the root."""
    var lower: List[UInt8]
    var has_lower: Bool
    var upper: List[UInt8]
    var has_upper: Bool


def normalized_path(names: List[String]) -> String:
    """`$` followed by `['name']` per object field, escaped as RFC 9535's
    normalized paths are (and Java's `PathUtil.toNormalizedPath`)."""
    var out = String("$")
    for k in range(len(names)):
        out += "['"
        for cp in names[k].codepoints():
            var c = Int(cp.to_u32())
            if c == 0x08:
                out += "\\b"
            elif c == 0x09:
                out += "\\t"
            elif c == 0x0A:
                out += "\\n"
            elif c == 0x0C:
                out += "\\f"
            elif c == 0x0D:
                out += "\\r"
            elif c == 0x27:
                out += "\\'"
            elif c == 0x5C:
                out += "\\\\"
            elif c < 0x20:
                out += "\\u00"
                out += _hex_digit(c >> 4)
                out += _hex_digit(c & 0xF)
            else:
                out += String(cp)
        out += "']"
    return out^


def _hex_digit(d: Int) -> String:
    return String(chr(d + 48 if d < 10 else d + 87))


def _child_of(ps: ParquetSchema, node: Int, name: StringSpan) -> Int:
    for c in ps.nodes[node].children:
        if ps.nodes[c].name == name:
            return c
    return -1


def _value_all_null(
    meta: FileMetaData, ps: ParquetSchema, node: Int
) raises -> Bool:
    """Whether every row of the shredded `value` leaf at `node` is null or a
    variant null, by its statistics alone; False when they do not say."""
    var leaf = ps.nodes[node].leaf
    for rg in range(len(meta.row_groups)):
        ref chunk = meta.row_groups[rg].columns[leaf]
        if not chunk.meta_data:
            return False
        ref cm = chunk.meta_data.value()
        if not cm.statistics:
            return False
        var st = decode_stats(ps.leaves[leaf], cm.statistics.value())
        if st.has_min_max:
            # Only variant nulls (the one byte 0x00) besides the nulls.
            if (
                len(st.min.b) > 0
                and st.min.b[0] == 0
                and len(st.max.b) > 0
                and st.max.b[0] == 0
            ):
                continue
            return False
        if not st.has_null_count or st.null_count != cm.num_values:
            return False
    return True


def _bound_type(ps: ParquetSchema, leaf: Int) -> Int:
    """The Variant type a shredded primitive's bounds are written as, from
    its Parquet column (what Java's `ParquetVariantUtil.convert` gives), or
    -1 when it gets none. A decimal is `VT_DECIMAL16` here and re-encoded at
    its precision's width; a timestamp says its unit and zone itself.

    UUID bounds are left out: Java orders UUIDs across row groups by
    `java.util.UUID.compareTo`, which compares signed halves and so
    disagrees with the unsigned byte order Parquet's statistics use."""
    ref t = ps.leaves[leaf].arrow
    var id = t.id
    if t.extension != "":
        return -1
    if id == AT_BOOL:
        return VT_TRUE
    if id == AT_INT8:
        return VT_INT8
    if id == AT_INT16:
        return VT_INT16
    if id == AT_INT32:
        return VT_INT32
    if id == AT_INT64:
        return VT_INT64
    if id == AT_FLOAT32:
        return VT_FLOAT
    if id == AT_FLOAT64:
        return VT_DOUBLE
    if id == AT_UTF8:
        return VT_STRING
    if id == AT_BINARY:
        return VT_BINARY
    if id == AT_DATE32:
        return VT_DATE
    if id == AT_TIME64 and t.unit == TU_MICRO:
        return VT_TIME_NTZ
    if id == AT_TIMESTAMP and (t.unit == TU_MICRO or t.unit == TU_NANO):
        return _VT_ANY_TIMESTAMP
    if id == AT_DECIMAL128:
        return _VT_ANY_DECIMAL
    return -1


comptime _VT_ANY_TIMESTAMP = 1000
comptime _VT_ANY_DECIMAL = 1001


def _stat_int128(v: ScalarValue) -> Int128:
    """A decimal statistic: an INT32/INT64 one as is, a fixed-length one as
    big-endian two's complement."""
    if v.kind != SV_BYTES:
        return Int128(v.i)
    var u = UInt128(0)
    for k in range(len(v.b)):
        u = (u << 8) | UInt128(v.b[k])
    var bits = 8 * len(v.b)
    if bits > 0 and bits < 128 and (v.b[0] & 0x80) != 0:
        u |= ~UInt128(0) << UInt128(bits)
    return bitcast[DType.int128](u)


def _bound_less(vt: Int, a: ScalarValue, b: ScalarValue) -> Bool:
    if vt == _VT_ANY_DECIMAL:
        return _stat_int128(a) < _stat_int128(b)
    if vt == VT_FLOAT or vt == VT_DOUBLE:
        return a.f < b.f
    if vt == VT_STRING or vt == VT_BINARY:
        var n = min(len(a.b), len(b.b))
        for k in range(n):
            if a.b[k] != b.b[k]:
                return a.b[k] < b.b[k]
        return len(a.b) < len(b.b)
    return a.i < b.i


def _encode_bound(
    vt: Int, ps: ParquetSchema, leaf: Int, v: ScalarValue, mut out: List[UInt8]
) raises:
    ref t = ps.leaves[leaf].arrow
    if vt == VT_TRUE:
        encode_bool(out, v.i != 0)
    elif vt == VT_INT8 or vt == VT_INT16 or vt == VT_INT32 or vt == VT_INT64:
        encode_int_as(out, v.i, vt)
    elif vt == VT_FLOAT:
        encode_float(out, Float32(v.f))
    elif vt == VT_DOUBLE:
        encode_double(out, v.f)
    elif vt == VT_STRING:
        encode_string(out, Span(v.b))
    elif vt == VT_BINARY:
        encode_binary(out, Span(v.b))
    elif vt == VT_DATE:
        encode_date(out, Int32(v.i))
    elif vt == VT_TIME_NTZ:
        encode_time(out, v.i)
    elif vt == _VT_ANY_TIMESTAMP:
        encode_timestamp(out, v.i, t.tz != "", t.unit == TU_NANO)
    else:
        encode_decimal(out, _stat_int128(v), t.scale, t.precision)


def _primitive_bound(
    meta: FileMetaData,
    ps: ParquetSchema,
    node: Int,
    path: String,
    truncate: Int,
    mut out: List[_PathBound],
) raises:
    """The bounds of one shredded primitive `typed_value`, as Java's
    `ParquetMetrics` takes them: from every row group's statistics, none
    at all if a row group has none or a bound is NaN."""
    var leaf = ps.nodes[node].leaf
    var vt = _bound_type(ps, leaf)
    if vt < 0:
        return
    var lo = ScalarValue()
    var hi = ScalarValue()
    var have = False
    for rg in range(len(meta.row_groups)):
        ref chunk = meta.row_groups[rg].columns[leaf]
        if not chunk.meta_data:
            return
        ref cm = chunk.meta_data.value()
        if not cm.statistics:
            return
        var st = decode_stats(ps.leaves[leaf], cm.statistics.value())
        if not st.has_min_max:
            if not st.has_null_count:
                return
            continue
        if not have:
            lo = st.min.copy()
            hi = st.max.copy()
            have = True
            continue
        if _bound_less(vt, st.min, lo):
            lo = st.min.copy()
        if _bound_less(vt, hi, st.max):
            hi = st.max.copy()
    if not have:
        return
    if (vt == VT_FLOAT or vt == VT_DOUBLE) and (lo.f != lo.f or hi.f != hi.f):
        return
    var lower = List[UInt8]()
    var upper = List[UInt8]()
    var has_upper = True
    if vt == VT_STRING or vt == VT_BINARY:
        var kind = P_STRING if vt == VT_STRING else P_BINARY
        lo.b = truncate_lower(lo.b, kind, truncate)
        var cut = truncate_upper(hi.b, kind, truncate)
        has_upper = cut[1]
        hi.b = cut[0].copy()
    _encode_bound(vt, ps, leaf, lo, lower)
    if has_upper:
        _encode_bound(vt, ps, leaf, hi, upper)
    out.append(_PathBound(path, lower^, True, upper^, has_upper))


def _pair_bounds(
    meta: FileMetaData,
    ps: ParquetSchema,
    node: Int,
    names: List[String],
    truncate: Int,
    mut out: List[_PathBound],
) raises:
    """Bounds under one `value`/`typed_value` pair, following Java's
    `MetricsVariantVisitor`: a primitive gets bounds only when its `value`
    holds nothing but nulls; an object's fields are visited whatever its
    own `value` holds, since a shredded field cannot be there too; an
    array, and everything inside one, gets none."""
    var typed = _child_of(ps, node, "typed_value")
    if typed < 0:
        return
    ref tn = ps.nodes[typed]
    if tn.is_leaf:
        var value = _child_of(ps, node, "value")
        if value >= 0 and not _value_all_null(meta, ps, value):
            return
        _primitive_bound(meta, ps, typed, normalized_path(names), truncate, out)
        return
    if len(tn.children) == 1 and ps.nodes[tn.children[0]].repetition == (
        REP_REPEATED
    ):
        return
    for c in tn.children:
        var more = names.copy()
        more.append(ps.nodes[c].name)
        _pair_bounds(meta, ps, c, more, truncate, out)


def _variant_bounds(
    meta: FileMetaData, ps: ParquetSchema, group: Int, truncate: Int
) raises -> Optional[Tuple[List[UInt8], List[UInt8]]]:
    """The `lower_bounds` and `upper_bounds` entries of a shredded variant
    column: two Variant objects keyed by normalized path, each serialized as
    its metadata followed by its value, sharing one metadata of every path
    with a bound. None when no path has one, as for an unshredded column."""
    var found = List[_PathBound]()
    _pair_bounds(meta, ps, group, List[String](), truncate, found)
    if len(found) == 0:
        return None
    # The metadata dictionary in Java's string order (a TreeSet there).
    var order = List[Int]()
    for k in range(len(found)):
        order.append(k)
    for i in range(1, len(order)):
        var j = i
        while j > 0 and java_string_less(
            found[order[j]].path, found[order[j - 1]].path
        ):
            var tmp = order[j]
            order[j] = order[j - 1]
            order[j - 1] = tmp
            j -= 1
    var builder = VariantBuilder()
    for k in order:
        _ = builder.key_id(found[k].path)
    var lo_names = List[String]()
    var lo_values = List[List[UInt8]]()
    var hi_names = List[String]()
    var hi_values = List[List[UInt8]]()
    for k in order:
        if found[k].has_lower:
            lo_names.append(found[k].path)
            lo_values.append(found[k].lower.copy())
        if found[k].has_upper:
            hi_names.append(found[k].path)
            hi_values.append(found[k].upper.copy())
    var lower_value = List[UInt8]()
    builder.object(lower_value, lo_names, lo_values)
    var upper_value = List[UInt8]()
    builder.object(upper_value, hi_names, hi_values)
    var lower = builder.metadata()
    var upper = lower.copy()
    lower.extend(Span(lower_value))
    upper.extend(Span(upper_value))
    return (lower^, upper^)


def _split_offsets(meta: FileMetaData) -> List[Int64]:
    """Iceberg's `data_file.split_offsets`: where each row group starts —
    what `ParquetReader.split_offsets` reports, from the footer alone."""
    var out = List[Int64](capacity=len(meta.row_groups))
    for rg in meta.row_groups:
        if rg.file_offset:
            out.append(rg.file_offset.value())
        elif len(rg.columns) and rg.columns[0].meta_data:
            ref cm = rg.columns[0].meta_data.value()
            var start = Int64(cm.data_page_offset)
            if cm.dictionary_page_offset:
                var d = cm.dictionary_page_offset.value()
                if d > 0 and d < start:
                    start = d
            out.append(start)
        else:
            out.append(0)
    return out^


def _scalar_less(a: ScalarValue, b: ScalarValue) raises -> Bool:
    if a.kind == SV_BYTES and b.kind == SV_BYTES:
        var n = len(a.b) if len(a.b) < len(b.b) else len(b.b)
        for k in range(n):
            if a.b[k] != b.b[k]:
                return a.b[k] < b.b[k]
        return len(a.b) < len(b.b)
    if a.kind == SV_FLOAT or b.kind == SV_FLOAT:
        return a.f < b.f
    if a.kind == SV_UINT and b.kind == SV_UINT:
        return a.u < b.u
    return a.i < b.i


# ── partitioning and the whole job ──────────────────────────────────────────
def _partition_key(values: List[Datum]) raises -> String:
    var out = String("")
    for k in range(len(values)):
        out += "\x01"
        if not values[k].valid:
            out += "N"
            continue
        out += "V"
        out += _hex(datum_to_bytes(values[k]))
    return out^


def write_data_files(
    io: FileIO,
    location: String,
    batches: List[RecordBatch],
    schema: Schema,
    spec: PartitionSpec,
    sort_order_id: Int,
    options: WriteOptions,
) raises -> List[DataFile]:
    """Write every batch out, one Parquet file per partition per batch."""
    check_variant_shredding(schema, options)
    var out = List[DataFile]()
    var cols = schema.columns()
    var counter = 0
    for b in range(len(batches)):
        ref batch = batches[b]
        var aligned = _align(batch, schema)
        var n = batch.num_rows
        if n == 0:
            continue

        # ── which rows go where ────────────────────────────────────────────
        var keys = List[String]()
        var groups = Dict[String, Int]()
        var group_values = List[List[Datum]]()
        var group_keep = List[List[Bool]]()
        var group_count = List[Int]()
        if len(spec.fields) == 0:
            keys.append(String(""))
            groups[String("")] = 0
            group_values.append(List[Datum]())
            group_keep.append(List[Bool](length=n, fill=True))
            group_count.append(n)
        else:
            # A partition source may be a field nested in a struct
            # (`identity(a.b)`, `bucket[4](a.b)`), which the spec allows: the
            # leaf is flattened out of its column once per batch, with the
            # structs above it contributing their nulls.
            var source_arrays = List[ArrayData]()
            var source_types = List[Int]()
            for f in range(len(spec.fields)):
                var src_id = spec.fields[f].source_id
                var top = schema.top_ancestor_id(src_id)
                var slot = -1
                for k in range(len(cols)):
                    if cols[k].id == top:
                        slot = k
                        break
                if slot < 0:
                    raise Error(
                        "iceberg: partition field '"
                        + spec.fields[f].name
                        + "' has no source column in the schema"
                    )
                var path = List[Int]()
                if src_id != top and not find_struct_path(
                    schema.store, cols[slot].type, src_id, path
                ):
                    raise Error(
                        "iceberg: partition field '"
                        + spec.fields[f].name
                        + "' is inside a list or a map, which cannot be"
                        " partitioned on"
                    )
                if aligned.borrowed[slot]:
                    source_arrays.append(
                        flatten_leaf(batch.arena, aligned.roots[slot], path)
                    )
                else:
                    source_arrays.append(
                        flatten_leaf(aligned.own, aligned.roots[slot], path)
                    )
                source_types.append(schema.find_field(src_id).type)
            for r in range(n):
                var values = List[Datum]()
                for f in range(len(spec.fields)):
                    ref t = schema.store.nodes[source_types[f]]
                    var v = _extract(
                        source_arrays[f],
                        r,
                        t.prim,
                        t.precision,
                        t.scale,
                        t.length,
                    )
                    values.append(spec.fields[f].transform.apply(v))
                var key = _partition_key(values)
                if key in groups:
                    var g = groups[key]
                    group_keep[g][r] = True
                    group_count[g] += 1
                else:
                    var g = len(keys)
                    groups[key] = g
                    keys.append(key)
                    group_values.append(values^)
                    group_keep.append(List[Bool](length=n, fill=False))
                    group_keep[g][r] = True
                    group_count.append(1)

        # ── one file per group ─────────────────────────────────────────────
        for g in range(len(keys)):
            var sink = ListSink()
            var written: WrittenFile
            if group_count[g] == n:
                # The whole batch is one file: write the columns from where
                # they are. That is the batch's own arena when every column
                # already matched the schema, and no copy is made at all.
                if not aligned.all_borrowed() and not aligned.none_borrowed():
                    aligned.adopt_borrowed(batch)
                if aligned.all_borrowed():
                    written = write_parquet_to(
                        batch.arena, aligned.roots, schema, options, sink
                    )
                else:
                    written = write_parquet_to(
                        aligned.own, aligned.roots, schema, options, sink
                    )
            else:
                var arena = ArrayArena()
                var roots = List[Int]()
                for k in range(len(aligned.roots)):
                    if aligned.borrowed[k]:
                        roots.append(
                            filter_tree(
                                batch.arena,
                                aligned.roots[k],
                                group_keep[g],
                                group_count[g],
                                arena,
                            )
                        )
                    else:
                        roots.append(
                            filter_tree(
                                aligned.own,
                                aligned.roots[k],
                                group_keep[g],
                                group_count[g],
                                arena,
                            )
                        )
                written = write_parquet_to(arena, roots, schema, options, sink)
            var dir = join_path(location, "data")
            var rel = partition_path(spec, group_values[g])
            if rel != "":
                dir = join_path(dir, rel)
            var name = uuid4() + "-" + zero_pad(counter, 5) + ".parquet"
            counter += 1
            var path = join_path(dir, name)
            io.write_all(path, Span(sink.bytes))
            out.append(
                data_file_from_footer(
                    written.metadata,
                    written.file_size,
                    path,
                    schema,
                    spec,
                    group_values[g],
                    sort_order_id,
                    options,
                )
            )
    return out^
