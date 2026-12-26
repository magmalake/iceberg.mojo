"""The test suite for iceberg.mojo. Run with `pixi run test` from the repo root.

Everything that touches `tests/fixtures/` is a *parity* test: the expected
values were produced by iceberg-rust 0.10.1 (through iceberg-rs.mojo) or by
PyIceberg, never by this implementation. See `tests/fixtures/PROVENANCE.md`.
"""

from std.collections import Dict
from std.ffi import external_call
from std.memory import bitcast
from std.os import getenv, makedirs
from std.sys import argv
from std.sys.info import CompilationTarget
from std.pathlib import Path
from std.testing import (
    TestSuite,
    assert_equal,
    assert_true,
    assert_false,
    assert_raises,
)

from deflate import gzip
from iceberg.json import parse_json, Json, substr
from iceberg.schema import Schema
from iceberg.metadata import TableMetadata, SnapshotRef
from iceberg.maintain import ExpirePolicy
from iceberg.io import FileIO, basename, dirname, join_path, strip_scheme
from iceberg.catalog.filesystem import (
    CLAIM_STALE_MS,
    FilesystemCatalog,
    Table,
    claim_file_name,
    write_first_metadata,
    metadata_files_of_version,
    rivals_of_version,
    find_latest_metadata,
    read_metadata_file,
    read_version_hint,
)
from iceberg.catalog.version_lock import take_version_lock, version_lock_name
from iceberg.catalog.rest import (
    LoadTableResult,
    commit_append_body,
    RestCatalog,
    RestCatalogConfig,
    encode_namespace,
    ACCESS_DELEGATION_HEADER,
    VENDED_CREDENTIALS,
)
from iceberg.catalog.sql import (
    SqlCatalog,
)
from iceberg.catalog._sqldriver import (
    SqlDriver,
    _placeholders,
    is_postgres_uri,
    is_unique_violation,
    sqlite_path_from_uri,
)
from iceberg.puffin import (
    BLOB_DELETION_VECTOR_V1,
    PuffinFile,
    PuffinWriter,
    decompress_blob,
    deleted_positions,
    read_blob_bytes,
    read_deletion_vector,
)
from roaring import Bitmap64
from iceberg.read import (
    _vector_leaf,
    eval_leaf,
    read_data_file_table,
    META_FILE,
    META_LAST_UPDATED,
    META_PARTITION,
    META_POS,
    META_ROW_ID,
    META_SPEC_ID,
    NameMapping,
    ScanOptions,
    ScanResult,
)
from iceberg.append import (
    metadata_file_name,
    next_metadata_version,
    prepare_append,
)
from iceberg.commit import (
    FileChanges,
    RemovedFile,
    OP_DELETE,
    is_stale_removal,
    prepare_commit,
)
from iceberg.delete import (
    MODE_COPY_ON_WRITE,
    MODE_MERGE_ON_READ,
    PROP_DELETE_MODE,
    delete_mode_of,
)
from iceberg import ColumnTree  # beside batch_of_columns, in the package
from iceberg.batch import (
    ColumnBuilder,
    NestedBuilder,
    batch_of,
    batch_of_columns,
    bools_at,
    floats_at,
    ints_at,
    list_at,
    strings_at,
)
from iceberg.util import now_ms, random_long, url_encode, uuid4, zero_pad
from iceberg.inspect import (
    METADATA_TABLES,
    arrow_cell_json,
    arrow_type_name,
    metadata_table,
)
from threads import parallel_for
from iceberg.update_schema import (
    UpdateSchema,
    default_json_for,
    prepare_schema_update,
    schema_update_body,
)
from std.random import seed
from iceberg.manifest_write import (
    manifest_entry_schema_json,
    manifest_list_schema_json,
    PartitionTyping,
)
from iceberg.scan import (
    FileScanTask,
    TableScan,
    _worker_split,
)
from iceberg.transforms import (
    parse_transform,
    NULLS_FIRST,
    SORT_ASC,
    SortField,
    SortOrder,
)
from iceberg.write import (
    WriteOptions,
    _align,
    align_batch,
    data_file_from_footer,
    data_file_from_parquet,
    encode_parquet,
    write_parquet_to,
    write_data_files,
    write_parquet,
    escape_path,
    human_partition_value,
    partition_path,
    truncate_lower,
    truncate_upper,
)
from std.memory import bitcast

from parquet import (
    FileSink,
    ListSink,
    ParquetReader,
    ParquetWriter,
    RecordBatch,
    WriterOptions,
)
from thrift import CompressionCodec
from parquet.codec import AllCodecs
from parquet.arrow import (
    AT_FLOAT32,
    AT_FLOAT64,
    AT_INT8,
    AT_INT16,
    AT_INT32,
    AT_INT64,
    AT_LIST,
    AT_MAP,
    AT_STRUCT,
    AT_UINT8,
    AT_UINT16,
    AT_UINT32,
    ArrayData,
    ArrowType,
    bit_set,
    load_i64,
)
from iceberg.kernels import (
    extract_datum,
    int_at,
    filter_array,
    sel_and,
    sel_any,
    sel_apply_validity,
    sel_compare,
    sel_count,
    sel_not,
    sel_or,
)
from objectstore.http import (
    batch_stats,
    pool_stats,
    reset_batch_stats,
    reset_pool_stats,
)
from iceberg.manifest import (
    ManifestCache,
    DataFile,
    read_manifest_list,
    read_manifest_list_io,
    read_manifest_at,
    STATUS_ADDED,
    CONTENT_DATA,
    CONTENT_POSITION_DELETES,
    DATA_FILE_WIRE_VERSION,
    decode_data_files,
    encode_data_files,
)
from iceberg.types import (
    NestedField,
    TypeStore,
    P_INT,
    P_LONG,
    P_STRING,
    P_DATE,
    P_TIME,
    P_TIMESTAMP,
    P_TIMESTAMPTZ,
    P_DECIMAL,
    P_UUID,
    P_FIXED,
    P_BINARY,
    P_BOOLEAN,
    P_DOUBLE,
    P_FLOAT,
    P_TIMESTAMP_NS,
    P_TIMESTAMPTZ_NS,
)
from iceberg.values import (
    Datum,
    datum_from_json_prim,
    decimal_text,
    compare,
    decimal_from_text,
    decimal_text,
    hex_bytes,
    hex_text,
    uuid_bytes,
    uuid_text,
    parse_iso,
    iso_text,
    civil_from_days,
    days_from_civil,
    MICROS_PER_DAY,
    MICROS_PER_HOUR,
    datum_from_bytes_prim,
    datum_to_bytes,
    int64_to_be_twos,
    be_twos_to_int64,
)
from iceberg.expressions import (
    Expr,
    parse_filter,
    bind,
    rewrite_not,
    project_inclusive,
    project_strict,
    ManifestEvaluator,
    InclusiveMetricsEvaluator,
    ResidualEvaluator,
    FieldSummary,
    ColumnMetrics,
    OP_EQ,
    OP_LT,
    OP_LT_EQ,
    OP_GT,
    OP_GT_EQ,
    OP_IN,
    OP_TRUE,
    OP_FALSE,
    OP_NOT_EQ,
    OP_NOT_IN,
    OP_AND,
    OP_OR,
    OP_NOT,
    op_name,
)
from iceberg.transforms import (
    Transform,
    parse_transform,
    bucket_of,
    iceberg_hash,
    truncate_codepoints,
    PartitionField,
    PartitionSpec,
    T_IDENTITY,
    T_BUCKET,
    T_TRUNCATE,
    T_YEAR,
    T_MONTH,
    T_DAY,
    T_HOUR,
    T_VOID,
    T_UNKNOWN,
)


comptime FIXTURES = String("tests/fixtures")


def read_file(path: String) raises -> String:
    with open(path, "r") as f:
        return f.read()


# ══ JSON ════════════════════════════════════════════════════════════════════
def test_json_scalars() raises:
    var d = parse_json('{"a":9223372036854775807,"b":-9223372036854775808}')
    assert_equal(d.as_int(d.get(d.root, "a")), 9223372036854775807)
    assert_equal(d.as_int(d.get(d.root, "b")), -9223372036854775808)


def test_json_integers_past_64_bits() raises:
    """They raise when read as an integer, and keep their digits otherwise."""
    for text in [
        String("9223372036854775808"),
        String("-9223372036854775809"),
        String("18446744073709551617"),
        String("123456789012345678901234567890"),
        String("1e19"),
    ]:
        var d = parse_json('{"a":' + text + ',"b":"' + text + '"}')
        with assert_raises():
            _ = d.as_int(d.get(d.root, "a"))
        with assert_raises():
            _ = d.as_int(d.get(d.root, "b"))
        assert_equal(d.as_float(d.get(d.root, "a")), Float64(text))
        if text != "1e19":
            assert_equal(d.dump(d.get(d.root, "a")), text)


def test_filter_literal_past_64_bits() raises:
    """It used to wrap: this one compared `id` with 1."""
    var schema = Schema.parse(WRITE_SCHEMA)
    with assert_raises(contains="does not fit 64 bits"):
        _ = bind(parse_filter('["=","id",18446744073709551617]'), schema)


def test_metadata_integer_past_64_bits() raises:
    var idx = parse_json(read_file(FIXTURES + "/index.json"))
    var text = read_file(current_metadata_path(idx, "evolved"))
    _ = TableMetadata.parse(text)
    with assert_raises(contains="does not fit 64 bits"):
        _ = TableMetadata.parse(
            text.replace(
                '"last-updated-ms"',
                '"last-updated-ms":18446744073709551617,"ignored"',
            )
        )


def test_json_round_trip() raises:
    var texts = [
        String('{"a":1,"b":[1,2.5,true,null,"x"],"c":{"d":-0.5}}'),
        String("[]"),
        String("{}"),
        String('"\\u00e9\\ud83d\\ude00"'),
        String('{"k":"a\\"b\\\\c\\nd"}'),
    ]
    for k in range(len(texts)):
        var d = parse_json(texts[k])
        var again = parse_json(d.dump_root())
        assert_equal(d.dump_root(), again.dump_root())


def test_json_escapes() raises:
    var d = parse_json('{"k":"a\\"b\\\\c\\nd\\u0041"}')
    var want = String('a"b') + String("\\") + String("c\ndA")
    assert_equal(d.req_string(d.root, "k"), want)


def test_json_errors() raises:
    with assert_raises():
        _ = parse_json("{")
    with assert_raises():
        _ = parse_json("[1,]x")
    with assert_raises():
        _ = parse_json("tru")


# ══ types and schema ════════════════════════════════════════════════════════
def test_schema_nested_names() raises:
    var s = Schema.parse(
        '{"type":"struct","schema-id":3,"identifier-field-ids":[1],"fields":['
        '{"id":1,"name":"id","required":true,"type":"long"},'
        '{"id":2,"name":"d","required":false,"type":"decimal(9, 2)"},'
        '{"id":3,"name":"n","required":false,"type":{"type":"struct","fields":['
        '{"id":4,"name":"x","required":false,"type":"string"}]}},'
        '{"id":5,"name":"l","required":false,"type":{"type":"list",'
        '"element-id":6,"element":"int","element-required":true}},'
        '{"id":7,"name":"m","required":false,"type":{"type":"map","key-id":8,'
        '"key":"string","value-id":9,"value":"double","value-required":false}}]}'
    )
    assert_equal(s.schema_id, 3)
    assert_equal(s.find_by_name("n.x").id, 4)
    assert_equal(s.find_by_name("l.element").id, 6)
    assert_equal(s.find_by_name("m.key").id, 8)
    assert_equal(s.find_by_name("m.value").id, 9)
    assert_equal(s.name_of(4), "n.x")
    assert_equal(s.store.type_name(s.find_field(2).type), "decimal(9, 2)")
    assert_equal(s.identifier_field_ids[0], 1)
    assert_equal(s.highest_field_id(), 9)


def test_schema_all_primitives() raises:
    var names = [
        String("boolean"),
        String("int"),
        String("long"),
        String("float"),
        String("double"),
        String("date"),
        String("time"),
        String("timestamp"),
        String("timestamptz"),
        String("timestamp_ns"),
        String("timestamptz_ns"),
        String("string"),
        String("uuid"),
        String("binary"),
        String("unknown"),
        String("variant"),
        String("fixed[16]"),
        String("decimal(38, 10)"),
        String("geometry"),
        String("geometry(srid:3857)"),
        String("geography"),
        String("geography(srid:4269, vincenty)"),
    ]
    var store = TypeStore()
    for k in range(len(names)):
        var i = store.parse_primitive(names[k])
        assert_equal(store.type_name(i), names[k])


def test_schema_unknown_type_tolerated() raises:
    # The spec requires readers to tolerate types from a newer version.
    var s = Schema.parse(
        '{"type":"struct","schema-id":0,"fields":['
        '{"id":1,"name":"weird","required":false,"type":"quaternion"}]}'
    )
    assert_equal(s.store.type_name(s.find_field(1).type), "quaternion")


def test_schema_defaults_round_trip() raises:
    var text = String(
        '{"type":"struct","schema-id":0,"fields":['
        '{"id":1,"name":"a","required":false,"type":"int",'
        '"initial-default":7,"write-default":9,"doc":"hello"}]}'
    )
    var s = Schema.parse(text)
    var back = parse_json(s.to_json())
    var f = back.at(back.get(back.root, "fields"), 0)
    assert_equal(back.as_int(back.get(f, "initial-default")), 7)
    assert_equal(back.as_int(back.get(f, "write-default")), 9)
    assert_equal(back.req_string(f, "doc"), "hello")


def test_schema_select() raises:
    var s = Schema.parse(
        '{"type":"struct","schema-id":0,"identifier-field-ids":[1],"fields":['
        '{"id":1,"name":"a","required":true,"type":"long"},'
        '{"id":2,"name":"b","required":false,"type":"string"}]}'
    )
    var p = s.select([1])
    assert_equal(len(p.columns()), 1)
    assert_true(p.has_field(1))
    assert_false(p.has_field(2))
    assert_equal(len(p.identifier_field_ids), 1)


# ══ values ══════════════════════════════════════════════════════════════════
def test_decimal_round_trip() raises:
    var cases = [
        String("0.00"),
        String("14.20"),
        String("-14.20"),
        String("10.65"),
        String("-0.01"),
        String("99999999.99"),
    ]
    for k in range(len(cases)):
        var d = decimal_from_text(cases[k], 10, 2)
        assert_equal(decimal_text(d.b, 2), cases[k])


def test_decimal_128_bit() raises:
    # decimal(38, 10) needs more than 64 bits of unscaled value.
    var t = String("12345678901234567890.1234567890")
    var d = decimal_from_text(t, 38, 10)
    assert_equal(decimal_text(d.b, 10), t)
    var neg = decimal_from_text("-" + t, 38, 10)
    assert_equal(decimal_text(neg.b, 10), "-" + t)


def test_twos_complement_minimal() raises:
    assert_equal(hex_text(int64_to_be_twos(0)), "00")
    assert_equal(hex_text(int64_to_be_twos(1)), "01")
    assert_equal(hex_text(int64_to_be_twos(127)), "7f")
    assert_equal(hex_text(int64_to_be_twos(128)), "0080")
    assert_equal(hex_text(int64_to_be_twos(-1)), "ff")
    assert_equal(hex_text(int64_to_be_twos(-128)), "80")
    assert_equal(hex_text(int64_to_be_twos(-129)), "ff7f")
    assert_equal(hex_text(int64_to_be_twos(1420)), "058c")
    assert_equal(
        be_twos_to_int64(int64_to_be_twos(-9223372036854775808)),
        -9223372036854775808,
    )


def test_uuid_text() raises:
    var u = String("f79c3e09-677c-4bbd-a479-3f349cb785e7")
    assert_equal(uuid_text(uuid_bytes(u)), u)
    assert_equal(hex_text(uuid_bytes(u)), "f79c3e09677c4bbda4793f349cb785e7")


def test_civil_days() raises:
    assert_equal(days_from_civil(1970, 1, 1), 0)
    assert_equal(days_from_civil(2017, 11, 16), 17486)
    assert_equal(days_from_civil(1969, 12, 31), -1)
    assert_equal(days_from_civil(1969, 1, 1), -365)
    var c = civil_from_days(-1)
    assert_equal(c[0], 1969)
    assert_equal(c[1], 12)
    assert_equal(c[2], 31)


def test_iso_round_trip() raises:
    assert_equal(parse_iso(P_DATE, "2017-11-16"), 17486)
    assert_equal(iso_text(P_DATE, 17486), "2017-11-16")
    assert_equal(parse_iso(P_TIME, "22:31:08"), 81068000000)
    assert_equal(
        parse_iso(P_TIMESTAMP, "2017-11-16T22:31:08"), 1510871468000000
    )
    assert_equal(
        parse_iso(P_TIMESTAMPTZ, "2017-11-16T14:31:08-08:00"), 1510871468000000
    )
    assert_equal(iso_text(P_TIMESTAMP, 1510871468000000), "2017-11-16T22:31:08")
    # Pre-epoch values must floor, not truncate toward zero.
    assert_equal(parse_iso(P_TIMESTAMP, "1969-12-31T23:59:59.999999"), -1)
    assert_equal(iso_text(P_TIMESTAMP, -1), "1969-12-31T23:59:59.999999")


def test_appendix_d_binary() raises:
    assert_equal(hex_text(datum_to_bytes(Datum.int_(1))), "01000000")
    assert_equal(hex_text(datum_to_bytes(Datum.long_(1))), "0100000000000000")
    assert_equal(
        hex_text(datum_to_bytes(Datum.double_(1.0))), "000000000000f03f"
    )
    assert_equal(
        hex_text(datum_to_bytes(Datum.string_("iceberg"))), "69636562657267"
    )
    assert_equal(
        datum_from_bytes_prim(P_INT, 0, 0, 0, hex_bytes("01000000")).i, 1
    )
    assert_equal(
        datum_from_bytes_prim(P_BOOLEAN, 0, 0, 0, hex_bytes("01")).i, 1
    )
    assert_equal(
        datum_from_bytes_prim(P_STRING, 0, 0, 0, hex_bytes("69636562657267")).s,
        "iceberg",
    )


def test_appendix_d_promoted_lengths() raises:
    """Bounds written before a promotion keep the *old* type's byte length."""
    # int -> long: 4 bytes for a long column.
    assert_equal(
        datum_from_bytes_prim(P_LONG, 0, 0, 0, hex_bytes("ffffffff")).i, -1
    )
    assert_equal(
        datum_from_bytes_prim(P_LONG, 0, 0, 0, hex_bytes("ffffffffffffffff")).i,
        -1,
    )
    # float -> double: 4 bytes for a double column.
    var f = datum_from_bytes_prim(P_DOUBLE, 0, 0, 0, hex_bytes("0000803f"))
    assert_equal(f.f, 1.0)
    # date -> timestamp: 4 bytes of days become microseconds.
    var ts = datum_from_bytes_prim(P_TIMESTAMP, 0, 0, 0, hex_bytes("4e440000"))
    assert_equal(ts.i, 17486 * 86400000000)


def test_datum_compare() raises:
    assert_equal(compare(Datum.long_(1), Datum.long_(2)), -1)
    assert_equal(compare(Datum.long_(2), Datum.long_(2)), 0)
    assert_equal(compare(Datum.string_("a"), Datum.string_("b")), -1)
    # NaN sorts last; -0.0 equals 0.0.
    var nan = Datum.double_(Float64(0.0) / Float64(0.0))
    assert_equal(compare(nan, Datum.double_(1e300)), 1)
    assert_equal(compare(Datum.double_(-0.0), Datum.double_(0.0)), 0)
    # Decimals compare through their bytes, so 128-bit values work.
    var big = decimal_from_text("12345678901234567890.1234567890", 38, 10)
    var small = decimal_from_text("1.0000000000", 38, 10)
    assert_equal(compare(small, big), -1)
    assert_equal(compare(big, small), 1)


# ══ transforms ══════════════════════════════════════════════════════════════
def test_transform_parsing() raises:
    assert_equal(parse_transform("identity").kind, T_IDENTITY)
    assert_equal(parse_transform("bucket[16]").param, 16)
    assert_equal(parse_transform("truncate[4]").param, 4)
    assert_equal(parse_transform("year").kind, T_YEAR)
    assert_equal(parse_transform("void").kind, T_VOID)
    var u = parse_transform("chronomancy[3]")
    assert_equal(u.kind, T_UNKNOWN)
    assert_false(u.can_project())
    assert_equal(u.raw, "chronomancy[3]")


def test_truncate_codepoints() raises:
    # Truncation counts code points, not bytes.
    assert_equal(truncate_codepoints("iceberg", 3), "ice")
    assert_equal(truncate_codepoints("измерение", 3), "изм")
    assert_equal(truncate_codepoints("abc", 10), "abc")
    assert_equal(truncate_codepoints("abc", 0), "")


def datum_for(
    type_name: String, doc: Json, node: Int, int_node: Int
) raises -> Datum:
    """Build a Datum from one transform-vector row."""
    if type_name == "int":
        return Datum.int_(doc.as_int(node))
    if type_name == "long":
        return Datum.long_(doc.as_int(node))
    if type_name == "string":
        return Datum.string_(doc.as_string(node))
    if type_name == "uuid":
        return Datum.uuid_(uuid_bytes(doc.as_string(node)))
    if type_name == "binary":
        return Datum.binary_(hex_bytes(doc.as_string(node)))
    if type_name.startswith("fixed"):
        return Datum.fixed_(hex_bytes(doc.as_string(node)))
    if type_name.startswith("decimal"):
        var ps = type_name.find("(").or_else(-1)
        var comma = type_name.find(",").or_else(-1)
        var close = type_name.find(")").or_else(-1)
        var p = Int(String(substr(type_name, ps + 1, comma).strip()))
        var sc = Int(String(substr(type_name, comma + 1, close).strip()))
        return decimal_from_text(doc.as_string(node), p, sc)
    if type_name == "date":
        return Datum.integral(P_DATE, doc.as_int(int_node))
    if type_name == "time":
        return Datum.integral(P_TIME, doc.as_int(int_node))
    if type_name == "timestamp":
        return Datum.integral(P_TIMESTAMP, doc.as_int(int_node))
    if type_name == "timestamptz":
        return Datum.integral(P_TIMESTAMPTZ, doc.as_int(int_node))
    raise Error("test: unhandled vector type '" + type_name + "'")


def test_transform_vectors() raises:
    """Gate (c): every transform vector produced by PyIceberg + the spec."""
    var doc = parse_json(read_file(FIXTURES + "/transform_vectors.json"))
    var n = doc.size(doc.root)
    assert_true(n > 200, "expected the full vector set, got " + String(n))
    var checked = 0
    var hashes_checked = 0
    for k in range(n):
        var row = doc.at(doc.root, k)
        var tname = doc.req_string(row, "transform")
        var type_name = doc.req_string(row, "type")
        var t = parse_transform(tname)
        var v = datum_for(
            type_name, doc, doc.get(row, "input"), doc.get(row, "input_int")
        )
        # The published 32-bit hash, where the generator recorded one.
        var hnode = doc.get(row, "hash")
        if hnode >= 0 and not doc.is_null(hnode):
            assert_equal(
                Int64(Int(iceberg_hash(v))),
                doc.as_int(hnode),
                "hash mismatch for " + tname + " " + type_name,
            )
            hashes_checked += 1
        var out = t.apply(v)
        var want = doc.get(row, "output")
        var what = tname + " " + type_name + " #" + String(k)
        if t.kind == T_VOID:
            assert_false(out.valid, what)
        elif t.kind == T_BUCKET:
            assert_equal(out.i, doc.as_int(want), what)
        elif t.kind == T_IDENTITY:
            assert_equal(out.repr_(), v.repr_(), what)
        elif t.kind == T_TRUNCATE:
            if doc.dump(want) == "-9223372036854775810":
                # Int64.MIN truncated to 10 is below the range. PyIceberg's
                # integers have no limit; ours wrap, as Java's `long` does.
                assert_equal(out.i, 9223372036854775806, what)
            elif type_name == "int" or type_name == "long":
                assert_equal(out.i, doc.as_int(want), what)
            elif type_name.startswith("decimal"):
                assert_equal(
                    decimal_text(out.b, out.scale), doc.as_string(want), what
                )
            elif type_name == "string":
                assert_equal(out.s, doc.as_string(want), what)
            else:
                assert_equal(hex_text(out.b), doc.as_string(want), what)
        else:
            assert_equal(out.i, doc.as_int(want), what)
        checked += 1
    print(
        "    transform vectors:",
        checked,
        "checked,",
        hashes_checked,
        "with hashes",
    )


def test_bucket_spec_vectors() raises:
    """Appendix B's own published test values, independent of the fixtures."""
    assert_equal(Int(iceberg_hash(Datum.int_(34))), 2017239379)
    assert_equal(Int(iceberg_hash(Datum.long_(34))), 2017239379)
    assert_equal(Int(iceberg_hash(Datum.string_("iceberg"))), 1210000089)
    assert_equal(
        Int(
            iceberg_hash(
                Datum.uuid_(uuid_bytes("f79c3e09-677c-4bbd-a479-3f349cb785e7"))
            )
        ),
        1488055340,
    )
    assert_equal(
        Int(iceberg_hash(Datum.binary_(hex_bytes("00010203")))), -188683207
    )
    assert_equal(
        Int(iceberg_hash(decimal_from_text("14.20", 9, 2))), -500754589
    )
    assert_equal(Int(iceberg_hash(Datum.integral(P_DATE, 17486))), -653330422)
    assert_equal(
        Int(iceberg_hash(Datum.integral(P_TIME, 81068000000))), -662762989
    )
    assert_equal(
        Int(iceberg_hash(Datum.integral(P_TIMESTAMP, 1510871468000000))),
        -2047944441,
    )
    # (2017239379 & Integer.MAX_VALUE) % 16 == 3
    assert_equal(bucket_of(Datum.int_(34), 16), 3)
    assert_equal(bucket_of(Datum.string_("iceberg"), 16), 9)


def test_partition_spec_json() raises:
    var doc = parse_json(
        '{"spec-id":1,"fields":[{"source-id":2,"field-id":1000,'
        '"transform":"bucket[4]","name":"id_bucket"},'
        '{"source-id":3,"field-id":1001,"transform":"day","name":"ts_day"}]}'
    )
    var spec = PartitionSpec.from_json(doc, doc.root)
    assert_equal(spec.spec_id, 1)
    assert_equal(len(spec.fields), 2)
    assert_equal(spec.fields[0].transform.kind, T_BUCKET)
    assert_equal(spec.fields[0].transform.param, 4)
    assert_equal(spec.fields[1].transform.kind, T_DAY)
    var back = parse_json(spec.to_json())
    var s2 = PartitionSpec.from_json(back, back.root)
    assert_equal(s2.fields[1].name, "ts_day")


def test_partition_type() raises:
    var schema = Schema.parse(
        '{"type":"struct","schema-id":0,"fields":['
        '{"id":1,"name":"id","required":true,"type":"long"},'
        '{"id":2,"name":"ts","required":false,"type":"timestamp"},'
        '{"id":3,"name":"s","required":false,"type":"string"}]}'
    )
    var doc = parse_json(
        '{"spec-id":0,"fields":['
        '{"source-id":1,"field-id":1000,"transform":"bucket[4]","name":"b"},'
        '{"source-id":2,"field-id":1001,"transform":"day","name":"d"},'
        '{"source-id":3,"field-id":1002,"transform":"truncate[3]","name":"t"},'
        '{"source-id":1,"field-id":1003,"transform":"identity","name":"i"}]}'
    )
    var spec = PartitionSpec.from_json(doc, doc.root)
    var pt = spec.partition_type(schema)
    # bucket -> int, day -> date, truncate -> source type, identity -> source.
    assert_equal(pt.store.type_name(pt.find_field(1000).type), "int")
    assert_equal(pt.store.type_name(pt.find_field(1001).type), "date")
    assert_equal(pt.store.type_name(pt.find_field(1002).type), "string")
    assert_equal(pt.store.type_name(pt.find_field(1003).type), "long")


# ══ table metadata ══════════════════════════════════════════════════════════
comptime FIXTURE_TABLES = String(
    "unpartitioned,ident_part,bucket_part,day_part,trunc_part,evolved,"
    "deletes_v2,dv_v3,nested_v2,nested_evo_v2,nested_part_v2"
)
"""The tables with a *plan* oracle. `eq_deletes_v2` is deliberately absent:
PyIceberg 0.11.1 refuses to plan a scan of a table with equality deletes at
all ("PyIceberg does not yet support equality deletes"), so there is no plan
oracle for it — DuckDB supplies its row oracle instead."""

comptime ALL_FIXTURE_TABLES = String(
    "unpartitioned,ident_part,bucket_part,day_part,trunc_part,evolved,"
    "deletes_v2,dv_v3,eq_deletes_v2,nested_v2,nested_evo_v2,nested_part_v2"
)

comptime NESTED_FIXTURE_TABLES = String(
    "nested_v2,nested_evo_v2,nested_part_v2"
)
"""The three fixtures with structs, lists and maps in them, written by
PyIceberg 0.11.1 — see tools/make_nested_tables.py."""


def nested_fixture_table_names() -> List[String]:
    return _split_commas(NESTED_FIXTURE_TABLES)


def all_fixture_table_names() -> List[String]:
    return _split_commas(ALL_FIXTURE_TABLES)


def fixture_table_names() -> List[String]:
    return _split_commas(FIXTURE_TABLES)


def _split_commas(t: String) -> List[String]:
    var out = List[String]()
    var start = 0
    while True:
        var c = t.find(",", start).or_else(-1)
        if c < 0:
            out.append(substr(t, start, t.byte_length()))
            break
        out.append(substr(t, start, c))
        start = c + 1
    return out^


def fixture_index() raises -> Json:
    return parse_json(read_file(FIXTURES + "/index.json"))


def current_metadata_path(idx: Json, table: String) raises -> String:
    var e = idx.get(idx.root, table)
    return (
        FIXTURES
        + "/"
        + table
        + "/metadata/"
        + idx.req_string(e, "current_metadata")
    )


def load_fixture_metadata(table: String) raises -> TableMetadata:
    var idx = fixture_index()
    var m = TableMetadata.parse(read_file(current_metadata_path(idx, table)))
    return m^


def metadata_diff(a: TableMetadata, b: TableMetadata) raises -> String:
    """First field on which two TableMetadata values differ, or "".

    This is the field-by-field comparison gate (a) asks for: `a` comes from the
    fixture file, `b` from the oracle's own rendering of the same table.
    """
    if a.format_version != b.format_version:
        return "format-version"
    if a.table_uuid != b.table_uuid:
        return "table-uuid"
    if a.location != b.location:
        return "location"
    if a.last_sequence_number != b.last_sequence_number:
        return "last-sequence-number"
    if a.last_updated_ms != b.last_updated_ms:
        return "last-updated-ms"
    if a.last_column_id != b.last_column_id:
        return "last-column-id"
    if a.current_schema_id != b.current_schema_id:
        return "current-schema-id"
    if len(a.schemas) != len(b.schemas):
        return "schemas (count)"
    for k in range(len(a.schemas)):
        if a.schemas[k].to_json() != b.schemas[k].to_json():
            return "schemas[" + String(k) + "]"
    if a.default_spec_id != b.default_spec_id:
        return "default-spec-id"
    if len(a.partition_specs) != len(b.partition_specs):
        return "partition-specs (count)"
    for k in range(len(a.partition_specs)):
        if a.partition_specs[k].to_json() != b.partition_specs[k].to_json():
            return "partition-specs[" + String(k) + "]"
    if a.last_partition_id != b.last_partition_id:
        return "last-partition-id"
    if a.default_sort_order_id != b.default_sort_order_id:
        return "default-sort-order-id"
    if len(a.sort_orders) != len(b.sort_orders):
        return "sort-orders (count)"
    for k in range(len(a.sort_orders)):
        if a.sort_orders[k].to_json() != b.sort_orders[k].to_json():
            return "sort-orders[" + String(k) + "]"
    if a.has_current_snapshot != b.has_current_snapshot:
        return "current-snapshot-id (presence)"
    if (
        a.has_current_snapshot
        and a.current_snapshot_id != b.current_snapshot_id
    ):
        return "current-snapshot-id"
    if len(a.snapshots) != len(b.snapshots):
        return "snapshots (count)"
    for k in range(len(a.snapshots)):
        if a.snapshots[k].to_json() != b.snapshots[k].to_json():
            return "snapshots[" + String(k) + "]"
    if len(a.snapshot_log) != len(b.snapshot_log):
        return "snapshot-log (count)"
    for k in range(len(a.snapshot_log)):
        if (
            a.snapshot_log[k].snapshot_id != b.snapshot_log[k].snapshot_id
            or a.snapshot_log[k].timestamp_ms != b.snapshot_log[k].timestamp_ms
        ):
            return "snapshot-log[" + String(k) + "]"
    if len(a.refs) != len(b.refs):
        return "refs (count)"
    for k in range(len(a.refs)):
        var j = b.ref_index(a.refs[k].name)
        if j < 0 or a.refs[k].to_json() != b.refs[j].to_json():
            return "refs['" + a.refs[k].name + "']"
    if len(a.properties) != len(b.properties):
        return "properties (count)"
    for e in a.properties.items():
        if e.key not in b.properties:
            return "properties['" + e.key + "'] (missing)"
        if b.properties[e.key] != e.value:
            return "properties['" + e.key + "']"
    if len(a.statistics) != len(b.statistics):
        return "statistics (count)"
    if len(a.partition_statistics) != len(b.partition_statistics):
        return "partition-statistics (count)"
    if a.has_next_row_id != b.has_next_row_id:
        return "next-row-id (presence)"
    if a.has_next_row_id and a.next_row_id != b.next_row_id:
        return "next-row-id"
    if len(a.encryption_keys) != len(b.encryption_keys):
        return "encryption-keys (count)"
    return ""


def test_metadata_round_trip() raises:
    """Gate (a), first half: parse -> serialize -> parse is lossless."""
    var tables = fixture_table_names()
    var idx = fixture_index()
    var n = 0
    for k in range(len(tables)):
        var path = current_metadata_path(idx, tables[k])
        var m1 = TableMetadata.parse(read_file(path))
        var m2 = TableMetadata.parse(m1.to_json())
        var d = metadata_diff(m1, m2)
        assert_equal(d, "", tables[k] + ": round trip lost " + d)
        # And a second pass is byte-identical, so serialization is stable.
        assert_equal(
            m1.to_json(), m2.to_json(), tables[k] + ": unstable output"
        )
        n += 1
    print("    metadata round-trip:", n, "tables")


def test_metadata_for_reading() raises:
    """`for_reading` keeps what a scan of the current snapshot needs: it
    round-trips, it's no larger, and a scan over it reads the same rows."""
    var tables = fixture_table_names()
    var n = 0
    for k in range(len(tables)):
        var m = load_fixture_metadata(tables[k])
        if not m.has_current_snapshot:
            continue
        var r = m.for_reading()
        assert_equal(len(r.snapshots), 1, tables[k])
        assert_equal(r.current_snapshot().snapshot_id, m.current_snapshot_id)
        assert_equal(len(r.snapshot_log), 0)
        assert_true(r.to_json().byte_length() <= m.to_json().byte_length())
        var again = TableMetadata.parse(r.to_json())
        assert_equal(again.to_json(), r.to_json(), tables[k])
        var whole = TableScan(m^, fixture_io()).to_table()
        var trimmed = TableScan(r^, fixture_io()).to_table()
        assert_equal(trimmed.num_rows(), whole.num_rows(), tables[k])
        n += 1
    assert_true(n > 0)
    print("    for_reading:", n, "tables")


def test_metadata_matches_oracle() raises:
    """Gate (a), second half: field-by-field against the oracle rendering."""
    var tables = fixture_table_names()
    var idx = fixture_index()
    var n = 0
    for k in range(len(tables)):
        var mine = TableMetadata.parse(
            read_file(current_metadata_path(idx, tables[k]))
        )
        var theirs = TableMetadata.parse(
            read_file(FIXTURES + "/" + tables[k] + "/oracle/metadata.json")
        )
        var d = metadata_diff(mine, theirs)
        assert_equal(d, "", tables[k] + ": differs from the oracle at " + d)
        n += 1
    print("    metadata vs oracle:", n, "tables, field by field")


def test_metadata_full_field_coverage() raises:
    """Every field of the spec's table-metadata table, on a synthetic v3 file.

    The fixtures are all v2, so the v3-only fields (`next-row-id`,
    `encryption-keys`, snapshot `first-row-id`/`added-rows`/`key-id`) and the
    optional statistics blocks need a hand-written case.
    """
    var text = String(
        '{"format-version":3,"table-uuid":"9c12d441-03fe-4693-9a96-a0705ddf69c1",'
        '"location":"s3://b/t","last-sequence-number":34,'
        '"last-updated-ms":1602638573590,"last-column-id":3,'
        '"current-schema-id":1,"schemas":[{"type":"struct","schema-id":1,'
        '"fields":[{"id":1,"name":"x","required":true,"type":"long"}]}],'
        '"default-spec-id":0,"partition-specs":[{"spec-id":0,"fields":['
        '{"source-id":1,"field-id":1000,"transform":"identity","name":"x"}]}],'
        '"last-partition-id":1000,"default-sort-order-id":3,'
        '"sort-orders":[{"order-id":3,"fields":[{"transform":"identity",'
        '"source-id":1,"direction":"desc","null-order":"nulls-last"}]}],'
        '"properties":{"read.split.target.size":"134217728"},'
        '"current-snapshot-id":3055729675574597004,'
        '"refs":{"main":{"snapshot-id":3055729675574597004,"type":"branch"},'
        '"tag1":{"snapshot-id":3051729675574597004,"type":"tag",'
        '"max-ref-age-ms":10000000}},'
        '"snapshots":[{"snapshot-id":3051729675574597004,"timestamp-ms":1515100955770,'
        '"sequence-number":0,"summary":{"operation":"append"},'
        '"manifest-list":"s3://b/t/m1.avro","first-row-id":0,"added-rows":100},'
        '{"snapshot-id":3055729675574597004,"parent-snapshot-id":3051729675574597004,'
        '"timestamp-ms":1555100955770,"sequence-number":1,'
        '"summary":{"operation":"append"},"manifest-list":"s3://b/t/m2.avro",'
        '"schema-id":1,"first-row-id":100,"added-rows":50,"key-id":"k1"}],'
        '"statistics":[{"snapshot-id":3055729675574597004,'
        '"statistics-path":"s3://b/t/s.puffin","file-size-in-bytes":413,'
        '"file-footer-size-in-bytes":42,"blob-metadata":[{"type":"ndv",'
        '"snapshot-id":3055729675574597004,"sequence-number":1,"fields":[1]}]}],'
        '"partition-statistics":[{"snapshot-id":3055729675574597004,'
        '"statistics-path":"s3://b/t/p.parquet","file-size-in-bytes":43}],'
        '"snapshot-log":[{"snapshot-id":3051729675574597004,"timestamp-ms":1515100955770},'
        '{"snapshot-id":3055729675574597004,"timestamp-ms":1555100955770}],'
        '"metadata-log":[{"metadata-file":"s3://b/t/m/v1.json","timestamp-ms":1515100}],'
        '"next-row-id":150,"encryption-keys":[{"key-id":"k1",'
        '"encrypted-key-metadata":"AAAA","encrypted-by-id":"kek"}],'
        '"unknown-future-field":{"a":1}}'
    )
    var m = TableMetadata.parse(text)
    assert_equal(m.format_version, 3)
    assert_equal(m.table_uuid, "9c12d441-03fe-4693-9a96-a0705ddf69c1")
    assert_equal(m.location, "s3://b/t")
    assert_equal(m.last_sequence_number, 34)
    assert_equal(m.last_updated_ms, 1602638573590)
    assert_equal(m.last_column_id, 3)
    assert_equal(m.current_schema_id, 1)
    assert_equal(m.default_spec_id, 0)
    assert_equal(m.last_partition_id, 1000)
    assert_equal(m.default_sort_order_id, 3)
    assert_equal(m.property_("read.split.target.size", ""), "134217728")
    assert_equal(m.current_snapshot_id, 3055729675574597004)
    assert_equal(len(m.snapshots), 2)
    assert_equal(len(m.refs), 2)
    assert_equal(len(m.statistics), 1)
    assert_equal(len(m.statistics[0].blob_metadata), 1)
    assert_equal(m.statistics[0].blob_metadata[0].type, "ndv")
    assert_equal(len(m.partition_statistics), 1)
    assert_equal(len(m.snapshot_log), 2)
    assert_equal(len(m.metadata_log), 1)
    assert_true(m.has_next_row_id)
    assert_equal(m.next_row_id, 150)
    assert_equal(len(m.encryption_keys), 1)
    assert_equal(m.encryption_keys[0].encrypted_key_metadata, "AAAA")
    assert_equal(m.encryption_keys[0].encrypted_by_id, "kek")
    # v3 snapshot fields.
    var cur = m.current_snapshot()
    assert_true(cur.has_first_row_id)
    assert_equal(cur.first_row_id, 100)
    assert_equal(cur.added_rows, 50)
    assert_equal(cur.key_id, "k1")
    # Unknown top-level keys survive the round trip.
    assert_equal(len(m.extra_keys), 1)
    var back = TableMetadata.parse(m.to_json())
    assert_equal(metadata_diff(m, back), "")
    var bd = parse_json(back.to_json())
    assert_true(bd.has(bd.root, "unknown-future-field"))


def test_metadata_v1_forms() raises:
    """The v1 singular `schema` and bare `partition-spec` array."""
    var text = String(
        '{"format-version":1,"table-uuid":"1517a9b0-0000-0000-0000-000000000000",'
        '"location":"file:///t","last-updated-ms":1,"last-column-id":2,'
        '"schema":{"type":"struct","schema-id":7,"fields":['
        '{"id":1,"name":"a","required":true,"type":"int"},'
        '{"id":2,"name":"b","required":false,"type":"string"}]},'
        '"partition-spec":[{"source-id":2,"transform":"identity","name":"b"},'
        '{"source-id":1,"transform":"bucket[8]","name":"a_bucket"}],'
        '"properties":{},"current-snapshot-id":-1,"snapshots":[]}'
    )
    var m = TableMetadata.parse(text)
    assert_equal(m.format_version, 1)
    assert_equal(len(m.schemas), 1)
    assert_equal(m.current_schema_id, 7)
    assert_equal(len(m.partition_specs), 1)
    # v1 assigned partition field ids sequentially from 1000.
    assert_equal(m.partition_specs[0].fields[0].field_id, 1000)
    assert_equal(m.partition_specs[0].fields[1].field_id, 1001)
    assert_equal(m.last_partition_id, 1001)
    assert_false(m.has_current_snapshot)
    # A v1 file with no sort orders gets the reserved unsorted order 0.
    assert_equal(len(m.sort_orders), 1)
    assert_equal(m.sort_orders[0].order_id, 0)


def test_metadata_rejects_future_version() raises:
    with assert_raises():
        _ = TableMetadata.parse(
            '{"format-version":9,"location":"x","last-updated-ms":0,'
            '"last-column-id":0,"schemas":[],"current-schema-id":0}'
        )


def test_snapshot_selection() raises:
    """Gate (b): current / by-id / by-ref / as-of against the oracle."""
    var tables = fixture_table_names()
    _ = fixture_index()
    var checked = 0
    for k in range(len(tables)):
        var table = tables[k]
        var m = load_fixture_metadata(table)
        var oracle = parse_json(
            read_file(FIXTURES + "/" + table + "/oracle/snapshots.json")
        )
        var n = oracle.size(oracle.root)
        assert_equal(len(m.snapshots), n, table + ": snapshot count")
        # The oracle lists snapshots oldest first.
        var last_id: Int64 = 0
        for j in range(n):
            var o = oracle.at(oracle.root, j)
            var id = oracle.req_int(o, "snapshot-id")
            var s = m.snapshot_by_id(id)
            assert_equal(
                s.sequence_number,
                oracle.req_int(o, "sequence-number"),
                table + ": sequence-number of " + String(id),
            )
            assert_equal(
                s.timestamp_ms,
                oracle.req_int(o, "timestamp-ms"),
                table + ": timestamp-ms of " + String(id),
            )
            assert_equal(
                s.manifest_list,
                oracle.req_string(o, "manifest-list"),
                table + ": manifest-list of " + String(id),
            )
            assert_equal(
                s.operation(),
                oracle.req_string(o, "operation"),
                table + ": operation of " + String(id),
            )
            var p = oracle.get(o, "parent-snapshot-id")
            if p >= 0 and not oracle.is_null(p):
                assert_true(s.has_parent, table + ": missing parent")
                assert_equal(
                    s.parent_snapshot_id,
                    oracle.as_int(p),
                    table + ": parent of " + String(id),
                )
            else:
                assert_false(s.has_parent, table + ": unexpected parent")
            # as-of at this snapshot's own timestamp must select it.
            var asof = m.snapshot_as_of(s.timestamp_ms)
            assert_equal(
                asof.snapshot_id,
                id,
                table + ": as-of at " + String(s.timestamp_ms),
            )
            last_id = id
            checked += 1
        # The newest snapshot is the current one and the head of `main`.
        var cur = m.current_snapshot()
        assert_equal(cur.snapshot_id, last_id, table + ": current snapshot")
        var main = m.snapshot_for_ref("main")
        assert_equal(main.snapshot_id, last_id, table + ": main branch head")
        # A timestamp before the first snapshot has no answer.
        var earliest = m.snapshots[0].timestamp_ms
        for j in range(len(m.snapshots)):
            if m.snapshots[j].timestamp_ms < earliest:
                earliest = m.snapshots[j].timestamp_ms
        with assert_raises():
            _ = m.snapshot_as_of(earliest - 1000000)
        # An unknown ref and an unknown id are errors, not silent nulls.
        with assert_raises():
            _ = m.snapshot_for_ref("no-such-branch")
        with assert_raises():
            _ = m.snapshot_by_id(1)
    print(
        "    snapshot selection:",
        checked,
        "snapshots across",
        len(tables),
        "tables",
    )


def test_snapshot_ref_and_schema_selection() raises:
    var m = load_fixture_metadata("evolved")
    # Schema evolution: several schemas, and each snapshot names the one that
    # was current when it was written.
    assert_true(len(m.schemas) >= 2, "evolved should have several schemas")
    for k in range(len(m.snapshots)):
        var s = m.schema_for_snapshot(m.snapshots[k])
        assert_true(len(s.columns()) > 0)
    var cur = m.schema()
    assert_equal(cur.schema_id, m.current_schema_id)


# ══ expressions ═════════════════════════════════════════════════════════════
comptime FILTER_SCHEMA = String(
    '{"type":"struct","schema-id":0,"fields":['
    '{"id":1,"name":"id","required":true,"type":"long"},'
    '{"id":2,"name":"region","required":true,"type":"string"},'
    '{"id":3,"name":"amount","required":false,"type":"double"},'
    '{"id":4,"name":"ts","required":false,"type":"timestamp"},'
    '{"id":5,"name":"ok","required":false,"type":"boolean"},'
    '{"id":6,"name":"cnt","required":false,"type":"int"},'
    '{"id":7,"name":"d","required":false,"type":"decimal(9, 2)"}]}'
)


def bound_filter(text: String) raises -> Expr:
    var schema = Schema.parse(FILTER_SCHEMA)
    return bind(parse_filter(text), schema)


def test_filter_dsl_parsing() raises:
    var cases = [
        String('["true"]'),
        String('["false"]'),
        String('["=","region","eu"]'),
        String('["!=","id",3]'),
        String('["<","id",5]'),
        String('["<=","id",5]'),
        String('[">","id",5]'),
        String('[">=","id",5]'),
        String('["is-null","amount"]'),
        String('["not-null","amount"]'),
        String('["is-nan","amount"]'),
        String('["not-nan","amount"]'),
        String('["in","region",["eu","us"]]'),
        String('["not-in","region",["eu","us"]]'),
        String('["starts-with","region","e"]'),
        String('["not-starts-with","region","e"]'),
        String('["and",[">","id",1],["is-null","amount"]]'),
        String('["or",[">","id",1],["<","id",0]]'),
        String('["not",["=","region","eu"]]'),
        String('["and",[">","id",1],["<","id",9],["=","region","eu"]]'),
    ]
    for k in range(len(cases)):
        var e = parse_filter(cases[k])
        assert_true(e.root >= 0, "failed to parse " + cases[k])
        _ = bound_filter(cases[k])
    with assert_raises():
        _ = parse_filter('["nope","id",1]')
    with assert_raises():
        _ = parse_filter("[]")


def test_literal_typing() raises:
    """A literal is typed by the column, not by its JSON shape."""
    var e = bound_filter('["=","id",3]')
    assert_equal(e.nodes[e.root].lits[0].kind, P_LONG)
    var f = bound_filter('["=","cnt",3]')
    assert_equal(f.nodes[f.root].lits[0].kind, P_INT)
    # ISO strings on temporal columns.
    var g = bound_filter('["<","ts","2017-11-16T22:31:08"]')
    assert_equal(g.nodes[g.root].lits[0].i, 1510871468000000)
    # and the raw integer, which the oracle DSL also allows.
    var h = bound_filter('["<","ts",1510871468000000]')
    assert_equal(h.nodes[h.root].lits[0].i, 1510871468000000)
    # Decimal text at the column's scale.
    var i = bound_filter('["=","d","14.20"]')
    assert_equal(i.nodes[i.root].lits[0].i, 1420)


def test_bind_folds_impossible_predicates() raises:
    # `region` is required, so it is never null.
    var a = bound_filter('["is-null","region"]')
    assert_equal(a.nodes[a.root].op, OP_FALSE)
    var b = bound_filter('["not-null","region"]')
    assert_equal(b.nodes[b.root].op, OP_TRUE)
    # `id` is a long, so it is never NaN.
    var c = bound_filter('["is-nan","id"]')
    assert_equal(c.nodes[c.root].op, OP_FALSE)
    # A column that is not in the schema can never match...
    var d = bound_filter('["=","nope","x"]')
    assert_equal(d.nodes[d.root].op, OP_FALSE)
    # ...but reads as all-null.
    var e = bound_filter('["is-null","nope"]')
    assert_equal(e.nodes[e.root].op, OP_TRUE)
    # A one-element `in` collapses to `=`.
    var f = bound_filter('["in","region",["eu"]]')
    assert_equal(f.nodes[f.root].op, OP_EQ)
    # starts-with on a non-string column is an error, not a silent mismatch.
    with assert_raises():
        _ = bound_filter('["starts-with","id","x"]')


def test_rewrite_not() raises:
    var e = rewrite_not(bound_filter('["not",["=","region","eu"]]'))
    assert_equal(e.nodes[e.root].op, OP_NOT_EQ)
    var f = rewrite_not(
        bound_filter('["not",["and",[">","id",1],["<","id",9]]]')
    )
    # not(a and b) becomes (not a) or (not b).
    assert_equal(op_name(f.nodes[f.root].op), "or")
    var g = rewrite_not(bound_filter('["not",["not",["=","region","eu"]]]'))
    assert_equal(g.nodes[g.root].op, OP_EQ)


def spec_from(text: String) raises -> PartitionSpec:
    var d = parse_json(text)
    return PartitionSpec.from_json(d, d.root)


def test_inclusive_projection_identity() raises:
    var schema = Schema.parse(FILTER_SCHEMA)
    var spec = spec_from(
        '{"spec-id":0,"fields":[{"source-id":2,"field-id":1000,'
        '"transform":"identity","name":"region"}]}'
    )
    var p = project_inclusive(
        rewrite_not(bound_filter('["=","region","eu"]')), spec, schema
    )
    assert_equal(p.nodes[p.root].op, OP_EQ)
    assert_equal(p.nodes[p.root].field_id, 1000)
    assert_equal(p.nodes[p.root].lits[0].s, "eu")
    # A predicate on a column that is not a partition source says nothing.
    var q = project_inclusive(
        rewrite_not(bound_filter('[">","id",3]')), spec, schema
    )
    assert_equal(q.nodes[q.root].op, OP_TRUE)


def test_inclusive_projection_bucket() raises:
    var schema = Schema.parse(FILTER_SCHEMA)
    var spec = spec_from(
        '{"spec-id":0,"fields":[{"source-id":1,"field-id":1000,'
        '"transform":"bucket[4]","name":"id_bucket"}]}'
    )
    # Equality survives bucketing...
    var p = project_inclusive(
        rewrite_not(bound_filter('["=","id",34]')), spec, schema
    )
    assert_equal(p.nodes[p.root].op, OP_EQ)
    assert_equal(
        p.nodes[p.root].lits[0].i, Int64(bucket_of(Datum.long_(34), 4))
    )
    # ...as does `in`, mapped to the set of buckets.
    var q = project_inclusive(
        rewrite_not(bound_filter('["in","id",[1,4,7]]')), spec, schema
    )
    assert_equal(q.nodes[q.root].op, OP_IN)
    assert_true(len(q.nodes[q.root].lits) <= 3)
    # Ordering does not: bucketing is not monotonic.
    var r = project_inclusive(
        rewrite_not(bound_filter('[">","id",3]')), spec, schema
    )
    assert_equal(r.nodes[r.root].op, OP_TRUE)


def test_inclusive_projection_truncate() raises:
    var schema = Schema.parse(FILTER_SCHEMA)
    var spec = spec_from(
        '{"spec-id":0,"fields":[{"source-id":2,"field-id":1000,'
        '"transform":"truncate[3]","name":"region_trunc"}]}'
    )
    # A prefix no longer than the width stays a prefix predicate.
    var p = project_inclusive(
        rewrite_not(bound_filter('["starts-with","region","eu"]')), spec, schema
    )
    assert_equal(op_name(p.nodes[p.root].op), "starts-with")
    # A longer prefix becomes equality on its own truncation.
    var q = project_inclusive(
        rewrite_not(bound_filter('["starts-with","region","europe"]')),
        spec,
        schema,
    )
    assert_equal(q.nodes[q.root].op, OP_EQ)
    assert_equal(q.nodes[q.root].lits[0].s, "eur")
    # Truncation preserves order, so `<` becomes `<=` on the truncation.
    var r = project_inclusive(
        rewrite_not(bound_filter('["<","region","euxyz"]')), spec, schema
    )
    assert_equal(r.nodes[r.root].op, OP_LT_EQ)


def test_inclusive_projection_time() raises:
    var schema = Schema.parse(FILTER_SCHEMA)
    var spec = spec_from(
        '{"spec-id":0,"fields":[{"source-id":4,"field-id":1000,'
        '"transform":"day","name":"ts_day"}]}'
    )
    var p = project_inclusive(
        rewrite_not(bound_filter('[">=","ts","2017-11-16T00:00:00"]')),
        spec,
        schema,
    )
    assert_equal(p.nodes[p.root].op, OP_GT_EQ)
    assert_equal(p.nodes[p.root].lits[0].i, 17486)
    assert_equal(p.nodes[p.root].lits[0].kind, P_DATE)
    # `<` on a day-partitioned column bounds the day of the value one micro
    # earlier, which is still the same day here.
    var q = project_inclusive(
        rewrite_not(bound_filter('["<","ts","2017-11-17T00:00:00"]')),
        spec,
        schema,
    )
    assert_equal(q.nodes[q.root].op, OP_LT_EQ)
    assert_equal(q.nodes[q.root].lits[0].i, 17486)


def test_projection_ignores_unknown_transform() raises:
    """Format version 3 requires readers to ignore partition fields they cannot interpret.
    """
    var schema = Schema.parse(FILTER_SCHEMA)
    var spec = spec_from(
        '{"spec-id":0,"fields":[{"source-id":2,"field-id":1000,'
        '"transform":"chronomancy[7]","name":"weird"}]}'
    )
    var p = project_inclusive(
        rewrite_not(bound_filter('["=","region","eu"]')), spec, schema
    )
    assert_equal(p.nodes[p.root].op, OP_TRUE)


def test_strict_projection() raises:
    var schema = Schema.parse(FILTER_SCHEMA)
    var spec = spec_from(
        '{"spec-id":0,"fields":[{"source-id":2,"field-id":1000,'
        '"transform":"identity","name":"region"}]}'
    )
    # Identity: every row of the partition matches exactly when the partition
    # value does.
    var p = project_strict(
        rewrite_not(bound_filter('["=","region","eu"]')), spec, schema
    )
    assert_equal(p.nodes[p.root].op, OP_EQ)
    # Bucketing can never guarantee a whole partition matches.
    var bspec = spec_from(
        '{"spec-id":0,"fields":[{"source-id":1,"field-id":1000,'
        '"transform":"bucket[4]","name":"b"}]}'
    )
    var q = project_strict(
        rewrite_not(bound_filter('["=","id",34]')), bspec, schema
    )
    assert_equal(q.nodes[q.root].op, OP_FALSE)


def _ts_spec(transform: String) raises -> PartitionSpec:
    """A one-field spec over `ts`, the timestamp column of FILTER_SCHEMA."""
    return spec_from(
        '{"spec-id":0,"fields":[{"source-id":4,"field-id":1000,"transform":"'
        + transform
        + '","name":"p"}]}'
    )


def _strict_ts(dsl: String, transform: String) raises -> Expr:
    var schema = Schema.parse(FILTER_SCHEMA)
    return project_strict(
        rewrite_not(bound_filter(dsl)), _ts_spec(transform), schema
    )


def test_strict_projection_month_boundaries() raises:
    """A range whose ends land on partition boundaries projects strictly onto
    the partition it covers, so the whole filter can be dropped.

    Counting months from 1970-01 as zero, June 2024 is 653. The bound has to be
    open, because the boundary's own partition holds values on both sides of an
    interior boundary, so `>= x` transforms `x - 1` and `< x` transforms `x`.
    """
    var lo = _strict_ts('[">=","ts","2024-06-01T00:00:00"]', "month")
    assert_equal(lo.nodes[lo.root].op, OP_GT)
    assert_equal(lo.nodes[lo.root].lits[0].i, 652)
    var hi = _strict_ts('["<","ts","2024-07-01T00:00:00"]', "month")
    assert_equal(hi.nodes[hi.root].op, OP_LT)
    assert_equal(hi.nodes[hi.root].lits[0].i, 654)
    # `<=` at the last microsecond of June is the same half-line as `<` at the
    # first of July, and has to project to the same bound.
    var hi2 = _strict_ts('["<=","ts","2024-06-30T23:59:59.999999"]', "month")
    assert_equal(hi2.nodes[hi2.root].op, OP_LT)
    assert_equal(hi2.nodes[hi2.root].lits[0].i, 654)
    var lo2 = _strict_ts('[">","ts","2024-05-31T23:59:59.999999"]', "month")
    assert_equal(lo2.nodes[lo2.root].op, OP_GT)
    assert_equal(lo2.nodes[lo2.root].lits[0].i, 652)
    # Mid-month the conservatism is the point: June holds rows on both sides of
    # the 15th, so no June partition can be claimed to lie wholly above it.
    var mid = _strict_ts('[">=","ts","2024-06-15T00:00:00"]', "month")
    assert_equal(mid.nodes[mid.root].op, OP_GT)
    assert_equal(mid.nodes[mid.root].lits[0].i, 653)
    var mid2 = _strict_ts('["<","ts","2024-06-15T00:00:00"]', "month")
    assert_equal(mid2.nodes[mid2.root].op, OP_LT)
    assert_equal(mid2.nodes[mid2.root].lits[0].i, 653)


def test_inclusive_projection_unchanged_by_strict_boundaries() raises:
    """The inclusive direction steps the other way and must not have moved: it
    keeps every partition that could hold a match, boundary or not."""
    var schema = Schema.parse(FILTER_SCHEMA)
    var spec = _ts_spec("month")
    var lo = project_inclusive(
        rewrite_not(bound_filter('[">=","ts","2024-06-01T00:00:00"]')),
        spec,
        schema,
    )
    assert_equal(lo.nodes[lo.root].op, OP_GT_EQ)
    assert_equal(lo.nodes[lo.root].lits[0].i, 653)
    var hi = project_inclusive(
        rewrite_not(bound_filter('["<","ts","2024-07-01T00:00:00"]')),
        spec,
        schema,
    )
    assert_equal(hi.nodes[hi.root].op, OP_LT_EQ)
    assert_equal(hi.nodes[hi.root].lits[0].i, 653)


def test_residual_month_aligned_range() raises:
    """The shape of every query against a time-partitioned table: one whole
    month. Its residual has to be `true`, and its neighbours' must not be."""
    var schema = Schema.parse(FILTER_SCHEMA)
    var spec = _ts_spec("month")
    var aligned = ResidualEvaluator(
        bound_filter(
            '["and",[">=","ts","2024-06-01T00:00:00"],'
            '["<","ts","2024-07-01T00:00:00"]]'
        ),
        spec,
        schema,
    )
    var june = List[Datum]()
    june.append(Datum.int_(653))
    assert_true(aligned.selects(june), "June must survive partition pruning")
    var res = aligned.residual_for(june)
    assert_equal(
        res.text(res.root),
        '["true"]',
        "a month-aligned range leaves nothing to check inside its own month",
    )
    # The months either side are pruned outright, so they never get a residual.
    var may = List[Datum]()
    may.append(Datum.int_(652))
    var july = List[Datum]()
    july.append(Datum.int_(654))
    assert_false(aligned.selects(may))
    assert_false(aligned.selects(july))
    # Half a month keeps the filter: June holds rows on both sides of the 15th.
    var partial = ResidualEvaluator(
        bound_filter(
            '["and",[">=","ts","2024-06-15T00:00:00"],'
            '["<","ts","2024-07-01T00:00:00"]]'
        ),
        spec,
        schema,
    )
    assert_true(partial.selects(june))
    var res2 = partial.residual_for(june)
    assert_false(
        res2.is_true(res2.root),
        "a mid-month bound cannot be decided by the partition value",
    )
    # A null partition value decides nothing either, whatever the bounds.
    var unknown = List[Datum]()
    unknown.append(Datum.none())
    var res3 = aligned.residual_for(unknown)
    assert_false(res3.is_true(res3.root))


def test_strict_projection_truncate_boundaries() raises:
    """`truncate` is order-preserving too and takes the same path, including
    below zero, where the bucket of a value is found by flooring rather than by
    truncating toward zero."""
    var schema = Schema.parse(FILTER_SCHEMA)
    var spec = spec_from(
        '{"spec-id":0,"fields":[{"source-id":6,"field-id":1000,'
        '"transform":"truncate[10]","name":"c"}]}'
    )
    var r = ResidualEvaluator(
        bound_filter('["and",[">=","cnt",20],["<","cnt",30]]'), spec, schema
    )
    var b20 = List[Datum]()
    b20.append(Datum.int_(20))
    var res = r.residual_for(b20)
    assert_equal(res.text(res.root), '["true"]')
    # Bucket 20 spans [20, 30), so a bound inside it cannot be dropped.
    var r2 = ResidualEvaluator(
        bound_filter('["and",[">=","cnt",25],["<","cnt",30]]'), spec, schema
    )
    var res2 = r2.residual_for(b20)
    assert_false(res2.is_true(res2.root))
    # Bucket -30 spans [-30, -20): `-31 // 10` has to floor to -4, not to -3,
    # or the lower bound lands a bucket too high and the range is claimed for a
    # partition that reaches below it.
    var r3 = ResidualEvaluator(
        bound_filter('["and",[">=","cnt",-30],["<","cnt",-20]]'), spec, schema
    )
    var bneg = List[Datum]()
    bneg.append(Datum.int_(-30))
    var res3 = r3.residual_for(bneg)
    assert_equal(res3.text(res3.root), '["true"]')
    var r4 = ResidualEvaluator(
        bound_filter('["and",[">=","cnt",-25],["<","cnt",-20]]'), spec, schema
    )
    var res4 = r4.residual_for(bneg)
    assert_false(res4.is_true(res4.root))


def test_strict_projection_truncate_string_stays_open() raises:
    """Strings have no adjacent value, so a `>=` bound cannot be restated as
    the open bound the strict projection needs and stays one partition
    conservative — where Java's `truncateArrayStrict` also stops."""
    var schema = Schema.parse(FILTER_SCHEMA)
    var spec = spec_from(
        '{"spec-id":0,"fields":[{"source-id":2,"field-id":1000,'
        '"transform":"truncate[2]","name":"r"}]}'
    )
    var p = project_strict(
        rewrite_not(bound_filter('[">=","region","eu"]')), spec, schema
    )
    assert_equal(p.nodes[p.root].op, OP_GT)
    assert_equal(p.nodes[p.root].lits[0].s, "eu")
    var r = ResidualEvaluator(
        bound_filter('[">=","region","eu"]'), spec, schema
    )
    var eu = List[Datum]()
    eu.append(Datum.string_("eu"))
    var res = r.residual_for(eu)
    assert_false(res.is_true(res.root))
    # `<` still projects onto the transform of the literal itself, which is
    # where the strict bound already was.
    var q = project_strict(
        rewrite_not(bound_filter('["<","region","us"]')), spec, schema
    )
    assert_equal(q.nodes[q.root].op, OP_LT)
    assert_equal(q.nodes[q.root].lits[0].s, "us")


def test_strict_projection_corrects_pre_epoch_time() raises:
    """Iceberg 0.10.0 and earlier wrote pre-epoch partition values one unit
    high, so at and below zero the strict lower bound is tightened by one.

    `month(1969-06-01)` is -7. Naively `ts >= 1969-06-01` projects to
    `> month(1969-05-31T23:59:59.999999)` = `> -8`, which -7 satisfies; a file
    written by one of those versions could carry -7 while holding rows that
    really belong to -8, so the bound is raised to `> -7` and nothing reduces.
    """
    var lo = _strict_ts('[">=","ts","1969-06-01T00:00:00"]', "month")
    assert_equal(lo.nodes[lo.root].op, OP_GT)
    assert_equal(lo.nodes[lo.root].lits[0].i, -7)
    # The upper bound is unaffected: a value written high can only make a
    # partition look further above the bound, never further below it.
    var hi = _strict_ts('["<","ts","1969-07-01T00:00:00"]', "month")
    assert_equal(hi.nodes[hi.root].op, OP_LT)
    assert_equal(hi.nodes[hi.root].lits[0].i, -6)
    # Nor is a modern bound, which is what makes the correction free in
    # practice: every partition value above zero is trusted as written.
    var modern = _strict_ts('[">=","ts","2024-06-01T00:00:00"]', "month")
    assert_equal(modern.nodes[modern.root].lits[0].i, 652)
    # `!=` has to exclude both the value the rows transform to and the one a
    # legacy writer may have recorded for them.
    var ne = _strict_ts('["!=","ts","1969-06-15T00:00:00"]', "month")
    assert_equal(ne.nodes[ne.root].op, OP_NOT_IN)
    assert_equal(len(ne.nodes[ne.root].lits), 2)
    assert_equal(ne.nodes[ne.root].lits[0].i, -7)
    assert_equal(ne.nodes[ne.root].lits[1].i, -6)


comptime DATE_SCHEMA = String(
    '{"type":"struct","schema-id":0,"fields":['
    '{"id":1,"name":"dt","required":false,"type":"date"}]}'
)


def test_strict_projection_day_of_date_is_not_corrected() raises:
    """`day` of a `date` column hands back the stored day count unchanged, so
    the division that produced the pre-0.11 bug never ran and the bound is not
    tightened — the same exception Java's `Dates.projectStrict` makes."""
    var schema = Schema.parse(DATE_SCHEMA)
    var spec = spec_from(
        '{"spec-id":0,"fields":[{"source-id":1,"field-id":1000,'
        '"transform":"day","name":"p"}]}'
    )
    var f = bind(parse_filter('[">=","dt","1969-06-01"]'), schema)
    var p = project_strict(rewrite_not(f), spec, schema)
    assert_equal(p.nodes[p.root].op, OP_GT)
    assert_equal(p.nodes[p.root].lits[0].i, -215)
    # `month` of the same column does divide, so it is corrected.
    var mspec = spec_from(
        '{"spec-id":0,"fields":[{"source-id":1,"field-id":1000,'
        '"transform":"month","name":"p"}]}'
    )
    var q = project_strict(rewrite_not(f), mspec, schema)
    assert_equal(q.nodes[q.root].lits[0].i, -7)


def _bucket_span(kind: UInt8, p: Int64) raises -> List[Int64]:
    """The first and last microsecond a time transform maps to partition `p`."""
    if kind == T_HOUR:
        return [p * MICROS_PER_HOUR, (p + 1) * MICROS_PER_HOUR - 1]
    if kind == T_DAY:
        return [p * MICROS_PER_DAY, (p + 1) * MICROS_PER_DAY - 1]
    if kind == T_MONTH:
        var a = days_from_civil(1970 + (p // 12), (p % 12) + 1, 1)
        var q = p + 1
        var b = days_from_civil(1970 + (q // 12), (q % 12) + 1, 1)
        return [a * MICROS_PER_DAY, b * MICROS_PER_DAY - 1]
    return [
        days_from_civil(1970 + p, 1, 1) * MICROS_PER_DAY,
        days_from_civil(1971 + p, 1, 1) * MICROS_PER_DAY - 1,
    ]


def _ts_predicate(op: UInt8, micros: Int64) raises -> Expr:
    """`ts <op> <micros>`, bound by hand so the sweep can name instants that
    have no tidy ISO spelling."""
    var e = Expr()
    var lits = List[Datum]()
    lits.append(Datum.integral(P_TIMESTAMP, micros))
    e.root = e.bound(op, 4, P_TIMESTAMP, lits^, String("ts"))
    return e^


def _holds(op: UInt8, x: Int64, lit: Int64) -> Bool:
    if op == OP_LT:
        return x < lit
    if op == OP_LT_EQ:
        return x <= lit
    if op == OP_GT:
        return x > lit
    return x >= lit


def test_strict_time_projection_never_overclaims() raises:
    """The safety property under every residual: whenever the strict projection
    accepts a partition, *every* instant that partition can hold must satisfy
    the filter. Reducing a residual to `true` on a partition that fails this
    would silently return rows the caller filtered out.

    An off-by-one can only hide at the two ends of a bucket, so those are the
    instants checked, over a window straddling the epoch — where floor division
    and the pre-0.11 correction both bite — and over June 2024, the shape the
    partition-aligned query in the issue has. The bounds swept include the
    microsecond either side of each edge as well as the edge itself: a bucket is
    an hour wide at its narrowest, so a bound that misses by a single unit is
    only visible from within one unit of a boundary.
    """
    var kinds = [T_HOUR, T_DAY, T_MONTH, T_YEAR]
    var names = [String("hour"), String("day"), String("month"), String("year")]
    var ops = [OP_LT, OP_LT_EQ, OP_GT, OP_GT_EQ]
    var schema = Schema.parse(FILTER_SCHEMA)
    var june = parse_iso(P_TIMESTAMP, "2024-06-01T00:00:00")
    var reduced = 0
    for ki in range(len(kinds)):
        var kind = kinds[ki]
        var t = Transform(kind, 0, names[ki])
        var spec = _ts_spec(names[ki])
        var parts = List[Int64]()
        for p in range(-3, 4):
            parts.append(Int64(p))
        var modern = t.apply(Datum.integral(P_TIMESTAMP, june)).i
        for d in range(-2, 3):
            parts.append(modern + Int64(d))
        # Every bucket edge, the microsecond either side of it, and one
        # interior instant, as candidate bounds.
        var bounds = List[Int64]()
        for pi in range(len(parts)):
            var s = _bucket_span(kind, parts[pi])
            bounds.append(s[0] - 1)
            bounds.append(s[0])
            bounds.append(s[0] + 1)
            bounds.append(s[1] - 1)
            bounds.append(s[1])
            bounds.append(s[1] + 1)
            bounds.append(s[0] + (s[1] - s[0]) // 2)
        var reduced_here = 0
        for oi in range(len(ops)):
            for bi in range(len(bounds)):
                var r = ResidualEvaluator(
                    _ts_predicate(ops[oi], bounds[bi]), spec, schema
                )
                for pi in range(len(parts)):
                    var span = _bucket_span(kind, parts[pi])
                    var part = List[Datum]()
                    part.append(t.apply(Datum.integral(P_TIMESTAMP, span[0])))
                    var res = r.residual_for(part)
                    if not res.is_true(res.root):
                        continue
                    reduced_here += 1
                    for e in range(2):
                        var x = span[e]
                        assert_true(
                            _holds(ops[oi], x, bounds[bi]),
                            String(
                                "strict ",
                                names[ki],
                                " projection dropped ",
                                op_name(ops[oi]),
                                " ",
                                bounds[bi],
                                " for partition ",
                                parts[pi],
                                ", which holds ",
                                x,
                            ),
                        )
        assert_true(
            reduced_here > 0,
            String("no ", names[ki], " bound ever reduced; the sweep is idle"),
        )
        reduced += reduced_here
    print("    strict time projections reduced:", reduced)


def summary(
    var lo: List[UInt8], var hi: List[UInt8], nulls: Bool
) -> FieldSummary:
    return FieldSummary(nulls, False, False, lo^, True, hi^, True)


def test_manifest_evaluator() raises:
    var schema = Schema.parse(FILTER_SCHEMA)
    var spec = spec_from(
        '{"spec-id":0,"fields":[{"source-id":2,"field-id":1000,'
        '"transform":"identity","name":"region"}]}'
    )
    # This manifest holds partitions from "eu" through "us".
    var s = List[FieldSummary]()
    s.append(summary(hex_bytes("6575"), hex_bytes("7573"), False))
    var keep = ManifestEvaluator(
        bound_filter('["=","region","eu"]'), spec, schema
    )
    assert_true(keep.eval(s))
    var drop = ManifestEvaluator(
        bound_filter('["=","region","zz"]'), spec, schema
    )
    assert_false(drop.eval(s))
    var below = ManifestEvaluator(
        bound_filter('["<","region","aa"]'), spec, schema
    )
    assert_false(below.eval(s))
    var above = ManifestEvaluator(
        bound_filter('[">","region","zz"]'), spec, schema
    )
    assert_false(above.eval(s))
    var isnull = ManifestEvaluator(
        bound_filter('["is-null","amount"]'), spec, schema
    )
    assert_true(isnull.eval(s), "a non-partition predicate must not prune")
    # A summary that says the field has no nulls kills an is-null on it.
    var pspec = spec_from(
        '{"spec-id":0,"fields":[{"source-id":3,"field-id":1000,'
        '"transform":"identity","name":"amount"}]}'
    )
    var s2 = List[FieldSummary]()
    s2.append(
        summary(
            hex_bytes("0000000000001a40"), hex_bytes("0000000000001a40"), False
        )
    )
    var nulls = ManifestEvaluator(
        bound_filter('["is-null","amount"]'), pspec, schema
    )
    assert_false(nulls.eval(s2))


def metric(
    field_id: Int, lo: String, hi: String, values: Int64, nulls: Int64
) raises -> ColumnMetrics:
    var lob = hex_bytes(lo)
    var hib = hex_bytes(hi)
    return ColumnMetrics(
        field_id,
        values,
        True,
        nulls,
        True,
        0,
        False,
        lob^,
        True,
        hib^,
        True,
    )


def test_inclusive_metrics_evaluator() raises:
    var schema = Schema.parse(FILTER_SCHEMA)
    # id in [1, 5]; amount all null.
    var m = List[ColumnMetrics]()
    m.append(metric(1, "0100000000000000", "0500000000000000", 5, 0))
    m.append(ColumnMetrics(3, 5, True, 5, True, 0, False, [], False, [], False))
    var e1 = InclusiveMetricsEvaluator(bound_filter('["=","id",3]'), schema)
    assert_true(e1.eval(5, m))
    var e2 = InclusiveMetricsEvaluator(bound_filter('["=","id",9]'), schema)
    assert_false(e2.eval(5, m))
    var e3 = InclusiveMetricsEvaluator(bound_filter('[">","id",5]'), schema)
    assert_false(e3.eval(5, m))
    var e4 = InclusiveMetricsEvaluator(bound_filter('[">=","id",5]'), schema)
    assert_true(e4.eval(5, m))
    var e5 = InclusiveMetricsEvaluator(bound_filter('["<","id",1]'), schema)
    assert_false(e5.eval(5, m))
    var e6 = InclusiveMetricsEvaluator(
        bound_filter('["in","id",[7,8,9]]'), schema
    )
    assert_false(e6.eval(5, m))
    var e7 = InclusiveMetricsEvaluator(
        bound_filter('["in","id",[7,3]]'), schema
    )
    assert_true(e7.eval(5, m))
    # amount is entirely null.
    var e8 = InclusiveMetricsEvaluator(
        bound_filter('["not-null","amount"]'), schema
    )
    assert_false(e8.eval(5, m))
    var e9 = InclusiveMetricsEvaluator(
        bound_filter('["is-null","amount"]'), schema
    )
    assert_true(e9.eval(5, m))
    var e10 = InclusiveMetricsEvaluator(
        bound_filter('[">","amount",1.0]'), schema
    )
    assert_false(
        e10.eval(5, m), "an all-null column matches no value predicate"
    )
    # An empty file matches nothing.
    assert_false(e1.eval(0, m))


def test_residual_evaluator() raises:
    var schema = Schema.parse(FILTER_SCHEMA)
    var spec = spec_from(
        '{"spec-id":0,"fields":[{"source-id":2,"field-id":1000,'
        '"transform":"identity","name":"region"}]}'
    )
    var r = ResidualEvaluator(bound_filter('["=","region","eu"]'), spec, schema)
    # In the "eu" partition every row matches, so nothing is left to check.
    var eu = List[Datum]()
    eu.append(Datum.string_("eu"))
    assert_true(r.selects(eu))
    var res = r.residual_for(eu)
    assert_true(res.is_true(res.root))
    # The "us" partition is excluded outright.
    var us = List[Datum]()
    us.append(Datum.string_("us"))
    assert_false(r.selects(us))
    # A filter that partitioning cannot decide survives into the residual.
    var r2 = ResidualEvaluator(bound_filter('[">","id",3]'), spec, schema)
    assert_true(r2.selects(eu))
    var res2 = r2.residual_for(eu)
    assert_false(res2.is_true(res2.root))


# ══ manifests and scan planning ═════════════════════════════════════════════
comptime WAREHOUSE_PREFIX = String(
    "file:///Users/mseritan/dev/magmalake/iceberg.mojo/build/warehouse-root"
    "/warehouse/db"
)
"""The absolute location the fixtures were generated at. The metadata files are
verbatim copies, so every manifest list and manifest they name is addressed by
that path; `fixture_io` redirects it at `tests/fixtures/` so the tests run
anywhere, including CI where the original warehouse does not exist."""


def fixture_filters(table: String) raises -> List[String]:
    """The six oracle filters recorded for a table, in order."""
    var out = List[String]()
    for k in range(6):
        out.append(
            String(
                read_file(
                    FIXTURES
                    + "/"
                    + table
                    + "/oracle/plan_"
                    + String(k)
                    + ".filter.txt"
                ).strip()
            )
        )
    return out^


def fixture_io() -> FileIO:
    var io = FileIO.local()
    io.rebase(WAREHOUSE_PREFIX, FIXTURES)
    return io^


def fixture_scan(table: String) raises -> TableScan:
    return TableScan(load_fixture_metadata(table), fixture_io())


def test_io_rebasing() raises:
    var io = fixture_io()
    assert_equal(
        io.resolve(WAREHOUSE_PREFIX + "/ident_part/metadata/x.avro"),
        FIXTURES + "/ident_part/metadata/x.avro",
    )
    # An unmatched location just loses its scheme.
    assert_equal(io.resolve("file:///tmp/z"), "/tmp/z")
    assert_equal(io.resolve("/tmp/z"), "/tmp/z")
    assert_equal(strip_scheme("file:///a/b"), "/a/b")
    assert_equal(basename("file:///a/b/c.avro"), "c.avro")


def test_manifest_list_reading() raises:
    """Every manifest list of every fixture decodes with sane field values."""
    var tables = fixture_table_names()
    var io = fixture_io()
    var lists = 0
    var manifests = 0
    for k in range(len(tables)):
        var m = load_fixture_metadata(tables[k])
        for j in range(len(m.snapshots)):
            ref snap = m.snapshots[j]
            var mfs = read_manifest_list(io.resolve(snap.manifest_list))
            assert_true(len(mfs) > 0, tables[k] + ": empty manifest list")
            for i in range(len(mfs)):
                ref mf = mfs[i]
                assert_true(mf.manifest_path != "", "manifest_path")
                assert_true(mf.manifest_length > 0, "manifest_length")
                assert_true(mf.added_snapshot_id != 0, "added_snapshot_id")
                # The manifest's sequence number never exceeds the snapshot's.
                assert_true(
                    mf.sequence_number <= snap.sequence_number,
                    tables[k] + ": manifest sequence number is in the future",
                )
                assert_true(
                    mf.min_sequence_number <= mf.sequence_number,
                    tables[k] + ": min_sequence_number above sequence_number",
                )
                manifests += 1
            lists += 1
    print("    manifest lists:", lists, "read,", manifests, "manifest entries")


def test_manifest_sequence_inheritance() raises:
    """Gate (e): inherited sequence numbers, checked against the manifest list.

    An ADDED entry with a null sequence number inherits the manifest's; an
    EXISTING or DELETED entry must carry its own. Either way the result has to
    be a real sequence number that some snapshot actually assigned.
    """
    var tables = fixture_table_names()
    var io = fixture_io()
    var checked = 0
    var inherited = 0
    var explicit = 0
    for k in range(len(tables)):
        var m = load_fixture_metadata(tables[k])
        var snap = m.current_snapshot()
        var mfs = read_manifest_list(io.resolve(snap.manifest_list))
        for i in range(len(mfs)):
            ref mf = mfs[i]
            var man = read_manifest_at(io.resolve(mf.manifest_path), mf)
            assert_equal(
                man.partition_spec_id,
                mf.partition_spec_id,
                tables[k] + ": spec id disagrees with the manifest list",
            )
            for j in range(len(man.entries)):
                ref e = man.entries[j]
                if e.status == STATUS_ADDED:
                    # Inherited from the manifest's own entry in the list.
                    assert_equal(
                        e.sequence_number,
                        mf.sequence_number,
                        tables[k] + ": ADDED entry did not inherit",
                    )
                    inherited += 1
                else:
                    # Explicit, and never newer than the manifest that holds it.
                    assert_true(
                        e.sequence_number <= mf.sequence_number,
                        tables[k] + ": EXISTING entry has a future sequence",
                    )
                    explicit += 1
                assert_true(
                    e.sequence_number >= mf.min_sequence_number,
                    tables[k] + ": entry below the manifest's minimum",
                )
                # Snapshot id is inherited when null.
                assert_true(e.has_snapshot_id, "snapshot id")
                assert_true(
                    m.snapshot_index(e.snapshot_id) >= 0,
                    tables[k] + ": entry names an unknown snapshot",
                )
                checked += 1
    print(
        "    sequence inheritance:",
        checked,
        "entries (",
        inherited,
        "inherited,",
        explicit,
        "explicit )",
    )


def test_manifest_partition_typing() raises:
    """A manifest's partition tuple is typed by the spec in its own metadata."""
    var io = fixture_io()
    var m = load_fixture_metadata("ident_part")
    var snap = m.current_snapshot()
    var mfs = read_manifest_list(io.resolve(snap.manifest_list))
    var seen = 0
    for i in range(len(mfs)):
        var man = read_manifest_at(io.resolve(mfs[i].manifest_path), mfs[i])
        assert_equal(len(man.partition_spec.fields), 1)
        assert_equal(man.partition_spec.fields[0].name, "region")
        for j in range(len(man.entries)):
            ref e = man.entries[j]
            assert_equal(len(e.data_file.partition), 1)
            assert_true(e.data_file.partition[0].valid)
            assert_equal(e.data_file.partition[0].kind, P_STRING)
            var r = e.data_file.partition[0].s
            assert_true(r == "eu" or r == "us" or r == "apac", "region " + r)
            seen += 1
    assert_true(seen > 0)
    # bucket[4] partitions decode as ints, day(ts) as dates.
    var b = load_fixture_metadata("bucket_part")
    var bsnap = b.current_snapshot()
    var bmfs = read_manifest_list(io.resolve(bsnap.manifest_list))
    var bman = read_manifest_at(io.resolve(bmfs[0].manifest_path), bmfs[0])
    assert_equal(bman.entries[0].data_file.partition[0].kind, P_INT)
    var d = load_fixture_metadata("day_part")
    var dsnap = d.current_snapshot()
    var dmfs = read_manifest_list(io.resolve(dsnap.manifest_list))
    var dman = read_manifest_at(io.resolve(dmfs[0].manifest_path), dmfs[0])
    assert_equal(dman.entries[0].data_file.partition[0].kind, P_DATE)


def test_manifest_metrics_decoded() raises:
    """Per-column metrics and bounds decode to the right types."""
    var io = fixture_io()
    var m = load_fixture_metadata("ident_part")
    var snap = m.current_snapshot()
    _ = m.schema()
    var mfs = read_manifest_list(io.resolve(snap.manifest_list))
    var man = read_manifest_at(io.resolve(mfs[0].manifest_path), mfs[0])
    ref df = man.entries[0].data_file
    assert_equal(df.content, CONTENT_DATA)
    assert_equal(df.file_format.lower(), "parquet")
    assert_true(df.record_count > 0)
    assert_true(df.file_size_in_bytes > 0)
    assert_true(len(df.metrics) > 0)
    var found_id = False
    for k in range(len(df.metrics)):
        ref c = df.metrics[k]
        if c.field_id == 1 and c.has_lower:
            var lo = datum_from_bytes_prim(P_LONG, 0, 0, 0, c.lower_bound)
            var hi = datum_from_bytes_prim(P_LONG, 0, 0, 0, c.upper_bound)
            assert_true(lo.i <= hi.i, "id bounds are ordered")
            found_id = True
    assert_true(found_id, "no bounds for the id column")


def test_delete_manifest() raises:
    """The v2 fixture with a position delete file."""
    var io = fixture_io()
    var m = load_fixture_metadata("deletes_v2")
    var snap = m.current_snapshot()
    var mfs = read_manifest_list(io.resolve(snap.manifest_list))
    var delete_manifests = 0
    var delete_files = 0
    for i in range(len(mfs)):
        if not mfs[i].is_delete_manifest():
            continue
        delete_manifests += 1
        var man = read_manifest_at(io.resolve(mfs[i].manifest_path), mfs[i])
        for j in range(len(man.entries)):
            ref df = man.entries[j].data_file
            assert_equal(df.content, CONTENT_POSITION_DELETES)
            assert_true(df.record_count > 0)
            delete_files += 1
    assert_equal(delete_manifests, 1, "expected one delete manifest")
    assert_equal(delete_files, 1, "expected one position delete file")


def plan_paths(tasks: List[FileScanTask]) -> List[String]:
    var out = List[String]()
    for k in range(len(tasks)):
        out.append(basename(tasks[k].data_file.file_path))
    _sort_strings_test(out)
    return out^


def _sort_strings_test(mut l: List[String]):
    for i in range(1, len(l)):
        var j = i
        while j > 0 and l[j] < l[j - 1]:
            l.swap_elements(j, j - 1)
            j -= 1


def oracle_bridge_paths(table: String, k: Int) raises -> List[String]:
    var doc = parse_json(
        read_file(
            FIXTURES + "/" + table + "/oracle/plan_" + String(k) + ".json"
        )
    )
    var out = List[String]()
    for j in range(doc.size(doc.root)):
        out.append(
            basename(doc.req_string(doc.at(doc.root, j), "data-file-path"))
        )
    _sort_strings_test(out)
    return out^


def oracle_pyiceberg_paths(table: String, k: Int) raises -> List[String]:
    var doc = parse_json(
        read_file(
            FIXTURES
            + "/"
            + table
            + "/oracle/pyiceberg_plan_"
            + String(k)
            + ".json"
        )
    )
    var tasks = doc.get(doc.root, "tasks")
    var out = List[String]()
    for j in range(doc.size(tasks)):
        out.append(doc.req_string(doc.at(tasks, j), "data_file"))
    _sort_strings_test(out)
    return out^


def join_list(l: List[String]) -> String:
    var out = String("")
    for k in range(len(l)):
        if k > 0:
            out += " "
        out += l[k]
    return out^


def test_plan_files_matches_oracles() raises:
    """Gate (d): the planned file set, per table, per filter, against both
    oracles."""
    var tables = fixture_table_names()
    var cases = 0
    var bridge_agree = 0
    var pyiceberg_agree = 0
    var disagreements = String("")
    for t in range(len(tables)):
        var table = tables[t]
        var scan = fixture_scan(table)
        for k in range(6):
            var dsl = read_file(
                FIXTURES
                + "/"
                + table
                + "/oracle/plan_"
                + String(k)
                + ".filter.txt"
            ).strip()
            var tasks = scan.filter(String(dsl)).plan_files()
            var mine = plan_paths(tasks)
            var bridge = oracle_bridge_paths(table, k)
            var pyi = oracle_pyiceberg_paths(table, k)
            var what = table + " filter " + String(k) + " " + String(dsl)
            if join_list(mine) == join_list(bridge):
                bridge_agree += 1
            else:
                disagreements += (
                    "\n      bridge: "
                    + what
                    + "\n        mine:   "
                    + join_list(mine)
                    + "\n        oracle: "
                    + join_list(bridge)
                )
            if join_list(mine) == join_list(pyi):
                pyiceberg_agree += 1
            else:
                disagreements += (
                    "\n      pyiceberg: "
                    + what
                    + "\n        mine:   "
                    + join_list(mine)
                    + "\n        oracle: "
                    + join_list(pyi)
                )
            cases += 1
    print(
        "    plan_files:",
        cases,
        "cases;",
        bridge_agree,
        "match iceberg-rust,",
        pyiceberg_agree,
        "match PyIceberg",
    )
    if disagreements != "":
        print("    disagreements:", disagreements)
    # PyIceberg is the strict reference here and must match everywhere.
    assert_equal(
        pyiceberg_agree, cases, "PyIceberg disagreements: " + disagreements
    )
    # iceberg-rust 0.10.1 disagrees on exactly one case: for
    # `["in","id",[1,4,7]]` over the bucket[4] table it applies the partition
    # filter but not the per-file `In` metrics filter, so it plans two extra
    # files that cannot contain a matching row. A plan may legitimately be a
    # superset, so this is looseness in the bridge, not an error — and the
    # separate subset assertion below proves nothing is being *dropped*.
    assert_equal(
        bridge_agree,
        cases - 1,
        "unexpected iceberg-rust disagreements: " + disagreements,
    )


def test_plan_files_never_drops_a_file_the_bridge_keeps() raises:
    """Whatever the two disagree on, our plan is never a *subset* short of a
    file the bridge would read — over-pruning would lose data."""
    var tables = fixture_table_names()
    var extra = 0
    for t in range(len(tables)):
        var table = tables[t]
        var scan = fixture_scan(table)
        for k in range(6):
            var dsl = read_file(
                FIXTURES
                + "/"
                + table
                + "/oracle/plan_"
                + String(k)
                + ".filter.txt"
            ).strip()
            var mine = plan_paths(scan.filter(String(dsl)).plan_files())
            var bridge = oracle_bridge_paths(table, k)
            for j in range(len(mine)):
                var found = False
                for i in range(len(bridge)):
                    if bridge[i] == mine[j]:
                        found = True
                assert_true(
                    found,
                    table
                    + " filter "
                    + String(k)
                    + ": planned "
                    + mine[j]
                    + ", which iceberg-rust does not",
                )
            extra += len(bridge) - len(mine)
    print("    files the bridge plans that we prune away:", extra)


def test_plan_files_delete_association() raises:
    """The position delete file is attached to both data files it covers."""
    var scan = fixture_scan("deletes_v2")
    var tasks = scan.filter('["true"]').plan_files()
    assert_true(len(tasks) > 0)
    var with_deletes = 0
    for k in range(len(tasks)):
        if len(tasks[k].delete_files) > 0:
            with_deletes += 1
            assert_equal(
                tasks[k].delete_files[0].content, CONTENT_POSITION_DELETES
            )
    # The oracle says both data files carry the delete.
    var doc = parse_json(read_file(FIXTURES + "/deletes_v2/oracle/plan_0.json"))
    var want = 0
    for j in range(doc.size(doc.root)):
        if doc.size(doc.get(doc.at(doc.root, j), "deletes")) > 0:
            want += 1
    assert_equal(with_deletes, want, "delete association count")


def test_to_batches_for_tasks_reads_without_replanning() raises:
    """Planned tasks read one at a time give the whole scan's rows, deletes
    applied."""
    var scan = fixture_scan("deletes_v2").filter('["true"]')
    var want = 0
    for b in scan.to_batches():
        want += b.num_rows
    var got = 0
    var tasks = scan.plan_files()
    for k in range(len(tasks)):
        var one: List[FileScanTask] = [tasks[k].copy()]
        for b in scan.to_batches_for_tasks(one^):
            got += b.num_rows
    assert_true(len(tasks) > 1)
    assert_equal(got, want)
    assert_equal(len(scan.to_batches_for_tasks(List[FileScanTask]())), 0)


def test_plan_files_json_shape() raises:
    """The emitted JSON matches the bridge's, field for field."""
    var scan = fixture_scan("ident_part")
    var text = scan.filter('["=","region","eu"]').plan_files_json()
    var mine = parse_json(text)
    var theirs = parse_json(
        read_file(FIXTURES + "/ident_part/oracle/plan_1.json")
    )
    assert_equal(mine.size(mine.root), theirs.size(theirs.root))
    # Compare by path so manifest order does not matter.
    for j in range(mine.size(mine.root)):
        var a = mine.at(mine.root, j)
        var path = mine.req_string(a, "data-file-path")
        var matched = False
        for i in range(theirs.size(theirs.root)):
            var b = theirs.at(theirs.root, i)
            if theirs.req_string(b, "data-file-path") != path:
                continue
            matched = True
            assert_equal(
                mine.req_int(a, "record-count"),
                theirs.req_int(b, "record-count"),
            )
            assert_equal(
                mine.req_int(a, "file-size-in-bytes"),
                theirs.req_int(b, "file-size-in-bytes"),
            )
            assert_equal(
                mine.req_string(a, "file-format"),
                theirs.req_string(b, "file-format"),
            )
            assert_equal(mine.req_int(a, "start"), theirs.req_int(b, "start"))
            assert_equal(mine.req_int(a, "length"), theirs.req_int(b, "length"))
            assert_equal(
                mine.size(mine.get(a, "project-field-ids")),
                theirs.size(theirs.get(b, "project-field-ids")),
            )
        assert_true(matched, "the oracle has no task for " + path)


def test_scan_snapshot_selection() raises:
    """Planning an older snapshot sees fewer files than the current one."""
    var m = load_fixture_metadata("unpartitioned")
    var scan = fixture_scan("unpartitioned")
    # The `snapshots` array is not ordered by the spec — iceberg-rust writes
    # it in hash order — so the oldest snapshot is found by sequence number,
    # not by position.
    var oldest = 0
    for k in range(len(m.snapshots)):
        if m.snapshots[k].sequence_number < m.snapshots[oldest].sequence_number:
            oldest = k
    ref first = m.snapshots[oldest]
    var older = scan.use_snapshot(first.snapshot_id).plan_files()
    var current = scan.plan_files()
    assert_true(
        len(older) < len(current),
        "the first snapshot should have fewer files than the last",
    )
    # as_of at the first snapshot's timestamp gives the same plan.
    var asof = scan.as_of(first.timestamp_ms).plan_files()
    assert_equal(len(asof), len(older))
    # and so does the main branch vs the default.
    var main = scan.use_ref("main").plan_files()
    assert_equal(len(main), len(current))


def test_scan_projection() raises:
    var scan = fixture_scan("ident_part")
    var ids = scan.select(["id", "region"]).projected_field_ids()
    assert_equal(len(ids), 2)
    var s = scan.select(["id", "region"]).schema()
    assert_equal(len(s.columns()), 2)
    var all_ids = scan.projected_field_ids()
    assert_true(len(all_ids) > 2)


def test_scan_residuals() raises:
    """A filter fully decided by partitioning leaves no residual."""
    var scan = fixture_scan("ident_part")
    var tasks = scan.filter('["=","region","eu"]').plan_files()
    assert_true(len(tasks) > 0)
    for k in range(len(tasks)):
        assert_equal(
            tasks[k].residual,
            '["true"]',
            "an identity-partitioned equality should leave nothing behind",
        )
    # One that partitioning cannot decide does leave a residual.
    var t2 = scan.filter('[">","id",2]').plan_files()
    assert_true(len(t2) > 0)
    assert_true(t2[0].residual != '["true"]', "expected a surviving residual")
    # A range whose ends land on partition boundaries reduces the same way, so
    # the filter column never has to be read. This is the same filter the
    # PyIceberg row oracle runs against day_part (plan 3), so a reduction that
    # were wrong would show up there as rows that do not match the filter.
    var day = fixture_scan("day_part")
    var t3 = day.filter(
        '["and",[">=","ts","2023-11-15T00:00:00"],'
        '["<","ts","2023-11-18T00:00:00"]]'
    ).plan_files()
    assert_equal(len(t3), 3, "expected the three whole days in the range")
    for k in range(len(t3)):
        assert_equal(
            t3[k].residual,
            '["true"]',
            "a day-aligned range guarantees every row of a day partition",
        )
    # Move one end into the middle of a day and that day's file keeps the
    # filter, while the two whole days behind it still shed it.
    var t4 = day.filter(
        '["and",[">=","ts","2023-11-15T00:00:00"],'
        '["<","ts","2023-11-17T12:00:00"]]'
    ).plan_files()
    assert_equal(len(t4), 3, "the same three days are still in range")
    var kept = 0
    for k in range(len(t4)):
        if t4[k].residual != '["true"]':
            kept += 1
    assert_equal(kept, 1, "only the partly-covered day should keep a residual")


# ══ catalogs ════════════════════════════════════════════════════════════════
def test_find_latest_metadata() raises:
    """Discovery from a table dir, a metadata dir, and a file path alike."""
    var io = fixture_io()
    var idx = fixture_index()
    var tables = fixture_table_names()
    for k in range(len(tables)):
        var want = current_metadata_path(idx, tables[k])
        var from_dir = find_latest_metadata(io, FIXTURES + "/" + tables[k])
        assert_equal(
            basename(from_dir),
            basename(want),
            tables[k] + ": discovery from the table dir",
        )
        var from_meta = find_latest_metadata(
            io, FIXTURES + "/" + tables[k] + "/metadata"
        )
        assert_equal(basename(from_meta), basename(want))
        var from_file = find_latest_metadata(io, want)
        assert_equal(from_file, want)
    # A directory with no metadata is an error, not an empty table.
    with assert_raises():
        _ = find_latest_metadata(io, FIXTURES)


def test_table_load_and_scan() raises:
    var t = Table.load(FIXTURES + "/ident_part", fixture_io())
    assert_equal(t.metadata.format_version, 2)
    assert_equal(t.name, "ident_part")
    assert_true(t.metadata_location.endswith(".metadata.json"))
    var tasks = t.scan().filter('["=","region","eu"]').plan_files()
    assert_true(len(tasks) > 0)


def test_filesystem_catalog() raises:
    var cat = FilesystemCatalog(FIXTURES, fixture_io())
    var names = cat.list_tables("")
    assert_equal(len(names), 12, "expected 12 fixture tables")
    assert_true(cat.table_exists("", "ident_part"))
    assert_false(cat.table_exists("", "no_such_table"))
    var t = cat.load_table("", "bucket_part")
    assert_equal(t.name, "bucket_part")
    assert_equal(len(t.metadata.partition_specs[0].fields), 1)


def test_version_hint_discovery() raises:
    """A `version-hint.text` table, which the fixtures do not use."""
    var dir = String("build/hinted/metadata")
    _ = _mkdirs(dir)
    var meta = String(
        '{"format-version":2,"table-uuid":"aaaaaaaa-0000-0000-0000-000000000000",'
        '"location":"file:///t","last-sequence-number":0,"last-updated-ms":1,'
        '"last-column-id":1,"current-schema-id":0,"schemas":[{"type":"struct",'
        '"schema-id":0,"fields":[{"id":1,"name":"a","required":true,'
        '"type":"long"}]}],"default-spec-id":0,"partition-specs":[{"spec-id":0,'
        '"fields":[]}],"last-partition-id":999,"default-sort-order-id":0,'
        '"sort-orders":[{"order-id":0,"fields":[]}],"properties":{},'
        '"current-snapshot-id":-1,"snapshots":[]}'
    )
    _write_file(dir + "/v7.metadata.json", meta)
    _write_file(dir + "/v2.metadata.json", meta)
    _write_file(dir + "/version-hint.text", "7\n")
    var io = FileIO.local()
    assert_equal(read_version_hint(io, dir), 7)
    assert_equal(
        basename(find_latest_metadata(io, "build/hinted")), "v7.metadata.json"
    )
    # Without the hint, the highest version still wins.
    _write_file(dir + "/version-hint.text", "")
    assert_equal(
        basename(find_latest_metadata(io, "build/hinted")), "v7.metadata.json"
    )


def _mkdirs(path: String) -> Bool:
    """`std.pathlib.Path` has no mkdir on either toolchain; shell out."""
    try:
        makedirs(Path(path), exist_ok=True)
        return True
    except:
        return False


def _write_file(path: String, content: String) raises:
    with open(path, "w") as f:
        f.write(content)


def test_gzipped_metadata_is_verified() raises:
    """`read_metadata_file` reads a gzipped file, and refuses one whose CRC-32
    or length is wrong."""
    var idx = parse_json(read_file(FIXTURES + "/index.json"))
    var text = read_file(current_metadata_path(idx, "evolved"))
    var good = gzip(text.as_bytes())
    var n = len(good)
    var path = String("build/gzipped/v1.gz.metadata.json")
    var io = FileIO.local()
    io.write_all(path, good)
    assert_equal(
        read_metadata_file(io, path).to_json(),
        TableMetadata.parse(text).to_json(),
    )
    for at in [n - 8, n - 4]:  # the CRC-32, then the length
        var bad = good.copy()
        bad[at] ^= 1
        io.write_all(path, bad)
        with assert_raises(contains="cannot decompress"):
            _ = read_metadata_file(io, path)


def test_rest_url_and_header_shaping() raises:
    var c = RestCatalogConfig("https://polaris.example.com/api/catalog/")
    assert_equal(
        c.config_url(), "https://polaris.example.com/api/catalog/v1/config"
    )
    c.with_warehouse("my_wh")
    assert_equal(
        c.config_url(),
        "https://polaris.example.com/api/catalog/v1/config?warehouse=my_wh",
    )
    assert_equal(
        c.load_table_url("sales", "orders"),
        "https://polaris.example.com/api/catalog/v1/namespaces/sales/tables/orders",
    )
    # A config response can insert a prefix into every later path.
    c.apply_config('{"overrides":{"prefix":"ws/main"},"defaults":{}}')
    assert_equal(c.prefix, "ws/main")
    assert_equal(
        c.tables_url("sales"),
        "https://polaris.example.com/api/catalog/v1/ws/main/namespaces/sales/tables",
    )
    # Multipart namespaces travel as one segment joined by 0x1F.
    assert_equal(url_encode(encode_namespace("a.b")), "a%1Fb")
    # Headers: bearer token and credential vending.
    c.with_token("tok123")
    c.vend_credentials = True
    var hs = c.headers()
    var saw_auth = False
    var saw_delegation = False
    for k in range(len(hs)):
        if hs[k].name == "Authorization":
            assert_equal(hs[k].value, "Bearer tok123")
            saw_auth = True
        if hs[k].name == ACCESS_DELEGATION_HEADER:
            assert_equal(hs[k].value, VENDED_CREDENTIALS)
            saw_delegation = True
    assert_true(saw_auth and saw_delegation)


def test_rest_load_table_response() raises:
    """A `loadTable` body parses into a real TableMetadata."""
    var idx = fixture_index()
    var inner = read_file(current_metadata_path(idx, "ident_part"))
    var body = (
        '{"metadata-location":"s3://b/t/metadata/00003-x.metadata.json",'
        '"metadata":'
        + inner
        + ","
        '"config":{"s3.access-key-id":"AK"},'
        '"storage-credentials":[{"prefix":"s3://b/t",'
        '"config":{"s3.session-token":"tok"}}]}'
    )
    var r = LoadTableResult.parse(body)
    assert_true(r.has_metadata_location)
    assert_equal(r.metadata_location, "s3://b/t/metadata/00003-x.metadata.json")
    assert_equal(r.metadata.format_version, 2)
    assert_equal(len(r.metadata.snapshots), 3)
    assert_equal(r.config["s3.access-key-id"], "AK")
    assert_equal(len(r.storage_credentials), 1)
    assert_equal(r.storage_credentials[0].prefix, "s3://b/t")
    assert_equal(r.storage_credentials[0].config["s3.session-token"], "tok")
    with assert_raises():
        _ = LoadTableResult.parse('{"metadata-location":"x"}')


def test_rest_list_responses() raises:
    assert_equal(
        len(
            RestCatalogConfig.parse_namespaces(
                '{"namespaces":[["accounting"],["tax","ny"]]}'
            )
        ),
        2,
    )
    var ns = RestCatalogConfig.parse_namespaces(
        '{"namespaces":[["accounting"],["tax","ny"]]}'
    )
    assert_equal(ns[1], "tax.ny")
    var ts = RestCatalogConfig.parse_tables(
        '{"identifiers":[{"namespace":["a"],"name":"t1"},'
        '{"namespace":["a"],"name":"t2"}]}'
    )
    assert_equal(len(ts), 2)
    assert_equal(ts[0], "t1")


# ══ REST catalog over a real socket ═════════════════════════════════════════
# tests/run_tests.sh starts tests/rest_server.py, a mock catalog serving the
# checked-in fixtures. Every assertion below is about the *client*: that it
# sends the bearer token and the delegation header, absorbs the `prefix` a
# config response asks for, parses a LoadTableResult into real metadata, maps
# status codes onto errors, and produces exactly the plan the local reader
# produces from the same table.
def _rest_uri() -> String:
    return getenv("ICEBERG_TEST_REST", "")


def _rest_catalog(token: String = "test-token") raises -> RestCatalog:
    var io = FileIO.local()
    io.rebase(WAREHOUSE_PREFIX, FIXTURES)
    var cat = RestCatalog(RestCatalogConfig(_rest_uri()), io^)
    cat.config.with_token(token)
    cat.config.vend_credentials = True
    return cat^


def test_rest_catalog_over_http() raises:
    if _rest_uri() == "":
        print("SKIP test_rest_catalog_over_http: no ICEBERG_TEST_REST")
        return
    var cat = _rest_catalog()
    assert_equal(cat.config.prefix, "")
    cat.connect()
    # The server sends `overrides.prefix = "ws"`; every later URL must carry it.
    assert_equal(cat.config.prefix, "ws")
    assert_true(cat.config.namespaces_url().endswith("/v1/ws/namespaces"))

    var namespaces = cat.list_namespaces()
    # `db` is the read-only fixture corpus; `wr` is the scratch namespace the
    # commit tests write into.
    assert_equal(len(namespaces), 2)
    assert_equal(namespaces[0], "db")
    assert_equal(namespaces[1], "wr")

    var tables = cat.list_tables("db")
    var found = False
    for k in range(len(tables)):
        if tables[k] == "unpartitioned":
            found = True
    assert_true(found)
    assert_true(cat.table_exists("db", "unpartitioned"))
    assert_false(cat.table_exists("db", "no_such_table"))


def test_rest_load_table_matches_local() raises:
    if _rest_uri() == "":
        print("SKIP test_rest_load_table_matches_local: no ICEBERG_TEST_REST")
        return
    var cat = _rest_catalog()
    cat.connect()
    var names = [
        String("unpartitioned"),
        String("ident_part"),
        String("bucket_part"),
        String("day_part"),
        String("trunc_part"),
        String("evolved"),
        String("deletes_v2"),
    ]
    var checked = 0
    for k in range(len(names)):
        var filters = fixture_filters(names[k])
        var remote = cat.load_table("db", names[k])
        var local = load_fixture_metadata(names[k])
        assert_equal(remote.metadata.table_uuid, local.table_uuid)
        assert_equal(
            remote.metadata.current_snapshot_id, local.current_snapshot_id
        )
        assert_equal(remote.metadata.format_version, local.format_version)
        # The catalog vended a credential and echoed the delegation header
        # back; both prove the request carried what it should have.
        assert_equal(remote.metadata.location, local.location)
        for j in range(len(filters)):
            var want = (
                TableScan(local.copy(), fixture_io())
                .filter(filters[j])
                .plan_files_json()
            )
            var got = remote.scan().filter(filters[j]).plan_files_json()
            assert_equal(got, want)
            checked += 1
        # And the rows themselves, through the FileIO the catalog handed back.
        var local_rows = encoded_rows(
            TableScan(local.copy(), fixture_io()).to_table()
        )
        var remote_rows = encoded_rows(remote.scan().to_table())
        assert_equal(
            _diff(remote_rows, local_rows), "", "REST rows for " + names[k]
        )
        assert_equal(len(remote_rows), len(local_rows))
    assert_equal(checked, len(names) * 6)


def test_rest_delegation_and_credentials() raises:
    if _rest_uri() == "":
        print("SKIP test_rest_delegation_and_credentials: no ICEBERG_TEST_REST")
        return
    var cat = _rest_catalog()
    cat.connect()
    var res = cat.load_table_result("db", "unpartitioned")
    assert_equal(res.config["echo.delegation"], VENDED_CREDENTIALS)
    assert_equal(len(res.storage_credentials), 1)
    assert_true("s3.access-key-id" in res.storage_credentials[0].config)
    assert_true(res.has_metadata_location)

    # Without the delegation header the server vends nothing.
    var plain = RestCatalog(RestCatalogConfig(_rest_uri()), FileIO.local())
    plain.config.with_token("test-token")
    plain.connect()
    var res2 = plain.load_table_result("db", "unpartitioned")
    assert_equal(res2.config["echo.delegation"], "")
    assert_equal(len(res2.storage_credentials), 0)


def test_rest_error_mapping() raises:
    if _rest_uri() == "":
        print("SKIP test_rest_error_mapping: no ICEBERG_TEST_REST")
        return
    var cat = _rest_catalog()
    cat.connect()
    # 404 with an ErrorModel body.
    var missing = String("")
    try:
        _ = cat.load_table("db", "no_such_table")
    except e:
        missing = String(e)
    assert_true("404" in missing)
    assert_true("not found" in missing)
    assert_true("NoSuchTableException" in missing)

    # 401 when the bearer token is wrong.
    var bad = _rest_catalog("wrong-token")
    var unauth = String("")
    try:
        bad.connect()
    except e:
        unauth = String(e)
    assert_true("401" in unauth)
    assert_true("not authenticated" in unauth)


# ══ S3 end to end ═══════════════════════════════════════════════════════════
# tests/run_tests.sh uploads a few fixture tables into MinIO and points
# $ICEBERG_TEST_S3 at the warehouse prefix. The metadata is byte-identical to
# what is on disk, so the plan must be too — the only thing that changed is
# where every byte came from.
def _s3_warehouse() -> String:
    return getenv("ICEBERG_TEST_S3", "")


def s3_io() raises -> FileIO:
    var io = FileIO.local()
    io.set(String("s3.endpoint"), getenv("AWS_ENDPOINT_URL_S3", ""))
    io.set(String("s3.access-key-id"), getenv("AWS_ACCESS_KEY_ID", ""))
    io.set(String("s3.secret-access-key"), getenv("AWS_SECRET_ACCESS_KEY", ""))
    io.set(String("s3.region"), String("us-east-1"))
    io.rebase(WAREHOUSE_PREFIX, _s3_warehouse())
    return io^


def test_s3_table_load_and_plan() raises:
    if _s3_warehouse() == "":
        print("SKIP test_s3_table_load_and_plan: no ICEBERG_TEST_S3")
        return
    var names = [
        String("unpartitioned"),
        String("ident_part"),
        String("deletes_v2"),
        String("evolved"),
    ]
    var checked = 0
    for k in range(len(names)):
        var filters = fixture_filters(names[k])
        var t = Table.load(_s3_warehouse() + "/" + names[k], s3_io())
        var local = load_fixture_metadata(names[k])
        assert_equal(t.metadata.table_uuid, local.table_uuid)
        assert_equal(t.metadata.current_snapshot_id, local.current_snapshot_id)
        for j in range(len(filters)):
            var want = (
                TableScan(local.copy(), fixture_io())
                .filter(filters[j])
                .plan_files_json()
            )
            assert_equal(t.scan().filter(filters[j]).plan_files_json(), want)
            checked += 1
    assert_equal(checked, len(names) * 6)


def test_s3_read_matches_local() raises:
    """Gate (f): the same rows over `s3://` as on disk, eagerly and lazily.

    The lazy path is the one that matters here: it fetches the footer and then
    only the byte ranges of the row groups it needs, which is a different set
    of HTTP requests entirely.
    """
    if _s3_warehouse() == "":
        print("SKIP test_s3_read_matches_local: no ICEBERG_TEST_S3")
        return
    var names = [
        String("unpartitioned"),
        String("ident_part"),
        String("deletes_v2"),
        String("evolved"),
    ]
    var lazy = ScanOptions()
    lazy.lazy = True
    var rows = 0
    for k in range(len(names)):
        var want = encoded_rows(fixture_scan(names[k]).to_table())
        var t = Table.load(_s3_warehouse() + "/" + names[k], s3_io())
        var got = encoded_rows(t.scan().to_table())
        assert_equal(_diff(got, want), "", "s3 rows for " + names[k])
        assert_equal(len(got), len(want))
        var got_lazy = encoded_rows(t.scan().to_table(lazy))
        assert_equal(_diff(got_lazy, want), "", "s3 lazy rows for " + names[k])
        rows += len(got)
    print("    s3 rows:", rows, "over", len(names), "tables")


def test_s3_read_on_threads() raises:
    """The same rows over `s3://` with several workers making requests at
    once, file by file and in groups, five times over: the shim's per-thread
    clients and locked shared state, under iceberg's `parallel_for`."""
    if _s3_warehouse() == "":
        print("SKIP test_s3_read_on_threads: no ICEBERG_TEST_S3")
        return
    var names = [
        String("unpartitioned"),
        String("ident_part"),
        String("deletes_v2"),
        String("evolved"),
    ]
    var checked = 0
    for k in range(len(names)):
        var want = encoded_rows(fixture_scan(names[k]).to_table())
        var t = Table.load(_s3_warehouse() + "/" + names[k], s3_io())
        for workers in [4, 8]:
            for group in [1, 8]:
                var opts = ScanOptions()
                opts.num_workers = workers
                opts.files_at_once = group
                for _ in range(5):
                    var got = encoded_rows(t.scan().to_table(opts))
                    assert_equal(
                        _diff(got, want),
                        "",
                        String(names[k], " on ", workers, " workers"),
                    )
                    checked += 1
    print("    s3 on threads:", checked, "reads")


def test_s3_plans_reuse_manifests() raises:
    """A second plan with the same cache, even with another filter, reads no
    manifest or manifest list again: on S3, no requests at all."""
    if _s3_warehouse() == "":
        print("SKIP test_s3_plans_reuse_manifests: no ICEBERG_TEST_S3")
        return
    var names = [String("ident_part"), String("deletes_v2"), String("evolved")]
    for k in range(len(names)):
        var t = Table.load(_s3_warehouse() + "/" + names[k], s3_io())
        var filters = fixture_filters(names[k])
        var cache = ManifestCache()
        var first = t.scan().filter(filters[0]).plan_files_with(cache)
        var fetched = cache.file_bytes
        assert_true(fetched > 0, names[k] + ": nothing kept")
        for j in range(len(filters)):
            var want = (
                TableScan(load_fixture_metadata(names[k]), fixture_io())
                .filter(filters[j])
                .plan_files()
            )
            reset_batch_stats()
            reset_pool_stats()
            var tasks = t.scan().filter(filters[j]).plan_files_with(cache)
            assert_equal(batch_stats()[0], 0, names[k] + ": batch requests")
            assert_equal(pool_stats()[0], 0, names[k] + ": requests")
            assert_equal(len(tasks), len(want), names[k])
            for i in range(len(tasks)):
                var got_parts = tasks[i].data_file.file_path.split("/")
                var want_parts = want[i].data_file.file_path.split("/")
                assert_equal(
                    String(got_parts[len(got_parts) - 1]),
                    String(want_parts[len(want_parts) - 1]),
                )
        assert_equal(cache.file_bytes, fetched, "nothing new to keep")
        _ = len(first)


def _overlap_options(group: Int, overlap: Bool) -> ScanOptions:
    var o = ScanOptions()
    o.files_at_once = group
    o.overlap_io = overlap
    return o^


def test_overlapped_reads_return_the_same_rows() raises:
    """Fetching the next files on a second thread while the current ones
    decode changes nothing about the rows or their order: one file at a
    time and two at a time, with and without the overlap, over every
    fixture table."""
    var tables = fixture_table_names()
    var checked = 0
    for k in range(len(tables)):
        var want = encoded_rows(
            fixture_scan(tables[k]).to_table(_overlap_options(1, False))
        )
        for group in [1, 2]:
            var got = encoded_rows(
                fixture_scan(tables[k]).to_table(_overlap_options(group, True))
            )
            assert_equal(_diff(got, want), "", tables[k])
            assert_equal(len(got), len(want), tables[k])
            checked += 1
    print("    overlapped reads:", checked, "comparisons")


def _open_options(group: Int, overlap: Bool, pipelined: Bool) -> ScanOptions:
    var o = _overlap_options(group, overlap)
    o.pipelined_open = pipelined
    return o^


def test_pipelined_open_returns_the_same_rows() raises:
    """Opening each file as its own footer-then-chunks pipeline (evloop
    futures) gives the rows the two-round open gives, in the same order:
    every fixture table, groups of 1 and 8, with and without the overlap."""
    var tables = fixture_table_names()
    var checked = 0
    for k in range(len(tables)):
        var want = encoded_rows(
            fixture_scan(tables[k]).to_table(_open_options(1, False, False))
        )
        for group in [1, 8]:
            for overlap in [False, True]:
                var got = encoded_rows(
                    fixture_scan(tables[k]).to_table(
                        _open_options(group, overlap, True)
                    )
                )
                assert_equal(_diff(got, want), "", tables[k])
                assert_equal(len(got), len(want), tables[k])
                checked += 1
    print("    pipelined opens:", checked, "comparisons")


def test_s3_pipelined_open() raises:
    """The same over S3, where the pipelines' requests are in flight
    together on the fetching thread."""
    if _s3_warehouse() == "":
        print("SKIP test_s3_pipelined_open: no ICEBERG_TEST_S3")
        return
    for name in [
        String("unpartitioned"),
        String("ident_part"),
        String("deletes_v2"),
        String("evolved"),
    ]:
        var t = Table.load(_s3_warehouse() + "/" + name, s3_io())
        var want = encoded_rows(
            t.scan().to_table(_open_options(8, True, False))
        )
        for group in [1, 8]:
            for overlap in [False, True]:
                var got = encoded_rows(
                    t.scan().to_table(_open_options(group, overlap, True))
                )
                assert_equal(_diff(got, want), "", name)
                assert_equal(len(got), len(want), name)


def test_s3_overlapped_reads() raises:
    """The same over S3, where the fetching thread makes the requests."""
    if _s3_warehouse() == "":
        print("SKIP test_s3_overlapped_reads: no ICEBERG_TEST_S3")
        return
    for name in [
        String("unpartitioned"),
        String("ident_part"),
        String("deletes_v2"),
    ]:
        var want = encoded_rows(fixture_scan(name).to_table())
        var t = Table.load(_s3_warehouse() + "/" + name, s3_io())
        for _ in range(3):
            var got = encoded_rows(t.scan().to_table(_overlap_options(1, True)))
            assert_equal(_diff(got, want), "", name)


def test_s3_catalog_listing() raises:
    if _s3_warehouse() == "":
        print("SKIP test_s3_catalog_listing: no ICEBERG_TEST_S3")
        return
    var cat = FilesystemCatalog(_s3_warehouse(), s3_io())
    var tables = cat.list_tables("")
    assert_true(len(tables) >= 4)
    var seen = False
    for k in range(len(tables)):
        if tables[k] == "ident_part":
            seen = True
    assert_true(seen)
    assert_true(cat.table_exists("", "unpartitioned"))
    assert_false(cat.table_exists("", "nope"))


# ══ Puffin and deletion vectors ═════════════════════════════════════════════
# `dv_v3` is a format-version 3 table whose deletes live in a Puffin file as
# `deletion-vector-v1` blobs. It was assembled by tools/make_delete_tables.py
# from PyIceberg's own v3 structs (PyIceberg cannot write v3 metadata) and
# validated by reading it back with PyIceberg, which decodes the vectors with
# entirely separate code; tests/fixtures/delete_tables_report.json is that
# read-back.
def dv_report() raises -> Json:
    return parse_json(read_file(FIXTURES + "/delete_tables_report.json"))


def dv_puffin_location() raises -> String:
    """The Puffin file the dv_v3 delete manifest points at."""
    var tasks = fixture_scan("dv_v3").plan_files()
    for k in range(len(tasks)):
        for j in range(len(tasks[k].delete_files)):
            if tasks[k].delete_files[j].is_deletion_vector():
                return tasks[k].delete_files[j].file_path
    raise Error("no deletion vector in the dv_v3 plan")


def test_puffin_footer() raises:
    var io = fixture_io()
    var pf = PuffinFile.open(io, dv_puffin_location())
    assert_equal(len(pf.blobs), 2)
    assert_false(pf.footer_compressed)
    assert_equal(pf.created_by(), "iceberg.mojo fixture generator")
    for k in range(len(pf.blobs)):
        ref b = pf.blobs[k]
        assert_equal(b.type, BLOB_DELETION_VECTOR_V1)
        assert_true(b.is_deletion_vector())
        # The spec requires these for a deletion vector.
        assert_true(b.referenced_data_file() != "")
        assert_equal(b.cardinality(), 1)
        assert_equal(b.compression_codec, "")
        assert_equal(b.snapshot_id, -1)
        assert_equal(b.sequence_number, -1)
        assert_true(b.offset >= 4)
        assert_true(b.length > 0)


def test_puffin_offsets_match_the_manifest() raises:
    """`content_offset` / `content_size_in_bytes` must equal the footer's
    `offset` / `length` for the same blob — the spec says "must exactly
    match", and a scan trusts the manifest and never reads the footer."""
    var io = fixture_io()
    var pf = PuffinFile.open(io, dv_puffin_location())
    var tasks = fixture_scan("dv_v3").plan_files()
    var matched = 0
    for k in range(len(tasks)):
        for j in range(len(tasks[k].delete_files)):
            ref d = tasks[k].delete_files[j]
            if not d.is_deletion_vector():
                continue
            assert_true(d.has_content_offset)
            assert_true(d.has_content_size_in_bytes)
            var found = False
            for b in range(len(pf.blobs)):
                if pf.blobs[b].offset != d.content_offset:
                    continue
                found = True
                assert_equal(pf.blobs[b].length, d.content_size_in_bytes)
                assert_equal(
                    pf.blobs[b].referenced_data_file(), d.referenced_data_file
                )
                assert_equal(pf.blobs[b].cardinality(), d.record_count)
            assert_true(found)
            matched += 1
    assert_equal(matched, 2)


def _dv_writer_dir() raises -> String:
    var root = WRITE_ROOT + "/puffin"
    var io = FileIO.local()
    try:
        var existing = io.list(root)
        for k in range(len(existing)):
            io.delete(existing[k])
    except:
        pass
    makedirs(root, exist_ok=True)
    return root^


def test_puffin_writer_round_trips_through_the_reader() raises:
    """Write a Puffin file, then read it back with the reader that has only
    ever read other people's files.

    Two deletion vectors and one opaque blob, so the footer exercises the
    fields that differ: a DV carries `snapshot-id`/`sequence-number` of -1 and
    no `compression-codec`, and the other blob carries real ones.
    """
    var dir = _dv_writer_dir()
    var io = FileIO.local()
    var a = Bitmap64()
    a.add(UInt64(0))
    a.add(UInt64(2))
    a.add(UInt64(9))
    var b = Bitmap64()
    b.add(UInt64(1))

    var w = PuffinWriter()
    var i0 = w.add_deletion_vector(String("file:///t/data/a.parquet"), a)
    var i1 = w.add_deletion_vector(String("file:///t/data/b.parquet"), b)
    var payload = List[UInt8]()
    for k in range(64):
        payload.append(UInt8(k))
    var i2 = w.add_blob(
        String("apache-datasketches-theta-v1"),
        [1],
        Int64(77),
        Int64(5),
        Span(payload),
        String("lz4"),
        [String("ndv")],
        [String("12")],
    )
    assert_equal(i0, 0)
    assert_equal(i1, 1)
    assert_equal(i2, 2)
    var bytes = w.finish()
    var path = dir + "/written.puffin"
    io.write_all(path, Span(bytes))

    var pf = PuffinFile.open(io, path)
    assert_equal(len(pf.blobs), 3)
    assert_false(pf.footer_compressed)
    assert_equal(pf.created_by(), "iceberg.mojo")
    # Blob 0: the first vector, right after the leading magic.
    assert_equal(pf.blobs[0].type, BLOB_DELETION_VECTOR_V1)
    assert_equal(pf.blobs[0].offset, 4)
    assert_equal(pf.blobs[0].snapshot_id, -1)
    assert_equal(pf.blobs[0].sequence_number, -1)
    assert_equal(pf.blobs[0].compression_codec, "")
    assert_equal(pf.blobs[0].cardinality(), 3)
    assert_equal(pf.blobs[0].referenced_data_file(), "file:///t/data/a.parquet")
    # Blobs are laid end to end, so each offset is the previous one's end.
    assert_equal(pf.blobs[1].offset, pf.blobs[0].offset + pf.blobs[0].length)
    assert_equal(pf.blobs[2].offset, pf.blobs[1].offset + pf.blobs[1].length)
    assert_equal(pf.blobs[1].cardinality(), 1)

    # The vectors decode to exactly the positions that went in.
    var got = deleted_positions(
        io, path, pf.blobs[0].offset, pf.blobs[0].length
    )
    assert_equal(len(got), 3)
    assert_equal(Int(got[0]), 0)
    assert_equal(Int(got[1]), 2)
    assert_equal(Int(got[2]), 9)
    var got_b = deleted_positions(
        io, path, pf.blobs[1].offset, pf.blobs[1].length
    )
    assert_equal(len(got_b), 1)
    assert_equal(Int(got_b[0]), 1)

    # And the compressed blob is really an LZ4 frame, with its own metadata.
    assert_equal(pf.blobs[2].type, "apache-datasketches-theta-v1")
    assert_equal(pf.blobs[2].compression_codec, "lz4")
    assert_equal(pf.blobs[2].snapshot_id, 77)
    assert_equal(pf.blobs[2].sequence_number, 5)
    assert_equal(len(pf.blobs[2].fields), 1)
    assert_equal(pf.blobs[2].fields[0], 1)
    assert_equal(pf.blobs[2].property("ndv"), "12")
    var raw = read_blob_bytes(io, path, pf.blobs[2].offset, pf.blobs[2].length)
    var plain = decompress_blob(raw^, pf.blobs[2].compression_codec)
    assert_equal(len(plain), 64)
    for k in range(64):
        assert_equal(Int(plain[k]), k)


def test_puffin_writer_compresses_the_footer() raises:
    """`Flags` bit 0, and an LZ4-framed footer payload — the only footer
    compression the format defines.

    Thirty vectors, because a footer is worth compressing only once it is
    repetitive: at one blob the frame's own header costs more than the JSON
    it saves, which is why this library leaves the footer plain by default.
    """
    var dir = _dv_writer_dir()
    var io = FileIO.local()
    var w = PuffinWriter()
    for k in range(30):
        var bm = Bitmap64()
        bm.add(UInt64(k))
        bm.add(UInt64(k + 100))
        _ = w.add_deletion_vector(
            "file:///warehouse/db/t/data/00000-0-part-"
            + String(k)
            + ".parquet",
            bm,
        )
    var plain = w.finish(False)
    var packed = w.finish(True)
    assert_true(
        len(packed) < len(plain),
        "a repetitive footer compresses: "
        + String(len(packed))
        + " vs "
        + String(len(plain)),
    )
    var path = dir + "/packed.puffin"
    io.write_all(path, Span(packed))
    var pf = PuffinFile.open(io, path)
    assert_true(pf.footer_compressed)
    assert_equal(len(pf.blobs), 30)
    for k in range(30):
        assert_equal(pf.blobs[k].cardinality(), 2)
        var got = deleted_positions(
            io, path, pf.blobs[k].offset, pf.blobs[k].length
        )
        assert_equal(len(got), 2)
        assert_equal(Int(got[0]), k)
        assert_equal(Int(got[1]), k + 100)


def test_puffin_writer_refuses_an_unknown_codec() raises:
    var w = PuffinWriter()
    var payload = List[UInt8]()
    payload.append(UInt8(1))
    with assert_raises():
        _ = w.add_blob(
            String("apache-datasketches-theta-v1"),
            List[Int](),
            Int64(-1),
            Int64(-1),
            Span(payload),
            String("snappy"),
        )


def test_deletion_vector_decodes() raises:
    """Positions decoded here must equal the ones the generator recorded and
    PyIceberg read back."""
    var io = fixture_io()
    var doc = dv_report()
    var dv = doc.get(doc.root, "dv_v3")
    var deleted = doc.get(dv, "deleted")
    var tasks = fixture_scan("dv_v3").plan_files()
    var checked = 0
    for k in range(len(tasks)):
        for j in range(len(tasks[k].delete_files)):
            ref d = tasks[k].delete_files[j]
            if not d.is_deletion_vector():
                continue
            var positions = deleted_positions(
                io, d.file_path, d.content_offset, d.content_size_in_bytes
            )
            # Find the report entry for the referenced data file.
            var want = List[Int64]()
            for e in range(doc.size(deleted)):
                var entry = doc.at(deleted, e)
                if not d.referenced_data_file.endswith(
                    doc.req_string(entry, "file")
                ):
                    continue
                var pos = doc.get(entry, "positions")
                for q in range(doc.size(pos)):
                    want.append(doc.as_int(doc.at(pos, q)))
            assert_equal(len(positions), len(want))
            for q in range(len(want)):
                assert_equal(Int64(Int(positions[q])), want[q])
            checked += 1
    assert_equal(checked, 2)


def test_deletion_vector_crc_is_checked() raises:
    """A corrupted vector must be an error, not silently missing deletes."""
    var io = fixture_io()
    var tasks = fixture_scan("dv_v3").plan_files()
    ref d = tasks[0].delete_files[0]
    with assert_raises():
        # One byte short: the framing's own length check must reject it.
        _ = read_deletion_vector(
            io, d.file_path, d.content_offset, d.content_size_in_bytes - 1
        )


def test_dv_supersedes_and_associates() raises:
    """Every data file in dv_v3 gets exactly its own vector."""
    var tasks = fixture_scan("dv_v3").plan_files()
    assert_equal(len(tasks), 2)
    for k in range(len(tasks)):
        assert_equal(len(tasks[k].delete_files), 1)
        assert_true(tasks[k].delete_files[0].is_deletion_vector())
        assert_equal(
            tasks[k].delete_files[0].referenced_data_file,
            tasks[k].data_file.file_path,
        )
        assert_equal(tasks[k].delete_files[0].file_format.lower(), "puffin")


def test_dv_table_is_v3() raises:
    var m = load_fixture_metadata("dv_v3")
    assert_equal(m.format_version, 3)
    var snap = m.current_snapshot()
    assert_equal(snap.operation(), "delete")


# ══ reading rows ════════════════════════════════════════════════════════════
# The row oracles were produced by PyIceberg (all six filters, eight tables)
# and by DuckDB's iceberg extension (unfiltered, eight tables); see
# tools/oracle_rows.py for why neither covers all nine. Cells are compared in
# the oracle's exact encoding — doubles as their IEEE-754 bits, timestamps as
# integers — so a match is a byte match, not a formatting opinion.
comptime HEXDIGITS = String("0123456789abcdef")


def hex_of(bytes: List[UInt8]) -> String:
    var out = String("")
    for k in range(len(bytes)):
        out += String(HEXDIGITS[byte=Int(bytes[k] >> 4)])
        out += String(HEXDIGITS[byte=Int(bytes[k] & 0xF)])
    return out^


def oracle_cell(d: Datum) raises -> String:
    """The encoding tools/oracle_rows.py writes, so the two can be compared."""
    if not d.valid:
        return String("\x00null")  # a sentinel that no real cell can produce
    if d.kind == P_BOOLEAN:
        return String("true") if d.i != 0 else String("false")
    if d.kind == P_FLOAT:
        var bits = UInt32(bitcast[DType.uint32](Float32(d.f)))
        var b = List[UInt8]()
        for k in range(4):
            b.append(UInt8((bits >> UInt32(8 * (3 - k))) & 0xFF))
        return hex_of(b)
    if d.kind == P_DOUBLE:
        var bits = UInt64(bitcast[DType.uint64](d.f))
        var b = List[UInt8]()
        for k in range(8):
            b.append(UInt8((bits >> UInt64(8 * (7 - k))) & 0xFF))
        return hex_of(b)
    if d.kind == P_STRING:
        return d.s
    if d.kind == P_UUID:
        return uuid_text(d.b)
    if d.kind == P_BINARY or d.kind == P_FIXED:
        return hex_of(d.b)
    if d.kind == P_DECIMAL:
        return decimal_text(d.b, d.scale)
    return String(d.i)


def encoded_rows(result: ScanResult) raises -> List[String]:
    """Every row as one comparable string, sorted the way the oracle sorts."""
    var rows = List[String]()
    for r in range(result.num_rows()):
        var line = String("")
        for c in range(result.num_columns()):
            if c > 0:
                line += "\x01"
            line += oracle_cell(result.value(r, c))
        rows.append(line^)
    _sort_strings(rows)
    return rows^


def oracle_rows(path: String) raises -> Tuple[List[String], List[String]]:
    """`(columns, rows)` from one oracle file, in the same encoding."""
    var doc = parse_json(read_file(path))
    var cols = List[String]()
    var ci = doc.get(doc.root, "columns")
    for k in range(doc.size(ci)):
        cols.append(doc.as_string(doc.at(ci, k)))
    var rows = List[String]()
    var ri = doc.get(doc.root, "rows")
    for k in range(doc.size(ri)):
        var row = doc.at(ri, k)
        var line = String("")
        for c in range(doc.size(row)):
            if c > 0:
                line += "\x01"
            var cell = doc.at(row, c)
            if doc.is_null(cell):
                line += String("\x00null")
            else:
                line += doc.as_string(cell)
        rows.append(line^)
    _sort_strings(rows)
    return (cols^, rows^)


def _sort_strings(mut l: List[String]):
    for i in range(1, len(l)):
        var j = i
        while j > 0 and l[j] < l[j - 1]:
            l.swap_elements(j, j - 1)
            j -= 1


def _diff(mine: List[String], theirs: List[String]) -> String:
    var out = String("")
    var n = len(mine) if len(mine) < len(theirs) else len(theirs)
    for k in range(n):
        if mine[k] != theirs[k]:
            out += "\n    mine:   " + mine[k]
            out += "\n    oracle: " + theirs[k]
            return out^
    if len(mine) != len(theirs):
        out += (
            "\n    counts differ: "
            + String(len(mine))
            + " vs "
            + String(len(theirs))
        )
    return out^


def test_to_table_matches_pyiceberg_rows() raises:
    """Gate (a): every table x every filter, row for row, against PyIceberg."""
    var tables = all_fixture_table_names()
    var cases = 0
    var rows_compared = 0
    var failures = String("")
    for t in range(len(tables)):
        var table = tables[t]
        for k in range(6):
            var path = (
                FIXTURES
                + "/"
                + table
                + "/oracle/rows_pyiceberg_"
                + String(k)
                + ".json"
            )
            if not _file_exists(path):
                continue
            var want = oracle_rows(path)
            var dsl = read_file(
                FIXTURES
                + "/"
                + table
                + "/oracle/plan_"
                + String(k)
                + ".filter.txt"
            ).strip()
            var got = fixture_scan(table).filter(String(dsl)).to_table()
            var mine = encoded_rows(got)
            cases += 1
            rows_compared += len(mine)
            if len(mine) != len(want[1]) or _diff(mine, want[1]) != "":
                failures += (
                    "\n  "
                    + table
                    + " filter "
                    + String(k)
                    + " "
                    + String(dsl)
                    + _diff(mine, want[1])
                )
    print(
        "    rows vs PyIceberg:",
        cases,
        "cases,",
        rows_compared,
        "rows",
    )
    assert_equal(failures, "", "row mismatches vs PyIceberg:" + failures)
    assert_equal(
        cases,
        65,
        (
            "expected 11 tables x 6 filters, less the 1\n"
            "        PyIceberg refuses (is-null on a list)"
        ),
    )


def test_to_table_matches_duckdb_rows() raises:
    """Gate (a), second oracle: DuckDB's iceberg extension, unfiltered."""
    var tables = all_fixture_table_names()
    var cases = 0
    var rows_compared = 0
    var failures = String("")
    for t in range(len(tables)):
        var table = tables[t]
        var path = FIXTURES + "/" + table + "/oracle/rows_duckdb.json"
        if not _file_exists(path):
            continue
        var want = oracle_rows(path)
        var got = fixture_scan(table).to_table()
        var mine = encoded_rows(got)
        cases += 1
        rows_compared += len(mine)
        if len(mine) != len(want[1]) or _diff(mine, want[1]) != "":
            failures += "\n  " + table + _diff(mine, want[1])
    print("    rows vs DuckDB:", cases, "tables,", rows_compared, "rows")
    assert_equal(failures, "", "row mismatches vs DuckDB:" + failures)
    assert_equal(cases, 12, "expected 12 tables with a DuckDB oracle")


def test_nested_rows_match_duckdb_filters() raises:
    """Gate (a), nested: three tables x six filters, against DuckDB 1.5.5.

    DuckDB reads the nested columns and evaluates the predicate itself, so
    this is a second and wholly independent answer — and the only one for
    `is-null` on a list, which PyIceberg 0.11.1 cannot even project
    ("Cannot explicitly project List or Map types").
    """
    var tables = nested_fixture_table_names()
    var cases = 0
    var rows_compared = 0
    var failures = String("")
    for t in range(len(tables)):
        var table = tables[t]
        for k in range(6):
            var path = (
                FIXTURES
                + "/"
                + table
                + "/oracle/rows_duckdb_"
                + String(k)
                + ".json"
            )
            if not _file_exists(path):
                continue
            var want = oracle_rows(path)
            var dsl = read_file(
                FIXTURES
                + "/"
                + table
                + "/oracle/plan_"
                + String(k)
                + ".filter.txt"
            ).strip()
            var got = fixture_scan(table).filter(String(dsl)).to_table()
            var mine = encoded_rows(got)
            cases += 1
            rows_compared += len(mine)
            if len(mine) != len(want[1]) or _diff(mine, want[1]) != "":
                failures += (
                    "\n  "
                    + table
                    + " filter "
                    + String(k)
                    + " "
                    + String(dsl)
                    + _diff(mine, want[1])
                )
    print("    nested rows vs DuckDB:", cases, "cases,", rows_compared, "rows")
    assert_equal(failures, "", "nested row mismatches vs DuckDB:" + failures)
    assert_equal(cases, 18, "expected 3 nested tables x 6 filters")


def test_nested_subfield_projection_matches_pyiceberg() raises:
    """Gate (a), projection: `select(["a.b", "c"])` gives back the column `a`
    holding only `b`, with the same cells PyIceberg produces.

    PyIceberg returns the columns in schema order whatever order they were
    asked in, so the comparison is by name: each oracle column is looked up
    in our result and its cells compared.
    """
    var tables = nested_fixture_table_names()
    var cases = 0
    var failures = String("")
    for t in range(len(tables)):
        var table = tables[t]
        for k in range(8):
            var path = (
                FIXTURES
                + "/"
                + table
                + "/oracle/rows_project_"
                + String(k)
                + ".json"
            )
            if not _file_exists(path):
                continue
            var doc = parse_json(read_file(path))
            var sel = List[String]()
            var si = doc.get(doc.root, "select")
            for j in range(doc.size(si)):
                sel.append(doc.as_string(doc.at(si, j)))
            var want = oracle_rows(path)
            var got = fixture_scan(table).select(sel.copy()).to_table()
            # Same columns, whatever order each side puts them in.
            var mine_names = List[String]()
            for c in range(got.num_columns()):
                mine_names.append(got.name(c))
            _sort_strings(mine_names)
            var want_names = want[0].copy()
            _sort_strings(want_names)
            var same_names = len(mine_names) == len(want_names)
            if same_names:
                for c in range(len(mine_names)):
                    if mine_names[c] != want_names[c]:
                        same_names = False
            if not same_names:
                failures += (
                    "\n  "
                    + table
                    + " projection "
                    + String(k)
                    + ": columns differ"
                )
                cases += 1
                continue
            var mine = _rows_in_oracle_order(got, want[0])
            cases += 1
            if len(mine) != len(want[1]) or _diff(mine, want[1]) != "":
                failures += (
                    "\n  "
                    + table
                    + " projection "
                    + String(k)
                    + _diff(mine, want[1])
                )
    print("    nested sub-field projections vs PyIceberg:", cases, "cases")
    assert_equal(failures, "", "projection mismatches:" + failures)
    assert_equal(cases, 7, "expected 7 sub-field projections")


def _rows_in_oracle_order(
    result: ScanResult, order: List[String]
) raises -> List[String]:
    """`encoded_rows`, with the columns permuted into the oracle's order."""
    var slots = List[Int]()
    for k in range(len(order)):
        var at = -1
        for c in range(result.num_columns()):
            if result.name(c) == order[k]:
                at = c
                break
        slots.append(at)
    var rows = List[String]()
    for r in range(result.num_rows()):
        var line = String("")
        for k in range(len(slots)):
            if k > 0:
                line += "\x01"
            line += oracle_cell(result.value(r, slots[k]))
        rows.append(line^)
    _sort_strings(rows)
    return rows^


def test_nested_batches_export_over_the_c_data_interface() raises:
    """Gate (c): a nested scan batch is exportable as it stands.

    A struct, a list and a map each come out of the scan as a tree in the
    column's own arena; `to_batch` renumbers them into the batch's arena and
    `export_c` walks the children. The format strings are the Arrow ones —
    `+s`, `+l`, `+m` — and a map's child is the two-field `entries` struct.
    """
    var batches = fixture_scan("nested_v2").to_batches()
    assert_true(len(batches) > 0)
    var rows = 0
    for k in range(len(batches)):
        ref b = batches[k]
        assert_equal(b.num_columns(), 8)
        rows += b.num_rows
        for c in range(b.num_columns()):
            var exported = b.export_c(c)
            assert_true(exported.array != 0, "ArrowArray address")
            assert_true(exported.schema != 0, "ArrowSchema address")
        assert_equal(b.type(1).id, AT_STRUCT)
        assert_equal(b.type(2).id, AT_LIST)
        assert_equal(b.type(3).id, AT_MAP)
        assert_equal(len(b.column(3).children), 1)
        assert_equal(len(b.child(b.roots[3], 0).children), 2)
    assert_equal(rows, fixture_scan("nested_v2").to_table().num_rows())


def test_nested_is_null_on_containers() raises:
    """`is-null` binds against a struct, a list and a map; anything else on a
    container is refused, and so is any predicate inside one."""
    var scan = fixture_scan("nested_v2")
    assert_equal(scan.filter('["is-null","tags"]').to_table().num_rows(), 2)
    assert_equal(scan.filter('["is-null","props"]').to_table().num_rows(), 1)
    assert_equal(scan.filter('["is-null","addr"]').to_table().num_rows(), 2)
    assert_equal(scan.filter('["not-null","deep"]').to_table().num_rows(), 7)
    with assert_raises():
        _ = scan.filter('["=","tags","a"]').to_table()
    with assert_raises():
        _ = scan.filter('["=","tags.element","a"]').to_table()
    with assert_raises():
        _ = scan.filter('["=","props.value",1]').to_table()


def test_nested_schema_evolution_inside_a_struct() raises:
    """A field added, a field renamed and an `int` promoted to `long`, all
    inside a struct, resolved by field id against the older file."""
    var schema = fixture_scan("nested_evo_v2").current_schema()
    assert_equal(
        schema.store.type_name(schema.find_by_name("addr.zip").type), "long"
    )
    assert_true(schema.has_name("addr.town"))
    assert_true(schema.has_name("addr.country"))
    assert_false(schema.has_name("addr.city"))

    var rows = fixture_scan("nested_evo_v2").to_table()
    var by_id = Dict[Int64, String]()
    for r in range(rows.num_rows()):
        by_id[rows.value(r, 0).i] = rows.cell(r, 1)
    # Written before the change: `country` is absent from the file, so it
    # reads as null; `town` is the renamed `city`; `zip` was an int32.
    assert_equal(by_id[1], '{"town":"eu","zip":10,"country":null}')
    assert_equal(by_id[3], "null")
    # Written after: a value no int32 could hold.
    assert_equal(by_id[7], '{"town":"apac","zip":7000000000,"country":"sg"}')


def test_nested_partition_source_is_read_and_pruned() raises:
    """`identity(addr.city)` — a partition field whose source is nested."""
    var t = load_fixture_metadata("nested_part_v2")
    var spec = t.spec_by_id(t.default_spec_id)
    assert_equal(len(spec.fields), 1)
    var schema = t.schema()
    assert_equal(schema.name_of(spec.fields[0].source_id), "addr.city")

    # The metrics and partition evaluators still prune on the nested leaf.
    var all_files = len(fixture_scan("nested_part_v2").plan_files())
    var eu = fixture_scan("nested_part_v2").filter('["=","addr.city","eu"]')
    assert_true(len(eu.plan_files()) < all_files)
    assert_equal(eu.to_table().num_rows(), 3)


def test_nested_sub_field_projection_prunes_the_read() raises:
    """Selecting `addr.city` gives the column `addr` with only `city` in it."""
    var rows = (
        fixture_scan("nested_v2")
        .select([String("addr.city"), String("id")])
        .to_table()
    )
    assert_equal(rows.num_columns(), 2)
    assert_equal(rows.name(0), "addr")
    assert_equal(rows.name(1), "id")
    var seen = String("")
    for r in range(rows.num_rows()):
        if rows.value(r, 0).i == 0:
            pass
        seen += rows.cell(r, 0) + ";"
    assert_true('"zip"' not in seen, "zip must not be read: " + seen)
    assert_true('{"city":"eu"}' in seen, seen)

    # The whole column, for comparison.
    var whole = fixture_scan("nested_v2").select([String("addr")]).to_table()
    assert_equal(whole.num_columns(), 1)
    assert_true('"zip"' in whole.cell(0, 0))

    # Metadata columns sit beside a nested one exactly as beside a flat one.
    var meta = (
        fixture_scan("nested_v2")
        .select(
            [
                String("tags"),
                String("addr.zip"),
                String("_file"),
                String("_pos"),
            ]
        )
        .to_table()
    )
    assert_equal(meta.num_columns(), 4)
    assert_equal(meta.name(2), "_file")
    assert_equal(meta.name(3), "_pos")
    assert_equal(meta.num_rows(), 8)
    for r in range(meta.num_rows()):
        assert_true(meta.value(r, 2).s.endswith(".parquet"))
        assert_true(meta.value(r, 3).i >= 0)
        assert_true('"city"' not in meta.cell(r, 1), "city was not asked for")


def test_nested_cells_render_as_json_and_csv() raises:
    """A nested cell is JSON in `to_json`, and the same JSON as a CSV field."""
    var rows = (
        fixture_scan("nested_v2")
        .filter('["=","id",1]')
        .select([String("id"), String("props"), String("matrix")])
        .to_table()
    )
    assert_equal(rows.num_rows(), 1)
    assert_equal(rows.cell(0, 1), '{"keys":["x","y"],"values":[1,2]}')
    assert_equal(rows.cell(0, 2), "[[1,2],[3]]")
    assert_equal(
        rows.to_json(),
        (
            '[{"id":1,"props":{"keys":["x","y"],"values":[1,2]},'
            '"matrix":[[1,2],[3]]}]'
        ),
    )
    var csv = rows.to_csv()
    assert_true('"{""keys"":[""x"",""y""],""values"":[1,2]}"' in csv, csv)


def _file_exists(path: String) -> Bool:
    try:
        with open(path, "r") as f:
            _ = f.read_bytes(1)
        return True
    except:
        return False


def test_position_deletes_remove_rows() raises:
    """Gate (b): the position-delete table, against the generator's report."""
    var doc = parse_json(
        read_file(FIXTURES + "/deletes_v2/oracle_delete_report.json")
    )
    var after = doc.get(doc.root, "rows_after_delete")
    var want = List[Int64]()
    for k in range(doc.size(after)):
        want.append(doc.as_int(doc.at(after, k)))

    var undeleted = fixture_scan("deletes_v2").to_table()
    var ids = List[Int64]()
    for r in range(undeleted.num_rows()):
        ids.append(undeleted.value(r, 0).i)
    _sort_int64(ids)
    assert_equal(len(ids), len(want))
    for k in range(len(want)):
        assert_equal(ids[k], want[k])

    # And the deleted rows really are gone: the data files hold more rows than
    # the scan returns.
    var tasks = fixture_scan("deletes_v2").plan_files()
    var stored: Int64 = 0
    var with_deletes = 0
    for k in range(len(tasks)):
        stored += tasks[k].data_file.record_count
        if len(tasks[k].delete_files) > 0:
            with_deletes += 1
    assert_true(stored > Int64(len(ids)))
    assert_true(with_deletes > 0)


def test_equality_deletes_match_duckdb() raises:
    """Gate (c): equality deletes, including `null` matching `null`.

    PyIceberg 0.11.1 cannot read this table at all, so DuckDB is the only
    oracle — and it is a real one: it returns ids 1, 3 and 4, which is what
    the spec says survives two delete files, one on `id` and one whose single
    `amount` value is NULL.
    """
    var want = oracle_rows(FIXTURES + "/eq_deletes_v2/oracle/rows_duckdb.json")
    var got = fixture_scan("eq_deletes_v2").to_table()
    var mine = encoded_rows(got)
    assert_equal(len(mine), 3)
    assert_equal(_diff(mine, want[1]), "")

    # The delete files are what we think they are.
    var tasks = fixture_scan("eq_deletes_v2").plan_files()
    var eq_files = 0
    var ids_seen = List[Int]()
    for k in range(len(tasks)):
        for j in range(len(tasks[k].delete_files)):
            if not tasks[k].delete_files[j].is_equality_delete():
                continue
            eq_files += 1
            for q in range(len(tasks[k].delete_files[j].equality_ids)):
                ids_seen.append(tasks[k].delete_files[j].equality_ids[q])
    assert_true(eq_files >= 2)
    var has_id = False
    var has_amount = False
    for k in range(len(ids_seen)):
        if ids_seen[k] == 1:
            has_id = True
        if ids_seen[k] == 3:
            has_amount = True
    assert_true(has_id)
    assert_true(has_amount)


def test_deletion_vector_removes_rows() raises:
    """Gate (d): the v3 deletion-vector table, against PyIceberg and DuckDB."""
    var pyi = oracle_rows(FIXTURES + "/dv_v3/oracle/rows_pyiceberg_0.json")
    var duck = oracle_rows(FIXTURES + "/dv_v3/oracle/rows_duckdb.json")
    var got = fixture_scan("dv_v3").to_table()
    var mine = encoded_rows(got)
    assert_equal(len(mine), 4)
    assert_equal(_diff(mine, pyi[1]), "")
    assert_equal(_diff(mine, duck[1]), "")
    # Six rows were written; two vectors removed one each.
    var tasks = fixture_scan("dv_v3").plan_files()
    var stored: Int64 = 0
    for k in range(len(tasks)):
        stored += tasks[k].data_file.record_count
    assert_equal(stored, 6)


def test_schema_evolution_reads() raises:
    """Gate (e): renamed, promoted and added columns."""
    var r = fixture_scan("evolved").to_table()
    assert_equal(r.num_columns(), 5)
    assert_equal(r.name(0), "id")
    assert_equal(r.name(1), "label")  # renamed from `name`
    assert_equal(r.name(2), "cnt")  # promoted int -> long
    assert_equal(r.name(4), "extra")  # added after the first snapshot
    var promoted = False
    var missing_extra = 0
    for row in range(r.num_rows()):
        # 5_000_000_000 does not fit in an int: reading it proves the
        # promotion happened rather than a truncation.
        if r.value(row, 2).i == 5000000000:
            promoted = True
        if not r.value(row, 4).valid:
            missing_extra += 1
    assert_true(promoted)
    # The three rows written before `extra` existed read as null, not as an
    # error and not as a default.
    assert_true(missing_extra >= 3)

    # Projection by the *new* name reaches the same column.
    var one = (
        fixture_scan("evolved")
        .select([String("label"), String("cnt")])
        .filter('["=","label","alpha"]')
        .to_table()
    )
    assert_equal(one.num_columns(), 2)
    assert_equal(one.num_rows(), 1)
    assert_equal(one.value(0, 0).s, "alpha")
    assert_equal(one.value(0, 1).i, 10)


def test_identity_partition_projection() raises:
    """A partition column is readable even though the file has it too."""
    var r = (
        fixture_scan("ident_part")
        .select([String("region"), String("id")])
        .filter('["=","region","apac"]')
        .to_table()
    )
    assert_equal(r.num_columns(), 2)
    assert_true(r.num_rows() > 0)
    for row in range(r.num_rows()):
        assert_equal(r.value(row, 0).s, "apac")


def test_metadata_columns() raises:
    var r = (
        fixture_scan("unpartitioned")
        .select(
            [
                String("id"),
                META_FILE,
                META_POS,
                META_SPEC_ID,
                META_PARTITION,
                META_LAST_UPDATED,
            ]
        )
        .to_table()
    )
    assert_equal(r.num_columns(), 6)
    assert_equal(r.name(1), META_FILE)
    for row in range(r.num_rows()):
        assert_true(r.value(row, 1).s.endswith(".parquet"))
        assert_true(r.value(row, 2).i >= 0)
        assert_equal(r.value(row, 3).i, 0)
        assert_equal(r.value(row, 4).s, "{}")
        assert_true(r.value(row, 5).i > 0)


def test_v3_row_lineage_columns() raises:
    """`_row_id` comes from the data file's `first_row_id` plus the position.

    The dv_v3 fixture assigns row ids on the first post-upgrade snapshot, so
    every surviving row has one and they are distinct.
    """
    var r = (
        fixture_scan("dv_v3")
        .select([String("id"), META_ROW_ID, META_POS])
        .to_table()
    )
    assert_equal(r.num_rows(), 4)
    var seen = List[Int64]()
    for row in range(r.num_rows()):
        assert_true(r.value(row, 1).valid, "every row should have a _row_id")
        var v = r.value(row, 1).i
        for k in range(len(seen)):
            assert_true(seen[k] != v, "_row_id values must be distinct")
        seen.append(v)


def test_scan_limit_and_batches() raises:
    var opts = ScanOptions()
    opts.limit = 2
    var r = fixture_scan("unpartitioned").to_table(opts)
    assert_equal(r.num_rows(), 2)

    var batches = fixture_scan("unpartitioned").to_batches()
    var total = 0
    for k in range(len(batches)):
        total += batches[k].num_rows
        assert_equal(batches[k].num_columns(), 6)
    assert_equal(total, 7)


def test_to_batch_round_trips() raises:
    """The Arrow batch carries the same values the result does."""
    var r = fixture_scan("unpartitioned").to_table()
    var batch = r.to_batch()
    assert_equal(batch.num_rows, r.num_rows())
    assert_equal(batch.num_columns(), r.num_columns())
    var ids = batch.column_i64(0)
    assert_equal(len(ids[0]), r.num_rows())
    for row in range(r.num_rows()):
        assert_equal(ids[0][row], r.value(row, 0).i)
    var regions = batch.column_str(1)
    for row in range(r.num_rows()):
        assert_equal(regions[0][row], r.value(row, 1).s)
    var amounts = batch.column_f64(2)
    for row in range(r.num_rows()):
        assert_equal(amounts[1][row], r.value(row, 2).valid)
    var oks = batch.column_bool(4)
    for row in range(r.num_rows()):
        if r.value(row, 4).valid:
            assert_equal(oks[0][row], r.value(row, 4).i != 0)


def test_lazy_read_matches_eager() raises:
    """Fetching only the footer and the surviving row groups reads the same
    rows as downloading the file."""
    var tables = all_fixture_table_names()
    var opts = ScanOptions()
    opts.lazy = True
    var checked = 0
    for t in range(len(tables)):
        var eager = encoded_rows(fixture_scan(tables[t]).to_table())
        var lazy = encoded_rows(fixture_scan(tables[t]).to_table(opts))
        assert_equal(len(lazy), len(eager), "lazy row count for " + tables[t])
        assert_equal(_diff(lazy, eager), "", "lazy rows for " + tables[t])
        checked += 1
    assert_equal(checked, 12)


def test_name_mapping_parses() raises:
    var m = NameMapping.parse(
        '[{"field-id":1,"names":["id","identifier"]},'
        '{"field-id":2,"names":["data"],"fields":['
        '{"field-id":3,"names":["inner"]}]}]'
    )
    assert_equal(m.id_for("id"), 1)
    assert_equal(m.id_for("identifier"), 1)
    assert_equal(m.id_for("data"), 2)
    assert_equal(m.id_for("data.inner"), 3)
    assert_equal(m.id_for("nope"), -1)
    assert_equal(m.name_for(2), "data")


def test_result_output_formats() raises:
    var r = (
        fixture_scan("unpartitioned")
        .select([String("id"), String("region")])
        .filter('["=","id",1]')
        .to_table()
    )
    assert_equal(r.to_csv(), "id,region\n1,eu\n")
    assert_equal(r.to_json(), '[{"id":1,"region":"eu"}]')


def _sort_int64(mut l: List[Int64]):
    for i in range(1, len(l)):
        var j = i
        while j > 0 and l[j] < l[j - 1]:
            l.swap_elements(j, j - 1)
            j -= 1


# ══ the projection fallbacks ════════════════════════════════════════════════
# Rules 2 and 3 of the spec's column projection — an identity partition value,
# and `schema.name-mapping.default` — cannot be reached through a fixture whose
# data files carry the right field ids, because rule 1 always wins. They are
# reached here by handing `read_data_file` a schema whose ids are deliberately
# *wrong* for the file, which is exactly the situation both rules exist for.
comptime SHIFTED_SCHEMA = String(
    '{"type":"struct","schema-id":0,"fields":['
    '{"id":101,"name":"id","required":true,"type":"long"},'
    '{"id":102,"name":"region","required":true,"type":"string"},'
    '{"id":103,"name":"amount","required":false,"type":"double"},'
    '{"id":104,"name":"missing","required":false,"type":"string",'
    '"initial-default":"filled-in"},'
    '{"id":105,"name":"absent","required":false,"type":"int"}]}'
)
"""The `ident_part` columns under ids no data file has ever heard of."""


def _one_ident_task() raises -> FileScanTask:
    var tasks = (
        fixture_scan("ident_part").filter('["=","region","apac"]').plan_files()
    )
    assert_true(len(tasks) > 0)
    return tasks[0].copy()


def test_projection_falls_back_to_name_mapping() raises:
    """Rule 3: a file whose ids do not match is read through the name mapping.
    """
    var schema = Schema.parse(SHIFTED_SCHEMA)
    var mapping = NameMapping.parse(
        '[{"field-id":101,"names":["id"]},'
        '{"field-id":102,"names":["region"]},'
        '{"field-id":103,"names":["amount"]}]'
    )
    var task = _one_ident_task()
    var rows = read_data_file_table(
        fixture_io(),
        task.data_file,
        List[DataFile](),
        task.data_sequence_number,
        PartitionSpec.unpartitioned(0),
        schema,
        [101, 102, 103, 104, 105],
        List[String](),
        mapping,
        String('["true"]'),
        True,
        ScanOptions(),
    )
    assert_true(rows.num_rows() > 0)
    assert_equal(rows.num_columns(), 5)
    for r in range(rows.num_rows()):
        # 101/102/103 came through the mapping and really hold values.
        assert_true(rows.value(r, 0).valid)
        assert_equal(rows.value(r, 1).s, "apac")
        # Rule 4: a column the file lacks, with an `initial-default`.
        assert_equal(rows.value(r, 3).s, "filled-in")
        # Rule 5: a column the file lacks, with no default at all.
        assert_false(rows.value(r, 4).valid)


def test_projection_falls_back_to_partition_value() raises:
    """Rule 2: an identity partition value stands in for a missing column.

    This is the metadata-only Hive migration case — the data file never had
    the partition column in it, and the manifest's partition tuple is the only
    place the value exists.
    """
    var schema = Schema.parse(SHIFTED_SCHEMA)
    var task = _one_ident_task()
    # `region` at id 102, identity-partitioned, with no name mapping: the only
    # way to resolve it is the partition tuple.
    var spec = PartitionSpec(
        0,
        [
            PartitionField.single(
                102, 1000, String("region"), Transform.identity()
            )
        ],
    )
    var rows = read_data_file_table(
        fixture_io(),
        task.data_file,
        List[DataFile](),
        task.data_sequence_number,
        spec,
        schema,
        [102, 101],
        List[String](),
        NameMapping(),
        String('["true"]'),
        True,
        ScanOptions(),
    )
    assert_true(rows.num_rows() > 0)
    for r in range(rows.num_rows()):
        assert_equal(rows.value(r, 0).s, "apac", "from the partition tuple")
        # 101 has neither a matching id, a mapping, nor a default: null.
        assert_false(rows.value(r, 1).valid)


# ── the write path ──────────────────────────────────────────────────────────
#
# Everything below writes into build/write-tests/<case>/ and reads it back
# through this library. The *external* gate — PyIceberg 0.11.1 and DuckDB
# 1.5.5 reading the same tables, and PyIceberg appending to them — lives in
# tools/verify_written.py, which `pixi run verify-writes` runs; it needs a
# PyIceberg venv, which the unit suite deliberately does not.
comptime WRITE_ROOT = String("build/write-tests")

comptime WRITE_SCHEMA = String(
    '{"schema-id":0,"type":"struct","fields":['
    '{"id":1,"name":"id","required":true,"type":"long"},'
    '{"id":2,"name":"region","required":true,"type":"string"},'
    '{"id":3,"name":"amount","required":false,"type":"double"},'
    '{"id":4,"name":"ts","required":false,"type":"timestamp"},'
    '{"id":5,"name":"ok","required":false,"type":"boolean"}]}'
)

comptime WRITE_DAY: Int64 = 19723
comptime WRITE_MICROS_PER_DAY: Int64 = 86400000000


def write_region(i: Int) raises -> String:
    var names = String("eu,us,apac,latam,emea").split(",")
    return String(names[i % 5])


def write_batch(schema: Schema, start: Int, n: Int) raises -> RecordBatch:
    var ids = ColumnBuilder.of(schema, 1)
    var region = ColumnBuilder.of(schema, 2)
    var amount = ColumnBuilder.of(schema, 3)
    var ts = ColumnBuilder.of(schema, 4)
    var ok = ColumnBuilder.of(schema, 5)
    for k in range(n):
        var i = start + k
        ids.add(Datum.long_(Int64(i)))
        region.add(Datum.string_(write_region(i)))
        if i % 4 == 0:
            amount.add_null()
        else:
            amount.add(Datum.double_(Float64(i) * 1.5))
        ts.add(
            Datum.integral(
                ts.kind,
                (WRITE_DAY + Int64(i % 3)) * WRITE_MICROS_PER_DAY
                + Int64(i) * 1000,
            )
        )
        if i % 5 == 0:
            ok.add_null()
        else:
            ok.add(Datum.bool_(i % 2 == 0))
    return batch_of([ids^, region^, amount^, ts^, ok^])


comptime SQLITE_BACKEND = String("sqlite")
comptime POSTGRES_BACKEND = String("postgres")


def postgres_test_dsn() -> String:
    """The throwaway PostgreSQL server `tests/run_tests.sh` started, if any."""
    return getenv("POSTGRES_TEST_DSN", "")


def sql_catalog_backends() raises -> List[String]:
    """Which databases the SQL-catalog tests run against this time.

    Always sqlite, which needs nothing. PostgreSQL as well when
    `$POSTGRES_TEST_DSN` names a server — `tests/run_tests.sh` starts one from
    the conda `postgresql` package and exports it. When it does not, the
    PostgreSQL half prints why it is being skipped rather than passing
    silently.

    Returns:
        The backend names to loop the test body over.
    """
    var out: List[String] = [SQLITE_BACKEND]
    if postgres_test_dsn() != "":
        out.append(POSTGRES_BACKEND)
    else:
        print(
            "        (postgres: $POSTGRES_TEST_DSN is unset, so only the"
            " sqlite half of this test ran)"
        )
    return out^


def fresh_sql_catalog(
    scenario: String, backend: String = SQLITE_BACKEND
) raises -> SqlCatalog:
    """A SQL catalog of this test's own: a fresh database and warehouse.

    On sqlite that is a file nobody else has touched. On PostgreSQL the
    server is shared — one throwaway cluster per test run — so the two
    catalog tables are dropped first instead, which is what makes each test
    independent of the ones before it.

    Args:
        scenario: A name unique to the calling test.
        backend: `"sqlite"` or `"postgres"`.

    Returns:
        The catalog, with both tables freshly created and empty.
    """
    var root = WRITE_ROOT + "/sql-" + backend + "-" + scenario
    var io = FileIO.local()
    try:
        var existing = io.list(root)
        for k in range(len(existing)):
            io.delete(existing[k])
    except:
        pass
    makedirs(root, exist_ok=True)

    if backend == POSTGRES_BACKEND:
        var dsn = postgres_test_dsn()
        var driver = SqlDriver(dsn)
        _ = driver.execute("DROP TABLE IF EXISTS iceberg_tables")
        _ = driver.execute("DROP TABLE IF EXISTS iceberg_namespace_properties")
        return SqlCatalog.local("default", dsn, root + "/warehouse")

    var db_path = root + "/catalog.db"
    try:
        io.delete(db_path)
    except:
        pass
    return SqlCatalog.local(
        "default", "sqlite:///" + db_path, root + "/warehouse"
    )


def test_sqlite_path_from_uri() raises:
    assert_equal(
        sqlite_path_from_uri("sqlite:///rel/catalog.db"), "rel/catalog.db"
    )
    assert_equal(
        sqlite_path_from_uri("sqlite:////abs/catalog.db"), "/abs/catalog.db"
    )
    assert_equal(sqlite_path_from_uri(":memory:"), ":memory:")
    assert_equal(
        sqlite_path_from_uri("/already/a/path.db"), "/already/a/path.db"
    )


def test_sql_driver_recognises_a_postgres_uri() raises:
    assert_true(is_postgres_uri("postgresql://user@host/db"))
    assert_true(is_postgres_uri("postgres://user@host/db"))
    assert_false(is_postgres_uri("sqlite:///catalog.db"))
    assert_false(is_postgres_uri("/already/a/path.db"))
    assert_false(is_postgres_uri(":memory:"))


def test_sql_driver_rewrites_placeholders_for_postgres() raises:
    """`?` becomes `$n`, except inside a single-quoted literal — which is
    what `LIKE ? ESCAPE '!'` needs, and what a literal holding a question
    mark would need."""
    assert_equal(
        _placeholders(
            "SELECT 1 FROM iceberg_tables WHERE catalog_name=? AND"
            " (table_namespace=? OR table_namespace LIKE ? ESCAPE '!')"
            " LIMIT 1"
        ),
        (
            "SELECT 1 FROM iceberg_tables WHERE catalog_name=$1 AND"
            " (table_namespace=$2 OR table_namespace LIKE $3 ESCAPE '!')"
            " LIMIT 1"
        ),
    )
    assert_equal(
        _placeholders("INSERT INTO t VALUES (?,?,?,?,NULL)"),
        "INSERT INTO t VALUES ($1,$2,$3,$4,NULL)",
    )
    # A `?` inside a literal is data, not a placeholder.
    assert_equal(
        _placeholders("SELECT ? WHERE x = 'a?b' AND y = ?"),
        "SELECT $1 WHERE x = 'a?b' AND y = $2",
    )
    # `''` is an escaped quote: the scan stays inside the literal.
    assert_equal(_placeholders("SELECT 'it''s ?' , ?"), "SELECT 'it''s ?' , $1")
    assert_equal(_placeholders("SELECT 1"), "SELECT 1")


def _sql_catalog_namespaces_and_properties_on(backend: String) raises:
    var cat = fresh_sql_catalog("namespaces", backend)
    assert_false(cat.namespace_exists("db"))
    cat.create_namespace("db")
    assert_true(cat.namespace_exists("db"))
    with assert_raises():
        cat.create_namespace("db")

    cat.create_namespace("db.sub", {"owner": "marius"})
    assert_true(cat.namespace_exists("db.sub"))
    # "db.sub" must not be confused with a namespace merely prefixed by "db",
    # e.g. "db_other" — the point of escaping "_" in the LIKE pattern.
    cat.create_namespace("db_other")
    assert_false(cat.namespace_exists("db.sub.nope"))

    var top = cat.list_namespaces()
    _sort_strings(top)
    assert_equal(len(top), 2, "db and db_other at the top level")
    assert_equal(top[0], "db")
    assert_equal(top[1], "db_other")

    var children = cat.list_namespaces("db")
    assert_equal(len(children), 1)
    assert_equal(children[0], "db.sub")

    var props = cat.load_namespace_properties("db.sub")
    assert_equal(props["owner"], "marius")

    var summary = cat.update_namespace_properties(
        "db.sub", List[String](), {"owner": "someone-else", "team": "lake"}
    )
    assert_equal(len(summary.updated), 2)
    props = cat.load_namespace_properties("db.sub")
    assert_equal(props["owner"], "someone-else")
    assert_equal(props["team"], "lake")

    var removed_summary = cat.update_namespace_properties(
        "db.sub", ["team", "nonexistent"]
    )
    assert_equal(len(removed_summary.removed), 1)
    assert_equal(len(removed_summary.missing), 1)
    assert_false("team" in cat.load_namespace_properties("db.sub"))

    # A namespace with a table or a child namespace is not empty, as in Java's
    # `JdbcCatalog` and PyIceberg's `SqlCatalog`. "db_other" is no child of
    # "db", and a refused drop leaves the namespace's own rows alone.
    with assert_raises(contains="1 child namespaces exist"):
        cat.drop_namespace("db")
    assert_true("exists" in cat.load_namespace_properties("db"))
    var schema = Schema.parse(WRITE_SCHEMA)
    _ = cat.create_table("db.sub", "t", schema)
    with assert_raises(contains="1 child namespaces exist"):
        cat.drop_namespace("db")
    with assert_raises(contains="1 tables exist"):
        cat.drop_namespace("db.sub")
    cat.drop_table("db.sub", "t")
    cat.drop_namespace("db.sub")
    _ = cat.create_table("db", "t", schema)
    with assert_raises(contains="1 tables exist"):
        cat.drop_namespace("db")
    cat.drop_table("db", "t")
    cat.drop_namespace("db")
    assert_false(cat.namespace_exists("db"))


def test_sql_catalog_namespaces_and_properties() raises:
    for backend in sql_catalog_backends():
        _sql_catalog_namespaces_and_properties_on(backend)


def _sql_catalog_tables_crud_on(backend: String) raises:
    var cat = fresh_sql_catalog("tables", backend)
    cat.create_namespace("db")
    var schema = Schema.parse(WRITE_SCHEMA)
    assert_false(cat.table_exists("db", "orders"))

    var created = cat.create_table("db", "orders", schema)
    assert_equal(created.metadata.format_version, 2)
    assert_false(created.metadata.has_current_snapshot)
    assert_true(cat.table_exists("db", "orders"))

    with assert_raises():
        _ = cat.create_table("db", "orders", schema)
    with assert_raises():
        _ = cat.create_table("nonexistent-ns", "t", schema)

    var names = cat.list_tables("db")
    assert_equal(len(names), 1)
    assert_equal(names[0], "orders")

    var loaded = cat.load_table("db", "orders")
    assert_equal(loaded.metadata.table_uuid, created.metadata.table_uuid)

    var renamed = cat.rename_table("db", "orders", "db", "orders2")
    assert_equal(renamed.metadata.table_uuid, created.metadata.table_uuid)
    assert_false(cat.table_exists("db", "orders"))
    assert_true(cat.table_exists("db", "orders2"))
    with assert_raises():
        _ = cat.rename_table("db", "nonexistent", "db", "orders3")

    cat.drop_table("db", "orders2")
    assert_false(cat.table_exists("db", "orders2"))
    with assert_raises():
        cat.drop_table("db", "orders2")


def test_sql_catalog_tables_crud() raises:
    for backend in sql_catalog_backends():
        _sql_catalog_tables_crud_on(backend)


def _sql_catalog_append_delete_overwrite_on(backend: String) raises:
    var cat = fresh_sql_catalog("commit", backend)
    cat.create_namespace("db")
    var schema = Schema.parse(WRITE_SCHEMA)
    _ = cat.create_table(
        "db",
        "t",
        schema,
        PartitionSpec.unpartitioned(),
        Dict[String, String](),
        3,
    )

    var batches = List[RecordBatch]()
    batches.append(write_batch(schema, 0, 12))
    var after_append = cat.append("db", "t", batches)
    assert_equal(len(after_append.metadata.snapshots), 1)
    assert_equal(cat.load_table("db", "t").scan().to_table().num_rows(), 12)

    var after_delete = cat.delete_where(
        "db", "t", String('["=","region","eu"]'), MODE_MERGE_ON_READ
    )
    assert_equal(after_delete.metadata.current_snapshot().operation(), "delete")
    var back = cat.load_table("db", "t")
    assert_equal(back.scan().to_table().num_rows(), 9)
    var deletes = delete_files_of(back)
    assert_equal(len(deletes), 1)
    assert_true(deletes[0].is_deletion_vector())

    var fresh = List[RecordBatch]()
    fresh.append(write_batch(schema, 50, 2))
    var after_overwrite = cat.overwrite("db", "t", fresh)
    assert_equal(
        after_overwrite.metadata.current_snapshot().operation(), "overwrite"
    )
    var final = cat.load_table("db", "t")
    assert_equal(final.scan().to_table().num_rows(), 2)
    assert_equal(len(delete_files_of(final)), 0)


def test_sql_catalog_append_delete_overwrite() raises:
    for backend in sql_catalog_backends():
        _sql_catalog_append_delete_overwrite_on(backend)


def _sql_catalog_dynamic_partition_overwrite_on(backend: String) raises:
    var cat = fresh_sql_catalog("dynamic", backend)
    cat.create_namespace("db")
    var schema = Schema.parse(WRITE_SCHEMA)
    var spec = PartitionSpec(
        0,
        [
            PartitionField.single(
                2, 1000, String("region"), parse_transform("identity")
            )
        ],
    )
    _ = cat.create_table("db", "t", schema, spec)
    var first = List[RecordBatch]()
    first.append(write_batch(schema, 0, 10))
    _ = cat.append("db", "t", first)
    assert_equal(cat.load_table("db", "t").scan().to_table().num_rows(), 10)

    # id 0 -> region "eu" (i % 5 == 0) and nothing else, so only the "eu"
    # partition is touched.
    var only_eu = List[RecordBatch]()
    only_eu.append(write_batch(schema, 0, 1))
    var after = cat.dynamic_partition_overwrite("db", "t", only_eu)
    assert_equal(after.metadata.current_snapshot().operation(), "overwrite")
    # The other four partitions' eight original rows survive untouched; "eu"'s
    # original two rows are replaced by the one new row: 8 + 1 = 9.
    assert_equal(cat.load_table("db", "t").scan().to_table().num_rows(), 9)


def test_sql_catalog_dynamic_partition_overwrite() raises:
    for backend in sql_catalog_backends():
        _sql_catalog_dynamic_partition_overwrite_on(backend)


def _sql_catalog_guarded_commit_rejects_a_stale_pointer_on(
    backend: String,
) raises:
    """The atomic swap PyIceberg's `SqlCatalog` performs: an `UPDATE ... WHERE
    metadata_location = <the value this attempt read>` that a concurrent
    writer's completed commit makes affect zero rows.

    This simulates exactly that race — one writer reads the table, a second
    (this test, standing in for it) commits first and moves the pointer, then
    the first writer's guarded swap is attempted against the now-stale
    location it originally read. It must fail without touching the row a
    successful commit just wrote.
    """
    var cat = fresh_sql_catalog("conflict", backend)
    cat.create_namespace("db")
    var schema = Schema.parse(WRITE_SCHEMA)
    _ = cat.create_table("db", "t", schema)
    var stale = cat.load_table("db", "t")  # metadata_location == v0

    var batches = List[RecordBatch]()
    batches.append(write_batch(schema, 0, 6))
    var after = cat.append("db", "t", batches)  # v0 -> v1, the real commit

    # The stale reader's swap must be refused: v0 no longer matches the row.
    var swapped = cat._guarded_swap(
        "db", "t", stale.metadata_location, "bogus-location-must-not-land"
    )
    assert_false(swapped, "a guarded swap against a stale pointer must fail")

    # And the real commit's pointer must be exactly what it was, untouched.
    var still = cat.load_table("db", "t")
    assert_equal(still.metadata_location, after.metadata_location)
    assert_equal(still.scan().to_table().num_rows(), 6)


def test_sql_catalog_guarded_commit_rejects_a_stale_pointer() raises:
    for backend in sql_catalog_backends():
        _sql_catalog_guarded_commit_rejects_a_stale_pointer_on(backend)


def _sql_catalog_retries_past_its_own_stale_read_on(backend: String) raises:
    """`commit_append` reloads and retries on a lost race rather than
    surfacing it — the same shape as the REST catalog's 409 handling, just
    against the guarded `UPDATE` instead of a status code."""
    var cat = fresh_sql_catalog("retry", backend)
    cat.create_namespace("db")
    var schema = Schema.parse(WRITE_SCHEMA)
    _ = cat.create_table("db", "t", schema)

    var b1 = List[RecordBatch]()
    b1.append(write_batch(schema, 0, 3))
    _ = cat.append("db", "t", b1)
    var b2 = List[RecordBatch]()
    b2.append(write_batch(schema, 3, 3))
    _ = cat.append("db", "t", b2)

    var final = cat.load_table("db", "t")
    assert_equal(len(final.metadata.snapshots), 2)
    assert_equal(final.scan().to_table().num_rows(), 6)


def test_sql_catalog_retries_past_its_own_stale_read() raises:
    for backend in sql_catalog_backends():
        _sql_catalog_retries_past_its_own_stale_read_on(backend)


def _sql_catalog_reports_a_duplicate_key_on(backend: String) raises:
    """A second row for the same primary key must be recognisable as a
    duplicate, not merely as "something failed".

    `create_table` guards with `table_exists` first, so this path is only
    reached when two writers race — and it is the one place where the two
    engines report differently: PostgreSQL raises SQLSTATE `23505`, SQLite
    says `UNIQUE constraint failed`. `is_unique_violation` is what makes both
    of those "the table already exists" rather than an unexplained error, so
    it is checked directly against a real duplicate on both.
    """
    var cat = fresh_sql_catalog("dupkey", backend)
    cat.create_namespace("db")
    var schema = Schema.parse(WRITE_SCHEMA)
    _ = cat.create_table("db", "orders", schema)

    var args: List[String] = ["default", "db", "orders", "somewhere-else"]
    var raised = False
    try:
        _ = cat.driver.execute(
            (
                "INSERT INTO iceberg_tables (catalog_name, table_namespace,"
                " table_name, metadata_location, previous_metadata_location)"
                " VALUES (?,?,?,?,NULL)"
            ),
            args,
        )
    except e:
        raised = True
        assert_true(
            is_unique_violation(e),
            "a duplicate primary key must be recognised as one, got: "
            + String(e),
        )
    assert_true(raised, "the duplicate INSERT must be refused")

    # An error that is *not* a duplicate must not be mistaken for one.
    var none_args = List[String]()
    try:
        _ = cat.driver.execute(
            "SELECT no_such_column FROM iceberg_tables", none_args
        )
        assert_true(False, "selecting a column that does not exist must fail")
    except other:
        assert_false(
            is_unique_violation(other),
            "an unrelated error must not read as a duplicate key",
        )

    # The connection is still usable afterwards — on PostgreSQL a failed
    # statement outside a block leaves the session perfectly fine, and that is
    # what the catalog relies on when it retries.
    assert_true(cat.table_exists("db", "orders"))


def test_sql_catalog_reports_a_duplicate_key() raises:
    for backend in sql_catalog_backends():
        _sql_catalog_reports_a_duplicate_key_on(backend)


comptime VIEW_LOCATION = String("s3://elsewhere/metadata/00000-v.metadata.json")


def _add_view_row(mut cat: SqlCatalog, namespace: String, name: String) raises:
    """A view's row, as Java's `JdbcCatalog` and newer PyIceberg write it."""
    _ = cat.driver.execute(
        (
            "INSERT INTO iceberg_tables (catalog_name, table_namespace,"
            " table_name, metadata_location, previous_metadata_location,"
            " iceberg_type) VALUES (?,?,?,?,NULL,'VIEW')"
        ),
        [cat.name, namespace, name, VIEW_LOCATION],
    )


def _assert_view_untouched(
    cat: SqlCatalog, namespace: String, name: String, what: String
) raises:
    var rows = cat.driver.query(
        (
            "SELECT metadata_location, iceberg_type FROM iceberg_tables WHERE"
            " catalog_name=? AND table_namespace=? AND table_name=?"
        ),
        [cat.name, namespace, name],
    )
    assert_equal(len(rows), 1, what + " must leave the view's row")
    assert_equal(rows[0][0].value(), VIEW_LOCATION, what)
    assert_equal(rows[0][1].value(), "VIEW", what)


def _sql_catalog_leaves_views_alone_on(backend: String) raises:
    """Views share `iceberg_tables` with tables once another program has added
    the `iceberg_type` column (Java's V1 schema). No table operation may see
    one, and none may change one."""
    var cat = fresh_sql_catalog("views", backend)
    var schema = Schema.parse(WRITE_SCHEMA)
    cat.create_namespace("db")
    _ = cat.create_table("db", "old", schema)
    # Another program migrates the catalog while `cat` has it open.
    _ = cat.driver.execute(
        "ALTER TABLE iceberg_tables ADD COLUMN iceberg_type VARCHAR(5)"
    )
    var made = cat.create_table("db", "new", schema)
    _ = cat.driver.execute(
        "UPDATE iceberg_tables SET iceberg_type='TABLE' WHERE table_name='new'"
    )
    _add_view_row(cat, "db", "v")

    # NULL (`old`) and 'TABLE' (`new`) are tables; 'VIEW' is not.
    var names = cat.list_tables("db")
    _sort_strings(names)
    assert_equal(len(names), 2, "a view is not listed as a table")
    assert_equal(names[0], "new")
    assert_equal(names[1], "old")

    with assert_raises(contains="table does not exist: db.v"):
        _ = cat.load_table("db", "v")
    assert_false(cat.table_exists("db", "v"))

    with assert_raises(contains="table does not exist: db.v"):
        cat.drop_table("db", "v")
    _assert_view_untouched(cat, "db", "v", "drop_table")

    with assert_raises(contains="table does not exist: db.v"):
        _ = cat.rename_table("db", "v", "db", "w")
    _assert_view_untouched(cat, "db", "v", "rename_table from a view")

    with assert_raises(contains="view with the same name already exists: db.v"):
        _ = cat.create_table("db", "v", schema)
    _assert_view_untouched(cat, "db", "v", "create_table")
    assert_false(
        cat.io.exists(cat.table_location("db", "v") + "/metadata"),
        "a refused create writes nothing",
    )

    with assert_raises(contains="view with the same name already exists: db.v"):
        _ = cat.rename_table("db", "new", "db", "v")
    _assert_view_untouched(cat, "db", "v", "rename_table onto a view")
    assert_true(cat.table_exists("db", "new"))
    # Onto a table it is still the old error.
    with assert_raises(contains="table already exists: db.old"):
        _ = cat.rename_table("db", "new", "db", "old")

    # The swap itself, given the view's own location.
    assert_false(cat._guarded_swap("db", "v", VIEW_LOCATION, "elsewhere"))
    _assert_view_untouched(cat, "db", "v", "a commit")

    # Tables of both kinds still take commits, renames and drops.
    var batches = List[RecordBatch]()
    batches.append(write_batch(schema, 0, 2))
    for name in names:
        var after = cat.append("db", name, batches)
        assert_equal(after.scan().to_table().num_rows(), 2, name)
    var moved = cat.rename_table("db", "new", "db", "newer")
    assert_equal(moved.metadata.table_uuid, made.metadata.table_uuid)
    cat.drop_table("db", "newer")
    cat.drop_table("db", "old")
    assert_equal(len(cat.list_tables("db")), 0)

    # Only the view is left, and it holds the namespace open.
    with assert_raises(contains="is not empty: 1 views exist"):
        cat.drop_namespace("db")
    assert_true(cat.namespace_exists("db"))
    assert_equal(cat.load_namespace_properties("db")["exists"], "true")
    _assert_view_untouched(cat, "db", "v", "drop_namespace")

    # The same name in another namespace is free.
    cat.create_namespace("other")
    _ = cat.create_table("other", "v", schema)
    assert_true(cat.table_exists("other", "v"))
    cat.drop_table("other", "v")
    cat.drop_namespace("other")


def test_sql_catalog_leaves_views_alone() raises:
    for backend in sql_catalog_backends():
        _sql_catalog_leaves_views_alone_on(backend)


def _sql_catalog_never_alters_the_schema_on(backend: String) raises:
    """A catalog without `iceberg_type` works, and does not gain it."""
    var cat = fresh_sql_catalog("v0-schema", backend)
    cat.create_namespace("db")
    _ = cat.create_table("db", "t", Schema.parse(WRITE_SCHEMA))
    _ = cat.rename_table("db", "t", "db", "u")
    assert_equal(len(cat.list_tables("db")), 1)
    cat.drop_table("db", "u")
    cat.drop_namespace("db")
    with assert_raises(contains="iceberg_type"):
        _ = cat.driver.query("SELECT iceberg_type FROM iceberg_tables")


def test_sql_catalog_never_alters_the_schema() raises:
    for backend in sql_catalog_backends():
        _sql_catalog_never_alters_the_schema_on(backend)


def fresh_catalog(scenario: String) raises -> FilesystemCatalog:
    """A warehouse of this test's own, emptied first."""
    var root = WRITE_ROOT + "/" + scenario
    var io = FileIO.local()
    try:
        var existing = io.list(root)
        for k in range(len(existing)):
            io.delete(existing[k])
    except:
        pass
    makedirs(root, exist_ok=True)
    return FilesystemCatalog.local(root)


def build_written_table(
    scenario: String, shape: String, format_version: Int, appends: Int = 3
) raises -> Table:
    var catalog = fresh_catalog(scenario)
    var schema = Schema.parse(WRITE_SCHEMA)
    var spec = PartitionSpec.unpartitioned()
    if shape == "ident":
        spec = PartitionSpec(
            0,
            [
                PartitionField.single(
                    2, 1000, String("region"), parse_transform("identity")
                )
            ],
        )
    elif shape == "bucket":
        spec = PartitionSpec(
            0,
            [
                PartitionField.single(
                    1, 1000, String("id_bucket"), parse_transform("bucket[4]")
                )
            ],
        )
    elif shape == "day":
        spec = PartitionSpec(
            0,
            [
                PartitionField.single(
                    4, 1000, String("ts_day"), parse_transform("day")
                )
            ],
        )
    var table = catalog.create_table(
        String("db"),
        String("t"),
        schema,
        spec,
        Dict[String, String](),
        format_version,
    )
    for b in range(appends):
        var batches = List[RecordBatch]()
        batches.append(write_batch(schema, b * 6, 6))
        var tx = table.new_append()
        tx.add_batches(batches)
        _ = tx.commit()
        table.refresh()
    return table^


comptime NESTED_WRITE_SCHEMA = String(
    '{"schema-id":0,"type":"struct","fields":['
    '{"id":1,"name":"id","required":true,"type":"long"},'
    '{"id":2,"name":"addr","required":false,"type":{"type":"struct","fields":['
    '{"id":10,"name":"city","required":false,"type":"string"},'
    '{"id":11,"name":"zip","required":false,"type":"int"}]}},'
    '{"id":3,"name":"tags","required":false,"type":'
    '{"type":"list","element-id":20,"element":"string",'
    '"element-required":false}},'
    '{"id":4,"name":"props","required":false,"type":'
    '{"type":"map","key-id":30,"key":"string","value-id":31,"value":"long",'
    '"value-required":false}}]}'
)


def nested_write_batch(
    schema: Schema, start: Int, n: Int
) raises -> RecordBatch:
    """`n` rows from `start`, with a null struct, an empty list and a null map
    scattered through them so the containers are never all alike."""
    var ids = ColumnBuilder.of(schema, 1)
    var addr = NestedBuilder.of(schema, 2)
    var tags = NestedBuilder.of(schema, 3)
    var props = NestedBuilder.of(schema, 4)
    for k in range(n):
        var i = start + k
        ids.add(Datum.long_(Int64(i)))
        if i % 5 == 3:
            addr.add_null()
        else:
            addr.add(
                '{"city":"'
                + write_region(i)
                + '","zip":'
                + String(i * 10)
                + "}"
            )
        if i % 4 == 0:
            tags.add("[]")
        elif i % 4 == 1:
            tags.add_null()
        else:
            tags.add('["t' + String(i) + '","u"]')
        if i % 3 == 0:
            props.add_null()
        else:
            props.add('{"keys":["k"],"values":[' + String(i) + "]}")
    return batch_of_columns(
        [ids.build_tree(), addr.build(), tags.build(), props.build()]
    )


def nested_written_table(
    scenario: String, format_version: Int, shape: String = String("")
) raises -> Table:
    """A table with a struct, a list and a map, three appends of six rows."""
    var catalog = fresh_catalog(scenario)
    var schema = Schema.parse(NESTED_WRITE_SCHEMA)
    var spec = PartitionSpec.unpartitioned()
    if shape == "ident":
        # `identity(addr.city)` — the spec lets a partition source be nested.
        spec = PartitionSpec(
            0,
            [
                PartitionField.single(
                    10, 1000, String("city"), parse_transform("identity")
                )
            ],
        )
    elif shape == "bucket":
        spec = PartitionSpec(
            0,
            [
                PartitionField.single(
                    11,
                    1000,
                    String("zip_bucket"),
                    parse_transform("bucket[4]"),
                )
            ],
        )
    var table = catalog.create_table(
        String("db"),
        String("t"),
        schema,
        spec,
        Dict[String, String](),
        format_version,
    )
    for b in range(3):
        var batches = List[RecordBatch]()
        batches.append(nested_write_batch(schema, b * 6, 6))
        var tx = table.new_append()
        tx.add_batches(batches)
        _ = tx.commit()
        table.refresh()
    return table^


def nested_cells(table: Table) raises -> Dict[Int64, String]:
    """`{id: the row's other columns, as JSON}` — the shape a cell prints."""
    var rows = table.scan().to_table()
    var out = Dict[Int64, String]()
    for r in range(rows.num_rows()):
        var line = String("")
        for c in range(1, rows.num_columns()):
            if c > 1:
                line += "|"
            line += rows.cell(r, c)
        out[rows.value(r, 0).i] = line^
    return out^


def test_nested_append_round_trips_through_our_own_reader() raises:
    """Written by this library, read back by it: 18 rows of struct, list and
    map, with the null and the empty containers still distinct."""
    var table = nested_written_table(String("nest_append"), 2)
    var cells = nested_cells(table)
    assert_equal(len(cells), 18)
    assert_equal(
        cells[0],
        '{"city":"eu","zip":0}|[]|null',
    )
    assert_equal(
        cells[1],
        '{"city":"us","zip":10}|null|{"keys":["k"],"values":[1]}',
    )
    # id 3: a null struct beside a present list and a null map.
    assert_equal(cells[3], 'null|["t3","u"]|null')
    # The manifest carries metrics for every nested *leaf*, by its own id.
    var tasks = table.scan().plan_files()
    assert_true(len(tasks) > 0)
    ref df = tasks[0].data_file
    var ids = List[Int]()
    for k in range(len(df.metrics)):
        ids.append(df.metrics[k].field_id)
    for want in [1, 10, 11, 20, 30, 31]:
        assert_true(
            _contains_int(ids, want),
            "metrics for leaf " + String(want),
        )
    for absent in [2, 3, 4]:
        assert_false(
            _contains_int(ids, absent),
            "a container is not a leaf: " + String(absent),
        )


def _contains_int(l: List[Int], v: Int) -> Bool:
    for k in range(len(l)):
        if l[k] == v:
            return True
    return False


def test_nested_merge_on_read_delete() raises:
    """A v3 deletion vector over a table with nested columns: the surviving
    rows keep their structs, lists and maps intact."""
    var table = nested_written_table(String("nest_mor"), 3)
    var before = nested_cells(table)
    # v3 row lineage: three appends of six rows, so `next-row-id` is 18 and a
    # merge-on-read delete moves no row.
    assert_equal(table.metadata.next_row_id, 18)
    var removed = table.delete_where(
        String('["=","addr.city","eu"]'), MODE_MERGE_ON_READ
    )
    assert_equal(removed, 4)
    table.refresh()
    assert_equal(table.metadata.next_row_id, 18)
    var deletes = delete_files_of(table)
    assert_true(len(deletes) > 0)
    assert_true(deletes[0].is_deletion_vector())
    var after = nested_cells(table)
    assert_equal(len(after), 14)
    for entry in after.items():
        assert_equal(entry.value, before[entry.key], "row " + String(entry.key))
    for gone in [Int64(0), Int64(5), Int64(10), Int64(15)]:
        assert_false(gone in after, "id " + String(gone) + " is deleted")


def test_nested_copy_on_write_delete_rewrites_nested_files() raises:
    """A copy-on-write delete rewrites the data files, which means the writer
    has to put the struct, list and map back together."""
    var table = nested_written_table(String("nest_cow"), 2)
    var before = nested_cells(table)
    var removed = table.delete_where(String('["=","addr.city","eu"]'))
    assert_equal(removed, 4)
    table.refresh()
    assert_equal(len(delete_files_of(table)), 0, "copy-on-write leaves none")
    var after = nested_cells(table)
    assert_equal(len(after), 14)
    for entry in after.items():
        assert_equal(entry.value, before[entry.key], "row " + String(entry.key))


def test_nested_overwrite_and_partition_by_a_struct_leaf() raises:
    """`identity(addr.city)` partitions by a nested leaf, and an overwrite
    replaces the table with fresh nested rows."""
    var table = nested_written_table(String("nest_part"), 2, String("ident"))
    assert_equal(table.scan().to_table().num_rows(), 18)
    # The partition tuple is the struct leaf's value, and pruning uses it.
    var eu = table.scan().filter('["=","addr.city","eu"]')
    assert_true(len(eu.plan_files()) < len(table.scan().plan_files()))
    assert_equal(eu.to_table().num_rows(), 4)

    var schema = Schema.parse(NESTED_WRITE_SCHEMA)
    var fresh = List[RecordBatch]()
    fresh.append(nested_write_batch(schema, 100, 3))
    _ = table.overwrite(fresh)
    table.refresh()
    var cells = nested_cells(table)
    assert_equal(len(cells), 3)
    assert_equal(
        cells[100],
        '{"city":"eu","zip":1000}|[]|{"keys":["k"],"values":[100]}',
    )


def test_nested_bucket_partition_on_a_struct_leaf() raises:
    """`bucket[4](addr.zip)` — the other transform the spec allows on a
    nested source."""
    var table = nested_written_table(String("nest_bucket"), 2, String("bucket"))
    assert_equal(table.scan().to_table().num_rows(), 18)
    var spec = table.metadata.spec_by_id(table.metadata.default_spec_id)
    assert_equal(spec.fields[0].source_id, 11)
    var paths = List[String]()
    var tasks = table.scan().plan_files()
    for k in range(len(tasks)):
        var dir = tasks[k].data_file.file_path
        var at = dir.rfind("/").or_else(-1)
        paths.append(substr(dir, 0, at))
    var buckets = 0
    for k in range(len(paths)):
        var seen = False
        for j in range(k):
            if paths[j] == paths[k]:
                seen = True
        if not seen:
            buckets += 1
    assert_true(buckets > 1, "the rows land in more than one bucket")


# ── variant (v3) ────────────────────────────────────────────────────────────
from parquet.variant import Variant
from parquet.variant_arrow import VariantColumnBuilder
from iceberg.delete import (
    plan_row_deletes,
    write_equality_deletes,
    write_position_deletes,
)
from iceberg.variant import check_variant_rules, variant_at, variant_json

comptime VARIANT_SCHEMA = String(
    '{"schema-id":0,"type":"struct","fields":['
    '{"id":1,"name":"id","required":true,"type":"long"},'
    '{"id":2,"name":"v","required":false,"type":"variant"},'
    '{"id":3,"name":"s","required":false,"type":{"type":"struct","fields":['
    '{"id":4,"name":"inner","required":false,"type":"variant"},'
    '{"id":5,"name":"n","required":false,"type":"int"}]}},'
    '{"id":6,"name":"l","required":false,"type":{"type":"list",'
    '"element-id":7,"element-required":false,"element":"variant"}},'
    '{"id":8,"name":"m","required":false,"type":{"type":"map",'
    '"key-id":9,"key":"string","value-id":10,"value-required":false,'
    '"value":"variant"}}]}'
)


def _variant_value(i: Int) -> String:
    """Row `i`'s top-level variant: objects, arrays, scalars, a variant
    null, and (every fifth row) a null cell."""
    var k = i % 5
    if k == 0:
        return '{"a": ' + String(i) + ', "tags": ["x", "y"], "ok": true}'
    if k == 1:
        return "[1, 2.5, " + String(i) + ', "s", null]'
    if k == 2:
        return '"text ' + String(i) + '"'
    if k == 3:
        return String(i * 1000000000)
    return String("null")


def variant_batch(schema: Schema, start: Int, n: Int) raises -> RecordBatch:
    var ids = ColumnBuilder.of(schema, 1)
    var v = NestedBuilder.of(schema, 2)
    var s = NestedBuilder.of(schema, 3)
    var l = NestedBuilder.of(schema, 6)
    var m = NestedBuilder.of(schema, 8)
    for k in range(n):
        var i = start + k
        ids.add(Datum.long_(Int64(i)))
        v.add(_variant_value(i))
        s.add('{"inner": {"deep": [' + String(i) + ', null]}, "n": 7}')
        if i % 3 == 0:
            l.add_null()
        else:
            l.add('[{"x": 1}, null, "two"]')
        m.add('{"k": {"q": ' + String(i) + "}}")
    return batch_of_columns(
        [ids.build_tree(), v.build(), s.build(), l.build(), m.build()]
    )


def variant_table(scenario: String) raises -> Table:
    var catalog = fresh_catalog(scenario)
    var schema = Schema.parse(VARIANT_SCHEMA)
    var table = catalog.create_table(
        String("db"),
        String("t"),
        schema,
        PartitionSpec.unpartitioned(),
        Dict[String, String](),
        3,
    )
    for b in range(2):
        var batches = List[RecordBatch]()
        batches.append(variant_batch(schema, b * 5, 5))
        var tx = table.new_append()
        tx.add_batches(batches)
        _ = tx.commit()
        table.refresh()
    return table^


def variant_cells(
    table: Table, filter: String = '["true"]'
) raises -> Dict[Int64, String]:
    var rows = table.scan().filter(filter).to_table()
    var out = Dict[Int64, String]()
    for r in range(rows.num_rows()):
        var line = String("")
        for c in range(1, rows.num_columns()):
            if c > 1:
                line += "|"
            line += rows.cell(r, c)
        out[rows.value(r, 0).i] = line^
    return out^


def _want_variant_row(i: Int) -> String:
    var k = i % 5
    var v: String
    if k == 0:
        v = '{"a":' + String(i) + ',"ok":true,"tags":["x","y"]}'
    elif k == 1:
        v = "[1,2.5," + String(i) + ',"s",null]'
    elif k == 2:
        v = '"text ' + String(i) + '"'
    elif k == 3:
        v = String(i * 1000000000)
    else:
        v = "null"
    var l = String("null") if i % 3 == 0 else '[{"x":1},null,"two"]'
    return (
        v
        + '|{"inner":{"deep":['
        + String(i)
        + ',null]},"n":7}|'
        + l
        + '|{"keys":["k"],"values":[{"q":'
        + String(i)
        + "}]}"
    )


def test_variant_schema_rules() raises:
    """v3 only; never an identifier field, a partition source or a sort
    source; no promotion to or from it; a map key or value, a list element
    and a struct field are all allowed."""
    var schema = Schema.parse(VARIANT_SCHEMA)
    assert_equal(Schema.parse(schema.to_json()).to_json(), schema.to_json())
    assert_true(schema.store.is_variant(schema.find_field(2).type))
    assert_false(schema.store.is_variant(schema.find_field(1).type))
    var catalog = fresh_catalog(String("variant_rules"))
    with assert_raises(contains="variant is not supported until format"):
        _ = catalog.create_table(
            String("db"),
            String("v2"),
            schema,
            PartitionSpec.unpartitioned(),
            Dict[String, String](),
            2,
        )
    # A variant map key: the spec lets a key be any type.
    var keyed = Schema.parse(
        '{"schema-id":0,"type":"struct","fields":[{"id":1,"name":"m",'
        '"required":false,"type":{"type":"map","key-id":2,"key":"variant",'
        '"value-id":3,"value-required":false,"value":"int"}}]}'
    )
    check_variant_rules(keyed, 3, PartitionSpec.unpartitioned(), [])
    with assert_raises(contains="identifier field"):
        var ident = Schema.parse(
            '{"schema-id":0,"type":"struct","identifier-field-ids":[1],'
            '"fields":[{"id":1,"name":"v","required":true,"type":"variant"}]}'
        )
        check_variant_rules(ident, 3, PartitionSpec.unpartitioned(), [])
    with assert_raises(contains="cannot partition by 'v'"):
        _ = catalog.create_table(
            String("db"),
            String("by_v"),
            schema,
            PartitionSpec(
                0,
                [
                    PartitionField.single(
                        2, 1000, String("v"), parse_transform("void")
                    )
                ],
            ),
            Dict[String, String](),
            3,
        )
    with assert_raises(contains="cannot sort by 's.inner'"):
        check_variant_rules(
            schema,
            3,
            PartitionSpec.unpartitioned(),
            [
                SortOrder(
                    1,
                    [
                        SortField(
                            4,
                            [4],
                            parse_transform("identity"),
                            SORT_ASC,
                            NULLS_FIRST,
                        )
                    ],
                )
            ],
        )

    var table = catalog.create_table(
        String("db"),
        String("v3"),
        schema,
        PartitionSpec.unpartitioned(),
        Dict[String, String](),
        3,
    )
    var spec = UpdateSpec()
    spec.add_field("v", "identity")
    with assert_raises(contains="is not a primitive"):
        _ = table.update_spec(spec)
    var spec2 = UpdateSpec()
    spec2.add_field("s.inner", "void")
    with assert_raises(contains="is not a primitive"):
        _ = table.update_spec(spec2)
    var to_string = UpdateSchema()
    to_string.update_column_type("v", "string")
    with assert_raises():
        _ = table.update_schema(to_string)
    var to_variant = UpdateSchema()
    to_variant.update_column_type("id", "variant")
    with assert_raises():
        _ = table.update_schema(to_variant)
    # Adding a variant column is a v3 change only.
    var v2 = catalog.create_table(
        String("db"),
        String("plain_v2"),
        Schema.parse(WRITE_SCHEMA),
        PartitionSpec.unpartitioned(),
        Dict[String, String](),
        2,
    )
    var add = UpdateSchema()
    add.add_column("doc", "variant")
    with assert_raises(contains="variant is not supported until format"):
        _ = v2.update_schema(add)
    # A builder for flat columns says where a variant goes instead.
    with assert_raises(contains="build it with NestedBuilder"):
        _ = ColumnBuilder.of(schema, 2)


def test_variant_predicates_are_refused() raises:
    """No predicate binds to a variant, at the top or inside a struct."""
    var table = variant_table(String("variant_pred"))
    with assert_raises(contains="cannot filter on the variant column 'v'"):
        _ = table.scan().filter('["not-null","v"]').to_table()
    with assert_raises(contains="variant column 's.inner'"):
        _ = table.scan().filter('["=","s.inner",1]').to_table()
    with assert_raises(contains="variant"):
        _ = table.delete_where('["is-null","v"]')


def test_variant_append_and_scan_round_trip() raises:
    """Variant values at the top, in a struct, a list and a map, written and
    read back here: JSON in, the same JSON out, with null cells and variant
    nulls distinct where the encoding makes them so."""
    var table = variant_table(String("variant_append"))
    var cells = variant_cells(table)
    assert_equal(len(cells), 10)
    for i in range(10):
        assert_equal(cells[Int64(i)], _want_variant_row(i), "row " + String(i))
    # A row filter on another column, and a projection.
    var some = variant_cells(table, '[">","id",6]')
    assert_equal(len(some), 3)
    assert_equal(some[Int64(8)], _want_variant_row(8))
    var only = table.scan().select(["v", "id"]).to_table()
    assert_equal(only.num_columns(), 2)
    # Files come back in either order: row 0 is id 0 or id 5.
    assert_equal(
        only.cell(0, 0),
        '{"a":' + only.cell(0, 1) + ',"ok":true,"tags":["x","y"]}',
    )
    # Arrow side: the struct carries the extension; the cell decodes.
    var batch = table.scan().select(["id", "v"]).to_table().take_batch()
    assert_equal(
        batch.arena.nodes[batch.roots[1]].type.extension,
        String("arrow.parquet.variant"),
    )
    var pair = variant_at(batch, 1, 0).value().copy()
    var v = Variant(Span(pair[0]), Span(pair[1]))
    assert_equal(v.get("tags[1]").value().as_string(), "y")
    assert_equal(variant_json(batch, 1, 4), "null")
    assert_false(variant_at(batch, 1, 4))
    # Metrics: counts, no bounds; a variant null is not a null value.
    var tasks = table.scan().plan_files()
    assert_equal(len(tasks), 2)
    ref df = tasks[0].data_file
    var found = False
    for k in range(len(df.metrics)):
        ref m = df.metrics[k]
        if m.field_id != 2:
            continue
        found = True
        assert_true(m.has_value_count)
        assert_equal(m.value_count, 5)
        assert_true(m.has_null_value_count)
        assert_equal(m.null_value_count, 1)
        assert_false(m.has_lower)
        assert_false(m.has_upper)
    assert_true(found, "metrics for the variant column")
    var sized = False
    for k in range(len(df.column_sizes)):
        if df.column_sizes[k].field_id == 2:
            sized = df.column_sizes[k].value_count > 0
    assert_true(sized, "a column size for the variant column")
    # The CLI's JSON and CSV: a variant is its JSON value.
    var rows = table.scan().filter('["=","id",1]').select(["v"]).to_table()
    assert_equal(rows.to_json(), '[{"v":[1,2.5,1,"s",null]}]')
    assert_equal(rows.to_csv(), 'v\n"[1,2.5,1,""s"",null]"\n')


def test_variant_column_builder_batches_append() raises:
    """parquet.mojo's own `VariantColumnBuilder` output appends as it is:
    aligned by name, given the table's field id."""
    var catalog = fresh_catalog(String("variant_builder"))
    var schema = Schema.parse(
        '{"schema-id":0,"type":"struct","fields":['
        '{"id":1,"name":"id","required":true,"type":"long"},'
        '{"id":2,"name":"v","required":false,"type":"variant"}]}'
    )
    var table = catalog.create_table(
        String("db"),
        String("t"),
        schema,
        PartitionSpec.unpartitioned(),
        Dict[String, String](),
        3,
    )
    var ids = ColumnBuilder.of(schema, 1)
    var vb = VariantColumnBuilder()
    ids.add(Datum.long_(1))
    vb.append_json('{"b": [true, 1e3]}')
    ids.add(Datum.long_(2))
    vb.append_null()
    var batch = RecordBatch()
    batch.num_rows = 2
    batch.roots.append(batch.arena.add(ids.build()))
    batch.roots.append(vb^.finish(batch.arena, "v"))
    var batches = List[RecordBatch]()
    batches.append(batch^)
    var tx = table.new_append()
    tx.add_batches(batches)
    _ = tx.commit()
    table.refresh()
    var cells = variant_cells(table)
    assert_equal(cells[Int64(1)], '{"b":[true,1000.0]}')
    assert_equal(cells[Int64(2)], "null")


def test_variant_deletes_and_overwrite() raises:
    """Deletes by another column — a deletion vector, a copy-on-write
    rewrite, a position delete file and an equality delete — and a filtered
    overwrite, all keep the surviving variants intact."""
    var mor = variant_table(String("variant_mor"))
    assert_equal(mor.delete_where('["<","id",2]', MODE_MERGE_ON_READ), 2)
    mor.refresh()
    assert_true(delete_files_of(mor)[0].is_deletion_vector())
    var after = variant_cells(mor)
    assert_equal(len(after), 8)
    for i in range(2, 10):
        assert_equal(after[Int64(i)], _want_variant_row(i))

    var cow = variant_table(String("variant_cow"))
    assert_equal(cow.delete_where('["in","id",[0,6]]', MODE_COPY_ON_WRITE), 2)
    cow.refresh()
    assert_equal(len(delete_files_of(cow)), 0)
    var cow_cells = variant_cells(cow)
    assert_equal(len(cow_cells), 8)
    for i in [1, 2, 3, 4, 5, 7, 8, 9]:
        assert_equal(cow_cells[Int64(i)], _want_variant_row(i))

    # A v3 reader still applies position delete files and equality deletes
    # another writer left; this one writes them only on v2, so they are
    # committed here by hand.
    var pos = variant_table(String("variant_pos"))
    var plans = plan_row_deletes(pos.scan(), '["=","id",3]')
    var changes = FileChanges()
    changes.added_deletes = write_position_deletes(
        pos.io,
        pos.metadata.location,
        plans,
        pos.metadata.spec(),
        WriteOptions(),
    )
    var eq_ids = ColumnBuilder.of(Schema.parse(VARIANT_SCHEMA), 1)
    eq_ids.add(Datum.long_(7))
    changes.added_deletes.append(
        write_equality_deletes(
            pos.io,
            pos.metadata.location,
            batch_of([eq_ids^]),
            pos.metadata.schema(),
            [1],
            WriteOptions(),
        )
    )
    pos.commit(
        prepare_commit(
            pos.io,
            pos.metadata,
            OP_DELETE,
            changes^,
            Dict[String, String](),
        )
    )
    pos.refresh()
    var pos_cells = variant_cells(pos)
    assert_equal(len(pos_cells), 8)
    assert_false(Int64(3) in pos_cells)
    assert_false(Int64(7) in pos_cells)
    assert_equal(pos_cells[Int64(5)], _want_variant_row(5))

    var ovw = variant_table(String("variant_ovw"))
    var fresh = List[RecordBatch]()
    fresh.append(variant_batch(Schema.parse(VARIANT_SCHEMA), 100, 2))
    _ = ovw.overwrite(fresh, '[">=","id",5]')
    ovw.refresh()
    var ovw_cells = variant_cells(ovw)
    assert_equal(len(ovw_cells), 7)
    assert_equal(ovw_cells[Int64(100)], _want_variant_row(100))
    assert_equal(ovw_cells[Int64(4)], _want_variant_row(4))
    # An equality delete cannot match on a variant.
    var eq = variant_table(String("variant_eq"))
    var bad = FileChanges()
    var vb = NestedBuilder.of(Schema.parse(VARIANT_SCHEMA), 2)
    vb.add("1")
    bad.added_deletes.append(
        write_equality_deletes(
            eq.io,
            eq.metadata.location,
            batch_of_columns([vb.build()]),
            eq.metadata.schema(),
            [2],
            WriteOptions(),
        )
    )
    eq.commit(
        prepare_commit(
            eq.io, eq.metadata, OP_DELETE, bad^, Dict[String, String]()
        )
    )
    eq.refresh()
    with assert_raises(contains="variant field 'v'"):
        _ = eq.scan().to_table()


def test_variant_column_added_later_reads_null() raises:
    """A variant column added by schema evolution is null in every file
    written before it."""
    var catalog = fresh_catalog(String("variant_evolve"))
    var table = catalog.create_table(
        String("db"),
        String("t"),
        Schema.parse(WRITE_SCHEMA),
        PartitionSpec.unpartitioned(),
        Dict[String, String](),
        3,
    )
    var first = List[RecordBatch]()
    first.append(write_batch(table.metadata.schema(), 0, 3))
    _ = table.overwrite(first)
    table.refresh()
    var add = UpdateSchema()
    add.add_column("doc", "variant")
    var schema = table.update_schema(add)
    var ids = ColumnBuilder.of(schema, 1)
    var region = ColumnBuilder.of(schema, 2)
    var doc = NestedBuilder.of(schema, schema.find_by_name("doc").id)
    ids.add(Datum.long_(10))
    region.add(Datum.string_("eu"))
    doc.add('{"later": true}')
    var tx = table.new_append()
    var second = List[RecordBatch]()
    second.append(
        batch_of_columns([ids.build_tree(), region.build_tree(), doc.build()])
    )
    tx.add_batches(second)
    _ = tx.commit()
    table.refresh()
    var rows = table.scan().select(["id", "doc"]).to_table()
    var seen = Dict[Int64, String]()
    for r in range(rows.num_rows()):
        seen[rows.value(r, 0).i] = rows.cell(r, 1)
    assert_equal(len(seen), 4)
    assert_equal(seen[Int64(0)], "null")
    assert_equal(seen[Int64(2)], "null")
    assert_equal(seen[Int64(10)], '{"later":true}')


def test_variant_reads_shredded_iceberg_files() raises:
    """Parquet files Iceberg's own writer shredded (apache/parquet-testing
    cases 045 and 134), registered into a v3 table beside a file written
    here: every row reads back as DuckDB 1.5.5 reads the same files."""
    var catalog = fresh_catalog(String("variant_shredded"))
    var schema = Schema.parse(
        '{"schema-id":0,"type":"struct","fields":['
        '{"id":1,"name":"id","required":true,"type":"int"},'
        '{"id":2,"name":"var","required":false,"type":"variant"}]}'
    )
    var table = catalog.create_table(
        String("db"),
        String("t"),
        schema,
        PartitionSpec.unpartitioned(),
        Dict[String, String](),
        3,
    )
    var local = FileIO.local()
    var files = List[DataFile]()
    for name in ["case-045.parquet", "case-134.parquet"]:
        var data = local.read_all(FIXTURES + "/variant/" + name)
        var path = join_path(join_path(table.metadata.location, "data"), name)
        table.io.write_all(path, Span(data))
        files.append(
            data_file_from_parquet(
                data,
                path,
                schema,
                PartitionSpec.unpartitioned(),
                List[Datum](),
                0,
                WriteOptions(),
            )
        )
    # The variant's counts come from the group; a shredded file has no
    # bounds on it either.
    for k in range(len(files[0].metrics)):
        if files[0].metrics[k].field_id == 2:
            assert_equal(files[0].metrics[k].value_count, 4)
            assert_equal(files[0].metrics[k].null_value_count, 0)
            assert_false(files[0].metrics[k].has_lower)
    table.commit(
        prepare_append(table.io, table.metadata, files^, Dict[String, String]())
    )
    table.refresh()
    var ids = ColumnBuilder.of(schema, 1)
    var v = NestedBuilder.of(schema, 2)
    ids.add(Datum.int_(9))
    v.add('{"mine": [1]}')
    var tx = table.new_append()
    var mine = List[RecordBatch]()
    mine.append(batch_of_columns([ids.build_tree(), v.build()]))
    tx.add_batches(mine)
    _ = tx.commit()
    table.refresh()
    var rows = table.scan().to_table()
    var cells = List[String]()
    for r in range(rows.num_rows()):
        cells.append(rows.cell(r, 0) + "=" + rows.cell(r, 1))
    # DuckDB 1.5.5: `SELECT id, var::JSON FROM 'case-045.parquet'` and 134.
    for want in [
        String('0=["comedy","drama"]'),
        String("1=34"),
        String('2={"a":null,"d":"iceberg"}'),
        String('3=["action","horror"]'),
        String('1={"a":null,"b":"iceberg","d":"2024-01-30"}'),
        String('9={"mine":[1]}'),
    ]:
        assert_true(want in cells, "missing " + want)
    assert_equal(len(cells), 6)
    # A filter on the other column still reaches the shredded rows.
    var two = table.scan().filter('["=","id",2]').to_table()
    assert_equal(two.num_rows(), 1)
    assert_equal(two.cell(0, 1), '{"a":null,"d":"iceberg"}')


def test_variant_in_inspect_rendering() raises:
    """The Arrow spelling and cell rendering `iceberg-mojo inspect` uses."""
    var table = variant_table(String("variant_inspect"))
    var batch = table.scan().select(["v"]).to_table().take_batch()
    assert_equal(
        arrow_type_name(batch.arena, batch.roots[0]),
        "extension<arrow.parquet.variant>",
    )
    var cells = List[String]()
    for r in range(batch.num_rows):
        cells.append(arrow_cell_json(batch.arena, batch.roots[0], r))
    assert_true(String('"text 2"') in cells)
    assert_true(String("null") in cells)


def test_create_table_writes_a_v2_metadata_file() raises:
    var catalog = fresh_catalog(String("create"))
    var schema = Schema.parse(WRITE_SCHEMA)
    var table = catalog.create_table(String("db"), String("t"), schema)
    assert_equal(table.metadata.format_version, 2)
    assert_true(table.metadata.table_uuid != "")
    assert_false(table.metadata.has_current_snapshot)
    assert_equal(table.metadata.last_column_id, 5)
    assert_equal(len(table.metadata.schemas), 1)
    assert_equal(len(table.metadata.partition_specs), 1)
    assert_equal(len(table.metadata.sort_orders), 1)
    assert_true(
        basename(table.metadata_location).startswith("00000-"),
        "the first metadata file is 00000-<uuid>.metadata.json",
    )
    # Discoverable again from the directory alone, and empty.
    var again = catalog.load_table(String("db"), String("t"))
    assert_equal(again.metadata.table_uuid, table.metadata.table_uuid)
    assert_equal(again.scan().to_table().num_rows(), 0)
    assert_equal(
        read_version_hint(catalog.io, dirname(table.metadata_location)), 0
    )
    # A second create must not silently take over the first.
    with assert_raises():
        _ = catalog.create_table(String("db"), String("t"), schema)


def test_append_round_trips_through_our_own_reader() raises:
    var table = build_written_table(
        String("append_v2"), String("unpartitioned"), 2
    )
    assert_equal(len(table.metadata.snapshots), 3)
    assert_equal(table.metadata.last_sequence_number, 3)
    var rows = table.scan().to_table()
    assert_equal(rows.num_rows(), 18)
    assert_equal(rows.num_columns(), 5)

    # Every id 0..17 exactly once, with the values the batches carried.
    var seen = List[Bool](length=18, fill=False)
    for r in range(rows.num_rows()):
        var id = Int(rows.value(r, 0).i)
        assert_false(seen[id], "id " + String(id) + " came back twice")
        seen[id] = True
        assert_equal(rows.value(r, 1).s, write_region(id))
        if id % 4 == 0:
            assert_false(rows.value(r, 2).valid, "amount should be null")
        else:
            assert_equal(rows.value(r, 2).f, Float64(id) * 1.5)
        assert_equal(
            rows.value(r, 3).i,
            (WRITE_DAY + Int64(id % 3)) * WRITE_MICROS_PER_DAY
            + Int64(id) * 1000,
        )
        if id % 5 == 0:
            assert_false(rows.value(r, 4).valid, "ok should be null")
        else:
            assert_equal(rows.value(r, 4).i != 0, id % 2 == 0)
    for k in range(18):
        assert_true(seen[k], "id " + String(k) + " is missing")

    # Three snapshots, chained, each an append whose counts accumulate.
    var parent_seen = False
    for k in range(len(table.metadata.snapshots)):
        ref s = table.metadata.snapshots[k]
        assert_equal(s.operation(), "append")
        assert_equal(s.summary_int("added-records", -1), 6)
        assert_true(s.summary_int("added-files-size", -1) > 0)
        assert_equal(s.summary_int("total-records", -1), Int64(6 * (k + 1)))
        assert_equal(s.sequence_number, Int64(k + 1))
        if s.has_parent:
            parent_seen = True
    assert_true(parent_seen, "later snapshots must name a parent")
    assert_equal(len(table.metadata.snapshot_log), 3)
    assert_equal(len(table.metadata.metadata_log), 3)
    assert_equal(table.metadata.ref_index(String("main")) >= 0, True)

    # Each snapshot's own scan sees only what had been committed by then.
    for k in range(len(table.metadata.snapshots)):
        var at = table.scan().use_snapshot(
            table.metadata.snapshots[k].snapshot_id
        )
        assert_equal(
            at.to_table().num_rows(),
            Int(table.metadata.snapshots[k].summary_int("total-records", 0)),
        )


def test_append_carries_the_parent_manifests_forward() raises:
    var table = build_written_table(String("carry"), String("unpartitioned"), 2)
    var snap = table.metadata.current_snapshot()
    var manifests = read_manifest_list_io(table.io, snap.manifest_list)
    assert_equal(len(manifests), 3, "one manifest per append, all live")
    var seqs = List[Int64]()
    for k in range(len(manifests)):
        assert_equal(manifests[k].added_files_count, 1)
        assert_equal(manifests[k].added_rows_count, 6)
        assert_equal(manifests[k].existing_files_count, 0)
        assert_equal(manifests[k].deleted_files_count, 0)
        assert_false(manifests[k].is_delete_manifest())
        seqs.append(manifests[k].sequence_number)
    # The carried-over manifests keep the sequence numbers they were
    # committed with; only the newest has the newest.
    var found_1 = False
    var found_3 = False
    for k in range(len(seqs)):
        if seqs[k] == 1:
            found_1 = True
        if seqs[k] == 3:
            found_3 = True
    assert_true(found_1, "the first commit's manifest keeps sequence 1")
    assert_true(found_3, "the newest manifest has sequence 3")


def _empty_append(mut table: Table, step: String) raises -> Int64:
    """Commit an append of no data files, tagged the way a step runner tags
    its own commits, and return the new snapshot's id."""
    var extra = Dict[String, String]()
    extra["orca.step"] = step
    var result = prepare_append(
        table.io, table.metadata, List[DataFile](), extra^
    )
    assert_equal(len(result.data_files), 0)
    assert_equal(len(result.manifest_paths), 0, "no new, empty manifest")
    assert_equal(result.added_records(), 0)
    table.commit(result)
    table.refresh()
    return result.snapshot_id


def test_empty_append_on_an_empty_table() raises:
    var catalog = fresh_catalog(String("empty_append_new"))
    var schema = Schema.parse(WRITE_SCHEMA)
    var table = catalog.create_table(String("db"), String("t"), schema)
    assert_false(table.metadata.has_current_snapshot)
    var id = _empty_append(table, String("hour-0"))

    assert_true(table.metadata.has_current_snapshot)
    assert_equal(len(table.metadata.snapshots), 1)
    var s = table.metadata.current_snapshot()
    assert_equal(s.snapshot_id, id)
    assert_false(s.has_parent)
    assert_equal(s.sequence_number, 1)
    assert_equal(s.operation(), "append")
    assert_equal(s.summary.get(String("orca.step"), String("")), "hour-0")
    assert_equal(s.summary_int("added-data-files", -1), 0)
    assert_equal(s.summary_int("added-records", -1), 0)
    assert_equal(s.summary_int("total-records", -1), 0)
    assert_equal(s.summary_int("total-data-files", -1), 0)
    assert_equal(len(read_manifest_list_io(table.io, s.manifest_list)), 0)
    assert_equal(table.scan().to_table().num_rows(), 0)
    assert_equal(table.scan().use_snapshot(id).to_table().num_rows(), 0)

    # The next append builds on it as on any parent.
    var tx = table.new_append()
    tx.add(write_batch(schema, 0, 6))
    _ = tx.commit()
    table.refresh()
    var next = table.metadata.current_snapshot()
    assert_equal(next.parent_snapshot_id, id)
    assert_equal(next.summary_int("total-records", -1), 6)
    assert_equal(table.scan().to_table().num_rows(), 6)


def test_empty_append_on_a_table_with_data() raises:
    var table = build_written_table(
        String("empty_append_data"), String("ident"), 2, 2
    )
    var parent = table.metadata.current_snapshot()
    var before = read_manifest_list_io(table.io, parent.manifest_list)
    var id = _empty_append(table, String("hour-2"))

    assert_equal(len(table.metadata.snapshots), 3)
    var s = table.metadata.current_snapshot()
    assert_equal(s.snapshot_id, id)
    assert_equal(s.parent_snapshot_id, parent.snapshot_id)
    assert_equal(s.sequence_number, parent.sequence_number + 1)
    assert_equal(table.metadata.last_sequence_number, s.sequence_number)
    assert_equal(s.operation(), "append")
    assert_equal(s.summary.get(String("orca.step"), String("")), "hour-2")
    assert_equal(s.summary_int("added-data-files", -1), 0)
    assert_equal(s.summary_int("added-records", -1), 0)
    assert_equal(s.summary_int("added-files-size", -1), 0)
    assert_equal(s.summary_int("changed-partition-count", -1), 0)
    for key in [
        "total-records",
        "total-data-files",
        "total-files-size",
        "total-delete-files",
    ]:
        assert_equal(
            s.summary_int(key, -1), parent.summary_int(key, -2), String(key)
        )
    assert_equal(s.summary_int("total-records", -1), 12)

    # The parent's manifests, by reference, and nothing else.
    var after = read_manifest_list_io(table.io, s.manifest_list)
    assert_equal(len(after), len(before))
    for k in range(len(after)):
        assert_equal(after[k].manifest_path, before[k].manifest_path)
        assert_equal(after[k].sequence_number, before[k].sequence_number)

    # A scan at the empty snapshot sees exactly what its parent did.
    var at = table.scan().use_snapshot(id).to_table()
    var was = table.scan().use_snapshot(parent.snapshot_id).to_table()
    assert_equal(at.num_rows(), 12)
    assert_equal(at.num_rows(), was.num_rows())
    var ids = List[Int64]()
    for r in range(at.num_rows()):
        ids.append(at.value(r, 0).i)
    for r in range(was.num_rows()):
        var found = False
        for j in range(len(ids)):
            if ids[j] == was.value(r, 0).i:
                found = True
        assert_true(found, "row " + String(was.value(r, 0).i) + " is there")

    # Expiring every snapshot before it deletes no data: it lists them all.
    var done = table.expire_snapshots(-1, 1, False)
    assert_equal(len(done.expired), 2)
    assert_equal(len(done.deleted_files), 0)
    table.refresh()
    assert_equal(table.scan().to_table().num_rows(), 12)


def test_prepare_commit_takes_an_empty_append_only() raises:
    """An `append` of nothing is a snapshot; a delete of nothing is still a
    mistake."""
    var table = build_written_table(
        String("empty_commit"), String("unpartitioned"), 2, 1
    )
    with assert_raises(contains="at least one file"):
        _ = prepare_commit(
            table.io,
            table.metadata,
            String("delete"),
            FileChanges(),
            Dict[String, String](),
        )
    var extra = Dict[String, String]()
    extra["orca.step"] = String("hour-1")
    var result = prepare_commit(
        table.io, table.metadata, String("append"), FileChanges(), extra^
    )
    table.commit(result)
    table.refresh()
    var s = table.metadata.current_snapshot()
    assert_equal(s.snapshot_id, result.snapshot_id)
    assert_equal(s.operation(), "append")
    assert_equal(s.summary.get(String("orca.step"), String("")), "hour-1")
    assert_equal(s.summary_int("total-records", -1), 6)
    assert_equal(table.scan().to_table().num_rows(), 6)


def test_written_manifest_has_the_statistics_it_claims() raises:
    var table = build_written_table(String("stats"), String("unpartitioned"), 2)
    var tasks = table.scan().plan_files()
    assert_equal(len(tasks), 3)
    for k in range(len(tasks)):
        ref df = tasks[k].data_file
        assert_equal(df.record_count, 6)
        assert_true(df.file_size_in_bytes > 0)
        assert_equal(df.file_format.lower(), "parquet")
        assert_true(len(df.split_offsets) > 0, "split_offsets")
        assert_true(len(df.column_sizes) > 0, "column_sizes")
        assert_equal(len(df.metrics), 5, "one metric entry per column")
        for c in range(len(df.metrics)):
            ref m = df.metrics[c]
            assert_true(m.has_value_count, "value_count")
            assert_equal(m.value_count, 6)
            assert_true(m.has_null_value_count, "null_value_count")
            assert_true(m.has_lower, "lower_bound")
            assert_true(m.has_upper, "upper_bound")
            if m.field_id == 1:
                assert_equal(m.null_value_count, 0)
                var lo = datum_from_bytes_prim(P_LONG, 0, 0, 0, m.lower_bound)
                var hi = datum_from_bytes_prim(P_LONG, 0, 0, 0, m.upper_bound)
                assert_true(lo.i <= hi.i, "id bounds are ordered")
                assert_equal(hi.i - lo.i, 5)
            if m.field_id == 3:
                # `amount` is null wherever id % 4 == 0.
                assert_true(m.null_value_count >= 1)


def test_append_partitions_by_the_spec() raises:
    var table = build_written_table(String("ident_part"), String("ident"), 2)
    var rows = table.scan().to_table()
    assert_equal(rows.num_rows(), 18)
    var tasks = table.scan().plan_files()
    # Five regions across three batches of six rows: 15 files.
    assert_equal(len(tasks), 15)
    for k in range(len(tasks)):
        ref t = tasks[k]
        assert_equal(len(t.data_file.partition), 1)
        assert_true(t.data_file.partition[0].valid)
        var region = t.data_file.partition[0].s
        assert_true(
            t.data_file.file_path.find("/region=" + region + "/").or_else(-1)
            > 0,
            "the file path should carry its partition: "
            + t.data_file.file_path,
        )
        # Every row in the file really is in that partition.
        var one = read_data_file_table(
            table.io,
            t.data_file,
            List[DataFile](),
            t.data_sequence_number,
            table.metadata.spec(),
            table.metadata.schema(),
            [1, 2],
            List[String](),
            NameMapping(),
            String('["true"]'),
            True,
            ScanOptions(),
        )
        for r in range(one.num_rows()):
            assert_equal(one.value(r, 1).s, region)

    # A partition predicate must prune to exactly that partition's files.
    var eu = table.scan().filter('["=","region","eu"]')
    assert_equal(len(eu.plan_files()), 3)
    var eu_rows = eu.to_table()
    assert_true(eu_rows.num_rows() > 0)
    for r in range(eu_rows.num_rows()):
        assert_equal(eu_rows.value(r, 1).s, "eu")


def test_append_bucket_and_day_partitions() raises:
    var bucket = build_written_table(String("bucket"), String("bucket"), 2)
    assert_equal(bucket.scan().to_table().num_rows(), 18)
    var btasks = bucket.scan().plan_files()
    for k in range(len(btasks)):
        var v = btasks[k].data_file.partition[0].copy()
        assert_true(v.valid and v.i >= 0 and v.i < 4, "bucket in 0..3")
        assert_true(
            btasks[k].data_file.file_path.find("/id_bucket=").or_else(-1) > 0,
            btasks[k].data_file.file_path,
        )

    var day = build_written_table(String("day"), String("day"), 2)
    assert_equal(day.scan().to_table().num_rows(), 18)
    var dtasks = day.scan().plan_files()
    # Three distinct days across three batches.
    assert_equal(len(dtasks), 9)
    for k in range(len(dtasks)):
        var v = dtasks[k].data_file.partition[0].copy()
        assert_true(v.valid)
        assert_true(
            v.i >= WRITE_DAY and v.i <= WRITE_DAY + 2,
            "day partition value " + String(v.i),
        )
        assert_true(
            dtasks[k].data_file.file_path.find("/ts_day=2024-01-0").or_else(-1)
            > 0,
            dtasks[k].data_file.file_path,
        )


def test_v3_append_assigns_row_lineage() raises:
    var table = build_written_table(String("v3"), String("unpartitioned"), 3)
    assert_equal(table.metadata.format_version, 3)
    assert_true(table.metadata.has_next_row_id)
    assert_equal(table.metadata.next_row_id, 18)
    var at: Int64 = 0
    for k in range(len(table.metadata.snapshots)):
        ref s = table.metadata.snapshots[k]
        assert_true(s.has_first_row_id, "a v3 snapshot carries first-row-id")
        assert_true(s.has_added_rows, "a v3 snapshot carries added-rows")
        assert_equal(s.added_rows, 6)
    # The three ranges tile 0..18 with no overlap.
    var firsts = List[Int64]()
    for k in range(len(table.metadata.snapshots)):
        firsts.append(table.metadata.snapshots[k].first_row_id)
    for i in range(1, len(firsts)):
        var j = i
        while j > 0 and firsts[j] < firsts[j - 1]:
            firsts.swap_elements(j, j - 1)
            j -= 1
    for k in range(len(firsts)):
        assert_equal(firsts[k], at)
        at += 6
    assert_equal(at, table.metadata.next_row_id)

    # And the reader's inheritance produces exactly those ids.
    var rows = table.scan().select([String("id"), String("_row_id")]).to_table()
    assert_equal(rows.num_rows(), 18)
    for r in range(rows.num_rows()):
        assert_true(rows.value(r, 1).valid, "every v3 row has a _row_id")
        assert_equal(rows.value(r, 1).i, rows.value(r, 0).i)

    # A v2 table must not carry row lineage at all.
    var v2 = build_written_table(
        String("v2_lineage"), String("unpartitioned"), 2, 1
    )
    assert_false(v2.metadata.has_next_row_id)
    assert_false(v2.metadata.snapshots[0].has_first_row_id)


def test_append_retries_when_another_writer_wins() raises:
    """Two transactions opened against the same version; both must land."""
    var catalog = fresh_catalog(String("race"))
    var schema = Schema.parse(WRITE_SCHEMA)
    var table = catalog.create_table(String("db"), String("t"), schema)
    var a = table.new_append()
    var b = table.new_append()
    a.add(write_batch(schema, 0, 6))
    b.add(write_batch(schema, 6, 6))
    assert_equal(a.commit(), 6)
    # `b` still believes the table has no snapshot; its create-mode write of
    # 00001-*.metadata.json collides, so it reloads and retries.
    assert_equal(b.commit(), 6)
    var loaded = catalog.load_table(String("db"), String("t"))
    assert_equal(len(loaded.metadata.snapshots), 2)
    assert_equal(loaded.scan().to_table().num_rows(), 12)
    assert_equal(loaded.metadata.last_sequence_number, 2)


def test_written_tables_reread_by_the_cli_layout() raises:
    """`version-hint.text` and the file listing must agree after a commit."""
    var table = build_written_table(String("hint"), String("unpartitioned"), 2)
    var dir = dirname(table.metadata_location)
    assert_equal(read_version_hint(table.io, dir), 3)
    var found = find_latest_metadata(table.io, dir)
    assert_equal(basename(found), basename(table.metadata_location))
    # And from the table directory, which is what the CLI is given.
    var from_root = find_latest_metadata(table.io, dirname(dir))
    assert_equal(basename(from_root), basename(table.metadata_location))


def test_next_metadata_version_reads_the_file_name() raises:
    var m = TableMetadata()
    m.metadata_file_location = String(
        "/w/db/t/metadata/00007-abc.metadata.json"
    )
    assert_equal(next_metadata_version(m), 8)
    # Hadoop names count too: the metadata log's length is no version count
    # once `write.metadata.previous-versions-max` trims it.
    m.metadata_file_location = String("/w/db/t/metadata/v3.metadata.json")
    assert_equal(next_metadata_version(m), 4)
    m.metadata_file_location = String("/w/db/t/metadata/3.metadata.json")
    assert_equal(next_metadata_version(m), 4)
    m.metadata_file_location = String("/w/db/t/metadata/current.json")
    assert_equal(next_metadata_version(m), 1, "no version in it: fall back")
    m.metadata_file_location = String("")
    assert_equal(next_metadata_version(m), 1)
    assert_true(metadata_file_name(12).startswith("00012-"))
    assert_true(metadata_file_name(12).endswith(".metadata.json"))


def test_manifest_schemas_match_the_format_version() raises:
    var schema = Schema.parse(WRITE_SCHEMA)
    var spec = PartitionSpec(
        0,
        [
            PartitionField.single(
                2, 1000, String("region"), parse_transform("identity")
            )
        ],
    )
    var typing = PartitionTyping.of(spec, schema)
    assert_equal(len(typing), 1)
    assert_equal(typing.kinds[0], P_STRING)

    var v1 = manifest_entry_schema_json(1, typing)
    var v2 = manifest_entry_schema_json(2, typing)
    var v3 = manifest_entry_schema_json(3, typing)

    # v1: required snapshot_id, block_size_in_bytes, no content.
    assert_true(v1.find('"block_size_in_bytes"').or_else(-1) > 0)
    assert_true('"content"' not in v1)
    assert_true('"sequence_number"' not in v1)
    assert_true('"equality_ids"' not in v1)
    # v2: content, sequence numbers, equality ids; no block size, no v3 fields.
    assert_true(v2.find('"content"').or_else(-1) > 0)
    assert_true(v2.find('"sequence_number"').or_else(-1) > 0)
    assert_true(v2.find('"file_sequence_number"').or_else(-1) > 0)
    assert_true(v2.find('"equality_ids"').or_else(-1) > 0)
    assert_true('"block_size_in_bytes"' not in v2)
    assert_true('"first_row_id"' not in v2)
    # v3 adds row lineage and the deletion-vector fields.
    assert_true(v3.find('"first_row_id"').or_else(-1) > 0)
    assert_true(v3.find('"referenced_data_file"').or_else(-1) > 0)
    assert_true(v3.find('"content_offset"').or_else(-1) > 0)
    assert_true(v3.find('"content_size_in_bytes"').or_else(-1) > 0)
    # The partition record is typed by the spec, under field id 102.
    assert_true(v2.find('"name":"r102"').or_else(-1) > 0)
    assert_true(v2.find('"field-id":1000').or_else(-1) > 0)

    var l1 = manifest_list_schema_json(1)
    var l2 = manifest_list_schema_json(2)
    var l3 = manifest_list_schema_json(3)
    assert_true('"content"' not in l1)
    assert_true('"sequence_number"' not in l1)
    assert_true(l2.find('"min_sequence_number"').or_else(-1) > 0)
    assert_true('"first_row_id"' not in l2)
    assert_true(l3.find('"first_row_id"').or_else(-1) > 0)
    # And every one of them parses as Avro.
    for k in range(3):
        var v = k + 1
        _ = parse_json(manifest_entry_schema_json(v, typing))
        _ = parse_json(manifest_list_schema_json(v))


def test_metric_bounds_are_truncated() raises:
    """`write.metadata.metrics.default = truncate(16)`, both directions."""
    var short_ = List[UInt8]()
    short_.extend(String("abc").as_bytes())
    assert_equal(len(truncate_lower(short_, P_STRING, 16)), 3)
    var kept = truncate_upper(short_, P_STRING, 16)
    assert_true(kept[1])
    assert_equal(len(kept[0]), 3, "a short value is not truncated at all")

    var long_ = List[UInt8]()
    long_.extend(String("abcdefghijklmnopqrstuvwxyz").as_bytes())
    var lower = truncate_lower(long_, P_STRING, 16)
    assert_equal(len(lower), 16)
    assert_equal(
        String(StringSpan(unsafe_from_utf8=Span(lower))), "abcdefghijklmnop"
    )
    var upper = truncate_upper(long_, P_STRING, 16)
    assert_true(upper[1])
    assert_equal(
        String(StringSpan(unsafe_from_utf8=Span(upper[0]))),
        "abcdefghijklmnoq",
        "an upper bound is incremented so it still bounds",
    )

    # Multi-byte code points count as one unit, and the increment stays valid
    # UTF-8.
    var utf8 = List[UInt8]()
    utf8.extend(String("ααααααααααααααααββ").as_bytes())
    var u_lower = truncate_lower(utf8, P_STRING, 16)
    assert_equal(len(u_lower), 32, "16 two-byte code points")
    var u_upper = truncate_upper(utf8, P_STRING, 16)
    assert_true(u_upper[1])
    assert_equal(
        String(StringSpan(unsafe_from_utf8=Span(u_upper[0]))),
        "αααααααααααααααβ",
    )

    # Binary increments the last byte below 0xFF; all-0xFF cannot be bounded.
    var bytes = List[UInt8]()
    for _ in range(20):
        bytes.append(0x41)
    var b_upper = truncate_upper(bytes, P_BINARY, 16)
    assert_true(b_upper[1])
    assert_equal(len(b_upper[0]), 16)
    assert_equal(b_upper[0][15], 0x42)
    var maxed = List[UInt8]()
    for _ in range(20):
        maxed.append(0xFF)
    var m_upper = truncate_upper(maxed, P_BINARY, 16)
    assert_false(m_upper[1], "an all-0xFF prefix has no truncated upper bound")


def test_partition_paths_are_hive_shaped() raises:
    assert_equal(escape_path(String("a b/c")), "a%20b%2Fc")
    assert_equal(
        human_partition_value(Datum.integral(P_DATE, 19723), 5), "2024-01-01"
    )
    assert_equal(
        human_partition_value(Datum.int_(54), 3), "2024", "year(1970+54)"
    )
    assert_equal(human_partition_value(Datum.int_(648), 4), "2024-01")
    assert_equal(human_partition_value(Datum.int_(473352), 6), "2024-01-01-00")
    assert_equal(
        human_partition_value(Datum.none(), 0), "__HIVE_DEFAULT_PARTITION__"
    )
    var spec = PartitionSpec(
        0,
        [
            PartitionField.single(
                2, 1000, String("region"), parse_transform("identity")
            )
        ],
    )
    assert_equal(
        partition_path(spec, [Datum.string_(String("eu"))]), "region=eu"
    )
    assert_equal(
        partition_path(spec, [Datum.none()]),
        "region=__HIVE_DEFAULT_PARTITION__",
    )


def test_scan_batches_export_over_the_c_data_interface() raises:
    """Every column of a scan batch must survive `export_c`.

    The struct pair is what any Arrow consumer imports; the reader's job is to
    produce arrays whose buffers and lengths are exportable without a copy or
    a conversion in between, which is only true because the batch *is* the
    decoded Parquet, cast in place.
    """
    var batches = (
        fixture_scan("unpartitioned")
        .select(
            [
                String("id"),
                String("region"),
                String("amount"),
                String("ok"),
                String("_file"),
                String("_pos"),
            ]
        )
        .to_batches()
    )
    assert_true(len(batches) > 0)
    var rows = 0
    for k in range(len(batches)):
        ref b = batches[k]
        assert_equal(b.num_columns(), 6)
        rows += b.num_rows
        for c in range(b.num_columns()):
            var exported = b.export_c(c)
            assert_true(exported.array != 0, "ArrowArray address")
            assert_true(exported.schema != 0, "ArrowSchema address")
            # `exported` releases both structs when it goes out of scope.
        # The metadata columns are real arrays, not a special case.
        assert_equal(b.name(4), "_file")
        assert_equal(b.name(5), "_pos")
        var files = b.column_str(4)
        var positions = b.column_i64(5)
        assert_equal(len(files[0]), b.num_rows)
        for r in range(b.num_rows):
            assert_true(files[0][r].endswith(".parquet"))
            assert_true(positions[0][r] >= 0)
    assert_equal(rows, fixture_scan("unpartitioned").to_table().num_rows())


def test_written_table_survives_a_rewrite_of_its_location() raises:
    """The metadata records absolute paths; a rebase must still read them."""
    var table = build_written_table(
        String("rebase"), String("unpartitioned"), 2, 1
    )
    var io = FileIO.local()
    io.rebase(table.metadata.location, table.metadata.location)
    var scan = table.scan().with_io(io^)
    assert_equal(scan.to_table().num_rows(), 6)


# ── REST commits ────────────────────────────────────────────────────────────
def rest_write_catalog() raises -> RestCatalog:
    var config = RestCatalogConfig(getenv("ICEBERG_TEST_REST", ""))
    config.with_token(getenv("ICEBERG_TEST_REST_TOKEN", "test-token"))
    var catalog = RestCatalog(config^, FileIO.local())
    catalog.connect()
    return catalog^


def test_rest_create_table_and_commit_append() raises:
    if getenv("ICEBERG_TEST_REST", "") == "":
        print("  (skipped: no ICEBERG_TEST_REST)")
        return
    var catalog = rest_write_catalog()
    var schema = Schema.parse(WRITE_SCHEMA)
    var spec = PartitionSpec(
        0,
        [
            PartitionField.single(
                2, 1000, String("region"), parse_transform("identity")
            )
        ],
    )
    for v in [2, 3]:
        var name = String("commit_v") + String(v)
        var created = catalog.create_table(
            String("wr"), name, schema, spec, Dict[String, String](), v
        )
        assert_equal(created.metadata.format_version, v)
        assert_false(created.metadata.has_current_snapshot)

        var total = 0
        for b in range(2):
            var batches = List[RecordBatch]()
            batches.append(write_batch(schema, b * 6, 6))
            var after = catalog.append(String("wr"), name, batches)
            total += 6
            assert_equal(len(after.metadata.snapshots), b + 1)
            assert_equal(after.metadata.last_sequence_number, Int64(b + 1))
            if v >= 3:
                # The server derives `next-row-id` from the snapshot, since
                # the spec has no TableUpdate that sets it.
                assert_equal(after.metadata.next_row_id, Int64(total))
        var back = catalog.load_table(String("wr"), name)
        var rows = back.scan().to_table()
        assert_equal(rows.num_rows(), 12)
        assert_equal(len(back.metadata.snapshots), 2)
        if v >= 3:
            # Row ids are assigned per *file*, in manifest order, so they do
            # not track `id` once the rows are spread over five partitions.
            # What must hold is that the twelve rows carry exactly the twelve
            # ids 0..11, each once.
            var lineage = (
                back.scan().select([String("id"), String("_row_id")]).to_table()
            )
            assert_equal(lineage.num_rows(), 12)
            var seen_row_id = List[Bool](length=12, fill=False)
            for r in range(lineage.num_rows()):
                assert_true(lineage.value(r, 1).valid, "_row_id is assigned")
                var rid = Int(lineage.value(r, 1).i)
                assert_true(
                    rid >= 0 and rid < 12,
                    "_row_id " + String(rid) + " in range",
                )
                assert_false(
                    seen_row_id[rid], "_row_id " + String(rid) + " twice"
                )
                seen_row_id[rid] = True


def test_rest_commit_retries_a_409() raises:
    if getenv("ICEBERG_TEST_REST", "") == "":
        print("  (skipped: no ICEBERG_TEST_REST)")
        return
    var catalog = rest_write_catalog()
    var schema = Schema.parse(WRITE_SCHEMA)
    # The mock answers 409 to this table's first commit, then accepts.
    var name = String("conflict_once_a")
    _ = catalog.create_table(
        String("wr"), name, schema, PartitionSpec.unpartitioned()
    )
    var batches = List[RecordBatch]()
    batches.append(write_batch(schema, 0, 6))
    var after = catalog.append(String("wr"), name, batches)
    assert_equal(len(after.metadata.snapshots), 1, "the retry must land")
    assert_equal(
        catalog.load_table(String("wr"), name).scan().to_table().num_rows(), 6
    )


def test_rest_delete_and_overwrite() raises:
    """A delete and an overwrite committed through the catalog.

    The `CommitTableRequest` is the same shape an append sends — the spec has
    no per-operation update action — so this proves the whole delete path
    survives a real optimistic commit, requirements checked by the server.
    """
    if getenv("ICEBERG_TEST_REST", "") == "":
        print("  (skipped: no ICEBERG_TEST_REST)")
        return
    var catalog = rest_write_catalog()
    var schema = Schema.parse(WRITE_SCHEMA)
    var name = String("rest_delete_a")
    _ = catalog.create_table(
        String("wr"),
        name,
        schema,
        PartitionSpec.unpartitioned(),
        Dict[String, String](),
        3,
    )
    var batches = List[RecordBatch]()
    batches.append(write_batch(schema, 0, 12))
    _ = catalog.append(String("wr"), name, batches)
    assert_equal(
        catalog.load_table(String("wr"), name).scan().to_table().num_rows(), 12
    )

    # Merge-on-read, so the rows stay put and a deletion vector records them.
    var after = catalog.delete_where(
        String("wr"), name, String('["=","region","eu"]'), MODE_MERGE_ON_READ
    )
    assert_equal(after.metadata.current_snapshot().operation(), "delete")
    var back = catalog.load_table(String("wr"), name)
    assert_equal(back.scan().to_table().num_rows(), 9)
    # One batch, so one data file, so one vector — with all three positions.
    var deletes = delete_files_of(back)
    assert_equal(len(deletes), 1)
    assert_true(deletes[0].is_deletion_vector())
    assert_equal(deletes[0].record_count, 3)

    # And an overwrite on top of the deletes, which rewrites what is left.
    var fresh = List[RecordBatch]()
    fresh.append(write_batch(schema, 50, 2))
    var done = catalog.overwrite(String("wr"), name, fresh)
    assert_equal(done.metadata.current_snapshot().operation(), "overwrite")
    var final = catalog.load_table(String("wr"), name)
    assert_equal(final.scan().to_table().num_rows(), 2)
    assert_equal(len(delete_files_of(final)), 0)


def test_rest_commit_recovers_from_5xx_with_idempotency_key() raises:
    """Applied, then 500 — and the retry replays the success.

    This is what the `Idempotency-Key` header is for, and why the REST spec
    has asked for it since 1.11.0. The mock applies this table's commit,
    records the answer under the key, and *then* returns 500. The HTTP client
    repeats the request — it may, precisely because the key is on it — and the
    server replays the recorded 200 instead of committing a second time.

    So the assertion is not just that the append succeeds: it is that the
    table ends up with **one** snapshot and six rows, not two snapshots and
    twelve.
    """
    if getenv("ICEBERG_TEST_REST", "") == "":
        print("  (skipped: no ICEBERG_TEST_REST)")
        return
    var catalog = rest_write_catalog()
    var schema = Schema.parse(WRITE_SCHEMA)
    var name = String("unknown_state_a")
    _ = catalog.create_table(
        String("wr"), name, schema, PartitionSpec.unpartitioned()
    )
    var batches = List[RecordBatch]()
    batches.append(write_batch(schema, 0, 6))
    var after = catalog.append(String("wr"), name, batches)
    assert_equal(
        len(after.metadata.snapshots), 1, "the replayed answer, not a re-commit"
    )
    var back = catalog.load_table(String("wr"), name)
    assert_equal(len(back.metadata.snapshots), 1, "exactly one snapshot")
    assert_equal(back.scan().to_table().num_rows(), 6, "no duplicated rows")


def test_rest_commit_state_unknown_on_5xx() raises:
    """A server that 5xxes and does *not* deduplicate on the key.

    `always_5xx` applies the first commit and then answers 500 to it and to
    every repeat, recording nothing. Every attempt fails the same way, and the
    client is left in exactly the state the spec calls `CommitStateUnknown`:
    the commit may or may not have landed — here it did — and the only honest
    thing to do is say so and let the caller reload.
    """
    if getenv("ICEBERG_TEST_REST", "") == "":
        print("  (skipped: no ICEBERG_TEST_REST)")
        return
    var catalog = rest_write_catalog()
    var schema = Schema.parse(WRITE_SCHEMA)
    var name = String("always_5xx_a")
    _ = catalog.create_table(
        String("wr"), name, schema, PartitionSpec.unpartitioned()
    )
    var batches = List[RecordBatch]()
    batches.append(write_batch(schema, 0, 6))
    var raised = String("")
    try:
        _ = catalog.append(String("wr"), name, batches)
    except e:
        raised = String(e)
    assert_true(
        "CommitStateUnknown" in raised,
        "a 5xx the server will not deduplicate is reported as unknown state: "
        + raised,
    )
    # And it really is unknown: the server had applied it.
    assert_equal(
        catalog.load_table(String("wr"), name).scan().to_table().num_rows(), 6
    )


def test_s3_write_round_trips() raises:
    """Create, append and read back entirely over `s3://`.

    MinIO verifies the SigV4 signatures, so every PUT here is a real signed
    request. The commit itself is *not* safe over an object store — there is
    no atomic create-if-absent to lose a race against — which is exactly what
    the spec says about filesystem tables and why this only ever has one
    writer.
    """
    if _s3_warehouse() == "":
        print("SKIP test_s3_write_round_trips: no ICEBERG_TEST_S3")
        return
    var prefix = getenv("ICEBERG_TEST_S3_PREFIX", "")
    if prefix == "":
        return
    var io = FileIO.local()
    io.set(String("s3.endpoint"), getenv("AWS_ENDPOINT_URL_S3", ""))
    io.set(String("s3.access-key-id"), getenv("AWS_ACCESS_KEY_ID", ""))
    io.set(String("s3.secret-access-key"), getenv("AWS_SECRET_ACCESS_KEY", ""))
    io.set(String("s3.region"), String("us-east-1"))
    var warehouse = prefix + "written"
    var catalog = FilesystemCatalog(warehouse, io^)
    var schema = Schema.parse(WRITE_SCHEMA)
    var spec = PartitionSpec(
        0,
        [
            PartitionField.single(
                2, 1000, String("region"), parse_transform("identity")
            )
        ],
    )
    # A fresh table name each run: an object store has no atomic create, so a
    # leftover from a previous run would be indistinguishable from a race.
    var name = String("t") + String(now_ms())
    var table = catalog.create_table(String("db"), name, schema, spec)
    assert_true(table.metadata.location.startswith("s3://"))
    for b in range(2):
        var batches = List[RecordBatch]()
        batches.append(write_batch(schema, b * 6, 6))
        var tx = table.new_append()
        tx.add_batches(batches)
        assert_equal(tx.commit(), 6)
        table.refresh()
    assert_equal(len(table.metadata.snapshots), 2)

    var back = catalog.load_table(String("db"), name)
    var rows = back.scan().to_table()
    assert_equal(rows.num_rows(), 12)
    for r in range(rows.num_rows()):
        var id = Int(rows.value(r, 0).i)
        assert_equal(rows.value(r, 1).s, write_region(id))
    var tasks = back.scan().plan_files()
    for k in range(len(tasks)):
        assert_true(
            tasks[k].data_file.file_path.startswith("s3://"),
            tasks[k].data_file.file_path,
        )
    # And a partition filter still prunes over the network.
    var eu = back.scan().filter('["=","region","eu"]').to_table()
    assert_true(eu.num_rows() > 0)
    for r in range(eu.num_rows()):
        assert_equal(eu.value(r, 1).s, "eu")


def _s3_hadoop_scheme_round_trip(scheme: String) raises:
    """Create, append twice, reload and scan a table whose warehouse is
    spelled `<scheme>://` (`s3a`, `s3n`). The store lists its keys back as
    `s3://`, which must not keep the catalog from finding its own metadata;
    the locations it writes keep the warehouse's spelling (#135)."""
    var prefix = getenv("ICEBERG_TEST_S3_PREFIX", "")
    if prefix == "":
        print("SKIP test_s3_" + scheme + "_round_trips: no MinIO")
        return
    assert_true(prefix.startswith("s3://"))
    var warehouse = (
        prefix.replace("s3://", scheme + "://")
        + scheme
        + "-"
        + String(now_ms())
    )
    var catalog = FilesystemCatalog(warehouse, _orph_s3_io())
    var schema = Schema.parse(WRITE_SCHEMA)
    var table = catalog.create_table(
        String("db"), String("t"), schema, PartitionSpec.unpartitioned()
    )
    assert_true(
        table.metadata.location.startswith(scheme + "://"),
        table.metadata.location,
    )
    for b in range(2):
        var tx = table.new_append()
        tx.add_batches([write_batch(schema, b * 6, 6)])
        assert_equal(tx.commit(), 6)
        table.refresh()
    assert_equal(len(table.metadata.snapshots), 2)

    var back = catalog.load_table(String("db"), String("t"))
    assert_equal(back.metadata_location, table.metadata_location)
    assert_true(back.metadata_location.startswith(scheme + "://"))
    assert_equal(len(back.metadata.snapshots), 2)
    var rows = back.scan().to_table()
    assert_equal(rows.num_rows(), 12)
    for r in range(rows.num_rows()):
        var id = Int(rows.value(r, 0).i)
        assert_equal(rows.value(r, 1).s, write_region(id))
    var tasks = back.scan().plan_files()
    for k in range(len(tasks)):
        assert_true(
            tasks[k].data_file.file_path.startswith(scheme + "://"),
            tasks[k].data_file.file_path,
        )
    assert_true(catalog.table_exists(String("db"), String("t")))
    var tables = catalog.list_tables(String("db"))
    assert_equal(len(tables), 1)
    assert_equal(tables[0], "t")
    var namespaces = catalog.list_namespaces()
    assert_equal(len(namespaces), 1)
    assert_equal(namespaces[0], "db")


def test_s3_s3a_round_trips() raises:
    _s3_hadoop_scheme_round_trip(String("s3a"))


def test_s3_s3n_round_trips() raises:
    _s3_hadoop_scheme_round_trip(String("s3n"))


def test_rest_commit_rejects_a_stale_requirement() raises:
    if getenv("ICEBERG_TEST_REST", "") == "":
        print("  (skipped: no ICEBERG_TEST_REST)")
        return
    var catalog = rest_write_catalog()
    var schema = Schema.parse(WRITE_SCHEMA)
    var name = String("requirements")
    var created = catalog.create_table(
        String("wr"), name, schema, PartitionSpec.unpartitioned()
    )
    # A hand-built body whose `assert-table-uuid` is wrong must be refused,
    # which is what proves the server is checking rather than accepting.
    var files = write_data_files(
        created.io,
        created.metadata.location,
        [write_batch(schema, 0, 3)],
        schema,
        PartitionSpec.unpartitioned(),
        0,
        WriteOptions(),
    )
    var result = prepare_append(
        created.io, created.metadata, files^, Dict[String, String]()
    )
    var stale = created.metadata.copy()
    stale.table_uuid = String("00000000-0000-4000-8000-000000000000")
    var body = commit_append_body(String("wr"), name, stale, result)
    var headers = catalog.config.headers()
    var resp = catalog.client.post(
        catalog.config.commit_table_url(String("wr"), name),
        body.as_bytes(),
        headers,
    )
    assert_equal(resp.status, 409, "a wrong table uuid is a conflict")
    assert_true("assert-table-uuid" in resp.text(), resp.text())


# ══ delete, overwrite, and the manifest maintenance they need ═══════════════
# Every table below is written by this library, deleted from by this library,
# and read back through the scan path. The *external* gate — PyIceberg 0.11.1
# and DuckDB 1.5.5 reading the same tables — is tools/verify_written.py.
def delete_table(
    scenario: String,
    shape: String,
    format_version: Int,
    mode: String = String(""),
) raises -> Table:
    """Three appends of six rows (ids 0..17), then whatever the test does."""
    var table = build_written_table(scenario, shape, format_version)
    if mode != "":
        table.metadata.properties[PROP_DELETE_MODE] = mode
    return table^


def ids_of(table: Table) raises -> List[Int64]:
    var rows = table.scan().select([String("id")]).to_table()
    var out = List[Int64]()
    for r in range(rows.num_rows()):
        out.append(rows.value(r, 0).i)
    return out^


def has_id(ids: List[Int64], v: Int64) -> Bool:
    for k in range(len(ids)):
        if ids[k] == v:
            return True
    return False


def delete_files_of(table: Table) raises -> List[DataFile]:
    var out = List[DataFile]()
    var tasks = table.scan().plan_files()
    var seen = List[String]()
    for k in range(len(tasks)):
        for j in range(len(tasks[k].delete_files)):
            # A single Puffin file holds one vector per data file, so the
            # identity of a delete *file entry* is path plus offset.
            var path = (
                tasks[k].delete_files[j].file_path
                + "@"
                + String(tasks[k].delete_files[j].content_offset)
            )
            var dup = False
            for i in range(len(seen)):
                if seen[i] == path:
                    dup = True
                    break
            if dup:
                continue
            seen.append(path^)
            out.append(tasks[k].delete_files[j].copy())
    return out^


def test_delete_mode_defaults_to_copy_on_write() raises:
    var props = Dict[String, String]()
    assert_equal(delete_mode_of(props), MODE_COPY_ON_WRITE)
    props[PROP_DELETE_MODE] = String("merge-on-read")
    assert_equal(delete_mode_of(props), MODE_MERGE_ON_READ)
    props[PROP_DELETE_MODE] = String("Copy-On-Write")
    assert_equal(delete_mode_of(props), MODE_COPY_ON_WRITE)
    props[PROP_DELETE_MODE] = String("whatever")
    with assert_raises():
        _ = delete_mode_of(props)


def test_merge_on_read_delete_writes_deletion_vectors() raises:
    """Format v3 merge-on-read: one Puffin vector per data file that lost a row.

    Four `eu` rows (ids 0, 5, 10, 15) spread over the three files, so no file
    is emptied and all three get a vector.
    """
    var table = delete_table("del_mor_v3", "unpartitioned", 3)
    assert_equal(table.scan().to_table().num_rows(), 18)
    var removed = table.delete_where(
        String('["=","region","eu"]'), MODE_MERGE_ON_READ
    )
    assert_equal(removed, 4)
    table.refresh()
    var ids = ids_of(table)
    assert_equal(len(ids), 14)
    for v in [Int64(0), Int64(5), Int64(10), Int64(15)]:
        assert_false(has_id(ids, v), "id " + String(v) + " is deleted")

    # Three vectors, in one Puffin file, each pointing at its data file.
    var deletes = delete_files_of(table)
    assert_equal(len(deletes), 3)
    var puffin = String("")
    var total: Int64 = 0
    for k in range(len(deletes)):
        assert_true(deletes[k].is_deletion_vector())
        assert_equal(deletes[k].file_format.lower(), "puffin")
        assert_equal(deletes[k].content, 1)
        assert_true(deletes[k].has_referenced_data_file)
        assert_true(deletes[k].has_content_offset)
        assert_true(deletes[k].has_content_size_in_bytes)
        total += deletes[k].record_count
        if puffin == "":
            puffin = deletes[k].file_path
        assert_equal(deletes[k].file_path, puffin, "one Puffin file per commit")
    assert_equal(total, 4)

    # The footer agrees with the manifest, byte for byte.
    var pf = PuffinFile.open(table.io, puffin)
    assert_equal(len(pf.blobs), 3)
    for k in range(len(deletes)):
        var found = False
        for b in range(len(pf.blobs)):
            if pf.blobs[b].offset != deletes[k].content_offset:
                continue
            found = True
            assert_equal(pf.blobs[b].length, deletes[k].content_size_in_bytes)
            assert_equal(
                pf.blobs[b].referenced_data_file(),
                deletes[k].referenced_data_file,
            )
            assert_equal(pf.blobs[b].cardinality(), deletes[k].record_count)
            assert_equal(pf.blobs[b].compression_codec, "")
            assert_equal(pf.blobs[b].snapshot_id, -1)
            assert_equal(pf.blobs[b].sequence_number, -1)
        assert_true(found, "every vector is in the footer")

    var snap = table.metadata.current_snapshot()
    assert_equal(snap.operation(), "delete")
    assert_equal(snap.summary_int(String("added-delete-files"), -1), 3)
    assert_equal(snap.summary_int(String("added-dvs"), -1), 3)
    assert_equal(snap.summary_int(String("added-position-deletes"), -1), 4)
    assert_equal(snap.summary_int(String("total-delete-files"), -1), 3)
    assert_equal(snap.summary_int(String("total-position-deletes"), -1), 4)
    assert_equal(snap.summary_int(String("total-data-files"), -1), 3)
    assert_equal(snap.summary_int(String("total-records"), -1), 18)


def test_merge_on_read_delete_writes_position_deletes() raises:
    """Format v2 merge-on-read: a Parquet file of (file_path, pos), sorted."""
    var table = delete_table("del_mor_v2", "unpartitioned", 2)
    var removed = table.delete_where(
        String('["=","region","eu"]'), MODE_MERGE_ON_READ
    )
    assert_equal(removed, 4)
    table.refresh()
    assert_equal(len(ids_of(table)), 14)

    var deletes = delete_files_of(table)
    assert_equal(len(deletes), 1, "one file per partition, and there is one")
    assert_equal(deletes[0].file_format.lower(), "parquet")
    assert_equal(deletes[0].content, 1)
    assert_equal(deletes[0].record_count, 4)
    assert_false(deletes[0].has_referenced_data_file)
    assert_false(deletes[0].has_sort_order_id)
    assert_true("position-deletes" in deletes[0].file_path)

    var snap = table.metadata.current_snapshot()
    assert_equal(snap.operation(), "delete")
    assert_equal(snap.summary_int(String("added-delete-files"), -1), 1)
    assert_equal(snap.summary_int(String("added-position-deletes"), -1), 4)
    assert_equal(snap.summary_int(String("added-position-delete-files"), -1), 1)
    assert_equal(snap.summary_int(String("total-position-deletes"), -1), 4)


def test_a_second_delete_merges_the_deletion_vector() raises:
    """The spec's rule: a new vector absorbs every prior position delete for
    its data file, and the vector it replaces is marked DELETED."""
    var table = delete_table("del_mor_twice", "unpartitioned", 3)
    _ = table.delete_where(String('["=","id",0]'), MODE_MERGE_ON_READ)
    table.refresh()
    var first = delete_files_of(table)
    assert_equal(len(first), 1)
    assert_equal(first[0].record_count, 1)
    assert_equal(len(ids_of(table)), 17)

    _ = table.delete_where(String('["=","id",3]'), MODE_MERGE_ON_READ)
    table.refresh()
    var second = delete_files_of(table)
    assert_equal(len(second), 1, "the old vector is gone, not applied twice")
    assert_equal(second[0].record_count, 2, "the new vector absorbed the old")
    assert_true(second[0].file_path != first[0].file_path)
    var ids = ids_of(table)
    assert_equal(len(ids), 16)
    assert_false(has_id(ids, 0))
    assert_false(has_id(ids, 3))
    assert_true(has_id(ids, 1))

    var snap = table.metadata.current_snapshot()
    assert_equal(snap.summary_int(String("removed-dvs"), -1), 1)
    assert_equal(snap.summary_int(String("removed-delete-files"), -1), 1)
    assert_equal(snap.summary_int(String("total-delete-files"), -1), 1)
    assert_equal(snap.summary_int(String("total-position-deletes"), -1), 2)


def test_copy_on_write_delete_rewrites_the_file() raises:
    """The default mode: no delete file anywhere, the originals DELETED."""
    var table = delete_table("del_cow_v2", "unpartitioned", 2)
    var removed = table.delete_where(String('["=","region","eu"]'))
    assert_equal(removed, 4)
    table.refresh()
    var ids = ids_of(table)
    assert_equal(len(ids), 14)
    assert_false(has_id(ids, 5))
    assert_equal(len(delete_files_of(table)), 0, "copy-on-write leaves none")
    assert_equal(len(table.scan().plan_files()), 3, "three rewritten files")

    var snap = table.metadata.current_snapshot()
    assert_equal(snap.operation(), "overwrite")
    assert_equal(snap.summary_int(String("added-data-files"), -1), 3)
    assert_equal(snap.summary_int(String("added-records"), -1), 14)
    assert_equal(snap.summary_int(String("deleted-data-files"), -1), 3)
    assert_equal(snap.summary_int(String("deleted-records"), -1), 18)
    assert_equal(snap.summary_int(String("total-data-files"), -1), 3)
    assert_equal(snap.summary_int(String("total-records"), -1), 14)
    assert_equal(snap.summary_int(String("total-delete-files"), -1), 0)


def test_metadata_delete_removes_whole_files() raises:
    """A filter the partitioning already answers: no data file is read and
    none is rewritten — the matching files are simply marked DELETED."""
    var table = delete_table("del_meta", "ident", 2)
    var before = len(table.scan().plan_files())
    var removed = table.delete_where(String('["=","region","eu"]'))
    assert_equal(removed, 4)
    table.refresh()
    var ids = ids_of(table)
    assert_equal(len(ids), 14)
    assert_false(has_id(ids, 0))
    var snap = table.metadata.current_snapshot()
    assert_equal(
        snap.operation(), "delete", "nothing was added, so it is a delete"
    )
    assert_equal(snap.summary_int(String("deleted-records"), -1), 4)
    assert_equal(snap.summary_int(String("total-records"), -1), 14)
    assert_true(len(table.scan().plan_files()) < before)


def test_delete_everything_leaves_an_empty_table() raises:
    """Every manifest ends up with nothing live, so none is written at all."""
    var table = delete_table("del_all", "unpartitioned", 3)
    var removed = table.delete_where(String('["true"]'), MODE_MERGE_ON_READ)
    assert_equal(removed, 18)
    table.refresh()
    assert_equal(table.scan().to_table().num_rows(), 0)
    assert_equal(len(table.scan().plan_files()), 0)
    var snap = table.metadata.current_snapshot()
    assert_equal(snap.summary_int(String("total-records"), -1), 0)
    assert_equal(snap.summary_int(String("total-data-files"), -1), 0)
    assert_equal(snap.summary_int(String("total-delete-files"), -1), 0)


def test_delete_preserves_row_lineage() raises:
    """Format v3: a merge-on-read delete moves no row, so every surviving
    `_row_id` is the one the append assigned."""
    var table = delete_table("del_lineage", "unpartitioned", 3)
    var before = (
        table.scan().select([String("id"), String("_row_id")]).to_table()
    )
    var want = Dict[Int64, Int64]()
    for r in range(before.num_rows()):
        want[before.value(r, 0).i] = before.value(r, 1).i
    _ = table.delete_where(String('["=","region","eu"]'), MODE_MERGE_ON_READ)
    table.refresh()
    var after = (
        table.scan().select([String("id"), String("_row_id")]).to_table()
    )
    assert_equal(after.num_rows(), 14)
    for r in range(after.num_rows()):
        var id = after.value(r, 0).i
        assert_equal(
            after.value(r, 1).i, want[id], "_row_id of id " + String(id)
        )
    assert_equal(table.metadata.next_row_id, 18)


def test_overwrite_replaces_the_whole_table() raises:
    var table = delete_table("ovw_all", "unpartitioned", 2)
    var schema = Schema.parse(WRITE_SCHEMA)
    var batches = List[RecordBatch]()
    batches.append(write_batch(schema, 100, 3))
    var added = table.overwrite(batches)
    assert_equal(added, 3)
    table.refresh()
    var ids = ids_of(table)
    assert_equal(len(ids), 3)
    assert_true(has_id(ids, 100))
    assert_false(has_id(ids, 0))
    var snap = table.metadata.current_snapshot()
    assert_equal(snap.operation(), "overwrite")
    assert_equal(snap.summary_int(String("added-data-files"), -1), 1)
    assert_equal(snap.summary_int(String("deleted-data-files"), -1), 3)
    assert_equal(snap.summary_int(String("total-records"), -1), 3)
    assert_equal(snap.summary_int(String("total-data-files"), -1), 1)


def test_overwrite_with_a_filter() raises:
    """Only the matching rows go; the rest of each file is rewritten."""
    var table = delete_table("ovw_filter", "unpartitioned", 3)
    var schema = Schema.parse(WRITE_SCHEMA)
    var batches = List[RecordBatch]()
    batches.append(write_batch(schema, 200, 2))
    var added = table.overwrite(batches, String('[">","id",11]'))
    assert_equal(added, 2)
    table.refresh()
    var ids = ids_of(table)
    assert_equal(len(ids), 14, "12 kept, 6 deleted, 2 added")
    assert_true(has_id(ids, 11))
    assert_false(has_id(ids, 12))
    assert_true(has_id(ids, 200))
    assert_equal(table.metadata.current_snapshot().operation(), "overwrite")


def test_dynamic_partition_overwrite_touches_only_its_partitions() raises:
    """The partitions the new rows land in are replaced; the others are not."""
    var table = delete_table("ovw_dynamic", "ident", 2)
    var schema = Schema.parse(WRITE_SCHEMA)
    # ids 0 and 5 are both `eu`; this replaces that partition with one row.
    var region = ColumnBuilder.of(schema, 2)
    var ids_b = ColumnBuilder.of(schema, 1)
    var amount = ColumnBuilder.of(schema, 3)
    var ts = ColumnBuilder.of(schema, 4)
    var ok = ColumnBuilder.of(schema, 5)
    ids_b.add(Datum.long_(Int64(900)))
    region.add(Datum.string_(String("eu")))
    amount.add(Datum.double_(1.0))
    ts.add(Datum.integral(ts.kind, WRITE_DAY * WRITE_MICROS_PER_DAY))
    ok.add(Datum.bool_(True))
    var batches = List[RecordBatch]()
    batches.append(batch_of([ids_b^, region^, amount^, ts^, ok^]))
    var added = table.dynamic_partition_overwrite(batches)
    assert_equal(added, 1)
    table.refresh()
    var ids = ids_of(table)
    assert_equal(len(ids), 15, "18 - 4 eu rows + 1")
    assert_true(has_id(ids, 900))
    assert_false(has_id(ids, 0))
    assert_true(has_id(ids, 1), "the `us` partition is untouched")
    var eu = table.scan().filter('["=","region","eu"]').to_table().num_rows()
    assert_equal(eu, 1)


def _paths_in(table: Table, region: String) raises -> List[String]:
    """The data files of one `region` partition of an `ident` table."""
    var tasks = (
        table.scan()
        .filter(String('["=","region","') + region + '"]')
        .plan_files()
    )
    var out = List[String]()
    for k in range(len(tasks)):
        out.append(tasks[k].data_file.file_path)
    return out^


def _rows_in(table: Table, region: String) raises -> Int:
    return (
        table.scan()
        .filter(String('["=","region","') + region + '"]')
        .to_table()
        .num_rows()
    )


def test_a_removal_planned_on_a_stale_snapshot_is_refused() raises:
    """Writer B plans to remove the `eu` and `us` files; writer A replaces
    `eu` first. B's retry with the same changes is refused whole, rather than
    removing `us` and keeping both writers' `eu` rows (#83), and a removal of
    files that are all current still commits."""
    var a = build_written_table("stale_removal", "ident", 2)
    var b = Table.load_local(dirname(dirname(a.metadata_location)))
    var eu = _paths_in(b, "eu")
    var us = _paths_in(b, "us")
    assert_true(len(eu) > 0 and len(us) > 0)
    var stale = FileChanges()
    for k in range(len(eu)):
        stale.removed.append(eu[k])
    for k in range(len(us)):
        stale.removed.append(us[k])
    # A path named twice counts once.
    stale.removed.append(us[0])

    var schema = Schema.parse(WRITE_SCHEMA)
    var one = List[RecordBatch]()
    one.append(write_batch(schema, 100, 1))  # id 100 is `eu`
    _ = a.dynamic_partition_overwrite(one)
    b.refresh()
    var before = len(b.metadata.snapshots)
    var refused = False
    try:
        _ = prepare_commit(
            b.io, b.metadata, OP_DELETE, stale.copy(), Dict[String, String]()
        )
    except e:
        refused = True
        assert_true(is_stale_removal(e), String(e))
        var want = String(len(eu)) + " of the " + String(len(eu) + len(us))
        assert_true(want in String(e), String(e))
    assert_true(refused, "a partly stale removal must not commit")
    b.refresh()
    assert_equal(len(b.metadata.snapshots), before)
    assert_equal(_rows_in(b, "eu"), 1, "A's eu row, and only it")
    assert_true(_rows_in(b, "us") > 0, "us is untouched")

    # Only stale files: refused the same way.
    var gone = FileChanges()
    gone.removed = eu.copy()
    with assert_raises(contains="missing required files to delete"):
        _ = prepare_commit(
            b.io, b.metadata, OP_DELETE, gone^, Dict[String, String]()
        )

    # All current: commits, and A's eu row stays.
    var fresh = FileChanges()
    fresh.removed = us.copy()
    b.commit(
        prepare_commit(
            b.io, b.metadata, OP_DELETE, fresh^, Dict[String, String]()
        )
    )
    b.refresh()
    assert_equal(_rows_in(b, "us"), 0)
    assert_equal(_rows_in(b, "eu"), 1)
    assert_equal(
        b.metadata.current_snapshot().summary_int(
            String("deleted-data-files"), -1
        ),
        Int64(len(us)),
    )


def test_is_stale_removal_ignores_other_errors() raises:
    assert_false(
        is_stale_removal(
            Error("iceberg: 2 writers claimed version 4; reload and retry")
        )
    )
    assert_true(
        is_stale_removal(
            Error(
                "orca: can't commit: iceberg: missing required files to"
                " delete: 1 of the 2 files"
            )
        )
    )


def _id_partitioned_table(scenario: String, appends: Int) raises -> Table:
    """`appends` one-row appends to a table partitioned by `identity(id)`:
    one manifest per append, each over a partition of its own."""
    var catalog = fresh_catalog(scenario)
    var schema = Schema.parse(WRITE_SCHEMA)
    var spec = PartitionSpec(
        0,
        [
            PartitionField.single(
                1, 1000, String("id"), parse_transform("identity")
            )
        ],
    )
    var table = catalog.create_table(
        String("db"), String("t"), schema, spec, Dict[String, String](), 2
    )
    for k in range(appends):
        _append_rows(table, k, 1)
    return table^


def _live_paths(table: Table, metadata: TableMetadata) raises -> List[String]:
    var tasks = TableScan(metadata.copy(), table.io.copy()).plan_files()
    var out = List[String]()
    for k in range(len(tasks)):
        out.append(tasks[k].data_file.file_path)
    sort(out)
    return out^


def test_a_removal_opens_only_the_manifests_that_can_hold_it() raises:
    """Removing one partition's file from a table of twelve manifests opens
    the manifest list and the one manifest whose summary admits it (#82),
    and commits exactly what opening all twelve would."""
    var table = _id_partitioned_table("skip_manifests", 12)
    var manifests = read_manifest_list_io(
        table.io, table.metadata.current_snapshot().manifest_list
    )
    assert_equal(len(manifests), 12)
    var tasks = table.scan().filter(String('["=","id",5]')).plan_files()
    assert_equal(len(tasks), 1)

    var plain = FileChanges()
    plain.removed.append(tasks[0].data_file.file_path)
    table.io.reset_counts()
    var opened_all = prepare_commit(
        table.io, table.metadata, OP_DELETE, plain^, Dict[String, String]()
    )
    assert_equal(table.io.counts().reads, 13, "the list and every manifest")

    var hinted = FileChanges()
    hinted.remove(tasks[0].data_file, tasks[0].spec_id)
    table.io.reset_counts()
    var skipped = prepare_commit(
        table.io, table.metadata, OP_DELETE, hinted^, Dict[String, String]()
    )
    assert_equal(table.io.counts().reads, 2, "the list and one manifest")

    var a = _live_paths(table, opened_all.metadata)
    var b = _live_paths(table, skipped.metadata)
    assert_equal(len(a), 11)
    assert_equal(len(a), len(b))
    for k in range(len(a)):
        assert_equal(a[k], b[k])
    var sa = opened_all.metadata.current_snapshot()
    var sb = skipped.metadata.current_snapshot()
    var keys: List[String] = [
        "deleted-data-files",
        "deleted-records",
        "total-records",
        "total-data-files",
        "changed-partition-count",
    ]
    for key in keys:
        assert_equal(sa.summary_int(key, -1), sb.summary_int(key, -1), key)
    table.commit(skipped)
    table.refresh()
    var ids = ids_of(table)
    assert_equal(len(ids), 11)
    assert_false(has_id(ids, 5))


def test_a_skipped_manifest_cannot_make_a_stale_removal_pass() raises:
    """A removed file whose partition no summary admits is not current: a
    wrong partition is refused as a stale removal, never half-applied, and a
    removed path without a partition makes the commit open everything."""
    var table = _id_partitioned_table("skip_agrees", 6)
    var tasks = table.scan().filter(String('["=","id",2]')).plan_files()
    var wrong = FileChanges()
    var lie = List[Datum]()
    lie.append(Datum.long_(Int64(99)))
    wrong.removed.append(tasks[0].data_file.file_path)
    wrong.removed_files.append(
        RemovedFile(tasks[0].data_file.file_path, tasks[0].spec_id, lie^)
    )
    with assert_raises(contains="missing required files to delete"):
        _ = prepare_commit(
            table.io, table.metadata, OP_DELETE, wrong^, Dict[String, String]()
        )

    # Two removed, one without a partition: nothing is skipped.
    var other = table.scan().filter(String('["=","id",4]')).plan_files()
    var mixed = FileChanges()
    mixed.remove(tasks[0].data_file, tasks[0].spec_id)
    mixed.removed.append(other[0].data_file.file_path)
    table.io.reset_counts()
    var result = prepare_commit(
        table.io, table.metadata, OP_DELETE, mixed^, Dict[String, String]()
    )
    assert_equal(table.io.counts().reads, 7)
    assert_equal(len(_live_paths(table, result.metadata)), 4)


def test_rewritten_manifests_keep_their_sequence_numbers() raises:
    """Inheritance is ADDED-only, so an EXISTING entry a rewrite carries has
    to spell its numbers out or its rows get re-dated — which would silently
    change which deletes apply to it."""
    var table = delete_table("del_seq", "unpartitioned", 3)
    var before = table.scan().plan_files()
    var was = Dict[String, Int64]()
    for k in range(len(before)):
        was[before[k].data_file.file_path] = before[k].data_sequence_number
    _ = table.delete_where(String('["=","id",7]'), MODE_MERGE_ON_READ)
    table.refresh()
    var after = table.scan().plan_files()
    assert_equal(len(after), 3)
    for k in range(len(after)):
        assert_equal(
            after[k].data_sequence_number,
            was[after[k].data_file.file_path],
            "sequence number of " + basename(after[k].data_file.file_path),
        )


def test_equality_deletes_delete_by_value() raises:
    """A v2 equality delete file: values, not positions.

    PyIceberg 0.11.1 cannot plan equality deletes at all, so this library's
    own reader is the check here and DuckDB 1.5.5 is the external one, in
    tools/verify_written.py.
    """
    var table = delete_table("del_equality", "unpartitioned", 2)
    var schema = Schema.parse(WRITE_SCHEMA)
    var ids = ColumnBuilder.of(schema, 1)
    ids.add(Datum.long_(Int64(2)))
    ids.add(Datum.long_(Int64(9)))
    ids.add(Datum.long_(Int64(16)))
    var rows = batch_of([ids^])
    var written = table.delete_by_equality(rows, [1])
    assert_equal(written, 3)
    table.refresh()
    var left = ids_of(table)
    assert_equal(len(left), 15)
    assert_false(has_id(left, 2))
    assert_false(has_id(left, 9))
    assert_false(has_id(left, 16))
    assert_true(has_id(left, 3))

    var deletes = delete_files_of(table)
    assert_equal(len(deletes), 1)
    assert_true(deletes[0].is_equality_delete())
    assert_equal(deletes[0].record_count, 3)
    assert_equal(len(deletes[0].equality_ids), 1)
    assert_equal(deletes[0].equality_ids[0], 1)
    assert_equal(deletes[0].file_format.lower(), "parquet")

    var snap = table.metadata.current_snapshot()
    assert_equal(snap.operation(), "delete")
    assert_equal(snap.summary_int(String("added-equality-deletes"), -1), 3)
    assert_equal(snap.summary_int(String("added-equality-delete-files"), -1), 1)
    assert_equal(snap.summary_int(String("total-equality-deletes"), -1), 3)
    # Rows are not moved, so the data files still hold all eighteen.
    assert_equal(snap.summary_int(String("total-records"), -1), 18)


def test_equality_deletes_are_refused_where_they_do_not_belong() raises:
    var v3 = delete_table("del_eq_v3", "unpartitioned", 3)
    var schema = Schema.parse(WRITE_SCHEMA)
    var ids = ColumnBuilder.of(schema, 1)
    ids.add(Datum.long_(Int64(2)))
    var rows = batch_of([ids^])
    with assert_raises():
        _ = v3.delete_by_equality(rows, [1])
    var part = delete_table("del_eq_part", "ident", 2)
    var more = ColumnBuilder.of(schema, 1)
    more.add(Datum.long_(Int64(2)))
    var rows2 = batch_of([more^])
    with assert_raises():
        _ = part.delete_by_equality(rows2, [1])


def test_expire_snapshots_removes_the_files_nothing_points_at() raises:
    """A copy-on-write delete orphans the files it rewrote — but only once
    the snapshots that still list them are gone."""
    var table = delete_table("expire", "unpartitioned", 2)
    var originals = List[String]()
    var before = table.scan().plan_files()
    for k in range(len(before)):
        originals.append(before[k].data_file.file_path)
    _ = table.delete_where(String('["=","region","eu"]'))
    table.refresh()
    assert_equal(len(table.metadata.snapshots), 4)
    var live = List[String]()
    var after = table.scan().plan_files()
    for k in range(len(after)):
        live.append(after[k].data_file.file_path)
    assert_equal(len(live), 3)

    # A dry run decides and reports, and changes nothing at all.
    var dry = table.expire_snapshots(-1, 1, True)
    assert_equal(len(dry.expired), 3)
    assert_true(dry.dry_run)
    assert_true(dry.total_deleted() > 0)
    for k in range(len(dry.deleted_files)):
        assert_true(
            table.io.exists(dry.deleted_files[k]), "a dry run deletes nothing"
        )
    for k in range(len(live)):
        var doomed = False
        for j in range(len(dry.deleted_files)):
            if dry.deleted_files[j] == live[k]:
                doomed = True
        assert_false(doomed, "a live data file is never a candidate")
    assert_equal(len(table.metadata.snapshots), 4, "a dry run commits nothing")

    var done = table.expire_snapshots(-1, 1, False)
    assert_equal(len(done.expired), 3)
    assert_equal(len(done.retained), 1)
    table.refresh()
    assert_equal(len(table.metadata.snapshots), 1)
    assert_equal(len(table.metadata.snapshot_log), 1)
    # The rows are all still there, read through what is left.
    assert_equal(table.scan().to_table().num_rows(), 14)
    for k in range(len(live)):
        assert_true(table.io.exists(live[k]), "the live files stay")
    for k in range(len(originals)):
        assert_false(
            table.io.exists(originals[k]),
            "the rewritten original " + basename(originals[k]) + " is gone",
        )
    for k in range(len(done.deleted_manifests)):
        assert_false(table.io.exists(done.deleted_manifests[k]))


def test_expire_snapshots_keeps_what_it_is_told_to() raises:
    """`keep_last` is a floor, and the current snapshot is never a candidate."""
    var table = delete_table("expire_keep", "unpartitioned", 2)
    assert_equal(len(table.metadata.snapshots), 3)
    var kept = table.expire_snapshots(-1, 2, False)
    assert_equal(len(kept.expired), 1, "three snapshots, keep two")
    table.refresh()
    assert_equal(len(table.metadata.snapshots), 2)
    assert_equal(table.scan().to_table().num_rows(), 18)
    # Nothing older than the epoch, so nothing to do.
    var none = table.expire_snapshots(0, 1, False)
    assert_equal(len(none.expired), 0)
    table.refresh()
    assert_equal(len(table.metadata.snapshots), 2)
    # And an age cut that reaches the older of the two — one past its
    # timestamp, not at the newer one's.
    #
    # This read `snapshots[1].timestamp_ms`, which assumed the two commits
    # landed in different milliseconds. They often do not on a loaded
    # machine, and `choose_expired` compares `timestamp_ms < older_than_ms`
    # strictly, so on a tie the cut reached neither snapshot and zero expired
    # instead of one. That is the flake.
    #
    # `oldest + 1` reaches the older snapshot whatever the clock did. When the
    # timestamps do differ it is still the newer one's own timestamp that
    # spares it, exactly as before; when they tie, `keep_last = 1` is the
    # floor that stops the sweep after one — which is the other half of what
    # this test is named for. Either way exactly one goes, for a documented
    # reason rather than an accident of timing.
    var oldest = table.metadata.snapshots[0].timestamp_ms
    for k in range(1, len(table.metadata.snapshots)):
        if table.metadata.snapshots[k].timestamp_ms < oldest:
            oldest = table.metadata.snapshots[k].timestamp_ms
    var one = table.expire_snapshots(oldest + 1, 1, False)
    assert_equal(len(one.expired), 1, "the older snapshot, and only it")
    table.refresh()
    assert_equal(len(table.metadata.snapshots), 1)
    assert_equal(table.scan().to_table().num_rows(), 18)


def test_expire_snapshots_after_a_merge_on_read_delete() raises:
    """The Puffin file a superseded vector lived in goes with its snapshot,
    and the one the current snapshot uses does not."""
    var table = delete_table("expire_mor", "unpartitioned", 3)
    _ = table.delete_where(String('["=","id",0]'), MODE_MERGE_ON_READ)
    table.refresh()
    var first = delete_files_of(table)[0].file_path
    _ = table.delete_where(String('["=","id",3]'), MODE_MERGE_ON_READ)
    table.refresh()
    var second = delete_files_of(table)[0].file_path
    assert_true(first != second)
    var done = table.expire_snapshots(-1, 1, False)
    assert_equal(len(done.expired), 4)
    table.refresh()
    assert_equal(table.scan().to_table().num_rows(), 16)
    assert_false(table.io.exists(first), "the superseded vector's file goes")
    assert_true(table.io.exists(second), "the live one stays")


def _append_rows(mut table: Table, start: Int, n: Int) raises:
    var schema = Schema.parse(WRITE_SCHEMA)
    var batches = List[RecordBatch]()
    batches.append(write_batch(schema, start, n))
    var tx = table.new_append()
    tx.add_batches(batches)
    _ = tx.commit()
    table.refresh()


def _metadata_files(table: Table) raises -> Int:
    var names = table.io.list_names(dirname(table.metadata_location))
    var n = 0
    for k in range(len(names)):
        if names[k].endswith(".metadata.json"):
            n += 1
    return n


def test_expire_reads_each_manifest_list_once() raises:
    """Forty appends, one manifest each, every manifest still current: an
    expiry reads the forty lists and opens no manifest at all."""
    var table = build_written_table("expire_linear", "unpartitioned", 2, 40)
    assert_equal(len(table.metadata.snapshots), 40)
    table.io.reset_counts()
    var done = table.expire_snapshots(-1, 5, False)
    var io = table.io.counts()
    assert_equal(len(done.expired), 35)
    assert_equal(done.manifest_lists_read, 40)
    assert_equal(done.manifests_read, 0, "every manifest is still listed")
    assert_false(done.reachable)
    assert_equal(len(done.deleted_files), 0)
    assert_equal(len(done.deleted_manifests), 35, "the expired lists only")
    # The lists, the commit's own few requests, nothing per snapshot pair.
    assert_true(io.reads < 50, String("reads: ", io))
    table.refresh()
    assert_equal(len(table.metadata.snapshots), 5)
    assert_equal(table.scan().to_table().num_rows(), 240)


def test_expire_after_a_partition_is_replaced() raises:
    """A dynamic overwrite drops the replaced partition's manifests whole
    (no DELETED entries anywhere); expiry still finds those files."""
    var table = build_written_table("expire_replace", "ident", 2, 3)
    var before = table.scan().filter(String('["=","region","eu"]')).plan_files()
    var old_eu = List[String]()
    for k in range(len(before)):
        old_eu.append(before[k].data_file.file_path)
    assert_true(len(old_eu) > 0)
    var schema = Schema.parse(WRITE_SCHEMA)
    var one = List[RecordBatch]()
    one.append(write_batch(schema, 100, 1))
    _ = table.dynamic_partition_overwrite(one)
    table.refresh()
    _append_rows(table, 200, 2)
    var rows = table.scan().to_table().num_rows()
    var done = table.expire_snapshots(-1, 1, False)
    assert_equal(len(done.expired), 4)
    table.refresh()
    assert_equal(table.scan().to_table().num_rows(), rows)
    for k in range(len(old_eu)):
        assert_false(table.io.exists(old_eu[k]), "the replaced eu file goes")
    var after = table.scan().plan_files()
    for k in range(len(after)):
        assert_true(table.io.exists(after[k].data_file.file_path))


def test_expire_keeps_what_a_tag_names() raises:
    """A tag on an old snapshot keeps it and its files, and makes expiry
    open every retained manifest instead of taking the one-line shortcut."""
    var table = build_written_table("expire_tag", "unpartitioned", 2, 3)
    var tagged = table.metadata.snapshots[0].snapshot_id
    var first_files = table.scan().use_snapshot(tagged).plan_files()
    var m = table.metadata.copy()
    m.refs.append(
        SnapshotRef(
            String("v1"), tagged, String("tag"), 0, False, 0, False, 0, False
        )
    )
    table.commit_metadata(m^)
    _ = table.delete_where(String('["=","region","eu"]'))
    table.refresh()
    var done = table.expire_snapshots(-1, 1, False)
    assert_true(done.reachable)
    assert_equal(len(done.expired), 2, "the two between the tag and main")
    table.refresh()
    assert_equal(len(table.metadata.snapshots), 2)
    assert_equal(table.scan().use_snapshot(tagged).to_table().num_rows(), 6)
    for k in range(len(first_files)):
        assert_true(table.io.exists(first_files[k].data_file.file_path))
    assert_equal(table.scan().to_table().num_rows(), 14)

    # And a tag older than max-ref-age-ms goes, taking its snapshot along.
    var p = ExpirePolicy(-1, 1)
    p.max_ref_age_ms = 0
    p.now_ms = table.metadata.last_updated_ms + 1000
    var gone = table.expire(p)
    assert_equal(len(gone.removed_refs), 1)
    assert_equal(gone.removed_refs[0], "v1")
    table.refresh()
    assert_equal(len(table.metadata.snapshots), 1)
    assert_equal(table.metadata.ref_index(String("v1")), -1)
    assert_equal(table.scan().to_table().num_rows(), 14)


def test_expire_by_table_properties() raises:
    var table = build_written_table("expire_props", "unpartitioned", 2, 6)
    table.metadata.properties[
        String("history.expire.min-snapshots-to-keep")
    ] = "4"
    table.metadata.properties[
        String("history.expire.max-snapshot-age-ms")
    ] = "0"
    var done = table.expire_by_properties()
    assert_equal(len(done.expired), 2)
    table.refresh()
    assert_equal(len(table.metadata.snapshots), 4)
    # The defaults (five days) keep everything this test just wrote.
    var t2 = build_written_table("expire_props_default", "unpartitioned", 2, 3)
    assert_equal(len(t2.expire_by_properties().expired), 0)


def test_expire_never_touches_pinned_snapshots() raises:
    var table = build_written_table("expire_pins", "unpartitioned", 2, 5)
    var pinned = table.metadata.snapshots[1].snapshot_id
    var p = ExpirePolicy(-1, 1)
    p.retain.append(pinned)
    var done = table.expire(p)
    assert_equal(len(done.expired), 3)
    table.refresh()
    assert_equal(len(table.metadata.snapshots), 2)
    assert_equal(table.scan().use_snapshot(pinned).to_table().num_rows(), 12)


def test_metadata_log_is_bounded_and_old_files_deleted() raises:
    var table = build_written_table("meta_log", "unpartitioned", 2, 1)
    table.metadata.properties[
        String("write.metadata.previous-versions-max")
    ] = "3"
    table.metadata.properties[
        String("write.metadata.delete-after-commit.enabled")
    ] = "true"
    var first = table.metadata_location
    for k in range(6):
        _append_rows(table, 100 + k * 2, 2)
    assert_equal(len(table.metadata.metadata_log), 3)
    assert_false(table.io.exists(first), "the oldest metadata file is gone")
    assert_equal(_metadata_files(table), 4, "three in the log, plus current")
    for k in range(len(table.metadata.metadata_log)):
        assert_true(
            table.io.exists(table.metadata.metadata_log[k].metadata_file)
        )
    assert_equal(table.scan().to_table().num_rows(), 18)
    # A fresh load still finds the newest version.
    var again = Table.load_local(dirname(dirname(table.metadata_location)))
    assert_equal(again.metadata_location, table.metadata_location)

    # Off by default: the log is still trimmed, the files stay.
    var keep = build_written_table("meta_log_keep", "unpartitioned", 2, 1)
    keep.metadata.properties[
        String("write.metadata.previous-versions-max")
    ] = "2"
    for k in range(4):
        _append_rows(keep, 100 + k * 2, 2)
    assert_equal(len(keep.metadata.metadata_log), 2)
    assert_equal(_metadata_files(keep), 6)


def test_commit_cost_does_not_grow_with_history() raises:
    """A commit looks for one metadata version; it does not list them all."""
    var table = build_written_table("commit_flat", "unpartitioned", 2, 3)
    table.io.reset_counts()
    _append_rows(table, 100, 1)
    var early = table.io.counts()
    for k in range(30):
        _append_rows(table, 200 + k, 1)
    table.io.reset_counts()
    _append_rows(table, 300, 1)
    var late = table.io.counts()
    assert_equal(late.lists, early.lists, String(early, " vs ", late))
    assert_equal(late.requests(), early.requests(), String(early, " vs ", late))
    # Two writers on the same version: the second is refused.
    var a = Table.load_local(dirname(dirname(table.metadata_location)))
    var b = Table.load_local(dirname(dirname(table.metadata_location)))
    _append_rows(a, 400, 1)
    with assert_raises():
        b.commit_metadata(b.metadata.copy())


def test_a_commit_claims_its_version_before_writing_metadata() raises:
    """A writer that finds another's claim on its version backs out without
    writing a metadata file of it, so no reader can load a commit that
    lost (orca.mojo#164); a stale claim, from a writer that died, doesn't
    block a commit and is removed; a commit leaves no claim behind."""
    var table = build_written_table("commit_claims", "unpartitioned", 2, 3)
    var dir = dirname(table.metadata_location)
    var a = Table.load_local(dirname(dir))
    var version = next_metadata_version(a.metadata)
    var rival = join_path(dir, claim_file_name(version, now_ms()))
    a.io.write_new(rival, String("").as_bytes())
    with assert_raises(contains="claimed version"):
        a.commit_metadata(a.metadata.copy())
    assert_equal(len(metadata_files_of_version(a.io, dir, version)), 0)
    assert_equal(
        rivals_of_version(a.io, dir, version, False, String(""), now_ms()),
        1,
        "only the rival's claim is left",
    )
    assert_equal(a.metadata_location, table.metadata_location)

    a.io.delete(rival)
    var stale = join_path(
        dir, claim_file_name(version, now_ms() - 2 * CLAIM_STALE_MS)
    )
    a.io.write_new(stale, String("").as_bytes())
    a.commit_metadata(a.metadata.copy())
    assert_false(a.io.exists(stale), "the stale claim is removed")
    assert_equal(len(metadata_files_of_version(a.io, dir, version)), 1)
    var left = a.io.list_names_with_prefix(dir, zero_pad(version, 5) + "-")
    assert_equal(len(left), 1, "no claim is left: " + String(len(left)))
    assert_true(left[0].endswith(".metadata.json"))

    # A writer still on the old version is refused before it claims.
    with assert_raises(contains="another writer committed"):
        table.commit_metadata(table.metadata.copy())


def test_a_local_commit_holds_its_versions_lock() raises:
    """On local disk a writer holding the version's lock stops a commit even
    when the listing shows no claim of it, as a `readdir` running while the
    rival removes its claim may not (morca-dev/morca#531). A stale lock,
    from a writer that died, is broken; a commit leaves no lock behind; and
    a creator waits on a live lock on version 0 as on a claim."""
    var table = build_written_table("commit_lock", "unpartitioned", 2, 3)
    var dir = dirname(table.metadata_location)
    var a = Table.load_local(dirname(dir))
    var version = next_metadata_version(a.metadata)
    var lock = join_path(dir, version_lock_name(version))
    a.io.write_new(lock, String(now_ms()).as_bytes())
    with assert_raises(contains="claimed version"):
        a.commit_metadata(a.metadata.copy())
    assert_equal(len(metadata_files_of_version(a.io, dir, version)), 0)
    assert_true(a.io.exists(lock), "the rival's lock is left")
    assert_true(
        take_version_lock(a.io, dir, version, now_ms(), CLAIM_STALE_MS).busy,
        "a live lock is busy",
    )
    assert_equal(a.metadata_location, table.metadata_location)

    a.io.write_all(lock, String(now_ms() - 2 * CLAIM_STALE_MS).as_bytes())
    a.commit_metadata(a.metadata.copy())
    assert_equal(len(metadata_files_of_version(a.io, dir, version)), 1)
    var left = a.io.list_names_with_prefix(dir, zero_pad(version, 5) + ".")
    assert_equal(len(left), 0, "no lock is left: " + String(len(left)))

    var created = fresh_catalog("create-lock")
    var mdir = join_path(
        created.table_location(String("db"), String("t")), String("metadata")
    )
    makedirs(mdir, exist_ok=True)
    var zero = join_path(mdir, version_lock_name(0))
    created.io.write_new(zero, String(now_ms()).as_bytes())
    with assert_raises(contains="still creating"):
        _ = write_first_metadata(created.io, mdir, String("{}"), 200)
    assert_equal(len(metadata_files_of_version(created.io, mdir, 0)), 0)


def test_appends_merge_small_manifests() raises:
    """Merge-append: once there are min-count-to-merge small manifests they
    are folded into one, and an expiry afterwards deletes the small ones
    and no data file, opening only the merged manifest."""
    var table = build_written_table("merge_append", "ident", 2, 1)
    table.metadata.properties[
        String("commit.manifest.min-count-to-merge")
    ] = "4"
    for k in range(7):
        _append_rows(table, 100 + k * 3, 3)
    var current = read_manifest_list_io(
        table.io, table.metadata.current_snapshot().manifest_list
    )
    assert_true(len(current) < 5, String(len(current), " manifests"))
    assert_equal(table.scan().to_table().num_rows(), 6 + 21)
    var eu = table.scan().filter(String('["=","region","eu"]')).to_table()
    assert_true(eu.num_rows() > 0)
    var files = table.scan().plan_files()
    var done = table.expire_snapshots(-1, 1, False)
    assert_equal(len(done.deleted_files), 0, "every data file is live")
    assert_true(len(done.deleted_manifests) > len(done.expired))
    assert_true(done.manifests_read < len(done.deleted_manifests) + 3)
    table.refresh()
    assert_equal(table.scan().to_table().num_rows(), 27)
    for k in range(len(files)):
        assert_true(table.io.exists(files[k].data_file.file_path))
    # Off by property: one manifest per append again.
    var plain = build_written_table("merge_append_off", "unpartitioned", 2, 1)
    plain.metadata.properties[
        String("commit.manifest.min-count-to-merge")
    ] = "2"
    plain.metadata.properties[String("commit.manifest-merge.enabled")] = "false"
    for k in range(3):
        _append_rows(plain, 100 + k, 1)
    assert_equal(
        len(
            read_manifest_list_io(
                plain.io, plain.metadata.current_snapshot().manifest_list
            )
        ),
        4,
    )


def test_delete_that_matches_nothing_changes_nothing() raises:
    var table = delete_table("del_none", "unpartitioned", 2)
    var snapshots = len(table.metadata.snapshots)
    assert_equal(table.delete_where(String('["=","id",9999]')), 0)
    table.refresh()
    assert_equal(len(table.metadata.snapshots), snapshots)
    assert_equal(table.scan().to_table().num_rows(), 18)


# ── multi-worker scans ──────────────────────────────────────────────────────
def ordered_rows(result: ScanResult) raises -> List[String]:
    """Every row as one comparable string, in the order the scan produced it.

    `encoded_rows` sorts, because the oracles compare row *sets*. Here the
    order is the thing under test: a parallel scan must return the rows a
    sequential one does, in the same order, or it is not a drop-in.
    """
    var rows = List[String]()
    for r in range(result.num_rows()):
        var line = String("")
        for c in range(result.num_columns()):
            if c > 0:
                line += "\x01"
            line += oracle_cell(result.value(r, c))
        rows.append(line^)
    return rows^


def _join_rows(rows: List[String]) -> String:
    var out = String("")
    for k in range(len(rows)):
        out += rows[k] + "\x02"
    return out^


def test_multi_worker_to_table_is_identical() raises:
    """Every fixture table, read at 1, 2, 4 and 8 workers: same rows, same
    order.

    `bucket_part` is the one that carries the test — it has six data files, so
    six file scan tasks to hand out — but the delete fixtures matter too:
    position deletes, a deletion vector and equality deletes are all applied
    inside the per-file task, so they have to parallelise with it.
    """
    var tables = all_fixture_table_names()
    var workers = [2, 4, 8]
    var checked = 0
    for t in range(len(tables)):
        var one = ScanOptions()
        var want = _join_rows(
            ordered_rows(fixture_scan(tables[t]).to_table(one))
        )
        for w in range(len(workers)):
            var opts = ScanOptions()
            opts.num_workers = workers[w]
            var got = _join_rows(
                ordered_rows(fixture_scan(tables[t]).to_table(opts))
            )
            assert_equal(
                got,
                want,
                String(
                    workers[w],
                    " workers changed ",
                    tables[t],
                ),
            )
            checked += 1
    print("    multi-worker to_table:", checked, "comparisons")


def test_multi_worker_to_batches_is_identical() raises:
    """The Arrow fast path too: same batch count, same rows, same order."""
    var tables = all_fixture_table_names()
    var checked = 0
    for t in range(len(tables)):
        var one = ScanOptions()
        var base = fixture_scan(tables[t]).to_batches(one)
        var opts = ScanOptions()
        opts.num_workers = 4
        var got = fixture_scan(tables[t]).to_batches(opts)
        assert_equal(len(got), len(base), "batch count for " + tables[t])
        for b in range(len(base)):
            assert_equal(
                got[b].num_rows, base[b].num_rows, "batch rows " + tables[t]
            )
        checked += 1
    print("    multi-worker to_batches:", checked, "tables")


def test_multi_worker_scan_reports_a_failure() raises:
    """A task cannot raise, so a failure comes back through its slot. Point a
    scan at a file that is not there and the error still reaches the caller."""
    var table = load_fixture_metadata("bucket_part")
    var io = FileIO.local()
    io.rebase(WAREHOUSE_PREFIX, FIXTURES + "/nowhere")
    var opts = ScanOptions()
    opts.num_workers = 4
    with assert_raises():
        _ = TableScan(table^, io^).to_table(opts)


def test_num_workers_zero_uses_every_core() raises:
    """`num_workers = 0` is "one per core", not "no workers"."""
    var opts = ScanOptions()
    opts.num_workers = 0
    assert_equal(
        fixture_scan("bucket_part").to_table(opts).num_rows(),
        fixture_scan("bucket_part").to_table().num_rows(),
    )


def test_worker_split_fills_the_file_axis_first() raises:
    """The budget goes to files until the plan runs out of them, and only the
    remainder goes inside a file.

    The two properties this pins are the ones a wrong split would break
    silently, because either still returns the right rows: that a plan with at
    least as many files as workers keeps reading one file per thread — the
    behaviour that existed before the reader had a second axis — and that a
    plan too narrow to use the budget hands the rest inward instead of leaving
    it idle. A one-file scan is the case the second axis exists for, and it
    must come back with the whole budget.
    """
    # More files than workers, and exactly as many: the file axis alone.
    var saturating = [8, 16, 24]
    for k in range(len(saturating)):
        var wide = _worker_split(8, saturating[k])
        assert_equal(
            wide[0], 8, String("files at once, ", saturating[k], " files")
        )
        assert_equal(wide[1], 1, String("per file, ", saturating[k], " files"))

    # Fewer files than workers: the remainder goes to the reader.
    var one = _worker_split(10, 1)
    assert_equal(one[0], 1, "one file is read on one task")
    assert_equal(one[1], 10, "and gets the whole budget inside")
    var three = _worker_split(10, 3)
    assert_equal(three[0], 3, "three files, three tasks")
    assert_equal(three[1], 3, "10 // 3 threads each")

    # A single worker is single threaded on both axes, which is the default.
    var single = _worker_split(1, 24)
    assert_equal(single[0], 1, "one worker plans one file at a time")
    assert_equal(single[1], 1, "and does not thread inside it")

    # Whatever the shape, the two axes multiplied never exceed the budget.
    for w in range(1, 33):
        for n in range(1, 33):
            var s = _worker_split(w, n)
            assert_true(
                s[0] * s[1] <= w,
                String(w, " workers over ", n, " files oversubscribes"),
            )


def test_budget_wider_than_the_plan_is_identical() raises:
    """The second axis, on a budget the file axis cannot absorb.

    `test_multi_worker_to_table_is_identical` fixes the worker count and lets
    the plan decide the split, so a fixture with as many files as workers only
    ever exercises the file axis. Here the budget is chosen *from* the plan —
    four workers per planned file — which forces `_worker_split` to hand four
    threads to `ParquetReader` for every table, whatever its file count. Those
    threads decode the *(row group, leaf)* pairs of one file, so this is the
    path that a one-file query takes and the old file axis could not reach.

    Row groups and column chunks assemble in file order at any worker count,
    so the assertion is the strict one: the same rows in the same order as a
    wholly sequential read.
    """
    var tables = all_fixture_table_names()
    var checked = 0
    for t in range(len(tables)):
        var n_files = len(fixture_scan(tables[t]).plan_files())
        if n_files == 0:
            continue
        var budget = 4 * n_files
        var split = _worker_split(budget, n_files)
        assert_equal(
            split[1],
            4,
            String("the plan of ", tables[t], " did not free four threads"),
        )
        var want = _join_rows(
            ordered_rows(fixture_scan(tables[t]).to_table(ScanOptions()))
        )
        var opts = ScanOptions()
        opts.num_workers = budget
        var got = _join_rows(
            ordered_rows(fixture_scan(tables[t]).to_table(opts))
        )
        assert_equal(
            got,
            want,
            String(
                budget,
                " workers over ",
                n_files,
                " files changed ",
                tables[t],
            ),
        )
        checked += 1
    assert_true(checked > 0, "no fixture table planned any file")
    print("    budget wider than the plan:", checked, "tables")


# ── streaming a scan ────────────────────────────────────────────────────────
def _batch_digest(b: RecordBatch) raises -> String:
    """A batch folded to one comparable string, structure and position
    included.

    Every buffer goes in, not only the values: a batch whose arena has been
    permuted, whose offsets have slipped, or whose children have been reordered
    would fold to the same thing as the original if only the payload were
    hashed, and preserving order is the streaming path's whole job. The walk
    is depth-first over an explicit stack and each node writes its own child
    count, so the tree's shape is in the fold too.
    """
    var out = String(b.num_rows, "|", b.num_columns(), "|")
    var stack = List[Int]()
    for c in range(b.num_columns()):
        stack.append(b.roots[b.num_columns() - 1 - c])
    while len(stack) > 0:
        ref a = b.arena.nodes[stack.pop()]
        out += String(
            a.name,
            ":",
            a.type.id,
            ":",
            a.length,
            ":",
            a.null_count,
            ":",
            len(a.children),
            ":",
            hex_of(a.validity),
            ":",
        )
        for k in range(len(a.offsets)):
            out += String(a.offsets[k], ",")
        out += ":"
        for k in range(len(a.large_offsets)):
            out += String(a.large_offsets[k], ",")
        out += ":" + hex_of(a.values) + "\x01"
        var n = len(a.children)
        for k in range(n):
            stack.append(a.children[n - 1 - k])
    return out^


def _batch_digests(batches: List[RecordBatch]) raises -> List[String]:
    var out = List[String]()
    for k in range(len(batches)):
        out.append(_batch_digest(batches[k]))
    return out^


def _streamed_digests(
    scan: TableScan, options: ScanOptions
) raises -> List[String]:
    """Every batch a `BatchReader` yields, folded, through `next_batch`."""
    var reader = scan.to_batch_reader(options)
    var out = List[String]()
    while True:
        var got = reader.next_batch()
        if not got:
            break
        out.append(_batch_digest(got.take()))
    return out^


def test_streaming_yields_what_to_batches_returns() raises:
    """Same batches, same boundaries, same bytes — the reader is `to_batches`
    without the list.

    The digest folds each array's buffers *and* its position in the tree, so a
    reader that returned the right rows in the wrong batches, or the right
    batches in the wrong order, fails here rather than passing on a row count.
    """
    var tables = all_fixture_table_names()
    var checked = 0
    for t in range(len(tables)):
        var opts = ScanOptions()
        var want = _batch_digests(fixture_scan(tables[t]).to_batches(opts))
        var got = _streamed_digests(fixture_scan(tables[t]), opts)
        assert_equal(
            len(got), len(want), "streamed batch count for " + tables[t]
        )
        for b in range(len(want)):
            assert_equal(
                got[b],
                want[b],
                String("streamed batch ", b, " of ", tables[t]),
            )
        checked += 1
    print("    streaming matches to_batches:", checked, "tables")


def test_streaming_keeps_batch_order_inside_a_wave() raises:
    """The order batches leave a wave in, not just the order waves come in.

    A fixture data file is one row group, so at the default `batch_size` a
    single-worker wave is one file and one batch, and a reader that handed a
    wave's batches out backwards would agree with `to_batches` anyway. Three
    written files of six rows read at `batch_size` 1, 2 and 4 give a wave two
    to six batches to get wrong.
    """
    var table = build_written_table("stream_batches", "unpartitioned", 2)
    var sizes = [1, 2, 4]
    for k in range(len(sizes)):
        var small = ScanOptions()
        small.batch_size = sizes[k]
        var want = _batch_digests(table.scan().to_batches(small))
        assert_true(
            len(want) >= 6,
            String(
                "batch_size ",
                sizes[k],
                " made only ",
                len(want),
                " batch(es)",
            ),
        )
        var got = _streamed_digests(table.scan(), small)
        assert_equal(
            len(got), len(want), String("batch count at batch_size ", sizes[k])
        )
        for b in range(len(want)):
            assert_equal(
                got[b],
                want[b],
                String("batch ", b, " at batch_size ", sizes[k]),
            )


def test_streaming_keeps_task_order_at_every_worker_count() raises:
    """The guarantee the wave exists to keep.

    A reader that yielded files as their workers finished would return these
    batches in an order that depends on which core won, so the comparison is
    against the *sequential* `to_batches` and the digests must line up
    one-for-one.

    Every fixture plans at least two data files, so every one of them has a
    file axis to be reordered along; `bucket_part`'s six are the widest.
    """
    var tables = all_fixture_table_names()
    var workers = [2, 4, 8]
    var checked = 0
    for t in range(len(tables)):
        assert_true(
            len(fixture_scan(tables[t]).plan_files()) >= 2,
            tables[t] + " plans one file and cannot reorder",
        )
        var one = ScanOptions()
        var want = _batch_digests(fixture_scan(tables[t]).to_batches(one))
        for w in range(len(workers)):
            var opts = ScanOptions()
            opts.num_workers = workers[w]
            var got = _streamed_digests(fixture_scan(tables[t]), opts)
            assert_equal(
                len(got),
                len(want),
                String(
                    workers[w], " workers changed batch count of ", tables[t]
                ),
            )
            for b in range(len(want)):
                assert_equal(
                    got[b],
                    want[b],
                    String(
                        workers[w],
                        " workers reordered batch ",
                        b,
                        " of ",
                        tables[t],
                    ),
                )
            checked += 1
    print("    streaming order:", checked, "comparisons")


def test_streaming_reads_one_wave_ahead_and_no_further() raises:
    """The memory claim, as far as a unit test can state it.

    Peak RSS is a measurement, not an assertion, but what makes it hold is
    structural and can be asserted: when the caller has taken a batch, the
    reader has read at most one wave of files, and it never runs ahead of the
    wave it is handing out. `bucket_part` plans six files, so a scan reading
    one file at a time has five it must not have touched yet.
    """
    var scan = fixture_scan("bucket_part")
    # One worker reads `files_at_once` files together, eight by default.
    assert_equal(scan.to_batch_reader().wave, 8)
    var one = ScanOptions()
    one.files_at_once = 1
    var reader = scan.to_batch_reader(one)
    assert_true(
        reader.num_tasks() >= 4,
        String("bucket_part planned only ", reader.num_tasks(), " files"),
    )
    assert_equal(reader.wave, 1, "files_at_once = 1 reads one at a time")
    var batches = 0
    while True:
        var got = reader.next_batch()
        if not got:
            break
        batches += 1
        _ = got.take()
        # Everything read so far is the wave being drained plus the ones
        # already finished; the reader is never further ahead than that.
        assert_true(
            reader.next_task <= batches * reader.wave,
            String(
                "read ",
                reader.next_task,
                " files after ",
                batches,
                " batches",
            ),
        )
    assert_equal(reader.next_task, reader.num_tasks())

    # Four workers widen the wave to four files, and no wider.
    var wide = ScanOptions()
    wide.num_workers = 4
    var w = scan.to_batch_reader(wide)
    assert_equal(w.wave, 4, "four workers read four files at a time")
    _ = w.next_batch()
    assert_true(
        w.next_task <= 4,
        String("read ", w.next_task, " files for the first wave"),
    )

    # A budget wider than the plan is capped by the plan, never zero.
    var huge = ScanOptions()
    huge.num_workers = 64
    assert_equal(
        scan.to_batch_reader(huge).wave, scan.to_batch_reader().num_tasks()
    )
    # An empty plan still has a wave of at least one — a zero would spin.
    var pruned = scan.filter(String('["=","id",-424242]'))
    assert_equal(len(pruned.plan_files()), 0, "the filter pruned nothing")
    assert_true(pruned.to_batch_reader().wave >= 1)
    var per_core = ScanOptions()
    per_core.num_workers = 0
    assert_true(scan.to_batch_reader(per_core).wave >= 1)


def test_streaming_limit_matches_to_batches() raises:
    """A `limit` streams one file at a time, and stops where the list does.

    The table is written here rather than taken from the fixtures because the
    limit has to be able to stop *inside* a file to be tested at all: three
    appends of six rows give three files of six, so a limit of 1, 2 or 5 cuts
    a file in half. A fixture whose files hold a row apiece would let a reader
    that ignored the limit entirely still agree with `to_batches`.
    """
    var table = build_written_table("stream_limit", "unpartitioned", 2)
    var total = table.scan().to_table().num_rows()
    assert_equal(total, 18)
    assert_equal(len(table.scan().plan_files()), 3)
    var limits = [0, 1, 2, 5, 6, 7, 13, 18, 1000]
    var checked = 0
    for k in range(len(limits)):
        var opts = ScanOptions()
        opts.limit = limits[k]
        var batches = table.scan().to_batches(opts)
        var rows = 0
        for b in range(len(batches)):
            rows += batches[b].num_rows
        var want = _batch_digests(batches)
        var got = _streamed_digests(table.scan(), opts)
        assert_equal(
            len(got), len(want), String("limit ", limits[k], " batch count")
        )
        for b in range(len(want)):
            assert_equal(
                got[b], want[b], String("limit ", limits[k], " batch ", b)
            )
        assert_true(
            rows <= limits[k],
            String("limit ", limits[k], " returned ", rows, " rows"),
        )
        # A limit never uses the file axis, whatever the budget says.
        var wide = opts.copy()
        wide.num_workers = 8
        assert_equal(table.scan().to_batch_reader(wide).wave, 1)
        checked += 1
    print("    streaming limit:", checked, "limits")


def test_streaming_reports_a_read_failure() raises:
    """`next_batch` raises; `batches()` cannot, so it parks the message.

    `Iterator.__next__` may raise only `StopIteration`, so a `for` loop over a
    scan that fails halfway ends quietly. That is exactly the shape that turns
    a broken read into a short answer, so the reader remembers, and this pins
    both halves: the raising API raises, and the loop's silence is visible
    through `failed`/`raise_if_failed`.
    """
    # The metadata still resolves — planning has to succeed, or the failure
    # would be the planner's and never reach a batch — and only the data files
    # are sent nowhere. First matching prefix wins, so the narrower rule leads.
    var io = FileIO.local()
    io.rebase(WAREHOUSE_PREFIX + "/bucket_part/data", FIXTURES + "/nowhere")
    io.rebase(WAREHOUSE_PREFIX, FIXTURES)
    var broken = TableScan(load_fixture_metadata("bucket_part"), io^)
    assert_true(len(broken.plan_files()) > 0, "nothing planned to fail on")
    var raising = broken.to_batch_reader()
    with assert_raises():
        _ = raising.next_batch()

    var reader = broken.to_batch_reader()
    var seen = 0
    for batch in reader.batches():
        seen += batch.num_rows
    assert_equal(seen, 0, "a failed scan yielded rows")
    assert_true(reader.failed(), "the loop swallowed the failure silently")
    with assert_raises():
        reader.raise_if_failed()

    # A scan that reads cleanly leaves nothing behind to re-raise.
    var ok = fixture_scan("bucket_part").to_batch_reader()
    var rows = 0
    for batch in ok.batches():
        rows += batch.num_rows
    assert_false(ok.failed())
    ok.raise_if_failed()
    assert_equal(rows, fixture_scan("bucket_part").to_table().num_rows())


def test_streaming_folds_every_fixture_through_the_for_loop() raises:
    """The shape the README shows, over every fixture: the rows a fold sees
    are the rows `to_table` returns.

    `batches()` is a second entry point into the same walk, so what this adds
    over the digest test is the sugar itself — that the loop terminates, that
    it terminates only at the end, and that a clean scan leaves
    `raise_if_failed` with nothing to say — and it runs it over the parallel
    path, where the wave boundaries are the ones the loop has to cross.
    """
    var tables = all_fixture_table_names()
    for t in range(len(tables)):
        var opts = ScanOptions()
        opts.num_workers = 4
        var reader = fixture_scan(tables[t]).to_batch_reader(opts)
        var rows = 0
        for batch in reader.batches():
            rows += batch.num_rows
        reader.raise_if_failed()
        assert_equal(
            rows,
            fixture_scan(tables[t]).to_table().num_rows(),
            "streamed rows for " + tables[t],
        )


def test_streaming_skips_a_wave_that_yields_no_rows() raises:
    """A wave can come back empty, and an empty wave is not the end of a scan.

    A planned data file returns nothing when its residual cuts every row the
    metrics could not prune away first — which is what `deletes_v2` filtered
    to `region = eu` does: two files are planned and the first of them yields
    no batch at all. A reader that read one wave and stopped when it produced
    nothing would return an empty result here and look like a correct answer
    to a query that matches nothing.
    """
    var scan = fixture_scan("deletes_v2").filter(String('["=","region","eu"]'))
    var planned = len(scan.plan_files())
    assert_equal(planned, 2, "the fixture stopped planning two files")
    var want = _batch_digests(scan.to_batches())
    assert_true(len(want) > 0, "the filter matches nothing at all")
    assert_true(
        len(want) < planned,
        String(planned, " files produced ", len(want), " batches: none empty"),
    )
    var got = _streamed_digests(scan, ScanOptions())
    assert_equal(len(got), len(want), "streamed batch count past an empty wave")
    for b in range(len(want)):
        assert_equal(
            got[b], want[b], String("batch ", b, " past an empty wave")
        )


# ── the per-scan manifest cache ────────────────────────────────────────────


def _plan_digest(tasks: List[FileScanTask]) raises -> String:
    """Everything a planned task says, rendered so two plans can be compared
    as one string — order included."""
    var out = String()
    for k in range(len(tasks)):
        ref t = tasks[k]
        out += String(
            t.data_file.file_path,
            "|",
            t.data_file.content,
            "|",
            t.data_file.record_count,
            "|",
            t.data_file.file_size_in_bytes,
            "|",
            t.residual,
            "|",
            t.spec_id,
            "|",
            t.data_sequence_number,
            "|",
            t.data_file.first_row_id,
            ":",
            t.data_file.has_first_row_id,
            "|parts=",
        )
        for j in range(len(t.data_file.partition)):
            out += String(t.data_file.partition[j], ",")
        out += "|metrics="
        for j in range(len(t.data_file.metrics)):
            ref m = t.data_file.metrics[j]
            out += String(
                m.field_id,
                ":",
                m.value_count,
                ":",
                m.null_value_count,
                ":",
                hex_of(m.lower_bound),
                ":",
                hex_of(m.upper_bound),
                ",",
            )
        out += "|deletes="
        for j in range(len(t.delete_files)):
            out += t.delete_files[j].file_path + ","
        out += "\n"
    return out^


def test_the_manifest_cache_is_transparent() raises:
    """`evolved` has manifests written under different table schemas, so one
    scan meets more than one manifest shape. Planning it with the cache and
    without has to give the same answer, byte for byte."""
    for name in fixture_table_names():
        var scan = fixture_scan(name)
        var warm = ManifestCache()
        var cold = ManifestCache.disabled()
        assert_equal(
            _plan_digest(scan.plan_files_with(warm)),
            _plan_digest(scan.plan_files_with(cold)),
            String("cached plan differs for ", name),
        )
        # A disabled cache stores nothing and never claims a hit.
        assert_equal(cold.hits, 0)
        assert_equal(len(cold.shape_keys), 0)
        assert_equal(len(cold.plans), 0)


def test_schema_evolution_gives_a_scan_more_than_one_manifest_shape() raises:
    var scan = fixture_scan("evolved")
    var cache = ManifestCache()
    var tasks = scan.plan_files_with(cache)
    assert_true(len(tasks) > 0)
    # Manifests written before and after the evolution carry different
    # `schema` metadata, so they cannot share a shape.
    assert_true(
        len(cache.shapes) >= 2,
        String("evolved cached only ", len(cache.shapes), " shape(s)"),
    )
    # ... and they are told apart by the bytes, not by the hash: force every
    # key to hash the same and the plan must not change.
    var collide = ManifestCache()
    collide.collide_all_hashes()
    assert_equal(
        _plan_digest(tasks), _plan_digest(scan.plan_files_with(collide))
    )
    assert_equal(len(collide.shapes), len(cache.shapes))


def test_one_cache_carries_across_snapshots() raises:
    """Time travel plans several snapshots of one table; the manifests they
    share are read through one cache."""
    var m = load_fixture_metadata("evolved")
    var scan = fixture_scan("evolved")
    var cache = ManifestCache()
    var planned = 0
    for k in range(len(m.snapshots)):
        var s = scan.use_snapshot(m.snapshots[k].snapshot_id)
        planned += len(s.plan_files_with(cache))
        # Each snapshot's plan is the same one a fresh cache produces.
        var fresh = ManifestCache.disabled()
        assert_equal(
            _plan_digest(s.plan_files_with(cache)),
            _plan_digest(s.plan_files_with(fresh)),
        )
    assert_true(planned > 0)
    assert_true(cache.hits > 0, "no manifest was read twice")


# ══ counting ════════════════════════════════════════════════════════════════
#
# `TableScan.count()` has one contract and it is exactly checkable: whatever
# path it takes, the number it returns is the number of rows `to_table()`
# returns. Every test here asserts that equality rather than asserting which
# path ran, because a fallback condition that is wrong shows up as the two
# disagreeing and nothing else — a count that came off the manifests when it
# should have been read looks perfectly ordinary on its own.
def test_count_agrees_with_the_scan_on_every_fixture() raises:
    """Every fixture table, under each of the six oracle filters recorded for
    it.

    Those filters were chosen to exercise the planner, which makes them exactly
    the right ones here: between them they cover an unfiltered scan, an
    equality the partitioning decides on its own, a range it does not, a null
    check and a predicate on a column that is not partitioned at all — over
    tables with position deletes, deletion vectors and equality deletes. Both
    of `count`'s paths run many times over, and neither is named.
    """
    for name in all_fixture_table_names():
        var filters = fixture_filters(name)
        for k in range(len(filters)):
            var scan = fixture_scan(name).filter(filters[k])
            assert_equal(
                scan.count(),
                Int64(scan.to_table().num_rows()),
                String("count() disagrees for ", name, " under ", filters[k]),
            )


def test_count_falls_back_for_position_deletes() raises:
    """A v2 position-delete file removes rows the manifest still counts."""
    var scan = fixture_scan("deletes_v2")
    var tasks = scan.plan_files()
    var stored: Int64 = 0
    var positional = 0
    for k in range(len(tasks)):
        stored += tasks[k].data_file.record_count
        for j in range(len(tasks[k].delete_files)):
            ref d = tasks[k].delete_files[j]
            if d.is_position_delete() and not d.is_deletion_vector():
                positional += 1
    assert_true(positional > 0, "deletes_v2 planned no position delete file")
    var rows = Int64(scan.to_table().num_rows())
    assert_true(
        stored > rows,
        String("deletes_v2 stores ", stored, " and returns ", rows),
    )
    assert_equal(scan.count(), rows)


def test_count_falls_back_for_a_deletion_vector() raises:
    """A v3 deletion vector is a delete file like any other as far as the
    manifest's `record_count` is concerned: it is the count before it."""
    var scan = fixture_scan("dv_v3")
    var tasks = scan.plan_files()
    var stored: Int64 = 0
    var vectors = 0
    for k in range(len(tasks)):
        stored += tasks[k].data_file.record_count
        for j in range(len(tasks[k].delete_files)):
            if tasks[k].delete_files[j].is_deletion_vector():
                vectors += 1
    assert_true(vectors > 0, "dv_v3 planned no deletion vector")
    var rows = Int64(scan.to_table().num_rows())
    assert_equal(stored, 6)
    assert_equal(rows, 4)
    assert_equal(scan.count(), rows)


def test_count_falls_back_for_equality_deletes() raises:
    """An equality delete removes rows by value, so how many it removes cannot
    be known without reading both files."""
    var scan = fixture_scan("eq_deletes_v2")
    var tasks = scan.plan_files()
    var stored: Int64 = 0
    var equalities = 0
    for k in range(len(tasks)):
        stored += tasks[k].data_file.record_count
        for j in range(len(tasks[k].delete_files)):
            if tasks[k].delete_files[j].is_equality_delete():
                equalities += 1
    assert_true(equalities > 0, "eq_deletes_v2 planned no equality delete")
    var rows = Int64(scan.to_table().num_rows())
    assert_true(stored > rows)
    assert_equal(scan.count(), rows)


def test_count_falls_back_for_a_partial_predicate() raises:
    """An unpartitioned table can decide nothing from its partitioning, so the
    filter survives whole as the residual and every row has to be checked."""
    var scan = fixture_scan("unpartitioned").filter('[">","id",2]')
    var tasks = scan.plan_files()
    assert_true(len(tasks) > 0)
    var stored: Int64 = 0
    for k in range(len(tasks)):
        assert_true(
            tasks[k].residual != '["true"]',
            String("expected a residual, got ", tasks[k].residual),
        )
        stored += tasks[k].data_file.record_count
    var rows = Int64(scan.to_table().num_rows())
    assert_true(stored > rows, "the filter dropped nothing")
    assert_equal(scan.count(), rows)


def test_count_uses_the_metadata_when_the_partition_decides_the_filter() raises:
    """The case the whole feature exists for, on the other side of the fence:
    an identity-partitioned equality leaves no residual, so the count comes off
    the manifests even though a filter was set."""
    var scan = fixture_scan("ident_part").filter('["=","region","eu"]')
    var tasks = scan.plan_files()
    assert_true(len(tasks) > 0)
    var stored: Int64 = 0
    for k in range(len(tasks)):
        assert_equal(tasks[k].residual, '["true"]')
        assert_equal(len(tasks[k].delete_files), 0)
        stored += tasks[k].data_file.record_count
    assert_equal(scan.count(), stored)
    assert_equal(scan.count(), Int64(scan.to_table().num_rows()))


def test_count_does_not_read_the_data_files() raises:
    """The claim `count` is worth making at all: when the manifests answer, the
    data files are never opened.

    Proved destructively, because nothing short of it is proof — a fast count
    is only evidence. The data files are deleted out from under a table whose
    metadata still describes them: `count` keeps answering, and the scan that
    would have had to read them cannot.
    """
    var table = build_written_table("count_metadata_only", "unpartitioned", 2)
    var counted = table.scan().count()
    assert_equal(counted, 18)

    var tasks = table.scan().plan_files()
    assert_true(len(tasks) > 0)
    var io = FileIO.local()
    for k in range(len(tasks)):
        io.delete(tasks[k].data_file.file_path)

    assert_equal(table.scan().count(), counted)
    with assert_raises():
        _ = table.scan().to_table()


def test_count_of_a_table_that_was_never_written_is_zero() raises:
    """A created-and-not-appended-to table has a schema, no snapshot and no
    rows. It plans no tasks, so the sum over them is zero rather than an error.
    """
    var table = build_written_table("count_empty", "unpartitioned", 2, 0)
    assert_false(table.metadata.has_current_snapshot)
    assert_equal(table.scan().count(), 0)
    assert_equal(table.scan().to_table().num_rows(), 0)


def test_count_honours_a_limit() raises:
    """A limit truncates the scan in task order, and the count with it."""
    var limits = [0, 1, 3, 5, 1000]
    for name in all_fixture_table_names():
        for k in range(len(limits)):
            var opts = ScanOptions()
            opts.limit = limits[k]
            var scan = fixture_scan(name)
            assert_equal(
                scan.count(opts),
                Int64(scan.to_table(opts).num_rows()),
                String("limit ", limits[k], " miscounted for ", name),
            )
    # A limit does not turn a table it *can* count from metadata into one it
    # has to read: the deleted-files trick still works with one set.
    var table = build_written_table("count_limited", "unpartitioned", 2)
    var tasks = table.scan().plan_files()
    var io = FileIO.local()
    for k in range(len(tasks)):
        io.delete(tasks[k].data_file.file_path)
    var opts = ScanOptions()
    opts.limit = 7
    assert_equal(table.scan().count(opts), 7)


def test_count_follows_time_travel() raises:
    """Snapshot selection is the planner's business, not `count`'s: each
    snapshot counts the files that snapshot names."""
    var m = load_fixture_metadata("evolved")
    assert_true(len(m.snapshots) > 1)
    var seen = List[Int64]()
    for k in range(len(m.snapshots)):
        var scan = fixture_scan("evolved").use_snapshot(
            m.snapshots[k].snapshot_id
        )
        var rows = Int64(scan.to_table().num_rows())
        assert_equal(scan.count(), rows)
        seen.append(rows)
    # The fixture grows across its snapshots, so the counts really do differ —
    # otherwise this would pass on a `count` that ignored the snapshot.
    assert_true(
        seen[0] != seen[len(seen) - 1],
        "every snapshot of `evolved` holds the same number of rows",
    )


def test_count_ignores_the_projection() raises:
    """`select` changes which columns come back and never how many rows, so
    counting a projection counts the same rows. Checked on the nested fixture
    because that is where a projection changes the most."""
    var full = fixture_scan("nested_v2").count()
    assert_true(full > 0)
    assert_equal(fixture_scan("nested_v2").select([String("id")]).count(), full)
    assert_equal(
        fixture_scan("nested_v2").select([String("addr")]).count(), full
    )


def test_ids_differ_between_processes_with_the_same_random_state() raises:
    """Snapshot ids and UUIDs don't come from `std.random`, which starts from
    the same state in every process unless seeded: with that state reset
    between draws, as two fresh processes would have it, they still differ.
    When they didn't, concurrent writers to one table committed the same
    snapshot ids and overwrote each other's `snap-<id>` manifest lists."""
    seed(42)
    var a = random_long()
    var ua = uuid4()
    seed(42)
    var b = random_long()
    var ub = uuid4()
    assert_true(a != b, "the same snapshot id twice")
    assert_true(ua != ub, "the same UUID twice")
    assert_true(a > 0 and b > 0, "a snapshot id isn't positive")
    assert_equal(ua.byte_length(), 36)
    assert_equal(String(ua[byte=14]), "4")


# ── schema evolution: UpdateSchema ─────────────────────────────────────────


def evolved_batch(schema: Schema, start: Int, n: Int) raises -> RecordBatch:
    """`write_batch`'s five columns plus `note` (field id 6): `n<i>`."""
    var ids = ColumnBuilder.of(schema, 1)
    var region = ColumnBuilder.of(schema, 2)
    var amount = ColumnBuilder.of(schema, 3)
    var ts = ColumnBuilder.of(schema, 4)
    var ok = ColumnBuilder.of(schema, 5)
    var note = ColumnBuilder.of(schema, 6)
    for k in range(n):
        var i = start + k
        ids.add(Datum.long_(Int64(i)))
        region.add(Datum.string_(write_region(i)))
        amount.add(Datum.double_(Float64(i) * 1.5))
        ts.add(Datum.integral(ts.kind, WRITE_DAY * WRITE_MICROS_PER_DAY))
        ok.add(Datum.bool_(True))
        note.add(Datum.string_("n" + String(i)))
    return batch_of([ids^, region^, amount^, ts^, ok^, note^])


comptime EVOLVE_SCHEMA = String(
    '{"schema-id":0,"type":"struct","identifier-field-ids":[1],"fields":['
    '{"id":1,"name":"id","required":true,"type":"long"},'
    '{"id":2,"name":"qty","required":true,"type":"int"},'
    '{"id":3,"name":"addr","required":false,"type":{"type":"struct",'
    '"fields":[{"id":4,"name":"city","required":true,"type":"string"}]}},'
    '{"id":5,"name":"tags","required":false,"type":{"type":"list",'
    '"element-id":6,"element-required":true,"element":{"type":"struct",'
    '"fields":[{"id":7,"name":"k","required":true,"type":"string"}]}}}]}'
)


def test_update_schema_assigns_fresh_ids_in_java_order() raises:
    """A new column gets the next id, then the fields inside its type do —
    a struct's own fields first, then what is inside them."""
    var base = Schema.parse(EVOLVE_SCHEMA)
    var u = UpdateSchema()
    u.add_column("note", "string", "free text")
    u.add_column(
        "geo",
        String(
            '{"type":"struct","fields":['
            '{"id":0,"name":"lat","required":true,"type":"double"},'
            '{"id":0,"name":"pts","required":false,"type":{"type":"list",'
            '"element-id":0,"element-required":false,"element":"int"}}]}'
        ),
    )
    u.add_nested_column("addr", "zip", "int")
    # A list parent adds to its element struct.
    u.add_nested_column("tags", "v", '"long"')
    var applied = u.apply(base, 7)
    var s = applied[0].copy()
    assert_equal(applied[1], 14)
    assert_equal(s.find_by_name("note").id, 8)
    assert_false(s.find_by_name("note").required, "added columns are optional")
    assert_equal(s.find_by_name("geo").id, 9)
    assert_equal(s.find_by_name("geo.lat").id, 10)
    assert_equal(s.find_by_name("geo.pts").id, 11)
    assert_equal(s.find_by_name("geo.pts.element").id, 12)
    assert_equal(s.find_by_name("addr.zip").id, 13)
    assert_equal(s.find_by_name("tags.element.v").id, 14)
    # The added struct keeps its inner requiredness: `lat` is required
    # within a `geo` that is itself optional, which old rows leave null.
    assert_true(s.find_by_name("geo.lat").required)
    var cols = s.columns()
    assert_equal(len(cols), 6)
    assert_equal(cols[4].name, "note")
    assert_true(cols[4].has_doc)
    assert_equal(cols[4].doc, "free text")
    # Every original field is where it was, with the id it had.
    assert_equal(s.find_by_name("addr.city").id, 4)
    assert_equal(s.find_by_name("tags.element.k").id, 7)
    assert_equal(len(s.identifier_field_ids), 1)


def test_update_schema_rename_optional_and_promote() raises:
    var base = Schema.parse(EVOLVE_SCHEMA)
    var u = UpdateSchema()
    u.rename_column("addr.city", "town")
    u.make_column_optional("qty")
    u.make_column_optional("tags.element")
    u.update_column_type("qty", "long")
    var s = u.apply(base, 7)[0].copy()
    assert_equal(s.find_by_name("addr.town").id, 4)
    assert_false(s.has_name("addr.city"))
    assert_false(s.find_by_name("qty").required)
    assert_false(s.find_by_name("tags.element").required)
    assert_equal(s.store.type_name(s.find_by_name("qty").type), "long")

    # A rename, then an add under the new name, then a rename of the add:
    # the changes compose in order.
    var v = UpdateSchema()
    v.rename_column("addr", "address")
    v.add_nested_column("address", "zip", "int")
    v.rename_column("address.zip", "postcode")
    var t = v.apply(base, 7)[0].copy()
    assert_equal(t.find_by_name("address.postcode").id, 8)

    var dec = Schema.parse(
        '{"schema-id":0,"type":"struct","fields":['
        '{"id":1,"name":"d","required":false,"type":"decimal(9, 2)"},'
        '{"id":2,"name":"f","required":false,"type":"float"}]}'
    )
    var w = UpdateSchema()
    w.update_column_type("d", "decimal(18, 2)")
    w.update_column_type("f", "double")
    var p = w.apply(dec, 2)[0].copy()
    assert_equal(p.store.type_name(p.find_by_name("d").type), "decimal(18, 2)")
    assert_equal(p.store.type_name(p.find_by_name("f").type), "double")


def test_update_schema_refuses_what_it_cannot_do() raises:
    var base = Schema.parse(EVOLVE_SCHEMA)

    def refuses(u: UpdateSchema, base: Schema, what: String) raises:
        var raised = False
        try:
            _ = u.apply(base, 7)
        except e:
            raised = True
        assert_true(raised, what)

    var dup = UpdateSchema()
    dup.add_column("qty", "long")
    refuses(dup, base, "an existing name")
    var nodot = UpdateSchema()
    with assert_raises():
        nodot.add_column("a.b", "long")
    var unknown = UpdateSchema()
    unknown.add_column("x", "lnog")
    refuses(unknown, base, "an unknown type")
    var missing = UpdateSchema()
    missing.add_nested_column("nope", "x", "long")
    refuses(missing, base, "a parent that is not there")
    var not_struct = UpdateSchema()
    not_struct.add_nested_column("qty", "x", "long")
    refuses(not_struct, base, "a parent that is not a struct")
    var narrow = UpdateSchema()
    narrow.update_column_type("id", "int")
    refuses(narrow, base, "long to int")
    var cross = UpdateSchema()
    cross.update_column_type("qty", "string")
    refuses(cross, base, "int to string")
    var ident = UpdateSchema()
    ident.make_column_optional("id")
    refuses(ident, base, "an identifier field made optional")
    var clash = UpdateSchema()
    clash.rename_column("qty", "id")
    refuses(clash, base, "a rename onto a sibling's name")


def test_update_schema_union_by_name() raises:
    """Missing fields added at any depth, optionality relaxed, the rest kept,
    and a type change refused rather than applied."""
    var base = Schema.parse(EVOLVE_SCHEMA)
    var wanted = Schema.parse(
        '{"schema-id":7,"type":"struct","fields":['
        '{"id":100,"name":"id","required":true,"type":"long"},'
        '{"id":101,"name":"qty","required":false,"type":"int",'
        '"doc":"how many"},'
        '{"id":102,"name":"addr","required":false,"type":{"type":"struct",'
        '"fields":[{"id":103,"name":"city","required":true,"type":"string"},'
        '{"id":104,"name":"zip","required":false,"type":"int"}]}},'
        '{"id":105,"name":"tags","required":false,"type":{"type":"list",'
        '"element-id":106,"element-required":true,"element":{"type":"struct",'
        '"fields":[{"id":107,"name":"k","required":true,"type":"string"},'
        '{"id":108,"name":"w","required":false,"type":"double"}]}}},'
        '{"id":109,"name":"note","required":false,"type":"string"}]}'
    )
    var u = UpdateSchema()
    u.union_by_name(wanted)
    var applied = u.apply(base, 7)
    var s = applied[0].copy()
    assert_equal(applied[1], 10)
    assert_equal(s.find_by_name("addr.zip").id, 8)
    assert_equal(s.find_by_name("tags.element.w").id, 9)
    assert_equal(s.find_by_name("note").id, 10)
    assert_false(s.find_by_name("qty").required)
    assert_equal(s.find_by_name("qty").id, 2)
    var cols = s.columns()
    assert_true(cols[1].has_doc)
    assert_equal(cols[1].doc, "how many")

    # A schema that is a subset changes nothing.
    var subset = UpdateSchema()
    subset.union_by_name(
        Schema.parse(
            '{"schema-id":0,"type":"struct","fields":['
            '{"id":1,"name":"id","required":true,"type":"long"}]}'
        )
    )
    var same = subset.apply(base, 7)
    assert_equal(same[1], 7)
    assert_equal(same[0].to_json(), base.to_json())

    var retype = UpdateSchema()
    retype.union_by_name(
        Schema.parse(
            '{"schema-id":0,"type":"struct","fields":['
            '{"id":1,"name":"qty","required":true,"type":"long"}]}'
        )
    )
    with assert_raises(contains="update_column_type"):
        _ = retype.apply(base, 7)
    var required = UpdateSchema()
    required.union_by_name(
        Schema.parse(
            '{"schema-id":0,"type":"struct","fields":['
            '{"id":1,"name":"extra","required":true,"type":"long"}]}'
        )
    )
    with assert_raises(contains="required"):
        _ = required.apply(base, 7)


def test_prepare_schema_update_metadata() raises:
    """A new schema appended with the next id; a schema the table already had
    made current again by id; no change, no commit."""
    var catalog = fresh_catalog("schema_prepare")
    var schema = Schema.parse(WRITE_SCHEMA)
    var t = catalog.create_table(
        String("db"), String("t"), schema, PartitionSpec.unpartitioned()
    )
    var u = UpdateSchema()
    u.add_column("note", "string")
    var c = prepare_schema_update(t.metadata, u)
    assert_true(c.changed and c.added)
    assert_equal(c.schema.schema_id, 1)
    assert_equal(c.metadata.current_schema_id, 1)
    assert_equal(len(c.metadata.schemas), 2)
    assert_equal(c.metadata.last_column_id, 6)
    assert_equal(len(c.metadata.metadata_log), 1)

    var body = schema_update_body(String("db"), String("t"), t.metadata, c)
    var doc = parse_json(body)
    var reqs = doc.get(doc.root, "requirements")
    assert_equal(doc.size(reqs), 3)
    assert_equal(
        doc.req_string(doc.at(reqs, 1), "type"), "assert-current-schema-id"
    )
    assert_equal(Int(doc.req_int(doc.at(reqs, 1), "current-schema-id")), 0)
    assert_equal(Int(doc.req_int(doc.at(reqs, 2), "last-assigned-field-id")), 5)
    var ups = doc.get(doc.root, "updates")
    assert_equal(doc.req_string(doc.at(ups, 0), "action"), "add-schema")
    assert_equal(Int(doc.req_int(doc.at(ups, 0), "last-column-id")), 6)
    assert_equal(Int(doc.req_int(doc.at(ups, 1), "schema-id")), -1)

    var none = UpdateSchema()
    assert_false(prepare_schema_update(t.metadata, none).changed)
    var subset = UpdateSchema()
    subset.union_by_name(schema)
    assert_false(prepare_schema_update(t.metadata, subset).changed)

    # A rename and its undo: the second change produces schema 0 again, which
    # is made current by its id rather than added a second time.
    var there = UpdateSchema()
    there.rename_column("region", "area")
    var m = prepare_schema_update(t.metadata, there).metadata.copy()
    assert_equal(m.current_schema_id, 1)
    var back = UpdateSchema()
    back.rename_column("area", "region")
    var again = prepare_schema_update(m, back)
    assert_true(again.changed)
    assert_false(again.added)
    assert_equal(again.schema.schema_id, 0)
    assert_equal(again.metadata.current_schema_id, 0)
    assert_equal(len(again.metadata.schemas), 2)
    var reuse = schema_update_body(String("db"), String("t"), m, again)
    var rdoc = parse_json(reuse)
    var rups = rdoc.get(rdoc.root, "updates")
    assert_equal(rdoc.size(rups), 1)
    assert_equal(
        rdoc.req_string(rdoc.at(rups, 0), "action"), "set-current-schema"
    )
    assert_equal(Int(rdoc.req_int(rdoc.at(rups, 0), "schema-id")), 0)


def test_update_schema_old_files_read_null() raises:
    """The acceptance test: files written before a column existed read it as
    null, files written after carry it, and a scan of an older snapshot
    still sees the schema it was written with."""
    var catalog = fresh_catalog("schema_evolve")
    var schema = Schema.parse(WRITE_SCHEMA)
    _ = catalog.create_table(
        String("db"), String("t"), schema, PartitionSpec.unpartitioned()
    )
    var t = catalog.load_table(String("db"), String("t"))
    var first = List[RecordBatch]()
    first.append(write_batch(schema, 0, 6))
    _ = t.append(first)
    var before = t.metadata.current_snapshot_id

    var u = UpdateSchema()
    u.add_column("note", "string")
    var evolved = t.update_schema(u)
    assert_equal(evolved.schema_id, 1)
    assert_equal(evolved.find_by_name("note").id, 6)

    # A fresh load sees what was committed.
    var back = catalog.load_table(String("db"), String("t"))
    assert_equal(back.metadata.current_schema_id, 1)
    assert_equal(back.metadata.last_column_id, 6)
    assert_equal(len(back.metadata.schemas), 2)
    assert_equal(back.metadata.current_snapshot_id, before)

    # No commit since the change: the table as it is has the column, null.
    var now = back.scan().to_table()
    assert_equal(now.num_rows(), 6)
    assert_equal(now.num_columns(), 6)
    for r in range(now.num_rows()):
        assert_false(now.value(r, 5).valid, "note is null in an old file")
    # The snapshot as written does not.
    var then = back.scan().use_snapshot(before).to_table()
    assert_equal(then.num_columns(), 5)

    var second = List[RecordBatch]()
    second.append(evolved_batch(evolved, 6, 4))
    _ = back.append(second)
    assert_equal(back.metadata.current_snapshot().schema_id, 1)
    var all = back.scan().select([String("id"), String("note")]).to_table()
    assert_equal(all.num_rows(), 10)
    for r in range(all.num_rows()):
        var id = Int(all.value(r, 0).i)
        if id < 6:
            assert_false(all.value(r, 1).valid, "old row " + String(id))
        else:
            assert_equal(all.value(r, 1).s, "n" + String(id))
    # A predicate on the new column prunes the old file by its absence.
    var hit = back.scan().filter('["=","note","n7"]').to_table()
    assert_equal(hit.num_rows(), 1)
    var nulls = back.scan().filter('["is-null","note"]').to_table()
    assert_equal(nulls.num_rows(), 6)

    # Rename it: the values are found by id, under the new name.
    var r = UpdateSchema()
    r.rename_column("note", "remark")
    _ = back.update_schema(r)
    var renamed = back.scan().filter('["=","remark","n8"]').to_table()
    assert_equal(renamed.num_rows(), 1)

    # Changes that change nothing write nothing.
    var loc = back.metadata_location
    var same = UpdateSchema()
    same.union_by_name(back.metadata.schema())
    _ = back.update_schema(same)
    assert_equal(back.metadata_location, loc)


def test_update_schema_reapplies_after_a_concurrent_change() raises:
    """Two writers each add a column from the same starting point: the second
    commit finds the first, reloads, and adds its column on top — both are
    there, with different ids."""
    var catalog = fresh_catalog("schema_race")
    var schema = Schema.parse(WRITE_SCHEMA)
    _ = catalog.create_table(
        String("db"), String("t"), schema, PartitionSpec.unpartitioned()
    )
    var a = catalog.load_table(String("db"), String("t"))
    var b = catalog.load_table(String("db"), String("t"))
    var ua = UpdateSchema()
    ua.add_column("from_a", "long")
    _ = a.update_schema(ua)
    var ub = UpdateSchema()
    ub.add_column("from_b", "string")
    var s = b.update_schema(ub)
    assert_equal(s.schema_id, 2)
    assert_equal(s.find_by_name("from_a").id, 6)
    assert_equal(s.find_by_name("from_b").id, 7)
    var back = catalog.load_table(String("db"), String("t"))
    assert_equal(back.metadata.last_column_id, 7)
    assert_equal(len(back.metadata.schemas), 3)

    # The same column from both: the second one's re-apply finds it taken.
    var c = catalog.load_table(String("db"), String("t"))
    var d = catalog.load_table(String("db"), String("t"))
    var uc = UpdateSchema()
    uc.add_column("both", "long")
    _ = c.update_schema(uc)
    with assert_raises(contains="exists"):
        _ = d.update_schema(uc)


def _sql_catalog_update_schema_on(backend: String) raises:
    var cat = fresh_sql_catalog("schema", backend)
    cat.create_namespace("db")
    var schema = Schema.parse(WRITE_SCHEMA)
    _ = cat.create_table("db", "t", schema)
    var first = List[RecordBatch]()
    first.append(write_batch(schema, 0, 5))
    _ = cat.append("db", "t", first)
    var u = UpdateSchema()
    u.add_column("note", "string")
    var after = cat.update_schema("db", "t", u)
    assert_equal(after.metadata.current_schema_id, 1)
    var back = cat.load_table("db", "t")
    assert_equal(back.metadata_location, after.metadata_location)
    var evolved = back.metadata.schema()
    assert_equal(evolved.find_by_name("note").id, 6)
    var second = List[RecordBatch]()
    second.append(evolved_batch(evolved, 5, 3))
    _ = cat.append("db", "t", second)
    var rows = (
        cat.load_table("db", "t").scan().filter('["is-null","note"]').to_table()
    )
    assert_equal(rows.num_rows(), 5)
    # Nothing to change: the pointer stays.
    var loc = cat.load_table("db", "t").metadata_location
    _ = cat.update_schema("db", "t", UpdateSchema())
    assert_equal(cat.load_table("db", "t").metadata_location, loc)


def test_sql_catalog_update_schema() raises:
    for backend in sql_catalog_backends():
        _sql_catalog_update_schema_on(backend)


def test_rest_update_schema() raises:
    """Through the mock REST server, which checks the three requirements and
    applies `add-schema` and `set-current-schema` -1 itself — once after a
    rigged 409, which reloads and re-applies."""
    if getenv("ICEBERG_TEST_REST", "") == "":
        print("  (skipped: no ICEBERG_TEST_REST)")
        return
    var catalog = rest_write_catalog()
    var schema = Schema.parse(WRITE_SCHEMA)
    for which in range(2):
        var name = String("schema_evolve_a") if which == 0 else String(
            "conflict_once_schema"
        )
        _ = catalog.create_table(
            String("wr"), name, schema, PartitionSpec.unpartitioned()
        )
        var batches = List[RecordBatch]()
        batches.append(write_batch(schema, 0, 4))
        if which == 0:
            _ = catalog.append(String("wr"), name, batches)
        var u = UpdateSchema()
        u.add_column("note", "string")
        var after = catalog.update_schema(String("wr"), name, u)
        assert_equal(after.metadata.current_schema_id, 1)
        var back = catalog.load_table(String("wr"), name)
        assert_equal(back.metadata.current_schema_id, 1)
        assert_equal(back.metadata.last_column_id, 6)
        var evolved = back.metadata.schema()
        assert_equal(evolved.find_by_name("note").id, 6)
        if which == 0:
            var more = List[RecordBatch]()
            more.append(evolved_batch(evolved, 4, 2))
            _ = catalog.append(String("wr"), name, more)
            var rows = (
                catalog.load_table(String("wr"), name)
                .scan()
                .filter('["is-null","note"]')
                .to_table()
            )
            assert_equal(rows.num_rows(), 4)

    # A request built from a stale read is refused by the server: its
    # current schema has moved on.
    var stale = catalog.load_table(String("wr"), String("schema_evolve_a"))
    var u2 = UpdateSchema()
    u2.add_column("more", "long")
    _ = catalog.update_schema(String("wr"), String("schema_evolve_a"), u2)
    var u3 = UpdateSchema()
    u3.add_column("stale", "long")
    var c = prepare_schema_update(stale.metadata, u3)
    var resp = catalog._commit(
        String("wr"),
        String("schema_evolve_a"),
        schema_update_body(
            String("wr"), String("schema_evolve_a"), stale.metadata, c
        ),
        uuid4(),
        String("stale schema update"),
    )
    assert_equal(resp.status, 409)


# ── schema evolution: deleting and moving columns ─────────────────────────
# Every expected layout and refusal below is what PyIceberg 0.11.1's
# `UpdateSchema._apply` gives for the same changes on the same schema. The
# field ids are the ones PyIceberg's `create_table` assigns it, so the
# layouts compare as text. Where PyIceberg and Java differ, the test says so
# and follows Java.

comptime MOVE_SCHEMA = String(
    '{"schema-id":0,"type":"struct","identifier-field-ids":[1],"fields":['
    '{"id":1,"name":"id","required":true,"type":"long"},'
    '{"id":2,"name":"qty","required":true,"type":"int"},'
    '{"id":3,"name":"addr","required":false,"type":{"type":"struct",'
    '"fields":[{"id":7,"name":"city","required":true,"type":"string"},'
    '{"id":8,"name":"zip","required":false,"type":"int"},'
    '{"id":9,"name":"geo","required":false,"type":{"type":"struct",'
    '"fields":[{"id":10,"name":"lat","required":false,"type":"double"},'
    '{"id":11,"name":"lon","required":false,"type":"double"}]}}]}},'
    '{"id":4,"name":"tags","required":false,"type":{"type":"list",'
    '"element-id":12,"element-required":true,"element":{"type":"struct",'
    '"fields":[{"id":13,"name":"k","required":true,"type":"string"},'
    '{"id":14,"name":"v","required":false,"type":"string"}]}}},'
    '{"id":5,"name":"props","required":false,"type":{"type":"map",'
    '"key-id":15,"key":"string","value-id":16,"value-required":false,'
    '"value":{"type":"struct","fields":['
    '{"id":17,"name":"a","required":false,"type":"int"},'
    '{"id":18,"name":"b","required":false,"type":"int"}]}}},'
    '{"id":6,"name":"note","required":false,"type":"string"}]}'
)


def _layout(s: Schema) -> String:
    """Every field, element, key and value as `path=id`, depth first."""
    var out = String("")
    for k in range(len(s.flat)):
        if k > 0:
            out += " "
        out += s.flat[k].name + "=" + String(s.flat[k].id)
    return out^


def test_update_schema_delete_columns() raises:
    var base = Schema.parse(MOVE_SCHEMA)
    var u = UpdateSchema()
    u.delete_column("note")
    u.delete_column("addr.geo.lat")
    u.delete_column("tags.element.v")
    u.delete_column("props.value.b")
    var applied = u.apply(base, 18)
    assert_equal(
        _layout(applied[0]),
        (
            "id=1 qty=2 addr=3 addr.city=7 addr.zip=8 addr.geo=9"
            " addr.geo.lon=11 tags=4 tags.element=12 tags.element.k=13 props=5"
            " props.key=15 props.value=16 props.value.a=17"
        ),
    )
    # Deleting gives back no ids.
    assert_equal(applied[1], 18)

    # A whole struct, and what is inside it, goes at once.
    var whole = UpdateSchema()
    whole.delete_column("addr")
    assert_equal(
        _layout(whole.apply(base, 18)[0]),
        (
            "id=1 qty=2 tags=4 tags.element=12 tags.element.k=13"
            " tags.element.v=14 props=5 props.key=15 props.value=16"
            " props.value.a=17 props.value.b=18 note=6"
        ),
    )

    # Deleted, then added again by name: a new column with a new id, last.
    var readd = UpdateSchema()
    readd.delete_column("note")
    readd.add_column("note", "string")
    var again = readd.apply(base, 18)
    assert_equal(again[0].find_by_name("note").id, 19)
    assert_equal(again[0].columns()[len(again[0].columns()) - 1].name, "note")
    assert_equal(again[1], 19)


def test_update_schema_move_columns() raises:
    var base = Schema.parse(MOVE_SCHEMA)
    var u = UpdateSchema()
    u.move_first("note")
    u.move_before("addr.zip", "addr.city")
    u.move_after("addr.geo.lat", "addr.geo.lon")
    u.move_after("tags.element.k", "tags.element.v")
    u.move_first("props.value.b")
    u.move_after("qty", "tags")
    var applied = u.apply(base, 18)
    assert_equal(
        _layout(applied[0]),
        (
            "note=6 id=1 addr=3 addr.zip=8 addr.city=7 addr.geo=9"
            " addr.geo.lon=11 addr.geo.lat=10 tags=4 tags.element=12"
            " tags.element.v=14 tags.element.k=13 qty=2 props=5 props.key=15"
            " props.value=16 props.value.b=18 props.value.a=17"
        ),
    )
    assert_equal(applied[1], 18)

    # A column added by the same update can be moved, at any depth.
    var added = UpdateSchema()
    added.add_column("x", "int")
    added.move_first("x")
    added.add_nested_column("addr", "w", "int")
    added.move_before("addr.w", "addr.city")
    var a = added.apply(base, 18)
    assert_equal(
        _layout(a[0]),
        (
            "x=19 id=1 qty=2 addr=3 addr.w=20 addr.city=7 addr.zip=8 addr.geo=9"
            " addr.geo.lat=10 addr.geo.lon=11 tags=4 tags.element=12"
            " tags.element.k=13 tags.element.v=14 props=5 props.key=15"
            " props.value=16 props.value.a=17 props.value.b=18 note=6"
        ),
    )
    assert_equal(a[1], 20)

    # A move and a delete of another column in one update.
    var both = UpdateSchema()
    both.move_first("note")
    both.delete_column("qty")
    assert_equal(
        _layout(both.apply(base, 18)[0]),
        (
            "note=6 id=1 addr=3 addr.city=7 addr.zip=8 addr.geo=9"
            " addr.geo.lat=10 addr.geo.lon=11 tags=4 tags.element=12"
            " tags.element.k=13 tags.element.v=14 props=5 props.key=15"
            " props.value=16 props.value.a=17 props.value.b=18"
        ),
    )


def test_update_schema_delete_and_move_refusals() raises:
    var base = Schema.parse(MOVE_SCHEMA)

    def refuses(u: UpdateSchema, base: Schema, contains: String) raises:
        with assert_raises(contains=contains):
            _ = u.apply(base, 18)

    var missing = UpdateSchema()
    missing.delete_column("nope")
    refuses(missing, base, "missing column 'nope'")
    var promoted = UpdateSchema()
    promoted.update_column_type("qty", "long")
    promoted.delete_column("qty")
    refuses(promoted, base, "has updates")
    var renamed = UpdateSchema()
    renamed.rename_column("note", "remark")
    renamed.delete_column("remark")
    refuses(renamed, base, "has updates")
    var optional = UpdateSchema()
    optional.make_column_optional("addr.city")
    optional.delete_column("addr.city")
    refuses(optional, base, "has updates")
    var then_rename = UpdateSchema()
    then_rename.delete_column("qty")
    then_rename.rename_column("qty", "n")
    refuses(then_rename, base, "this update deletes it")
    var then_promote = UpdateSchema()
    then_promote.delete_column("qty")
    then_promote.update_column_type("qty", "long")
    refuses(then_promote, base, "this update deletes it")
    var then_move = UpdateSchema()
    then_move.delete_column("qty")
    then_move.move_first("qty")
    refuses(then_move, base, "this update deletes it")
    var additions = UpdateSchema()
    additions.add_nested_column("addr", "w", "int")
    additions.delete_column("addr")
    refuses(additions, base, "has additions")
    # PyIceberg accepts this one and drops the addition with its parent;
    # Java refuses it ("Cannot add to a column that will be deleted").
    var into_deleted = UpdateSchema()
    into_deleted.delete_column("addr")
    into_deleted.add_nested_column("addr", "w", "int")
    refuses(into_deleted, base, "this update deletes it")
    var just_added = UpdateSchema()
    just_added.add_column("x", "int")
    just_added.delete_column("x")
    refuses(just_added, base, "this same update adds it")
    var ident = UpdateSchema()
    ident.delete_column("id")
    refuses(ident, base, "identifier field")
    var element = UpdateSchema()
    element.delete_column("tags.element")
    refuses(element, base, "list element")
    var key = UpdateSchema()
    key.delete_column("props.key")
    refuses(key, base, "map key")
    var value = UpdateSchema()
    value.delete_column("props.value")
    refuses(value, base, "map key or value")

    var move_missing = UpdateSchema()
    move_missing.move_first("nope")
    refuses(move_missing, base, "cannot move missing column 'nope'")
    var before_missing = UpdateSchema()
    before_missing.move_before("qty", "nope")
    refuses(before_missing, base, "before missing column 'nope'")
    var after_missing = UpdateSchema()
    after_missing.move_after("qty", "nope")
    refuses(after_missing, base, "after missing column 'nope'")
    var before_itself = UpdateSchema()
    before_itself.move_before("qty", "qty")
    refuses(before_itself, base, "before itself")
    var after_itself = UpdateSchema()
    after_itself.move_after("qty", "qty")
    refuses(after_itself, base, "after itself")
    var cross = UpdateSchema()
    cross.move_before("addr.zip", "qty")
    refuses(cross, base, "different struct")
    var deeper = UpdateSchema()
    deeper.move_after("addr.geo.lat", "addr.zip")
    refuses(deeper, base, "different struct")
    var up = UpdateSchema()
    up.move_after("qty", "addr.zip")
    refuses(up, base, "different struct")
    var move_element = UpdateSchema()
    move_element.move_first("tags.element")
    refuses(move_element, base, "list element")


def test_update_schema_delete_refuses_partition_and_sort_sources() raises:
    """Java's metadata builder refuses a schema the current partition spec or
    sort order cannot find its source column in. PyIceberg 0.11.1 does not
    check; this follows Java."""
    var catalog = fresh_catalog("schema_delete_sources")
    var schema = Schema.parse(WRITE_SCHEMA)
    var spec = PartitionSpec(
        0,
        [
            PartitionField.single(
                2, 1000, String("region"), Transform.identity()
            )
        ],
    )
    var t = catalog.create_table(String("db"), String("t"), schema, spec)
    var u = UpdateSchema()
    u.delete_column("region")
    with assert_raises(contains="partition spec uses it"):
        _ = prepare_schema_update(t.metadata, u)
    # A column the spec does not read goes.
    var other = UpdateSchema()
    other.delete_column("amount")
    assert_true(prepare_schema_update(t.metadata, other).changed)

    # The default sort order, likewise.
    var plain = catalog.create_table(String("db"), String("s"), schema)
    var m = plain.metadata.copy()
    m.sort_orders.append(
        SortOrder(
            1,
            [SortField(3, [3], Transform.identity(), SORT_ASC, NULLS_FIRST)],
        )
    )
    m.default_sort_order_id = 1
    var by_amount = UpdateSchema()
    by_amount.delete_column("amount")
    with assert_raises(contains="sort order uses it"):
        _ = prepare_schema_update(m, by_amount)
    # A sort order that is not the default does not hold a column.
    m.default_sort_order_id = 0
    assert_true(prepare_schema_update(m, by_amount).changed)


def moved_batch(schema: Schema, start: Int, n: Int) raises -> RecordBatch:
    """Rows for `WRITE_SCHEMA` with `amount` deleted and `ok` moved first:
    `ok`, `id`, `region`, `ts`."""
    var ok = ColumnBuilder.of(schema, 5)
    var ids = ColumnBuilder.of(schema, 1)
    var region = ColumnBuilder.of(schema, 2)
    var ts = ColumnBuilder.of(schema, 4)
    for k in range(n):
        var i = start + k
        ok.add(Datum.bool_(i % 2 == 0))
        ids.add(Datum.long_(Int64(i)))
        region.add(Datum.string_(write_region(i)))
        ts.add(Datum.integral(ts.kind, WRITE_DAY * WRITE_MICROS_PER_DAY))
    return batch_of([ok^, ids^, region^, ts^])


def _check_deleted_and_moved(
    var after: Table, before: Int64, first_rows: Int
) raises:
    """`after` had `amount` deleted and `ok` moved first, after a snapshot
    `before` of `first_rows` rows was written."""
    assert_equal(after.metadata.last_column_id, 5)
    var cols = after.metadata.schema().columns()
    assert_equal(len(cols), 4)
    assert_equal(cols[0].name, "ok")
    assert_equal(cols[1].name, "id")
    assert_equal(cols[3].name, "ts")
    var now = after.scan().to_table()
    assert_equal(now.num_columns(), 4)
    assert_equal(now.name(0), "ok")
    assert_equal(now.name(1), "id")
    assert_equal(now.num_rows(), first_rows)
    for c in range(now.num_columns()):
        assert_true(now.name(c) != "amount", "a deleted column is not read")
    # The snapshot as written still has it, with its values.
    var then = after.scan().use_snapshot(before).to_table()
    assert_equal(then.num_columns(), 5)
    assert_equal(then.name(2), "amount")
    for r in range(then.num_rows()):
        var id = Int(then.value(r, 0).i)
        if id % 4 == 0:
            assert_false(then.value(r, 2).valid)
        else:
            assert_equal(then.value(r, 2).f, Float64(id) * 1.5)


def test_update_schema_delete_and_move_on_a_table() raises:
    """The acceptance test: through the filesystem catalog, a delete and a
    move commit a new schema and rewrite nothing; the current snapshot reads
    without the column, in the new order; the older snapshot still reads
    it; the name mapping keeps the deleted name."""
    var catalog = fresh_catalog("schema_delete_move")
    var schema = Schema.parse(WRITE_SCHEMA)
    var mapping = String(
        '[{"field-id":1,"names":["id"]},{"field-id":2,"names":["region"]},'
        '{"field-id":3,"names":["amount"]},{"field-id":4,"names":["ts"]},'
        '{"field-id":5,"names":["ok"]}]'
    )
    var props = Dict[String, String]()
    props["schema.name-mapping.default"] = mapping
    _ = catalog.create_table(
        String("db"),
        String("t"),
        schema,
        PartitionSpec.unpartitioned(),
        props^,
    )
    var t = catalog.load_table(String("db"), String("t"))
    var first = List[RecordBatch]()
    first.append(write_batch(schema, 0, 8))
    _ = t.append(first)
    var before = t.metadata.current_snapshot_id
    var manifest_list = t.metadata.current_snapshot().manifest_list

    var u = UpdateSchema()
    u.delete_column("amount")
    u.move_first("ok")
    var evolved = t.update_schema(u)
    assert_equal(evolved.schema_id, 1)
    assert_false(evolved.has_field(3))

    var back = catalog.load_table(String("db"), String("t"))
    assert_equal(back.metadata.current_schema_id, 1)
    assert_equal(len(back.metadata.schemas), 2)
    assert_equal(back.metadata.current_snapshot_id, before)
    assert_equal(back.metadata.current_snapshot().manifest_list, manifest_list)
    assert_equal(
        back.metadata.properties["schema.name-mapping.default"], mapping
    )
    _check_deleted_and_moved(back.copy(), before, 8)

    # New rows are written in the new layout and read with the old ones.
    var second = List[RecordBatch]()
    second.append(moved_batch(evolved, 8, 3))
    _ = back.append(second)
    var all = back.scan().select([String("id"), String("ok")]).to_table()
    assert_equal(all.num_rows(), 11)

    # Moving it back makes the original order current again, by id, without
    # the deleted column; deleting gave back no id.
    var undo = UpdateSchema()
    undo.move_after("ok", "ts")
    var s = back.update_schema(undo)
    assert_equal(s.schema_id, 2)
    assert_equal(s.columns()[3].name, "ok")
    assert_equal(back.metadata.last_column_id, 5)
    var readd = UpdateSchema()
    readd.add_column("amount", "double")
    var r = back.update_schema(readd)
    assert_equal(r.find_by_name("amount").id, 6)
    var nulls = back.scan().filter('["is-null","amount"]').to_table()
    assert_equal(nulls.num_rows(), 11)


def _sql_catalog_delete_and_move_on(backend: String) raises:
    var cat = fresh_sql_catalog("schema_delete_move", backend)
    cat.create_namespace("db")
    var schema = Schema.parse(WRITE_SCHEMA)
    _ = cat.create_table("db", "t", schema)
    var first = List[RecordBatch]()
    first.append(write_batch(schema, 0, 6))
    var written = cat.append("db", "t", first)
    var before = written.metadata.current_snapshot_id
    var u = UpdateSchema()
    u.delete_column("amount")
    u.move_first("ok")
    var after = cat.update_schema("db", "t", u)
    assert_equal(after.metadata.current_schema_id, 1)
    var back = cat.load_table("db", "t")
    assert_equal(back.metadata_location, after.metadata_location)
    _check_deleted_and_moved(back^, before, 6)


def test_sql_catalog_delete_and_move_columns() raises:
    for backend in sql_catalog_backends():
        _sql_catalog_delete_and_move_on(backend)


def test_rest_delete_and_move_columns() raises:
    """The same through the mock REST server: `add-schema` and
    `set-current-schema` -1, as for any schema change."""
    if getenv("ICEBERG_TEST_REST", "") == "":
        print("  (skipped: no ICEBERG_TEST_REST)")
        return
    var catalog = rest_write_catalog()
    var schema = Schema.parse(WRITE_SCHEMA)
    var name = String("schema_delete_move")
    _ = catalog.create_table(
        String("wr"), name, schema, PartitionSpec.unpartitioned()
    )
    var batches = List[RecordBatch]()
    batches.append(write_batch(schema, 0, 5))
    var written = catalog.append(String("wr"), name, batches)
    var before = written.metadata.current_snapshot_id
    var u = UpdateSchema()
    u.delete_column("amount")
    u.move_first("ok")
    var c = prepare_schema_update(written.metadata, u)
    var doc = parse_json(
        schema_update_body(String("wr"), name, written.metadata, c)
    )
    var ups = doc.get(doc.root, "updates")
    assert_equal(doc.req_string(doc.at(ups, 0), "action"), "add-schema")
    assert_equal(Int(doc.req_int(doc.at(ups, 0), "last-column-id")), 5)
    assert_equal(Int(doc.req_int(doc.at(ups, 1), "schema-id")), -1)
    var after = catalog.update_schema(String("wr"), name, u)
    assert_equal(after.metadata.current_schema_id, 1)
    _check_deleted_and_moved(catalog.load_table(String("wr"), name), before, 5)


# ── writing without copies ─────────────────────────────────────────────────
# `write_data_files` leaves a column that already matches the schema in the
# batch's arena and writes it from there. The file has to be the one the
# copying path writes, byte for byte, so each case below writes both ways.


def _aligned_bytes(
    batch: RecordBatch, schema: Schema, borrow: Bool
) raises -> List[UInt8]:
    var a = _align(batch, schema, borrow)
    if not a.all_borrowed() and not a.none_borrowed():
        a.adopt_borrowed(batch)
    if a.all_borrowed():
        return encode_parquet(batch.arena, a.roots, schema, WriteOptions())
    return encode_parquet(a.own, a.roots, schema, WriteOptions())


def _assert_same_bytes(a: List[UInt8], b: List[UInt8], what: String) raises:
    assert_equal(len(a), len(b), what + ": length")
    for i in range(len(a)):
        if a[i] != b[i]:
            assert_equal(Int(a[i]), Int(b[i]), String(what, ": byte ", i))


def _assert_borrowed(
    batch: RecordBatch, schema: Schema, want: List[Bool]
) raises:
    var a = _align(batch, schema)
    assert_equal(len(a.borrowed), len(want))
    for k in range(len(want)):
        assert_equal(a.borrowed[k], want[k], String("column ", k))


def test_matching_columns_are_written_where_they_are() raises:
    """A batch built for the table needs no copy at all, flat or nested, and
    writes the same file as the casting path and the public `align_batch` +
    `write_parquet` one."""
    var flat = Schema.parse(WRITE_SCHEMA)
    var fb = write_batch(flat, 0, 50)
    var a = _align(fb, flat)
    assert_true(a.all_borrowed(), "every flat column borrowed")
    assert_equal(len(a.own.nodes), 0, "nothing built")
    var want = write_parquet(align_batch(fb, flat), flat, WriteOptions())
    _assert_same_bytes(_aligned_bytes(fb, flat, True), want, "flat, borrowed")
    _assert_same_bytes(_aligned_bytes(fb, flat, False), want, "flat, cast")

    var nested = Schema.parse(NESTED_WRITE_SCHEMA)
    var nb = nested_write_batch(nested, 0, 40)
    var na = _align(nb, nested)
    assert_true(na.all_borrowed(), "struct, list and map borrowed")
    var nwant = write_parquet(align_batch(nb, nested), nested, WriteOptions())
    _assert_same_bytes(
        _aligned_bytes(nb, nested, True), nwant, "nested, borrowed"
    )
    _assert_same_bytes(_aligned_bytes(nb, nested, False), nwant, "nested, cast")


def test_only_mismatched_columns_are_copied() raises:
    """Reordered columns, one that needs a cast (int into a long field), one
    under another name but the right id, and two optional ones missing: the
    first two kinds are cast or renamed, the matching one is borrowed, and the
    file is the casting path's either way."""
    var schema = Schema.parse(WRITE_SCHEMA)
    var region = ColumnBuilder.of(schema, 2)
    var ids = ColumnBuilder(String("id"), 1, P_INT, nullable=False)
    var amount = ColumnBuilder(String("AMOUNT"), 3, P_DOUBLE)
    for i in range(30):
        region.add_bytes(write_region(i).as_bytes())
        ids.add_int(Int64(i))
        if i % 3 == 0:
            amount.add_null()
        else:
            amount.add_float(Float64(i) / 4)
    var batch = batch_of([region^, ids^, amount^])
    _assert_borrowed(batch, schema, [False, True, False, False, False])
    var want = write_parquet(align_batch(batch, schema), schema, WriteOptions())
    _assert_same_bytes(_aligned_bytes(batch, schema, True), want, "mixed")
    _assert_same_bytes(_aligned_bytes(batch, schema, False), want, "cast")


def test_partitioned_write_reads_from_the_batch() raises:
    """A partitioned batch filters straight out of the batch's arena; the
    files still hold every row once, in the right partition."""
    var schema = Schema.parse(WRITE_SCHEMA)
    var spec = PartitionSpec(
        0,
        [PartitionField.single(2, 1000, "region", parse_transform("identity"))],
    )
    var dir = WRITE_ROOT + "/borrowed-partitions"
    var io = FileIO.local()
    try:
        for p in io.list(dir):
            io.delete(p)
    except:
        pass
    var files = write_data_files(
        io,
        dir,
        [write_batch(schema, 0, 25)],
        schema,
        spec,
        0,
        WriteOptions(),
    )
    assert_equal(len(files), 5)
    var rows = 0
    for f in files:
        rows += Int(f.record_count)
        var r = ParquetReader[AllCodecs].open(io.local_path(f.file_path))
        var t = r.read_table()
        assert_equal(t.num_rows, Int(f.record_count))
        ref b = t.batches[0]
        ref reg = b.arena.nodes[b.roots[1]]
        for i in range(reg.length):
            var lo = Int(reg.offsets[i])
            var hi = Int(reg.offsets[i + 1])
            var got = String(unsafe_from_utf8=Span(reg.values)[lo:hi])
            assert_equal(got, f.partition[0].s)
    assert_equal(rows, 25)


def _level_file(
    schema: Schema, codec: String, level: Int, dictionary: Bool
) raises -> List[UInt8]:
    var batch = write_batch(schema, 0, 20000)
    var opts = WriteOptions()
    opts.codec = codec
    opts.compression_level = level
    opts.use_dictionary = dictionary
    return write_parquet(align_batch(batch, schema), schema, opts)


def _assert_ids_read_back(bytes: List[UInt8], n: Int) raises:
    var r = ParquetReader[AllCodecs](bytes.copy())
    var t = r.read_table()
    assert_equal(t.num_rows, n)
    ref b = t.batches[0]
    ref ids = b.arena.nodes[b.roots[0]]
    assert_equal(Int(ids.length), n)


def test_compression_level_and_dictionary_options() raises:
    """The ZSTD level and the dictionary switch reach the Parquet writer: a
    higher level is smaller, no dictionary is larger, and every variant reads
    back."""
    var schema = Schema.parse(WRITE_SCHEMA)
    var fast = _level_file(schema, "zstd", 1, True)
    var slow = _level_file(schema, "zstd", 19, True)
    var dflt = _level_file(schema, "zstd", 0, True)
    assert_true(len(slow) < len(fast), String(len(slow), " vs ", len(fast)))
    assert_true(len(dflt) != len(slow))
    _assert_ids_read_back(fast, 20000)
    _assert_ids_read_back(slow, 20000)
    _assert_ids_read_back(dflt, 20000)
    # Uncompressed, so the dictionary is the only thing that can shrink the
    # five-valued `region` column.
    var with_dict = _level_file(schema, "uncompressed", 0, True)
    var plain = _level_file(schema, "uncompressed", 0, False)
    assert_true(
        len(with_dict) < len(plain), String(len(with_dict), " vs ", len(plain))
    )
    _assert_ids_read_back(plain, 20000)


def test_compression_properties_set_the_write_options() raises:
    var props = Dict[String, String]()
    var o = WriteOptions.from_properties(props)
    assert_equal(o.compression_level, 0)
    assert_true(o.use_dictionary)
    props[String("write.parquet.compression-level")] = String("9")
    props[String("write.parquet.dict-size-bytes")] = String("0")
    o = WriteOptions.from_properties(props)
    assert_equal(o.compression_level, 9)
    assert_true(not o.use_dictionary)
    props[String("write.parquet.dict-size-bytes")] = String("2097152")
    assert_true(WriteOptions.from_properties(props).use_dictionary)


def test_data_file_from_the_writers_footer() raises:
    """The `data_file` built from the footer the writer hands back is the one
    reading that footer back out of the bytes gives, field for field — on a
    flat table and a nested one, with nulls, at four threads."""
    for which in range(2):
        var schema = Schema.parse(
            WRITE_SCHEMA if which == 0 else NESTED_WRITE_SCHEMA
        )
        var batch = write_batch(
            schema, 0, 60
        ) if which == 0 else nested_write_batch(schema, 0, 60)
        var a = _align(batch, schema)
        var opts = WriteOptions()
        opts.num_workers = 4
        opts.row_group_rows = 25
        var sink = ListSink()
        var written = write_parquet_to(batch.arena, a.roots, schema, opts, sink)
        var spec = PartitionSpec.unpartitioned()
        var got = data_file_from_footer(
            written.metadata,
            written.file_size,
            "f",
            schema,
            spec,
            List[Datum](),
            0,
            opts,
        )
        var want = data_file_from_parquet(
            sink.bytes, "f", schema, spec, List[Datum](), 0, opts
        )
        assert_equal(got.record_count, want.record_count)
        assert_equal(got.file_size_in_bytes, Int64(len(sink.bytes)))
        assert_equal(got.file_size_in_bytes, want.file_size_in_bytes)
        assert_equal(len(got.split_offsets), 3)
        for k in range(len(want.split_offsets)):
            assert_equal(got.split_offsets[k], want.split_offsets[k])
        assert_equal(len(got.column_sizes), len(want.column_sizes))
        for k in range(len(want.column_sizes)):
            assert_equal(
                got.column_sizes[k].field_id, want.column_sizes[k].field_id
            )
            assert_equal(
                got.column_sizes[k].value_count,
                want.column_sizes[k].value_count,
            )
        assert_equal(len(got.metrics), len(want.metrics))
        for k in range(len(want.metrics)):
            ref g = got.metrics[k]
            ref w = want.metrics[k]
            assert_equal(g.value_count, w.value_count)
            assert_equal(g.has_null_value_count, w.has_null_value_count)
            assert_equal(g.null_value_count, w.null_value_count)
            assert_equal(g.has_lower, w.has_lower)
            assert_equal(g.has_upper, w.has_upper)
            _assert_same_bytes(g.lower_bound, w.lower_bound, "lower")
            _assert_same_bytes(g.upper_bound, w.upper_bound, "upper")


def _assert_same_array(a: ArrayData, b: ArrayData, what: String) raises:
    assert_equal(a.length, b.length, what + " length")
    assert_equal(a.null_count, b.null_count, what + " nulls")
    assert_equal(a.nullable, b.nullable, what + " nullable")
    assert_equal(a.field_id, b.field_id, what + " id")
    assert_equal(a.type.id, b.type.id, what + " type")
    _assert_same_bytes(a.validity, b.validity, what + " validity")
    _assert_same_bytes(a.values, b.values, what + " values")
    assert_equal(len(a.offsets), len(b.offsets), what + " offsets")
    for i in range(len(a.offsets)):
        assert_equal(a.offsets[i], b.offsets[i], what + " offset")


def test_column_builder_appends_without_datums() raises:
    """`add_int` / `add_bytes` / `add_float` / `add_bool` build exactly the
    array `add(Datum)` does, and `take` hands it over without a copy."""
    var schema = Schema.parse(WRITE_SCHEMA)
    var by_datum = write_batch(schema, 0, 37)
    var ids = ColumnBuilder.of(schema, 1)
    var region = ColumnBuilder.of(schema, 2)
    var amount = ColumnBuilder.of(schema, 3)
    var ts = ColumnBuilder.of(schema, 4)
    var ok = ColumnBuilder.of(schema, 5)
    for i in range(37):
        ids.add_int(Int64(i))
        region.add_bytes(write_region(i).as_bytes())
        if i % 4 == 0:
            amount.add_null()
        else:
            amount.add_float(Float64(i) * 1.5)
        ts.add_int(
            (WRITE_DAY + Int64(i % 3)) * WRITE_MICROS_PER_DAY + Int64(i) * 1000
        )
        if i % 5 == 0:
            ok.add_null()
        else:
            ok.add_bool(i % 2 == 0)
    assert_equal(len(ids), 37)
    var built = ok.build()
    var direct: List[ArrayData] = [
        ids^.take(),
        region^.take(),
        amount^.take(),
        ts^.take(),
        ok^.take(),
    ]
    _assert_same_array(built, direct[4], "build vs take")
    for k in range(5):
        _assert_same_array(
            direct[k],
            by_datum.arena.nodes[by_datum.roots[k]],
            String("column ", k),
        )
    # The two spellings mixed, in runs and alternating, still keep order.
    var mixed = ColumnBuilder.of(schema, 2)
    for i in range(37):
        if i < 5 or i % 3 == 0:
            mixed.add(Datum.string_(write_region(i)))
        else:
            mixed.add_bytes(write_region(i).as_bytes())
    assert_equal(len(mixed), 37)
    _assert_same_array(
        mixed.build(), by_datum.arena.nodes[by_datum.roots[1]], "mixed build"
    )
    _assert_same_array(
        mixed^.take(), by_datum.arena.nodes[by_datum.roots[1]], "mixed take"
    )
    var wrong = ColumnBuilder.of(schema, 2)
    with assert_raises(contains="not an integer"):
        wrong.add_int(1)


# ── list<primitive> columns through ColumnBuilder ────────────────────────────
comptime LIST_SCHEMA = String(
    '{"schema-id":0,"type":"struct","fields":['
    '{"id":1,"name":"id","required":true,"type":"long"},'
    '{"id":2,"name":"tags","required":false,"type":'
    '{"type":"list","element-id":10,"element":"string",'
    '"element-required":false}},'
    '{"id":3,"name":"nums","required":false,"type":'
    '{"type":"list","element-id":11,"element":"long",'
    '"element-required":true}},'
    '{"id":4,"name":"scores","required":false,"type":'
    '{"type":"list","element-id":12,"element":"double",'
    '"element-required":false}},'
    '{"id":5,"name":"flags","required":false,"type":'
    '{"type":"list","element-id":13,"element":"boolean",'
    '"element-required":false}},'
    '{"id":6,"name":"days","required":true,"type":'
    '{"type":"list","element-id":14,"element":"date",'
    '"element-required":false}}]}'
)
"""One list column per direct appender, plus `date` through `add_ints`;
`nums` has required elements and `days` is itself required."""

comptime LIST_COLUMNS = 5
comptime LIST_BIG_ROW = 18
comptime LIST_BIG_BYTES = 300000


def list_cell(i: Int, column: Int) -> Optional[List[Datum]]:
    """Row `i` of list column `column` (2..6): null lists, empty lists and
    null elements scattered so that no two columns line up."""
    var out = List[Datum]()
    if column == 2:
        if i % 7 == 3:
            return None
        if i % 7 == 5:
            return out^
        for k in range(i % 4 + 1):
            out.append(Datum.string_("t" + String(i) + "." + String(k)))
        if i % 11 == 4:
            out.append(Datum.none())
        if i == LIST_BIG_ROW:
            out.append(Datum.string_(String("x") * LIST_BIG_BYTES))
    elif column == 3:
        if i % 6 == 2:
            return None
        if i % 6 == 4:
            return out^
        out.append(Datum.long_(Int64(i)))
        out.append(Datum.long_(-Int64(i)))
        out.append(Datum.long_(Int64(i) * 1000000000000))
    elif column == 4:
        if i % 5 == 1:
            return None
        for k in range(i % 3):
            out.append(Datum.double_(Float64(i) * 0.25 + Float64(k)))
        if i % 8 == 6:
            out.append(Datum.none())
    elif column == 5:
        if i % 9 == 0:
            return None
        for k in range(i % 4):
            out.append(Datum.bool_((i + k) % 2 == 0))
        if i % 10 == 7:
            out.append(Datum.none())
    else:
        for k in range(i % 3):
            out.append(Datum.integral(P_DATE, Int64(19723 + i + k)))
        if i % 12 == 5:
            out.append(Datum.none())
    return out^


def _has_null_element(values: List[Datum]) -> Bool:
    for k in range(len(values)):
        if not values[k].valid:
            return True
    return False


def add_list_cell(
    mut b: ColumnBuilder, column: Int, cell: Optional[List[Datum]]
) raises:
    """One row through the typed appenders, or `add_datums` when the row
    holds a null element."""
    if not cell:
        b.add_null()
        return
    ref v = cell.value()
    if _has_null_element(v):
        b.add_datums(v)
    elif column == 2:
        var s = List[String]()
        for k in range(len(v)):
            s.append(v[k].s)
        b.add_strings(s)
    elif column == 3 or column == 6:
        var s = List[Int64]()
        for k in range(len(v)):
            s.append(v[k].i)
        b.add_ints(s)
    elif column == 4:
        var s = List[Float64]()
        for k in range(len(v)):
            s.append(v[k].f)
        b.add_floats(s)
    else:
        var s = List[Bool]()
        for k in range(len(v)):
            s.append(v[k].i != 0)
        b.add_bools(s)


def list_batch(schema: Schema, start: Int, n: Int) raises -> RecordBatch:
    """Rows `start ..< start + n`, built by `ColumnBuilder` and `batch_of`."""
    var cols = List[ColumnBuilder]()
    cols.append(ColumnBuilder.of(schema, 1))
    for c in range(2, 2 + LIST_COLUMNS):
        cols.append(ColumnBuilder.of(schema, c))
    for i in range(start, start + n):
        cols[0].add_int(Int64(i))
        for c in range(2, 2 + LIST_COLUMNS):
            add_list_cell(cols[c - 1], c, list_cell(i, c))
    return batch_of(cols)


def list_json(cell: Optional[List[Datum]]) -> String:
    if not cell:
        return String("null")
    ref v = cell.value()
    var out = String("[")
    for k in range(len(v)):
        if k > 0:
            out += ","
        out += v[k].to_json()
    return out + "]"


def list_batch_by_json(
    schema: Schema, start: Int, n: Int
) raises -> RecordBatch:
    """The same rows the old way: one JSON cell per row through
    `NestedBuilder` and `batch_of_columns` — the oracle `list_batch` must
    equal buffer for buffer."""
    var ids = ColumnBuilder.of(schema, 1)
    var nested = List[NestedBuilder]()
    for c in range(2, 2 + LIST_COLUMNS):
        nested.append(NestedBuilder.of(schema, c))
    for i in range(start, start + n):
        ids.add_int(Int64(i))
        for c in range(2, 2 + LIST_COLUMNS):
            nested[c - 2].add(list_json(list_cell(i, c)))
    var trees: List[ColumnTree] = [ids.build_tree()]
    for c in range(LIST_COLUMNS):
        trees.append(nested[c].build())
    return batch_of_columns(trees^)


def _assert_list_row(
    batch: RecordBatch, column: Int, row: Int, i: Int, what: String
) raises:
    """Row `row` of `batch` read back through the list readers equals
    `list_cell(i, schema column)`, where batch column `column` holds schema
    column `column + 1`."""
    var want = list_cell(i, column + 1)
    var c = list_at(batch, column, row)
    if not want:
        assert_true(c.is_null(), what + " null list")
        assert_equal(len(c), 0, what + " null list has no elements")
        return
    assert_true(not c.is_null(), what + " not a null list")
    ref v = want.value()
    assert_equal(len(c), len(v), what + " length")
    for k in range(len(v)):
        assert_equal(c.is_valid(batch, k), v[k].valid, what + " element null")
    if column + 1 == 2:
        var got = strings_at(batch, column, row).value().copy()
        for k in range(len(v)):
            assert_equal(got[k], v[k].s if v[k].valid else String(), what)
    elif column + 1 == 3 or column + 1 == 6:
        var got = ints_at(batch, column, row).value().copy()
        for k in range(len(v)):
            assert_equal(got[k], v[k].i if v[k].valid else 0, what)
    elif column + 1 == 4:
        var got = floats_at(batch, column, row).value().copy()
        for k in range(len(v)):
            assert_equal(got[k], v[k].f if v[k].valid else 0.0, what)
    else:
        var got = bools_at(batch, column, row).value().copy()
        for k in range(len(v)):
            assert_equal(got[k], v[k].valid and v[k].i != 0, what)


def test_column_builder_list_columns_match_nested_builder() raises:
    """`add_strings` / `add_ints` / `add_floats` / `add_bools` /
    `add_datums` / `add_null` on a `list<primitive>` builder, through
    `batch_of`, give exactly the arrays `NestedBuilder` gives for the same
    rows as JSON — element ids and `element-required` from the schema — and
    the readers give the rows back, a null list apart from an empty one."""
    var schema = Schema.parse(LIST_SCHEMA)
    comptime N = 300
    var direct = list_batch(schema, 0, N)
    var oracle = list_batch_by_json(schema, 0, N)
    assert_equal(direct.num_rows, N)
    assert_equal(len(direct.roots), 1 + LIST_COLUMNS)
    for k in range(len(direct.roots)):
        var what = String("column ", k)
        ref a = direct.column(k)
        ref b = oracle.column(k)
        _assert_same_array(a, b, what)
        assert_equal(a.name, b.name, what + " name")
        assert_equal(len(a.children), len(b.children), what + " children")
        if k == 0:
            continue
        assert_equal(a.type.id, AT_LIST, what)
        ref ea = direct.arena.nodes[a.children[0]]
        ref eb = oracle.arena.nodes[b.children[0]]
        _assert_same_array(ea, eb, what + " element")
        assert_equal(ea.name, eb.name, what + " element name")
        assert_equal(Int(ea.field_id), 9 + k, what + " element id")
    assert_false(direct.arena.nodes[direct.column(2).children[0]].nullable)
    assert_true(direct.arena.nodes[direct.column(1).children[0]].nullable)
    assert_false(direct.column(5).nullable)
    assert_true(direct.column(1).nullable)
    for r in range(N):
        for k in range(1, 1 + LIST_COLUMNS):
            _assert_list_row(direct, k, r, r, String("row ", r, " column ", k))
    # The big string is there whole.
    var big = strings_at(direct, 1, LIST_BIG_ROW).value().copy()
    assert_equal(big[len(big) - 1].byte_length(), LIST_BIG_BYTES)
    # A null list and an empty one, read back.
    assert_false(Bool(strings_at(direct, 1, 3)))
    assert_equal(len(strings_at(direct, 1, 5).value()), 0)
    assert_false(Bool(ints_at(direct, 2, 2)))
    assert_equal(len(ints_at(direct, 2, 4).value()), 0)
    # Built on its own, a list column is a `ColumnTree`.
    var tags = ColumnBuilder.of(schema, 2)
    tags.add_strings(["a", "b"])
    tags.add_null()
    var tree = tags.build_tree()
    assert_equal(tree.length(), 2)
    assert_equal(len(tree.arena.nodes), 2)
    assert_equal(tree.arena.nodes[0].length, 2)


def test_column_builder_list_columns_refuse_the_wrong_call() raises:
    """Each list appender checks the element type; the scalar appenders
    refuse a list column, the list ones a scalar column, and a required
    element refuses a null."""
    var schema = Schema.parse(LIST_SCHEMA)
    var nums = ColumnBuilder.of(schema, 3)
    with assert_raises(contains="not a string"):
        nums.add_strings(["a"])
    with assert_raises(contains="not a float"):
        nums.add_floats([1.0])
    with assert_raises(contains="not a boolean"):
        nums.add_bools([True])
    with assert_raises(contains="which is a list"):
        nums.add_int(1)
    with assert_raises(contains="are required"):
        nums.add_datums([Datum.long_(1), Datum.none()])
    assert_equal(len(nums), 0)
    nums.add_ints([1, 2])
    with assert_raises(contains="use build_tree"):
        _ = nums.build()
    var tags = ColumnBuilder.of(schema, 2)
    with assert_raises(contains="not an integer"):
        tags.add_ints([1])
    tags.add(Datum.string_("a"))
    with assert_raises(contains="which is a list"):
        _ = tags.build_tree()
    var ids = ColumnBuilder.of(schema, 1)
    with assert_raises(contains="not a list"):
        ids.add_strings(["a"])
    var tables = Schema.parse(NESTED_WRITE_SCHEMA)
    with assert_raises(contains="cannot build a nested column"):
        _ = ColumnBuilder.of(tables, 2)
    var batch = list_batch(schema, 0, 3)
    with assert_raises(contains="not a list"):
        _ = list_at(batch, 0, 0)
    with assert_raises(contains="not a string"):
        _ = strings_at(batch, 2, 0)


def test_list_columns_append_and_scan_back() raises:
    """A table whose list columns were built by `ColumnBuilder`, appended
    twice, reads back through a scan and the list readers row for row, and
    each element leaf's metrics say what the rows imply: one value per
    element, and one null value for every null **or empty** list."""
    var catalog = fresh_catalog(String("list_columns"))
    var schema = Schema.parse(LIST_SCHEMA)
    var table = catalog.create_table(
        String("db"),
        String("t"),
        schema,
        PartitionSpec.unpartitioned(),
        Dict[String, String](),
        2,
    )
    comptime N = 120
    for b in range(2):
        var batches = List[RecordBatch]()
        batches.append(list_batch(schema, b * N, N))
        var tx = table.new_append()
        tx.add_batches(batches)
        _ = tx.commit()
        table.refresh()
    var batch = table.scan().to_table().to_batch()
    assert_equal(batch.num_rows, 2 * N)
    var seen = List[Bool]()
    seen.resize(2 * N, False)
    for r in range(batch.num_rows):
        var i = Int(int_at(batch.column(0), r))
        seen[i] = True
        for k in range(1, 1 + LIST_COLUMNS):
            _assert_list_row(batch, k, r, i, String("id ", i, " column ", k))
    for i in range(2 * N):
        assert_true(seen[i], String("id ", i))
    # The element leaves' counts, summed over the data files.
    var values = List[Int64]()
    var nulls = List[Int64]()
    values.resize(LIST_COLUMNS, 0)
    nulls.resize(LIST_COLUMNS, 0)
    var tasks = table.scan().plan_files()
    for t in range(len(tasks)):
        ref df = tasks[t].data_file
        for m in range(len(df.metrics)):
            var id = df.metrics[m].field_id
            if id >= 10 and id < 10 + LIST_COLUMNS:
                assert_true(df.metrics[m].has_value_count)
                values[id - 10] += df.metrics[m].value_count
                nulls[id - 10] += df.metrics[m].null_value_count
    for c in range(LIST_COLUMNS):
        var want_values: Int64 = 0
        var want_nulls: Int64 = 0
        for i in range(2 * N):
            var cell = list_cell(i, c + 2)
            if not cell or len(cell.value()) == 0:
                want_values += 1
                want_nulls += 1
                continue
            ref v = cell.value()
            want_values += Int64(len(v))
            for k in range(len(v)):
                if not v[k].valid:
                    want_nulls += 1
        assert_equal(values[c], want_values, String("value count ", 10 + c))
        assert_equal(nulls[c], want_nulls, String("null count ", 10 + c))


# ══ metadata tables vs PyIceberg's `table.inspect` ══════════════════════════
def test_metadata_tables_match_pyiceberg() raises:
    """Every metadata table of every fixture equals PyIceberg 0.11.1's
    `table.inspect.<name>()` column by column: name, Arrow type, nullability
    and every cell. The oracle files come from tools/oracle_inspect.py, which
    opened each table at its original warehouse location, so the current
    metadata file is named by that location here too."""
    var idx = fixture_index()
    var names = _split_commas(METADATA_TABLES)
    var cells = 0
    for t in range(idx.size(idx.root)):
        var table = idx.key_at(idx.root, t)
        var m = load_fixture_metadata(table)
        var location = (
            WAREHOUSE_PREFIX
            + "/"
            + table
            + "/metadata/"
            + idx.req_string(idx.at(idx.root, t), "current_metadata")
        )
        for ref name in names:
            var what = table + "." + name
            var batch = metadata_table(name, m, fixture_io(), location)
            var oracle = parse_json(
                read_file(
                    FIXTURES + "/" + table + "/oracle/inspect_" + name + ".json"
                )
            )
            var cols = oracle.get(oracle.root, "columns")
            assert_equal(len(batch.roots), oracle.size(cols), what)
            for k in range(oracle.size(cols)):
                var col = oracle.at(cols, k)
                var n = batch.roots[k]
                ref a = batch.arena.nodes[n]
                var column = what + "." + a.name
                assert_equal(a.name, oracle.req_string(col, "name"), what)
                assert_equal(
                    arrow_type_name(batch.arena, n),
                    oracle.req_string(col, "type"),
                    column,
                )
                assert_equal(
                    a.nullable, oracle.opt_bool(col, "nullable", True), column
                )
                var expected = oracle.get(col, "cells")
                assert_equal(batch.num_rows, oracle.size(expected), column)
                for r in range(batch.num_rows):
                    assert_equal(
                        arrow_cell_json(batch.arena, n, r),
                        oracle.as_string(oracle.at(expected, r)),
                        column + "[" + String(r) + "]",
                    )
                    cells += 1
    # 12 tables x 6 metadata tables; the count only guards against a
    # comparison that silently compared nothing.
    assert_true(cells > 1000)


def test_metadata_tables_shapes() raises:
    """What the oracle cannot show on these fixtures: a `main` ref made up
    for a table whose metadata has none, an unknown table name, and the
    `partition` struct as the union of two specs."""
    var m = load_fixture_metadata("unpartitioned")
    m.refs = []
    var refs = metadata_table("refs", m, fixture_io(), "")
    assert_equal(refs.num_rows, 1)
    assert_equal(arrow_cell_json(refs.arena, refs.roots[0], 0), '"main"')
    assert_equal(arrow_cell_json(refs.arena, refs.roots[1], 0), '"BRANCH"')
    with assert_raises(contains="no metadata table"):
        _ = metadata_table("entries", m, fixture_io(), "")

    # bucket_part gains a second spec, identity(region) at field id 1001;
    # its files were all written under spec 0, so `region` is null in each.
    var b = load_fixture_metadata("bucket_part")
    var spec = b.spec()
    spec.spec_id = 1
    spec.fields.append(
        PartitionField.single(
            2, 1001, String("region"), parse_transform("identity")
        )
    )
    b.partition_specs.append(spec^)
    var files = metadata_table("files", b, fixture_io(), "")
    var p = files.roots[4]
    assert_equal(
        arrow_type_name(files.arena, p),
        "struct<id_bucket: int32, region: large_string>",
    )
    for r in range(files.num_rows):
        assert_true(
            arrow_cell_json(files.arena, p, r).endswith(',"region":null}')
        )


# ── column defaults ────────────────────────────────────────────────────────
# The JSON texts are the spec's own examples from "JSON single-value
# serialization" (time, timestamps and `fixed` exactly as the spec writes
# them); the epoch numbers behind them were computed with Python's
# `datetime`, not with this library.

comptime DEFAULTS_SCHEMA = String(
    '{"schema-id":0,"type":"struct","fields":['
    '{"id":1,"name":"b","required":false,"type":"boolean"},'
    '{"id":2,"name":"i","required":false,"type":"int"},'
    '{"id":3,"name":"l","required":false,"type":"long"},'
    '{"id":4,"name":"f","required":false,"type":"float"},'
    '{"id":5,"name":"d","required":false,"type":"double"},'
    '{"id":6,"name":"dec","required":false,"type":"decimal(9, 2)"},'
    '{"id":7,"name":"day","required":false,"type":"date"},'
    '{"id":8,"name":"t","required":false,"type":"time"},'
    '{"id":9,"name":"ts","required":false,"type":"timestamp"},'
    '{"id":10,"name":"tstz","required":false,"type":"timestamptz"},'
    '{"id":11,"name":"tsn","required":false,"type":"timestamp_ns"},'
    '{"id":12,"name":"tstzn","required":false,"type":"timestamptz_ns"},'
    '{"id":13,"name":"s","required":false,"type":"string"},'
    '{"id":14,"name":"u","required":false,"type":"uuid"},'
    '{"id":15,"name":"fx","required":false,"type":"fixed[4]"},'
    '{"id":16,"name":"bin","required":false,"type":"binary"},'
    '{"id":17,"name":"v","required":false,"type":"variant"},'
    '{"id":18,"name":"st","required":false,"type":{"type":"struct",'
    '"fields":[{"id":19,"name":"x","required":false,"type":"int"}]}}]}'
)


def _default_form(s: Schema, id: Int, value: Datum) raises -> String:
    var f = s.find_field(id)
    return default_json_for(s.store, f.type, value, f.name)


def _check_default_form(s: Schema, id: Int, value: Datum, want: String) raises:
    """`value` is written as `want`, and `want` parses back to `value`."""
    var f = s.find_field(id)
    assert_equal(_default_form(s, id, value), want, f.name)
    ref n = s.store.nodes[f.type]
    var doc = parse_json(want)
    var back = datum_from_json_prim(
        n.prim, n.precision, n.scale, n.length, doc, doc.root
    )
    assert_equal(compare(back, value), 0, f.name + " parses back")
    assert_equal(back.kind, n.prim, f.name + " parses as its own type")


def test_default_json_single_value_forms() raises:
    var s = Schema.parse(DEFAULTS_SCHEMA)
    _check_default_form(s, 1, Datum.bool_(True), "true")
    _check_default_form(s, 2, Datum.int_(34), "34")
    _check_default_form(s, 3, Datum.long_(34), "34")
    _check_default_form(s, 4, Datum.float_(1.0), "1.0")
    _check_default_form(s, 5, Datum.double_(1.0), "1.0")
    _check_default_form(s, 6, Datum.decimal_int(1420, 9, 2), '"14.20"')
    _check_default_form(s, 7, Datum.integral(P_DATE, 17486), '"2017-11-16"')
    _check_default_form(
        s, 8, Datum.integral(P_TIME, 81068123456), '"22:31:08.123456"'
    )
    _check_default_form(
        s,
        9,
        Datum.integral(P_TIMESTAMP, 1510871468123456),
        '"2017-11-16T22:31:08.123456"',
    )
    _check_default_form(
        s,
        10,
        Datum.integral(P_TIMESTAMPTZ, 1510871468123456),
        '"2017-11-16T22:31:08.123456+00:00"',
    )
    _check_default_form(
        s,
        11,
        Datum.integral(P_TIMESTAMP_NS, 1510871468123456789),
        '"2017-11-16T22:31:08.123456789"',
    )
    _check_default_form(
        s,
        12,
        Datum.integral(P_TIMESTAMPTZ_NS, 1510871468123456789),
        '"2017-11-16T22:31:08.123456789+00:00"',
    )
    _check_default_form(s, 13, Datum.string_("iceberg"), '"iceberg"')
    _check_default_form(
        s,
        14,
        Datum.uuid_(uuid_bytes("f79c3e09-677c-4bbd-a479-3f349cb785e7")),
        '"f79c3e09-677c-4bbd-a479-3f349cb785e7"',
    )
    _check_default_form(
        s, 15, Datum.fixed_(hex_bytes("000102ff")), '"000102ff"'
    )
    _check_default_form(s, 16, Datum.binary_(hex_bytes("0000ff")), '"0000ff"')

    # A float is written as itself, not as the double nearest it.
    assert_equal(_default_form(s, 4, Datum.float_(1.1)), "1.1")
    assert_equal(_default_form(s, 5, Datum.double_(0.1)), "0.1")
    # Lossless conversions, as Java's `Literal.to` makes them.
    assert_equal(_default_form(s, 3, Datum.int_(5)), "5")
    assert_equal(_default_form(s, 2, Datum.long_(-5)), "-5")
    assert_equal(_default_form(s, 5, Datum.float_(1.5)), "1.5")
    assert_equal(_default_form(s, 4, Datum.double_(0.5)), "0.5")
    assert_equal(_default_form(s, 7, Datum.int_(17486)), '"2017-11-16"')
    assert_equal(_default_form(s, 16, Datum.fixed_(hex_bytes("ab"))), '"ab"')
    # And the type's own JSON text, given as a string.
    assert_equal(_default_form(s, 6, Datum.string_("14.20")), '"14.20"')
    assert_equal(_default_form(s, 6, Datum.string_("-0.05")), '"-0.05"')
    assert_equal(
        _default_form(s, 7, Datum.string_("2017-11-16")), '"2017-11-16"'
    )
    assert_equal(
        _default_form(s, 10, Datum.string_("2017-11-16T22:31:08.123456Z")),
        '"2017-11-16T22:31:08.123456+00:00"',
    )
    assert_equal(
        _default_form(
            s, 14, Datum.string_("F79C3E09-677C-4BBD-A479-3F349CB785E7")
        ),
        '"f79c3e09-677c-4bbd-a479-3f349cb785e7"',
    )
    assert_equal(_default_form(s, 3, Datum.string_("34")), "34")
    assert_equal(_default_form(s, 1, Datum.string_("false")), "false")
    assert_equal(_default_form(s, 4, Datum.string_("1.1")), "1.1")

    def refused(s: Schema, id: Int, value: Datum, contains: String) raises:
        with assert_raises(contains=contains):
            _ = _default_form(s, id, value)

    refused(s, 2, Datum.long_(2147483648), "does not fit 'i'")
    refused(s, 4, Datum.double_(0.1), "does not fit 'f'")
    refused(s, 5, Datum.double_(Float64(0.0) / Float64(0.0)), "finite")
    refused(s, 6, Datum.decimal_int(1420, 9, 3), "does not fit 'dec'")
    refused(s, 6, Datum.decimal_int(1234567890, 10, 2), "does not fit")
    refused(s, 6, Datum.string_("14.2"), "scale 1")
    refused(s, 8, Datum.integral(P_TIME, 86400000000), "does not fit 't'")
    refused(s, 9, Datum.integral(P_DATE, 1), "does not fit 'ts'")
    refused(s, 13, Datum.long_(1), "does not fit 's'")
    refused(s, 2, Datum.string_("1.5"), "is not a valid int")
    refused(s, 1, Datum.string_("1"), "is not a valid boolean")
    refused(s, 15, Datum.fixed_(hex_bytes("0001")), "does not fit 'fx'")
    refused(s, 17, Datum.string_("x"), "must default to null")
    refused(s, 18, Datum.int_(1), "only a primitive column")


def _field_named(s: Schema, name: String) raises -> NestedField:
    var af = s.find_by_name(name)
    var owner = s.root
    if af.parent >= 0:
        owner = s.flat[af.parent].type
    return s.store.nodes[owner].fields[af.child_pos].copy()


def test_update_schema_column_defaults() raises:
    """`add_column` with a default sets both defaults and allows a required
    column; `set_column_default` moves the `write-default` only."""
    var base = Schema.parse(EVOLVE_SCHEMA)
    var u = UpdateSchema()
    u.add_column("note", "string", default=Datum.string_("n/a"))
    u.add_column("qty2", "long", "count", required=True, default=Datum.int_(7))
    u.add_nested_column(
        "addr", "zip", "int", required=True, default=Datum.int_(0)
    )
    u.set_column_default("note", Datum.string_("later"))
    var s = u.apply(base, 7)[0].copy()
    var note = _field_named(s, "note")
    assert_false(note.required)
    assert_true(note.has_initial_default and note.has_write_default)
    assert_equal(note.initial_default, '"n/a"')
    assert_equal(note.write_default, '"later"')
    var qty = _field_named(s, "qty2")
    assert_true(qty.required)
    assert_equal(qty.doc, "count")
    assert_equal(qty.initial_default, "7")
    assert_equal(qty.write_default, "7")
    var zip = _field_named(s, "addr.zip")
    assert_true(zip.required)
    assert_equal(zip.initial_default, "0")
    assert_equal(zip.write_default, "0")
    # What the metadata says, read back as metadata.
    var back = Schema.parse(s.to_json())
    assert_equal(_field_named(back, "addr.zip").initial_default, "0")
    assert_equal(_field_named(back, "note").write_default, '"later"')

    # A later change moves `write-default` and never `initial-default`.
    var v = UpdateSchema()
    v.set_column_default("qty2", Datum.long_(9))
    v.set_column_default("note", Datum.none())
    var t = v.apply(s, 9)[0].copy()
    assert_equal(_field_named(t, "qty2").initial_default, "7")
    assert_equal(_field_named(t, "qty2").write_default, "9")
    assert_false(_field_named(t, "note").has_write_default)
    assert_equal(_field_named(t, "note").initial_default, '"n/a"')
    # A column the table was created with gets a write-default and no
    # initial-default: nothing was written before it existed.
    var w = UpdateSchema()
    w.set_column_default("qty", Datum.int_(3))
    var x = w.apply(base, 7)[0].copy()
    assert_equal(_field_named(x, "qty").write_default, "3")
    assert_false(_field_named(x, "qty").has_initial_default)

    with assert_raises(contains="cannot add required column without a default"):
        var r = UpdateSchema()
        r.add_column("r", "int", required=True)
    with assert_raises(contains="cannot add required column without a default"):
        var r = UpdateSchema()
        r.add_nested_column("addr", "r", "int", required=True)

    def refuses(u: UpdateSchema, base: Schema, contains: String) raises:
        with assert_raises(contains=contains):
            _ = u.apply(base, 9)

    var nested = UpdateSchema()
    nested.add_column(
        "st",
        '{"type":"struct","fields":[]}',
        default=Datum.int_(1),
    )
    refuses(nested, s, "only a primitive column")
    var variant = UpdateSchema()
    variant.add_column("vv", "variant", default=Datum.string_("x"))
    refuses(variant, s, "must default to null")
    var misfit = UpdateSchema()
    misfit.add_column("m", "int", default=Datum.string_("x1"))
    refuses(misfit, s, "default")
    var clear = UpdateSchema()
    clear.set_column_default("qty2", Datum.none())
    refuses(clear, s, "cannot clear the default of required column 'qty2'")
    var missing = UpdateSchema()
    missing.set_column_default("nope", Datum.int_(1))
    refuses(missing, s, "no field 'nope'")
    var element = UpdateSchema()
    element.set_column_default("tags.element", Datum.int_(1))
    refuses(element, s, "no default of its own")
    var gone = UpdateSchema()
    gone.delete_column("note")
    gone.set_column_default("note", Datum.string_("x"))
    refuses(gone, s, "this update deletes it")
    var changed = UpdateSchema()
    changed.set_column_default("note", Datum.string_("x"))
    changed.delete_column("note")
    refuses(changed, s, "has updates")


def test_column_defaults_need_format_v3() raises:
    """Java's rule: no default before v3. A plain add still works."""
    var catalog = fresh_catalog("defaults_v2")
    var schema = Schema.parse(WRITE_SCHEMA)
    _ = catalog.create_table(
        String("db"), String("t"), schema, PartitionSpec.unpartitioned()
    )
    var t = catalog.load_table(String("db"), String("t"))
    var u = UpdateSchema()
    u.add_column("n", "long", default=Datum.long_(1))
    with assert_raises(contains="column defaults need format version 3"):
        _ = t.update_schema(u)
    var w = UpdateSchema()
    w.set_column_default("amount", Datum.double_(1.0))
    with assert_raises(contains="this table is v2"):
        _ = t.update_schema(w)
    var plain = UpdateSchema()
    plain.add_column("n", "long")
    assert_equal(t.update_schema(plain).find_by_name("n").id, 6)


def _metrics_of(df: DataFile, field_id: Int) raises -> ColumnMetrics:
    for k in range(len(df.metrics)):
        if df.metrics[k].field_id == field_id:
            return df.metrics[k].copy()
    raise Error("no metrics for field " + String(field_id))


def test_column_defaults_end_to_end() raises:
    """Rows written before a column existed read its `initial-default`; rows
    appended without it hold its `write-default`, and the new file's
    metrics say so. A required column the batch lacks, with no default, is
    an error."""
    var catalog = fresh_catalog("defaults_e2e")
    var schema = Schema.parse(WRITE_SCHEMA)
    _ = catalog.create_table(
        String("db"),
        String("t"),
        schema,
        PartitionSpec.unpartitioned(),
        Dict[String, String](),
        3,
    )
    var t = catalog.load_table(String("db"), String("t"))
    var first = List[RecordBatch]()
    first.append(write_batch(schema, 0, 6))
    _ = t.append(first)
    var before = t.metadata.current_snapshot_id

    var u = UpdateSchema()
    u.add_column("note", "string", default=Datum.string_("first"))
    u.add_column("qty", "int", required=True, default=Datum.int_(7))
    u.add_column("extra", "long")
    var evolved = t.update_schema(u)
    assert_equal(evolved.find_by_name("note").id, 6)
    assert_equal(evolved.find_by_name("qty").id, 7)
    var v = UpdateSchema()
    v.set_column_default("note", Datum.string_("later"))
    v.set_column_default("qty", Datum.int_(9))
    _ = t.update_schema(v)

    var back = catalog.load_table(String("db"), String("t"))
    var now = back.metadata.schema()
    assert_equal(_field_named(now, "note").initial_default, '"first"')
    assert_equal(_field_named(now, "note").write_default, '"later"')
    assert_equal(_field_named(now, "qty").initial_default, "7")
    assert_equal(_field_named(now, "qty").write_default, "9")

    # Four rows from a batch shaped like the original schema.
    var second = List[RecordBatch]()
    second.append(write_batch(schema, 6, 4))
    _ = back.append(second)

    var all = (
        back.scan()
        .select([String("id"), String("note"), String("qty"), String("extra")])
        .to_table()
    )
    assert_equal(all.num_rows(), 10)
    for r in range(all.num_rows()):
        var id = Int(all.value(r, 0).i)
        assert_false(all.value(r, 3).valid, "extra has no default")
        if id < 6:
            assert_equal(all.value(r, 1).s, "first", "old row " + String(id))
            assert_equal(Int(all.value(r, 2).i), 7)
        else:
            assert_equal(all.value(r, 1).s, "later", "new row " + String(id))
            assert_equal(Int(all.value(r, 2).i), 9)
    assert_equal(back.scan().filter('["=","qty",9]').to_table().num_rows(), 4)
    assert_equal(
        back.scan().filter('["=","note","first"]').to_table().num_rows(), 6
    )
    # The snapshot before the change has no such columns.
    var then = back.scan().use_snapshot(before).to_table()
    assert_equal(then.num_columns(), 5)

    # The new file's metrics are the values written, not nulls.
    var tasks = back.scan().plan_files()
    var found = False
    for k in range(len(tasks)):
        ref df = tasks[k].data_file
        if df.record_count != 4:
            continue
        found = True
        var note = _metrics_of(df, 6)
        assert_equal(note.value_count, 4)
        assert_equal(note.null_value_count, 0)
        assert_true(note.has_lower and note.has_upper)
        assert_equal(
            datum_from_bytes_prim(P_STRING, 0, 0, 0, note.lower_bound).s,
            "later",
        )
        assert_equal(
            datum_from_bytes_prim(P_STRING, 0, 0, 0, note.upper_bound).s,
            "later",
        )
        var qty = _metrics_of(df, 7)
        assert_equal(qty.value_count, 4)
        assert_equal(qty.null_value_count, 0)
        assert_equal(
            Int(datum_from_bytes_prim(P_INT, 0, 0, 0, qty.lower_bound).i), 9
        )
        assert_equal(
            Int(datum_from_bytes_prim(P_INT, 0, 0, 0, qty.upper_bound).i), 9
        )
        var extra = _metrics_of(df, 8)
        assert_equal(extra.null_value_count, 4)
        assert_false(extra.has_lower)
    assert_true(found, "the appended file is planned")

    # A required column with no write-default cannot be left out.
    var region = ColumnBuilder.of(schema, 2)
    region.add(Datum.string_("eu"))
    var bad = List[RecordBatch]()
    bad.append(batch_of([region^]))
    with assert_raises(contains="required field 'id'"):
        _ = back.append(bad)


def test_column_defaults_inside_a_struct() raises:
    """A field added to a struct with a default: old files read the
    `initial-default`, a batch whose struct lacks it writes the
    `write-default` — rows whose struct is null stay null."""
    var catalog = fresh_catalog("defaults_nested")
    var schema = Schema.parse(NESTED_WRITE_SCHEMA)
    _ = catalog.create_table(
        String("db"),
        String("t"),
        schema,
        PartitionSpec.unpartitioned(),
        Dict[String, String](),
        3,
    )
    var t = catalog.load_table(String("db"), String("t"))
    var first = List[RecordBatch]()
    first.append(nested_write_batch(schema, 0, 6))
    _ = t.append(first)
    var u = UpdateSchema()
    u.add_nested_column(
        "addr", "country", "string", required=True, default=Datum.string_("xx")
    )
    u.set_column_default("addr.country", Datum.string_("yy"))
    _ = t.update_schema(u)
    # A struct one field short, as the original schema shapes it.
    var second = List[RecordBatch]()
    second.append(nested_write_batch(schema, 6, 4))
    _ = t.append(second)
    var back = catalog.load_table(String("db"), String("t"))
    # i % 5 == 3 has a null `addr`: row 3 in the first file, 8 in the second.
    assert_equal(
        back.scan().filter('["=","addr.country","xx"]').to_table().num_rows(),
        5,
    )
    assert_equal(
        back.scan().filter('["=","addr.country","yy"]').to_table().num_rows(),
        3,
    )


def _sql_catalog_column_defaults_on(backend: String) raises:
    var cat = fresh_sql_catalog("defaults", backend)
    cat.create_namespace("db")
    var schema = Schema.parse(WRITE_SCHEMA)
    _ = cat.create_table(
        "db",
        "t",
        schema,
        PartitionSpec.unpartitioned(),
        Dict[String, String](),
        3,
    )
    var first = List[RecordBatch]()
    first.append(write_batch(schema, 0, 5))
    _ = cat.append("db", "t", first)
    var u = UpdateSchema()
    u.add_column("note", "string", default=Datum.string_("old"))
    u.set_column_default("note", Datum.string_("new"))
    _ = cat.update_schema("db", "t", u)
    var loaded = cat.load_table("db", "t").metadata.schema()
    assert_equal(_field_named(loaded, "note").initial_default, '"old"')
    assert_equal(_field_named(loaded, "note").write_default, '"new"')
    var second = List[RecordBatch]()
    second.append(write_batch(schema, 5, 3))
    _ = cat.append("db", "t", second)
    var t = cat.load_table("db", "t")
    assert_equal(t.scan().filter('["=","note","old"]').to_table().num_rows(), 5)
    assert_equal(t.scan().filter('["=","note","new"]').to_table().num_rows(), 3)


def test_sql_catalog_column_defaults() raises:
    for backend in sql_catalog_backends():
        _sql_catalog_column_defaults_on(backend)


def test_rest_column_defaults() raises:
    """Through the mock REST server: the defaults travel in `add-schema`."""
    if getenv("ICEBERG_TEST_REST", "") == "":
        print("  (skipped: no ICEBERG_TEST_REST)")
        return
    var catalog = rest_write_catalog()
    var schema = Schema.parse(WRITE_SCHEMA)
    var name = String("column_defaults_v3")
    _ = catalog.create_table(
        String("wr"),
        name,
        schema,
        PartitionSpec.unpartitioned(),
        Dict[String, String](),
        3,
    )
    var first = List[RecordBatch]()
    first.append(write_batch(schema, 0, 4))
    _ = catalog.append(String("wr"), name, first)
    var u = UpdateSchema()
    u.add_column("qty", "int", required=True, default=Datum.int_(1))
    u.set_column_default("qty", Datum.int_(2))
    _ = catalog.update_schema(String("wr"), name, u)
    var loaded = catalog.load_table(String("wr"), name).metadata.schema()
    assert_equal(_field_named(loaded, "qty").initial_default, "1")
    assert_equal(_field_named(loaded, "qty").write_default, "2")
    var second = List[RecordBatch]()
    second.append(write_batch(schema, 4, 2))
    _ = catalog.append(String("wr"), name, second)
    var t = catalog.load_table(String("wr"), name)
    assert_equal(t.scan().filter('["=","qty",1]').to_table().num_rows(), 4)
    assert_equal(t.scan().filter('["=","qty",2]').to_table().num_rows(), 2)


# ══ scan memory (#138) ══════════════════════════════════════════════════════
# A streamed scan of one large file split into many tasks used to grow to the
# file's size on macOS: every task built a buffer as long as the file and the
# allocator handed each task the block the last one freed, so the stretches
# they filled added up. The check needs a fresh process, because a peak
# resident size cannot be re-taken: tests/run_tests.sh runs
# `iceberg-test --scan-memory <dir>`.
comptime SCAN_MEMORY_ROWS = 8_000_000
"""Four 8-byte columns: a 256 MB uncompressed file."""
comptime SCAN_MEMORY_GROUP_ROWS = 125_000
"""Row groups of 4 MB, so the file has 64 of them."""
comptime SCAN_MEMORY_SPLIT = 16_000_000
"""Four row groups a task: 16 tasks over the one file."""
comptime SCAN_MEMORY_BOUND = 96 * 1024 * 1024
"""What the scan may add to the process's peak resident size: under 0.4 of
the file. Reading a task at a time holds its fetched chunks, its decoded
rows and the next task being fetched, about four splits (64 MB); the file
itself is 256 MB."""


def _peak_rss_bytes() -> Int:
    """`ru_maxrss`: bytes on macOS, KiB on Linux."""
    var usage = List[Int64](length=18, fill=0)
    _ = external_call["getrusage", Int32](Int32(0), usage.unsafe_ptr())
    # Two `timeval`s (16 bytes each), then `ru_maxrss`.
    comptime if CompilationTarget.is_linux():
        return Int(usage[4]) * 1024
    else:
        return Int(usage[4])


def _scan_memory_value(i: Int, column: Int) -> Int64:
    """Values no dictionary or codec can shrink; column 1 is the row number."""
    if column == 1:
        return Int64(i)
    var x = UInt64(i * 3 + column) * 0x9E3779B97F4A7C15
    x ^= x >> 29
    return Int64(x & 0x3FFFFFFFFFFFFFFF)


def scan_memory_check(warehouse: String) raises:
    """Writes one 256 MB data file of 64 row groups, a row group at a time,
    then streams it back in 16 split tasks, one at a time, and fails if the
    scan raised the peak resident size by `SCAN_MEMORY_BOUND` or more."""
    var schema = Schema.parse(
        '{"schema-id":0,"type":"struct","fields":['
        '{"id":1,"name":"id","required":true,"type":"long"},'
        '{"id":2,"name":"a","required":true,"type":"long"},'
        '{"id":3,"name":"b","required":true,"type":"long"},'
        '{"id":4,"name":"c","required":true,"type":"long"}]}'
    )
    makedirs(warehouse, exist_ok=True)
    var table = FilesystemCatalog.local(warehouse).create_table(
        String("db"),
        String("big"),
        schema,
        PartitionSpec.unpartitioned(),
        Dict[String, String](),
        2,
    )
    var dir = join_path(table.metadata.location, "data")
    makedirs(dir, exist_ok=True)
    var path = join_path(dir, "big.parquet")
    var opts = WriterOptions()
    opts.codec = CompressionCodec.UNCOMPRESSED.value
    opts.row_group_size = SCAN_MEMORY_GROUP_ROWS
    opts.use_dictionary = False
    var writer = ParquetWriter[AllCodecs](opts^)
    writer.add_metadata("iceberg.schema", schema.to_json())
    var sink = FileSink(path)
    var at = 0
    while at < SCAN_MEMORY_ROWS:
        var cols = List[ColumnBuilder]()
        for c in range(1, 5):
            var col = ColumnBuilder.of(schema, c)
            for i in range(at, at + SCAN_MEMORY_GROUP_ROWS):
                col.add_int(_scan_memory_value(i, c))
            cols.append(col^)
        var batch = batch_of(cols)
        writer.write_batch_to(batch.arena, batch.roots, sink)
        at += SCAN_MEMORY_GROUP_ROWS
    var written = writer^.finish_to(sink)
    sink.close()
    var tx = table.new_append()
    tx.add_data_file(
        data_file_from_footer(
            written.metadata,
            written.file_size,
            path,
            schema,
            PartitionSpec.unpartitioned(),
            List[Datum](),
            0,
            WriteOptions(),
        )
    )
    _ = tx.commit()

    var options = ScanOptions()
    options.files_at_once = 1
    options.batch_size = 65536
    var before = _peak_rss_bytes()
    var reader = (
        Table.load_local(table.metadata.location)
        .scan()
        .with_split_size(SCAN_MEMORY_SPLIT)
        .to_batch_reader(options)
    )
    var tasks = reader.num_tasks()
    var rows = 0
    var ids: Int64 = 0
    while True:
        var next = reader.next_batch()
        if not next:
            break
        var batch = next.take()
        ref col = batch.column(0)
        var p = col.values.unsafe_ptr().unsafe_bitcast[Int64]()
        for k in range(batch.num_rows):
            ids += p[unsafe_offset=k]
        rows += batch.num_rows
    var grew = _peak_rss_bytes() - before
    print(
        "scan memory:",
        written.file_size // (1024 * 1024),
        "MiB file,",
        tasks,
        "tasks,",
        rows,
        "rows, peak resident size grew by",
        grew // (1024 * 1024),
        "MiB (bound",
        SCAN_MEMORY_BOUND // (1024 * 1024),
        "MiB)",
    )
    assert_equal(tasks, 16)
    assert_equal(rows, SCAN_MEMORY_ROWS)
    var n = Int64(SCAN_MEMORY_ROWS)
    assert_equal(ids, n * (n - 1) // 2)
    assert_true(
        grew < SCAN_MEMORY_BOUND,
        "a split scan of one file grew the peak resident size by "
        + String(grew // (1024 * 1024))
        + " MiB",
    )


# ── shredded variant on write ───────────────────────────────────────────────
from iceberg.variant import parse_variant_shredding
from iceberg.write import PROP_VARIANT_SHREDDING_PREFIX
from parquet.variant_shred import SHRED_ARRAY, SHRED_OBJECT, SHRED_PRIMITIVE

comptime V_SHAPE = String("struct<a: long, ok: boolean, tags: list<string>>")


def shredded_variant_table(
    scenario: String, var properties: Dict[String, String]
) raises -> Table:
    """`variant_table` with table properties: the same rows, two appends."""
    var catalog = fresh_catalog(scenario)
    var schema = Schema.parse(VARIANT_SCHEMA)
    var table = catalog.create_table(
        String("db"),
        String("t"),
        schema,
        PartitionSpec.unpartitioned(),
        properties^,
        3,
    )
    for b in range(2):
        var batches = List[RecordBatch]()
        batches.append(variant_batch(schema, b * 5, 5))
        var tx = table.new_append()
        tx.add_batches(batches)
        _ = tx.commit()
        table.refresh()
    return table^


def _leaves_of(path: String) raises -> List[String]:
    var r = ParquetReader.open(strip_scheme(path))
    var out = List[String]()
    for k in range(len(r.schema.leaves)):
        out.append(r.schema.leaves[k].dotted())
    return out^


def test_variant_shredding_shape_parses() raises:
    var s = parse_variant_shredding(
        "struct<a: long, tags: list<string>, at: struct<t: timestamptz_ns,"
        " d: decimal(20, 2)>, u: uuid>"
    )
    var root = s.root()
    assert_equal(s.kinds[root], SHRED_OBJECT)
    assert_equal(len(s.names[root]), 4)
    assert_equal(s.names[root][3], "u")
    assert_equal(s.kinds[s.kids[root][1]], SHRED_ARRAY)
    var at = s.kids[root][2]
    assert_equal(s.kinds[at], SHRED_OBJECT)
    var d = s.kids[at][1]
    assert_equal(s.kinds[d], SHRED_PRIMITIVE)
    assert_equal(s.types[d].precision, 20)
    assert_equal(s.types[d].scale, 2)
    assert_equal(parse_variant_shredding(" long ").kinds[0], SHRED_PRIMITIVE)
    var small = parse_variant_shredding("decimal(9, 2)")
    assert_equal(small.types[0].precision, 9)
    for bad in [
        String("struct<>"),
        String("list<int"),
        String("frob"),
        String("long long"),
        String("struct<a: int, a: int>"),
        String("struct<a int>"),
    ]:
        with assert_raises(contains="variant"):
            _ = parse_variant_shredding(bad)


def test_variant_shredded_append_round_trip() raises:
    """With the shredding property set, `v` is written shredded and every
    cell reads back as it does unshredded; the metrics are the same; the
    other variant columns are written as before."""
    var props = Dict[String, String]()
    props[PROP_VARIANT_SHREDDING_PREFIX + "v"] = V_SHAPE
    var table = shredded_variant_table(String("variant_shred"), props^)
    var cells = variant_cells(table)
    assert_equal(len(cells), 10)
    for i in range(10):
        assert_equal(cells[Int64(i)], _want_variant_row(i), "row " + String(i))
    var tasks = table.scan().plan_files()
    assert_equal(len(tasks), 2)
    for t in range(len(tasks)):
        ref df = tasks[t].data_file
        var leaves = _leaves_of(df.file_path)
        assert_true("v.typed_value.a.typed_value" in leaves)
        assert_true(
            "v.typed_value.tags.typed_value.list.element.typed_value" in leaves
        )
        # Only the top-level column named is shredded.
        for k in range(len(leaves)):
            if leaves[k].startswith("s.") or leaves[k].startswith("l."):
                assert_false("typed_value" in leaves[k], leaves[k])
        for k in range(len(df.metrics)):
            ref m = df.metrics[k]
            if m.field_id != 2:
                continue
            assert_equal(m.value_count, 5)
            assert_equal(m.null_value_count, 1)
            # One object per file (`a` is 0 or 5): `a` and `ok` get bounds,
            # `tags`, an array, none.
            assert_true(m.has_lower and m.has_upper)
            var lo = variant_bound_json(m.lower_bound)
            assert_true(
                lo == "{\"$['a']\":0,\"$['ok']\":true}"
                or lo == "{\"$['a']\":5,\"$['ok']\":true}",
                lo,
            )
            assert_equal(variant_bound_json(m.upper_bound), lo)
    # The JSON output, and a filter on another column, see the same values.
    var rows = table.scan().filter('["=","id",5]').select(["v"]).to_table()
    assert_equal(rows.to_json(), '[{"v":{"a":5,"ok":true,"tags":["x","y"]}}]')


def test_variant_shredding_is_off_by_default() raises:
    var table = variant_table(String("variant_unshredded"))
    var tasks = table.scan().plan_files()
    for t in range(len(tasks)):
        var leaves = _leaves_of(tasks[t].data_file.file_path)
        for k in range(len(leaves)):
            assert_false("typed_value" in leaves[k], leaves[k])


def test_variant_shredding_survives_rewrites() raises:
    """A copy-on-write delete rewrites files with the same properties, so
    what it writes is shredded too; the rows left read the same."""
    var props = Dict[String, String]()
    props[PROP_VARIANT_SHREDDING_PREFIX + "v"] = V_SHAPE
    var table = shredded_variant_table(String("variant_shred_cow"), props^)
    _ = table.delete_where('["in","id",[0,6]]', "copy-on-write")
    table.refresh()
    var cells = variant_cells(table)
    assert_equal(len(cells), 8)
    for i in range(10):
        if i == 0 or i == 6:
            continue
        assert_equal(cells[Int64(i)], _want_variant_row(i), "row " + String(i))
    var tasks = table.scan().plan_files()
    for t in range(len(tasks)):
        var leaves = _leaves_of(tasks[t].data_file.file_path)
        assert_true("v.typed_value.ok.typed_value" in leaves)


def test_variant_shredding_refusals() raises:
    # A column that is not a variant.
    var props = Dict[String, String]()
    props[PROP_VARIANT_SHREDDING_PREFIX + "id"] = String("long")
    with assert_raises(contains="only a variant column"):
        _ = shredded_variant_table(String("variant_shred_id"), props^)
    # A shape that does not parse.
    var bad = Dict[String, String]()
    bad[PROP_VARIANT_SHREDDING_PREFIX + "v"] = String("struct<a: frob>")
    with assert_raises(contains="write.parquet.variant-shredding.v"):
        _ = shredded_variant_table(String("variant_shred_bad"), bad^)
    # A column that is not there is ignored.
    var gone = Dict[String, String]()
    gone[PROP_VARIANT_SHREDDING_PREFIX + "dropped"] = String("long")
    var table = shredded_variant_table(String("variant_shred_gone"), gone^)
    assert_equal(len(variant_cells(table)), 10)


# ── inferred and nested variant shredding, per-path bounds ──────────────────
from iceberg.variant import variant_bound_json
from iceberg.variant_shred import ShapeInference
from iceberg.write import PROP_SHRED_VARIANTS, PROP_VARIANT_INFERENCE_ROWS
from parquet.variant import VariantBuilder, encode_decimal, variant_from_json
from parquet.variant_shred import VariantShredding


def _infer(values: List[String]) raises -> Optional[VariantShredding]:
    var inference = ShapeInference()
    for k in range(len(values)):
        var pair = variant_from_json(values[k])
        inference.add(Variant(Span(pair[0]), Span(pair[1])))
    return inference.shape()


def _add_decimal(
    mut inference: ShapeInference, unscaled: Int128, scale: Int
) raises:
    """Add `{"d": <decimal>}`, which JSON cannot spell."""
    var b = VariantBuilder()
    var d = List[UInt8]()
    encode_decimal(d, unscaled, scale)
    var value = List[UInt8]()
    b.object(value, [String("d")], [d^])
    var meta = b.metadata()
    inference.add(Variant(Span(meta), Span(value)))


def _field(s: VariantShredding, node: Int, name: String) -> Int:
    for k in range(len(s.names[node])):
        if s.names[node][k] == name:
            return s.kids[node][k]
    return -1


def test_variant_shape_inference_follows_java() raises:
    """Java's `VariantShreddingAnalyzer` rules: one type family per path
    (integer widths widen), mixed fields left out, rare fields pruned,
    fields in Java's string order, arrays by their elements."""
    var values = List[String]()
    for i in range(20):
        var a = String(i) if i % 2 == 0 else String(1000 + i)
        var row = (
            '{"a": '
            + a
            + ', "b": "s'
            + String(i)
            + '", "c": {"d": 1.5}, "tags": ["p", "q"], "m": '
            + (String("1") if i % 3 == 0 else String('"x"'))
            + ', "e": []'
        )
        if i == 0:
            row += ', "rare": 1'
        values.append(row + "}")
    values.append(String("null"))
    var s = _infer(values).value().copy()
    var root = s.root()
    assert_equal(s.kinds[root], SHRED_OBJECT)
    assert_equal(len(s.names[root]), 4)
    assert_equal(s.names[root][0], "a")
    assert_equal(s.names[root][1], "b")
    assert_equal(s.names[root][2], "c")
    assert_equal(s.names[root][3], "tags")
    var a = _field(s, root, "a")
    assert_equal(s.kinds[a], SHRED_PRIMITIVE)
    assert_equal(s.types[a].id, AT_INT16)
    var c = _field(s, root, "c")
    assert_equal(s.kinds[c], SHRED_OBJECT)
    assert_equal(s.names[c][0], "d")
    var tags = _field(s, root, "tags")
    assert_equal(s.kinds[tags], SHRED_ARRAY)
    # The top level of mixed families, or nothing but nulls: no shape.
    assert_false(_infer(['{"a": 1}', '"text"']))
    assert_false(_infer(["null", "null"]))
    # Uniform primitives shred the root itself.
    var top = _infer(['"x"', '"y"']).value().copy()
    assert_equal(top.kinds[top.root()], SHRED_PRIMITIVE)
    # Decimals widen to the most integer digits and the largest scale seen.
    var small = ShapeInference()
    _add_decimal(small, Int128(125), 2)
    _add_decimal(small, Int128(-5), 3)
    var sd = small.shape().value().copy()
    var sdd = _field(sd, sd.root(), "d")
    assert_equal(sd.types[sdd].precision, 4)
    assert_equal(sd.types[sdd].scale, 3)
    var wide = ShapeInference()
    _add_decimal(wide, Int128(125), 2)
    _add_decimal(wide, Int128(1234567890123456725), 2)
    var big = wide.shape().value().copy()
    var d = _field(big, big.root(), "d")
    assert_equal(big.types[d].precision, 19)
    assert_equal(big.types[d].scale, 2)
    # Java's string order puts a character past the BMP before U+E000.
    var order = _infer(['{"\\ue000": 1, "\\ud83d\\ude00": 2}']).value().copy()
    assert_equal(order.names[order.root()][0], "\U0001F600")


def _bound_table(
    scenario: String, var props: Dict[String, String], rows: List[String]
) raises -> Table:
    """A v3 table of `id` and a variant `v`, one append of `rows`."""
    var catalog = fresh_catalog(scenario)
    var schema = Schema.parse(
        '{"schema-id":0,"type":"struct","fields":['
        '{"id":1,"name":"id","required":true,"type":"long"},'
        '{"id":2,"name":"v","required":false,"type":"variant"}]}'
    )
    var table = catalog.create_table(
        String("db"),
        String("t"),
        schema,
        PartitionSpec.unpartitioned(),
        props^,
        3,
    )
    var ids = ColumnBuilder.of(schema, 1)
    var v = NestedBuilder.of(schema, 2)
    for k in range(len(rows)):
        ids.add(Datum.long_(Int64(k)))
        v.add(rows[k])
    var batches = List[RecordBatch]()
    batches.append(batch_of_columns([ids.build_tree(), v.build()]))
    var tx = table.new_append()
    tx.add_batches(batches)
    _ = tx.commit()
    table.refresh()
    return table^


def _variant_bounds_json(table: Table) raises -> Tuple[String, String]:
    var tasks = table.scan().plan_files()
    assert_equal(len(tasks), 1)
    ref df = tasks[0].data_file
    for k in range(len(df.metrics)):
        ref m = df.metrics[k]
        if m.field_id == 2:
            assert_true(m.has_lower and m.has_upper)
            return (
                variant_bound_json(m.lower_bound),
                variant_bound_json(m.upper_bound),
            )
    raise Error("no metrics for v")


def test_variant_inferred_shredding_writes_bounds() raises:
    """`write.parquet.shred-variants` infers the shape; the file gets a
    bound per shredded primitive path whose residual is all null, keyed by
    normalized path, strings truncated as `truncate(16)` says."""
    var rows: List[String] = [
        (
            '{"n": 5, "s": "a string longer than sixteen", "x": 1.5,'
            ' "o": {"p": 1}, "it\'s": true, "mixed": 1, "arr": [1, 2]}'
        ),
        (
            '{"n": -3, "s": "b", "x": -2.5, "o": {"p": 7}, "it\'s": false,'
            ' "mixed": "one"}'
        ),
        "null",
        '{"n": 100, "x": 0.25, "arr": []}',
    ]
    var props = Dict[String, String]()
    props[PROP_SHRED_VARIANTS] = String("TRUE")
    var table = _bound_table(String("variant_infer_bounds"), props^, rows)
    var cells = table.scan().select(["v"]).to_table()
    var want: List[String] = [
        (
            '{"arr":[1,2],"it\'s":true,"mixed":1,"n":5,"o":{"p":1},'
            '"s":"a string longer than sixteen","x":1.5}'
        ),
        '{"it\'s":false,"mixed":"one","n":-3,"o":{"p":7},"s":"b","x":-2.5}',
        String("null"),
        '{"arr":[],"n":100,"x":0.25}',
    ]
    assert_equal(cells.num_rows(), 4)
    for r in range(4):
        assert_equal(cells.cell(r, 0), want[r])
    assert_false(cells.value(2, 0).valid)
    var leaves = _leaves_of(table.scan().plan_files()[0].data_file.file_path)
    assert_true("v.typed_value.n.typed_value" in leaves)
    assert_true("v.typed_value.o.typed_value.p.typed_value" in leaves)
    assert_true(
        "v.typed_value.arr.typed_value.list.element.typed_value" in leaves
    )
    for k in range(len(leaves)):
        assert_false(leaves[k].startswith("v.typed_value.mixed"), leaves[k])
    var b = _variant_bounds_json(table)
    assert_equal(
        b[0],
        (
            "{\"$['it\\\\'s']\":false,\"$['n']\":-3,\"$['o']['p']\":1,"
            '"$[\'s\']":"a string longer ","$[\'x\']":-2.5}'
        ),
    )
    assert_equal(
        b[1],
        (
            "{\"$['it\\\\'s']\":true,\"$['n']\":100,\"$['o']['p']\":7,"
            '"$[\'s\']":"b","$[\'x\']":1.5}'
        ),
    )
    # The `files` metadata table takes the bound bytes as they are.
    var files = metadata_table("files", table.metadata, table.io, "")
    assert_equal(files.num_rows, 1)


def test_variant_inference_reads_the_first_rows() raises:
    """`write.parquet.variant-inference-buffer-size` rows decide the shape;
    the rows after them are written to it whatever they hold."""
    var rows: List[String] = ['{"a": 1}', '{"a": "x"}', '{"a": "y"}']
    var props = Dict[String, String]()
    props[PROP_SHRED_VARIANTS] = String("true")
    var all_rows = _bound_table(String("variant_infer_all"), props^, rows)
    var leaves = _leaves_of(all_rows.scan().plan_files()[0].data_file.file_path)
    for k in range(len(leaves)):
        assert_false("typed_value" in leaves[k], leaves[k])
    var one = Dict[String, String]()
    one[PROP_SHRED_VARIANTS] = String("true")
    one[PROP_VARIANT_INFERENCE_ROWS] = String("1")
    var first = _bound_table(String("variant_infer_first"), one^, rows)
    assert_true(
        "v.typed_value.a.typed_value"
        in _leaves_of(first.scan().plan_files()[0].data_file.file_path)
    )
    var cells = first.scan().select(["v"]).to_table()
    for r in range(3):
        assert_equal(cells.cell(r, 0), rows[r].replace(" ", ""))
    # `a` holds strings in its residual, so it gets no bound, and no other
    # path has one either.
    for k in range(len(first.scan().plan_files()[0].data_file.metrics)):
        ref m = first.scan().plan_files()[0].data_file.metrics[k]
        if m.field_id == 2:
            assert_false(m.has_lower)
    var bad = Dict[String, String]()
    bad[PROP_VARIANT_INFERENCE_ROWS] = String("0")
    with assert_raises(contains=PROP_VARIANT_INFERENCE_ROWS):
        _ = _bound_table(String("variant_infer_bad"), bad^, rows)


def test_variant_nested_columns_shred() raises:
    """Variants in a struct, a list and a map, shredded by their dotted
    names and by inference; every cell reads back as written."""
    var props = Dict[String, String]()
    props[PROP_VARIANT_SHREDDING_PREFIX + "s.inner"] = String(
        "struct<deep: list<long>>"
    )
    props[PROP_VARIANT_SHREDDING_PREFIX + "l.element"] = String(
        "struct<x: long>"
    )
    var table = shredded_variant_table(String("variant_shred_nested"), props^)
    var cells = variant_cells(table)
    for i in range(10):
        assert_equal(cells[Int64(i)], _want_variant_row(i), "row " + String(i))
    var leaves = _leaves_of(table.scan().plan_files()[0].data_file.file_path)
    assert_true(
        "s.inner.typed_value.deep.typed_value.list.element.typed_value"
        in leaves
    )
    assert_true("l.list.element.typed_value.x.typed_value" in leaves)
    for k in range(len(leaves)):
        if leaves[k].startswith("v.") or leaves[k].startswith("m."):
            assert_false("typed_value" in leaves[k], leaves[k])

    # Inference reaches them too: `s.inner` and `m.value` are objects of
    # one shape, `l.element` and `v` mix families and stay unshredded. An
    # explicit shape for `v` still wins.
    var inferred = Dict[String, String]()
    inferred[PROP_SHRED_VARIANTS] = String("true")
    inferred[PROP_VARIANT_SHREDDING_PREFIX + "v"] = V_SHAPE
    var t2 = shredded_variant_table(String("variant_infer_nested"), inferred^)
    var cells2 = variant_cells(t2)
    for i in range(10):
        assert_equal(cells2[Int64(i)], _want_variant_row(i), "row " + String(i))
    var l2 = _leaves_of(t2.scan().plan_files()[0].data_file.file_path)
    assert_true(
        "s.inner.typed_value.deep.typed_value.list.element.typed_value" in l2
    )
    assert_true("m.key_value.value.typed_value.q.typed_value" in l2)
    assert_true("v.typed_value.a.typed_value" in l2)
    for k in range(len(l2)):
        if l2[k].startswith("l."):
            assert_false("typed_value" in l2[k], l2[k])
    # A nested variant's bounds: `s.inner`'s only primitive is in a list,
    # which gets none, and `m.value.q` is per file.
    for t in range(2):
        ref df = t2.scan().plan_files()[t].data_file
        for k in range(len(df.metrics)):
            ref m = df.metrics[k]
            if m.field_id == 10:
                var lo = variant_bound_json(m.lower_bound)
                assert_true(lo.startswith("{\"$['q']\":"), lo)
            if m.field_id == 4:
                assert_false(m.has_lower)
    # Not a variant: refused, by its nested name too.
    var bad = Dict[String, String]()
    bad[PROP_VARIANT_SHREDDING_PREFIX + "s.n"] = String("long")
    with assert_raises(contains="only a variant column"):
        _ = shredded_variant_table(String("variant_shred_not_variant"), bad^)


def test_variant_bounds_from_spark_decode() raises:
    """The per-path bounds Spark wrote for its shredded table read back as
    variant objects keyed by normalized path."""
    var t = _spark_fixture(String("variant_shredded"))
    var tasks = t.scan().plan_files()
    var seen = 0
    for k in range(len(tasks)):
        ref df = tasks[k].data_file
        for j in range(len(df.metrics)):
            ref m = df.metrics[j]
            if m.field_id != 2 or not m.has_lower:
                continue
            var lo = variant_bound_json(m.lower_bound)
            var hi = variant_bound_json(m.upper_bound)
            assert_true("\"$['b']\":" in lo, lo)
            assert_true("\"$['c']['d']\":" in hi, hi)
            seen += 1
    assert_equal(seen, len(tasks))
    var files = metadata_table("files", t.metadata, t.io, "")
    assert_true(files.num_rows > 0)


def main() raises:
    var args = argv()
    if len(args) >= 3 and args[1] == "--scan-memory":
        scan_memory_check(String(args[2]))
        return
    TestSuite.discover_tests[__functions_in_module()]().run()


# ── selection-vector kernels ────────────────────────────────────────────────
# The oracle gates above compare whole answers against PyIceberg and DuckDB,
# but every fixture table is a handful of rows: a comparison kernel that
# handles sixteen rows per step would never execute its vector body there, and
# a bug living only in that body would pass all of them. These tests exist to
# reach it, which is why every length is swept across the lane boundary and
# every array carries a null pattern, a NaN and both signed zeros.


def _sel_lengths() -> List[Int]:
    """Lengths either side of `SEL_LANES`, so the vector body and the scalar
    tail both run and their boundary is crossed in both directions."""
    return [0, 1, 15, 16, 17, 31, 33, 64, 65, 200]


def _sel_ops() -> List[Tuple[UInt8, Bool, Bool, Bool]]:
    """Every comparison, as the `(lt, eq, gt)` triple the kernels take."""
    return [
        (OP_LT, True, False, False),
        (OP_LT_EQ, True, True, False),
        (OP_EQ, False, True, False),
        (OP_NOT_EQ, True, False, True),
        (OP_GT_EQ, False, True, True),
        (OP_GT, False, False, True),
    ]


def _sel_doubles(n: Int) -> Tuple[List[Float64], List[Bool]]:
    """A double column with NaN, both zeros, and every fourth row null."""
    var vals = List[Float64]()
    var valid = List[Bool]()
    for i in range(n):
        var m = i % 7
        if m == 0:
            vals.append(0.0)
        elif m == 1:
            vals.append(-0.0)
        elif m == 2:
            vals.append(
                Float64(1.0) / Float64(0.0) - Float64(1.0) / Float64(0.0)
            )
        elif m == 3:
            vals.append(-2.5)
        elif m == 4:
            vals.append(1.5)
        elif m == 5:
            vals.append(1000000.25)
        else:
            vals.append(-1000000.25)
        valid.append(i % 4 != 3)
    return (vals^, valid^)


def _double_array(vals: List[Float64], valid: List[Bool]) raises -> ArrayData:
    var a = ArrayData(ArrowType(AT_FLOAT64), String("x"))
    a.length = len(vals)
    var any_null = False
    for i in range(len(valid)):
        if not valid[i]:
            any_null = True
    for i in range(len(vals)):
        var bits = bitcast[DType.uint64](vals[i])
        for b in range(8):
            a.values.append(UInt8((bits >> UInt64(8 * b)) & 0xFF))
    if any_null:
        a.validity = List[UInt8](length=(len(vals) + 7) // 8, fill=0)
        for i in range(len(vals)):
            if valid[i]:
                bit_set(a.validity, i, True)
            else:
                a.null_count += 1
    return a^


def _int_array(
    var t: ArrowType, width: Int, vals: List[Int64], valid: List[Bool]
) raises -> ArrayData:
    var a = ArrayData(t^, String("x"))
    a.length = len(vals)
    var any_null = False
    for i in range(len(valid)):
        if not valid[i]:
            any_null = True
    for i in range(len(vals)):
        var bits = bitcast[DType.uint64](vals[i])
        for b in range(width):
            a.values.append(UInt8((bits >> UInt64(8 * b)) & 0xFF))
    if any_null:
        a.validity = List[UInt8](length=(len(vals) + 7) // 8, fill=0)
        for i in range(len(vals)):
            if valid[i]:
                bit_set(a.validity, i, True)
            else:
                a.null_count += 1
    return a^


def _accepts(c: Int, lt: Bool, eq: Bool, gt: Bool) -> Bool:
    return lt if c < 0 else (eq if c == 0 else gt)


def _iceberg_cmp_float(x: Float64, y: Float64) -> Int:
    """Iceberg's float order, written out here so the test does not borrow the
    comparator it is checking: NaN sorts above every number, and -0.0 == 0.0."""
    var xn = x != x
    var yn = y != y
    if xn and yn:
        return 0
    if xn:
        return 1
    if yn:
        return -1
    if x < y:
        return -1
    return 0 if x == y else 1


def test_sel_compare_doubles() raises:
    """The vectorised `double` comparison against a scalar reference, over
    lengths that cross the lane boundary in both directions."""
    var ops = _sel_ops()
    var lits = [Float64(0.0), Float64(1.5), Float64(-2.5), Float64(9.0)]
    var lengths = _sel_lengths()
    for li in range(len(lengths)):
        var n = lengths[li]
        var column = _sel_doubles(n)
        var a = _double_array(column[0], column[1])
        for oi in range(len(ops)):
            ref op = ops[oi]
            for ki in range(len(lits)):
                var lit = lits[ki]
                var got = List[Bool](length=n, fill=False)
                sel_compare[DType.float64, DType.float64](
                    Span(a.values), n, lit, op[1], op[2], op[3], got
                )
                sel_apply_validity(got, Span(a.validity), n)
                for r in range(n):
                    var want = column[1][r] and _accepts(
                        _iceberg_cmp_float(column[0][r], lit),
                        op[1],
                        op[2],
                        op[3],
                    )
                    assert_equal(
                        got[r],
                        want,
                        String(
                            "double compare op ",
                            op_name(op[0]),
                            " lit ",
                            lit,
                            " row ",
                            r,
                            " of ",
                            n,
                        ),
                    )


def test_sel_compare_narrow_integers() raises:
    """Every integer width the reader can hand the kernel, compared at
    `int64`. The literals include values no narrow column can hold, which is
    the case a kernel that narrowed the literal instead would get wrong."""
    var ops = _sel_ops()
    var widths = [1, 2, 4, 8]
    var types = [
        ArrowType(AT_INT8),
        ArrowType(AT_INT16),
        ArrowType(AT_INT32),
        ArrowType(AT_INT64),
    ]
    var lits = [
        Int64(-129),
        Int64(-1),
        Int64(0),
        Int64(3),
        Int64(127),
        Int64(40000),
    ]
    for ti in range(len(types)):
        var width = widths[ti]
        var lengths = _sel_lengths()
        for li in range(len(lengths)):
            var n = lengths[li]
            var vals = List[Int64]()
            var valid = List[Bool]()
            for i in range(n):
                # Values inside int8's range, so one column serves every width.
                vals.append(Int64((i % 13) - 6))
                valid.append(i % 5 != 4)
            var a = _int_array(types[ti].copy(), width, vals, valid)
            for oi in range(len(ops)):
                ref op = ops[oi]
                for ki in range(len(lits)):
                    var lit = lits[ki]
                    var got = List[Bool](length=n, fill=False)
                    if width == 1:
                        sel_compare[DType.int8, DType.int64](
                            Span(a.values), n, lit, op[1], op[2], op[3], got
                        )
                    elif width == 2:
                        sel_compare[DType.int16, DType.int64](
                            Span(a.values), n, lit, op[1], op[2], op[3], got
                        )
                    elif width == 4:
                        sel_compare[DType.int32, DType.int64](
                            Span(a.values), n, lit, op[1], op[2], op[3], got
                        )
                    else:
                        sel_compare[DType.int64, DType.int64](
                            Span(a.values), n, lit, op[1], op[2], op[3], got
                        )
                    sel_apply_validity(got, Span(a.validity), n)
                    for r in range(n):
                        var c = 0
                        if vals[r] < lit:
                            c = -1
                        elif vals[r] > lit:
                            c = 1
                        var want = valid[r] and _accepts(c, op[1], op[2], op[3])
                        assert_equal(
                            got[r],
                            want,
                            String(
                                "int",
                                8 * width,
                                " compare op ",
                                op_name(op[0]),
                                " lit ",
                                lit,
                                " row ",
                                r,
                                " of ",
                                n,
                            ),
                        )


def test_sel_combines_and_counts() raises:
    """`and`, `or`, `not`, `any` and the count, against scalar references."""
    var lengths = _sel_lengths()
    for li in range(len(lengths)):
        var n = lengths[li]
        var left = List[Bool](length=n, fill=False)
        var right = List[Bool](length=n, fill=False)
        for i in range(n):
            left[i] = i % 3 != 0
            right[i] = i % 5 != 0
        var want_count = 0
        for i in range(n):
            if left[i]:
                want_count += 1
        assert_equal(sel_count(left), want_count, "sel_count")
        assert_equal(sel_any(left), want_count > 0, "sel_any")

        var conj = left.copy()
        sel_and(conj, right)
        var disj = left.copy()
        sel_or(disj, right)
        var neg = left.copy()
        sel_not(neg)
        for i in range(n):
            assert_equal(conj[i], left[i] and right[i], "sel_and")
            assert_equal(disj[i], left[i] or right[i], "sel_or")
            assert_equal(neg[i], not left[i], "sel_not")
    # `sel_any` has to see a row that is set only in the scalar tail.
    var sparse = List[Bool](length=33, fill=False)
    assert_false(sel_any(sparse))
    sparse[32] = True
    assert_true(sel_any(sparse), "a row past the last full lane still counts")
    assert_equal(sel_count(sparse), 1)


def _filter_reference(vals: List[Int64], keep: List[Bool]) -> List[Int64]:
    var out = List[Int64]()
    for i in range(len(keep)):
        if keep[i]:
            out.append(vals[i])
    return out^


def test_filter_array_both_strategies() raises:
    """`filter_array` picks between a run copy and a branch-free compaction by
    selectivity, so both sides of that threshold have to be exercised — and
    the null case, which only the run copy serves."""
    var n = 4000
    var vals = List[Int64]()
    for i in range(n):
        vals.append(Int64(i) * 7 - 3)
    # One dense selection (well above the compaction threshold), one sparse
    # (well below it), one that keeps nothing and one that keeps everything.
    var densities = [2, 3, 97, 1000, 1, 0]
    for di in range(len(densities)):
        var every = densities[di]
        var keep = List[Bool](length=n, fill=False)
        for i in range(n):
            keep[i] = every == 1 or (every > 1 and i % every == 0)
        var n_keep = sel_count(keep)
        var want = _filter_reference(vals, keep)
        assert_equal(len(want), n_keep)
        for nulls in range(2):
            var valid = List[Bool](length=n, fill=True)
            if nulls == 1:
                for i in range(n):
                    valid[i] = i % 6 != 5
            var a = _int_array(ArrowType(AT_INT64), 8, vals, valid)
            var got = filter_array(a, keep, n_keep)
            assert_equal(got.length, n_keep, "filtered length")
            assert_equal(len(got.values), 8 * n_keep, "filtered values buffer")
            for j in range(n_keep):
                assert_equal(
                    load_i64(Span(got.values), j),
                    want[j],
                    String("filter every ", every, " nulls ", nulls, " at ", j),
                )
            if nulls == 1:
                var at = 0
                for i in range(n):
                    if not keep[i]:
                        continue
                    assert_equal(
                        got.is_valid(at),
                        valid[i],
                        String("filtered validity at ", at),
                    )
                    at += 1


# ── residual reduction, conjunct by conjunct ────────────────────────────────
def test_residual_drops_satisfied_conjuncts() raises:
    """A conjunct the partition already guarantees leaves the residual, and
    with it the column the reader would have decoded only to check it.

    This is the common shape of a query against a time-partitioned table: a
    month-aligned range plus a predicate on data. Reducing only when the
    *whole* filter is strictly satisfied leaves the timestamp column in the
    read set of every such scan.
    """
    var schema = Schema.parse(FILTER_SCHEMA)
    var spec = _ts_spec("month")
    var r = ResidualEvaluator(
        bound_filter(
            '["and",["and",[">=","ts","2024-06-01T00:00:00"],'
            '["<","ts","2024-07-01T00:00:00"]],[">","amount",1.5]]'
        ),
        spec,
        schema,
    )
    var june = List[Datum]()
    june.append(Datum.int_(653))
    assert_true(r.selects(june))
    var res = r.residual_for(june)
    assert_equal(
        res.text(res.root),
        '[">","amount",1.5]',
        "the month-aligned bounds are satisfied by June and must not survive",
    )
    # Nothing is dropped when the partition cannot decide the range.
    var partial = ResidualEvaluator(
        bound_filter(
            '["and",[">=","ts","2024-06-15T00:00:00"],[">","amount",1.5]]'
        ),
        spec,
        schema,
    )
    var res2 = partial.residual_for(june)
    assert_true(
        "ts" in res2.text(res2.root),
        String("a mid-month bound must survive, got ", res2.text(res2.root)),
    )
    # A disjunction is one conjunct, not two: dropping the side a partition
    # happens to satisfy would turn `a or b` into `b` and lose every row that
    # matched only `a`. Here neither side is strictly satisfied, so the whole
    # `or` has to survive — including the timestamp bound inside it, which the
    # conjunct rule would have been entitled to drop had it been a conjunct.
    var either = ResidualEvaluator(
        bound_filter(
            '["and",["or",[">=","ts","2024-06-15T00:00:00"],'
            '[">","amount",1.5]],["<","id",100]]'
        ),
        spec,
        schema,
    )
    var res3 = either.residual_for(june)
    var text3 = res3.text(res3.root)
    assert_true(
        "amount" in text3 and "ts" in text3,
        String("an `or` must survive whole, got ", text3),
    )


def test_residual_conjuncts_never_overclaim() raises:
    """The safety property for the per-conjunct reduction, swept the way
    `test_strict_time_projection_never_overclaims` sweeps the whole-filter one.

    A conjunct dropped from a residual is a promise that every row the
    partition can hold satisfies it. Checked at both edges of each bucket,
    which is the only place an off-by-one can hide, and against a filter whose
    second conjunct — on a non-partition column — must never be dropped.
    """
    var schema = Schema.parse(FILTER_SCHEMA)
    var kinds = [T_HOUR, T_DAY, T_MONTH, T_YEAR]
    var names = [String("hour"), String("day"), String("month"), String("year")]
    var ops = [OP_LT, OP_LT_EQ, OP_GT, OP_GT_EQ]
    var june = parse_iso(P_TIMESTAMP, "2024-06-01T00:00:00")
    var reduced = 0
    for ki in range(len(kinds)):
        var kind = kinds[ki]
        var t = Transform(kind, 0, names[ki])
        var spec = _ts_spec(names[ki])
        var parts = List[Int64]()
        for p in range(-2, 3):
            parts.append(Int64(p))
        var modern = t.apply(Datum.integral(P_TIMESTAMP, june)).i
        for d in range(-1, 2):
            parts.append(modern + Int64(d))
        var bounds = List[Int64]()
        for pi in range(len(parts)):
            var s = _bucket_span(kind, parts[pi])
            bounds.append(s[0] - 1)
            bounds.append(s[0])
            bounds.append(s[1])
            bounds.append(s[1] + 1)
        for oi in range(len(ops)):
            for bi in range(len(bounds)):
                # The timestamp predicate, conjoined with one on `amount` that
                # no partition can decide.
                var one = _ts_predicate(ops[oi], bounds[bi])
                var both = Expr()
                var left = _copy_into(one, one.root, both)
                var right = both.bound(
                    OP_GT, 3, P_DOUBLE, [Datum.double_(1.5)], String("amount")
                )
                both.root = both.connective(OP_AND, left, right)
                var r = ResidualEvaluator(both, spec, schema)
                for pi in range(len(parts)):
                    var span = _bucket_span(kind, parts[pi])
                    var part = List[Datum]()
                    part.append(t.apply(Datum.integral(P_TIMESTAMP, span[0])))
                    if not r.selects(part):
                        continue
                    var res = r.residual_for(part)
                    var text = res.text(res.root)
                    assert_true(
                        "amount" in text,
                        String(
                            "the data predicate must always survive, got ",
                            text,
                        ),
                    )
                    if "ts" in text:
                        continue
                    # The timestamp conjunct was dropped: every instant this
                    # bucket can hold must satisfy it.
                    reduced += 1
                    for e in range(2):
                        assert_true(
                            _holds(ops[oi], span[e], bounds[bi]),
                            String(
                                "dropped a ",
                                names[ki],
                                " conjunct that ",
                                span[e],
                                " does not satisfy: ",
                                op_name(ops[oi]),
                                " ",
                                bounds[bi],
                            ),
                        )
    assert_true(
        reduced > 0,
        "no conjunct was ever dropped, so this test proved nothing",
    )
    print("    per-conjunct residual reductions checked:", reduced)


def _copy_into(src: Expr, i: Int, mut dst: Expr) -> Int:
    """A subtree, moved into another arena. The test builds its conjunctions
    by hand because the DSL parser has no way to bind two schemas at once."""
    ref n = src.nodes[i]
    var node = n.copy()
    if n.op == OP_AND or n.op == OP_OR:
        node.left = _copy_into(src, n.left, dst)
        node.right = _copy_into(src, n.right, dst)
    elif n.op == OP_NOT:
        node.left = _copy_into(src, n.left, dst)
        node.right = -1
    return dst.add(node^)


def test_vector_leaf_matches_the_datum_path() raises:
    """The vectorised leaf against the `Datum` evaluator it replaces, over
    every Arrow type the reader can hand it.

    The kernel tests above check one comparison at a time; this checks the
    *dispatch* — which Arrow type is read at which machine width, and with
    which sign. Reading a signed `int8` column as unsigned is a bug no
    single-kernel test can see, because both kernels are individually correct.
    `eval_leaf` over `extract_datum` is the reference because it is the path
    the reader falls back to and the one that produced every answer before
    this change.
    """
    var n = 40
    var types = [
        ArrowType(AT_INT8),
        ArrowType(AT_INT16),
        ArrowType(AT_INT32),
        ArrowType(AT_INT64),
        ArrowType(AT_UINT8),
        ArrowType(AT_UINT16),
        ArrowType(AT_UINT32),
    ]
    var widths = [1, 2, 4, 8, 1, 2, 4]
    var kinds = [P_INT, P_INT, P_INT, P_LONG, P_INT, P_INT, P_LONG]
    var ops = _sel_ops()
    var lits = [Int64(-3), Int64(0), Int64(5), Int64(120), Int64(-200)]
    for ti in range(len(types)):
        var vals = List[Int64]()
        var valid = List[Bool]()
        for i in range(n):
            # Spans both signs, so a sign-blind read of a signed column and a
            # sign-extending read of an unsigned one both show up.
            vals.append(Int64((i % 15) - 7))
            valid.append(i % 6 != 5)
        var a = _int_array(types[ti].copy(), widths[ti], vals, valid)
        for oi in range(len(ops)):
            ref op = ops[oi]
            for ki in range(len(lits)):
                var e = Expr()
                e.root = e.bound(
                    op[0], 1, kinds[ti], [Datum.long_(lits[ki])], String("x")
                )
                var got = List[Bool](length=n, fill=False)
                assert_true(
                    _vector_leaf(e, e.root, a, got),
                    "every integer width must have a kernel",
                )
                for r in range(n):
                    var want = eval_leaf(
                        e, e.root, extract_datum(a, r, kinds[ti], 0, 0, 0)
                    )
                    assert_equal(
                        got[r],
                        want,
                        String(
                            "leaf on arrow type ",
                            types[ti].id,
                            " op ",
                            op_name(op[0]),
                            " lit ",
                            lits[ki],
                            " row ",
                            r,
                        ),
                    )

    # `float` is stored at 32 bits and compared at 64, so the literal that no
    # `float` represents exactly is the case that separates the two.
    var f = ArrayData(ArrowType(AT_FLOAT32), String("x"))
    f.length = n
    var f32 = List[Float64]()
    for i in range(n):
        var v = Float64(Float32(Float64(i) * 0.1 - 2.0))
        f32.append(v)
        var bits = bitcast[DType.uint32](Float32(v))
        for b in range(4):
            f.values.append(UInt8((bits >> UInt32(8 * b)) & 0xFF))
    var flits = [Float64(0.1), Float64(-2.0), Float64(0.30000000000000004)]
    for oi in range(len(ops)):
        ref op = ops[oi]
        for ki in range(len(flits)):
            var e = Expr()
            e.root = e.bound(
                op[0], 1, P_FLOAT, [Datum.double_(flits[ki])], String("x")
            )
            var got = List[Bool](length=n, fill=False)
            assert_true(_vector_leaf(e, e.root, f, got), "float32 leaf")
            for r in range(n):
                var want = eval_leaf(
                    e, e.root, extract_datum(f, r, P_FLOAT, 0, 0, 0)
                )
                assert_equal(
                    got[r],
                    want,
                    String(
                        "float32 leaf op ",
                        op_name(op[0]),
                        " lit ",
                        flits[ki],
                        " row ",
                        r,
                    ),
                )


# ── DataFile's wire form ────────────────────────────────────────────────────
# `DataFile.encode`/`decode` carry an entry from the process that wrote the
# file to the one that commits it. Every field must come back as it went,
# including the ones a writer leaves at their defaults, so the entry below
# sets each to something other than its default, and every Datum kind a
# partition value can be, with the edges an 8-byte copy would get wrong.


def _wire_metrics(field_id: Int, salt: Int64) -> ColumnMetrics:
    return ColumnMetrics(
        field_id,
        salt + 1,
        True,
        salt + 2,
        field_id % 2 == 0,
        salt + 3,
        True,
        [UInt8(0), UInt8(0xFF), UInt8(Int(salt) & 0xFF)],
        field_id % 3 != 0,
        [UInt8(0x80)],
        True,
    )


def _wire_partition() raises -> List[Datum]:
    var out = List[Datum]()
    out.append(Datum.bool_(True))
    out.append(Datum.int_(Int64(-2147483648)))
    out.append(Datum.long_(Int64.min))
    out.append(Datum.long_(Int64.max))
    out.append(Datum.integral(P_DATE, 19723))
    out.append(Datum.integral(P_TIMESTAMPTZ, -1))
    out.append(Datum.float_(Float64(0.1)))
    out.append(Datum.double_(-0.0))
    # A NaN with a payload of its own, which must come back bit for bit.
    out.append(Datum.double_(bitcast[DType.float64](Int64(0x7FF8000000ABCDEF))))
    out.append(Datum.string_("région/ä=b c"))
    out.append(Datum.string_(""))
    out.append(Datum.binary_([UInt8(0), UInt8(1), UInt8(0xFE)]))
    out.append(Datum.fixed_([UInt8(9), UInt8(8), UInt8(7), UInt8(6)]))
    var u = List[UInt8]()
    for k in range(16):
        u.append(UInt8(k * 17))
    out.append(Datum.uuid_(u^))
    out.append(Datum.decimal_int(Int64(-12345), 9, 2))
    out.append(Datum.none())
    # An invalid value keeps its kind: a null partition value of a typed
    # field.
    var null_long = Datum.long_(7)
    null_long.valid = False
    out.append(null_long^)
    return out^


def _wire_file() raises -> DataFile:
    return DataFile(
        CONTENT_POSITION_DELETES,
        String("s3://bucket/wh/db/t/data/région=eu/00001-a.parquet"),
        String("PARQUET"),
        _wire_partition(),
        Int64(123456789012),
        Int64(98765),
        [_wire_metrics(1, 10), _wire_metrics(2, 20)],
        [_wire_metrics(1, 30), _wire_metrics(4, 40), _wire_metrics(6, 50)],
        [UInt8(1), UInt8(2), UInt8(3)],
        True,
        [Int64(4), Int64(4096), Int64(1 << 40)],
        [1, 2, 7],
        3,
        True,
        Int64(5000),
        True,
        String("s3://bucket/wh/db/t/data/00000-b.parquet"),
        True,
        Int64(64),
        True,
        Int64(512),
        True,
    )


def _same_datum(a: Datum, b: Datum, what: String) raises:
    assert_equal(Int(a.kind), Int(b.kind), what + " kind")
    assert_equal(a.i, b.i, what + " i")
    assert_equal(
        bitcast[DType.int64](a.f), bitcast[DType.int64](b.f), what + " f bits"
    )
    assert_equal(a.s, b.s, what + " s")
    assert_true(a.b == b.b, what + " b")
    assert_equal(a.precision, b.precision, what + " precision")
    assert_equal(a.scale, b.scale, what + " scale")
    assert_equal(a.length, b.length, what + " length")
    assert_equal(a.valid, b.valid, what + " valid")


def _same_metrics(
    a: List[ColumnMetrics], b: List[ColumnMetrics], what: String
) raises:
    assert_equal(len(a), len(b), what + " count")
    for k in range(len(a)):
        ref x = a[k]
        ref y = b[k]
        var at = String(what, "[", k, "]")
        assert_equal(x.field_id, y.field_id, at)
        assert_equal(x.value_count, y.value_count, at)
        assert_equal(x.has_value_count, y.has_value_count, at)
        assert_equal(x.null_value_count, y.null_value_count, at)
        assert_equal(x.has_null_value_count, y.has_null_value_count, at)
        assert_equal(x.nan_value_count, y.nan_value_count, at)
        assert_equal(x.has_nan_value_count, y.has_nan_value_count, at)
        assert_true(x.lower_bound == y.lower_bound, at + " lower")
        assert_equal(x.has_lower, y.has_lower, at)
        assert_true(x.upper_bound == y.upper_bound, at + " upper")
        assert_equal(x.has_upper, y.has_upper, at)


def _same_file(a: DataFile, b: DataFile) raises:
    assert_equal(a.content, b.content)
    assert_equal(a.file_path, b.file_path)
    assert_equal(a.file_format, b.file_format)
    assert_equal(len(a.partition), len(b.partition))
    for k in range(len(a.partition)):
        _same_datum(a.partition[k], b.partition[k], String("partition ", k))
    assert_equal(a.record_count, b.record_count)
    assert_equal(a.file_size_in_bytes, b.file_size_in_bytes)
    _same_metrics(a.column_sizes, b.column_sizes, "column_sizes")
    _same_metrics(a.metrics, b.metrics, "metrics")
    assert_true(a.key_metadata == b.key_metadata, "key_metadata")
    assert_equal(a.has_key_metadata, b.has_key_metadata)
    assert_true(a.split_offsets == b.split_offsets, "split_offsets")
    assert_true(a.equality_ids == b.equality_ids, "equality_ids")
    assert_equal(a.sort_order_id, b.sort_order_id)
    assert_equal(a.has_sort_order_id, b.has_sort_order_id)
    assert_equal(a.first_row_id, b.first_row_id)
    assert_equal(a.has_first_row_id, b.has_first_row_id)
    assert_equal(a.referenced_data_file, b.referenced_data_file)
    assert_equal(a.has_referenced_data_file, b.has_referenced_data_file)
    assert_equal(a.content_offset, b.content_offset)
    assert_equal(a.has_content_offset, b.has_content_offset)
    assert_equal(a.content_size_in_bytes, b.content_size_in_bytes)
    assert_equal(a.has_content_size_in_bytes, b.has_content_size_in_bytes)


def test_data_file_wire_form_round_trips_every_field() raises:
    var f = _wire_file()
    var bytes = f.to_bytes()
    assert_equal(Int(bytes[0]), Int(DATA_FILE_WIRE_VERSION))
    _same_file(f, DataFile.from_bytes(Span(bytes)))
    # Encoding is deterministic: the same entry, the same bytes.
    assert_true(DataFile.from_bytes(Span(bytes)).to_bytes() == bytes)
    # The defaults a writer leaves come back as themselves too.
    var blank = DataFile(
        CONTENT_DATA,
        String("a.parquet"),
        String("PARQUET"),
        List[Datum](),
        0,
        0,
        List[ColumnMetrics](),
        List[ColumnMetrics](),
        List[UInt8](),
        False,
        List[Int64](),
        List[Int](),
        0,
        False,
        0,
        False,
        String(""),
        False,
        0,
        False,
        0,
        False,
    )
    _same_file(blank, DataFile.from_bytes(Span(blank.to_bytes())))


def test_data_file_lists_and_datums_round_trip_in_a_stream() raises:
    # Embedded in a longer message, as a dista result is: what's before and
    # after an entry is left alone, and `pos` lands just past it.
    var files: List[DataFile] = [_wire_file(), _wire_file()]
    files[1].file_path = String("b.parquet")
    files[1].partition = List[Datum]()
    var out: List[UInt8] = [UInt8(0xAA)]
    encode_data_files(files, out)
    out.append(UInt8(0xBB))
    var pos = 1
    var back = decode_data_files(Span(out), pos)
    assert_equal(pos, len(out) - 1)
    assert_equal(len(back), 2)
    _same_file(files[0], back[0])
    _same_file(files[1], back[1])
    var empty = List[UInt8]()
    encode_data_files(List[DataFile](), empty)
    pos = 0
    assert_equal(len(decode_data_files(Span(empty), pos)), 0)
    # Each Datum on its own.
    var parts = _wire_partition()
    for k in range(len(parts)):
        var b = List[UInt8]()
        parts[k].encode(b)
        var p = 0
        _same_datum(parts[k], Datum.decode(Span(b), p), String("datum ", k))
        assert_equal(p, len(b))


def test_data_file_wire_form_refuses_bad_bytes() raises:
    var bytes = _wire_file().to_bytes()
    # Every truncation raises; none reads past the end.
    for n in range(len(bytes)):
        var short = List[UInt8](Span(bytes)[0:n])
        with assert_raises():
            _ = DataFile.from_bytes(Span(short))
    # Bytes left over after the entry.
    var longer = bytes.copy()
    longer.append(UInt8(0))
    with assert_raises(contains="bytes after a data file entry"):
        _ = DataFile.from_bytes(Span(longer))
    # A version this build doesn't know.
    var later = bytes.copy()
    later[0] = DATA_FILE_WIRE_VERSION + 1
    with assert_raises(contains="wire version"):
        _ = DataFile.from_bytes(Span(later))
    # A list count no buffer this size could hold.
    var huge = List[UInt8]()
    var n = Int64.max
    for k in range(8):
        huge.append(UInt8((UInt64(n) >> UInt64(8 * k)) & 0xFF))
    var pos = 0
    with assert_raises(contains="doesn't fit"):
        _ = decode_data_files(Span(huge), pos)


def test_data_files_from_write_data_files_commit_after_a_round_trip() raises:
    """The use it's for: files written in one place, their entries sent as
    bytes and committed somewhere else, and the table reads them back with
    their partitions and metrics intact."""
    var catalog = fresh_catalog("wire-commit")
    var schema = Schema.parse(WRITE_SCHEMA)
    var spec = PartitionSpec(
        0,
        [
            PartitionField.single(
                2, 1000, String("region"), parse_transform("identity")
            )
        ],
    )
    var table = catalog.create_table(String("db"), String("t"), schema, spec)
    var files = write_data_files(
        table.io,
        table.metadata.location,
        [write_batch(schema, 0, 20)],
        schema,
        spec,
        0,
        WriteOptions(),
    )
    assert_equal(len(files), 5)
    var wire = List[UInt8]()
    encode_data_files(files, wire)
    var pos = 0
    var back = decode_data_files(Span(wire), pos)
    assert_equal(len(back), len(files))
    for k in range(len(files)):
        _same_file(files[k], back[k])
    table.commit(
        prepare_append(table.io, table.metadata, back^, Dict[String, String]())
    )
    var reread = catalog.load_table(String("db"), String("t"))
    assert_equal(reread.scan().to_table().num_rows(), 20)
    var eu = reread.scan().filter('["=","region","eu"]')
    assert_equal(len(eu.plan_files()), 1)
    assert_equal(eu.to_table().num_rows(), 4)
    # The metrics survived: a filter outside every file's id bounds prunes
    # all of them.
    assert_equal(len(reread.scan().filter('[">","id",100]').plan_files()), 0)


# ── concurrent table creation (#90) ─────────────────────────────────────────


comptime _CREATORS = 8


struct _CreateRace(Movable):
    """What each racing creator is given, and one slot per creator for what
    happened to it: the uuid of the table it got, or the error it raised."""

    var warehouse: String
    var name: String
    var created: List[String]
    var errors: List[String]

    def __init__(out self, warehouse: String, name: String):
        self.warehouse = warehouse
        self.name = name
        self.created = List[String](length=_CREATORS, fill=String(""))
        self.errors = List[String](length=_CREATORS, fill=String(""))


def _create_one(i: Int, mut race: _CreateRace):
    try:
        var catalog = FilesystemCatalog.local(race.warehouse)
        var t = catalog.create_table(
            String("db"), race.name, Schema.parse(WRITE_SCHEMA)
        )
        race.created[i] = t.metadata.table_uuid
    except e:
        race.errors[i] = String(e)


def test_concurrent_creates_write_one_version_zero() raises:
    """Creators racing on one table: exactly one creates it, every other one
    raises "already exists" (as a create after it would), and the table has
    a single version-0 metadata file and no claim left over. Before #90 more
    than one could write version 0."""
    var catalog = fresh_catalog("create-race")
    for round in range(12):
        var name = "t" + String(round)
        var race = _CreateRace(catalog.warehouse, name)
        parallel_for[_create_one](_CREATORS, race, _CREATORS)
        var winners = 0
        var uuid = String("")
        for k in range(_CREATORS):
            if race.created[k] != "":
                winners += 1
                uuid = race.created[k]
            else:
                assert_true(
                    "already exists" in race.errors[k],
                    "a losing creator raised: " + race.errors[k],
                )
        assert_equal(winners, 1, "creators that won round " + String(round))
        var loc = catalog.table_location(String("db"), name)
        var dir = join_path(loc, String("metadata"))
        assert_equal(len(metadata_files_of_version(catalog.io, dir, 0)), 1)
        var left = catalog.io.list_names_with_prefix(dir, String("00000-"))
        assert_equal(len(left), 1, "no claim is left: " + String(len(left)))
        var t = catalog.load_table(String("db"), name)
        assert_equal(t.metadata.table_uuid, uuid)


def test_create_claims_version_zero() raises:
    """A creator that finds another's live claim on version 0 waits for its
    metadata and reports the table as created by someone else; one whose
    rival never finishes gives up after the wait; a stale claim, from a
    creator that died, doesn't block a create and is removed."""
    var catalog = fresh_catalog("create-claims")
    var io = catalog.io.copy()
    var dir = join_path(
        catalog.table_location(String("db"), String("t")), String("metadata")
    )
    makedirs(dir, exist_ok=True)
    var doc = String('{"stand-in": true}')

    var rival = join_path(dir, claim_file_name(0, now_ms()))
    io.write_new(rival, String("").as_bytes())
    with assert_raises(contains="still creating"):
        _ = write_first_metadata(io, dir, doc, 200)
    assert_equal(len(metadata_files_of_version(io, dir, 0)), 0)

    # The rival finished: its metadata is there, so this creator lost.
    var theirs = join_path(dir, metadata_file_name(0))
    io.write_new(theirs, doc.as_bytes())
    assert_equal(write_first_metadata(io, dir, doc, 200), "")
    assert_equal(len(metadata_files_of_version(io, dir, 0)), 1)
    io.delete(theirs)
    io.delete(rival)

    var stale = join_path(
        dir, claim_file_name(0, now_ms() - 2 * CLAIM_STALE_MS)
    )
    io.write_new(stale, String("").as_bytes())
    var t = catalog.create_table(
        String("db"), String("t"), Schema.parse(WRITE_SCHEMA)
    )
    assert_false(io.exists(stale), "the stale claim is removed")
    var left = io.list_names_with_prefix(dir, String("00000-"))
    assert_equal(len(left), 1, "no claim is left: " + String(len(left)))
    assert_true(left[0].endswith(".metadata.json"))
    assert_equal(t.metadata_location, join_path(dir, left[0]))
    with assert_raises(contains="already exists"):
        _ = catalog.create_table(
            String("db"), String("t"), Schema.parse(WRITE_SCHEMA)
        )


# ── partition spec evolution: UpdateSpec ───────────────────────────────────
# The expected specs are what PyIceberg 0.11.1's `UpdateSpec` commits for the
# same changes on the same table (v1 and v2; it cannot write v3), printed in
# its own `(source-id, field-id, transform, name)` form. Where Java and
# PyIceberg differ, the test says so and follows Java.

from iceberg.catalog.filesystem import new_table_metadata
from iceberg.manifest import (
    MANIFEST_CONTENT_DATA,
    MANIFEST_CONTENT_DELETES,
    ManifestFile,
    read_manifest_io,
)
from iceberg.update_spec import (
    UpdateSpec,
    prepare_spec_update,
    spec_update_body,
)


def _region_spec() raises -> PartitionSpec:
    return PartitionSpec(
        0,
        [
            PartitionField.single(
                2, 1000, String("region"), parse_transform("identity")
            )
        ],
    )


def _spec_metadata(version: Int) raises -> TableMetadata:
    """A `WRITE_SCHEMA` table partitioned by `identity(region)`."""
    return new_table_metadata(
        String("/nowhere"),
        Schema.parse(WRITE_SCHEMA),
        _region_spec(),
        Dict[String, String](),
        version,
    )


def _evolve(m: TableMetadata, u: UpdateSpec) raises -> TableMetadata:
    return prepare_spec_update(m, u).metadata.copy()


def _spec_repr(m: TableMetadata) -> String:
    """The specs as the oracle script printed them."""
    var out = (
        "{'default': "
        + String(m.default_spec_id)
        + ", 'last': "
        + String(m.last_partition_id)
        + ", 'specs': ["
    )
    for k in range(len(m.partition_specs)):
        ref s = m.partition_specs[k]
        if k > 0:
            out += ", "
        out += "[" + String(s.spec_id) + ", ["
        for j in range(len(s.fields)):
            ref f = s.fields[j]
            if j > 0:
                out += ", "
            out += (
                "("
                + String(f.source_id)
                + ", "
                + String(f.field_id)
                + ", '"
                + f.transform.raw
                + "', '"
                + f.name
                + "')"
            )
        out += "]]"
    out += "]}"
    return out^


comptime _SPEC0 = "[0, [(2, 1000, 'identity', 'region')]]"
comptime _SPEC1 = (
    "[1, [(2, 1000, 'identity', 'region'), (4, 1001, 'day', 'ts_day'),"
    " (1, 1002, 'bucket[4]', 'id_bucket_4')]]"
)


def _spec_steps(version: Int) raises -> List[TableMetadata]:
    """Four updates in a row: add day(ts) and bucket[4](id); remove region
    and rename ts_day; add identity(region) back; remove it again."""
    var out = List[TableMetadata]()
    var m = _spec_metadata(version)
    var a = UpdateSpec()
    a.add_field("ts", "day")
    a.add_field("id", "bucket[4]")
    m = _evolve(m, a)
    out.append(m.copy())
    var b = UpdateSpec()
    b.remove_field("region")
    b.rename_field("ts_day", "day")
    m = _evolve(m, b)
    out.append(m.copy())
    var c = UpdateSpec()
    c.add_field("region")
    m = _evolve(m, c)
    out.append(m.copy())
    var d = UpdateSpec()
    d.remove_field("region")
    m = _evolve(m, d)
    out.append(m^)
    return out^


def test_update_spec_v2_as_pyiceberg() raises:
    """v2: a removed field is dropped, a field brought back keeps its old id
    (1000), and a result equal to an earlier spec makes that one the default
    again rather than adding a fifth."""
    var steps = _spec_steps(2)
    var spec2 = (
        "[2, [(4, 1001, 'day', 'day'), (1, 1002, 'bucket[4]', 'id_bucket_4')]]"
    )
    var spec3 = (
        "[3, [(4, 1001, 'day', 'day'), (1, 1002, 'bucket[4]', 'id_bucket_4'),"
        " (2, 1000, 'identity', 'region')]]"
    )
    assert_equal(
        _spec_repr(steps[0]),
        "{'default': 1, 'last': 1002, 'specs': ["
        + _SPEC0
        + ", "
        + _SPEC1
        + "]}",
    )
    assert_equal(
        _spec_repr(steps[1]),
        "{'default': 2, 'last': 1002, 'specs': ["
        + _SPEC0
        + ", "
        + _SPEC1
        + ", "
        + spec2
        + "]}",
    )
    var all = _SPEC0 + ", " + _SPEC1 + ", " + spec2 + ", " + spec3
    assert_equal(
        _spec_repr(steps[2]),
        "{'default': 3, 'last': 1002, 'specs': [" + all + "]}",
    )
    assert_equal(
        _spec_repr(steps[3]),
        "{'default': 2, 'last': 1002, 'specs': [" + all + "]}",
    )


def test_update_spec_v1_leaves_void() raises:
    """v1: a removed field stays as `void` under its id, and a field added
    under a void's name pushes the void aside to `<name>_<id>`."""
    var steps = _spec_steps(1)
    var spec2 = (
        "[2, [(2, 1000, 'void', 'region'), (4, 1001, 'day', 'day'),"
        " (1, 1002, 'bucket[4]', 'id_bucket_4')]]"
    )
    var spec3 = (
        "[3, [(2, 1000, 'void', 'region_1000'), (4, 1001, 'day', 'day'),"
        " (1, 1002, 'bucket[4]', 'id_bucket_4'), (2, 1003, 'identity',"
        " 'region')]]"
    )
    var spec4 = (
        "[4, [(2, 1000, 'void', 'region_1000'), (4, 1001, 'day', 'day'),"
        " (1, 1002, 'bucket[4]', 'id_bucket_4'), (2, 1003, 'void',"
        " 'region')]]"
    )
    assert_equal(
        _spec_repr(steps[1]),
        "{'default': 2, 'last': 1002, 'specs': ["
        + _SPEC0
        + ", "
        + _SPEC1
        + ", "
        + spec2
        + "]}",
    )
    assert_equal(
        _spec_repr(steps[3]),
        "{'default': 4, 'last': 1003, 'specs': ["
        + _SPEC0
        + ", "
        + _SPEC1
        + ", "
        + spec2
        + ", "
        + spec3
        + ", "
        + spec4
        + "]}",
    )

    # Removing region and truncating it in one update, then adding identity
    # back.
    var m = _spec_metadata(1)
    var a = UpdateSpec()
    a.remove_field("region")
    a.add_field("region", "truncate[3]")
    m = _evolve(m, a)
    var b = UpdateSpec()
    b.add_field("region")
    m = _evolve(m, b)
    assert_equal(
        _spec_repr(m),
        "{'default': 2, 'last': 1002, 'specs': ["
        + _SPEC0
        + ", [1, [(2, 1000, 'void', 'region'), (2, 1001, 'truncate[3]',"
        " 'region_trunc_3')]], [2, [(2, 1000, 'void', 'region_1000'), (2,"
        " 1001, 'truncate[3]', 'region_trunc_3'), (2, 1002, 'identity',"
        " 'region')]]]}",
    )


def test_update_spec_v3_brings_ids_back_as_java() raises:
    """v3 brings an old field's id back as v2 does — Java's
    `recycleOrCreatePartitionField` checks `formatVersion >= 2`. PyIceberg
    0.11.1 does it only on v2 and would give `region` a new id, 1003."""
    var steps = _spec_steps(3)
    var spec3 = steps[2].spec()
    assert_equal(steps[2].last_partition_id, 1002)
    assert_equal(spec3.fields[2].name, "region")
    assert_equal(spec3.fields[2].field_id, 1000)
    assert_equal(steps[3].default_spec_id, 2)


def test_update_spec_accepts_what_pyiceberg_accepts() raises:
    var m = _spec_metadata(2)
    # A name given is used; one not given is generated, as PyIceberg does.
    var named = UpdateSpec()
    named.add_field("id", "bucket[8]", "shard")
    named.add_field("ts", "month")
    assert_equal(
        _spec_repr(_evolve(m, named)),
        "{'default': 1, 'last': 1002, 'specs': ["
        + _SPEC0
        + ", [1, [(2, 1000, 'identity', 'region'), (1, 1001, 'bucket[8]',"
        " 'shard'), (4, 1002, 'month', 'ts_month')]]]}",
    )
    # identity of a column may carry that column's own name.
    var same = UpdateSpec()
    same.add_field("id")
    assert_equal(
        _spec_repr(_evolve(m, same)),
        "{'default': 1, 'last': 1001, 'specs': ["
        + _SPEC0
        + ", [1, [(2, 1000, 'identity', 'region'), (1, 1001, 'identity',"
        " 'id')]]]}",
    )
    # Removing a field and adding it back changes nothing at all.
    var back = UpdateSpec()
    back.remove_field("region")
    back.add_field("region")
    var c = prepare_spec_update(m, back)
    assert_false(c.changed)
    assert_equal(
        _spec_repr(c.metadata),
        "{'default': 0, 'last': 1000, 'specs': [" + _SPEC0 + "]}",
    )
    # Java undoes the removal and renames the field when a new name is
    # given (PyIceberg would remove it and add it at the end).
    var renamed = UpdateSpec()
    renamed.remove_field("region")
    renamed.add_field("region", "identity", "r")
    assert_equal(
        _spec_repr(_evolve(m, renamed)),
        "{'default': 1, 'last': 1000, 'specs': ["
        + _SPEC0
        + ", [1, [(2, 1000, 'identity', 'r')]]]}",
    )
    # A field inside a struct is a source like any other.
    var nested = new_table_metadata(
        String("/nowhere"),
        Schema.parse(EVOLVE_SCHEMA),
        PartitionSpec.unpartitioned(),
        Dict[String, String](),
        2,
    )
    var city = UpdateSpec()
    city.add_field("addr.city", "truncate[2]")
    var spec = _evolve(nested, city).spec()
    assert_equal(spec.fields[0].name, "addr.city_trunc_2")
    assert_equal(spec.fields[0].source_id, 4)
    assert_equal(spec.fields[0].field_id, 1000)


def test_update_spec_refuses_what_java_refuses() raises:
    var m = _spec_metadata(2)

    def refuses(m: TableMetadata, u: UpdateSpec, what: String) raises:
        try:
            _ = prepare_spec_update(m, u)
        except:
            return
        raise Error("not refused: " + what)

    var dup = UpdateSpec()
    dup.add_field("region")
    refuses(m, dup, "a field the spec has")
    var twice = UpdateSpec()
    twice.add_field("id", "bucket[4]")
    twice.add_field("id", "bucket[4]")
    refuses(m, twice, "the same field added twice")
    var time = UpdateSpec()
    time.add_field("ts", "day")
    time.add_field("ts", "hour")
    refuses(m, time, "two time transforms of one column")
    var gone = UpdateSpec()
    gone.remove_field("nope")
    refuses(m, gone, "removing a missing field")
    var gone2 = UpdateSpec()
    gone2.rename_field("nope", "x")
    refuses(m, gone2, "renaming a missing field")
    var new_rm = UpdateSpec()
    new_rm.add_field("id", "bucket[4]")
    new_rm.remove_field("id_bucket_4")
    refuses(m, new_rm, "removing a field this update adds")
    var new_mv = UpdateSpec()
    new_mv.add_field("id", "bucket[4]")
    new_mv.rename_field("id_bucket_4", "b")
    refuses(m, new_mv, "renaming a field this update adds")
    var mv_rm = UpdateSpec()
    mv_rm.rename_field("region", "r")
    mv_rm.remove_field("region")
    refuses(m, mv_rm, "rename then remove")
    var rm_mv = UpdateSpec()
    rm_mv.remove_field("region")
    rm_mv.rename_field("region", "r")
    refuses(m, rm_mv, "remove then rename")
    var clash = UpdateSpec()
    clash.add_field("id", "bucket[4]", "region")
    refuses(m, clash, "a partition name already used")
    var column = UpdateSpec()
    column.add_field("id", "bucket[4]", "amount")
    refuses(m, column, "a schema column's name")
    var other = UpdateSpec()
    other.rename_field("region", "id")
    refuses(m, other, "identity named after another column")
    var day = UpdateSpec()
    day.add_field("region", "day")
    refuses(m, day, "day of a string")
    var bucket = UpdateSpec()
    bucket.add_field("ok", "bucket[2]")
    refuses(m, bucket, "bucket of a boolean")
    var trunc = UpdateSpec()
    trunc.add_field("amount", "truncate[2]")
    refuses(m, trunc, "truncate of a double")
    var missing = UpdateSpec()
    missing.add_field("nope")
    refuses(m, missing, "a missing source column")
    # Java's builder refuses a name used twice; PyIceberg 0.11.1 commits a
    # spec with two fields called ts_day.
    var twin = UpdateSpec()
    twin.add_field("ts", "day")
    twin.rename_field("region", "ts_day")
    refuses(m, twin, "two fields with one name")
    var bad = UpdateSpec()
    with assert_raises(contains="unknown partition transform"):
        bad.add_field("id", "dateint")
    var zero = UpdateSpec()
    zero.add_field("id", "bucket[0]")
    refuses(m, zero, "bucket[0]")

    var nested = new_table_metadata(
        String("/nowhere"),
        Schema.parse(EVOLVE_SCHEMA),
        PartitionSpec.unpartitioned(),
        Dict[String, String](),
        2,
    )
    var in_list = UpdateSpec()
    in_list.add_field("tags.element.k")
    refuses(nested, in_list, "a field inside a list")
    var a_struct = UpdateSpec()
    a_struct.add_field("addr")
    refuses(nested, a_struct, "a struct")


def test_update_spec_rest_body() raises:
    """The request Java and PyIceberg send: the three requirements, then
    `add-spec` and `set-default-spec` -1 — or only `set-default-spec` when an
    earlier spec comes back."""
    var m = _spec_metadata(2)
    m.table_uuid = String("u-1")
    var u = UpdateSpec()
    u.add_field("id", "bucket[4]")
    var c = prepare_spec_update(m, u)
    var body = spec_update_body(String("db"), String("t"), m, c)
    assert_true(
        '"requirements":[{"type":"assert-table-uuid","uuid":"u-1"},'
        '{"type":"assert-last-assigned-partition-id",'
        '"last-assigned-partition-id":1000},'
        '{"type":"assert-default-spec-id","default-spec-id":0}]'
        in body,
        body,
    )
    assert_true(
        '"updates":[{"action":"add-spec","spec":{"spec-id":1,"fields":['
        '{"source-id":2,"field-id":1000,"transform":"identity",'
        '"name":"region"},{"source-id":1,"field-id":1001,'
        '"transform":"bucket[4]","name":"id_bucket_4"}]}},'
        '{"action":"set-default-spec","spec-id":-1}]'
        in body,
        body,
    )
    var back = UpdateSpec()
    back.remove_field("id_bucket_4")
    var r = prepare_spec_update(c.metadata, back)
    assert_false(r.added)
    assert_equal(r.spec.spec_id, 0)
    var body2 = spec_update_body(String("db"), String("t"), c.metadata, r)
    assert_true(
        '"updates":[{"action":"set-default-spec","spec-id":0}]' in body2, body2
    )


# ── the write path across a spec change ────────────────────────────────────


def _evolved_table(scenario: String, version: Int) raises -> Table:
    """ids 0..5 under `identity(region)` (spec 0, one file per region), then
    `region` removed and `day(ts)` and `bucket[4](id)` added (spec 1), then
    ids 6..17 in two appends."""
    var t = build_written_table(scenario, "ident", version, 1)
    var u = UpdateSpec()
    u.remove_field("region")
    u.add_field("ts", "day")
    u.add_field("id", "bucket[4]")
    var spec = t.update_spec(u)
    assert_equal(spec.spec_id, 1)
    assert_equal(t.metadata.default_spec_id, 1)
    var schema = t.metadata.schema()
    for b in range(2):
        var batches = List[RecordBatch]()
        batches.append(write_batch(schema, 6 + b * 6, 6))
        _ = t.append(batches)
    return t^


def _manifests_of(t: Table) raises -> List[ManifestFile]:
    return read_manifest_list_io(
        t.io, t.metadata.current_snapshot().manifest_list
    )


def _le_int(b: List[UInt8]) -> Int:
    var v = 0
    for k in range(len(b)):
        v |= Int(b[k]) << (8 * k)
    return v


def _sorted_ids(rows: ScanResult, col: Int) raises -> List[Int]:
    var out = List[Int]()
    for r in range(rows.num_rows()):
        out.append(Int(rows.value(r, col).i))
    sort(out)
    return out^


def test_update_spec_appends_write_the_new_spec() raises:
    """After the change appends write with spec 1; each manifest holds one
    spec's files and says which, with partition summaries of that spec."""
    for version in [2, 3]:
        var t = _evolved_table("spec_append_v" + String(version), version)
        var back = Table.load_local(dirname(dirname(t.metadata_location)))
        assert_equal(back.metadata.default_spec_id, 1)
        assert_equal(len(back.metadata.partition_specs), 2)
        assert_equal(back.metadata.last_partition_id, 1002)
        var manifests = _manifests_of(back)
        assert_equal(len(manifests), 3)
        var by_spec = List[Int](length=2, fill=0)
        for k in range(len(manifests)):
            ref mf = manifests[k]
            assert_equal(mf.content, MANIFEST_CONTENT_DATA)
            by_spec[mf.partition_spec_id] += 1
            var m = read_manifest_io(back.io, mf.manifest_path, mf)
            assert_equal(m.partition_spec.spec_id, mf.partition_spec_id)
            if mf.partition_spec_id == 0:
                assert_equal(len(mf.partitions), 1)
                assert_equal(len(m.entries), 5, "one file per region")
                for e in range(len(m.entries)):
                    assert_equal(len(m.entries[e].data_file.partition), 1)
            else:
                assert_equal(len(mf.partitions), 2)
                # ts_day spans 2024-01-01 .. 01-03, bucket 0 .. 3 at most.
                assert_equal(_le_int(mf.partitions[0].lower_bound), 19723)
                assert_equal(_le_int(mf.partitions[0].upper_bound), 19725)
                assert_true(_le_int(mf.partitions[1].upper_bound) <= 3)
                for e in range(len(m.entries)):
                    assert_equal(len(m.entries[e].data_file.partition), 2)
        assert_equal(by_spec[0], 1)
        assert_equal(by_spec[1], 2)
        assert_equal(back.scan().to_table().num_rows(), 18)


def test_update_spec_pruning_on_both_sides() raises:
    """A predicate on the old partition source prunes the old files by
    partition and reads the new ones; one on a new source does the reverse.
    Either way the rows are exactly the ones the generator wrote."""
    var t = _evolved_table("spec_prune", 2)
    # region = 'eu': ids 0, 5, 10, 15. Of spec 0 only the eu file is planned.
    var eu = t.scan().filter('["=","region","eu"]')
    var tasks = eu.plan_files()
    var old = 0
    for k in range(len(tasks)):
        if tasks[k].spec_id == 0:
            old += 1
            assert_equal(tasks[k].data_file.partition[0].s, "eu")
    assert_equal(old, 1)
    assert_equal(
        _sorted_ids(eu.select([String("id")]).to_table(), 0), [0, 5, 10, 15]
    )
    # ts before 2024-01-02: the ids with i % 3 == 0. Every spec 1 file
    # planned is a 2024-01-01 one.
    var early = t.scan().filter('["<","ts","2024-01-02T00:00:00"]')
    var et = early.plan_files()
    var new = 0
    for k in range(len(et)):
        if et[k].spec_id == 1:
            new += 1
            assert_equal(Int(et[k].data_file.partition[0].i), 19723)
    assert_true(new > 0)
    assert_equal(
        _sorted_ids(early.select([String("id")]).to_table(), 0),
        [0, 3, 6, 9, 12, 15],
    )
    # id = 7: bucket pruning on the new files, metrics on the old.
    var seven = t.scan().filter('["=","id",7]')
    assert_equal(_sorted_ids(seven.select([String("id")]).to_table(), 0), [7])
    var st = seven.plan_files()
    for k in range(len(st)):
        assert_equal(st[k].spec_id, 1, "no file of spec 0 holds id 7")


def _delete_specs(t: Table) raises -> List[Int]:
    """The spec of every delete manifest of the current snapshot."""
    var out = List[Int]()
    var manifests = _manifests_of(t)
    for k in range(len(manifests)):
        if manifests[k].content == MANIFEST_CONTENT_DELETES:
            var m = read_manifest_io(
                t.io, manifests[k].manifest_path, manifests[k]
            )
            assert_equal(
                m.partition_spec.spec_id, manifests[k].partition_spec_id
            )
            out.append(manifests[k].partition_spec_id)
    sort(out)
    return out^


def test_update_spec_deletes_across_specs() raises:
    """A delete whose rows sit in files of both specs: merge-on-read puts
    each delete file under its data file's spec (a position delete file on
    v2, a vector on v3), and copy-on-write rewrites both; the rows are right
    either way, and a later delete and an expiry still work."""
    for version in [2, 3]:
        for which in range(2):
            var mode = MODE_MERGE_ON_READ if which == 0 else MODE_COPY_ON_WRITE
            var t = _evolved_table(
                "spec_delete_" + String(version) + "_" + String(which), version
            )
            # id 5 shares spec 0's eu file with id 0; id 8 shares a spec 1
            # file with id 11 (2024-01-03, bucket 3), so neither file goes
            # whole and both get a delete file under merge-on-read.
            var n = t.delete_where('["in","id",[5,8]]', mode)
            assert_equal(n, 2)
            t.refresh()
            var ids = ids_of(t)
            assert_equal(len(ids), 16)
            assert_false(has_id(ids, 5))
            assert_false(has_id(ids, 8))
            assert_true(has_id(ids, 0))
            assert_true(has_id(ids, 11))
            var specs = _delete_specs(t)
            if which == 0:
                assert_equal(specs, [0, 1])
            else:
                assert_equal(len(specs), 0)
            # The old partition still prunes and reads right.
            assert_equal(
                _sorted_ids(
                    t.scan()
                    .filter('["=","region","eu"]')
                    .select([String("id")])
                    .to_table(),
                    0,
                ),
                [0, 10, 15],
            )
            # A second delete over the same files, then an expiry of all but
            # the last snapshot: the rows stay.
            _ = t.delete_where('["=","region","eu"]', mode)
            t.refresh()
            assert_equal(len(ids_of(t)), 13)
            var done = t.expire_snapshots(-1, 1, False)
            assert_true(len(done.expired) > 0)
            t.refresh()
            var after = ids_of(t)
            assert_equal(len(after), 13)
            assert_false(has_id(after, 10))
            var live = t.scan().plan_files()
            for k in range(len(live)):
                assert_true(t.io.exists(live[k].data_file.file_path))
                for d in range(len(live[k].delete_files)):
                    assert_true(t.io.exists(live[k].delete_files[d].file_path))


def test_update_spec_overwrite_across_specs() raises:
    """A filtered overwrite replaces rows in files of both specs; a dynamic
    partition overwrite is refused while files of spec 0 are live, and works
    once they are gone."""
    var t = _evolved_table("spec_overwrite", 2)
    var schema = t.metadata.schema()
    var batches = List[RecordBatch]()
    batches.append(write_batch(schema, 100, 3))
    with assert_raises(contains="another partition spec"):
        _ = t.dynamic_partition_overwrite(batches)
    _ = t.overwrite(batches, '["<","id",8]')
    t.refresh()
    var ids = ids_of(t)
    assert_equal(len(ids), 13, "18 - 8 + 3")
    assert_false(has_id(ids, 0))
    assert_true(has_id(ids, 8))
    assert_true(has_id(ids, 101))
    # Every file of spec 0 held ids below 6, so none is left.
    var tasks = t.scan().plan_files()
    for k in range(len(tasks)):
        assert_equal(tasks[k].spec_id, 1)
    var more = List[RecordBatch]()
    more.append(write_batch(schema, 200, 1))
    _ = t.dynamic_partition_overwrite(more)
    t.refresh()
    assert_true(has_id(ids_of(t), 200))


def test_update_spec_concurrent_changes() raises:
    """Two writers change the spec from the same start: the second reloads
    and applies its change on top. An append written under spec 0 that
    commits after the change still lands in a spec 0 manifest."""
    var t = build_written_table("spec_race", "ident", 2, 1)
    var dir = dirname(dirname(t.metadata_location))
    var a = Table.load_local(dir)
    var b = Table.load_local(dir)
    var writer = Table.load_local(dir)
    var ua = UpdateSpec()
    ua.add_field("id", "bucket[4]")
    _ = a.update_spec(ua)
    var ub = UpdateSpec()
    ub.add_field("ts", "day")
    var spec = b.update_spec(ub)
    assert_equal(spec.spec_id, 2)
    assert_equal(len(spec.fields), 3)
    assert_equal(spec.fields[1].field_id, 1001)
    assert_equal(spec.fields[2].field_id, 1002)
    assert_equal(spec.fields[2].name, "ts_day")

    # `writer` still has spec 0 as its default: its files are partitioned by
    # region alone, and stay in a manifest of spec 0 after its retry.
    var batches = List[RecordBatch]()
    batches.append(write_batch(writer.metadata.schema(), 6, 6))
    _ = writer.append(batches)
    var back = Table.load_local(dir)
    var manifests = _manifests_of(back)
    assert_equal(len(manifests), 2)
    for k in range(len(manifests)):
        assert_equal(manifests[k].partition_spec_id, 0)
    assert_equal(
        _sorted_ids(
            back.scan()
            .filter('["=","region","us"]')
            .select([String("id")])
            .to_table(),
            0,
        ),
        [1, 6, 11],
    )
    # Both writers adding the same field: the second one's re-apply finds
    # it there.
    var c = Table.load_local(dir)
    var d = Table.load_local(dir)
    var uc = UpdateSpec()
    uc.add_field("id", "truncate[10]")
    _ = c.update_spec(uc)
    with assert_raises(contains="duplicate"):
        _ = d.update_spec(uc)
    # Nothing to change writes nothing.
    var loc = back.metadata_location
    _ = back.update_spec(UpdateSpec())
    assert_equal(back.metadata_location, loc)


def _sql_catalog_update_spec_on(backend: String) raises:
    var cat = fresh_sql_catalog("spec", backend)
    cat.create_namespace("db")
    var schema = Schema.parse(WRITE_SCHEMA)
    _ = cat.create_table("db", "t", schema, _region_spec())
    var first = List[RecordBatch]()
    first.append(write_batch(schema, 0, 6))
    _ = cat.append("db", "t", first)
    var u = UpdateSpec()
    u.remove_field("region")
    u.add_field("id", "bucket[4]")
    var after = cat.update_spec("db", "t", u)
    assert_equal(after.metadata.default_spec_id, 1)
    var back = cat.load_table("db", "t")
    assert_equal(back.metadata_location, after.metadata_location)
    assert_equal(back.metadata.last_partition_id, 1001)
    var second = List[RecordBatch]()
    second.append(write_batch(schema, 6, 6))
    _ = cat.append("db", "t", second)
    var t = cat.load_table("db", "t")
    var specs = List[Int]()
    var manifests = _manifests_of(t)
    for k in range(len(manifests)):
        specs.append(manifests[k].partition_spec_id)
    sort(specs)
    assert_equal(specs, [0, 1])
    assert_equal(
        _sorted_ids(
            t.scan()
            .filter('["=","region","eu"]')
            .select([String("id")])
            .to_table(),
            0,
        ),
        [0, 5, 10],
    )
    var loc = t.metadata_location
    _ = cat.update_spec("db", "t", UpdateSpec())
    assert_equal(cat.load_table("db", "t").metadata_location, loc)


def test_sql_catalog_update_spec() raises:
    for backend in sql_catalog_backends():
        _sql_catalog_update_spec_on(backend)


def test_rest_update_spec() raises:
    """Through the mock REST server, which checks the three requirements and
    applies `add-spec` and `set-default-spec` -1 itself — once after a rigged
    409, which reloads and re-applies — and refuses a stale request."""
    if getenv("ICEBERG_TEST_REST", "") == "":
        print("  (skipped: no ICEBERG_TEST_REST)")
        return
    var catalog = rest_write_catalog()
    var schema = Schema.parse(WRITE_SCHEMA)
    for which in range(2):
        var name = String("spec_evolve_a") if which == 0 else String(
            "conflict_once_spec"
        )
        _ = catalog.create_table(String("wr"), name, schema, _region_spec())
        var batches = List[RecordBatch]()
        batches.append(write_batch(schema, 0, 6))
        _ = catalog.append(String("wr"), name, batches)
        var u = UpdateSpec()
        u.add_field("ts", "day")
        var after = catalog.update_spec(String("wr"), name, u)
        assert_equal(after.metadata.default_spec_id, 1)
        var back = catalog.load_table(String("wr"), name)
        assert_equal(back.metadata.default_spec_id, 1)
        assert_equal(back.metadata.last_partition_id, 1001)
        assert_equal(back.metadata.spec().fields[1].name, "ts_day")
        var more = List[RecordBatch]()
        more.append(write_batch(schema, 6, 6))
        _ = catalog.append(String("wr"), name, more)
        var t = catalog.load_table(String("wr"), name)
        var manifests = _manifests_of(t)
        var specs = List[Int]()
        for k in range(len(manifests)):
            specs.append(manifests[k].partition_spec_id)
        sort(specs)
        assert_equal(specs, [0, 1])
        assert_equal(
            _sorted_ids(
                t.scan()
                .filter('["<","ts","2024-01-02T00:00:00"]')
                .select([String("id")])
                .to_table(),
                0,
            ),
            [0, 3, 6, 9],
        )
        # Back to spec 0: an earlier spec is made the default again.
        var undo = UpdateSpec()
        undo.remove_field("ts_day")
        var r = catalog.update_spec(String("wr"), name, undo)
        assert_equal(r.metadata.default_spec_id, 0)
        assert_equal(len(r.metadata.partition_specs), 2)

    var stale = catalog.load_table(String("wr"), String("spec_evolve_a"))
    var u2 = UpdateSpec()
    u2.add_field("id", "bucket[2]")
    _ = catalog.update_spec(String("wr"), String("spec_evolve_a"), u2)
    var u3 = UpdateSpec()
    u3.add_field("id", "truncate[5]")
    var c = prepare_spec_update(stale.metadata, u3)
    var resp = catalog._commit(
        String("wr"),
        String("spec_evolve_a"),
        spec_update_body(
            String("wr"), String("spec_evolve_a"), stale.metadata, c
        ),
        uuid4(),
        String("stale spec update"),
    )
    assert_equal(resp.status, 409)


# ── branches and tags: ManageSnapshots and writes to a branch ──────────────
# The semantics, and every refusal, are Java's `ManageSnapshots`
# (`UpdateSnapshotReferencesOperation`) and `SnapshotProducer.targetBranch`;
# the external gate — PyIceberg 0.11.1 reading the refs and each ref's rows,
# DuckDB reading the table, and our reading refs PyIceberg made — is
# tools/verify_written.py and tools/verify_sql_catalog.py.

from iceberg.manage_snapshots import (
    ManageSnapshots,
    branch_state,
    onto_branch,
    prepare_ref_update,
    ref_update_body,
)
from iceberg.metadata import MAIN_BRANCH


def _ref_of(m: TableMetadata, name: String) raises -> SnapshotRef:
    var at = m.ref_index(name)
    if at < 0:
        raise Error("no ref " + name)
    return m.refs[at].copy()


def _ids_on(t: Table, name: String) raises -> List[Int]:
    """The ids a scan of ref `name` returns, sorted."""
    return _sorted_ids(
        t.scan().use_ref(name).select([String("id")]).to_table(), 0
    )


def _range_ids(start: Int, end: Int) -> List[Int]:
    var out = List[Int]()
    for i in range(start, end):
        out.append(i)
    return out^


def _snapshot_ids(t: Table) -> List[Int64]:
    """Snapshot ids in commit order: s[0] is the first append's."""
    var out = List[Int64]()
    for k in range(len(t.metadata.snapshots)):
        out.append(t.metadata.snapshots[k].snapshot_id)
    return out^


def test_manage_snapshots_create_replace_drop() raises:
    """Every operation, committed one by one to a filesystem table and read
    back from disk: refs, types, snapshot ids and retention."""
    var t = build_written_table("refs_ops", "unpartitioned", 2, 3)
    var dir = dirname(dirname(t.metadata_location))
    var s = _snapshot_ids(t)
    var m = ManageSnapshots()
    m.create_branch("dev")
    m.create_tag("v1", s[0])
    m.create_branch("old", s[1])
    m.set_min_snapshots_to_keep("dev", 3)
    m.set_max_snapshot_age_ms("dev", 3600000)
    m.set_max_ref_age_ms("dev", 86400000)
    m.set_max_ref_age_ms("v1", 7200000)
    var refs = t.manage_snapshots(m)
    assert_equal(len(refs), 4)
    var back = Table.load_local(dir)
    var dev = _ref_of(back.metadata, "dev")
    assert_true(dev.is_branch())
    assert_equal(dev.snapshot_id, s[2], "the current snapshot")
    assert_equal(dev.min_snapshots_to_keep, 3)
    assert_equal(dev.max_snapshot_age_ms, 3600000)
    assert_equal(dev.max_ref_age_ms, 86400000)
    var v1 = _ref_of(back.metadata, "v1")
    assert_equal(v1.type, "tag")
    assert_equal(v1.snapshot_id, s[0])
    assert_equal(v1.max_ref_age_ms, 7200000)
    assert_false(v1.has_min_snapshots_to_keep)
    assert_equal(_ref_of(back.metadata, "old").snapshot_id, s[1])
    assert_equal(back.metadata.current_snapshot_id, s[2], "main stays")
    assert_equal(_ids_on(back, "v1"), _range_ids(0, 6))
    assert_equal(_ids_on(back, "old"), _range_ids(0, 12))

    # Replace keeps retention; fast-forward to a descendant; rename; drop.
    var r = ManageSnapshots()
    r.replace_tag("v1", s[1])
    r.replace_branch("dev", s[0])
    r.fast_forward("old", "main")
    r.rename_branch("dev", "qa")
    _ = back.manage_snapshots(r)
    var again = Table.load_local(dir)
    v1 = _ref_of(again.metadata, "v1")
    assert_equal(v1.snapshot_id, s[1])
    assert_equal(v1.max_ref_age_ms, 7200000, "a replace keeps retention")
    assert_equal(again.metadata.ref_index("dev"), -1)
    var qa = _ref_of(again.metadata, "qa")
    assert_equal(qa.snapshot_id, s[0])
    assert_equal(qa.min_snapshots_to_keep, 3, "a rename keeps retention")
    assert_equal(_ref_of(again.metadata, "old").snapshot_id, s[2])
    var to = ManageSnapshots()
    to.replace_branch("qa", "v1")
    _ = again.manage_snapshots(to)
    assert_equal(_ref_of(again.metadata, "qa").snapshot_id, s[1])

    var d = ManageSnapshots()
    d.drop_branch("qa")
    d.drop_tag("v1")
    d.drop_branch("old")
    var left = again.manage_snapshots(d)
    assert_equal(len(left), 1)
    assert_equal(left[0].name, MAIN_BRANCH)
    var last = Table.load_local(dir)
    assert_equal(len(last.metadata.refs), 1)
    # Nothing to change writes nothing.
    var loc = last.metadata_location
    _ = last.manage_snapshots(ManageSnapshots())
    assert_equal(last.metadata_location, loc)


def test_manage_snapshots_refuses_what_java_refuses() raises:
    var t = build_written_table("refs_refuse", "unpartitioned", 2, 3)
    var s = _snapshot_ids(t)
    var setup = ManageSnapshots()
    setup.create_branch("dev", s[1])
    setup.create_tag("v1", s[0])
    _ = t.manage_snapshots(setup)
    var meta = t.metadata.copy()

    def refuses(
        meta: TableMetadata, u: ManageSnapshots, contains: String
    ) raises:
        try:
            _ = prepare_ref_update(meta, u)
        except e:
            if contains not in String(e):
                raise Error(
                    "refused, but not for '" + contains + "': " + String(e)
                )
            return
        raise Error("not refused: " + contains)

    var a = ManageSnapshots()
    a.create_branch("dev")
    refuses(meta, a, "ref dev already exists")
    var b = ManageSnapshots()
    b.create_tag("v1", s[2])
    refuses(meta, b, "ref v1 already exists")
    var b2 = ManageSnapshots()
    b2.create_tag("dev", s[2])
    refuses(meta, b2, "ref dev already exists")
    var c = ManageSnapshots()
    c.replace_branch("nope", s[0])
    refuses(meta, c, "branch does not exist: nope")
    var c2 = ManageSnapshots()
    c2.replace_tag("nope", s[0])
    refuses(meta, c2, "tag does not exist: nope")
    var c3 = ManageSnapshots()
    c3.drop_branch("nope")
    refuses(meta, c3, "branch does not exist: nope")
    var c4 = ManageSnapshots()
    c4.drop_tag("nope")
    refuses(meta, c4, "tag does not exist: nope")
    var c5 = ManageSnapshots()
    c5.rename_branch("nope", "x")
    refuses(meta, c5, "branch does not exist: nope")
    var c6 = ManageSnapshots()
    c6.set_max_ref_age_ms("nope", 1)
    refuses(meta, c6, "ref does not exist: nope")
    var c7 = ManageSnapshots()
    c7.set_min_snapshots_to_keep("nope", 1)
    refuses(meta, c7, "branch does not exist: nope")
    var c8 = ManageSnapshots()
    c8.fast_forward("dev", "nope")
    refuses(meta, c8, "ref does not exist: nope")
    var c9 = ManageSnapshots()
    c9.fast_forward("nope", "main")
    refuses(meta, c9, "branch to update does not exist: nope")
    # A tag where a branch is needed, and the reverse.
    var d = ManageSnapshots()
    d.replace_branch("v1", s[1])
    refuses(meta, d, "ref v1 is a tag not a branch")
    var d2 = ManageSnapshots()
    d2.drop_branch("v1")
    refuses(meta, d2, "ref v1 is a tag not a branch")
    var d3 = ManageSnapshots()
    d3.rename_branch("v1", "v2")
    refuses(meta, d3, "ref v1 is a tag not a branch")
    var d4 = ManageSnapshots()
    d4.fast_forward("v1", "main")
    refuses(meta, d4, "ref v1 is a tag not a branch")
    var d5 = ManageSnapshots()
    d5.set_min_snapshots_to_keep("v1", 2)
    refuses(meta, d5, "tags do not support setting min-snapshots-to-keep")
    var d6 = ManageSnapshots()
    d6.set_max_snapshot_age_ms("v1", 2)
    refuses(meta, d6, "tags do not support setting max-snapshot-age-ms")
    var d7 = ManageSnapshots()
    d7.replace_tag("dev", s[0])
    refuses(meta, d7, "ref dev is a branch not a tag")
    var d8 = ManageSnapshots()
    d8.drop_tag("dev")
    refuses(meta, d8, "ref dev is a branch not a tag")
    # Unknown snapshots.
    var e = ManageSnapshots()
    e.create_branch("x", 12345)
    refuses(meta, e, "unknown snapshot: 12345")
    var e2 = ManageSnapshots()
    e2.create_tag("x", 12345)
    refuses(meta, e2, "unknown snapshot: 12345")
    var e3 = ManageSnapshots()
    e3.replace_branch("dev", 12345)
    refuses(meta, e3, "unknown snapshot: 12345")
    var e4 = ManageSnapshots()
    e4.replace_tag("v1", 12345)
    refuses(meta, e4, "unknown snapshot: 12345")
    # main cannot go; a rename cannot take a used name.
    var f = ManageSnapshots()
    f.drop_branch("main")
    refuses(meta, f, "cannot remove main branch")
    var f2 = ManageSnapshots()
    f2.rename_branch("main", "trunk")
    refuses(meta, f2, "cannot rename main branch")
    var f3 = ManageSnapshots()
    f3.rename_branch("dev", "v1")
    refuses(meta, f3, "ref v1 already exists")
    # A fast-forward to something that does not descend from the head:
    # main (s[2]) cannot go back to v1 (s[0]), nor to a sibling line.
    var g = ManageSnapshots()
    g.fast_forward("main", "v1")
    refuses(meta, g, "cannot fast-forward: main is not an ancestor of v1")
    # ... while a plain replace may go anywhere.
    var g2 = ManageSnapshots()
    g2.replace_branch("main", "v1")
    _ = prepare_ref_update(meta, g2)
    # Settings that are not positive are refused as they are recorded.
    var h = ManageSnapshots()
    with assert_raises(contains="greater than 0"):
        h.set_min_snapshots_to_keep("dev", 0)
    with assert_raises(contains="greater than 0"):
        h.set_max_snapshot_age_ms("dev", 0)
    with assert_raises(contains="greater than 0"):
        h.set_max_ref_age_ms("dev", -1)
    with assert_raises(contains="cannot be empty"):
        h.create_tag("", s[0])
    # A table with no snapshot has nothing to branch from.
    var empty = fresh_catalog("refs_empty").create_table(
        "db", "t", Schema.parse(WRITE_SCHEMA)
    )
    var i = ManageSnapshots()
    i.create_branch("dev")
    refuses(empty.metadata, i, "no current snapshot")
    # Changes apply in order: a ref made earlier in the same update can be
    # changed later in it, and one dropped can be made again.
    var j = ManageSnapshots()
    j.create_tag("t1", s[0])
    j.replace_tag("t1", s[1])
    j.drop_tag("v1")
    j.create_tag("v1", s[2])
    var c_ok = prepare_ref_update(meta, j)
    assert_equal(_ref_of(c_ok.metadata, "t1").snapshot_id, s[1])
    assert_equal(_ref_of(c_ok.metadata, "v1").snapshot_id, s[2])
    # Nothing on disk moved through any of it.
    t.refresh()
    assert_equal(_ref_of(t.metadata, "v1").snapshot_id, s[0])


def test_manage_snapshots_moving_main() raises:
    """Pointing main elsewhere moves the current snapshot and logs it, as
    Java's metadata builder does; the other refs stay."""
    var t = build_written_table("refs_main", "unpartitioned", 2, 3)
    var s = _snapshot_ids(t)
    var log = len(t.metadata.snapshot_log)
    var m = ManageSnapshots()
    m.create_tag("head", s[2])
    m.replace_branch("main", s[0])
    _ = t.manage_snapshots(m)
    var back = Table.load_local(dirname(dirname(t.metadata_location)))
    assert_equal(back.metadata.current_snapshot_id, s[0])
    assert_equal(len(back.metadata.snapshot_log), log + 1)
    assert_equal(back.metadata.snapshot_log[log].snapshot_id, s[0])
    assert_equal(len(ids_of(back)), 6)
    var f = ManageSnapshots()
    f.fast_forward("main", "head")
    _ = back.manage_snapshots(f)
    assert_equal(back.metadata.current_snapshot_id, s[2])
    assert_equal(len(ids_of(back)), 18)


def test_manage_snapshots_concurrent() raises:
    """Two writers from the same start: the second reloads and applies its
    changes to the refs that won, and is refused where they clash."""
    var t = build_written_table("refs_race", "unpartitioned", 2, 2)
    var dir = dirname(dirname(t.metadata_location))
    var s = _snapshot_ids(t)
    var a = Table.load_local(dir)
    var b = Table.load_local(dir)
    var c = Table.load_local(dir)
    var ua = ManageSnapshots()
    ua.create_tag("x", s[0])
    _ = a.manage_snapshots(ua)
    var ub = ManageSnapshots()
    ub.create_tag("y", s[1])
    _ = b.manage_snapshots(ub)
    var back = Table.load_local(dir)
    assert_equal(_ref_of(back.metadata, "x").snapshot_id, s[0])
    assert_equal(_ref_of(back.metadata, "y").snapshot_id, s[1])
    var uc = ManageSnapshots()
    uc.create_tag("x", s[1])
    with assert_raises(contains="ref x already exists"):
        _ = c.manage_snapshots(uc)
    # One dropped meanwhile cannot be dropped again.
    var d = Table.load_local(dir)
    var e = Table.load_local(dir)
    var drop = ManageSnapshots()
    drop.drop_tag("y")
    _ = d.manage_snapshots(drop)
    with assert_raises(contains="tag does not exist: y"):
        _ = e.manage_snapshots(drop)


def test_ref_update_rest_body() raises:
    """Requirements: the table uuid, and every touched ref where it was
    (null for one that is new); updates: removals, then sets with their
    retention."""
    var t = build_written_table("refs_body", "unpartitioned", 2, 2)
    var s = _snapshot_ids(t)
    var setup = ManageSnapshots()
    setup.create_branch("dev", s[0])
    _ = t.manage_snapshots(setup)
    var m = ManageSnapshots()
    m.rename_branch("dev", "qa")
    m.create_tag("v1", s[1])
    m.set_max_ref_age_ms("v1", 1000)
    var c = prepare_ref_update(t.metadata, m)
    var body = ref_update_body(String("db.sub"), String("t"), t.metadata, c)
    var want = (
        String('{"identifier":{"namespace":["db","sub"],"name":"t"},')
        + '"requirements":[{"type":"assert-table-uuid","uuid":"'
        + t.metadata.table_uuid
        + '"},{"type":"assert-ref-snapshot-id","ref":"dev","snapshot-id":'
        + String(s[0])
        + '},{"type":"assert-ref-snapshot-id","ref":"qa","snapshot-id":null}'
        + ',{"type":"assert-ref-snapshot-id","ref":"v1","snapshot-id":null}'
        + '],"updates":[{"action":"remove-snapshot-ref","ref-name":"dev"},'
        + '{"action":"set-snapshot-ref","ref-name":"qa","type":"branch",'
        + '"snapshot-id":'
        + String(s[0])
        + '},{"action":"set-snapshot-ref","ref-name":"v1","type":"tag",'
        + '"snapshot-id":'
        + String(s[1])
        + ',"max-ref-age-ms":1000}]}'
    )
    assert_equal(body, want)
    # An append to a branch asserts and moves that branch, keeping its
    # retention, and leaves main out of it.
    var r = ManageSnapshots()
    r.set_min_snapshots_to_keep("dev", 2)
    _ = t.manage_snapshots(r)
    var files = write_data_files(
        t.io,
        t.metadata.location,
        [write_batch(t.metadata.schema(), 50, 2)],
        t.metadata.schema(),
        PartitionSpec.unpartitioned(),
        0,
        WriteOptions(),
    )
    var result = onto_branch(
        prepare_append(
            t.io,
            branch_state(t.metadata, "dev"),
            files^,
            Dict[String, String](),
        ),
        t.metadata,
        "dev",
    )
    var append = commit_append_body(
        String("db"), String("t"), t.metadata, result
    )
    assert_true(
        '{"type":"assert-ref-snapshot-id","ref":"dev","snapshot-id":'
        + String(s[0])
        + "}"
        in append,
        append,
    )
    assert_true(
        '{"action":"set-snapshot-ref","ref-name":"dev","type":"branch",'
        + '"snapshot-id":'
        + String(result.snapshot_id)
        + ',"min-snapshots-to-keep":2}'
        in append,
        append,
    )
    assert_false('"ref":"main"' in append, append)
    assert_false('"ref-name":"main"' in append, append)


def _branch_writes_on(t: Table, mode: String) raises:
    """On a 12-row table (ids 0..11, main): append to a new branch, delete
    and overwrite on it, dynamic partition overwrite on it; main never
    moves and reads what it read."""
    var t_ = t.copy()
    var main_head = t_.metadata.current_snapshot_id
    var log = len(t_.metadata.snapshot_log)
    var schema = t_.metadata.schema()
    var dir = dirname(dirname(t_.metadata_location))

    # The first write to a branch that does not exist creates it from main.
    var more = List[RecordBatch]()
    more.append(write_batch(schema, 100, 3))
    _ = t_.append(more, branch="dev")
    var back = Table.load_local(dir)
    assert_equal(back.metadata.current_snapshot_id, main_head)
    assert_equal(_ref_of(back.metadata, MAIN_BRANCH).snapshot_id, main_head)
    assert_equal(len(back.metadata.snapshot_log), log, "only main is logged")
    var dev = _ref_of(back.metadata, "dev")
    assert_true(dev.is_branch())
    var head = back.metadata.snapshot_by_id(dev.snapshot_id)
    assert_equal(head.parent_snapshot_id, main_head)
    assert_equal(len(ids_of(back)), 12)
    var want = _range_ids(0, 12)
    want.append(100)
    want.append(101)
    want.append(102)
    assert_equal(_ids_on(back, "dev"), want)
    assert_equal(head.summary_int("total-records", -1), 15)

    # A delete on the branch: found on, and removed from, its head only.
    var n = back.delete_where('["in","id",[1,101]]', mode, branch="dev")
    assert_equal(n, 2)
    back.refresh()
    assert_equal(back.metadata.current_snapshot_id, main_head)
    var after = _ids_on(back, "dev")
    assert_equal(len(after), 13)
    assert_false(1 in after)
    assert_false(101 in after)
    assert_equal(len(ids_of(back)), 12)
    var dev2 = _ref_of(back.metadata, "dev")
    assert_equal(
        back.metadata.snapshot_by_id(dev2.snapshot_id).parent_snapshot_id,
        dev.snapshot_id,
    )
    # A row only the branch has cannot be deleted from main.
    assert_equal(back.delete_where('["=","id",100]', mode), 0)

    # An overwrite on the branch.
    var ow = List[RecordBatch]()
    ow.append(write_batch(schema, 200, 2))
    _ = back.overwrite(ow, '["<","id",5]', branch="dev")
    back.refresh()
    var o = _ids_on(back, "dev")
    assert_equal(len(o), 13 - 4 + 2)
    assert_true(200 in o)
    assert_false(0 in o)
    assert_equal(len(ids_of(back)), 12)

    # Main moves on its own; the branch does not follow.
    var dev3 = _ref_of(back.metadata, "dev").snapshot_id
    var m2 = List[RecordBatch]()
    m2.append(write_batch(schema, 12, 6))
    _ = back.append(m2)
    back.refresh()
    assert_equal(len(ids_of(back)), 18)
    assert_equal(back.metadata.current_snapshot().parent_snapshot_id, main_head)
    assert_equal(_ref_of(back.metadata, "dev").snapshot_id, dev3)
    assert_false(12 in _ids_on(back, "dev"))


def test_write_to_branch() raises:
    """Append, delete in both modes and overwrite on a branch, v2 and v3."""
    for version in [2, 3]:
        for which in range(2):
            var mode = MODE_MERGE_ON_READ if which == 0 else MODE_COPY_ON_WRITE
            var t = build_written_table(
                "branch_write_" + String(version) + "_" + String(which),
                "unpartitioned",
                version,
                2,
            )
            _branch_writes_on(t, mode)


def test_write_to_branch_dynamic_overwrite_and_refusals() raises:
    """A dynamic partition overwrite on a branch replaces that branch's
    partitions only; a write to a tag is refused and writes nothing; an
    `AppendFiles` can target a branch; a branch keeps its retention."""
    var t = build_written_table("branch_dyn", "ident", 2, 2)
    var dir = dirname(dirname(t.metadata_location))
    var s = _snapshot_ids(t)
    var m = ManageSnapshots()
    m.create_branch("dev", s[0])
    m.set_min_snapshots_to_keep("dev", 4)
    m.create_tag("v1", s[0])
    _ = t.manage_snapshots(m)
    var schema = t.metadata.schema()
    # ids 100 (eu), 101 (us): on dev (ids 0..5, one file per region) the
    # eu and us partitions are replaced: ids 0 and 1 go.
    var batch = List[RecordBatch]()
    batch.append(write_batch(schema, 100, 2))
    _ = t.dynamic_partition_overwrite(batch, branch="dev")
    t.refresh()
    assert_equal(_ids_on(t, "dev"), [2, 3, 4, 100, 101])
    assert_equal(len(ids_of(t)), 12)
    assert_equal(_ref_of(t.metadata, "dev").min_snapshots_to_keep, 4)

    # Writing to a tag: refused before any file is written.
    var files_before = len(t.io.list(dir))
    var loc = t.metadata_location
    with assert_raises(contains="v1 is a tag, not a branch"):
        _ = t.append(batch, branch="v1")
    with assert_raises(contains="v1 is a tag, not a branch"):
        _ = t.delete_where('["=","id",3]', branch="v1")
    with assert_raises(contains="v1 is a tag, not a branch"):
        _ = t.overwrite(batch, branch="v1")
    with assert_raises(contains="v1 is a tag, not a branch"):
        _ = t.dynamic_partition_overwrite(batch, branch="v1")
    t.refresh()
    assert_equal(t.metadata_location, loc)
    assert_equal(len(t.io.list(dir)), files_before)
    assert_equal(_ref_of(t.metadata, "v1").snapshot_id, s[0])

    # AppendFiles.to_branch.
    var tx = t.new_append()
    tx.to_branch("dev")
    tx.add(write_batch(schema, 300, 1))
    _ = tx.commit()
    t.refresh()
    assert_true(300 in _ids_on(t, "dev"))
    assert_false(
        300 in _sorted_ids(t.scan().select([String("id")]).to_table(), 0)
    )


def test_write_to_branch_concurrent() raises:
    """Two writers append to one branch from the same start: the second
    reloads and commits on the first one's snapshot."""
    var t = build_written_table("branch_race", "unpartitioned", 2, 1)
    var dir = dirname(dirname(t.metadata_location))
    var a = Table.load_local(dir)
    var b = Table.load_local(dir)
    var schema = a.metadata.schema()
    var one = List[RecordBatch]()
    one.append(write_batch(schema, 100, 1))
    _ = a.append(one, branch="dev")
    var two = List[RecordBatch]()
    two.append(write_batch(schema, 200, 1))
    _ = b.append(two, branch="dev")
    var back = Table.load_local(dir)
    var ids = _ids_on(back, "dev")
    assert_true(100 in ids)
    assert_true(200 in ids)
    assert_equal(len(ids), 8)
    assert_equal(len(ids_of(back)), 6)


def test_expire_honours_branch_retention() raises:
    """`expire_snapshots` keeps what every ref reaches under its own
    settings, as Java's `RemoveSnapshots`: a branch's
    `min-snapshots-to-keep` beats the caller's, a tag keeps an otherwise
    expired snapshot and its files, and a ref past `max-ref-age-ms` goes."""
    var t = build_written_table("expire_branch", "unpartitioned", 2, 1)
    var schema = t.metadata.schema()
    # dev: four snapshots of its own on top of main's first.
    for k in range(4):
        var b = List[RecordBatch]()
        b.append(write_batch(schema, 100 + k, 1))
        _ = t.append(b, branch="dev")
    # main: three more, the first of them tagged.
    for k in range(3):
        var b = List[RecordBatch]()
        b.append(write_batch(schema, 6 + k * 6, 6))
        _ = t.append(b)
        if k == 0:
            var tag = ManageSnapshots()
            tag.create_tag("v1", t.metadata.current_snapshot_id)
            _ = t.manage_snapshots(tag)
    t.refresh()
    var tagged = _ref_of(t.metadata, "v1").snapshot_id
    var tagged_files = t.scan().use_snapshot(tagged).plan_files()
    var m = ManageSnapshots()
    m.set_min_snapshots_to_keep("dev", 3)
    _ = t.manage_snapshots(m)
    assert_equal(len(t.metadata.snapshots), 8)
    # keep_last 1, no age: main keeps its head, dev its last three, the tag
    # its snapshot; main's first (dev's root, beyond dev's three) and the
    # snapshot between the tag and main's head go.
    var done = t.expire_snapshots(-1, 1, False)
    assert_equal(len(done.expired), 3)
    t.refresh()
    assert_equal(len(t.metadata.snapshots), 5)
    var dev_ids = _ids_on(t, "dev")
    assert_equal(len(dev_ids), 10)
    assert_equal(_ids_on(t, "v1"), _range_ids(0, 12))
    for k in range(len(tagged_files)):
        assert_true(t.io.exists(tagged_files[k].data_file.file_path))
    assert_equal(len(ids_of(t)), 24)
    # The branch's own data files are all still there.
    var dev_files = t.scan().use_ref("dev").plan_files()
    for k in range(len(dev_files)):
        assert_true(t.io.exists(dev_files[k].data_file.file_path))

    # max-snapshot-age-ms on the branch, and max-ref-age-ms on the tag.
    var age = ManageSnapshots()
    age.set_min_snapshots_to_keep("dev", 1)
    age.set_max_snapshot_age_ms("dev", 3600000)
    age.set_max_ref_age_ms("v1", 1)
    _ = t.manage_snapshots(age)
    var p = ExpirePolicy(-1, 1)
    p.now_ms = t.metadata.last_updated_ms + 1000
    var gone = t.expire(p)
    assert_equal(gone.removed_refs, [String("v1")])
    t.refresh()
    assert_equal(t.metadata.ref_index("v1"), -1)
    assert_equal(len(_ids_on(t, "dev")), 10, "younger than an hour: kept")
    assert_equal(len(ids_of(t)), 24)
    # A branch past its max-ref-age-ms goes too; main never does.
    var old = ManageSnapshots()
    old.set_max_ref_age_ms("dev", 1)
    old.set_max_ref_age_ms("main", 1)
    _ = t.manage_snapshots(old)
    var q = ExpirePolicy(-1, 1)
    q.now_ms = t.metadata.last_updated_ms + 1000
    var dropped = t.expire(q)
    assert_equal(dropped.removed_refs, [String("dev")])
    t.refresh()
    assert_equal(len(t.metadata.snapshots), 1)
    assert_equal(len(ids_of(t)), 24)


def _sql_catalog_refs_on(backend: String) raises:
    var cat = fresh_sql_catalog("refs", backend)
    cat.create_namespace("db")
    var schema = Schema.parse(WRITE_SCHEMA)
    _ = cat.create_table("db", "t", schema)
    var first = List[RecordBatch]()
    first.append(write_batch(schema, 0, 6))
    _ = cat.append("db", "t", first)
    var t = cat.load_table("db", "t")
    var s0 = t.metadata.current_snapshot_id
    var m = ManageSnapshots()
    m.create_branch("dev")
    m.create_tag("v1", s0)
    m.set_max_ref_age_ms("v1", 5000)
    var after = cat.manage_snapshots("db", "t", m)
    assert_equal(_ref_of(after.metadata, "v1").max_ref_age_ms, 5000)
    var more = List[RecordBatch]()
    more.append(write_batch(schema, 100, 2))
    _ = cat.append("db", "t", more, branch="dev")
    _ = cat.delete_where("db", "t", '["=","id",0]', branch="dev")
    var ow = List[RecordBatch]()
    ow.append(write_batch(schema, 200, 1))
    _ = cat.overwrite("db", "t", ow, '["=","id",1]', branch="dev")
    var back = cat.load_table("db", "t")
    assert_equal(back.metadata.current_snapshot_id, s0)
    assert_equal(_ids_on(back, "dev"), [2, 3, 4, 5, 100, 101, 200])
    assert_equal(_ids_on(back, "main"), _range_ids(0, 6))
    assert_equal(_ids_on(back, "v1"), _range_ids(0, 6))
    with assert_raises(contains="v1 is a tag, not a branch"):
        _ = cat.append("db", "t", more, branch="v1")
    var again = ManageSnapshots()
    again.create_tag("v1", s0)
    with assert_raises(contains="ref v1 already exists"):
        _ = cat.manage_snapshots("db", "t", again)
    var ff = ManageSnapshots()
    ff.fast_forward("main", "dev")
    ff.drop_tag("v1")
    _ = cat.manage_snapshots("db", "t", ff)
    var last = cat.load_table("db", "t")
    assert_equal(last.metadata.ref_index("v1"), -1)
    assert_equal(_ids_on(last, "main"), [2, 3, 4, 5, 100, 101, 200])
    var loc = last.metadata_location
    _ = cat.manage_snapshots("db", "t", ManageSnapshots())
    assert_equal(cat.load_table("db", "t").metadata_location, loc)


def test_sql_catalog_refs() raises:
    for backend in sql_catalog_backends():
        _sql_catalog_refs_on(backend)


def test_rest_refs() raises:
    """Through the mock REST server, which checks every requirement and
    applies `set-snapshot-ref` and `remove-snapshot-ref` itself — once after
    a rigged 409, which reloads and re-applies — and refuses a stale
    request."""
    if getenv("ICEBERG_TEST_REST", "") == "":
        print("  (skipped: no ICEBERG_TEST_REST)")
        return
    var catalog = rest_write_catalog()
    var schema = Schema.parse(WRITE_SCHEMA)
    for which in range(2):
        var name = String("refs_a") if which == 0 else String(
            "conflict_once_refs"
        )
        _ = catalog.create_table(String("wr"), name, schema)
        var batches = List[RecordBatch]()
        batches.append(write_batch(schema, 0, 6))
        _ = catalog.append(String("wr"), name, batches)
        var t = catalog.load_table(String("wr"), name)
        var s0 = t.metadata.current_snapshot_id
        var m = ManageSnapshots()
        m.create_branch("dev")
        m.create_tag("v1", s0)
        m.set_min_snapshots_to_keep("dev", 2)
        var after = catalog.manage_snapshots(String("wr"), name, m)
        assert_equal(_ref_of(after.metadata, "dev").min_snapshots_to_keep, 2)
        # Writes to the branch: main stays, the branch keeps its retention.
        var more = List[RecordBatch]()
        more.append(write_batch(schema, 100, 2))
        _ = catalog.append(String("wr"), name, more, branch="dev")
        _ = catalog.delete_where(
            String("wr"), name, '["=","id",0]', branch="dev"
        )
        _ = catalog.overwrite(
            String("wr"), name, more, '["=","id",1]', branch="new"
        )
        var back = catalog.load_table(String("wr"), name)
        assert_equal(back.metadata.current_snapshot_id, s0)
        assert_equal(len(back.metadata.snapshot_log), 1)
        assert_equal(_ids_on(back, "main"), _range_ids(0, 6))
        assert_equal(_ids_on(back, "dev"), [1, 2, 3, 4, 5, 100, 101])
        assert_equal(_ids_on(back, "new"), [0, 2, 3, 4, 5, 100, 101])
        var dev = _ref_of(back.metadata, "dev")
        assert_equal(dev.min_snapshots_to_keep, 2)
        with assert_raises(contains="v1 is a tag, not a branch"):
            _ = catalog.append(String("wr"), name, more, branch="v1")
        var r = ManageSnapshots()
        r.rename_branch("new", "renamed")
        r.drop_tag("v1")
        r.fast_forward("main", "dev")
        var renamed = catalog.manage_snapshots(String("wr"), name, r)
        assert_equal(renamed.metadata.ref_index("new"), -1)
        assert_equal(renamed.metadata.ref_index("v1"), -1)
        var last = catalog.load_table(String("wr"), name)
        assert_equal(last.metadata.current_snapshot_id, dev.snapshot_id)
        assert_equal(_ids_on(last, "renamed"), [0, 2, 3, 4, 5, 100, 101])
        assert_equal(_ids_on(last, "main"), [1, 2, 3, 4, 5, 100, 101])

    # A stale request — a ref another writer made meanwhile — is a 409.
    var stale = catalog.load_table(String("wr"), String("refs_a"))
    var u = ManageSnapshots()
    u.create_tag("t1", stale.metadata.current_snapshot_id)
    _ = catalog.manage_snapshots(String("wr"), String("refs_a"), u)
    var c = prepare_ref_update(stale.metadata, u)
    var resp = catalog._commit(
        String("wr"),
        String("refs_a"),
        ref_update_body(String("wr"), String("refs_a"), stale.metadata, c),
        uuid4(),
        String("stale ref update"),
    )
    assert_equal(resp.status, 409)
    # ... and through the catalog it re-validates against the winner.
    with assert_raises(contains="ref t1 already exists"):
        _ = catalog.manage_snapshots(String("wr"), String("refs_a"), u)


def test_glue_refs() raises:
    """Through the Glue mock, which checks every signature and `VersionId`:
    branch and tag management, and every write to a branch, with `main` and
    the tag left where they were; a write to a tag is refused and commits
    nothing."""
    if getenv("ICEBERG_TEST_GLUE", "") == "":
        print("  (skipped: no ICEBERG_TEST_GLUE)")
        return
    var cat = iso_glue_catalog()
    var ns = iso_unique("refs_")
    cat.create_namespace(ns)
    var schema = Schema.parse(WRITE_SCHEMA)
    # Partitioned by region, for the dynamic partition overwrite.
    var spec = PartitionSpec(
        0,
        [
            PartitionField.single(
                2, 1000, String("region"), parse_transform("identity")
            )
        ],
    )
    _ = cat.create_table(ns, "t", schema, spec)
    var first = List[RecordBatch]()
    first.append(write_batch(schema, 0, 6))
    _ = cat.append(ns, "t", first)
    var s0 = cat.load_table(ns, "t").metadata.current_snapshot_id

    var m = ManageSnapshots()
    m.create_branch("dev")
    m.create_tag("v1", s0)
    m.set_min_snapshots_to_keep("dev", 2)
    m.set_max_ref_age_ms("v1", 5000)
    var after = cat.manage_snapshots(ns, "t", m)
    assert_equal(_ref_of(after.metadata, "dev").snapshot_id, s0)
    assert_equal(_ref_of(after.metadata, "v1").max_ref_age_ms, 5000)
    var g = cat.get_glue_table(ns, "t")
    assert_equal(g.metadata_location(), after.metadata_location)

    # Every write, to a branch: dev exists, new and dyn do not yet.
    var more = List[RecordBatch]()
    more.append(write_batch(schema, 100, 2))
    _ = cat.append(ns, "t", more, branch="dev")
    _ = cat.delete_where(ns, "t", '["=","id",0]', branch="dev")
    _ = cat.update(ns, "t", '["=","id",2]', '{"amount":1.0}', branch="dev")
    _ = cat.merge(
        ns, "t", um_source(schema, [3, 300], "eu"), [String("id")], branch="dev"
    )
    var ow = List[RecordBatch]()
    ow.append(write_batch(schema, 200, 1))
    _ = cat.overwrite(ns, "t", ow, '["=","id",1]', branch="new")
    var dyn = List[RecordBatch]()
    dyn.append(write_batch(schema, 500, 2))
    _ = cat.dynamic_partition_overwrite(ns, "t", dyn, branch="dyn")
    var back = cat.load_table(ns, "t")
    assert_equal(back.metadata.current_snapshot_id, s0)
    assert_equal(len(back.metadata.snapshot_log), 1, "only main is logged")
    assert_equal(_ids_on(back, "main"), _range_ids(0, 6))
    assert_equal(_ids_on(back, "v1"), _range_ids(0, 6))
    assert_equal(_ids_on(back, "dev"), [1, 2, 3, 4, 5, 100, 101, 300])
    assert_equal(_ids_on(back, "new"), [0, 2, 3, 4, 5, 200])
    # 500 is eu and 501 us: those two partitions (ids 0, 1, 5) are replaced.
    assert_equal(_ids_on(back, "dyn"), [2, 3, 4, 500, 501])
    var dev = _ref_of(back.metadata, "dev")
    assert_equal(dev.min_snapshots_to_keep, 2, "retention kept")
    assert_equal(
        back.metadata.snapshot_by_id(
            _ref_of(back.metadata, "new").snapshot_id
        ).parent_snapshot_id,
        s0,
    )

    # A tag is no target: refused, and nothing is committed.
    var loc = back.metadata_location
    with assert_raises(contains="v1 is a tag, not a branch"):
        _ = cat.append(ns, "t", more, branch="v1")
    with assert_raises(contains="v1 is a tag, not a branch"):
        _ = cat.delete_where(ns, "t", '["=","id",3]', branch="v1")
    with assert_raises(contains="v1 is a tag, not a branch"):
        _ = cat.overwrite(ns, "t", more, branch="v1")
    with assert_raises(contains="v1 is a tag, not a branch"):
        _ = cat.update(ns, "t", '["=","id",2]', '{"amount":1.0}', branch="v1")
    with assert_raises(contains="v1 is a tag, not a branch"):
        _ = cat.merge(
            ns, "t", um_source(schema, [3], "eu"), [String("id")], branch="v1"
        )
    with assert_raises(contains="v1 is a tag, not a branch"):
        _ = cat.dynamic_partition_overwrite(ns, "t", dyn, branch="v1")
    assert_equal(cat.get_glue_table(ns, "t").metadata_location(), loc)
    var again = ManageSnapshots()
    again.create_tag("v1", s0)
    with assert_raises(contains="ref v1 already exists"):
        _ = cat.manage_snapshots(ns, "t", again)

    # Rename, drop, fast-forward main; then replace and drop a branch.
    var r = ManageSnapshots()
    r.rename_branch("new", "renamed")
    r.drop_tag("v1")
    r.fast_forward("main", "dev")
    _ = cat.manage_snapshots(ns, "t", r)
    var last = cat.load_table(ns, "t")
    assert_equal(last.metadata.ref_index("new"), -1)
    assert_equal(last.metadata.ref_index("v1"), -1)
    assert_equal(last.metadata.current_snapshot_id, dev.snapshot_id)
    assert_equal(_ids_on(last, "main"), [1, 2, 3, 4, 5, 100, 101, 300])
    assert_equal(_ids_on(last, "renamed"), [0, 2, 3, 4, 5, 200])
    var rp = ManageSnapshots()
    rp.replace_branch("renamed", s0)
    rp.drop_branch("dyn")
    _ = cat.manage_snapshots(ns, "t", rp)
    last = cat.load_table(ns, "t")
    assert_equal(_ids_on(last, "renamed"), _range_ids(0, 6))
    assert_equal(last.metadata.ref_index("dyn"), -1)

    # No change commits nothing: the Glue version stays.
    var version = cat.get_glue_table(ns, "t").version_id
    _ = cat.manage_snapshots(ns, "t", ManageSnapshots())
    var same = cat.get_glue_table(ns, "t")
    assert_equal(same.version_id, version)
    assert_equal(same.metadata_location(), last.metadata_location)


def test_glue_refs_conflict_is_retried() raises:
    """`conflict_once`: another writer moves the Glue version just before the
    first `UpdateTable`. A ref change, and a write to a branch, reload and
    land exactly once. Each table is made under another name and renamed
    onto the rigged one, so the rigged update is the one under test."""
    if getenv("ICEBERG_TEST_GLUE", "") == "":
        print("  (skipped: no ICEBERG_TEST_GLUE)")
        return
    var cat = iso_glue_catalog()
    var ns = iso_unique("refscf_")
    cat.create_namespace(ns)
    var schema = Schema.parse(WRITE_SCHEMA)
    for which in range(2):
        var src = String("src_") + String(which)
        var rigged = String("conflict_once_refs") if which == 0 else String(
            "conflict_once_branch"
        )
        _ = cat.create_table(ns, src, schema)
        var rows = List[RecordBatch]()
        rows.append(write_batch(schema, 0, 4))
        _ = cat.append(ns, src, rows)
        _ = cat.rename_table(ns, src, ns, rigged)
        var before = cat.load_table(ns, rigged)
        var s0 = before.metadata.current_snapshot_id
        var n_snapshots = len(before.metadata.snapshots)
        if which == 0:
            var m = ManageSnapshots()
            m.create_tag("t1", s0)
            m.create_branch("dev")
            _ = cat.manage_snapshots(ns, rigged, m)
        else:
            var more = List[RecordBatch]()
            more.append(write_batch(schema, 100, 2))
            _ = cat.append(ns, rigged, more, branch="dev")
        var back = cat.load_table(ns, rigged)
        assert_equal(
            cat.get_glue_table(ns, rigged).metadata_location(),
            back.metadata_location,
        )
        assert_equal(back.metadata.current_snapshot_id, s0)
        assert_equal(_ids_on(back, "main"), _range_ids(0, 4))
        if which == 0:
            assert_equal(_ref_of(back.metadata, "t1").snapshot_id, s0)
            assert_equal(_ref_of(back.metadata, "dev").snapshot_id, s0)
            assert_equal(len(back.metadata.snapshots), n_snapshots)
        else:
            assert_equal(_ids_on(back, "dev"), [0, 1, 2, 3, 100, 101])
            assert_equal(len(back.metadata.snapshots), n_snapshots + 1)


# ── isolation levels: two writers (`iceberg.isolation`, #119) ──────────────
#
# Every case has the same shape. Writer A loads the table and plans a change on
# it (a delete, an overwrite or a dynamic partition overwrite), writing its
# files. Writer B then commits something. A commits last, through the catalog's
# own retry loop: its first attempt loses the race (or, through a catalog that
# loads fresh, sees the new head at once), the commits in between are checked,
# and A either lands on B's head with the files it planned or is refused with a
# validation failure that names B's snapshot.
#
# Each expected outcome here is derived from the Java rules by reading them
# (`test_isolation_matches_java`, at the end of the file, checks the same rules
# against outcomes recorded from Java itself), and every test says
# which method it follows: `MergingSnapshotProducer.validateAddedDataFiles`,
# `validateDataFilesExist`, `validateNoNewDeletesForDataFiles`,
# `validateDeletedDataFiles`, `validateNoNewDeleteFiles`, `validateAddedDVs`
# and `failMissingDeletePaths`, as `BaseOverwriteFiles`, `BaseRowDelta` and
# `BaseReplacePartitions` call them, with the validations Spark's `SparkWrite`
# (`CopyOnWriteOperation`, `OverwriteByFilter`, `DynamicOverwrite`) and
# `SparkPositionDeltaWrite` turn on for each isolation level. PyIceberg 0.11.1
# has counterparts of `validateAddedDataFiles` and `validateDeletedDataFiles`
# (`pyiceberg.table.update.validate`), but no operation calls them, so there is no cross-engine check to run either.
#
# The table: `id`, `region`, two appends of ids 0..9 and 10..19 with regions
# cycling eu, us, apac, latam, emea; partitioned by `identity(region)` or not.
# A's delete filter is `region = 'eu' and id < 3`, which matches row 0 only, in
# the first append's eu file (partitioned) or the first append's file
# (unpartitioned): a partial delete of one data file, whichever the layout.
#
# Catalogs: the filesystem one always, the REST and Glue mocks when
# `tests/run_tests.sh` started them, and sqlite-backed SQL.

from iceberg.catalog.glue import GlueCatalog
from iceberg.delete import (
    plan_delete_where,
    plan_dynamic_partition_overwrite,
    plan_overwrite,
)
from iceberg.isolation import (
    ISOLATION_SERIALIZABLE,
    ISOLATION_SNAPSHOT,
    PROP_DELETE_ISOLATION,
    PROP_MERGE_ISOLATION,
    PROP_UPDATE_ISOLATION,
    PlannedChange,
    delete_isolation_level,
    is_validation_failure,
    merge_isolation_level,
    parse_isolation_level,
    update_isolation_level,
)


comptime ISO_ROOT = String("build/isolation-tests")

comptime ISO_SCHEMA = String(
    '{"schema-id":0,"type":"struct","fields":['
    '{"id":1,"name":"id","required":true,"type":"long"},'
    '{"id":2,"name":"region","required":true,"type":"string"}]}'
)

comptime ISO_A_DELETE = String('["and",["=","region","eu"],["<","id",3]]')
"""Writer A's delete: row 0 only."""
comptime ISO_A_OVERWRITE = String('["=","region","eu"]')
"""Writer A's overwrite filter: every eu row."""

comptime ISO_FS = String("fs")
comptime ISO_REST = String("rest")
comptime ISO_SQL = String("sql")
comptime ISO_GLUE = String("glue")

# What writer B does in between.
comptime ISO_B_APPEND_MATCH = String("append eu rows 1,2")
"""Rows A's filter can match: same partition, bounds inside the filter."""
comptime ISO_B_APPEND_OTHER = String("append us rows 1,2")
"""Another partition; unpartitioned, a file whose `region` bounds are us."""
comptime ISO_B_APPEND_OUT_OF_BOUNDS = String("append eu rows 100,101")
"""Same partition, but `id` bounds the filter rules out."""
comptime ISO_B_MOR_SAME_FILE = String("merge-on-read delete of row 5")
"""A delete file (v2) or deletion vector (v3) for A's target file."""
comptime ISO_B_COW_SAME_FILE = String("copy-on-write delete of row 5")
"""A rewrite of A's target file: an `overwrite` snapshot that removes it."""
comptime ISO_B_DROP_FILE = String("delete of A's whole target file")
"""A `delete` snapshot that removes A's target file whole."""
comptime ISO_B_MOR_ELSEWHERE = String("merge-on-read delete of row 11")
"""A delete for a file of the second append, in region us."""
comptime ISO_B_APPEND_ANY = String("append rows 300,301")
"""Plain rows for the append-only case."""

comptime ISO_FAIL = True
comptime ISO_PASS = False


# ── rows ────────────────────────────────────────────────────────────────────
def iso_region_of(i: Int) raises -> String:
    var names = String("eu,us,apac,latam,emea").split(",")
    return String(names[i % 5])


def iso_seed_rows(start: Int, n: Int) raises -> RecordBatch:
    var schema = Schema.parse(ISO_SCHEMA)
    var ids = ColumnBuilder.of(schema, 1)
    var region = ColumnBuilder.of(schema, 2)
    for k in range(n):
        ids.add(Datum.long_(Int64(start + k)))
        region.add(Datum.string_(iso_region_of(start + k)))
    return batch_of([ids^, region^])


def iso_region_rows(region: String, ids: List[Int]) raises -> RecordBatch:
    var schema = Schema.parse(ISO_SCHEMA)
    var id_col = ColumnBuilder.of(schema, 1)
    var region_col = ColumnBuilder.of(schema, 2)
    for k in range(len(ids)):
        id_col.add(Datum.long_(Int64(ids[k])))
        region_col.add(Datum.string_(region))
    return batch_of([id_col^, region_col^])


def iso_one(var batch: RecordBatch) -> List[RecordBatch]:
    var out = List[RecordBatch]()
    out.append(batch^)
    return out^


def iso_ids_of(table: Table) raises -> List[Int]:
    """The table's ids."""
    var rows = table.scan().select([String("id")]).to_table()
    var out = List[Int]()
    for r in range(rows.num_rows()):
        out.append(Int(rows.value(r, 0).i))
    return out^


def iso_eu_ids(table: Table) raises -> List[Int]:
    """The ids of the table's eu rows."""
    var rows = (
        table.scan().filter(ISO_A_OVERWRITE).select([String("id")]).to_table()
    )
    var out = List[Int]()
    for r in range(rows.num_rows()):
        out.append(Int(rows.value(r, 0).i))
    return out^


def iso_has_id(ids: List[Int], id: Int) -> Bool:
    for k in range(len(ids)):
        if ids[k] == id:
            return True
    return False


# ── the catalogs ────────────────────────────────────────────────────────────
def iso_unique(prefix: String) -> String:
    """A fresh lower-case name: the REST and Glue mocks keep their tables for
    the whole run."""
    var u = uuid4()
    var out = prefix
    var b = u.as_bytes()
    for k in range(8):
        out += chr(Int(b[k]))
    return out^


def iso_catalogs() -> List[String]:
    """The catalogs to run a case through this time."""
    var out: List[String] = [ISO_FS, ISO_SQL]
    if getenv("ICEBERG_TEST_REST", "") != "":
        out.append(ISO_REST)
    if getenv("ICEBERG_TEST_GLUE", "") != "":
        out.append(ISO_GLUE)
    return out^


def iso_rest_catalog() raises -> RestCatalog:
    var config = RestCatalogConfig(getenv("ICEBERG_TEST_REST", ""))
    config.with_token(getenv("ICEBERG_TEST_REST_TOKEN", "test-token"))
    var catalog = RestCatalog(config^, FileIO.local())
    catalog.connect()
    return catalog^


def iso_glue_catalog() raises -> GlueCatalog:
    var warehouse = getenv("ICEBERG_TEST_GLUE_WAREHOUSE", "")
    if warehouse == "":
        warehouse = "build/glue-warehouse"
    makedirs(warehouse, exist_ok=True)
    var props = Dict[String, String]()
    props["glue.endpoint"] = getenv("ICEBERG_TEST_GLUE", "")
    props["glue.region"] = "us-east-1"
    props["glue.access-key-id"] = "AKIDICEBERGTEST"
    props["glue.secret-access-key"] = "iceberg-test-secret"
    props["warehouse"] = warehouse
    return GlueCatalog.from_properties("glue", props)


def iso_clean(root: String) raises:
    var io = FileIO.local()
    try:
        var existing = io.list(root)
        for k in range(len(existing)):
            io.delete(existing[k])
    except:
        pass
    makedirs(root, exist_ok=True)


struct IsoWriters(Movable):
    """One table in one catalog, and the operations both writers use."""

    var kind: String
    var name: String
    var ns: String
    var root: String

    def __init__(out self, kind: String, name: String):
        self.kind = kind
        self.name = iso_unique(name + "_") if kind == ISO_REST else String(name)
        self.ns = String("db")
        if kind == ISO_REST:
            self.ns = String("wr")
        elif kind == ISO_GLUE:
            self.ns = iso_unique("iso_")
        self.root = ISO_ROOT + "/" + kind + "-" + name

    def _sql(self) raises -> SqlCatalog:
        return SqlCatalog.local(
            "default",
            "sqlite:///" + self.root + "/catalog.db",
            self.root + "/warehouse",
        )

    def create(
        self,
        partitioned: Bool,
        format_version: Int,
        var props: Dict[String, String],
    ) raises:
        var schema = Schema.parse(ISO_SCHEMA)
        var spec = PartitionSpec.unpartitioned()
        if partitioned:
            spec = PartitionSpec(
                0,
                [
                    PartitionField.single(
                        2, 1000, String("region"), parse_transform("identity")
                    )
                ],
            )
        if self.kind == ISO_FS:
            iso_clean(self.root)
            _ = FilesystemCatalog.local(self.root).create_table(
                self.ns, self.name, schema, spec, props^, format_version
            )
        elif self.kind == ISO_REST:
            var r = iso_rest_catalog()
            _ = r.create_table(
                self.ns, self.name, schema, spec, props^, format_version
            )
        elif self.kind == ISO_SQL:
            iso_clean(self.root)
            var c = self._sql()
            c.create_namespace(self.ns)
            _ = c.create_table(
                self.ns, self.name, schema, spec, props^, format_version
            )
        else:
            var g = iso_glue_catalog()
            g.create_namespace(self.ns)
            _ = g.create_table(
                self.ns, self.name, schema, spec, props^, format_version
            )

    def load(self) raises -> Table:
        if self.kind == ISO_FS:
            return FilesystemCatalog.local(self.root).load_table(
                self.ns, self.name
            )
        if self.kind == ISO_REST:
            return iso_rest_catalog().load_table(self.ns, self.name)
        if self.kind == ISO_SQL:
            return self._sql().load_table(self.ns, self.name)
        return iso_glue_catalog().load_table(self.ns, self.name)

    def append(self, var batch: RecordBatch) raises:
        var batches = iso_one(batch^)
        if self.kind == ISO_FS:
            var t = self.load()
            _ = t.append(batches)
        elif self.kind == ISO_REST:
            _ = iso_rest_catalog().append(self.ns, self.name, batches)
        elif self.kind == ISO_SQL:
            var c = self._sql()
            _ = c.append(self.ns, self.name, batches)
        else:
            var g = iso_glue_catalog()
            _ = g.append(self.ns, self.name, batches)

    def delete(self, filter_dsl: String, mode: String) raises:
        if self.kind == ISO_FS:
            var t = self.load()
            _ = t.delete_where(filter_dsl, mode)
        elif self.kind == ISO_REST:
            _ = iso_rest_catalog().delete_where(
                self.ns, self.name, filter_dsl, mode
            )
        elif self.kind == ISO_SQL:
            var c = self._sql()
            _ = c.delete_where(self.ns, self.name, filter_dsl, mode)
        else:
            var g = iso_glue_catalog()
            _ = g.delete_where(self.ns, self.name, filter_dsl, mode)

    def commit(self, mut stale: Table, planned: PlannedChange) raises:
        """Writer A's commit, through the catalog's own retry loop. A
        filesystem table commits from its stale state and loses the race
        first; the others load the head themselves."""
        if self.kind == ISO_FS:
            stale.commit_planned(planned)
        elif self.kind == ISO_REST:
            _ = iso_rest_catalog().commit_planned(self.ns, self.name, planned)
        elif self.kind == ISO_SQL:
            var c = self._sql()
            _ = c.commit_planned(self.ns, self.name, planned)
        else:
            var g = iso_glue_catalog()
            _ = g.commit_planned(self.ns, self.name, planned)


# ── one case ────────────────────────────────────────────────────────────────
def iso_setup(
    kind: String,
    name: String,
    format_version: Int,
    partitioned: Bool,
    var props: Dict[String, String] = Dict[String, String](),
) raises -> IsoWriters:
    var w = IsoWriters(kind, name)
    w.create(partitioned, format_version, props^)
    w.append(iso_seed_rows(0, 10))
    w.append(iso_seed_rows(10, 10))
    return w^


def iso_act(w: IsoWriters, action: String, partitioned: Bool) raises:
    """Writer B."""
    if action == ISO_B_APPEND_MATCH:
        w.append(iso_region_rows("eu", [1, 2]))
    elif action == ISO_B_APPEND_OTHER:
        w.append(iso_region_rows("us", [1, 2]))
    elif action == ISO_B_APPEND_OUT_OF_BOUNDS:
        w.append(iso_region_rows("eu", [100, 101]))
    elif action == ISO_B_APPEND_ANY:
        w.append(iso_region_rows("emea", [300, 301]))
    elif action == ISO_B_MOR_SAME_FILE:
        w.delete('["=","id",5]', MODE_MERGE_ON_READ)
    elif action == ISO_B_COW_SAME_FILE:
        w.delete('["=","id",5]', MODE_COPY_ON_WRITE)
    elif action == ISO_B_DROP_FILE:
        if partitioned:
            w.delete(
                '["and",["=","region","eu"],["<","id",9]]', MODE_COPY_ON_WRITE
            )
        else:
            w.delete('["<","id",10]', MODE_COPY_ON_WRITE)
    elif action == ISO_B_MOR_ELSEWHERE:
        w.delete('["=","id",11]', MODE_MERGE_ON_READ)
    else:
        raise Error("unknown action " + action)


def iso_action_code(action: String) -> String:
    """A short, file-name-safe tag for B's action."""
    var all: List[String] = [
        ISO_B_APPEND_MATCH,
        ISO_B_APPEND_OTHER,
        ISO_B_APPEND_OUT_OF_BOUNDS,
        ISO_B_MOR_SAME_FILE,
        ISO_B_COW_SAME_FILE,
        ISO_B_DROP_FILE,
        ISO_B_MOR_ELSEWHERE,
        ISO_B_APPEND_ANY,
    ]
    for k in range(len(all)):
        if all[k] == action:
            return "b" + String(k)
    return String("bx")


def iso_describe(
    kind: String,
    format_version: Int,
    partitioned: Bool,
    what: String,
    level: String,
    action: String,
) -> String:
    return (
        kind
        + " v"
        + String(format_version)
        + (" partitioned " if partitioned else " unpartitioned ")
        + what
        + " at '"
        + level
        + "' after B's "
        + action
    )


def iso_expect(
    w: IsoWriters,
    mut a: Table,
    planned: PlannedChange,
    b_head: Int64,
    should_fail: Bool,
    label: String,
) raises -> Table:
    """Commit A and check it was refused, or landed on B's head."""
    var failed = False
    var msg = String("")
    try:
        w.commit(a, planned)
    except e:
        if not is_validation_failure(e):
            raise Error(label + ": not a validation failure: " + String(e))
        failed = True
        msg = String(e)
    assert_equal(failed, should_fail, label + " " + msg)
    var after = w.load()
    if failed:
        # Named: B's snapshot, and a file.
        assert_true(String(b_head) in msg, label + ": " + msg)
        assert_true(".parquet" in msg or ".puffin" in msg, label + ": " + msg)
        assert_equal(
            after.metadata.current_snapshot_id, b_head, label + ": unchanged"
        )
    else:
        # The same planned files, re-applied on top of B.
        var head = after.metadata.current_snapshot()
        assert_true(head.has_parent, label)
        assert_equal(head.parent_snapshot_id, b_head, label + ": on B's head")
    return after^


def iso_delete_case(
    kind: String,
    format_version: Int,
    partitioned: Bool,
    mode: String,
    level: String,
    action: String,
    should_fail: Bool,
) raises:
    """A plans `DELETE WHERE region = 'eu' and id < 3`, B does `action`."""
    var name = (
        "d"
        + String(format_version)
        + ("p" if partitioned else "u")
        + ("m" if mode == MODE_MERGE_ON_READ else "c")
        + String(level[byte=0])
        + "_"
        + iso_action_code(action)
    )
    var w = iso_setup(kind, name, format_version, partitioned)
    var a = w.load()
    var planned = plan_delete_where(a.io, a.metadata, ISO_A_DELETE, mode, level)
    iso_act(w, action, partitioned)
    var b_head = w.load().metadata.current_snapshot_id
    var label = iso_describe(
        kind, format_version, partitioned, "delete " + mode, level, action
    )
    var after = iso_expect(w, a, planned, b_head, should_fail, label)
    if not should_fail:
        var ids = iso_ids_of(after)
        assert_false(iso_has_id(ids, 0), label + ": row 0 deleted")
        if action == ISO_B_APPEND_MATCH:
            # Planned before B's rows were there, so they are kept.
            var eu = iso_eu_ids(after)
            assert_true(
                iso_has_id(eu, 1) and iso_has_id(eu, 2), label + ": B's rows"
            )


def iso_every_delete(
    level: String, action: String, cow: Bool, mor_v2: Bool, mor_v3: Bool
) raises:
    """`delete_case` on every catalog, v2 and v3, both layouts, both modes,
    with the outcome for each mode and version."""
    for kind in iso_catalogs():
        for v in [2, 3]:
            for part in [True, False]:
                iso_delete_case(
                    kind, v, part, MODE_COPY_ON_WRITE, level, action, cow
                )
                iso_delete_case(
                    kind,
                    v,
                    part,
                    MODE_MERGE_ON_READ,
                    level,
                    action,
                    mor_v2 if v == 2 else mor_v3,
                )


# ── delete: serializable ────────────────────────────────────────────────────
def test_serializable_delete_refuses_an_append_that_can_match() raises:
    """Spark's `CopyOnWriteOperation.commitWithSerializableIsolation` calls
    `validateNoConflictingData` and `SparkPositionDeltaWrite` (at
    SERIALIZABLE) `validateNoConflictingDataFiles`; both run
    `MergingSnapshotProducer.validateAddedDataFiles` with the scan's filter.
    An `append` adding eu rows with ids 1 and 2 can match `region = 'eu' and
    id < 3`, so the delete is refused, in every mode, version and layout."""
    iso_every_delete(
        ISOLATION_SERIALIZABLE, ISO_B_APPEND_MATCH, ISO_FAIL, ISO_FAIL, ISO_FAIL
    )


def test_serializable_delete_passes_an_append_elsewhere() raises:
    """`validateAddedDataFiles` filters the added files with the conflict
    filter (`ManifestGroup.filterData`: partition projection, then column
    bounds). An append to region us is ruled out by its partition, or, with
    no partitions, by its `region` bounds; the delete lands on top of it."""
    iso_every_delete(
        ISOLATION_SERIALIZABLE, ISO_B_APPEND_OTHER, ISO_PASS, ISO_PASS, ISO_PASS
    )


def test_serializable_delete_passes_an_append_out_of_bounds() raises:
    """The same filter, ruling out an eu file by its `id` bounds (100..101
    against `id < 3`): the inclusive metrics evaluator decides, as in
    `ManifestGroup.filterData`."""
    iso_every_delete(
        ISOLATION_SERIALIZABLE,
        ISO_B_APPEND_OUT_OF_BOUNDS,
        ISO_PASS,
        ISO_PASS,
        ISO_PASS,
    )


# ── delete: snapshot ────────────────────────────────────────────────────────
def test_snapshot_delete_passes_an_append_that_can_match() raises:
    """At SNAPSHOT neither Spark write turns on `validateNoConflictingData`,
    so the matching append of the serializable case is not a conflict."""
    iso_every_delete(
        ISOLATION_SNAPSHOT, ISO_B_APPEND_MATCH, ISO_PASS, ISO_PASS, ISO_PASS
    )


# ── delete: either level, the files the delete touches ──────────────────────
def test_delete_refuses_new_deletes_on_its_target_file() raises:
    """B writes a delete for row 5 of A's target file.

    Copy-on-write: `BaseOverwriteFiles.validate` with
    `validateNoConflictingDeletes` set calls `validateNoNewDeletesForDataFiles`
    for the files it deletes — refused at both levels, v2 and v3.

    Merge-on-read v3: `BaseRowDelta.validate` always calls `validateAddedDVs`,
    and B added a deletion vector for the data file A writes one for —
    refused. Merge-on-read v2: a DELETE does not set
    `validateNoConflictingDeleteFiles` (Spark does for UPDATE and MERGE only),
    so two position delete files for one data file are not a conflict: both
    apply, and the delete lands."""
    for level in [ISOLATION_SERIALIZABLE, ISOLATION_SNAPSHOT]:
        iso_every_delete(
            level, ISO_B_MOR_SAME_FILE, ISO_FAIL, ISO_PASS, ISO_FAIL
        )


def test_delete_refuses_a_rewrite_of_its_target_file() raises:
    """B's copy-on-write delete rewrites A's target file: an `overwrite`
    snapshot that removes it.

    Copy-on-write: A removes the same file, which is no longer there —
    `failMissingDeletePaths` (here found while walking the snapshots, so the
    error names B's). Merge-on-read: `validateDataFilesExist` with
    `skipDeletes` (a DELETE does not `validateDeletedFiles`) still matches
    `overwrite` snapshots, and the file A writes deletes against is gone —
    refused at both levels."""
    for level in [ISOLATION_SERIALIZABLE, ISOLATION_SNAPSHOT]:
        iso_every_delete(
            level, ISO_B_COW_SAME_FILE, ISO_FAIL, ISO_FAIL, ISO_FAIL
        )


def test_delete_and_a_concurrent_whole_file_delete() raises:
    """B removes A's target file whole, in a `delete` snapshot.

    Copy-on-write: A removes it too, and it is gone — `failMissingDeletePaths`,
    refused. Merge-on-read: `validateDataFilesExist` skips `delete` snapshots
    for a DELETE (`VALIDATE_DATA_FILES_EXIST_SKIP_DELETE_OPERATIONS`): a
    delete against a file that is gone deletes nothing, so it lands."""
    for level in [ISOLATION_SERIALIZABLE, ISOLATION_SNAPSHOT]:
        iso_every_delete(level, ISO_B_DROP_FILE, ISO_FAIL, ISO_PASS, ISO_PASS)


def test_delete_passes_deletes_on_other_files() raises:
    """B deletes row 11, in a file of the second append. None of A's
    validations covers it: `validateNoNewDeletesForDataFiles` asks only
    whether a new delete applies to a file A removes (a position delete file
    whose `file_path` bounds exclude it does not), and `validateAddedDVs`
    only about A's own data files."""
    for level in [ISOLATION_SERIALIZABLE, ISOLATION_SNAPSHOT]:
        iso_every_delete(
            level, ISO_B_MOR_ELSEWHERE, ISO_PASS, ISO_PASS, ISO_PASS
        )


# ── overwrite ───────────────────────────────────────────────────────────────
def iso_overwrite_case(
    kind: String,
    format_version: Int,
    partitioned: Bool,
    level: String,
    action: String,
    should_fail: Bool,
    dynamic: Bool = False,
) raises:
    var name = (
        ("y" if dynamic else "o")
        + String(format_version)
        + ("p" if partitioned else "u")
        + (String(level[byte=0]) if level != "" else String("n"))
        + "_"
        + iso_action_code(action)
    )
    var w = iso_setup(kind, name, format_version, partitioned)
    var a = w.load()
    var fresh = iso_one(iso_region_rows("eu", [200, 201]))
    var planned: PlannedChange
    if dynamic:
        planned = plan_dynamic_partition_overwrite(
            a.io, a.metadata, fresh, level
        )
    else:
        planned = plan_overwrite(
            a.io, a.metadata, fresh, ISO_A_OVERWRITE, level
        )
    iso_act(w, action, partitioned)
    var b_head = w.load().metadata.current_snapshot_id
    var label = iso_describe(
        kind,
        format_version,
        partitioned,
        "dynamic overwrite" if dynamic else "overwrite",
        level,
        action,
    )
    var after = iso_expect(w, a, planned, b_head, should_fail, label)
    if not should_fail:
        var ids = iso_ids_of(after)
        assert_true(iso_has_id(ids, 200) and iso_has_id(ids, 201), label)
        assert_false(iso_has_id(ids, 0), label + ": the old eu rows are gone")


def iso_every_overwrite(
    level: String,
    action: String,
    partitioned_outcome: Bool,
    unpartitioned_outcome: Bool,
) raises:
    for kind in iso_catalogs():
        for v in [2, 3]:
            iso_overwrite_case(
                kind, v, True, level, action, partitioned_outcome
            )
            iso_overwrite_case(
                kind, v, False, level, action, unpartitioned_outcome
            )


def iso_every_dynamic(level: String, action: String, outcome: Bool) raises:
    """Partitioned only: a dynamic overwrite refuses an unpartitioned table."""
    for kind in iso_catalogs():
        for v in [2, 3]:
            iso_overwrite_case(kind, v, True, level, action, outcome, True)


def test_serializable_overwrite() raises:
    """Spark's `OverwriteByFilter` at SERIALIZABLE: `validateNoConflictingData`
    and `validateNoConflictingDeletes` on `BaseOverwriteFiles`, whose
    `validate` runs `validateAddedDataFiles` with the row filter, and
    `validateNoNewDeleteFiles` and `validateDeletedDataFiles` with it.

    An eu append can match `region = 'eu'`: refused. A us append cannot:
    lands. A delete file for row 5 (eu) is a new delete matching the filter:
    refused. A delete file for row 11 (us) is ruled out by its partition, but
    an unpartitioned delete file can apply to any row (its partition projects
    the filter to true): refused there. The eu file B removes whole matches
    the filter: refused."""
    var s = ISOLATION_SERIALIZABLE
    iso_every_overwrite(s, ISO_B_APPEND_MATCH, ISO_FAIL, ISO_FAIL)
    iso_every_overwrite(s, ISO_B_APPEND_OTHER, ISO_PASS, ISO_PASS)
    iso_every_overwrite(s, ISO_B_MOR_SAME_FILE, ISO_FAIL, ISO_FAIL)
    iso_every_overwrite(s, ISO_B_MOR_ELSEWHERE, ISO_PASS, ISO_FAIL)
    iso_every_overwrite(s, ISO_B_DROP_FILE, ISO_FAIL, ISO_FAIL)


def test_snapshot_overwrite() raises:
    """At SNAPSHOT, `OverwriteByFilter` sets only `validateNoConflictingDeletes`:
    the eu append is no longer a conflict, the deletes still are."""
    var s = ISOLATION_SNAPSHOT
    iso_every_overwrite(s, ISO_B_APPEND_MATCH, ISO_PASS, ISO_PASS)
    iso_every_overwrite(s, ISO_B_MOR_SAME_FILE, ISO_FAIL, ISO_FAIL)
    iso_every_overwrite(s, ISO_B_DROP_FILE, ISO_FAIL, ISO_FAIL)


def test_overwrite_without_a_level_replans() raises:
    """No isolation level, as Spark's overwrite without its `isolation-level`
    option: nothing is validated. The catalogs keep today's behaviour and
    re-plan on the new head, so B's eu rows are overwritten too."""
    for kind in iso_catalogs():
        var w = iso_setup(kind, "o_none", 3, True)
        var stale = w.load()
        iso_act(w, ISO_B_APPEND_MATCH, True)
        var fresh = iso_one(iso_region_rows("eu", [200, 201]))
        if kind == ISO_FS:
            _ = stale.overwrite(fresh, ISO_A_OVERWRITE)
        elif kind == ISO_REST:
            _ = iso_rest_catalog().overwrite(
                w.ns, w.name, fresh, ISO_A_OVERWRITE
            )
        elif kind == ISO_SQL:
            var c = w._sql()
            _ = c.overwrite(w.ns, w.name, fresh, ISO_A_OVERWRITE)
        else:
            var g = iso_glue_catalog()
            _ = g.overwrite(w.ns, w.name, fresh, ISO_A_OVERWRITE)
        var eu = iso_eu_ids(w.load())
        assert_equal(len(eu), 2, kind + ": B's eu rows overwritten too")
        assert_true(iso_has_id(eu, 200) and iso_has_id(eu, 201), kind)


def test_serializable_dynamic_partition_overwrite() raises:
    """Spark's `DynamicOverwrite` at SERIALIZABLE: `validateNoConflictingData`
    and `validateNoConflictingDeletes` on `BaseReplacePartitions`, whose
    `validate` runs `validateAddedDataFiles`, `validateDeletedDataFiles` and
    `validateNoNewDeleteFiles` with the replaced partitions. A's new rows are
    all eu, so eu is the one partition replaced."""
    var s = ISOLATION_SERIALIZABLE
    iso_every_dynamic(s, ISO_B_APPEND_MATCH, ISO_FAIL)
    iso_every_dynamic(s, ISO_B_APPEND_OTHER, ISO_PASS)
    iso_every_dynamic(s, ISO_B_MOR_SAME_FILE, ISO_FAIL)
    iso_every_dynamic(s, ISO_B_MOR_ELSEWHERE, ISO_PASS)
    iso_every_dynamic(s, ISO_B_DROP_FILE, ISO_FAIL)


def test_snapshot_dynamic_partition_overwrite() raises:
    """At SNAPSHOT `DynamicOverwrite` sets only
    `validateNoConflictingDeletes`: an eu append lands, an eu delete does
    not."""
    var s = ISOLATION_SNAPSHOT
    iso_every_dynamic(s, ISO_B_APPEND_MATCH, ISO_PASS)
    iso_every_dynamic(s, ISO_B_MOR_SAME_FILE, ISO_FAIL)


# ── appends never conflict ──────────────────────────────────────────────────
def test_concurrent_appends_never_conflict() raises:
    """`BatchAppend` and `MergeAppend`/`FastAppend` validate nothing: an append
    from a stale table lands on top of any concurrent commit, whatever the
    table's isolation level says."""
    for v in [2, 3]:
        var props = Dict[String, String]()
        props[PROP_DELETE_ISOLATION] = ISOLATION_SERIALIZABLE
        var w = iso_setup(ISO_FS, "appends" + String(v), v, True, props^)
        var stale = w.load()
        iso_act(w, ISO_B_APPEND_MATCH, True)
        iso_act(w, ISO_B_MOR_SAME_FILE, True)
        var b_head = w.load().metadata.current_snapshot_id
        _ = stale.append(iso_one(iso_region_rows("eu", [400, 401])))
        var after = w.load()
        assert_equal(
            after.metadata.current_snapshot().parent_snapshot_id, b_head
        )
        var ids = iso_ids_of(after)
        assert_true(iso_has_id(ids, 400) and iso_has_id(iso_eu_ids(after), 1))


# ── levels, history, branches ───────────────────────────────────────────────
def test_isolation_level_properties() raises:
    """`write.delete.isolation-level` and its siblings: `serializable` when
    unset, case-insensitive (Java's `IsolationLevel.fromName`), and anything
    else refused."""
    var props = Dict[String, String]()
    assert_equal(delete_isolation_level(props), ISOLATION_SERIALIZABLE)
    assert_equal(update_isolation_level(props), ISOLATION_SERIALIZABLE)
    assert_equal(merge_isolation_level(props), ISOLATION_SERIALIZABLE)
    props[PROP_DELETE_ISOLATION] = "SNAPSHOT"
    props[PROP_UPDATE_ISOLATION] = "snapshot"
    props[PROP_MERGE_ISOLATION] = "Serializable"
    assert_equal(delete_isolation_level(props), ISOLATION_SNAPSHOT)
    assert_equal(update_isolation_level(props), ISOLATION_SNAPSHOT)
    assert_equal(merge_isolation_level(props), ISOLATION_SERIALIZABLE)
    props[PROP_DELETE_ISOLATION] = "read-committed"
    var refused = False
    try:
        _ = delete_isolation_level(props)
    except e:
        refused = True
        assert_true("read-committed" in String(e), String(e))
        assert_false(is_validation_failure(e))
    assert_true(refused)
    refused = False
    try:
        _ = parse_isolation_level("none")
    except:
        refused = True
    assert_true(refused)


def test_the_table_property_picks_the_level() raises:
    """`write.delete.isolation-level=snapshot` on the table: the matching
    append that refuses a serializable delete passes, and a per-call
    `serializable` overrides the property again."""
    for kind in iso_catalogs():
        for override in [String(""), ISOLATION_SERIALIZABLE]:
            var props = Dict[String, String]()
            props[PROP_DELETE_ISOLATION] = ISOLATION_SNAPSHOT
            props[PROP_DELETE_MODE] = MODE_MERGE_ON_READ
            var w = iso_setup(
                kind,
                "prop_" + (override if override != "" else "unset"),
                3,
                True,
                props^,
            )
            var a = w.load()
            var planned = plan_delete_where(
                a.io, a.metadata, ISO_A_DELETE, String(""), override
            )
            assert_equal(
                planned.check.level,
                ISOLATION_SNAPSHOT if override == "" else override,
            )
            iso_act(w, ISO_B_APPEND_MATCH, True)
            var b_head = w.load().metadata.current_snapshot_id
            _ = iso_expect(
                w, a, planned, b_head, override != "", kind + " " + override
            )


def test_delete_where_uses_the_level() raises:
    """The catalogs' own `delete_where` on a stale filesystem table: plans
    once, loses the race to B's matching append, and is refused at the
    default level — the behaviour change this issue makes — while
    `isolation_level="snapshot"` lands it."""
    var w = iso_setup(ISO_FS, "delete_where", 3, True)
    var stale = w.load()
    var stale2 = w.load()
    iso_act(w, ISO_B_APPEND_MATCH, True)
    var refused = False
    try:
        _ = stale.delete_where(ISO_A_DELETE, MODE_MERGE_ON_READ)
    except e:
        refused = True
        assert_true(is_validation_failure(e), String(e))
    assert_true(refused, "the default level is serializable")
    var n = stale2.delete_where(
        ISO_A_DELETE, MODE_MERGE_ON_READ, isolation_level=ISOLATION_SNAPSHOT
    )
    assert_equal(n, 1)
    var eu = iso_eu_ids(w.load())
    assert_false(iso_has_id(eu, 0))
    assert_true(iso_has_id(eu, 1) and iso_has_id(eu, 2), "B's rows survive")


def test_a_start_that_is_not_an_ancestor_is_refused() raises:
    """`BaseRowDelta.validate` checks `SnapshotUtil.isAncestorOf(parent,
    startingSnapshotId)`, and `validationHistory` refuses a history that does
    not end at the start. B rolls `main` back past A's starting snapshot,
    so what happened in between cannot be determined: refused."""
    var w = iso_setup(ISO_FS, "ancestry", 3, True)
    var a = w.load()
    var start = a.metadata.current_snapshot()
    var planned = plan_delete_where(
        a.io, a.metadata, ISO_A_DELETE, MODE_MERGE_ON_READ, ISOLATION_SNAPSHOT
    )
    var b = w.load()
    var m = ManageSnapshots()
    m.replace_branch("main", start.parent_snapshot_id)
    _ = b.manage_snapshots(m)
    var refused = False
    try:
        a.commit_planned(planned)
    except e:
        refused = True
        assert_true(is_validation_failure(e), String(e))
        assert_true("cannot determine the history" in String(e), String(e))
    assert_true(refused)


def test_a_branch_is_validated_on_its_own_history() raises:
    """A delete planned on branch `audit` walks `audit`'s ancestors only
    (`validationHistory` from the branch head, as `SnapshotProducer` passes
    the target branch's parent): a matching append to `main` is no conflict,
    a matching append to `audit` is."""
    for to_audit in [False, True]:
        var w = iso_setup(ISO_FS, "branch" + String(to_audit), 3, True)
        var t = w.load()
        var m = ManageSnapshots()
        m.create_branch("audit")
        _ = t.manage_snapshots(m)
        var a = w.load()
        var planned = plan_delete_where(
            a.io,
            branch_state(a.metadata, "audit"),
            ISO_A_DELETE,
            MODE_MERGE_ON_READ,
            ISOLATION_SERIALIZABLE,
        )
        var b = w.load()
        _ = b.append(
            iso_one(iso_region_rows("eu", [1, 2])),
            String("audit") if to_audit else String("main"),
        )
        var refused = False
        try:
            a.commit_planned(planned, "audit")
        except e:
            refused = True
            assert_true(is_validation_failure(e), String(e))
        assert_equal(refused, to_audit)


def test_rest_409_reapplies_the_same_change() raises:
    """A plain lost race is still retried. The ISO_REST mock answers 409 to the
    first commit of a `conflict_once` table; the reload finds nothing in
    between, so validation passes and the same planned files are sent
    again — the deletion vector A wrote is the one that lands."""
    if getenv("ICEBERG_TEST_REST", "") == "":
        print("  (skipped: no ICEBERG_TEST_REST)")
        return
    var w = IsoWriters(ISO_REST, "x")
    w.name = iso_unique("conflict_once_iso_")
    w.create(True, 3, Dict[String, String]())
    w.append(iso_seed_rows(0, 10))
    var a = w.load()
    var planned = plan_delete_where(
        a.io,
        a.metadata,
        ISO_A_DELETE,
        MODE_MERGE_ON_READ,
        ISOLATION_SERIALIZABLE,
    )
    var dv = planned.files.added_deletes[0].file_path
    _ = iso_rest_catalog().commit_planned(w.ns, w.name, planned)
    var after = w.load()
    assert_false(iso_has_id(iso_ids_of(after), 0))
    var tasks = after.scan().plan_files()
    var found = False
    for k in range(len(tasks)):
        for j in range(len(tasks[k].delete_files)):
            if tasks[k].delete_files[j].file_path == dv:
                found = True
    assert_true(found, "the planned deletion vector is the one committed")


# ── remove_orphan_files ─────────────────────────────────────────────────────
# What it deletes, what it never deletes, and when it refuses to delete
# anything. Local tables live under $ICEBERG_TEST_ORPHAN_ROOT (a temporary
# directory tests/run_tests.sh makes and removes) or `build/orphan-tests`.
# The S3 test runs against MinIO ($ICEBERG_TEST_S3_PREFIX). MinIO stamps an
# object's modification time when it is written and it cannot be backdated,
# so that test uses a one-second cut with `allow_short_older_than` and moves
# the clock (`now_ms`) instead; the local tests backdate files with
# `utimes(2)` and use the real defaults.

from std.ffi import external_call
from std.os.path import exists as path_exists
from std.time import sleep

from iceberg.metadata_log import record_previous
from iceberg.orphans import (
    DAY_MS,
    DEFAULT_ORPHAN_AGE_MS,
    OrphanOptions,
    OrphanResult,
    parse_iso8601_ms,
)


comptime ORPHAN_SCHEMA = String(
    '{"schema-id":0,"type":"struct","fields":['
    '{"id":1,"name":"id","required":true,"type":"long"},'
    '{"id":2,"name":"region","required":true,"type":"string"}]}'
)


def _orph_root() -> String:
    var r = getenv("ICEBERG_TEST_ORPHAN_ROOT", "")
    if r == "":
        r = String("build/orphan-tests")
    return r^


def _orph_fresh(scenario: String) raises -> String:
    var dir = _orph_root() + "/" + scenario
    var io = FileIO.local()
    try:
        var existing = io.list(dir)
        for k in range(len(existing)):
            io.delete(existing[k])
    except:
        pass
    makedirs(dir, exist_ok=True)
    return dir^


def _orph_batch(start: Int, n: Int) raises -> RecordBatch:
    var schema = Schema.parse(ORPHAN_SCHEMA)
    var ids = ColumnBuilder.of(schema, 1)
    var region = ColumnBuilder.of(schema, 2)
    var names = String("eu,us,apac").split(",")
    for k in range(n):
        ids.add(Datum.long_(Int64(start + k)))
        region.add(Datum.string_(String(names[(start + k) % 3])))
    return batch_of([ids^, region^])


def _orph_append(
    mut table: Table, start: Int, n: Int, branch: String = ""
) raises:
    var tx = table.new_append()
    if branch != "":
        tx.to_branch(branch)
    tx.add_batches([_orph_batch(start, n)])
    _ = tx.commit()
    table.refresh()


def _orph_ids(table: Table, snapshot_id: Int64) raises -> List[Int64]:
    var rows = table.scan().use_snapshot(snapshot_id).select(["id"]).to_table()
    var out = List[Int64]()
    for r in range(rows.num_rows()):
        out.append(rows.value(r, 0).i)
    sort(out)
    return out^


def _orph_state(table: Table) raises -> Dict[Int64, List[Int64]]:
    """Every listed snapshot's rows."""
    var out = Dict[Int64, List[Int64]]()
    for k in range(len(table.metadata.snapshots)):
        var id = table.metadata.snapshots[k].snapshot_id
        out[id] = _orph_ids(table, id)
    return out^


def _orph_same_state(table: Table, before: Dict[Int64, List[Int64]]) raises:
    assert_equal(len(table.metadata.snapshots), len(before))
    for e in before.items():
        var now = _orph_ids(table, e.key)
        assert_equal(len(now), len(e.value), "rows of " + String(e.key))
        for k in range(len(now)):
            assert_equal(now[k], e.value[k])
    for k in range(len(table.metadata.refs)):
        _ = table.scan().use_ref(table.metadata.refs[k].name).to_table()


def _orph_set_mtime(path: String, ms: Int64):
    """`utimes(2)`: both timestamps to `ms`. Two `timeval`s, each 16 bytes on
    the 64-bit targets this runs on (macOS pads its 32-bit `tv_usec`)."""
    var c = List[UInt8](capacity=path.byte_length() + 1)
    for b in path.as_bytes():
        c.append(b)
    c.append(0)
    var sec = ms // 1000
    var usec = (ms % 1000) * 1000
    var tv: List[Int64] = [sec, usec, sec, usec]
    _ = external_call["utimes", Int32](c.unsafe_ptr(), Int(tv.unsafe_ptr()))
    _ = c^
    _ = tv^


def _orph_age_everything(dir: String, ms: Int64) raises:
    var io = FileIO.local()
    var files = io.list(dir)
    for k in range(len(files)):
        _orph_set_mtime(io.local_path(files[k]), ms)


def _orph_plant(path: String, size: Int, mtime_ms: Int64) raises:
    var data = List[UInt8](capacity=size)
    for k in range(size):
        data.append(UInt8(k % 251))
    var io = FileIO.local()
    io.write_all(path, data)
    if mtime_ms > 0:
        _orph_set_mtime(path, mtime_ms)


def _orph_names(r: OrphanResult) -> List[String]:
    var out = List[String]()
    for k in range(len(r.orphans)):
        out.append(basename(r.orphans[k].location))
    sort(out)
    return out^


def _orph_has(names: List[String], name: String) -> Bool:
    for k in range(len(names)):
        if names[k] == name:
            return True
    return False


def _orph_table(scenario: String, format_version: Int = 3) raises -> Table:
    var catalog = FilesystemCatalog.local(_orph_fresh(scenario))
    var table = catalog.create_table(
        String("db"),
        String("t"),
        Schema.parse(ORPHAN_SCHEMA),
        PartitionSpec.unpartitioned(),
        Dict[String, String](),
        format_version,
    )
    return table^


# ── the whole story, on a local v3 table ────────────────────────────────────


def test_orphans_are_exactly_the_old_unreferenced_files() raises:
    var table = _orph_table("story")
    for b in range(4):
        _orph_append(table, b * 6, 6)
    var tagged = table.metadata.snapshots[0].snapshot_id
    var refs = ManageSnapshots()
    refs.create_tag("t1", tagged)
    refs.create_branch("dev")
    _ = table.manage_snapshots(refs)
    table.refresh()
    _orph_append(table, 100, 6, "dev")
    # Merge-on-read on v3: a deletion vector in a Puffin file.
    _ = table.delete_where(String('["=","id",0]'), MODE_MERGE_ON_READ)
    table.refresh()
    # Copy-on-write: rewritten data files.
    _ = table.delete_where(String('["=","region","us"]'), MODE_COPY_ON_WRITE)
    table.refresh()
    _ = table.expire_snapshots(-1, 2)
    table.refresh()
    _ = table.compute_table_stats()
    table.refresh()
    assert_true(len(table.metadata.statistics) > 0)
    var before = _orph_state(table)
    assert_true(len(before) >= 3)

    var loc = table.metadata.location
    var old = now_ms() - 10 * DAY_MS
    # Everything already there is old: what saves the referenced files is
    # that they are referenced, not their age.
    _orph_age_everything(loc, old)
    var some_data = table.scan().plan_files()[0].data_file.file_path
    var real_size = len(table.io.read_all(some_data))
    _orph_plant(
        loc + "/data/uncommitted-" + uuid4() + ".parquet", real_size, old
    )
    _orph_plant(loc + "/metadata/00001-" + uuid4() + ".metadata.json", 321, old)
    _orph_plant(loc + "/metadata/stray-" + uuid4() + ".puffin", 77, old)
    var recent = loc + "/data/in-flight-" + uuid4() + ".parquet"
    _orph_plant(recent, 50, 0)
    var hidden = loc + "/data/.hidden.parquet.crc"
    _orph_plant(hidden, 9, old)

    # The default is a dry run, and it names exactly the three old ones.
    var dry = table.remove_orphan_files()
    assert_true(dry.dry_run)
    var names = _orph_names(dry)
    assert_equal(len(names), 3, String(dry.count()) + " orphans")
    var with_prefix = [
        String("00001-"),
        String("stray-"),
        String("uncommitted-"),
    ]
    for k in range(3):
        assert_true(names[k].startswith(with_prefix[k]), names[k])
    assert_equal(dry.orphan_bytes, real_size + 321 + 77)
    assert_equal(dry.kept_recent, 1)
    assert_equal(dry.kept_hidden, 1)
    assert_true(dry.kept_protected >= 1, "version-hint.text")
    assert_true(dry.matched > 0)
    assert_equal(len(dry.deleted), 0)
    for k in range(len(dry.orphans)):
        assert_true(
            path_exists(dry.orphans[k].location), "a dry run deletes nothing"
        )

    var done = table.remove_orphan_files(dry_run=False)
    assert_false(done.dry_run)
    assert_equal(len(done.deleted), 3)
    assert_equal(len(done.failed), 0)
    assert_equal(done.deleted_bytes, real_size + 321 + 77)
    for k in range(len(done.orphans)):
        assert_false(path_exists(done.orphans[k].location))
    assert_true(path_exists(recent), "too recent to judge")
    assert_true(path_exists(hidden), "hidden files are not candidates")
    assert_true(path_exists(loc + "/metadata/version-hint.text"))

    # Every snapshot and every ref still reads the same rows, from disk.
    var back = Table.load_local(dirname(dirname(table.metadata_location)))
    _orph_same_state(back, before)
    assert_equal(back.column_ndv(String("id")) > 0, True)
    var again = back.remove_orphan_files()
    assert_equal(again.count(), 0)


def test_orphans_default_is_three_days_and_a_day_is_the_floor() raises:
    var table = _orph_table("ages", 2)
    _orph_append(table, 0, 6)
    var loc = table.metadata.location
    var now = now_ms()
    _orph_plant(loc + "/data/two-days.parquet", 10, now - 2 * DAY_MS)
    _orph_plant(loc + "/data/four-days.parquet", 20, now - 4 * DAY_MS)
    _orph_plant(loc + "/data/twenty-hours.parquet", 30, now - 20 * 3_600_000)
    _orph_age_everything(loc + "/metadata", now - 10 * DAY_MS)

    assert_equal(OrphanOptions().older_than_ms, DEFAULT_ORPHAN_AGE_MS)
    assert_equal(DEFAULT_ORPHAN_AGE_MS, 3 * DAY_MS)
    assert_true(OrphanOptions().dry_run, "dry run by default")
    var dflt = table.remove_orphan_files()
    var names = _orph_names(dflt)
    assert_equal(len(names), 1)
    assert_equal(names[0], "four-days.parquet")

    # Under a day is refused, to the millisecond...
    with assert_raises(contains="under a day"):
        _ = table.remove_orphan_files(DAY_MS - 1)
    with assert_raises(contains="under a day"):
        _ = table.remove_orphan_files(23 * 3_600_000, dry_run=False)
    assert_true(path_exists(loc + "/data/twenty-hours.parquet"))
    # ...a day is not...
    assert_equal(table.remove_orphan_files(DAY_MS).count(), 2)
    # ...and an explicit override takes a shorter cut.
    var short = table.remove_orphan_files(
        3_600_000, allow_short_older_than=True
    )
    assert_equal(short.count(), 3)
    # A file whose time is in the future (clock skew) is never old.
    _orph_plant(loc + "/data/future.parquet", 5, now + DAY_MS)
    assert_equal(table.remove_orphan_files(DAY_MS).count(), 2)


def test_orphans_an_unreadable_manifest_aborts_with_nothing_deleted() raises:
    var table = _orph_table("unreadable", 2)
    _orph_append(table, 0, 6)
    _orph_append(table, 6, 6)
    var refs = ManageSnapshots()
    refs.create_tag("old", table.metadata.snapshots[0].snapshot_id)
    _ = table.manage_snapshots(refs)
    table.refresh()
    _ = table.delete_where(String('["=","region","eu"]'), MODE_COPY_ON_WRITE)
    table.refresh()
    var loc = table.metadata.location
    var old = now_ms() - 10 * DAY_MS
    _orph_age_everything(loc, old)
    var orphan = loc + "/data/orphan.parquet"
    _orph_plant(orphan, 10, old)
    assert_equal(table.remove_orphan_files().count(), 1)

    # Garble one manifest; every snapshot is still listed, so it is one a
    # listed snapshot reads.
    var manifests = table.io.list(loc + "/metadata")
    var garbled = 0
    for k in range(len(manifests)):
        var p = table.io.local_path(manifests[k])
        if p.endswith(".avro") and not basename(p).startswith("snap-"):
            table.io.write_all(p, String("not avro at all").as_bytes())
            _orph_set_mtime(p, old)
            garbled += 1
            break
    assert_equal(garbled, 1)
    with assert_raises(contains="nothing was deleted"):
        _ = table.remove_orphan_files(dry_run=False)
    assert_true(path_exists(orphan))

    # A manifest list that is gone altogether, likewise.
    var gone = _orph_table("unreadable_list", 2)
    _orph_append(gone, 0, 6)
    var gloc = gone.metadata.location
    _orph_age_everything(gloc, old)
    var gorphan = gloc + "/data/orphan.parquet"
    _orph_plant(gorphan, 10, old)
    FileIO.local().delete(gone.metadata.snapshots[0].manifest_list)
    with assert_raises(contains="nothing was deleted"):
        _ = gone.remove_orphan_files(dry_run=False)
    assert_true(path_exists(gorphan))


def test_orphans_a_newer_metadata_file_stops_the_run() raises:
    """Loaded from an old metadata file, every newer commit's files would
    look unreferenced: refused."""
    var table = _orph_table("stale_load", 2)
    _orph_append(table, 0, 6)
    var first = table.metadata_location
    _orph_append(table, 6, 6)
    var loc = table.metadata.location
    _orph_age_everything(loc, now_ms() - 10 * DAY_MS)
    var stale = Table.load_local(first)
    with assert_raises(contains="later metadata version"):
        _ = stale.remove_orphan_files(dry_run=False)
    var fresh = Table.load_local(dirname(dirname(first)))
    assert_equal(fresh.remove_orphan_files().count(), 0)
    assert_equal(len(_orph_ids(fresh, fresh.metadata.current_snapshot_id)), 12)


def test_orphans_of_a_rebased_table_compare_through_the_rebase() raises:
    """A table copied elsewhere and read with `FileIO.rebase`: metadata names
    the old directory, the listing the new one."""
    var table = _orph_table("rebase_src", 2)
    _orph_append(table, 0, 6)
    _orph_append(table, 6, 6)
    var src = table.metadata.location
    var dst = _orph_fresh("rebase_dst") + "/t"
    var io = FileIO.local()
    var files = io.list(src)
    for k in range(len(files)):
        var p = io.local_path(files[k])
        var rest = String(p.removeprefix(src))
        io.write_all(dst + rest, io.read_all(p))
    for k in range(len(files)):
        io.delete(files[k])
    var old = now_ms() - 10 * DAY_MS
    _orph_age_everything(dst, old)
    _orph_plant(dst + "/data/orphan.parquet", 10, old)
    var moved = FileIO.local()
    moved.rebase(src, dst)
    var t = Table.load(dst, moved^)
    assert_true(t.metadata.location == src, "metadata still names the source")
    var r = t.remove_orphan_files()
    var names = _orph_names(r)
    assert_equal(len(names), 1)
    assert_equal(names[0], "orphan.parquet")
    var done = t.remove_orphan_files(dry_run=False)
    assert_equal(len(done.deleted), 1)
    assert_equal(len(_orph_ids(t, t.metadata.current_snapshot_id)), 12)


def test_orphans_write_paths_outside_the_table_are_not_listed() raises:
    var table = _orph_table("write_paths", 2)
    _orph_append(table, 0, 6)
    var m = table.metadata.copy()
    var shared = _orph_fresh("write_paths_shared")
    m.properties[String("write.data.path")] = shared
    table.commit_metadata(m^)
    var old = now_ms() - 10 * DAY_MS
    _orph_age_everything(table.metadata.location, old)
    _orph_plant(shared + "/someone-elses.parquet", 10, old)
    var r = table.remove_orphan_files()
    assert_equal(r.count(), 0)
    assert_equal(len(r.skipped_locations), 1)
    assert_equal(r.skipped_locations[0], shared)
    var opt = OrphanOptions()
    opt.list_write_paths = True
    assert_equal(table.remove_orphan_files_with(opt).count(), 1)


def test_orphans_through_a_sql_catalog_table() raises:
    """Through a catalog: the loaded table's metadata and `FileIO`."""
    var root = _orph_fresh("sql")
    var catalog = SqlCatalog.local(
        String("default"), "sqlite:///" + root + "/catalog.db", root + "/wh"
    )
    catalog.create_namespace(String("db"))
    _ = catalog.create_table(
        String("db"), String("t"), Schema.parse(ORPHAN_SCHEMA)
    )
    _ = catalog.append(String("db"), String("t"), [_orph_batch(0, 6)])
    var t = catalog.load_table(String("db"), String("t"))
    var old = now_ms() - 10 * DAY_MS
    _orph_age_everything(t.metadata.location, old)
    _orph_plant(t.metadata.location + "/data/orphan.parquet", 10, old)
    var done = t.remove_orphan_files(dry_run=False)
    assert_equal(len(done.deleted), 1)
    var back = catalog.load_table(String("db"), String("t"))
    assert_equal(len(_orph_ids(back, back.metadata.current_snapshot_id)), 6)


def test_orphans_read_iso8601_times() raises:
    assert_equal(
        parse_iso8601_ms("2026-12-05T10:11:12.345Z").or_else(-1),
        1796465472345,
    )
    assert_equal(
        parse_iso8601_ms("1970-01-01T00:00:01Z").or_else(-1), Int64(1000)
    )
    assert_false(Bool(parse_iso8601_ms("")))
    assert_false(Bool(parse_iso8601_ms("Thu, 05 Dec 2026 10:11:12 GMT")))
    assert_false(Bool(parse_iso8601_ms("2026-12-05T10:11:12+02:00")))


# ── S3 (MinIO) ──────────────────────────────────────────────────────────────


def _orph_s3_io() -> FileIO:
    var io = FileIO.local()
    io.set(String("s3.endpoint"), getenv("AWS_ENDPOINT_URL_S3", ""))
    io.set(String("s3.access-key-id"), getenv("AWS_ACCESS_KEY_ID", ""))
    io.set(String("s3.secret-access-key"), getenv("AWS_SECRET_ACCESS_KEY", ""))
    io.set(String("s3.region"), String("us-east-1"))
    return io^


def test_s3_orphans_metadata_in_s3a_listing_in_s3() raises:
    """The table's metadata says `s3a://`; the listing answers `s3://`.

    The table is written under `s3://` and then given a new
    metadata file that spells every location in it — the table location,
    manifest lists, metadata log — `s3a://`, as an older Hadoop writer
    would. The manifests inside still say `s3://`, so both spellings are in
    play at once.

    MinIO's modification times are when the object was written and cannot be
    set back, so the cut here is one second, with the override, and the
    clock is moved instead of the files."""
    var prefix = getenv("ICEBERG_TEST_S3_PREFIX", "")
    if prefix == "":
        print("SKIP test_s3_orphans_metadata_in_s3a_listing_in_s3: no MinIO")
        return
    assert_true(prefix.startswith("s3://"))
    var catalog = FilesystemCatalog(
        prefix + "orphans-" + String(now_ms()), _orph_s3_io()
    )
    var written = catalog.create_table(
        String("db"), String("t"), Schema.parse(ORPHAN_SCHEMA)
    )
    _orph_append(written, 0, 6)
    _orph_append(written, 6, 6)
    _ = written.delete_where(String('["=","region","eu"]'), MODE_COPY_ON_WRITE)
    written.refresh()

    var io = _orph_s3_io()
    var previous = written.metadata_location.replace("s3://", "s3a://")
    var m = TableMetadata.parse(
        io.read_text(written.metadata_location).replace("s3://", "s3a://")
    )
    record_previous(m, previous, m.last_updated_ms)
    var current = (
        dirname(previous)
        + "/"
        + zero_pad(next_metadata_version(m), 5)
        + "-"
        + uuid4()
        + ".metadata.json"
    )
    io.write_text(current, m.to_json())
    var table = Table(m^, current, io^, String("t"))
    var loc = table.metadata.location
    assert_true(loc.startswith("s3a://"), loc)
    var before = _orph_state(table)
    assert_equal(len(before), 3)

    var bytes = String("orphan").as_bytes()
    table.io.write_all(loc + "/data/orphan-" + uuid4() + ".parquet", bytes)
    table.io.write_all(
        loc + "/metadata/00001-" + uuid4() + ".metadata.json", bytes
    )
    sleep(1.5)
    var cut = now_ms()
    sleep(1.5)
    var recent = loc + "/data/recent-" + uuid4() + ".parquet"
    table.io.write_all(recent, bytes)

    var opt = OrphanOptions()
    opt.allow_short_older_than = True
    opt.older_than_ms = 1000
    opt.now_ms = cut + 1000
    var dry = table.remove_orphan_files_with(opt)
    var names = _orph_names(dry)
    assert_equal(len(names), 2)
    assert_true(names[0].startswith("00001-"))
    assert_true(names[1].startswith("orphan-"))
    assert_equal(dry.kept_recent, 1)
    for k in range(len(dry.orphans)):
        assert_true(dry.orphans[k].location.startswith("s3://"))
        assert_true(dry.orphans[k].delete_as.startswith("s3a://"))
        assert_true(dry.orphans[k].has_mtime)
    assert_true(dry.matched > 0)

    # Without s3a == s3 declared, the same path under two schemes is an
    # error, not an orphan.
    var strict = opt.copy()
    strict.equal_schemes = Dict[String, String]()
    with assert_raises(contains="scheme or authority"):
        _ = table.remove_orphan_files_with(strict)

    var real = opt.copy()
    real.dry_run = False
    var done = table.remove_orphan_files_with(real)
    assert_equal(len(done.deleted), 2)
    assert_equal(len(done.failed), 0)
    for k in range(len(done.deleted)):
        assert_false(table.io.exists(done.deleted[k]))
    assert_true(table.io.exists(recent))
    assert_true(table.io.exists(current))
    assert_true(table.io.exists(written.metadata_location))
    _orph_same_state(table, before)


# ══ row-level UPDATE and MERGE (#115) ═══════════════════════════════════════
# The same tables as the delete tests (three appends of six rows, ids 0..17),
# updated and merged into here and read back through the scan path. The
# external gate — PyIceberg and DuckDB reading them — is tools/verify_written.py.

from iceberg.row_update import (
    PROP_MERGE_MODE,
    PROP_UPDATE_MODE,
    merge_mode_of,
    parse_assignments,
    plan_merge_on,
    plan_update_where,
    update_mode_of,
)


comptime UM_EU = String('["=","region","eu"]')


def um_table(
    scenario: String,
    shape: String,
    format_version: Int,
    update_mode: String = String(""),
    merge_mode: String = String(""),
) raises -> Table:
    var table = build_written_table(scenario, shape, format_version)
    if update_mode != "":
        table.metadata.properties[PROP_UPDATE_MODE] = update_mode
    if merge_mode != "":
        table.metadata.properties[PROP_MERGE_MODE] = merge_mode
    return table^


def um_rows(table: Table) raises -> Dict[Int64, List[String]]:
    """Every row by id: region, amount, ok, as cells."""
    var rows = (
        table.scan()
        .select(
            [String("id"), String("region"), String("amount"), String("ok")]
        )
        .to_table()
    )
    var out = Dict[Int64, List[String]]()
    for r in range(rows.num_rows()):
        var id = rows.value(r, 0).i
        assert_false(id in out, "id " + String(id) + " appears once")
        out[id] = [rows.cell(r, 1), rows.cell(r, 2), rows.cell(r, 3)]
    return out^


def um_float(cell: String) raises -> Float64:
    var doc = parse_json(cell)
    return doc.as_float(doc.root)


def um_lineage(table: Table) raises -> Dict[Int64, List[Int64]]:
    """`_row_id` and `_last_updated_sequence_number` by id."""
    var rows = (
        table.scan()
        .select(
            [
                String("id"),
                String("_row_id"),
                String("_last_updated_sequence_number"),
            ]
        )
        .to_table()
    )
    var out = Dict[Int64, List[Int64]]()
    for r in range(rows.num_rows()):
        out[rows.value(r, 0).i] = [rows.value(r, 1).i, rows.value(r, 2).i]
    return out^


def test_update_and_merge_modes_and_assignments() raises:
    var props = Dict[String, String]()
    assert_equal(update_mode_of(props), MODE_COPY_ON_WRITE)
    assert_equal(merge_mode_of(props), MODE_COPY_ON_WRITE)
    props[PROP_UPDATE_MODE] = String("Merge-On-Read")
    props[PROP_MERGE_MODE] = String("merge-on-read")
    assert_equal(update_mode_of(props), MODE_MERGE_ON_READ)
    assert_equal(merge_mode_of(props), MODE_MERGE_ON_READ)
    props[PROP_MERGE_MODE] = String("whatever")
    with assert_raises():
        _ = merge_mode_of(props)

    var schema = Schema.parse(WRITE_SCHEMA)
    var a = parse_assignments(
        schema, '{"amount":2.5,"ts":"2024-01-02T03:04:05","ok":null}'
    )
    assert_equal(len(a), 3)
    assert_equal(a[0].value.f, 2.5)
    assert_true(a[1].value.valid)
    assert_false(a[2].value.valid)
    with assert_raises(contains="required"):
        _ = parse_assignments(schema, '{"region":null}')
    with assert_raises(contains="no field"):
        _ = parse_assignments(schema, '{"nope":1}')
    with assert_raises(contains="twice"):
        _ = parse_assignments(schema, '{"amount":1,"amount":2}')
    with assert_raises(contains="JSON object"):
        _ = parse_assignments(schema, "[1]")


def um_check_update(mut table: Table, label: String) raises:
    """`SET amount = 99.5, ok = true WHERE region = 'eu'`, then every row."""
    var before = um_rows(table)
    var n = table.update(UM_EU, '{"amount":99.5,"ok":true}')
    assert_equal(n, 4, label)
    table.refresh()
    var after = um_rows(table)
    assert_equal(len(after), 18, label)
    for entry in before.items():
        var id = entry.key
        var got = after[id].copy()
        if id % 5 == 0:
            assert_equal(got[0], '"eu"', label)
            assert_equal(
                um_float(got[1]), 99.5, label + " amount " + String(id)
            )
            assert_equal(got[2], "true", label + " ok of " + String(id))
        else:
            for c in range(3):
                assert_equal(
                    got[c], entry.value[c], label + " id " + String(id)
                )
    var snap = table.metadata.current_snapshot()
    assert_equal(snap.operation(), "overwrite", label)
    assert_equal(snap.summary_int(String("total-records"), -1) >= 18, True)
    # Nothing matches: nothing is committed.
    var head = table.metadata.current_snapshot_id
    assert_equal(table.update('["=","id",1000]', '{"amount":1}'), 0)
    table.refresh()
    assert_equal(table.metadata.current_snapshot_id, head, label)


def test_update_in_both_modes() raises:
    for v in [2, 3]:
        for shape in [
            String("unpartitioned"),
            String("ident"),
            String("bucket"),
        ]:
            for mode in [MODE_COPY_ON_WRITE, MODE_MERGE_ON_READ]:
                var label = "update v" + String(v) + " " + shape + " " + mode
                var table = um_table(
                    "upd_" + String(v) + shape + String(mode[byte=0]),
                    shape,
                    v,
                    update_mode=mode,
                )
                um_check_update(table, label)
                var snap = table.metadata.current_snapshot()
                if mode == MODE_COPY_ON_WRITE:
                    assert_equal(len(delete_files_of(table)), 0, label)
                    assert_equal(
                        snap.summary_int(String("deleted-records"), -1) >= 4,
                        True,
                        label,
                    )
                    assert_equal(
                        snap.summary_int(String("total-records"), -1), 18
                    )
                elif shape == "unpartitioned":
                    # The eu rows are deleted where they are and appended.
                    assert_equal(
                        snap.summary_int(String("added-position-deletes"), -1),
                        4,
                        label,
                    )
                    assert_equal(
                        snap.summary_int(String("added-records"), -1), 4, label
                    )
                    if v == 3:
                        assert_equal(
                            snap.summary_int(String("added-dvs"), -1), 3, label
                        )


def test_update_moves_rows_between_partitions() raises:
    """Setting the partition source: the rows leave their partition."""
    for mode in [MODE_COPY_ON_WRITE, MODE_MERGE_ON_READ]:
        var table = um_table(
            "upd_move" + String(mode[byte=0]), "ident", 2, update_mode=mode
        )
        var n = table.update('["=","id",5]', '{"region":"us"}')
        assert_equal(n, 1)
        table.refresh()
        var eu = table.scan().filter(UM_EU).select([String("id")]).to_table()
        assert_equal(eu.num_rows(), 3, mode)
        var us = (
            table.scan()
            .filter('["=","region","us"]')
            .select([String("id")])
            .to_table()
        )
        assert_equal(us.num_rows(), 5, mode)
        assert_equal(len(ids_of(table)), 18)


def test_update_keeps_row_lineage() raises:
    """v3: an updated row keeps its `_row_id` and gets the commit's sequence
    number as `_last_updated_sequence_number`; a row a copy-on-write rewrite
    carries across unchanged keeps both."""
    for mode in [MODE_COPY_ON_WRITE, MODE_MERGE_ON_READ]:
        var table = um_table(
            "upd_lin" + String(mode[byte=0]),
            "unpartitioned",
            3,
            update_mode=mode,
        )
        var before = um_lineage(table)
        _ = table.update(UM_EU, '{"amount":1.0}')
        table.refresh()
        var seq = table.metadata.current_snapshot().sequence_number
        var after = um_lineage(table)
        assert_equal(len(after), 18)
        for entry in before.items():
            var id = entry.key
            assert_equal(
                after[id][0], entry.value[0], mode + " _row_id of " + String(id)
            )
            if id % 5 == 0:
                assert_equal(after[id][1], seq, mode + " updated " + String(id))
            else:
                assert_equal(
                    after[id][1], entry.value[1], mode + " kept " + String(id)
                )
        # A second update of the same rows: still the same ids.
        _ = table.update(UM_EU, '{"amount":2.0}')
        table.refresh()
        var again = um_lineage(table)
        for entry in before.items():
            assert_equal(again[entry.key][0], entry.value[0], mode + " twice")


def test_copy_on_write_delete_keeps_row_lineage() raises:
    """The rows a copy-on-write delete rewrites keep their `_row_id` and
    `_last_updated_sequence_number` (they used to get fresh ids)."""
    var table = delete_table("del_cow_lineage", "unpartitioned", 3)
    var before = um_lineage(table)
    _ = table.delete_where(UM_EU)
    table.refresh()
    var after = um_lineage(table)
    assert_equal(len(after), 14)
    for entry in after.items():
        assert_equal(
            entry.value[0], before[entry.key][0], "id " + String(entry.key)
        )
        assert_equal(
            entry.value[1], before[entry.key][1], "id " + String(entry.key)
        )


def um_source(
    schema: Schema, ids: List[Int], region: String
) raises -> RecordBatch:
    var id_col = ColumnBuilder.of(schema, 1)
    var region_col = ColumnBuilder.of(schema, 2)
    var amount = ColumnBuilder.of(schema, 3)
    for k in range(len(ids)):
        id_col.add(Datum.long_(Int64(ids[k])))
        region_col.add(Datum.string_(region))
        amount.add(Datum.double_(Float64(ids[k]) + 0.25))
    return batch_of([id_col^, region_col^, amount^])


def test_merge_in_both_modes() raises:
    """Ids 3 and 7 exist and are replaced; 100 and 101 are appended. The
    source has no `ts` or `ok`, so the replaced rows lose theirs (null), as
    `UPDATE SET *` from a source without them does."""
    var schema = Schema.parse(WRITE_SCHEMA)
    for v in [2, 3]:
        for shape in [String("unpartitioned"), String("ident")]:
            for mode in [MODE_COPY_ON_WRITE, MODE_MERGE_ON_READ]:
                var label = "merge v" + String(v) + " " + shape + " " + mode
                var table = um_table(
                    "mrg_" + String(v) + shape + String(mode[byte=0]),
                    shape,
                    v,
                    merge_mode=mode,
                )
                var before = um_rows(table)
                var got = table.merge(
                    um_source(schema, [3, 100, 7, 101], "emea"), [String("id")]
                )
                assert_equal(got.updated, 2, label)
                assert_equal(got.inserted, 2, label)
                table.refresh()
                var after = um_rows(table)
                assert_equal(len(after), 20, label)
                for id in [3, 7, 100, 101]:
                    var row = after[Int64(id)].copy()
                    assert_equal(row[0], '"emea"', label)
                    assert_equal(um_float(row[1]), Float64(id) + 0.25, label)
                    assert_equal(row[2], "null", label + " ok is null")
                for entry in before.items():
                    if entry.key == 3 or entry.key == 7:
                        continue
                    for c in range(3):
                        assert_equal(after[entry.key][c], entry.value[c], label)
                var snap = table.metadata.current_snapshot()
                assert_equal(snap.operation(), "overwrite", label)
                assert_equal(
                    snap.summary_int(String("total-records"), -1) >= 20, True
                )


def test_merge_row_lineage_and_edge_cases() raises:
    var schema = Schema.parse(WRITE_SCHEMA)
    for mode in [MODE_COPY_ON_WRITE, MODE_MERGE_ON_READ]:
        var table = um_table(
            "mrg_lin" + String(mode[byte=0]),
            "unpartitioned",
            3,
            merge_mode=mode,
        )
        var before = um_lineage(table)
        _ = table.merge(um_source(schema, [4, 200], "eu"), [String("id")])
        table.refresh()
        var seq = table.metadata.current_snapshot().sequence_number
        var after = um_lineage(table)
        assert_equal(
            after[4][0], before[4][0], mode + ": a replaced row keeps its id"
        )
        assert_equal(after[4][1], seq, mode)
        assert_true(after[200][0] >= 18, mode + ": an insert gets a fresh id")
        assert_equal(after[200][1], seq, mode)
        for entry in before.items():
            if entry.key != 4:
                assert_equal(after[entry.key][0], entry.value[0], mode)
                assert_equal(after[entry.key][1], entry.value[1], mode)
        var seen = Dict[Int64, Bool]()
        for entry in after.items():
            assert_false(entry.value[0] in seen, mode + ": row ids are unique")
            seen[entry.value[0]] = True

    # Two source rows with one key are refused; nothing is committed.
    var table = um_table("mrg_dup", "unpartitioned", 2)
    var head = table.metadata.current_snapshot_id
    with assert_raises(contains="two rows with one key"):
        _ = table.merge(um_source(schema, [1, 1], "eu"), [String("id")])
    with assert_raises(contains="no field"):
        _ = table.merge(um_source(schema, [1], "eu"), [String("nope")])
    table.refresh()
    assert_equal(table.metadata.current_snapshot_id, head)

    # A two-column key: (id, region) matches id 5 (eu) but not id 6 (eu is
    # not its region), which is appended beside the old one.
    var got = table.merge(
        um_source(schema, [5, 6], "eu"), [String("id"), String("region")]
    )
    assert_equal(got.updated, 1)
    assert_equal(got.inserted, 1)
    table.refresh()
    assert_equal(len(ids_of(table)), 19)

    # Nothing matches: every row is an insert, in one overwrite snapshot.
    got = table.merge(um_source(schema, [500, 501], "us"), [String("id")])
    assert_equal(got.updated, 0)
    assert_equal(got.inserted, 2)
    table.refresh()
    assert_equal(len(ids_of(table)), 21)
    assert_equal(table.metadata.current_snapshot().operation(), "overwrite")


def test_update_and_merge_through_the_sql_catalog() raises:
    """The catalogs' own `update` and `merge`, on sqlite."""
    var w = iso_setup(ISO_SQL, "um_sql", 3, True)
    var c = w._sql()
    _ = c.update(w.ns, w.name, ISO_A_DELETE, '{"id":1000}')
    var ids = iso_ids_of(w.load())
    assert_true(iso_has_id(ids, 1000) and not iso_has_id(ids, 0))
    _ = c.merge(
        w.ns, w.name, iso_region_rows("eu", [1000, 2000]), [String("id")]
    )
    ids = iso_ids_of(w.load())
    assert_equal(len(ids), 21)
    assert_true(iso_has_id(ids, 2000))
    with assert_raises(contains="matches no live row"):
        _ = c.update(w.ns, w.name, '["=","id",-1]', '{"id":1}')


# ── isolation ───────────────────────────────────────────────────────────────
def um_iso_case(
    kind: String,
    format_version: Int,
    partitioned: Bool,
    mode: String,
    level: String,
    action: String,
    should_fail: Bool,
    merge: Bool,
) raises:
    """A plans an UPDATE of row 0 (`SET id = 1000 WHERE region = 'eu' and id
    < 3`) or a MERGE of eu rows 0 and 500 on `id`; B does `action`."""
    var name = (
        ("m" if merge else "u")
        + String(format_version)
        + ("p" if partitioned else "u")
        + ("m" if mode == MODE_MERGE_ON_READ else "c")
        + String(level[byte=0])
        + "_"
        + iso_action_code(action)
    )
    var w = iso_setup(kind, name, format_version, partitioned)
    var a = w.load()
    var planned: PlannedChange
    if merge:
        planned = plan_merge_on(
            a.io,
            a.metadata,
            iso_region_rows("eu", [0, 500]),
            [String("id")],
            mode,
            level,
        )
    else:
        planned = plan_update_where(
            a.io, a.metadata, ISO_A_DELETE, '{"id":1000}', mode, level
        )
    if action == "append eu row 500":
        w.append(iso_region_rows("eu", [500]))
    else:
        iso_act(w, action, partitioned)
    var b_head = w.load().metadata.current_snapshot_id
    var label = iso_describe(
        kind,
        format_version,
        partitioned,
        ("merge " if merge else "update ") + mode,
        level,
        action,
    )
    var after = iso_expect(w, a, planned, b_head, should_fail, label)
    if not should_fail:
        var ids = iso_ids_of(after)
        assert_false(iso_has_id(ids, 0) and not merge, label + ": row 0 moved")
        assert_true(iso_has_id(ids, 500 if merge else 1000), label)


def um_iso_every(
    level: String,
    action: String,
    cow: Bool,
    mor_v2: Bool,
    mor_v3: Bool,
    merge: Bool,
    partitioned_only: Bool = False,
) raises:
    for kind in iso_catalogs():
        for v in [2, 3]:
            for part in [True, False]:
                if partitioned_only and not part:
                    continue
                um_iso_case(
                    kind, v, part, MODE_COPY_ON_WRITE, level, action, cow, merge
                )
                um_iso_case(
                    kind,
                    v,
                    part,
                    MODE_MERGE_ON_READ,
                    level,
                    action,
                    mor_v2 if v == 2 else mor_v3,
                    merge,
                )


def test_update_isolation() raises:
    """UPDATE: the delete's checks, plus — merge-on-read —
    `validateDeletedFiles` and `validateNoConflictingDeleteFiles`, which
    Spark's `SparkPositionDeltaWrite` sets for UPDATE and MERGE only.

    A matching append is refused at serializable and lands at snapshot. A
    position delete file (v2) for the file A writes deletes against is now
    refused too; so is a `delete` snapshot that removed that file whole. A
    delete in another partition lands; with no partitions it can apply to
    rows the filter matches, and merge-on-read refuses it."""
    var s = ISOLATION_SERIALIZABLE
    var n = ISOLATION_SNAPSHOT
    um_iso_every(s, ISO_B_APPEND_MATCH, ISO_FAIL, ISO_FAIL, ISO_FAIL, False)
    um_iso_every(n, ISO_B_APPEND_MATCH, ISO_PASS, ISO_PASS, ISO_PASS, False)
    um_iso_every(n, ISO_B_MOR_SAME_FILE, ISO_FAIL, ISO_FAIL, ISO_FAIL, False)
    um_iso_every(n, ISO_B_DROP_FILE, ISO_FAIL, ISO_FAIL, ISO_FAIL, False)
    um_iso_every(
        n, ISO_B_MOR_ELSEWHERE, ISO_PASS, ISO_PASS, ISO_PASS, False, True
    )
    for kind in iso_catalogs():
        for v in [2, 3]:
            um_iso_case(
                kind,
                v,
                False,
                MODE_MERGE_ON_READ,
                n,
                ISO_B_MOR_ELSEWHERE,
                ISO_FAIL,
                False,
            )


def test_merge_isolation() raises:
    """MERGE's conflict-detection filter is its source keys (`id in (0,
    500)`): B appending an eu row 500 can match a source key, so a
    serializable merge is refused and a snapshot one lands; B appending eu
    rows 1 and 2 is ruled out by its `id` bounds. A deletion vector or
    delete file for the file holding row 0 is refused whatever the level."""
    var s = ISOLATION_SERIALIZABLE
    var n = ISOLATION_SNAPSHOT
    var collide = String("append eu row 500")
    um_iso_every(s, collide, ISO_FAIL, ISO_FAIL, ISO_FAIL, True)
    um_iso_every(n, collide, ISO_PASS, ISO_PASS, ISO_PASS, True)
    um_iso_every(s, ISO_B_APPEND_MATCH, ISO_PASS, ISO_PASS, ISO_PASS, True)
    um_iso_every(n, ISO_B_MOR_SAME_FILE, ISO_FAIL, ISO_FAIL, ISO_FAIL, True)


def test_update_and_merge_use_their_level_properties() raises:
    """`write.update.isolation-level` and `write.merge.isolation-level`
    pick the level when no `isolation_level` is given; the delete's
    property does not."""
    var props = Dict[String, String]()
    props[PROP_UPDATE_ISOLATION] = ISOLATION_SNAPSHOT
    props[PROP_DELETE_ISOLATION] = ISOLATION_SERIALIZABLE
    var w = iso_setup(ISO_FS, "um_props", 3, True, props^)
    var a = w.load()
    var u = plan_update_where(a.io, a.metadata, ISO_A_DELETE, '{"id":1000}')
    assert_equal(u.check.level, ISOLATION_SNAPSHOT)
    var m = plan_merge_on(
        a.io, a.metadata, iso_region_rows("eu", [0]), [String("id")]
    )
    assert_equal(m.check.level, ISOLATION_SERIALIZABLE)
    a.metadata.properties[PROP_MERGE_ISOLATION] = ISOLATION_SNAPSHOT
    var m2 = plan_merge_on(
        a.io, a.metadata, iso_region_rows("eu", [0]), [String("id")]
    )
    assert_equal(m2.check.level, ISOLATION_SNAPSHOT)
    # And the stale table's own `update` lands past a matching append.
    var stale = w.load()
    iso_act(w, ISO_B_APPEND_MATCH, True)
    assert_equal(stale.update(ISO_A_DELETE, '{"id":1000}'), 1)


# ── isolation levels against Java (#141) ────────────────────────────────────
# tests/fixtures/isolation_oracle.tsv holds what the Java Iceberg library
# (tools/isolation_oracle/IsolationOracle.java, with the validations Spark
# turns on) decides for each two-writer case: A plans a delete, update,
# merge, overwrite or dynamic partition overwrite on the seed table (the
# `iso_setup` one: ids 0..9, then 10..19), B commits one of twelve changes,
# then A commits — accepted, or refused by a validation. Here the same cases
# run through iceberg.mojo, without a catalog: B's change and A's are
# prepared on the seed metadata (`apply_planned`), so each table is seeded
# once and every case is one validation. Where iceberg.mojo knowingly differs
# from Java the fixture's `expect` column says so and `note` names the reason,
# which the fixture's header explains: the one there is, `merge_filter`, is
# the MERGE conflict-detection filter (Spark's `true`, iceberg.mojo's source
# keys). Regenerate the fixture with `bash tools/isolation_oracle/run.sh`.

from iceberg.delete import write_rows
from iceberg.isolation import apply_planned

comptime ORACLE_FIXTURE = String("tests/fixtures/isolation_oracle.tsv")


def oracle_b_metadata(
    io: FileIO, m0: TableMetadata, action: String, partitioned: Bool
) raises -> TableMetadata:
    """The table metadata after writer B's `action` on `m0`."""
    if action.startswith("append_"):
        var batch: RecordBatch
        if action == "append_eu_1_2":
            batch = iso_region_rows("eu", [1, 2])
        elif action == "append_us_1_2":
            batch = iso_region_rows("us", [1, 2])
        elif action == "append_eu_100_101":
            batch = iso_region_rows("eu", [100, 101])
        elif action == "append_eu_500":
            batch = iso_region_rows("eu", [500])
        elif action == "append_eu_501":
            batch = iso_region_rows("eu", [501])
        else:
            raise Error("unknown action " + action)
        var files = write_rows(io, m0, iso_one(batch^))
        return prepare_append(
            io, m0, files^, Dict[String, String]()
        ).metadata.copy()
    var mode = MODE_MERGE_ON_READ
    if action.startswith("cow_"):
        mode = MODE_COPY_ON_WRITE
    var filter_dsl: String
    if action.endswith("row5"):
        filter_dsl = '["=","id",5]'
    elif action.endswith("row10"):
        filter_dsl = '["=","id",10]'
    elif action.endswith("row11"):
        filter_dsl = '["=","id",11]'
    elif action == "drop_target_file":
        mode = MODE_COPY_ON_WRITE
        if partitioned:
            filter_dsl = '["and",["=","region","eu"],["<","id",9]]'
        else:
            filter_dsl = '["<","id",10]'
    else:
        raise Error("unknown action " + action)
    var planned = plan_delete_where(
        io, m0, filter_dsl, mode, ISOLATION_SNAPSHOT
    )
    return apply_planned(io, m0, planned).metadata.copy()


def oracle_plan_a(
    io: FileIO,
    m0: TableMetadata,
    op: String,
    mode: String,
    level: String,
) raises -> PlannedChange:
    """Writer A's change, planned on `m0`: the operations
    `IsolationOracle.writerA` mirrors."""
    if op == "delete":
        return plan_delete_where(io, m0, ISO_A_DELETE, mode, level)
    if op == "update":
        return plan_update_where(
            io, m0, ISO_A_DELETE, '{"id":1000}', mode, level
        )
    if op == "merge_id":
        return plan_merge_on(
            io, m0, iso_region_rows("eu", [0, 500]), [String("id")], mode, level
        )
    if op == "merge_id_region":
        var schema = Schema.parse(ISO_SCHEMA)
        var ids = ColumnBuilder.of(schema, 1)
        var region = ColumnBuilder.of(schema, 2)
        ids.add(Datum.long_(0))
        region.add(Datum.string_("eu"))
        ids.add(Datum.long_(501))
        region.add(Datum.string_("us"))
        return plan_merge_on(
            io,
            m0,
            batch_of([ids^, region^]),
            [String("id"), String("region")],
            mode,
            level,
        )
    var fresh = iso_one(iso_region_rows("eu", [200, 201]))
    if op == "overwrite":
        return plan_overwrite(io, m0, fresh, ISO_A_OVERWRITE, level)
    if op == "dynamic_overwrite":
        return plan_dynamic_partition_overwrite(io, m0, fresh, level)
    raise Error("unknown operation " + op)


def oracle_outcome(
    io: FileIO, after_b: TableMetadata, planned: PlannedChange
) raises -> String:
    try:
        _ = apply_planned(io, after_b, planned)
    except e:
        if not is_validation_failure(e):
            raise e^
        return String("refuse")
    return String("accept")


def test_isolation_matches_java() raises:
    """Every case of the fixture, through iceberg.mojo: it must decide as
    the fixture's `expect` says (Java's outcome, or a named known
    difference), and always as Java does given iceberg.mojo's own
    conflict-detection filter (`java_mojo_filter`)."""
    var lines = open(ORACLE_FIXTURE, "r").read().split("\n")
    var rows = List[List[String]]()
    var header = List[String]()
    for k in range(len(lines)):
        var line = String(lines[k])
        if line == "" or line.startswith("#"):
            continue
        var cells = List[String]()
        for c in line.split("\t"):
            cells.append(String(c))
        if len(header) == 0:
            header = cells^
            continue
        rows.append(cells^)
    assert_true(len(rows) > 500, "the fixture has its cases")
    var col = Dict[String, Int]()
    for k in range(len(header)):
        col[header[k]] = k

    var mismatches = List[String]()
    var checked = 0
    for layout in [String("partitioned"), String("unpartitioned")]:
        for v in [2, 3]:
            var partitioned = layout == "partitioned"
            var name = "oracle_" + String(layout[byte=0]) + String(v)
            var w = iso_setup(ISO_FS, name, v, partitioned)
            var t = w.load()
            var after_b = Dict[String, TableMetadata]()
            var plans = Dict[String, PlannedChange]()
            for r in range(len(rows)):
                ref row = rows[r]
                if row[col["layout"]] != layout or row[
                    col["version"]
                ] != "v" + String(v):
                    continue
                var b = row[col["b"]]
                var plan_key = (
                    row[col["op"]]
                    + " "
                    + row[col["mode"]]
                    + " "
                    + row[col["level"]]
                )
                if b not in after_b:
                    after_b[b] = oracle_b_metadata(
                        t.io, t.metadata, b, partitioned
                    )
                if plan_key not in plans:
                    var mode = row[col["mode"]]
                    plans[plan_key] = oracle_plan_a(
                        t.io,
                        t.metadata,
                        row[col["op"]],
                        String("") if mode == "-" else mode,
                        row[col["level"]],
                    )
                var got = oracle_outcome(t.io, after_b[b], plans[plan_key])
                var java = row[col["java"]]
                var same_filter = row[col["java_mojo_filter"]]
                var want = row[col["expect"]]
                var note = row[col["note"]]
                checked += 1
                # A known difference is named, and is only ever the filter.
                if note == "-":
                    assert_equal(want, java, plan_key + " " + b)
                else:
                    assert_equal(note, "merge_filter", plan_key + " " + b)
                    assert_equal(want, same_filter, plan_key + " " + b)
                if got != want or got != same_filter:
                    mismatches.append(
                        plan_key
                        + " "
                        + layout
                        + " v"
                        + String(v)
                        + " after "
                        + b
                        + ": iceberg.mojo "
                        + got
                        + ", expected "
                        + want
                        + " (java "
                        + java
                        + ", java_mojo_filter "
                        + same_filter
                        + ")"
                    )
    for k in range(len(mismatches)):
        print("  ", mismatches[k])
    assert_equal(checked, len(rows), "every case ran")
    assert_equal(len(mismatches), 0, "cases that differ from the fixture")


# ── Spark-written tables (tools/spark_oracle) ──────────────────────────────
from iceberg.stats import read_column_sketch

comptime SPARK_FIXTURES = FIXTURES + "/spark"


def _spark_fixture(name: String) raises -> Table:
    """A table Spark 4.1 and Iceberg 1.12 wrote at the neutral location
    `expected.json` records, read from tests/fixtures/spark."""
    var want = parse_json(read_file(SPARK_FIXTURES + "/expected.json"))
    var io = FileIO.local()
    io.rebase(want.req_string(want.root, "warehouse"), SPARK_FIXTURES)
    return Table.load(SPARK_FIXTURES + "/" + name, io^)


def _same_json(got: String, want: String) raises -> Bool:
    """Equal as JSON values: both through our parser and printer, so that
    Spark's `1.0E300` and our `1e+300` agree."""
    return parse_json(got).dump_root() == parse_json(want).dump_root()


def test_spark_shredded_variant_table_reads_as_spark_reads_it() raises:
    """A v3 table Spark wrote with `write.parquet.shred-variants`: the
    top-level variant shredded (int64, string, double and list paths, the
    rest in the residual value), variants in a struct and a list, and a
    row deleted by a deletion vector. Every cell is what Spark read."""
    var t = _spark_fixture(String("variant_shredded"))
    var want = parse_json(read_file(SPARK_FIXTURES + "/expected.json"))
    var rows_node = want.get(want.root, "variant_shredded")
    var rows = t.scan().to_table()
    assert_equal(rows.num_rows(), want.size(rows_node))
    var by_id = Dict[Int64, Int]()
    for r in range(rows.num_rows()):
        by_id[rows.value(r, 0).i] = r
    for k in range(want.size(rows_node)):
        var w = want.at(rows_node, k)
        var id = want.req_int(w, "id")
        assert_true(id in by_id, "missing id " + String(id))
        var r = by_id[id]
        var label = "id " + String(id)
        var v = want.get(w, "v")
        if want.is_null(v):
            assert_false(rows.value(r, 1).valid, label + ": v")
        else:
            assert_true(_same_json(rows.cell(r, 1), want.as_string(v)), label)
        if want.as_bool(want.get(w, "s_null")):
            assert_false(rows.value(r, 2).valid, label + ": s")
        else:
            var s = parse_json(rows.cell(r, 2))
            var inner = want.get(w, "inner")
            if want.is_null(inner):
                assert_true(s.is_null(s.get(s.root, "inner")), label)
            else:
                assert_equal(
                    s.dump(s.get(s.root, "inner")),
                    parse_json(want.as_string(inner)).dump_root(),
                    label + ": s.inner",
                )
            assert_equal(
                s.dump(s.get(s.root, "n")),
                want.dump(want.get(w, "n")),
                label + ": s.n",
            )
        var l = want.get(w, "l")
        if want.is_null(l):
            assert_false(rows.value(r, 3).valid, label + ": l")
        else:
            assert_true(_same_json(rows.cell(r, 3), want.as_string(l)), label)


def test_spark_theta_statistics_decode_to_sparks_estimates() raises:
    """Statistics Spark's `compute_table_stats` wrote: `column_ndv` is its
    `ndv` and our decoder reports Java's estimate, retained count and theta,
    for an estimation-mode long (Spark's Alpha sketch), a string, a date, a
    decimal and a uuid (which Spark hashes as text)."""
    var t = _spark_fixture(String("theta"))
    var want = parse_json(read_file(SPARK_FIXTURES + "/expected.json"))
    var theta = want.get(want.root, "theta")
    assert_equal(want.size(theta), 5)
    for k in range(want.size(theta)):
        var name = want.key_at(theta, k)
        var w = want.at(theta, k)
        assert_equal(t.column_ndv(name), want.req_int(w, "ndv"), name)
        var c = read_column_sketch(t.io, t.metadata, name)
        assert_equal(c.num_retained(), Int(want.req_int(w, "retained")), name)
        assert_equal(Int64(c.theta), want.req_int(w, "theta"), name)
        var est = Float64(want.req_string(w, "estimate"))
        assert_true(abs(c.estimate() - est) <= est * 1e-12, name)


# ── Table statistics through the SQL and Glue catalogs (#120) ─────────────


def _sql_catalog_compute_table_stats_on(backend: String) raises:
    """`set-statistics` through the guarded swap: the entry lands in the
    metadata the catalog row names, `column_ndv` reads it back, a later
    snapshot gets its own, and recomputing one replaces it."""
    var cat = fresh_sql_catalog("stats", backend)
    cat.create_namespace("db")
    var schema = Schema.parse(WRITE_SCHEMA)
    var created = cat.create_table("db", "t", schema)
    with assert_raises(contains="no snapshot"):
        _ = cat.compute_table_stats("db", "t")
    assert_equal(
        cat.load_table("db", "t").metadata_location,
        created.metadata_location,
        "a refused computation commits nothing",
    )
    var first = List[RecordBatch]()
    first.append(write_batch(schema, 0, 40))
    _ = cat.append("db", "t", first)

    var cols: List[String] = ["id", "region", "ok"]
    var t = cat.compute_table_stats("db", "t", cols)
    assert_equal(len(t.metadata.statistics), 1)
    ref entry = t.metadata.statistics[0]
    assert_equal(entry.snapshot_id, t.metadata.current_snapshot_id)
    assert_equal(len(entry.blob_metadata), 3)
    var back = cat.load_table("db", "t")
    assert_equal(back.metadata_location, t.metadata_location)
    assert_equal(len(back.metadata.statistics), 1)
    assert_equal(
        back.metadata.statistics[0].statistics_path, entry.statistics_path
    )
    assert_equal(
        back.metadata.statistics[0].file_size_in_bytes,
        Int64(back.io.length(entry.statistics_path)),
    )
    assert_equal(back.column_ndv("id"), 40)
    assert_equal(back.column_ndv("region"), 5)
    assert_equal(back.column_ndv("ok"), 2)
    assert_equal(back.column_ndv("amount"), -1, "not sketched")

    # A second snapshot gets its own file; the first one's entry stays.
    var second = List[RecordBatch]()
    second.append(write_batch(schema, 40, 20))
    _ = cat.append("db", "t", second)
    var t2 = cat.compute_table_stats("db", "t")
    assert_equal(len(t2.metadata.statistics), 2)
    var back2 = cat.load_table("db", "t")
    assert_equal(len(back2.metadata.statistics), 2)
    assert_equal(back2.column_ndv("id"), 60)
    assert_equal(back2.column_ndv("amount"), 45, "every column by default")

    # The same snapshot again: its entry is replaced, not added.
    var id_only: List[String] = ["id"]
    var t3 = cat.compute_table_stats("db", "t", id_only)
    assert_equal(len(t3.metadata.statistics), 2)
    var back3 = cat.load_table("db", "t")
    assert_equal(back3.column_ndv("id"), 60)
    assert_equal(back3.column_ndv("region"), -1, "only id this time")


def test_sql_catalog_compute_table_stats() raises:
    for backend in sql_catalog_backends():
        _sql_catalog_compute_table_stats_on(backend)


def test_glue_compute_table_stats_retries_a_conflict() raises:
    """Through the Glue mock, on a `conflict_once` table (renamed into place,
    so the append before it does not use up the rigged conflict): the first
    `UpdateTable` loses to "another writer", the retry lands, and the
    refused attempt's statistics file is deleted again."""
    if getenv("ICEBERG_TEST_GLUE", "") == "":
        print("  (skipped: no ICEBERG_TEST_GLUE)")
        return
    var cat = iso_glue_catalog()
    var ns = iso_unique("stats_")
    cat.create_namespace(ns)
    var schema = Schema.parse(WRITE_SCHEMA)
    _ = cat.create_table(ns, "t", schema)
    var b = List[RecordBatch]()
    b.append(write_batch(schema, 0, 30))
    _ = cat.append(ns, "t", b)
    _ = cat.rename_table(ns, "t", ns, "conflict_once_s")
    var before = cat.get_glue_table(ns, "conflict_once_s")

    var cols: List[String] = ["id", "region"]
    var t = cat.compute_table_stats(ns, "conflict_once_s", cols)
    assert_equal(len(t.metadata.statistics), 1)
    var g = cat.get_glue_table(ns, "conflict_once_s")
    assert_equal(g.version_id, String(Int(before.version_id) + 2))
    assert_equal(g.metadata_location(), t.metadata_location)
    var back = cat.load_table(ns, "conflict_once_s")
    assert_equal(len(back.metadata.statistics), 1)
    assert_equal(back.column_ndv("id"), 30)
    assert_equal(back.column_ndv("region"), 5)
    var names = back.io.list_names(back.metadata.location + "/metadata")
    var stats_files = 0
    for k in range(len(names)):
        if names[k].endswith(".stats"):
            stats_files += 1
    assert_equal(stats_files, 1, "the refused attempt's file is gone")


# ── Theta sketches in serial version 4 (#120) ─────────────────────────────
from iceberg.theta import CompactThetaSketch, ThetaSketch, theta_union

comptime THETA_V4_FIXTURES = FIXTURES + "/theta_v4"


def _theta_fixture(name: String) raises -> List[UInt8]:
    return FileIO.local().read_all(THETA_V4_FIXTURES + "/" + name)


def test_theta_v4_decodes_as_datasketches_wrote_it() raises:
    """Compressed (serial version 4) sketches DataSketches wrote — the C++
    library, with datasketches-java writing the same bytes (see
    tools/theta_v4/make_fixtures.py): each decodes to the library's own
    retained count, theta and estimate, holds exactly the hashes of the
    version 3 form of the same sketch, and re-serializes to that version 3
    form byte for byte."""
    var want = parse_json(read_file(THETA_V4_FIXTURES + "/expected.json"))
    var cases = want.get(want.root, "sketches")
    assert_equal(want.size(cases), 5)
    var saw_estimation = False
    for k in range(want.size(cases)):
        var w = want.at(cases, k)
        var name = want.req_string(w, "name")
        var v4 = _theta_fixture(name + ".v4.bin")
        var v3 = _theta_fixture(name + ".v3.bin")
        assert_equal(Int(v4[1]), 4, name)
        var c = CompactThetaSketch.deserialize(Span(v4))
        var plain = CompactThetaSketch.deserialize(Span(v3))
        assert_false(c.empty, name)
        assert_equal(c.num_retained(), Int(want.req_int(w, "retained")), name)
        assert_equal(Int64(c.theta), want.req_int(w, "theta"), name)
        assert_equal(c.estimate(), Float64(want.req_string(w, "estimate")))
        assert_equal(c.num_retained(), plain.num_retained(), name)
        for i in range(c.num_retained()):
            assert_equal(c.entries[i], plain.entries[i], name)
        var out = c.serialize()
        assert_equal(len(out), len(v3), name)
        for i in range(len(v3)):
            assert_equal(out[i], v3[i], name)
        if c.is_estimation_mode():
            saw_estimation = True
    assert_true(saw_estimation, "one case keeps theta in its preamble")


def test_theta_v4_unions_with_our_sketches() raises:
    """A decoded version 4 sketch merges like any other: longs 0..99 from
    DataSketches with longs 50..149 sketched here is exactly 150."""
    var theirs = CompactThetaSketch.deserialize(
        Span(_theta_fixture("longs_100.v4.bin"))
    )
    var ours = ThetaSketch()
    for i in range(50, 150):
        var b = List[UInt8]()
        for k in range(8):
            b.append(UInt8((UInt64(i) >> UInt64(8 * k)) & 0xFF))
        ours.update(Span(b))
    var u = theta_union(theirs, ours.compact())
    assert_equal(u.num_retained(), 150)
    assert_equal(u.estimate(), 150.0)


def test_theta_v4_refuses_what_it_cannot_read() raises:
    var good = _theta_fixture("longs_100.v4.bin")
    var short = List[UInt8]()
    for k in range(len(good) - 1):
        short.append(good[k])
    with assert_raises(contains="claims"):
        _ = CompactThetaSketch.deserialize(Span(short))
    var no_bits = good.copy()
    no_bits[3] = 0
    with assert_raises(contains="entries"):
        _ = CompactThetaSketch.deserialize(Span(no_bits))
    var count = good.copy()
    count[4] = 5
    with assert_raises(contains="entry count"):
        _ = CompactThetaSketch.deserialize(Span(count))
    var seeded = good.copy()
    seeded[6] = 0
    with assert_raises(contains="seed hash"):
        _ = CompactThetaSketch.deserialize(Span(seeded))
