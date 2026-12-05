"""Theta sketches and table statistics. Run by `pixi run test` (tests/run_tests.sh).

Every expected hash, byte string and estimate below was produced by an
independent implementation, never by this one: MurmurHash3 by the `mmh3`
Python package, and sketches, unions and their bytes by Apache DataSketches'
own Python bindings (`datasketches` 5.2.0, which wrap datasketches-cpp) —
`update_theta_sketch(12)`, `.compact().serialize()`, `theta_union(12)`.
`tools/verify_theta.py` (`pixi run verify-theta`) repeats the comparison
byte for byte in both directions, and over a table's statistics file.
"""

from std.os import getenv, makedirs
from std.testing import (
    TestSuite,
    assert_equal,
    assert_false,
    assert_raises,
    assert_true,
)

from parquet import RecordBatch

from iceberg.batch import ColumnBuilder, NestedBuilder, batch_of_columns
from iceberg.catalog.filesystem import FilesystemCatalog
from iceberg.catalog.rest import RestCatalog, RestCatalogConfig
from iceberg.io import FileIO
from iceberg.puffin import (
    BLOB_THETA_V1,
    NDV_PROPERTY,
    PuffinFile,
    PuffinWriter,
    read_theta_sketch,
)
from iceberg.schema import Schema
from iceberg.stats import (
    column_ndv,
    read_column_sketch,
    sketch_bytes,
)
from iceberg.theta import (
    CompactThetaSketch,
    MAX_THETA,
    ThetaSketch,
    ThetaUnion,
    murmur3_x64_128,
    seed_hash,
    theta_hash,
    theta_union,
)
from iceberg.values import Datum


def _hex(b: List[UInt8]) -> String:
    comptime H = "0123456789abcdef"
    var out = String("")
    for k in range(len(b)):
        out += String(H[byte=Int(b[k] >> 4)])
        out += String(H[byte=Int(b[k] & 15)])
    return out^


def _le8(v: Int64) -> List[UInt8]:
    var out = List[UInt8]()
    var u = UInt64(v)
    for k in range(8):
        out.append(UInt8((u >> UInt64(8 * k)) & 0xFF))
    return out^


def _longs(start: Int, end: Int) -> ThetaSketch:
    """What `update_theta_sketch.update(int)` does: eight little-endian
    bytes, which is also Iceberg's single-value form of a `long`."""
    var s = ThetaSketch()
    for i in range(start, end):
        var b = _le8(Int64(i))
        s.update(Span(b))
    return s^


def _strings(values: List[String]) -> ThetaSketch:
    var s = ThetaSketch()
    for k in range(len(values)):
        s.update(values[k].as_bytes())
    return s^


def test_murmur3_x64_128_matches_mmh3() raises:
    """Every tail length class: none, under 8, 8, 9-15, whole blocks, and
    blocks plus a tail. `mmh3.hash64(data[:n], 9001, signed=False)`."""
    var data = List[UInt8]()
    for k in range(1, 40):
        data.append(UInt8(k))
    var ns: List[Int] = [0, 1, 7, 8, 9, 15, 16, 17, 31, 33]
    var h1: List[UInt64] = [
        0x1E70A32266491BB9,
        0x07D0803C66013EC8,
        0xE2358D20FB9ACE83,
        0x561FBC020620A21D,
        0xE462E43AD4C0909B,
        0x34408943F07C0F10,
        0x44C230DB0FE36D00,
        0x913423C3BE37E3FA,
        0x7F5E38789477756E,
        0x84CD17BB99C8436A,
    ]
    var h2: List[UInt64] = [
        0x609736B252406B94,
        0x927863C2EEFD6912,
        0xC147B3E9B64F09F9,
        0xF1F67D627E2984AF,
        0xB4F56541B74EE1A2,
        0x517AF4ED9AD1DA86,
        0x2C7B622EABC39339,
        0x3D67C268BC81226F,
        0xEF290E8695DFA533,
        0x865A46C1956862EC,
    ]
    for k in range(len(ns)):
        var h = murmur3_x64_128(Span(data)[0 : ns[k]], 9001)
        assert_equal(h[0], h1[k], "h1 of " + String(ns[k]) + " bytes")
        assert_equal(h[1], h2[k], "h2 of " + String(ns[k]) + " bytes")


def test_seed_hash_of_the_default_seed() raises:
    # mmh3.hash64(struct.pack('<q', 9001), 0)[0] == 0x6a610d2ca45a93cc
    assert_equal(Int(seed_hash()), 0x93CC)


def test_compact_bytes_match_datasketches() raises:
    """Empty, single item and exact mode, byte for byte."""
    assert_equal(_hex(ThetaSketch().compact().serialize()), "01030300001ecc93")
    var one: List[String] = ["a"]
    assert_equal(
        _hex(_strings(one).compact().serialize()),
        "01030300001acc9317c11d528507017b",
    )
    var two: List[String] = ["a", "b"]
    assert_equal(
        _hex(_strings(two).compact().serialize()),
        "02030300001acc930200000000000000857f40b689c7e53417c11d528507017b",
    )
    # An empty value is not an update, so the sketch stays empty.
    var blank: List[String] = [""]
    var s = _strings(blank)
    assert_true(s.compact().empty)


def test_estimation_mode_matches_datasketches() raises:
    """10,000 distinct longs at lg_k 12: the table is rebuilt to 4096 once
    it passes 7680 entries, and keeps filling below the new theta."""
    var c = _longs(0, 10000).compact()
    assert_equal(c.num_retained(), 5324)
    assert_true(c.is_estimation_mode())
    assert_equal(c.estimate(), 10013.156953213305)
    assert_equal(c.ndv(), 10013)
    var b = c.serialize()
    assert_equal(len(b), 42616)
    var head = List[UInt8]()
    for k in range(24):
        head.append(b[k])
    assert_equal(_hex(head), "03030300001acc93cc1400000000000088db099599c20e44")


def test_deserialize_round_trip_and_java_forms() raises:
    var c = _longs(0, 10000).compact()
    var back = CompactThetaSketch.deserialize(Span(c.serialize()))
    assert_equal(back.theta, c.theta)
    assert_equal(back.num_retained(), c.num_retained())
    assert_equal(back.estimate(), c.estimate())
    assert_equal(_hex(back.serialize()), _hex(c.serialize()))
    # Java's empty compact sketch carries no seed hash.
    var java_empty: List[UInt8] = [1, 3, 3, 0, 0, 0x1E, 0, 0]
    var e = CompactThetaSketch.deserialize(Span(java_empty))
    assert_true(e.empty)
    assert_equal(e.estimate(), 0.0)
    # Java's single-item sketch sets the single-item flag (0x20).
    var java_one: List[UInt8] = [
        1, 3, 3, 0, 0, 0x3A, 0xCC, 0x93,
        0x17, 0xC1, 0x1D, 0x52, 0x85, 0x07, 0x01, 0x7B,
    ]  # fmt: skip
    var one = CompactThetaSketch.deserialize(Span(java_one))
    assert_equal(one.num_retained(), 1)
    assert_equal(one.entries[0], theta_hash("a".as_bytes()))


def test_deserialize_refuses_what_it_cannot_read() raises:
    var b = _longs(0, 100).compact().serialize()
    var v4 = b.copy()
    v4[1] = 4
    with assert_raises(contains="serial version 4"):
        _ = CompactThetaSketch.deserialize(Span(v4))
    var seeded = b.copy()
    seeded[6] = 0
    with assert_raises(contains="seed hash"):
        _ = CompactThetaSketch.deserialize(Span(seeded))
    var short = List[UInt8]()
    for k in range(40):
        short.append(b[k])
    with assert_raises(contains="claims"):
        _ = CompactThetaSketch.deserialize(Span(short))


def test_union_matches_datasketches() raises:
    # theta_union(12) of longs [0, 10000) and [5000, 15000).
    var u = theta_union(
        _longs(0, 10000).compact(), _longs(5000, 15000).compact()
    )
    assert_equal(u.num_retained(), 4096)
    assert_equal(u.theta, 2534295261227932696)
    assert_equal(u.estimate(), 14907.075920053718)
    var a: List[String] = ["a", "b", "c"]
    var b: List[String] = ["c", "d"]
    var small = ThetaUnion()
    small.update(_strings(a).compact())
    small.update(ThetaSketch().compact())
    small.update(_strings(b).compact())
    assert_equal(
        _hex(small.result().serialize()),
        (
            "02030300001acc930400000000000000b70c6ee5a8af4008857f40b689c7e534"
            "e05f35ed751d007317c11d528507017b"
        ),
    )
    assert_equal(small.result().theta, MAX_THETA)
    assert_true(ThetaUnion().result().empty)


def test_decimal_sketch_bytes_are_minimal() raises:
    """`BigDecimal.unscaledValue().toByteArray()`: no redundant sign bytes,
    whatever width the column was read at."""
    var wide: List[UInt8] = [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x80]
    assert_equal(_hex(sketch_bytes(Datum.decimal_(wide^, 10, 2))), "0080")
    var neg: List[UInt8] = [0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x85]
    assert_equal(_hex(sketch_bytes(Datum.decimal_(neg^, 10, 2))), "85")
    var zero: List[UInt8] = [0, 0, 0, 0]
    assert_equal(_hex(sketch_bytes(Datum.decimal_(zero^, 10, 2))), "00")
    assert_equal(_hex(sketch_bytes(Datum.int_(1))), "01000000")


def test_puffin_theta_blob_round_trip() raises:
    """Written ZSTD-compressed, LZ4-compressed and plain; read back through
    the footer, decompressed, with the `ndv` property next to it."""
    var dir = String("build/theta-tests")
    makedirs(dir, exist_ok=True)
    var io = FileIO.local()
    var c = _longs(0, 10000).compact()
    var w = PuffinWriter()
    _ = w.add_theta_sketch(7, 11, 3, c)
    _ = w.add_theta_sketch(8, 11, 3, c, String("lz4"))
    _ = w.add_theta_sketch(9, 11, 3, c, String(""))
    var path = dir + "/sketches.puffin"
    io.write_all(path, Span(w.finish()))
    var pf = PuffinFile.open(io, path)
    assert_equal(len(pf.blobs), 3)
    assert_equal(pf.blobs[0].compression_codec, "zstd")
    assert_equal(pf.blobs[1].compression_codec, "lz4")
    assert_equal(pf.blobs[2].compression_codec, "")
    for k in range(3):
        ref b = pf.blobs[k]
        assert_equal(b.type, BLOB_THETA_V1)
        assert_equal(b.fields[0], 7 + k)
        assert_equal(b.snapshot_id, 11)
        assert_equal(b.sequence_number, 3)
        assert_equal(b.property(NDV_PROPERTY), "10013")
        var back = read_theta_sketch(io, path, b)
        assert_equal(_hex(back.serialize()), _hex(c.serialize()))


comptime STATS_SCHEMA = String(
    '{"schema-id":0,"type":"struct","fields":['
    '{"id":1,"name":"id","required":true,"type":"long"},'
    '{"id":2,"name":"region","required":false,"type":"string"},'
    '{"id":3,"name":"day","required":false,"type":"date"},'
    '{"id":4,"name":"tags","required":false,"type":'
    '{"type":"list","element-id":5,"element":"string",'
    '"element-required":false}}]}'
)


def _stats_batch(schema: Schema, start: Int, n: Int) raises -> RecordBatch:
    var ids = ColumnBuilder.of(schema, 1)
    var region = ColumnBuilder.of(schema, 2)
    var day = ColumnBuilder.of(schema, 3)
    var tags = NestedBuilder.of(schema, 4)
    for k in range(n):
        var i = start + k
        ids.add(Datum.long_(Int64(i)))
        if i % 7 == 0:
            region.add_null()
        else:
            region.add(Datum.string_("r" + String(i % 13)))
        day.add(Datum.integral(day.kind, Int64(19000 + i % 30)))
        tags.add(String('["t') + String(i % 3) + '"]')
    return batch_of_columns(
        [ids.build_tree(), region.build_tree(), day.build_tree(), tags.build()]
    )


def _fresh(root: String) raises -> FilesystemCatalog:
    var io = FileIO.local()
    try:
        var existing = io.list(root)
        for k in range(len(existing)):
            io.delete(existing[k])
    except:
        pass
    makedirs(root, exist_ok=True)
    return FilesystemCatalog.local(root)


def test_compute_table_stats_commits_a_statistics_file() raises:
    var catalog = _fresh("build/theta-tests/stats-fs")
    var full = Schema.parse(STATS_SCHEMA)
    var t = catalog.create_table(String("db"), String("t"), full)
    var schema = t.metadata.schema()
    var batches = List[RecordBatch]()
    batches.append(_stats_batch(schema, 0, 300))
    _ = t.append(batches)
    assert_equal(t.column_ndv(String("id")), -1, "no statistics yet")

    with assert_raises(contains="non-primitive"):
        var cols: List[String] = ["tags"]
        _ = t.compute_table_stats(cols)
    var stats = t.compute_table_stats()
    var snap = t.metadata.current_snapshot()
    assert_equal(stats.snapshot_id, snap.snapshot_id)
    assert_true(stats.statistics_path.endswith(".stats"))
    assert_equal(len(stats.blob_metadata), 3, "id, region, day; not the list")
    assert_equal(len(t.metadata.statistics), 1)

    # Back from disk: the committed metadata carries the entry.
    var again = catalog.load_table(String("db"), String("t"))
    assert_equal(len(again.metadata.statistics), 1)
    ref entry = again.metadata.statistics[0]
    assert_equal(entry.statistics_path, stats.statistics_path)
    assert_equal(
        entry.file_size_in_bytes,
        Int64(again.io.length(entry.statistics_path)),
    )
    assert_equal(again.column_ndv(String("id")), 300)
    assert_equal(again.column_ndv(String("region")), 13)
    assert_equal(again.column_ndv(String("day")), 30)

    # The sketch itself agrees with the property, and with one built here.
    var sk = read_column_sketch(again.io, again.metadata, String("id"))
    assert_equal(sk.ndv(), 300)
    assert_equal(
        _hex(sk.serialize()), _hex(_longs(0, 300).compact().serialize())
    )

    # Without the property in the table metadata, the footer's is used.
    var bare = again.metadata.copy()
    bare.statistics[0].blob_metadata[0].properties.clear()
    assert_equal(column_ndv(again.io, bare, String("id")), 300)


def test_expire_removes_the_statistics_of_an_expired_snapshot() raises:
    var catalog = _fresh("build/theta-tests/stats-expire")
    var t = catalog.create_table(
        String("db"), String("t"), Schema.parse(STATS_SCHEMA)
    )
    var schema = t.metadata.schema()
    var b1 = List[RecordBatch]()
    b1.append(_stats_batch(schema, 0, 50))
    _ = t.append(b1)
    var cols: List[String] = ["id"]
    var old = t.compute_table_stats(cols)
    var b2 = List[RecordBatch]()
    b2.append(_stats_batch(schema, 50, 50))
    _ = t.append(b2)
    var live = t.compute_table_stats(cols)
    assert_equal(len(t.metadata.statistics), 2)
    assert_equal(t.column_ndv(String("id")), 100)

    var result = t.expire_snapshots(-1, 1)
    assert_equal(len(result.expired), 1)
    assert_equal(len(result.deleted_statistics), 1)
    assert_equal(result.deleted_statistics[0], old.statistics_path)
    assert_false(t.io.exists(old.statistics_path), "the expired one is gone")
    assert_true(t.io.exists(live.statistics_path), "the live one stays")
    var again = catalog.load_table(String("db"), String("t"))
    assert_equal(len(again.metadata.statistics), 1)
    assert_equal(
        again.metadata.statistics[0].statistics_path, live.statistics_path
    )
    assert_equal(again.column_ndv(String("id")), 100)


def test_rest_compute_table_stats() raises:
    """`set-statistics` through the REST mock, which applies it to the
    metadata it serves back."""
    if getenv("ICEBERG_TEST_REST", "") == "":
        print("  (skipped: no ICEBERG_TEST_REST)")
        return
    var config = RestCatalogConfig(getenv("ICEBERG_TEST_REST", ""))
    config.with_token(getenv("ICEBERG_TEST_REST_TOKEN", "test-token"))
    var catalog = RestCatalog(config^, FileIO.local())
    catalog.connect()
    var name = String("theta_stats_a")
    var created = catalog.create_table(
        String("wr"), name, Schema.parse(STATS_SCHEMA)
    )
    var batches = List[RecordBatch]()
    batches.append(_stats_batch(created.metadata.schema(), 0, 120))
    _ = catalog.append(String("wr"), name, batches)
    var cols: List[String] = ["id", "region"]
    var t = catalog.compute_table_stats(String("wr"), name, cols)
    assert_equal(len(t.metadata.statistics), 1)
    var loaded = catalog.load_table(String("wr"), name)
    assert_equal(len(loaded.metadata.statistics), 1)
    assert_equal(
        loaded.metadata.statistics[0].snapshot_id,
        loaded.metadata.current_snapshot_id,
    )
    assert_equal(loaded.column_ndv(String("id")), 120)
    assert_equal(loaded.column_ndv(String("region")), 13)
    assert_equal(loaded.column_ndv(String("day")), -1, "not sketched")


def main() raises:
    TestSuite.discover_tests[__functions_in_module()]().run()
