"""Row-group pruning by bloom filters and dictionaries, and the filters we
write. Run by `pixi run test` (tests/run_tests.sh).

The rule under test: a row group may be dropped only when no row in it can
match. So nearly every test reads the same thing twice, with and without
pruning, and wants the same rows; the ones that count row groups say that
pruning happened at all.
"""

from std.os import getenv, makedirs
from std.testing import (
    TestSuite,
    assert_equal,
    assert_false,
    assert_raises,
    assert_true,
)

from parquet import (
    BloomFilterOptions,
    ParquetReader,
    ParquetWriter,
    RecordBatch,
    WriterOptions,
)
from parquet.schema import LeafColumn
from parquet_full import AllCodecs
from thrift import Type

from iceberg.batch import (
    ColumnBuilder,
    NestedBuilder,
    batch_of,
    batch_of_columns,
)
from iceberg.catalog.filesystem import FilesystemCatalog, Table
from iceberg.expressions import bind, parse_filter
from iceberg.io import FileIO, join_path
from iceberg.prune import GroupProbes, Probe, plan_probes, stored_forms, without
from iceberg.read import (
    META_POS,
    NameMapping,
    ScanOptions,
    open_data_file,
)
from iceberg.scan import TableScan
from iceberg.schema import Schema
from iceberg.transforms import PartitionSpec
from iceberg.types import (
    P_BINARY,
    P_DATE,
    P_DECIMAL,
    P_DOUBLE,
    P_FIXED,
    P_FLOAT,
    P_INT,
    P_LONG,
    P_STRING,
    P_TIME,
    P_TIMESTAMP,
    P_TIMESTAMPTZ,
    P_TIMESTAMP_NS,
    P_UUID,
)
from iceberg.update_schema import UpdateSchema
from iceberg.util import now_ms
from iceberg.values import Datum
from iceberg.write import (
    WriteOptions,
    align_batch,
    bloom_filter_leaves,
    data_file_from_parquet,
    write_parquet,
)
from objectstore.ranges import ByteRange

comptime FIXTURES = String("tests/fixtures/")
comptime ROOT = String("build/prune-warehouse")
comptime BLOOM = String("write.parquet.bloom-filter-enabled.column.")

comptime TYPES_SCHEMA = String(
    '{"schema-id":0,"type":"struct","fields":['
    '{"id":1,"name":"l","required":false,"type":"long"},'
    '{"id":2,"name":"i","required":false,"type":"int"},'
    '{"id":3,"name":"f","required":false,"type":"float"},'
    '{"id":4,"name":"d","required":false,"type":"double"},'
    '{"id":5,"name":"s","required":false,"type":"string"},'
    '{"id":6,"name":"b","required":false,"type":"binary"},'
    '{"id":7,"name":"u","required":false,"type":"uuid"},'
    '{"id":8,"name":"x","required":false,"type":"fixed[5]"},'
    '{"id":9,"name":"day","required":false,"type":"date"},'
    '{"id":10,"name":"t","required":false,"type":"time"},'
    '{"id":11,"name":"ts","required":false,"type":"timestamp"},'
    '{"id":12,"name":"tz","required":false,"type":"timestamptz"},'
    '{"id":13,"name":"tn","required":false,"type":"timestamp_ns"},'
    '{"id":14,"name":"d9","required":false,"type":"decimal(9,2)"},'
    '{"id":15,"name":"d18","required":false,"type":"decimal(18,4)"},'
    '{"id":16,"name":"d38","required":false,"type":"decimal(38,3)"}]}'
)
comptime N_TYPES = 16
comptime GROUP_ROWS = 600


def _mix(i: Int) -> UInt64:
    """A value with no order in `i`, so min/max of any row group straddle all
    the others."""
    var x = UInt64(i + 1) * 0x9E3779B97F4A7C15
    x ^= x >> 29
    x *= 0xBF58476D1CE4E5B9
    return x ^ (x >> 32)


def _bytes_of(v: UInt64, n: Int) -> List[UInt8]:
    var out = List[UInt8]()
    for k in range(n):
        out.append(UInt8((v >> UInt64(8 * (k % 8))) & 0xFF) ^ UInt8(k // 8))
    return out^


def _value(column: Int, i: Int) raises -> Datum:
    """The `i`th value of a column of `TYPES_SCHEMA`, distinct for each `i`
    and negative for about half of them."""
    var x = _mix(i)
    var small = Int64(x % 2_000_000_011) - 1_000_000_005
    if column == 1:
        return Datum.long_(Int64(x))
    if column == 2:
        return Datum.int_(small)
    if column == 3:
        return Datum.float_(Float64(Float32(Float64(small) / 7)))
    if column == 4:
        return Datum.double_(Float64(small) / 7)
    if column == 5:
        return Datum.string_(String("é" if i % 3 == 0 else "k", x))
    if column == 6:
        return Datum.binary_(_bytes_of(x, 8 + i % 5))
    if column == 7:
        return Datum.uuid_(_bytes_of(x, 16))
    if column == 8:
        return Datum.fixed_(_bytes_of(x, 5))
    if column == 9:
        return Datum.integral(P_DATE, small % 700_000)
    if column == 10:
        return Datum.integral(P_TIME, Int64(x % 86_400_000_000))
    if column == 11:
        return Datum.integral(P_TIMESTAMP, small * 1_000_003)
    if column == 12:
        return Datum.integral(P_TIMESTAMPTZ, small * 1_000_003)
    if column == 13:
        return Datum.integral(P_TIMESTAMP_NS, small * 1_000_000_007)
    if column == 14:
        return Datum.decimal_int(small % 999_999_999, 9, 2)
    if column == 15:
        return Datum.decimal_int(small * 900_000_000, 18, 4)
    var wide = _bytes_of(x, 15)
    if len(wide) > 0:
        wide[0] = wide[0] | 1
    return Datum.decimal_(wide^, 38, 3)


def _null(i: Int) -> Bool:
    return i % 7 == 3


def _types_batch(schema: Schema, start: Int, n: Int) raises -> RecordBatch:
    var cols = List[ColumnBuilder]()
    for c in range(1, N_TYPES + 1):
        var col = ColumnBuilder.of(schema, c)
        for i in range(start, start + n):
            if _null(i):
                col.add_null()
            else:
                col.add(_value(c, i))
        cols.append(col^)
    return batch_of(cols)


def _raw_file(
    batch: RecordBatch, columns: List[String], var opts: WriterOptions
) raises -> List[UInt8]:
    """A Parquet file straight from the Parquet writer, with a filter on each
    of `columns`, whatever `iceberg.write` thinks of them."""
    for c in columns:
        opts.bloom_filters.append(BloomFilterOptions(c))
    opts.row_group_size = GROUP_ROWS
    var w = ParquetWriter[AllCodecs](opts^)
    w.write_batch(batch.arena, batch.roots)
    return w^.finish()


def _all_names(schema: Schema) raises -> List[String]:
    var out = List[String]()
    for f in schema.columns():
        out.append(f.name)
    return out^


def _in_filter(
    r: ParquetReader[AllCodecs], g: Int, leaf: Int, d: Datum
) raises -> Bool:
    var forms = stored_forms(d, r.schema.leaves[leaf])
    assert_true(Bool(forms), "no stored form")
    var bf = r.bloom_filter(g, leaf)
    assert_true(Bool(bf), "no filter")
    for ref form in forms.value():
        if bf.value().might_contain_bytes(Span(form)):
            return True
    return False


# ── the bytes a value is stored as ──────────────────────────────────────────
def test_every_type_is_found_where_it_is() raises:
    """Every value of every type is in the filter of its row group, and hardly
    any is in the next one's: a wrong encoding fails one or the other."""
    var schema = Schema.parse(TYPES_SCHEMA)
    var batch = _types_batch(schema, 0, 3 * GROUP_ROWS)
    for ints in [False, True]:
        var opts = WriterOptions()
        # `INT32` / `INT64` decimals, as Iceberg Java and Spark write them.
        opts.store_decimal_as_integer = ints
        var r = ParquetReader[AllCodecs](
            _raw_file(batch, _all_names(schema), opts^)
        )
        assert_equal(r.num_row_groups(), 3)
        for c in range(1, N_TYPES + 1):
            var name = schema.name_of(c)
            var wrong = 0
            var probed = 0
            for i in range(3 * GROUP_ROWS):
                if _null(i):
                    continue
                var d = _value(c, i)
                var g = i // GROUP_ROWS
                assert_true(
                    _in_filter(r, g, c - 1, d),
                    String(name, " ", d, " was lost"),
                )
                probed += 1
                if _in_filter(r, (g + 1) % 3, c - 1, d):
                    wrong += 1
            assert_true(
                wrong < probed // 20,
                String(name, ": ", wrong, " of ", probed, " false positives"),
            )


def test_every_type_is_found_in_the_dictionary() raises:
    """The same against dictionaries, 100 values a row group."""
    var schema = Schema.parse(TYPES_SCHEMA)
    var cols = List[ColumnBuilder]()
    for c in range(1, N_TYPES + 1):
        var col = ColumnBuilder.of(schema, c)
        for i in range(2 * GROUP_ROWS):
            if _null(i):
                col.add_null()
            else:
                col.add(_value(c, i // GROUP_ROWS * 100 + i % 100))
        cols.append(col^)
    var batch = batch_of(cols)
    for ints in [False, True]:
        var opts = WriterOptions()
        opts.store_decimal_as_integer = ints
        var r = ParquetReader[AllCodecs](
            _raw_file(batch, List[String](), opts^)
        )
        for c in range(1, N_TYPES + 1):
            var name = schema.name_of(c)
            for g in range(2):
                assert_true(Bool(r.dictionary_range(g, c - 1)), name)
                for i in range(200):
                    var d = _value(c, i)
                    var forms = stored_forms(d, r.schema.leaves[c - 1])
                    var at = r.dictionary_range(g, c - 1).value()
                    var gp = GroupProbes(g)
                    gp.probes.append(
                        Probe(
                            0,
                            c - 1,
                            False,
                            at[0],
                            at[1],
                            forms.value().copy(),
                        )
                    )
                    var e = bind(
                        parse_filter(
                            '["=","' + name + '",' + d.to_json() + "]"
                        ),
                        schema,
                    )
                    gp.probes[0].node = e.root
                    assert_equal(
                        gp.might_match(e, r),
                        i // 100 == g,
                        String(name, " ", d, " in row group ", g),
                    )


def _leaf(r: ParquetReader[AllCodecs], k: Int) -> LeafColumn:
    return r.schema.leaves[k].copy()


def test_stored_forms_of_promoted_and_odd_values() raises:
    var schema = Schema.parse(TYPES_SCHEMA)
    var r = ParquetReader[AllCodecs](
        _raw_file(_types_batch(schema, 0, 10), List[String](), WriterOptions())
    )
    # An `int` file under a `long` column: 4 bytes, or not there at all.
    var forms = stored_forms(Datum.long_(-2), _leaf(r, 1)).value().copy()
    assert_equal(len(forms), 1)
    assert_equal(len(forms[0]), 4)
    assert_equal(forms[0][0], 0xFE)
    for v in [Int64(1) << 31, -(Int64(1) << 31) - 1, Int64(1) << 40]:
        assert_equal(len(stored_forms(Datum.long_(v), _leaf(r, 1)).value()), 0)
    # Not the other way round, which no evolution produces.
    assert_false(Bool(stored_forms(Datum.int_(1), _leaf(r, 0))))
    # A `float` file under a `double` column.
    var fl = stored_forms(Datum.double_(0.5), _leaf(r, 2)).value().copy()
    assert_equal(len(fl), 1)
    assert_equal(len(fl[0]), 4)
    # Both zeros, whichever is asked for; no NaN.
    for z in [0.0, -0.0]:
        for leaf in [2, 3]:
            var two = stored_forms(Datum.double_(z), _leaf(r, leaf))
            assert_equal(len(two.value()), 2)
            assert_true(
                two.value()[0][len(two.value()[0]) - 1]
                != two.value()[1][len(two.value()[1]) - 1]
            )
    var nan = 0.0 / Float64(len(forms) - 1)
    assert_false(Bool(stored_forms(Datum.double_(nan), _leaf(r, 3))))
    # A decimal at another scale, and one that does not fit the file's width.
    assert_false(Bool(stored_forms(Datum.decimal_int(1, 9, 3), _leaf(r, 13))))
    var narrow = _leaf(r, 13)
    narrow.type_length = 2
    for v in [Int64(127), 32767, -32768]:
        assert_equal(
            len(stored_forms(Datum.decimal_int(v, 9, 2), narrow).value()), 1
        )
    for v in [Int64(32768), -32769]:
        assert_equal(
            len(stored_forms(Datum.decimal_int(v, 9, 2), narrow).value()), 0
        )
    var var_width = _leaf(r, 13)
    var_width.physical = Type.BYTE_ARRAY.value
    assert_false(Bool(stored_forms(Datum.decimal_int(1, 9, 2), var_width)))
    # A repeated leaf, one inside a variant, a null, a fixed of another length.
    var repeated = _leaf(r, 0)
    repeated.max_rep = 1
    assert_false(Bool(stored_forms(Datum.long_(1), repeated)))
    var shredded = _leaf(r, 0)
    shredded.in_variant = True
    assert_false(Bool(stored_forms(Datum.long_(1), shredded)))
    assert_false(Bool(stored_forms(Datum.none(), _leaf(r, 0))))
    assert_false(Bool(stored_forms(Datum.fixed_(_bytes_of(1, 4)), _leaf(r, 7))))
    assert_false(Bool(stored_forms(Datum.bool_(True), _leaf(r, 1))))
    # Another unit, or `INT96`.
    var millis = _leaf(r, 10)
    millis.arrow.unit -= 1
    assert_false(Bool(stored_forms(Datum.integral(P_TIMESTAMP, 5), millis)))
    var int96 = _leaf(r, 12)
    int96.physical = Type.INT96.value
    assert_false(Bool(stored_forms(Datum.integral(P_TIMESTAMP_NS, 5), int96)))


# ── tables ──────────────────────────────────────────────────────────────────
def _fresh(name: String) raises -> FilesystemCatalog:
    var root = String(ROOT, "/", name, "-", now_ms())
    makedirs(root, exist_ok=True)
    return FilesystemCatalog.local(root)


def _props(columns: List[String]) -> Dict[String, String]:
    var p = Dict[String, String]()
    p["write.parquet.row-group-size-rows"] = String(GROUP_ROWS)
    for c in columns:
        p[BLOOM + c] = "true"
    return p^


def _append(mut table: Table, batch: RecordBatch) raises:
    var tx = table.new_append()
    tx.add(batch)
    _ = tx.commit()
    table.refresh()


def _types_table(name: String, bloom: Bool) raises -> Table:
    """Two files of three row groups each."""
    var schema = Schema.parse(TYPES_SCHEMA)
    var table = _fresh(name).create_table(
        String("db"),
        String("t"),
        schema,
        PartitionSpec.unpartitioned(),
        _props(_all_names(schema) if bloom else List[String]()),
        3,
    )
    for k in range(2):
        _append(table, _types_batch(schema, 3 * k * GROUP_ROWS, 3 * GROUP_ROWS))
    return table^


def _options(prune: Bool, probe: Bool) -> ScanOptions:
    var o = ScanOptions()
    o.prune = prune
    o.probe = probe
    return o^


def _groups_read(scan: TableScan, probe: Bool = True) raises -> Int:
    """Row groups `scan` decodes, over all its files."""
    var tasks = scan.plan_files()
    var n = 0
    for ref t in tasks:
        var f = open_data_file(
            scan.io,
            t.data_file,
            t.delete_files,
            t.data_sequence_number,
            PartitionSpec.unpartitioned(),
            scan.current_schema(),
            scan.projected_field_ids(),
            List[String](),
            scan.name_mapping(),
            t.residual,
            True,
            _options(True, probe),
            t.start,
            t.length,
        )
        var want = f.probe_ranges()
        if len(want) > 0:
            f.fill_probes(
                want, scan.io.read_ranges(t.data_file.file_path, want)
            )
        n += len(f.groups)
    return n


def _same_rows(scan: TableScan, what: String) raises -> Int:
    """Reads `scan` every way there is and wants the same rows each time."""
    var want = scan.to_table(_options(False, False))
    var text = want.to_json()
    for way in range(6):
        var o = _options(True, way > 0)
        o.pipelined_open = way != 2
        o.files_at_once = 1 if way == 3 else 8
        o.overlap_io = way != 4
        o.num_workers = 3 if way == 5 else 1
        var got = scan.to_table(o)
        if got.to_json() != text:
            raise Error(
                String(
                    what,
                    ": ",
                    got.num_rows(),
                    " rows with pruning (way ",
                    way,
                    "), ",
                    want.num_rows(),
                    " without",
                )
            )
    var split = scan.with_split_size(1).to_table(_options(True, True))
    assert_equal(split.to_json(), text, what + " in splits")
    return want.num_rows()


def _eq(column: String, d: Datum) -> String:
    return String('["=","', column, '",', d.to_json(), "]")


def test_equality_reads_one_row_group() raises:
    """Six row groups, none of which min/max rule out: with filters, `=` reads
    the one that has the value, and none for a value that is nowhere."""
    var table = _types_table("eq", True)
    var plain = _types_table("eq-plain", False)
    # Two false positives in a hundred row groups would be bad luck; the
    # values are fixed, so what passes once passes always.
    var read = 0
    var absent = 0
    for c in range(1, N_TYPES + 1):
        var name = table.metadata.schema().name_of(c)
        # No filters for these: see `bloom_filter_leaves`.
        var none = c == 14 or c == 15
        for i in [0, 700, 1901, 3599]:
            var f = _eq(name, _value(c, i))
            assert_equal(_same_rows(table.scan().filter(f), f), 1)
            var n = _groups_read(table.scan().filter(f))
            assert_true(n >= 1, f)
            if none:
                continue
            read += n
            assert_true(
                _groups_read(plain.scan().filter(f)) >= 5,
                f + " is decided by min/max",
            )
        if none:
            continue
        for i in range(10_000, 10_004):
            var f = _eq(name, _value(c, i))
            assert_equal(_same_rows(table.scan().filter(f), f), 0)
            absent += _groups_read(table.scan().filter(f))
    assert_true(read <= 14 * 4 + 6, String(read, " row groups for 56 values"))
    assert_true(absent <= 8, String(absent, " row groups for absent values"))


def test_predicates_with_and_without_pruning() raises:
    """`and`, `or`, `in`, `not` and everything that must not prune."""
    var table = _types_table("preds", True)
    var a = _value(1, 100).to_json()  # row group 0
    var b = _value(1, 2000).to_json()  # row group 3
    var s = _value(5, 100).to_json()
    var s2 = _value(5, 2000).to_json()
    var no = _value(1, 50_000).to_json()
    var no2 = _value(1, 50_001).to_json()
    var none = _value(5, 50_000).to_json()
    # Each filter, and the row groups of six it may read at most.
    var cases: List[Tuple[String, Int]] = [
        (String('["in","l",[', a, ",", b, "]]"), 3),
        (String('["in","l",[', no, ",", no2, "]]"), 1),
        (String('["in","l",[', no, ",", a, "]]"), 2),
        (String('["and",["=","l",', a, '],["=","s",', s, "]]"), 2),
        (String('["and",["=","l",', a, '],["=","s",', s2, "]]"), 1),
        (String('["or",["=","l",', a, '],["=","s",', s2, "]]"), 3),
        (String('["or",["=","l",', no, '],["=","s",', none, "]]"), 1),
        (String('["or",["=","l",', no, '],["is-null","s"]]'), 6),
        (String('["and",["=","l",', no, '],["is-null","s"]]'), 1),
        (String('["and",["not-null","s"],["=","l",', a, "]]"), 2),
        (String('["not",["=","l",', a, "]]"), 6),
        (String('["not",["=","l",', no, "]]"), 6),
        (String('["not",["in","l",[', a, ",", b, "]]]"), 6),
        (String('["!=","l",', no, "]"), 6),
        (String('["not-in","l",[', no, ",", no2, "]]"), 6),
        (String('[">=","l",', a, "]"), 6),
        (String('["<","s",', none, "]"), 6),
        (String('["starts-with","s","k1"]'), 6),
        (String('["is-null","l"]'), 6),
        (String('["not-null","l"]'), 6),
        (
            String(
                '["and",["or",["=","l",',
                a,
                '],["=","l",',
                b,
                ']],["not",["=","s",',
                s,
                "]]]",
            ),
            3,
        ),
    ]
    for ref case_ in cases:
        var f = case_[0].copy()
        _ = _same_rows(table.scan().filter(f), f)
        var n = _groups_read(table.scan().filter(f))
        assert_true(n <= case_[1], String(f, " read ", n, " row groups"))
        # And a projection without the filter's columns.
        _ = _same_rows(
            table.scan().filter(f).select([String("i"), META_POS]), f
        )


def test_dictionaries_prune_without_filters() raises:
    """A column of few values that interleave between row groups: min/max say
    nothing, the dictionary all."""
    var schema = Schema.parse(TYPES_SCHEMA)
    var table = _fresh("dict").create_table(
        String("db"),
        String("t"),
        schema,
        PartitionSpec.unpartitioned(),
        _props(List[String]()),
        3,
    )
    var cols = List[ColumnBuilder]()
    for c in range(1, N_TYPES + 1):
        var col = ColumnBuilder.of(schema, c)
        for i in range(3 * GROUP_ROWS):
            if _null(i):
                col.add_null()
            else:
                col.add(_value(c, i // GROUP_ROWS + 3 * (i % 40)))
        cols.append(col^)
    _append(table, batch_of(cols))
    for c in range(1, N_TYPES + 1):
        var name = schema.name_of(c)
        for k in [30, 31, 32]:
            var f = _eq(name, _value(c, k))
            assert_true(_same_rows(table.scan().filter(f), f) > 10)
            assert_equal(_groups_read(table.scan().filter(f)), 1, f)
        var f = _eq(name, _value(c, 5000))
        assert_equal(_same_rows(table.scan().filter(f), f), 0)
        assert_equal(_groups_read(table.scan().filter(f)), 0, f)


def test_zeros_and_nans() raises:
    """A filter hashes `0.0` and `-0.0` apart; `=` does not tell them apart.
    NaNs are equal to each other and are never pruned by."""
    var schema = Schema.parse(
        '{"schema-id":0,"type":"struct","fields":['
        '{"id":1,"name":"f","required":false,"type":"float"},'
        '{"id":2,"name":"d","required":false,"type":"double"}]}'
    )
    var table = _fresh("zeros").create_table(
        String("db"),
        String("t"),
        schema,
        PartitionSpec.unpartitioned(),
        _props([String("f"), String("d")]),
    )
    var f = ColumnBuilder.of(schema, 1)
    var d = ColumnBuilder.of(schema, 2)
    var zero = 0.0
    for i in range(4 * GROUP_ROWS):
        var g = i // GROUP_ROWS
        var v = Float64(i + 1) * (-1.0 if i % 2 else 1.0)
        if i % GROUP_ROWS == 17:
            v = [zero, -zero, zero / zero, 1.5][g]
        f.add(Datum.float_(v))
        d.add(Datum.double_(v))
    _append(table, batch_of([f^, d^]))
    for name in ["f", "d"]:
        for lit in ["0.0", "-0.0"]:
            var e = String('["=","', name, '",', lit, "]")
            assert_equal(_same_rows(table.scan().filter(e), e), 2)
            assert_true(_groups_read(table.scan().filter(e)) <= 3)
        var e = String('["is-nan","', name, '"]')
        assert_equal(_same_rows(table.scan().filter(e), e), 1)


def test_schema_evolution() raises:
    """Files from before an added, a renamed and three promoted columns, with
    filters and without, matched by field id."""
    var schema = Schema.parse(
        '{"schema-id":0,"type":"struct","fields":['
        '{"id":1,"name":"i","required":false,"type":"int"},'
        '{"id":2,"name":"f","required":false,"type":"float"},'
        '{"id":3,"name":"d","required":false,"type":"decimal(37,2)"},'
        '{"id":4,"name":"s","required":false,"type":"string"}]}'
    )
    var table = _fresh("evolution").create_table(
        String("db"),
        String("t"),
        schema,
        PartitionSpec.unpartitioned(),
        _props([String("i"), String("f"), String("d"), String("s")]),
    )

    def batch(schema: Schema, start: Int) raises -> RecordBatch:
        var cols = List[ColumnBuilder]()
        for ref c in schema.columns():
            var col = ColumnBuilder.of(schema, c.id)
            for i in range(start, start + 2 * GROUP_ROWS):
                if c.id == 1:
                    col.add(Datum.integral(col.kind, _value(2, i).i))
                elif c.id == 2:
                    col.add(
                        Datum.float_(_value(3, i).f) if col.kind
                        == P_FLOAT else Datum.double_(_value(3, i).f)
                    )
                elif c.id == 3:
                    col.add(
                        Datum.decimal_int(
                            _value(2, i).i, 38 if col.kind == 0 else 37, 2
                        )
                    )
                else:
                    col.add(_value(5, i))
            cols.append(col^)
        return batch_of(cols)

    _append(table, batch(schema, 0))
    var u = UpdateSchema()
    u.update_column_type("i", "long")
    u.update_column_type("f", "double")
    u.update_column_type("d", "decimal(38, 2)")
    u.rename_column("s", "name")
    u.add_column("s", "string")
    _ = table.update_schema(u)
    table.refresh()
    # The new `s` has another id: the old file's filter for `s` is `name`'s.
    var now = table.metadata.schema()
    _append(table, batch(now, 10_000))
    for i in [5, 900, 10_005, 10_900]:
        var preds: List[String] = [
            String('["=","i",', _value(2, i).i, "]"),
            _eq("f", _value(3, i)),
            _eq("d", Datum.decimal_int(_value(2, i).i, 38, 2)),
            _eq("name", _value(5, i)),
        ]
        for ref p in preds:
            assert_equal(_same_rows(table.scan().filter(p), p), 1)
            # The property still says `s`, so the file written after the
            # rename has a filter for the new `s` and none for `name`.
            var most = 3 if p.find('"name"') else 2
            assert_true(_groups_read(table.scan().filter(p)) <= most, p)
        var added = _eq("s", _value(5, i))
        _ = _same_rows(table.scan().filter(added), added)
    # Beyond the old file's `int`, so not in it; and not a `float` there.
    for p in [
        String('["=","i",1099511627776]'),
        String('["=","f",0.1]'),
        String('["in","i",[1099511627776,', _value(2, 5).i, "]]"),
    ]:
        _ = _same_rows(table.scan().filter(p), p)


def test_structs_lists_and_columns_of_the_same_name() raises:
    """A struct's leaf has a filter and prunes; a list's has one and cannot
    be filtered on; `id` and `o.id` are not confused."""
    var schema = Schema.parse(
        '{"schema-id":0,"type":"struct","fields":['
        '{"id":1,"name":"id","required":false,"type":"long"},'
        '{"id":2,"name":"o","required":false,"type":{"type":"struct","fields":['
        '{"id":10,"name":"id","required":false,"type":"long"}]}},'
        '{"id":3,"name":"tags","required":false,"type":{"type":"list",'
        '"element-id":20,"element":"string","element-required":false}},'
        '{"id":4,"name":"m","required":false,"type":{"type":"map",'
        '"key-id":30,"key":"string","value-id":31,"value":"long",'
        '"value-required":false}}]}'
    )
    var wanted: List[String] = [
        String("o.id"),
        String("tags.element"),
        String("m.key"),
        String("m.value"),
    ]
    var table = _fresh("nested").create_table(
        String("db"),
        String("t"),
        schema,
        PartitionSpec.unpartitioned(),
        _props(wanted),
    )
    var ids = ColumnBuilder.of(schema, 1)
    var o = NestedBuilder.of(schema, 2)
    var tags = NestedBuilder.of(schema, 3)
    var m = NestedBuilder.of(schema, 4)
    for i in range(3 * GROUP_ROWS):
        ids.add(Datum.long_(_value(2, i).i))
        if i % 9 == 4:
            o.add_null()
        else:
            o.add(String('{"id":', _value(2, i + 7000).i, "}"))
        tags.add(String('["t', i, '","u"]'))
        m.add(String('{"k', i, '":', i, "}"))
    _append(
        table,
        batch_of_columns(
            [ids.build_tree(), o.build(), tags.build(), m.build()]
        ),
    )
    var file = table.scan().plan_files()[0].data_file.file_path
    var r = ParquetReader[AllCodecs](table.io.read_all(file))
    var with_filter = 0
    for k in range(len(r.schema.leaves)):
        if r.bloom_filter_range(0, k):
            with_filter += 1
    assert_equal(with_filter, 4)
    for i in [1, 800, 1700]:
        var p = String('["=","o.id",', _value(2, i + 7000).i, "]")
        assert_equal(_same_rows(table.scan().filter(p), p), 1)
        assert_equal(_groups_read(table.scan().filter(p)), 1, p)
        # In `id`, not in `o.id`, and the other way round.
        p = String('["=","o.id",', _value(2, i).i, "]")
        assert_equal(_same_rows(table.scan().filter(p), p), 0)
        p = String('["=","id",', _value(2, i).i, "]")
        assert_equal(_same_rows(table.scan().filter(p), p), 1)


def test_deletes_with_pruning() raises:
    """Positions are the file's, whichever row groups are read: deletion
    vectors, position and equality delete files."""
    for version in [2, 3]:
        for mode in ["merge-on-read", "copy-on-write"]:
            var schema = Schema.parse(TYPES_SCHEMA)
            if version == 2:
                # `timestamp_ns` is a v3 type.
                schema = Schema.parse(
                    TYPES_SCHEMA.replace('"timestamp_ns"', '"timestamp"')
                )
            var table = _fresh(
                String("deletes-", version, "-", mode)
            ).create_table(
                String("db"),
                String("t"),
                schema,
                PartitionSpec.unpartitioned(),
                _props([String("l"), String("s")]),
                version,
            )
            var cols = List[ColumnBuilder]()
            for c in range(1, N_TYPES + 1):
                var col = ColumnBuilder.of(schema, c)
                for i in range(3 * GROUP_ROWS):
                    if c == 13 and version == 2:
                        col.add(Datum.integral(P_TIMESTAMP, Int64(i)))
                    else:
                        col.add(_value(c, i))
                cols.append(col^)
            _append(table, batch_of(cols))
            var gone = _eq("l", _value(1, 1300))
            assert_equal(
                table.delete_where(
                    String(
                        '["in","l",[',
                        _value(1, 1300).to_json(),
                        ",",
                        _value(1, 3).to_json(),
                        "]]",
                    ),
                    mode,
                ),
                2,
            )
            table.refresh()
            assert_equal(_same_rows(table.scan().filter(gone), gone), 0)
            var kept = _eq("l", _value(1, 1301))
            assert_equal(_same_rows(table.scan().filter(kept), kept), 1)
            assert_equal(_groups_read(table.scan().filter(kept)), 1)
            var positions = (
                table.scan().filter(kept).select([String("l"), META_POS])
            )
            assert_equal(_same_rows(positions, kept), 1)
            if version == 2 and mode == "merge-on-read":
                var one = schema.select([5])
                var s = ColumnBuilder.of(one, 5)
                s.add(_value(5, 1301))
                _ = table.delete_by_equality(batch_of([s^]), [5])
                table.refresh()
                assert_equal(_same_rows(table.scan().filter(kept), kept), 0)
                # And a delete file, whose `s` is the table's, has no filter.
                var seen = 0
                for ref t in table.scan().plan_files():
                    for ref df in t.delete_files:
                        var dr = ParquetReader[AllCodecs](
                            table.io.read_all(df.file_path)
                        )
                        for k in range(len(dr.schema.leaves)):
                            assert_false(Bool(dr.bloom_filter_range(0, k)))
                        seen += 1
                assert_true(seen >= 2)


# ── files that are not as they should be ────────────────────────────────────
def test_broken_filters_never_drop_a_row() raises:
    """A filter with its bytes scrambled, cut short, zeroed, of an unknown
    kind, or without a length: the scan does not fail and loses nothing."""
    var table = _types_table("broken", True)
    var tasks = table.scan().plan_files()
    var path = tasks[0].data_file.file_path
    var good = table.io.read_all(path)
    var r = ParquetReader[AllCodecs](good.copy())
    var names = _all_names(table.metadata.schema())
    for way in range(5):
        var bad = good.copy()
        for g in range(3):
            for c in range(N_TYPES):
                var at = r.bloom_filter_range(g, c)
                if not at:
                    continue
                var off = at.value()[0]
                var n = at.value()[1]
                var header = n - len(r.bloom_filter(g, c).value().bits)
                if way == 0:  # no header to speak of
                    for k in range(header):
                        bad[off + k] = 0xFF
                elif way == 1:  # a header of zeros
                    for k in range(header):
                        bad[off + k] = 0
                elif way == 2:  # no value was ever inserted
                    for k in range(header, n):
                        bad[off + k] = 0
                elif way == 3:  # another size than the bits that follow
                    bad[off + 1] = bad[off + 1] ^ 0x7E
                else:  # an algorithm, hash or compression we do not know
                    for k in range(3, header):
                        if bad[off + k] == 0x1C:
                            bad[off + k] = 0x2C
        table.io.write_all(path, Span(bad))
        for c in range(1, N_TYPES + 1):
            for i in [0, 700, 1500]:
                var f = _eq(names[c - 1], _value(c, i))
                assert_equal(
                    _same_rows(table.scan().filter(f), f),
                    1,
                    String("way ", way, ": ", f),
                )
    table.io.write_all(path, Span(good))


def test_filters_without_a_length() raises:
    """`bloom_filter_length` is optional and older writers leave it out."""
    var schema = Schema.parse(TYPES_SCHEMA)
    var r = ParquetReader[AllCodecs](
        _raw_file(
            _types_batch(schema, 0, 3 * GROUP_ROWS),
            _all_names(schema),
            WriterOptions(),
        )
    )
    for g in range(3):
        for c in range(N_TYPES):
            r.meta.row_groups[g].columns[
                c
            ].meta_data.value().bloom_filter_length = None
    for c in range(1, N_TYPES + 1):
        for i in [0, 700, 1500]:
            var e = bind(
                parse_filter(_eq(schema.name_of(c), _value(c, i))), schema
            )
            var plan = plan_probes(e, r, [0, 1, 2], 0)
            var left = 0
            for ref gp in plan.open:
                assert_true(gp.probes[0].bloom)
                if gp.might_match(e, r):
                    left += 1
                else:
                    assert_true(gp.group != i // GROUP_ROWS)
            assert_true(left >= 1 and left < 3)


def test_times_in_another_unit_are_not_pruned() raises:
    """A file in milliseconds under a microsecond column: its statistics are
    a thousandth of the literal and must not be compared with it."""
    var ms = Schema.parse(
        '{"schema-id":0,"type":"struct","fields":['
        '{"id":1,"name":"l","required":false,"type":"long"},'
        '{"id":2,"name":"ts","required":false,"type":"timestamp"}]}'
    )
    var ids = ColumnBuilder.of(ms, 1)
    var ts = ColumnBuilder.of(ms, 2)
    for i in range(GROUP_ROWS):
        ids.add_int(Int64(i))
        ts.add_int(1_700_000_000_000 + Int64(i))
    var batch = batch_of([ids^, ts^])
    # The same numbers, called milliseconds.
    batch.arena.nodes[batch.roots[1]].type.unit -= 1
    var file = _raw_file(batch, [String("ts")], WriterOptions())
    var table = _fresh("millis").create_table(
        String("db"), String("t"), ms, PartitionSpec.unpartitioned()
    )
    var dir = join_path(table.metadata.location, "data")
    makedirs(dir, exist_ok=True)
    var path = join_path(dir, "ms.parquet")
    table.io.write_all(path, Span(file))
    var df = data_file_from_parquet(
        file,
        path,
        ms,
        PartitionSpec.unpartitioned(),
        List[Datum](),
        0,
        WriteOptions(),
    )
    # The manifest's bounds are not under test: this file has none.
    for k in range(len(df.metrics)):
        df.metrics[k].has_lower = False
        df.metrics[k].has_upper = False
    var tx = table.new_append()
    tx.add_data_file(df)
    _ = tx.commit()
    table.refresh()
    for p in [
        String('["=","ts",1700000000005000]'),
        String('[">=","ts",1700000000005000]'),
        String('["in","ts",[1700000000005000,1700000000006000]]'),
        String('["<","ts",1700000000005000]'),
    ]:
        assert_true(_same_rows(table.scan().filter(p), p) >= 1, p)


# ── the fixtures ────────────────────────────────────────────────────────────
def _fixture(name: String) raises -> Table:
    """The checked-in table, whose metadata names the path it was written at."""
    var location: String
    with open(FIXTURES + "WAREHOUSE_ROOT.txt", "r") as f:
        location = "file://" + String(
            f.read().strip().removeprefix("WAREHOUSE_ROOT=")
        )
    var io = FileIO.local()
    io.rebase(location, String("tests/fixtures"))
    return Table.load(location + "/" + name, io^)


def test_fixtures_with_and_without_pruning() raises:
    """Tables other engines wrote: every value of every row, as `=`, and pairs
    of them under `in`, `and` and `or`."""
    var checked = 0
    for name in [
        "unpartitioned",
        "ident_part",
        "bucket_part",
        "day_part",
        "trunc_part",
        "deletes_v2",
        "dv_v3",
        "eq_deletes_v2",
        "evolved",
        "nested_v2",
        "nested_part_v2",
        "nested_evo_v2",
    ]:
        var table = _fixture(String(name))
        var schema = table.metadata.schema()
        var all = table.scan().to_table(_options(False, False))
        var columns = schema.columns()
        var last = String()
        for c in range(all.num_columns()):
            if all.columns[c].is_nested():
                continue
            var step = max(all.num_rows() // 6, 1)
            for row in range(0, all.num_rows(), step):
                var d = all.value(row, c)
                if not d.valid or d.is_nan():
                    continue
                var p = _eq(all.name(c), d)
                assert_true(
                    _same_rows(table.scan().filter(p), p) >= 1,
                    String(name, " ", p),
                )
                checked += 1
                if last == "":
                    last = p
                for op in ["and", "or"]:
                    var both = String('["', op, '",', p, ",", last, "]")
                    _ = _same_rows(table.scan().filter(both), both)
                var many = String(
                    '["in","',
                    all.name(c),
                    '",[',
                    d.to_json(),
                    ",",
                    all.value(0, c)
                    .to_json() if all.value(0, c)
                    .valid else d.to_json(),
                    "]]",
                )
                assert_true(
                    _same_rows(table.scan().filter(many), many) >= 1, many
                )
                last = p
    assert_true(checked > 150, String(checked, " values checked"))


def test_filters_other_writers_wrote() raises:
    """`tests/fixtures/bloom/`: a pyarrow and a DuckDB file, as the data files
    of a table. `=` on each of nine types reads the row group with the value,
    of three, and hardly ever another."""
    var schema = Schema.parse(
        '{"schema-id":0,"type":"struct","fields":['
        '{"id":1,"name":"l","required":false,"type":"long"},'
        '{"id":2,"name":"i","required":false,"type":"int"},'
        '{"id":3,"name":"f","required":false,"type":"float"},'
        '{"id":4,"name":"d","required":false,"type":"double"},'
        '{"id":5,"name":"s","required":false,"type":"string"},'
        '{"id":6,"name":"b","required":false,"type":"binary"},'
        '{"id":7,"name":"u","required":false,"type":"uuid"},'
        '{"id":8,"name":"day","required":false,"type":"date"},'
        '{"id":9,"name":"ts","required":false,"type":"timestamp"}]}'
    )
    for writer in ["pyarrow", "duckdb"]:
        var path = String(FIXTURES, "bloom/", writer, ".parquet")
        var table = _fresh(String("foreign-", writer)).create_table(
            String("db"), String("t"), schema, PartitionSpec.unpartitioned()
        )
        var tx = table.new_append()
        tx.add_data_file(
            data_file_from_parquet(
                table.io.read_all(path),
                path,
                schema,
                PartitionSpec.unpartitioned(),
                List[Datum](),
                0,
                WriteOptions(),
            )
        )
        _ = tx.commit()
        table.refresh()
        var all = table.scan().to_table(_options(False, False))
        assert_equal(all.num_rows(), 3 * 2048)
        var read = 0
        var probed = 0
        for c in range(9):
            for row in [0, 1, 299, 2048, 2100, 4096, 4500, 6143]:
                var d = all.value(row, c)
                if not d.valid:
                    continue
                var p = _eq(all.name(c), d)
                assert_true(_same_rows(table.scan().filter(p), p) >= 6, p)
                read += _groups_read(table.scan().filter(p))
                probed += 1
        assert_true(probed > 60)
        assert_true(
            read <= probed + 5,
            String(writer, ": ", read, " row groups for ", probed, " values"),
        )


# ── writing ─────────────────────────────────────────────────────────────────
def test_bloom_filter_properties() raises:
    var p = Dict[String, String]()
    p[BLOOM + "a.b"] = "TRUE"
    p[BLOOM + "off"] = "false"
    p[BLOOM + "odd"] = "yes"
    p["write.parquet.bloom-filter-fpp.column.a.b"] = "0.001"
    p["write.parquet.bloom-filter-ndv.column.a.b"] = "5000"
    p["write.parquet.bloom-filter-max-bytes"] = "4096"
    # Only read for an enabled column, as in Java.
    p["write.parquet.bloom-filter-fpp.column.off"] = "nonsense"
    p["write.parquet.bloom-filter-adaptive-enabled"] = "true"
    var o = WriteOptions.from_properties(p)
    assert_equal(len(o.bloom_filters), 1)
    assert_equal(o.bloom_filters[0].column, "a.b")
    assert_equal(o.bloom_filters[0].fpp, 0.001)
    assert_equal(o.bloom_filters[0].ndv, 5000)
    assert_equal(o.bloom_filters[0].max_bytes, 4096)
    assert_equal(len(o.for_deletes().bloom_filters), 0)
    for bad in [
        ("write.parquet.bloom-filter-fpp.column.a.b", "0"),
        ("write.parquet.bloom-filter-fpp.column.a.b", "1"),
        ("write.parquet.bloom-filter-fpp.column.a.b", "x"),
        ("write.parquet.bloom-filter-ndv.column.a.b", "0"),
        ("write.parquet.bloom-filter-max-bytes", "-1"),
    ]:
        var q = p.copy()
        q[String(bad[0])] = String(bad[1])
        with assert_raises(contains=String(bad[0])):
            _ = WriteOptions.from_properties(q)


def test_which_columns_get_filters() raises:
    var schema = Schema.parse(
        '{"schema-id":0,"type":"struct","fields":['
        '{"id":1,"name":"ok","required":false,"type":"boolean"},'
        '{"id":2,"name":"d36","required":false,"type":"decimal(36,2)"},'
        '{"id":3,"name":"d37","required":false,"type":"decimal(37,2)"},'
        '{"id":4,"name":"v","required":false,"type":"variant"},'
        '{"id":5,"name":"o","required":false,"type":{"type":"struct","fields":['
        '{"id":10,"name":"x","required":false,"type":"int"}]}},'
        '{"id":6,"name":"l","required":false,"type":{"type":"list",'
        '"element-id":20,"element":"string","element-required":false}},'
        '{"id":7,"name":"m","required":false,"type":{"type":"map",'
        '"key-id":30,"key":"string","value-id":31,"value":"long",'
        '"value-required":false}}]}'
    )
    var wanted = List[BloomFilterOptions]()
    for name in [
        "ok",
        "d36",
        "d37",
        "v",
        "o",
        "o.x",
        "l",
        "l.element",
        "m.key",
        "m.value",
        "gone",
    ]:
        wanted.append(BloomFilterOptions(String(name)))
    var got = String()
    for ref w in bloom_filter_leaves(schema, wanted):
        got += w.column + " "
    assert_equal(
        got, "d37 o.x l.list.element m.key_value.key m.key_value.value "
    )


def test_a_file_without_filters_is_unchanged() raises:
    """Setting nothing, or a column that gets none, writes the same bytes; a
    filter adds itself and its footer entry, and changes no page."""
    var schema = Schema.parse(TYPES_SCHEMA)
    var batch = _types_batch(schema, 0, 2 * GROUP_ROWS)

    def written(o: WriteOptions) raises {imm} -> List[UInt8]:
        return write_parquet(align_batch(batch, schema), schema, o)

    var plain = written(WriteOptions())
    var o = WriteOptions()
    o.bloom_filters = [
        BloomFilterOptions("d9"),
        BloomFilterOptions("no such column"),
    ]
    assert_true(written(o) == plain)
    o.bloom_filters = [BloomFilterOptions("l")]
    var one = written(o)
    var r = ParquetReader[AllCodecs](one.copy())
    var at = r.bloom_filter_range(0, 0).value()
    for k in range(at[0]):
        assert_equal(one[k], plain[k])
    assert_true(len(one) > len(plain) + at[1])


# ── IO ──────────────────────────────────────────────────────────────────────
def test_ranges_without() raises:
    var have: List[ByteRange] = [ByteRange(10, 10), ByteRange(50, 10)]
    var out = without(
        [ByteRange(0, 15), ByteRange(18, 40), ByteRange(70, 5)], have
    )
    var text = String()
    for ref r in out:
        text += String(r.offset, "+", r.length, " ")
    assert_equal(text, "0+10 20+30 70+5 ")
    assert_equal(len(without([ByteRange(12, 3)], have)), 0)


def test_pruned_row_groups_are_not_fetched() raises:
    """The point of it all: bytes. And a file whose value is nowhere costs
    its footer alone."""
    var table = _types_table("io", True)
    var scan = table.scan().filter(_eq("l", _value(1, 700)))
    var bytes = List[Int]()
    for o in [
        _options(False, False),
        _options(True, False),
        _options(True, True),
    ]:
        table.io.reset_counts()
        assert_equal(scan.with_io(table.io.copy()).to_table(o).num_rows(), 1)
        bytes.append(table.io.counts().bytes_read)
    assert_true(
        bytes[2] < bytes[1] - 200_000,
        String(bytes[0], " ", bytes[1], " ", bytes[2]),
    )


def test_probing_on_s3() raises:
    """The probe round against a real object store protocol, where a chunk is
    a request and small files are not worth one more."""
    var prefix = getenv("ICEBERG_TEST_S3_PREFIX", "")
    if prefix == "":
        print("SKIP test_probing_on_s3: no ICEBERG_TEST_S3_PREFIX")
        return
    var io = FileIO.local()
    io.set(String("s3.endpoint"), getenv("AWS_ENDPOINT_URL_S3", ""))
    io.set(String("s3.access-key-id"), getenv("AWS_ACCESS_KEY_ID", ""))
    io.set(String("s3.secret-access-key"), getenv("AWS_SECRET_ACCESS_KEY", ""))
    io.set(String("s3.region"), String("us-east-1"))
    var schema = Schema.parse(
        '{"schema-id":0,"type":"struct","fields":['
        '{"id":1,"name":"l","required":true,"type":"long"},'
        '{"id":2,"name":"pad","required":true,"type":"string"}]}'
    )
    var props = _props([String("l")])
    props["write.parquet.row-group-size-rows"] = "50000"
    # 512 KiB each, so three of the four do not come with the footer.
    props["write.parquet.bloom-filter-ndv.column.l"] = "300000"
    var table = FilesystemCatalog(prefix + "prune", io^).create_table(
        String("db"),
        String("t", now_ms()),
        schema,
        PartitionSpec.unpartitioned(),
        props^,
    )
    var ids = ColumnBuilder.of(schema, 1)
    var pad = ColumnBuilder.of(schema, 2)
    for i in range(200_000):
        ids.add_int(Int64(_mix(i)))
        pad.add(Datum.string_(String(_mix(i + 1_000_000), _mix(i + 2_000_000))))
    _append(table, batch_of([ids^, pad^]))
    for i in [3, 60_000, 199_999]:
        var p = _eq("l", _value(1, i))
        assert_equal(_same_rows(table.scan().filter(p), p), 1)
        assert_equal(_groups_read(table.scan().filter(p)), 1, p)
        table.io.reset_counts()
        _ = table.scan().filter(p).to_table(_options(True, False))
        var before = table.io.counts().bytes_read
        table.io.reset_counts()
        _ = table.scan().filter(p).to_table(_options(True, True))
        var after = table.io.counts().bytes_read
        assert_true(after < before, String(before, " then ", after))


def main() raises:
    TestSuite.discover_tests[__functions_in_module()]().run()
