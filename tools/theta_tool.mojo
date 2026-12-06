"""The Mojo half of `tools/verify_theta.py`: theta sketches and a table with a
statistics file, for Apache DataSketches and PyIceberg to check.

    theta-tool longs <start> <end> <out>         sketch the longs [start, end)
    theta-tool strings <prefix> <start> <end> <out>
                                                 sketch "<prefix><i>"
    theta-tool string <value> <out>              sketch one string
    theta-tool read <in> [<out>]                 decode; print estimate,
                                                 retained, theta, empty;
                                                 re-serialize into <out>
    theta-tool union <a> <b> <out>               the union of two sketches
    theta-tool table <warehouse>                 write db.typed, compute its
                                                 stats, print its metadata
                                                 location
    theta-tool ndv <table> <column>...           per column: `column_ndv`,
                                                 then the estimate, retained
                                                 count and theta of the
                                                 sketch decoded from the
                                                 table's statistics file

Every value is fed the way a table column's is: its Appendix-D bytes (eight
little-endian bytes for a long, UTF-8 for a string), which is also what
DataSketches' `update(int)` and `update(str)` hash.
"""

from std.sys import argv

from parquet import RecordBatch

from iceberg.batch import ColumnBuilder, batch_of
from iceberg.catalog.filesystem import FilesystemCatalog, Table
from iceberg.io import FileIO
from iceberg.schema import Schema
from iceberg.stats import read_column_sketch
from iceberg.theta import CompactThetaSketch, ThetaSketch, theta_union
from iceberg.values import Datum


def _le8(v: Int64) -> List[UInt8]:
    var out = List[UInt8]()
    var u = UInt64(v)
    for k in range(8):
        out.append(UInt8((u >> UInt64(8 * k)) & 0xFF))
    return out^


def _save(path: String, c: CompactThetaSketch) raises:
    FileIO.local().write_all(path, Span(c.serialize()))


def _load(path: String) raises -> CompactThetaSketch:
    var b = FileIO.local().read_all(path)
    return CompactThetaSketch.deserialize(Span(b))


comptime TYPED_SCHEMA = String(
    '{"schema-id":0,"type":"struct","fields":['
    '{"id":1,"name":"id","required":true,"type":"long"},'
    '{"id":2,"name":"n","required":false,"type":"int"},'
    '{"id":3,"name":"s","required":false,"type":"string"},'
    '{"id":4,"name":"d","required":false,"type":"date"},'
    '{"id":5,"name":"x","required":false,"type":"double"},'
    '{"id":6,"name":"f","required":false,"type":"float"},'
    '{"id":7,"name":"dec","required":false,"type":"decimal(9, 2)"},'
    '{"id":8,"name":"b","required":false,"type":"boolean"},'
    '{"id":9,"name":"ts","required":false,"type":"timestamp"},'
    '{"id":10,"name":"bin","required":false,"type":"binary"},'
    '{"id":11,"name":"u","required":false,"type":"uuid"},'
    '{"id":12,"name":"tz","required":false,"type":"timestamptz"},'
    '{"id":13,"name":"fx","required":false,"type":"fixed[4]"}]}'
)


def _typed_batch(schema: Schema, start: Int, n: Int) raises -> RecordBatch:
    """Distinct ids (20,000 in all: estimation mode), and the other columns
    at a few dozen to a few thousand distinct values, nulls and empty strings
    among them."""
    var c = List[ColumnBuilder]()
    for id in range(1, 14):
        c.append(ColumnBuilder.of(schema, id))
    for k in range(n):
        var i = start + k
        c[0].add(Datum.long_(Int64(i)))
        if i % 11 == 0:
            for j in range(1, 13):
                c[j].add_null()
            continue
        c[1].add(Datum.int_(Int64((i % 500) - 250)))
        if i % 17 == 0:
            c[2].add(Datum.string_(String("")))
        else:
            c[2].add(Datum.string_("s-" + String(i % 3000) + "-é"))
        c[3].add(Datum.integral(c[3].kind, Int64(19000 + i % 365)))
        c[4].add(Datum.double_(Float64(i % 1000) * 0.25 - 7.0))
        c[5].add(Datum.float_(Float64(i % 40) * 0.5))
        c[6].add(Datum.decimal_int(Int64((i % 700) * 137 - 40000), 9, 2))
        c[7].add(Datum.bool_(i % 3 == 0))
        c[8].add(
            Datum.integral(c[8].kind, Int64(1700000000000000 + (i % 900) * 7))
        )
        var raw = List[UInt8]()
        for z in range(i % 5):
            raw.append(UInt8((i + z) % 251))
        c[9].add(Datum.binary_(raw^))
        var uu = List[UInt8]()
        for z in range(16):
            uu.append(UInt8((i % 64) * 3 + z))
        c[10].add(Datum.uuid_(uu^))
        c[11].add(
            Datum.integral(
                c[11].kind, Int64(1600000000000000 + (i % 1300) * 13)
            )
        )
        var fx = List[UInt8]()
        for z in range(4):
            fx.append(UInt8((i * 7 + z) % 37))
        c[12].add(Datum.fixed_(fx^))
    return batch_of(c)


def main() raises:
    var args = argv()
    if len(args) < 2:
        raise Error("usage: theta-tool longs|strings|string|read|union|table")
    var cmd = String(args[1])
    if cmd == "longs":
        var s = ThetaSketch()
        for i in range(Int(args[2]), Int(args[3])):
            var b = _le8(Int64(i))
            s.update(Span(b))
        _save(String(args[4]), s.compact())
    elif cmd == "strings":
        var s = ThetaSketch()
        var prefix = String(args[2])
        for i in range(Int(args[3]), Int(args[4])):
            s.update((prefix + String(i)).as_bytes())
        _save(String(args[5]), s.compact())
    elif cmd == "string":
        var s = ThetaSketch()
        s.update(String(args[2]).as_bytes())
        _save(String(args[3]), s.compact())
    elif cmd == "read":
        var c = _load(String(args[2]))
        print(c.estimate(), c.num_retained(), c.theta, c.empty)
        if len(args) > 3:
            _save(String(args[3]), c)
    elif cmd == "union":
        var u = theta_union(_load(String(args[2])), _load(String(args[3])))
        _save(String(args[4]), u)
    elif cmd == "table":
        var catalog = FilesystemCatalog.local(String(args[2]))
        var t = catalog.create_table(
            String("db"),
            String("typed"),
            Schema.parse(TYPED_SCHEMA),
            format_version=2,
        )
        var schema = t.metadata.schema()
        for part in range(2):
            var batches = List[RecordBatch]()
            batches.append(_typed_batch(schema, part * 10000, 10000))
            _ = t.append(batches)
        _ = t.compute_table_stats()
        print(t.metadata_location)
    elif cmd == "ndv":
        var t = Table.load_local(String(args[2]))
        for k in range(3, len(args)):
            var name = String(args[k])
            var c = read_column_sketch(t.io, t.metadata, name)
            print(
                name,
                t.column_ndv(name),
                c.estimate(),
                c.num_retained(),
                c.theta,
            )
    else:
        raise Error("theta-tool: unknown command " + cmd)
