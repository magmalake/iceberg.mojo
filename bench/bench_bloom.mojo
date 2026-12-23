"""Point lookups on a high-cardinality id, with and without bloom filters.

    bench-bloom write <dir> <rows>   # two tables, the same rows
    bench-bloom read <dir>           # from local files
    bench-bloom read <dir> <port>    # through bench/range_server.py

`write` makes `plain` and `bloom`, the second with
`write.parquet.bloom-filter-enabled.column` on `id` (a random UUID) and
`account` (a random long): four files of four row groups each. `read` looks up
ids that are there and ids that are not, and prints what each lookup read. The
`stats only` lines are the `bloom` table read with `ScanOptions.probe` off.

`pixi run bench-bloom` runs all of it; see bench/run_bloom.sh.
"""

from std.os import makedirs
from std.subprocess import run
from std.sys import argv
from std.time import perf_counter_ns

from iceberg.batch import ColumnBuilder, batch_of
from iceberg.catalog.filesystem import FilesystemCatalog, Table
from iceberg.io import FileIO
from iceberg.read import ScanOptions
from iceberg.schema import Schema
from iceberg.transforms import PartitionSpec
from iceberg.values import Datum

comptime FILES = 4
comptime GROUPS = 4
comptime REPEATS = 7
comptime LOOKUPS = 20

comptime SCHEMA = String(
    '{"schema-id":0,"type":"struct","fields":['
    '{"id":1,"name":"id","required":true,"type":"uuid"},'
    '{"id":2,"name":"account","required":true,"type":"long"},'
    '{"id":3,"name":"amount","required":true,"type":"double"},'
    '{"id":4,"name":"note","required":true,"type":"string"}]}'
)


def mix(i: Int, salt: Int) -> UInt64:
    var x = UInt64(i + 1) * 0x9E3779B97F4A7C15 + UInt64(salt)
    x ^= x >> 30
    x *= 0xBF58476D1CE4E5B9
    x ^= x >> 27
    x *= 0x94D049BB133111EB
    return x ^ (x >> 31)


def id_of(i: Int) -> List[UInt8]:
    var out = List[UInt8](capacity=16)
    for half in range(2):
        var x = mix(i, half * 7919 + 1)
        for k in range(8):
            out.append(UInt8((x >> UInt64(8 * k)) & 0xFF))
    return out^


def write(dir: String, rows: Int) raises:
    var schema = Schema.parse(SCHEMA)
    var per_file = rows // FILES
    var names: List[String] = [String("plain"), String("bloom")]
    var seconds = [List[Float64](), List[Float64]()]
    # The tables take turns, so that neither has the warmer machine.
    for repeat in range(3):
        for t in range(2):
            var props = Dict[String, String]()
            props["write.parquet.row-group-size-rows"] = String(
                per_file // GROUPS
            )
            if t == 1:
                for c in ["id", "account"]:
                    props[
                        "write.parquet.bloom-filter-enabled.column." + String(c)
                    ] = "true"
            var name = names[t] + ("" if repeat == 0 else String(repeat))
            var table = FilesystemCatalog.local(dir).create_table(
                String("db"),
                name,
                schema,
                PartitionSpec.unpartitioned(),
                props^,
            )
            var total = 0
            for f in range(FILES):
                var id = ColumnBuilder.of(schema, 1)
                var account = ColumnBuilder.of(schema, 2)
                var amount = ColumnBuilder.of(schema, 3)
                var note = ColumnBuilder.of(schema, 4)
                for i in range(f * per_file, (f + 1) * per_file):
                    id.add(Datum.uuid_(id_of(i)))
                    account.add_int(Int64(mix(i, 3) >> 1))
                    amount.add_float(Float64(i % 10007) / 100)
                    note.add_bytes(
                        String("note ", mix(i, 4), mix(i, 5)).as_bytes()
                    )
                var batch = batch_of([id^, account^, amount^, note^])
                var t0 = perf_counter_ns()
                var tx = table.new_append()
                tx.add(batch)
                _ = tx.commit()
                total += Int(perf_counter_ns() - t0)
                table.refresh()
            seconds[t].append(Float64(total) / 1e9)
            if repeat > 0:
                continue
            var size = 0
            for ref task in table.scan().plan_files():
                size += Int(task.data_file.file_size_in_bytes)
            print(names[t], ": ", rows, " rows, ", size, " bytes", sep="")
            with open(dir + "/" + names[t] + ".location", "w") as out:
                out.write(table.metadata_location)
    for t in range(2):
        print(names[t], "written in", _spread(seconds[t].copy()), "s")


def _spread(var values: List[Float64]) -> String:
    sort(values)
    return String(
        _fixed(values[len(values) // 2]),
        " (",
        _fixed(values[0]),
        " to ",
        _fixed(values[len(values) - 1]),
        ")",
    )


def _fixed(v: Float64) -> String:
    var n = Int(v * 1000 + 0.5)
    var frac = String(n % 1000)
    while frac.byte_length() < 3:
        frac = String("0", frac)
    return String(n // 1000, ".", frac)


def _eq(i: Int) -> String:
    return String('["=","id",', Datum.uuid_(id_of(i)).to_json(), "]")


def read(dir: String, port: String) raises:
    print(
        (
            "case, table, columns: rows, requests and MB per lookup, ms per"
            " lookup (median, min to max of"
        ),
        REPEATS,
        "runs)",
    )
    for case_ in ["present", "absent", "in 10"]:
        for wide in [True, False]:
            for way in range(3):
                var text: String
                with open(
                    dir + ("/plain" if way == 0 else "/bloom") + ".location",
                    "r",
                ) as f:
                    text = String(f.read().strip())
                var io = FileIO.local()
                if port != "":
                    io.set(String("s3.endpoint"), "http://127.0.0.1:" + port)
                    io.set(String("s3.access-key-id"), String("bench"))
                    io.set(String("s3.secret-access-key"), String("bench"))
                    io.set(String("s3.region"), String("us-east-1"))
                    io.set(String("s3.path-style-access"), String("true"))
                    io.rebase(dir, String("s3://bench"))
                var table = Table.load(text, io^)
                var rows = Int(table.scan().count())
                var options = ScanOptions()
                options.probe = way == 2
                var times = List[Float64]()
                var found = 0
                table.io.reset_counts()
                if port != "":
                    _ = _server_counts(port)
                for _ in range(REPEATS):
                    var t0 = perf_counter_ns()
                    for k in range(LOOKUPS):
                        var i = (k * 7919 * 101 + 13) % rows
                        var filter = _eq(
                            i + (rows * 2 if case_ != "present" else 0)
                        )
                        if case_ == "in 10":
                            filter = '["in","id",['
                            for j in range(10):
                                if j:
                                    filter += ","
                                filter += Datum.uuid_(
                                    id_of(i + j * 31 + (rows * 2 if j else 0))
                                ).to_json()
                            filter += "]]"
                        var scan = table.scan().filter(filter)
                        if not wide:
                            scan = scan.select([String("account")])
                        found += scan.to_table(options).num_rows()
                    times.append(
                        Float64(perf_counter_ns() - t0) / 1e6 / LOOKUPS
                    )
                var n = Float64(REPEATS * LOOKUPS)
                var asked = table.io.counts()
                var requests = Float64(asked.requests()) / n
                var megabytes = Float64(asked.bytes_read) / n / 1e6
                if port != "":
                    var seen = _server_counts(port)
                    requests = Float64(seen[0]) / n
                    megabytes = Float64(seen[1]) / n / 1e6
                print(
                    case_,
                    ", ",
                    ["no filters", "stats only", "bloom filters"][way],
                    ", ",
                    "all" if wide else "account",
                    ": ",
                    Float64(found) / n,
                    " rows, ",
                    _fixed(requests),
                    " requests, ",
                    _fixed(megabytes),
                    " MB, ",
                    _spread(times^),
                    " ms",
                    sep="",
                )


def _server_counts(port: String) raises -> Tuple[Int, Int]:
    var got = run("curl -s http://127.0.0.1:" + port + "/-/counts").split(" ")
    return (Int(got[0]), Int(got[1]))


def main() raises:
    var args = argv()
    if len(args) >= 4 and args[1] == "write":
        makedirs(String(args[2]), exist_ok=True)
        write(String(args[2]), Int(String(args[3])))
    elif len(args) >= 3 and args[1] == "read":
        read(String(args[2]), String(args[3]) if len(args) > 3 else String())
    else:
        print("usage: bench-bloom write <dir> <rows> | read <dir> [<port>]")
