"""What a streamed scan holds at once, against how the table is laid out.

    scan_memory write <warehouse> <name> <rows> <files> <row-group-rows>
    scan_memory scan <table-location> <split-bytes> [<batch-rows>]

`write` makes `db.<name>` under a filesystem warehouse: `rows` rows of four
8-byte columns that neither a dictionary nor a codec can shrink, in `files`
uncompressed Parquet files of `row-group-rows`-row groups, streamed to disk
a row group at a time so the writer never holds a file.

`scan` folds the table through `to_batch_reader` — rows and a checksum of the
`id` column — and prints the wall time and this process's peak resident size
(`getrusage`), which is valid because a process makes one scan. An `s3://`
location reads through `$AWS_ENDPOINT_URL_S3` with `$ICEBERG_SCAN_REBASE`
(`<old-prefix>=<new-prefix>`) applied to every path, as the S3 tests do.
"""

from std.collections import Dict
from std.ffi import external_call
from std.os import getenv, makedirs
from std.sys import argv
from std.sys.info import CompilationTarget
from std.time import perf_counter_ns

from parquet import FileSink, ParquetWriter, WriterOptions
from parquet.codec import AllCodecs
from thrift import CompressionCodec

from iceberg.batch import ColumnBuilder, batch_of
from iceberg.catalog.filesystem import FilesystemCatalog, Table
from iceberg.io import FileIO, join_path
from iceberg.read import ScanOptions
from iceberg.schema import Schema
from iceberg.transforms import PartitionSpec
from iceberg.values import Datum
from iceberg.write import WriteOptions, data_file_from_footer


comptime SCHEMA_JSON = String(
    '{"schema-id":0,"type":"struct","fields":['
    '{"id":1,"name":"id","required":true,"type":"long"},'
    '{"id":2,"name":"a","required":true,"type":"long"},'
    '{"id":3,"name":"b","required":true,"type":"long"},'
    '{"id":4,"name":"c","required":true,"type":"long"}]}'
)


def peak_rss_bytes() -> Int:
    """This process's peak resident size: `ru_maxrss`, bytes on macOS and
    KiB on Linux."""
    var usage = List[Int64](length=18, fill=0)
    _ = external_call["getrusage", Int32](Int32(0), usage.unsafe_ptr())
    # Two `timeval`s (16 bytes each) come first, then `ru_maxrss`.
    var raw = Int(usage[4])
    comptime if CompilationTarget.is_linux():
        return raw * 1024
    else:
        return raw


def _mix(i: Int) -> Int64:
    var x = UInt64(i) * 0x9E3779B97F4A7C15
    x ^= x >> 29
    return Int64(x & 0x3FFFFFFFFFFFFFFF)


def write_table(
    warehouse: String, name: String, rows: Int, files: Int, group: Int
) raises:
    makedirs(warehouse, exist_ok=True)
    var catalog = FilesystemCatalog.local(warehouse)
    var schema = Schema.parse(SCHEMA_JSON)
    var table = catalog.create_table(
        String("db"),
        name,
        schema,
        PartitionSpec.unpartitioned(),
        Dict[String, String](),
        2,
    )
    var options = WriteOptions()
    options.codec = String("uncompressed")
    options.use_dictionary = False
    var dir = join_path(table.metadata.location, "data")
    makedirs(dir, exist_ok=True)
    var tx = table.new_append()
    var per_file = rows // files
    var at = 0
    for f in range(files):
        var n_file = per_file if f < files - 1 else rows - at
        var path = join_path(dir, String("part-", f, ".parquet"))
        var opts = WriterOptions()
        opts.codec = CompressionCodec.UNCOMPRESSED.value
        opts.row_group_size = group
        opts.use_dictionary = False
        var writer = ParquetWriter[AllCodecs](opts^)
        writer.add_metadata("iceberg.schema", schema.to_json())
        var sink = FileSink(path)
        var done = 0
        while done < n_file:
            var n = min(group, n_file - done)
            var cols = List[ColumnBuilder]()
            for id in range(1, 5):
                var col = ColumnBuilder.of(schema, id)
                for k in range(n):
                    var i = at + done + k
                    if id == 1:
                        col.add_int(Int64(i))
                    else:
                        col.add_int(_mix(i * 3 + id))
                cols.append(col^)
            var batch = batch_of(cols)
            writer.write_batch_to(batch.arena, batch.roots, sink)
            done += n
        var written = writer^.finish_to(sink)
        sink.close()
        tx.add_data_file(
            data_file_from_footer(
                written.metadata,
                written.file_size,
                path,
                schema,
                PartitionSpec.unpartitioned(),
                List[Datum](),
                0,
                options,
            )
        )
        at += n_file
    _ = tx.commit()
    print("wrote", rows, "rows in", files, "files to", table.metadata.location)


def scan_table(location: String, split: Int, batch_rows: Int) raises:
    var io = FileIO.local()
    if location.startswith("s3://"):
        io.set(String("s3.endpoint"), getenv("AWS_ENDPOINT_URL_S3", ""))
        io.set(String("s3.access-key-id"), getenv("AWS_ACCESS_KEY_ID", ""))
        io.set(
            String("s3.secret-access-key"), getenv("AWS_SECRET_ACCESS_KEY", "")
        )
        io.set(String("s3.region"), String("us-east-1"))
        var rebase = getenv("ICEBERG_SCAN_REBASE", "")
        if rebase != "":
            var parts = rebase.split("=")
            io.rebase(String(parts[0]), String(parts[1]))
    var t = Table.load(location, io^)
    var options = ScanOptions()
    options.split_size = split
    if batch_rows > 0:
        options.batch_size = batch_rows
    var at_once = getenv("ICEBERG_SCAN_FILES_AT_ONCE", "")
    if at_once != "":
        options.files_at_once = Int(at_once)
    if getenv("ICEBERG_SCAN_OVERLAP", "1") == "0":
        options.overlap_io = False
    var t0 = perf_counter_ns()
    var reader = t.scan().with_split_size(split).to_batch_reader(options)
    var tasks = reader.num_tasks()
    var rows = 0
    var batches = 0
    var checksum: Int64 = 0
    while True:
        var next = reader.next_batch()
        if not next:
            break
        var batch = next.take()
        rows += batch.num_rows
        batches += 1
        ref ids = batch.column(0)
        var p = ids.values.unsafe_ptr().unsafe_bitcast[Int64]()
        for k in range(batch.num_rows):
            checksum += p[k]
    var ms = (perf_counter_ns() - t0) // 1_000_000
    print(
        "tasks",
        tasks,
        "batches",
        batches,
        "rows",
        rows,
        "checksum",
        checksum,
        "ms",
        ms,
        "peak_rss_mib",
        peak_rss_bytes() // (1024 * 1024),
    )


def main() raises:
    var args = argv()
    if len(args) >= 7 and args[1] == "write":
        write_table(
            String(args[2]),
            String(args[3]),
            Int(args[4]),
            Int(args[5]),
            Int(args[6]),
        )
    elif len(args) >= 4 and args[1] == "scan":
        var batch_rows = Int(args[4]) if len(args) >= 5 else 0
        scan_table(String(args[2]), Int(args[3]), batch_rows)
    else:
        print(
            "usage: scan_memory write <warehouse> <name> <rows> <files>"
            " <row-group-rows>\n       scan_memory scan <table-location>"
            " <split-bytes> [<batch-rows>]"
        )
