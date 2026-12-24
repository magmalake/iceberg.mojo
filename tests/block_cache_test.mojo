"""Table scans over S3 through objectstore's local-disk block cache
(`block-cache.*` properties; objectstore.mojo#42). Run by `pixi run test`
(tests/run_tests.sh), which starts MinIO and `tests/s3_audit.py`.

Requests are counted at the server: MinIO reports each one it serves to
`s3_audit.py`, which writes them to `$ICEBERG_TEST_S3_AUDIT`. Without MinIO
these tests skip.
"""

from std.os import getenv, listdir, makedirs, stat
from std.os.path import exists as path_exists
from std.pathlib import Path
from std.testing import TestSuite, assert_equal, assert_true
from std.time import sleep

from parquet import RecordBatch

from iceberg.batch import ColumnBuilder, batch_of
from iceberg.catalog.filesystem import (
    FilesystemCatalog,
    Table,
    read_version_hint,
)
from iceberg.io import FileIO, basename
from iceberg.read import ScanOptions
from iceberg.schema import Schema
from iceberg.transforms import PartitionSpec
from iceberg.util import now_ms
from iceberg.values import Datum

comptime WAREHOUSE_PREFIX = String(
    "file:///Users/mseritan/dev/magmalake/iceberg.mojo/build/warehouse-root"
    "/warehouse/db"
)
"""Where the fixture tables' metadata says they are (see iceberg_test.mojo)."""

comptime SCHEMA = String(
    '{"schema-id":0,"type":"struct","fields":['
    '{"id":1,"name":"id","required":true,"type":"long"},'
    '{"id":2,"name":"a","required":false,"type":"long"},'
    '{"id":3,"name":"b","required":false,"type":"long"}]}'
)
comptime FILES = 6
comptime FILE_ROWS = 20_000
comptime BLOCK = 64 * 1024
comptime BLOCK_FILE = BLOCK + 40
"""A block on disk: the bytes and a 40-byte header."""


# ── the server's side ────────────────────────────────────────────────────────


def _skip(name: String) -> Bool:
    if (
        getenv("ICEBERG_TEST_S3") == ""
        or getenv("ICEBERG_TEST_S3_AUDIT") == ""
        or getenv("ICEBERG_TEST_BLOCK_CACHE") == ""
    ):
        print("SKIP " + name + ": no MinIO with an audit log")
        return True
    return False


def _audit_lines() raises -> List[String]:
    var text = Path(getenv("ICEBERG_TEST_S3_AUDIT")).read_text()
    var out = List[String]()
    for line in text.split("\n"):
        if line.byte_length() > 0:
            out.append(String(line))
    return out^


struct Requests(Copyable, Movable):
    """The requests MinIO served between a mark and `since`."""

    var gets: List[String]
    """`<bucket>/<key> <status>` of each GetObject, but for `_settle`'s."""
    var heads: List[String]
    var end: Int
    """The mark after them, for the next `_requests_since`."""

    def __init__(out self, lines: List[String], first: Int, end: Int):
        self.gets = []
        self.heads = []
        self.end = end
        for k in range(first, end):
            if "/settle-" in lines[k]:
                continue
            if lines[k].startswith("GetObject "):
                self.gets.append(String(lines[k].removeprefix("GetObject ")))
            elif lines[k].startswith("HeadObject "):
                self.heads.append(String(lines[k].removeprefix("HeadObject ")))

    def data_gets(self) -> List[String]:
        """The GETs of anything but `version-hint.text`, the pointer that has
        to be read again every time."""
        var out = List[String]()
        for ref g in self.gets:
            if "/version-hint.text " not in g:
                out.append(g)
        return out^


def _settle() raises -> Int:
    """Waits until the log has every request made so far, and returns its
    length. Records are posted after the response, so this asks for a key of
    its own, waits for the record of that, and then for the log to be still.
    """
    var probe = String("settle-", now_ms(), "-", len(_audit_lines()))
    _ = _io().exists(getenv("ICEBERG_TEST_S3_PREFIX") + probe)
    var seen = False
    var last = -1
    var still = 0
    for _ in range(600):
        var lines = _audit_lines()
        if not seen:
            for ref line in lines:
                if probe in line:
                    seen = True
        still = still + 1 if len(lines) == last else 0
        if seen and still >= 10:
            return len(lines)
        last = len(lines)
        sleep(0.02)
    raise Error("MinIO's audit log never showed " + probe)


def _requests_since(mark: Int) raises -> Requests:
    var end = _settle()
    return Requests(_audit_lines(), mark, end)


# ── the client's side ────────────────────────────────────────────────────────


def _io() raises -> FileIO:
    var io = FileIO.local()
    io.set("s3.endpoint", getenv("AWS_ENDPOINT_URL_S3"))
    io.set("s3.access-key-id", getenv("AWS_ACCESS_KEY_ID"))
    io.set("s3.secret-access-key", getenv("AWS_SECRET_ACCESS_KEY"))
    io.set("s3.region", "us-east-1")
    io.rebase(WAREHOUSE_PREFIX, getenv("ICEBERG_TEST_S3"))
    return io^


def _cached_io(
    directory: String, max_bytes: Int = 64 * 1024 * 1024
) raises -> FileIO:
    var io = _io()
    io.set("block-cache.directory", directory)
    io.set("block-cache.block-size", String(BLOCK))
    io.set("block-cache.max-bytes", String(max_bytes))
    return io^


def _cache_dir(name: String) -> String:
    """A directory no earlier test, in this process or another, has used."""
    return String(getenv("ICEBERG_TEST_BLOCK_CACHE"), "/", name, "-", now_ms())


def _on_disk(directory: String) raises -> Int:
    """Bytes of every file under a cache directory, counted by looking."""
    var total = 0
    for sub in listdir(directory):
        var path = directory + "/" + String(sub)
        if String(sub).startswith("."):
            continue  # lock files
        for f in listdir(path):
            total += Int(stat(path + "/" + String(f)).st_size)
    return total


def _mix(i: Int) -> Int64:
    """Numbers that don't compress, so that the files have some size."""
    var x = UInt64(i + 1) * 0x9E3779B97F4A7C15
    x ^= x >> 29
    x *= 0xBF58476D1CE4E5B9
    return Int64((x ^ (x >> 32)) >> 1)


def _batch(schema: Schema, start: Int, n: Int) raises -> RecordBatch:
    var ids = ColumnBuilder.of(schema, 1)
    var a = ColumnBuilder.of(schema, 2)
    var b = ColumnBuilder.of(schema, 3)
    for i in range(start, start + n):
        ids.add(Datum.long_(Int64(i)))
        a.add(Datum.long_(_mix(i)))
        b.add(Datum.long_(_mix(-i)))
    return batch_of([ids^, a^, b^])


def _warehouse() -> String:
    return getenv("ICEBERG_TEST_S3_PREFIX") + "block-cache"


def _append(mut table: Table, start: Int, n: Int) raises:
    var tx = table.new_append()
    tx.add_batches([_batch(Schema.parse(SCHEMA), start, n)])
    assert_equal(Int(tx.commit()), n)
    table.refresh()


def _new_table(name: String, files: Int, rows: Int) raises -> String:
    """A table of `files` files, written without the cache; its location."""
    var catalog = FilesystemCatalog(_warehouse(), _io())
    var table = catalog.create_table(
        "db", name, Schema.parse(SCHEMA), PartitionSpec.unpartitioned()
    )
    for k in range(files):
        _append(table, k * rows, rows)
    return table.metadata.location


# ── scans ────────────────────────────────────────────────────────────────────


struct Digest(Copyable, Movable):
    """The rows of a scan in order, folded; nulls and types included."""

    var rows: Int
    var hash: UInt64

    def __init__(out self):
        self.rows = 0
        self.hash = 0xCBF29CE484222325

    def add(mut self, text: String):
        for b in text.as_bytes():
            self.hash = (self.hash ^ UInt64(b)) * 0x100000001B3

    def text(self) -> String:
        return String(self.rows, " rows, ", self.hash)


comptime PATHS = 10


def _scan(table: Table, path: Int) raises -> String:
    """The table read one of the ways iceberg reads: the rows, folded. Folds
    of the same path compare; the batch boundaries differ between paths."""
    var o = ScanOptions()
    var scan = table.scan()
    var d = Digest()
    if path == 1:
        o.pipelined_open = False
    elif path == 2:
        o.overlap_io = False
    elif path == 3:
        o.pipelined_open = False
        o.overlap_io = False
    elif path == 4:
        o.files_at_once = 1
    elif path == 5:
        o.num_workers = 4
    elif path == 6:
        o.limit = 1 << 40
    elif path == 7:
        scan = scan.with_split_size(1)
        o.num_workers = 4
    if path < 8:
        var got = scan.to_table(o)
        d.rows = got.num_rows()
        for r in range(got.num_rows()):
            for c in range(got.num_columns()):
                d.add(got.cell(r, c))
                d.add("|")
    elif path == 8:
        var reader = scan.to_batch_reader(o)
        while True:
            var b = reader.next_batch()
            if not b:
                break
            d.rows += b.value().num_rows
            for k in range(len(b.value().arena.nodes)):
                ref a = b.value().arena.nodes[k]
                d.add(String(a.length, ":", a.null_count, ":"))
                for v in a.values:
                    d.hash = (d.hash ^ UInt64(v)) * 0x100000001B3
    else:
        # A filter, so that the count has to read files.
        d.rows = Int(scan.filter('[">","id",1]').count(o))
    return d.text()


def _path_name(path: Int) -> String:
    var names: List[String] = [
        "default",
        "two-round open",
        "no overlap",
        "two-round open, no overlap",
        "one file at a time",
        "4 workers",
        "limit",
        "splits on 4 workers",
        "batch reader",
        "count",
    ]
    return names[path]


def _check_every_path(location: String, name: String) raises:
    """Each scan path with a cache of its own: the rows of the uncached scan
    twice, the second time with no GET but the version hint's, and again as
    another process sharing the directory would read."""
    var mark = _settle()
    for path in range(PATHS):
        var what = String(name, ", ", _path_name(path))
        var want = _scan(Table.load(location, _io()), path)
        var uncached = _requests_since(mark)
        var off = uncached.data_gets()
        assert_true(len(off) > 0, what + ": the uncached scan made no GET")

        var dir = _cache_dir(String(name, "-", path))
        assert_equal(_scan(Table.load(location, _cached_io(dir)), path), want)
        var first = _requests_since(uncached.end)
        assert_true(len(first.data_gets()) > 0, what + ": no GET when cold")

        assert_equal(_scan(Table.load(location, _cached_io(dir)), path), want)
        var second = _requests_since(first.end)
        assert_equal(
            len(second.data_gets()),
            0,
            what
            + ": read again: "
            + String(second.data_gets()[0] if second.data_gets() else ""),
        )

        # The same directory under another spelling gets an index of its own,
        # as in another process.
        assert_equal(
            _scan(Table.load(location, _cached_io(dir + "/.")), path), want
        )
        var other = _requests_since(second.end)
        assert_equal(len(other.data_gets()), 0, what)
        mark = other.end

        var used = _on_disk(dir)
        assert_true(used > 0 and used <= 64 * 1024 * 1024, what)
        print(
            "    ",
            what,
            ": GETs uncached ",
            len(uncached.gets),
            ", first ",
            len(first.gets),
            ", second ",
            len(second.gets),
            " (HEADs ",
            len(uncached.heads),
            ", ",
            len(first.heads),
            ", ",
            len(second.heads),
            "), ",
            used,
            " bytes cached",
            sep="",
        )


def test_s3_second_scan_makes_no_gets() raises:
    if _skip("test_s3_second_scan_makes_no_gets"):
        return
    var location = _new_table(String("scan", now_ms()), FILES, FILE_ROWS)
    _check_every_path(location, "written")


def test_s3_second_scan_of_deletes_makes_no_gets() raises:
    """The same with position deletes, from another writer's table."""
    if _skip("test_s3_second_scan_of_deletes_makes_no_gets"):
        return
    _check_every_path(getenv("ICEBERG_TEST_S3") + "/deletes_v2", "deletes_v2")


def test_s3_immutable_suffixes_need_no_heads() raises:
    """Data files and manifests declared immutable are not asked about at all
    in a second scan."""
    if _skip("test_s3_immutable_suffixes_need_no_heads"):
        return
    var location = _new_table(String("immutable", now_ms()), 2, 1000)
    var io = _cached_io(_cache_dir("immutable"))
    io.set("block-cache.immutable-suffixes", ".parquet,.avro")
    var want = _scan(Table.load(location, _io()), 0)
    assert_equal(_scan(Table.load(location, io.copy()), 0), want)
    var mark = _settle()
    assert_equal(_scan(Table.load(location, io.copy()), 0), want)
    var second = _requests_since(mark)
    assert_equal(len(second.data_gets()), 0)
    for ref h in second.heads:
        assert_true(".parquet " not in h and ".avro " not in h, h)
    print("     immutable suffixes: second scan HEADs", len(second.heads))


def test_s3_cache_smaller_than_the_table() raises:
    """Blocks come and go; the rows stay right and the directory stays within
    its budget, looked at between batches and after every scan."""
    if _skip("test_s3_cache_smaller_than_the_table"):
        return
    var location = _new_table(String("small", now_ms()), FILES, FILE_ROWS)
    var budget = 8 * BLOCK_FILE
    var dir = _cache_dir("small")
    var io = _cached_io(dir, budget)
    var size = 0
    for t in Table.load(location, _io()).scan().plan_files():
        size += Int(t.data_file.file_size_in_bytes)
    assert_true(size > 3 * budget, String(size, " bytes of data"))
    var peak = 0
    for path in range(PATHS):
        var want = _scan(Table.load(location, _io()), path)
        for _ in range(2):
            var got = _scan(Table.load(location, io.copy()), path)
            assert_equal(got, want, _path_name(path))
            var used = _on_disk(dir)
            peak = max(peak, used)
            assert_true(used <= budget, String(used, " bytes over ", budget))
    var o = ScanOptions()
    o.overlap_io = False
    o.files_at_once = 1
    var reader = Table.load(location, io.copy()).scan().to_batch_reader(o)
    while reader.next_batch():
        var used = _on_disk(dir)
        peak = max(peak, used)
        assert_true(used <= budget, String(used, " bytes over ", budget))
    assert_true(peak > budget // 2, "the cache was hardly used")
    print(
        "     table ", size, " bytes, budget ", budget, ", peak ", peak, sep=""
    )


def test_s3_commits_are_seen_through_the_cache() raises:
    """A commit by a writer that knows nothing of the cache is seen by the
    next load, and by a refresh, whatever the reader's settings: the version
    hint is never cached, and a new version is a new metadata file."""
    if _skip("test_s3_commits_are_seen_through_the_cache"):
        return
    for setting in range(3):
        var location = _new_table(String("commit", setting, now_ms()), 1, 100)
        var io = _cached_io(_cache_dir(String("commit", setting)))
        if setting > 0:
            io.set("block-cache.immutable-suffixes", ".parquet,.avro,.json")
        if setting > 1:
            io.set("block-cache.version-max-age-ms", "3600000")
        var open = Table.load(location, io.copy())
        for k in range(1, 4):
            var writer = Table.load(location, _io())
            _append(writer, k * 100, 100)
            var want = _scan(writer, 0)
            # Asked for directly, because a load that starts from an old hint
            # still finds its way forward to the newest metadata file.
            assert_equal(
                read_version_hint(io, location + "/metadata"),
                read_version_hint(_io(), location + "/metadata"),
            )
            assert_equal(_scan(Table.load(location, io.copy()), 0), want)
            open.refresh()
            assert_equal(_scan(open, 0), want)
            assert_true(want.startswith(String((k + 1) * 100, " rows")), want)


def _hadoop_name(location: String) raises:
    """Gives the table's metadata file the name Hadoop tables use,
    `v<N>.metadata.json`, which a table recreated in place has again."""
    var io = _io()
    var path = Table.load(location, io.copy()).metadata_location
    io.write_all(
        location + "/metadata/v2.metadata.json", Span(io.read_all(path))
    )
    io.delete(path)


def test_s3_table_recreated_in_place() raises:
    """Dropped and created again at the same location, a table can have the
    same metadata file name with other contents. By default (nothing declared
    immutable) the reader's cache must not answer with the old ones."""
    if _skip("test_s3_table_recreated_in_place"):
        return
    var name = String("again", now_ms())
    var io = _cached_io(_cache_dir("again"))
    var location = _new_table(name, 1, 100)
    _hadoop_name(location)
    for _ in range(2):
        var before = Table.load(location, io.copy())
        assert_equal(basename(before.metadata_location), "v2.metadata.json")
        assert_true(_scan(before, 0).startswith("100 rows"))
    FilesystemCatalog(_warehouse(), _io()).drop_table("db", name)
    assert_equal(_new_table(name, 1, 50), location)
    _hadoop_name(location)
    var after = Table.load(location, io.copy())
    assert_equal(basename(after.metadata_location), "v2.metadata.json")
    assert_true(_scan(after, 0).startswith("50 rows"))


def main() raises:
    TestSuite.discover_tests[__functions_in_module()]().run()
