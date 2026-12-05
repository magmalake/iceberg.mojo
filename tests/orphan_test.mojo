"""`remove_orphan_files`: what it deletes, what it never deletes, and when it
refuses to delete anything.

Run by `pixi run test` (tests/run_tests.sh). Local tables live under
$ICEBERG_TEST_ORPHAN_ROOT (a temporary directory the script makes and removes)
or `build/orphan-tests`. The S3 test runs when the script started MinIO
($ICEBERG_TEST_S3_PREFIX). MinIO stamps an object's modification time when it
is written and it cannot be backdated, so that test uses a cut of one second
with `allow_short_older_than` and moves the clock (`now_ms`) instead; the
local tests backdate files with `utimes(2)` and use the real defaults.
"""

from std.collections import Dict
from std.ffi import external_call
from std.os import getenv, makedirs
from std.os.path import exists as path_exists
from std.testing import (
    TestSuite,
    assert_equal,
    assert_false,
    assert_raises,
    assert_true,
)
from std.time import sleep

from parquet import RecordBatch

from iceberg.append import next_metadata_version
from iceberg.batch import ColumnBuilder, batch_of
from iceberg.catalog.filesystem import FilesystemCatalog, Table
from iceberg.catalog.sql import SqlCatalog
from iceberg.delete import MODE_COPY_ON_WRITE, MODE_MERGE_ON_READ
from iceberg.io import FileIO, basename, dirname
from iceberg.manage_snapshots import ManageSnapshots
from iceberg.metadata import TableMetadata
from iceberg.metadata_log import record_previous
from iceberg.orphans import (
    DAY_MS,
    DEFAULT_ORPHAN_AGE_MS,
    OrphanOptions,
    OrphanResult,
    parse_iso8601_ms,
)
from iceberg.schema import Schema
from iceberg.transforms import PartitionSpec
from iceberg.util import now_ms, uuid4, zero_pad
from iceberg.values import Datum


comptime SCHEMA = String(
    '{"schema-id":0,"type":"struct","fields":['
    '{"id":1,"name":"id","required":true,"type":"long"},'
    '{"id":2,"name":"region","required":true,"type":"string"}]}'
)


def _root() -> String:
    var r = getenv("ICEBERG_TEST_ORPHAN_ROOT", "")
    if r == "":
        r = String("build/orphan-tests")
    return r^


def _fresh(scenario: String) raises -> String:
    var dir = _root() + "/" + scenario
    var io = FileIO.local()
    try:
        var existing = io.list(dir)
        for k in range(len(existing)):
            io.delete(existing[k])
    except:
        pass
    makedirs(dir, exist_ok=True)
    return dir^


def _batch(start: Int, n: Int) raises -> RecordBatch:
    var schema = Schema.parse(SCHEMA)
    var ids = ColumnBuilder.of(schema, 1)
    var region = ColumnBuilder.of(schema, 2)
    var names = String("eu,us,apac").split(",")
    for k in range(n):
        ids.add(Datum.long_(Int64(start + k)))
        region.add(Datum.string_(String(names[(start + k) % 3])))
    return batch_of([ids^, region^])


def _append(mut table: Table, start: Int, n: Int, branch: String = "") raises:
    var tx = table.new_append()
    if branch != "":
        tx.to_branch(branch)
    tx.add_batches([_batch(start, n)])
    _ = tx.commit()
    table.refresh()


def _ids(table: Table, snapshot_id: Int64) raises -> List[Int64]:
    var rows = table.scan().use_snapshot(snapshot_id).select(["id"]).to_table()
    var out = List[Int64]()
    for r in range(rows.num_rows()):
        out.append(rows.value(r, 0).i)
    sort(out)
    return out^


def _state(table: Table) raises -> Dict[Int64, List[Int64]]:
    """Every listed snapshot's rows."""
    var out = Dict[Int64, List[Int64]]()
    for k in range(len(table.metadata.snapshots)):
        var id = table.metadata.snapshots[k].snapshot_id
        out[id] = _ids(table, id)
    return out^


def _same_state(table: Table, before: Dict[Int64, List[Int64]]) raises:
    assert_equal(len(table.metadata.snapshots), len(before))
    for e in before.items():
        var now = _ids(table, e.key)
        assert_equal(len(now), len(e.value), "rows of " + String(e.key))
        for k in range(len(now)):
            assert_equal(now[k], e.value[k])
    for k in range(len(table.metadata.refs)):
        _ = table.scan().use_ref(table.metadata.refs[k].name).to_table()


def _set_mtime(path: String, ms: Int64):
    """`utimes(2)`: both timestamps to `ms`. Two `timeval`s, each 16 bytes on
    the 64-bit targets this runs on (macOS pads its 32-bit `tv_usec`)."""
    var c = List[UInt8](capacity=path.byte_length() + 1)
    for b in path.as_bytes():
        c.append(b)
    c.append(0)
    var sec = ms // 1000
    var usec = (ms % 1000) * 1000
    var tv: List[Int64] = [sec, usec, sec, usec]
    _ = external_call["utimes", Int32](c.unsafe_ptr(), tv.unsafe_ptr())
    _ = c^
    _ = tv^


def _age_everything(dir: String, ms: Int64) raises:
    var io = FileIO.local()
    var files = io.list(dir)
    for k in range(len(files)):
        _set_mtime(io.local_path(files[k]), ms)


def _plant(path: String, size: Int, mtime_ms: Int64) raises:
    var data = List[UInt8](capacity=size)
    for k in range(size):
        data.append(UInt8(k % 251))
    var io = FileIO.local()
    io.write_all(path, data)
    if mtime_ms > 0:
        _set_mtime(path, mtime_ms)


def _names(r: OrphanResult) -> List[String]:
    var out = List[String]()
    for k in range(len(r.orphans)):
        out.append(basename(r.orphans[k].location))
    sort(out)
    return out^


def _has(names: List[String], name: String) -> Bool:
    for k in range(len(names)):
        if names[k] == name:
            return True
    return False


def _table(scenario: String, format_version: Int = 3) raises -> Table:
    var catalog = FilesystemCatalog.local(_fresh(scenario))
    var table = catalog.create_table(
        String("db"),
        String("t"),
        Schema.parse(SCHEMA),
        PartitionSpec.unpartitioned(),
        Dict[String, String](),
        format_version,
    )
    return table^


# ── the whole story, on a local v3 table ────────────────────────────────────


def test_orphans_are_exactly_the_old_unreferenced_files() raises:
    var table = _table("story")
    for b in range(4):
        _append(table, b * 6, 6)
    var tagged = table.metadata.snapshots[0].snapshot_id
    var refs = ManageSnapshots()
    refs.create_tag("t1", tagged)
    refs.create_branch("dev")
    _ = table.manage_snapshots(refs)
    table.refresh()
    _append(table, 100, 6, "dev")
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
    var before = _state(table)
    assert_true(len(before) >= 3)

    var loc = table.metadata.location
    var old = now_ms() - 10 * DAY_MS
    # Everything already there is old: what saves the referenced files is
    # that they are referenced, not their age.
    _age_everything(loc, old)
    var some_data = table.scan().plan_files()[0].data_file.file_path
    var real_size = len(table.io.read_all(some_data))
    _plant(loc + "/data/uncommitted-" + uuid4() + ".parquet", real_size, old)
    _plant(loc + "/metadata/00001-" + uuid4() + ".metadata.json", 321, old)
    _plant(loc + "/metadata/stray-" + uuid4() + ".puffin", 77, old)
    var recent = loc + "/data/in-flight-" + uuid4() + ".parquet"
    _plant(recent, 50, 0)
    var hidden = loc + "/data/.hidden.parquet.crc"
    _plant(hidden, 9, old)

    # The default is a dry run, and it names exactly the three old ones.
    var dry = table.remove_orphan_files()
    assert_true(dry.dry_run)
    var names = _names(dry)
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
    _same_state(back, before)
    assert_equal(back.column_ndv(String("id")) > 0, True)
    var again = back.remove_orphan_files()
    assert_equal(again.count(), 0)


def test_default_is_three_days_and_a_day_is_the_floor() raises:
    var table = _table("ages", 2)
    _append(table, 0, 6)
    var loc = table.metadata.location
    var now = now_ms()
    _plant(loc + "/data/two-days.parquet", 10, now - 2 * DAY_MS)
    _plant(loc + "/data/four-days.parquet", 20, now - 4 * DAY_MS)
    _plant(loc + "/data/twenty-hours.parquet", 30, now - 20 * 3_600_000)
    _age_everything(loc + "/metadata", now - 10 * DAY_MS)

    assert_equal(OrphanOptions().older_than_ms, DEFAULT_ORPHAN_AGE_MS)
    assert_equal(DEFAULT_ORPHAN_AGE_MS, 3 * DAY_MS)
    assert_true(OrphanOptions().dry_run, "dry run by default")
    var dflt = table.remove_orphan_files()
    var names = _names(dflt)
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
    _plant(loc + "/data/future.parquet", 5, now + DAY_MS)
    assert_equal(table.remove_orphan_files(DAY_MS).count(), 2)


def test_an_unreadable_manifest_aborts_with_nothing_deleted() raises:
    var table = _table("unreadable", 2)
    _append(table, 0, 6)
    _append(table, 6, 6)
    var refs = ManageSnapshots()
    refs.create_tag("old", table.metadata.snapshots[0].snapshot_id)
    _ = table.manage_snapshots(refs)
    table.refresh()
    _ = table.delete_where(String('["=","region","eu"]'), MODE_COPY_ON_WRITE)
    table.refresh()
    var loc = table.metadata.location
    var old = now_ms() - 10 * DAY_MS
    _age_everything(loc, old)
    var orphan = loc + "/data/orphan.parquet"
    _plant(orphan, 10, old)
    assert_equal(table.remove_orphan_files().count(), 1)

    # Garble one manifest; every snapshot is still listed, so it is one a
    # listed snapshot reads.
    var manifests = table.io.list(loc + "/metadata")
    var garbled = 0
    for k in range(len(manifests)):
        var p = table.io.local_path(manifests[k])
        if p.endswith(".avro") and not basename(p).startswith("snap-"):
            table.io.write_all(p, String("not avro at all").as_bytes())
            _set_mtime(p, old)
            garbled += 1
            break
    assert_equal(garbled, 1)
    with assert_raises(contains="nothing was deleted"):
        _ = table.remove_orphan_files(dry_run=False)
    assert_true(path_exists(orphan))

    # A manifest list that is gone altogether, likewise.
    var gone = _table("unreadable_list", 2)
    _append(gone, 0, 6)
    var gloc = gone.metadata.location
    _age_everything(gloc, old)
    var gorphan = gloc + "/data/orphan.parquet"
    _plant(gorphan, 10, old)
    FileIO.local().delete(gone.metadata.snapshots[0].manifest_list)
    with assert_raises(contains="nothing was deleted"):
        _ = gone.remove_orphan_files(dry_run=False)
    assert_true(path_exists(gorphan))


def test_a_newer_metadata_file_stops_the_run() raises:
    """Loaded from an old metadata file, every newer commit's files would
    look unreferenced: refused."""
    var table = _table("stale_load", 2)
    _append(table, 0, 6)
    var first = table.metadata_location
    _append(table, 6, 6)
    var loc = table.metadata.location
    _age_everything(loc, now_ms() - 10 * DAY_MS)
    var stale = Table.load_local(first)
    with assert_raises(contains="later metadata version"):
        _ = stale.remove_orphan_files(dry_run=False)
    var fresh = Table.load_local(dirname(dirname(first)))
    assert_equal(fresh.remove_orphan_files().count(), 0)
    assert_equal(len(_ids(fresh, fresh.metadata.current_snapshot_id)), 12)


def test_a_rebased_table_compares_through_the_rebase() raises:
    """A table copied elsewhere and read with `FileIO.rebase`: metadata names
    the old directory, the listing the new one."""
    var table = _table("rebase_src", 2)
    _append(table, 0, 6)
    _append(table, 6, 6)
    var src = table.metadata.location
    var dst = _fresh("rebase_dst") + "/t"
    var io = FileIO.local()
    var files = io.list(src)
    for k in range(len(files)):
        var p = io.local_path(files[k])
        var rest = String(p.removeprefix(src))
        io.write_all(dst + rest, io.read_all(p))
    for k in range(len(files)):
        io.delete(files[k])
    var old = now_ms() - 10 * DAY_MS
    _age_everything(dst, old)
    _plant(dst + "/data/orphan.parquet", 10, old)
    var moved = FileIO.local()
    moved.rebase(src, dst)
    var t = Table.load(dst, moved^)
    assert_true(t.metadata.location == src, "metadata still names the source")
    var r = t.remove_orphan_files()
    var names = _names(r)
    assert_equal(len(names), 1)
    assert_equal(names[0], "orphan.parquet")
    var done = t.remove_orphan_files(dry_run=False)
    assert_equal(len(done.deleted), 1)
    assert_equal(len(_ids(t, t.metadata.current_snapshot_id)), 12)


def test_write_paths_outside_the_table_are_not_listed() raises:
    var table = _table("write_paths", 2)
    _append(table, 0, 6)
    var m = table.metadata.copy()
    var shared = _fresh("write_paths_shared")
    m.properties[String("write.data.path")] = shared
    table.commit_metadata(m^)
    var old = now_ms() - 10 * DAY_MS
    _age_everything(table.metadata.location, old)
    _plant(shared + "/someone-elses.parquet", 10, old)
    var r = table.remove_orphan_files()
    assert_equal(r.count(), 0)
    assert_equal(len(r.skipped_locations), 1)
    assert_equal(r.skipped_locations[0], shared)
    var opt = OrphanOptions()
    opt.list_write_paths = True
    assert_equal(table.remove_orphan_files_with(opt).count(), 1)


def test_a_sql_catalog_table() raises:
    """Through a catalog: the loaded table's metadata and `FileIO`."""
    var root = _fresh("sql")
    var catalog = SqlCatalog.local(
        String("default"), "sqlite:///" + root + "/catalog.db", root + "/wh"
    )
    catalog.create_namespace(String("db"))
    _ = catalog.create_table(String("db"), String("t"), Schema.parse(SCHEMA))
    _ = catalog.append(String("db"), String("t"), [_batch(0, 6)])
    var t = catalog.load_table(String("db"), String("t"))
    var old = now_ms() - 10 * DAY_MS
    _age_everything(t.metadata.location, old)
    _plant(t.metadata.location + "/data/orphan.parquet", 10, old)
    var done = t.remove_orphan_files(dry_run=False)
    assert_equal(len(done.deleted), 1)
    var back = catalog.load_table(String("db"), String("t"))
    assert_equal(len(_ids(back, back.metadata.current_snapshot_id)), 6)


def test_iso8601_times() raises:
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


def _s3_io() -> FileIO:
    var io = FileIO.local()
    io.set(String("s3.endpoint"), getenv("AWS_ENDPOINT_URL_S3", ""))
    io.set(String("s3.access-key-id"), getenv("AWS_ACCESS_KEY_ID", ""))
    io.set(String("s3.secret-access-key"), getenv("AWS_SECRET_ACCESS_KEY", ""))
    io.set(String("s3.region"), String("us-east-1"))
    return io^


def test_s3_metadata_in_s3a_listing_in_s3() raises:
    """The table's metadata says `s3a://`; the listing answers `s3://`.

    The filesystem catalog cannot itself commit under `s3a://` (its prefix
    listing compares the `s3://` keys it gets back against the `s3a://`
    directory), so the table is written under `s3://` and then given a new
    metadata file that spells every location in it — the table location,
    manifest lists, metadata log — `s3a://`, as an older Hadoop writer
    would. The manifests inside still say `s3://`, so both spellings are in
    play at once.

    MinIO's modification times are when the object was written and cannot be
    set back, so the cut here is one second, with the override, and the
    clock is moved instead of the files."""
    var prefix = getenv("ICEBERG_TEST_S3_PREFIX", "")
    if prefix == "":
        print("SKIP test_s3_metadata_in_s3a_listing_in_s3: no MinIO")
        return
    assert_true(prefix.startswith("s3://"))
    var catalog = FilesystemCatalog(
        prefix + "orphans-" + String(now_ms()), _s3_io()
    )
    var written = catalog.create_table(
        String("db"), String("t"), Schema.parse(SCHEMA)
    )
    _append(written, 0, 6)
    _append(written, 6, 6)
    _ = written.delete_where(String('["=","region","eu"]'), MODE_COPY_ON_WRITE)
    written.refresh()

    var io = _s3_io()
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
    var before = _state(table)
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
    var names = _names(dry)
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
    _same_state(table, before)


def main() raises:
    TestSuite.discover_tests[__functions_in_module()]().run()
