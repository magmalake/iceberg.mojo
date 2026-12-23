"""Build the tables the write path is verified against.

Ten **append** tables — five partitioning shapes x format versions 2 and 3 —
each created empty and then appended to three times, so each has three
snapshots.

Then twenty-one **delete and overwrite** tables, in the `del` namespace, each
built the same way and then modified once:

* `mor_<shape>_v<n>` — a merge-on-read `DELETE WHERE region = 'eu'`, which is
  a deletion vector per affected data file on v3 and a position delete file
  per partition on v2;
* `cow_<shape>_v<n>` — the same delete, copy-on-write, which rewrites the
  affected data files and leaves no delete file at all;
* `mor_twice_v3` — two merge-on-read deletes against the same data file, so
  the second vector has to absorb the first;
* `ovw_all_v2` — an unfiltered overwrite; `ovw_filter_v3` — a filtered one;
* `dyn_ident_v<n>` — a dynamic partition overwrite, which must replace the
  `eu` partition and leave the other four alone.

Then eight tables in the `evo` namespace whose **partition spec changed**
between appends (`identity(region)`, then `day(ts)` and `bucket[4](id)`):
`spec_v<n>`, which goes on to a third spec; `mor_v<n>` and `cow_v<n>`, a
delete with rows in files of both specs; `ovw_v2`, a filtered overwrite
across both; and `exp_v2`, that delete followed by an expiry. Each comes
with `<name>.plans.json`, the files this library plans for three filters,
for PyIceberg to plan too.

Sixteen tables in the `upd` namespace, each seeded the same way and then
changed once by a **row-level UPDATE or MERGE**: `upd_<mode>_<shape>_v<n>`
sets `amount = 99.5, ok = true WHERE region = 'eu'`, and
`mrg_<mode>_<shape>_v<n>` upserts ids 3, 100, 7 and 101 (region `emea`) on
`id` — copy-on-write and merge-on-read, unpartitioned and
`identity(region)`, v2 and v3.

Two tables in the `lists` namespace, `prim_v2` and `prim_v3`, hold
`list<primitive>` columns built by `ColumnBuilder` rather than from JSON, and
`lists/rows.json` holds their rows.

Then two tables in the `refs` namespace (`refs_v2`, `refs_v3`, partitioned
by `identity(region)`) with **branches and tags**: tags and branches with
retention settings, an append, a merge-on-read delete and an overwrite on a
branch, a dynamic partition overwrite on a branch its first write creates, a
rename, a fast-forward, a dropped tag, then an expiry that a tag survives
(see `write_ref_tables`).

One table in the `bloom` namespace has **bloom filters** on every column that
can have one, through the `write.parquet.bloom-filter-*` properties, for
`tools/verify_bloom.py`.

Everything here goes through the public API: `FilesystemCatalog.create_table`,
`Table.new_append()`, `commit()`, `delete_where()`, `overwrite()`,
`dynamic_partition_overwrite()`, `update()`, `merge()`.

`tools/verify_written.py` then reads every one of them with PyIceberg 0.11.1
and DuckDB 1.5.5 and compares rows, snapshots, partition values and statistics
against the manifest this writer produced.

    write-tables <warehouse-dir>
"""

from std.sys import argv

from parquet import RecordBatch

from iceberg.batch import (
    ColumnBuilder,
    NestedBuilder,
    batch_of,
    batch_of_columns,
)
from iceberg.json import Json, parse_json
from iceberg.catalog.filesystem import FilesystemCatalog, Table
from iceberg.io import FileIO, join_path
from iceberg.manage_snapshots import ManageSnapshots
from iceberg.orphans import OrphanOptions
from iceberg.schema import Schema
from iceberg.transforms import PartitionField, PartitionSpec, parse_transform
from iceberg.update_spec import UpdateSpec
from iceberg.values import Datum


comptime SCHEMA_JSON = String(
    '{"schema-id":0,"type":"struct","fields":['
    '{"id":1,"name":"id","required":true,"type":"long"},'
    '{"id":2,"name":"region","required":true,"type":"string"},'
    '{"id":3,"name":"amount","required":false,"type":"double"},'
    '{"id":4,"name":"ts","required":false,"type":"timestamp"},'
    '{"id":5,"name":"ok","required":false,"type":"boolean"}]}'
)

comptime DAY_2024_01_01: Int64 = 19723
comptime MICROS_PER_DAY: Int64 = 86400000000
comptime REGIONS = String("eu,us,apac,latam,emea")


def region_of(i: Int) raises -> String:
    var parts = REGIONS.split(",")
    return String(parts[i % 5])


def make_batch(schema: Schema, start: Int, n: Int) raises -> RecordBatch:
    """`n` rows starting at `start`, with nulls in `amount` and in `ok`."""
    var ids = ColumnBuilder.of(schema, 1)
    var region = ColumnBuilder.of(schema, 2)
    var amount = ColumnBuilder.of(schema, 3)
    var ts = ColumnBuilder.of(schema, 4)
    var ok = ColumnBuilder.of(schema, 5)
    for k in range(n):
        var i = start + k
        ids.add(Datum.long_(Int64(i)))
        region.add(Datum.string_(region_of(i)))
        if i % 4 == 0:
            amount.add_null()
        else:
            amount.add(Datum.double_(Float64(i) * 1.5))
        ts.add(
            Datum.integral(
                ts.kind,
                (DAY_2024_01_01 + Int64(i % 3)) * MICROS_PER_DAY
                + Int64(i) * 1000,
            )
        )
        if i % 5 == 0:
            ok.add_null()
        else:
            ok.add(Datum.bool_(i % 2 == 0))
    return batch_of([ids^, region^, amount^, ts^, ok^])


def spec_for(kind: String) raises -> PartitionSpec:
    if kind == "unpartitioned":
        return PartitionSpec.unpartitioned()
    if kind == "ident":
        return PartitionSpec(
            0,
            [
                PartitionField.single(
                    2, 1000, String("region"), parse_transform("identity")
                )
            ],
        )
    if kind == "bucket":
        return PartitionSpec(
            0,
            [
                PartitionField.single(
                    1, 1000, String("id_bucket"), parse_transform("bucket[4]")
                )
            ],
        )
    if kind == "day":
        return PartitionSpec(
            0,
            [
                PartitionField.single(
                    4, 1000, String("ts_day"), parse_transform("day")
                )
            ],
        )
    if kind == "trunc":
        return PartitionSpec(
            0,
            [
                PartitionField.single(
                    2,
                    1000,
                    String("region_trunc"),
                    parse_transform("truncate[3]"),
                )
            ],
        )
    raise Error("unknown partition shape: " + kind)


def main() raises:
    var args = argv()
    if len(args) < 2:
        print("usage: write-tables <warehouse-dir>")
        return
    var warehouse = String(args[1])
    var catalog = FilesystemCatalog.local(warehouse)
    var schema = Schema.parse(SCHEMA_JSON)
    var shapes: List[String] = [
        String("unpartitioned"),
        String("ident"),
        String("bucket"),
        String("day"),
        String("trunc"),
    ]
    var versions: List[Int] = [2, 3]
    for vi in range(len(versions)):
        var v = versions[vi]
        for si in range(len(shapes)):
            var name = shapes[si] + "_v" + String(v)
            var table = catalog.create_table(
                String("db"),
                name,
                schema,
                spec_for(shapes[si]),
                Dict[String, String](),
                v,
            )
            var total: Int64 = 0
            for b in range(3):
                var batches = List[RecordBatch]()
                batches.append(make_batch(schema, b * 6, 6))
                var tx = table.new_append()
                tx.add_batches(batches)
                total += tx.commit()
                table.refresh()
            print(
                "wrote db." + name,
                "v" + String(v),
                String(total) + " rows",
                String(len(table.metadata.snapshots)) + " snapshots",
                "next-row-id=" + String(table.metadata.next_row_id),
            )
    # Write options that change the bytes and not the rows: PyIceberg and
    # DuckDB must read these exactly like the tables above.
    var tuned: List[String] = [String("zstd9_v2"), String("nodict_v2")]
    for ti in range(len(tuned)):
        var props = Dict[String, String]()
        if ti == 0:
            props[String("write.parquet.compression-codec")] = String("zstd")
            props[String("write.parquet.compression-level")] = String("9")
        else:
            props[String("write.parquet.dict-size-bytes")] = String("0")
            props[String("write.parquet.row-group-size-rows")] = String("4")
        var table = catalog.create_table(
            String("db"),
            tuned[ti],
            schema,
            spec_for(String("unpartitioned")),
            props^,
            2,
        )
        var total: Int64 = 0
        for b in range(3):
            var batches = List[RecordBatch]()
            batches.append(make_batch(schema, b * 6, 6))
            var tx = table.new_append()
            tx.add_batches(batches)
            total += tx.commit()
            table.refresh()
        print("wrote db." + tuned[ti], String(total) + " rows")
    write_delete_tables(catalog, schema)
    write_upsert_tables(catalog, schema)
    write_expire_tables(catalog, schema, warehouse)
    write_nested_tables(catalog, warehouse)
    write_list_tables(catalog, warehouse)
    write_evolved_tables(catalog, schema, warehouse)
    write_ref_tables(catalog, schema)
    write_variant_tables(catalog, warehouse)
    write_bloom_table(catalog)


comptime BLOOM_SCHEMA = String(
    '{"schema-id":0,"type":"struct","fields":['
    '{"id":1,"name":"l","required":true,"type":"long"},'
    '{"id":2,"name":"i","required":false,"type":"int"},'
    '{"id":3,"name":"f","required":false,"type":"float"},'
    '{"id":4,"name":"d","required":false,"type":"double"},'
    '{"id":5,"name":"s","required":false,"type":"string"},'
    '{"id":6,"name":"b","required":false,"type":"binary"},'
    '{"id":7,"name":"u","required":false,"type":"uuid"},'
    '{"id":8,"name":"day","required":false,"type":"date"},'
    '{"id":9,"name":"ts","required":false,"type":"timestamp"},'
    '{"id":10,"name":"tz","required":false,"type":"timestamptz"},'
    '{"id":11,"name":"d37","required":false,"type":"decimal(37,2)"},'
    '{"id":12,"name":"d9","required":false,"type":"decimal(9,2)"},'
    '{"id":13,"name":"ok","required":false,"type":"boolean"}]}'
)


def write_bloom_table(catalog: FilesystemCatalog) raises:
    """`bloom.all_v2`: 3,000 rows in one file of three row groups, values in no
    order. `d9` and `ok` are asked for and get no filter."""
    var schema = Schema.parse(BLOOM_SCHEMA)
    var props = Dict[String, String]()
    props["write.parquet.row-group-size-rows"] = "1000"
    for ref c in schema.columns():
        props["write.parquet.bloom-filter-enabled.column." + c.name] = "true"
    props["write.parquet.bloom-filter-fpp.column.l"] = "0.001"
    props["write.parquet.bloom-filter-ndv.column.i"] = "5000"
    var cols = List[ColumnBuilder]()
    for ref c in schema.columns():
        var col = ColumnBuilder.of(schema, c.id)
        for i in range(3000):
            var x = Int64(i + 1) * 2654435761 % 4294967296 - 2147483648
            var raw = List[UInt8]()
            for k in range(16):
                raw.append(UInt8((x >> Int64(k % 4 * 8)) & 0xFF) ^ UInt8(k))
            if c.id > 1 and i % 11 == 4:
                col.add_null()
            elif c.name == "f" or c.name == "d":
                col.add_float(Float64(Float32(x)) / 8)
            elif c.name == "s":
                col.add(Datum.string_(String("é" if i % 2 else "k", x)))
            elif c.name == "b":
                raw.shrink(4 + i % 9)
                col.add(Datum.binary_(raw^))
            elif c.name == "u":
                col.add(Datum.uuid_(raw^))
            elif c.name == "day":
                col.add_int(x % 20000)
            elif c.name == "ts" or c.name == "tz":
                col.add_int(x * 100_003)
            elif c.name == "d37":
                col.add(Datum.decimal_int(x * 1_000_003, 37, 2))
            elif c.name == "d9":
                col.add(Datum.decimal_int(x % 999_999_999, 9, 2))
            elif c.name == "ok":
                col.add_bool(i % 2 == 0)
            else:
                col.add_int(x)
        cols.append(col^)
    var table = catalog.create_table(
        String("bloom"),
        String("all_v2"),
        schema,
        PartitionSpec.unpartitioned(),
        props^,
        2,
    )
    var tx = table.new_append()
    tx.add(batch_of(cols))
    print("wrote bloom.all_v2", String(tx.commit()) + " rows")


def seeded(
    catalog: FilesystemCatalog,
    schema: Schema,
    name: String,
    shape: String,
    version: Int,
    mode: String,
) raises -> Table:
    """A table with the standard three appends, and a delete mode set."""
    var props = Dict[String, String]()
    if mode != "":
        props["write.delete.mode"] = mode
    var table = catalog.create_table(
        String("del"), name, schema, spec_for(shape), props^, version
    )
    for b in range(3):
        var batches = List[RecordBatch]()
        batches.append(make_batch(schema, b * 6, 6))
        var tx = table.new_append()
        tx.add_batches(batches)
        _ = tx.commit()
        table.refresh()
    return table^


def report(name: String, table: Table, note: String) raises:
    var rows = table.scan().to_table().num_rows()
    print(
        "wrote del." + name,
        "v" + String(table.metadata.format_version),
        String(rows) + " rows",
        String(len(table.metadata.snapshots)) + " snapshots",
        note,
    )


def write_delete_tables(catalog: FilesystemCatalog, schema: Schema) raises:
    var shapes: List[String] = [
        String("unpartitioned"),
        String("ident"),
        String("bucket"),
        String("day"),
    ]
    var versions: List[Int] = [2, 3]
    for vi in range(len(versions)):
        var v = versions[vi]
        for si in range(len(shapes)):
            var mor = "mor_" + shapes[si] + "_v" + String(v)
            var t = seeded(
                catalog, schema, mor, shapes[si], v, String("merge-on-read")
            )
            var n = t.delete_where(String('["=","region","eu"]'))
            report(mor, t, "merge-on-read delete of " + String(n) + " rows")

            var cow = "cow_" + shapes[si] + "_v" + String(v)
            var c = seeded(catalog, schema, cow, shapes[si], v, String(""))
            var m = c.delete_where(String('["=","region","eu"]'))
            report(cow, c, "copy-on-write delete of " + String(m) + " rows")

    # Two merge-on-read deletes against the same file: the second vector has
    # to absorb the first, and the first must be marked DELETED.
    var twice = seeded(
        catalog,
        schema,
        String("mor_twice_v3"),
        String("unpartitioned"),
        3,
        String("merge-on-read"),
    )
    _ = twice.delete_where(String('["=","id",0]'))
    _ = twice.delete_where(String('["=","id",3]'))
    report(String("mor_twice_v3"), twice, "two merged deletion vectors")

    var all_ovw = seeded(
        catalog,
        schema,
        String("ovw_all_v2"),
        String("unpartitioned"),
        2,
        String(""),
    )
    var fresh = List[RecordBatch]()
    fresh.append(make_batch(schema, 100, 3))
    _ = all_ovw.overwrite(fresh)
    report(String("ovw_all_v2"), all_ovw, "unfiltered overwrite")

    var filtered = seeded(
        catalog,
        schema,
        String("ovw_filter_v3"),
        String("unpartitioned"),
        3,
        String(""),
    )
    var more = List[RecordBatch]()
    more.append(make_batch(schema, 200, 2))
    _ = filtered.overwrite(more, String('[">","id",11]'))
    report(String("ovw_filter_v3"), filtered, "overwrite where id > 11")

    # v2 equality deletes: values, not positions. PyIceberg cannot plan
    # these at all, so DuckDB is the only external reader that can check them.
    var eq = seeded(
        catalog,
        schema,
        String("eq_v2"),
        String("unpartitioned"),
        2,
        String(""),
    )
    var victims = ColumnBuilder.of(schema, 1)
    victims.add(Datum.long_(Int64(2)))
    victims.add(Datum.long_(Int64(9)))
    victims.add(Datum.long_(Int64(16)))
    _ = eq.delete_by_equality(batch_of([victims^]), [1])
    report(String("eq_v2"), eq, "equality delete of ids 2, 9 and 16")

    for vi in range(len(versions)):
        var v = versions[vi]
        var name = "dyn_ident_v" + String(v)
        var dyn = seeded(catalog, schema, name, String("ident"), v, String(""))
        var one = List[RecordBatch]()
        one.append(make_batch(schema, 100, 1))
        _ = dyn.dynamic_partition_overwrite(one)
        report(name, dyn, "dynamic overwrite of the eu partition")


# ── row-level UPDATE and MERGE ──────────────────────────────────────────────
def upsert_source(schema: Schema, ids: List[Int]) raises -> RecordBatch:
    """The merge source: region `emea`, amount `id + 0.25`, `ok` false, and
    the timestamp `make_batch` would give the id."""
    var id_col = ColumnBuilder.of(schema, 1)
    var region = ColumnBuilder.of(schema, 2)
    var amount = ColumnBuilder.of(schema, 3)
    var ts = ColumnBuilder.of(schema, 4)
    var ok = ColumnBuilder.of(schema, 5)
    for k in range(len(ids)):
        var i = ids[k]
        id_col.add(Datum.long_(Int64(i)))
        region.add(Datum.string_(String("emea")))
        amount.add(Datum.double_(Float64(i) + 0.25))
        ts.add(
            Datum.integral(
                ts.kind,
                (DAY_2024_01_01 + Int64(i % 3)) * MICROS_PER_DAY
                + Int64(i) * 1000,
            )
        )
        ok.add(Datum.bool_(False))
    return batch_of([id_col^, region^, amount^, ts^, ok^])


def write_upsert_tables(catalog: FilesystemCatalog, schema: Schema) raises:
    var shapes: List[String] = [String("unpartitioned"), String("ident")]
    var modes: List[String] = [String("copy-on-write"), String("merge-on-read")]
    for v in [2, 3]:
        for si in range(len(shapes)):
            for mi in range(len(modes)):
                var tag = (
                    ("cow_" if mi == 0 else "mor_")
                    + shapes[si]
                    + "_v"
                    + String(v)
                )
                var u = seeded_in(
                    catalog, schema, "upd_" + tag, shapes[si], v, String("upd")
                )
                var n = u.update(
                    String('["=","region","eu"]'),
                    String('{"amount":99.5,"ok":true}'),
                    modes[mi],
                )
                report_in(
                    String("upd"),
                    "upd_" + tag,
                    u,
                    modes[mi] + " update of " + String(n) + " rows",
                )
                var m = seeded_in(
                    catalog, schema, "mrg_" + tag, shapes[si], v, String("upd")
                )
                var got = m.merge(
                    upsert_source(schema, [3, 100, 7, 101]),
                    [String("id")],
                    modes[mi],
                )
                report_in(
                    String("upd"),
                    "mrg_" + tag,
                    m,
                    modes[mi]
                    + " merge: "
                    + String(got.updated)
                    + " updated, "
                    + String(got.inserted)
                    + " inserted",
                )


def seeded_in(
    catalog: FilesystemCatalog,
    schema: Schema,
    name: String,
    shape: String,
    version: Int,
    namespace: String,
) raises -> Table:
    """The standard three appends, in `namespace`."""
    var table = catalog.create_table(
        namespace,
        name,
        schema,
        spec_for(shape),
        Dict[String, String](),
        version,
    )
    for b in range(3):
        var batches = List[RecordBatch]()
        batches.append(make_batch(schema, b * 6, 6))
        var tx = table.new_append()
        tx.add_batches(batches)
        _ = tx.commit()
        table.refresh()
    return table^


def report_in(
    namespace: String, name: String, table: Table, note: String
) raises:
    var rows = table.scan().to_table().num_rows()
    print(
        "wrote " + namespace + "." + name,
        "v" + String(table.metadata.format_version),
        String(rows) + " rows",
        String(len(table.metadata.snapshots)) + " snapshots",
        note,
    )


# ── snapshot expiry ─────────────────────────────────────────────────────────
def _ids_json(table: Table) raises -> String:
    var rows = table.scan().select([String("id")]).to_table()
    var ids = List[Int64]()
    for r in range(rows.num_rows()):
        ids.append(rows.value(r, 0).i)
    for i in range(1, len(ids)):
        var j = i
        while j > 0 and ids[j] < ids[j - 1]:
            ids.swap_elements(j, j - 1)
            j -= 1
    var out = String("[")
    for k in range(len(ids)):
        if k > 0:
            out += ","
        out += String(ids[k])
    return out + "]"


def _expect(
    warehouse: String, name: String, table: Table, ids: String, note: String
) raises:
    """What `tools/verify_written.py` checks after the expiry: the same rows
    as before it, this many snapshots and metadata-log entries."""
    var doc = (
        '{"ids":'
        + ids
        + ',"snapshots":'
        + String(len(table.metadata.snapshots))
        + ',"metadata_log":'
        + String(len(table.metadata.metadata_log))
        + "}"
    )
    FileIO.local().write_text(
        join_path(join_path(warehouse, "exp"), name + ".expect.json"), doc
    )
    print(
        "wrote exp." + name,
        String(len(table.metadata.snapshots)) + " snapshots",
        note,
    )


def _remove_planted_orphans(table: Table, name: String) raises:
    """Plants an uncommitted data file and a stray Puffin file, then has
    `remove_orphan_files` delete exactly those two, with the clock moved four
    days on, past the three-day default, so that every file is old enough;
    the verifier then finds every
    referenced file still there, and nothing unreferenced left."""
    var io = FileIO.local()
    var loc = table.metadata.location
    io.write_all(loc + "/data/uncommitted-orphan.parquet", "PAR1".as_bytes())
    io.write_all(loc + "/data/stray-orphan.puffin", "PFA1".as_bytes())
    var opt = OrphanOptions()
    opt.now_ms += 4 * DAY_MS
    opt.dry_run = False
    var r = table.remove_orphan_files_with(opt)
    if len(r.deleted) != 2 or len(r.failed) != 0:
        raise Error(
            name
            + ": remove_orphan_files deleted "
            + String(len(r.deleted))
            + " files, expected the 2 planted ones"
        )
    print("removed 2 planted orphans from exp." + name)


def _seed_exp(
    catalog: FilesystemCatalog,
    schema: Schema,
    name: String,
    shape: String,
    version: Int,
    var props: Dict[String, String],
) raises -> Table:
    var table = catalog.create_table(
        String("exp"), name, schema, spec_for(shape), props^, version
    )
    for b in range(3):
        var batches = List[RecordBatch]()
        batches.append(make_batch(schema, b * 6, 6))
        var tx = table.new_append()
        tx.add_batches(batches)
        _ = tx.commit()
        table.refresh()
    return table^


def write_expire_tables(
    catalog: FilesystemCatalog, schema: Schema, warehouse: String
) raises:
    """Tables expired by this library, for PyIceberg and DuckDB to read: the
    rows must be the ones the table had before, and every file the retained
    snapshots name must still be there, and nothing else."""
    # A copy-on-write delete, more appends, then keep the last two.
    var cow = _seed_exp(
        catalog, schema, "cow_ident_v2", "ident", 2, Dict[String, String]()
    )
    _ = cow.delete_where(String('["=","region","eu"]'))
    var more = List[RecordBatch]()
    more.append(make_batch(schema, 300, 4))
    var tx = cow.new_append()
    tx.add_batches(more)
    _ = tx.commit()
    cow.refresh()
    var cow_ids = _ids_json(cow)
    var r1 = cow.expire_snapshots(-1, 2, False)
    _remove_planted_orphans(cow, "cow_ident_v2")
    _expect(
        warehouse,
        "cow_ident_v2",
        cow,
        cow_ids,
        String(len(r1.deleted_files)) + " data files deleted",
    )

    # Two merge-on-read deletes on v3 (deletion vectors), keep one.
    var mp = Dict[String, String]()
    mp["write.delete.mode"] = "merge-on-read"
    var mor = _seed_exp(catalog, schema, "mor_v3", "unpartitioned", 3, mp^)
    _ = mor.delete_where(String('["=","id",0]'))
    _ = mor.delete_where(String('["=","id",3]'))
    var mor_ids = _ids_json(mor)
    var r2 = mor.expire_snapshots(-1, 1, False)
    _remove_planted_orphans(mor, "mor_v3")
    _expect(
        warehouse,
        "mor_v3",
        mor,
        mor_ids,
        String(len(r2.deleted_files)) + " files deleted",
    )

    # A dynamic partition overwrite (a rerun of one partition), keep one.
    var dyn = _seed_exp(
        catalog, schema, "dyn_ident_v2", "ident", 2, Dict[String, String]()
    )
    var one = List[RecordBatch]()
    one.append(make_batch(schema, 100, 1))
    _ = dyn.dynamic_partition_overwrite(one)
    dyn.refresh()
    var dyn_ids = _ids_json(dyn)
    var r3 = dyn.expire_snapshots(-1, 1, False)
    _expect(
        warehouse,
        "dyn_ident_v2",
        dyn,
        dyn_ids,
        String(len(r3.deleted_files)) + " data files deleted",
    )

    # Merge-append folding small manifests (every third), then an expiry
    # that deletes the folded ones.
    var gp = Dict[String, String]()
    gp["commit.manifest.min-count-to-merge"] = "3"
    var merged = _seed_exp(catalog, schema, "merged_ident_v2", "ident", 2, gp^)
    for b in range(4):
        var batches = List[RecordBatch]()
        batches.append(make_batch(schema, 500 + b * 2, 2))
        var t3 = merged.new_append()
        t3.add_batches(batches)
        _ = t3.commit()
        merged.refresh()
    var merged_ids = _ids_json(merged)
    var r5 = merged.expire_snapshots(-1, 1, False)
    _expect(
        warehouse,
        "merged_ident_v2",
        merged,
        merged_ids,
        String(len(r5.deleted_manifests)) + " manifests and lists deleted",
    )

    # Old metadata files deleted after commit, two kept in the log; then an
    # expiry by the table's own history.expire.* properties.
    var lp = Dict[String, String]()
    lp["write.metadata.delete-after-commit.enabled"] = "true"
    lp["write.metadata.previous-versions-max"] = "2"
    lp["history.expire.min-snapshots-to-keep"] = "2"
    lp["history.expire.max-snapshot-age-ms"] = "0"
    var meta = _seed_exp(catalog, schema, "meta_log_v2", "day", 2, lp^)
    for b in range(3):
        var batches = List[RecordBatch]()
        batches.append(make_batch(schema, 400 + b * 3, 3))
        var t2 = meta.new_append()
        t2.add_batches(batches)
        _ = t2.commit()
        meta.refresh()
    var meta_ids = _ids_json(meta)
    var r4 = meta.expire_by_properties()
    _expect(
        warehouse,
        "meta_log_v2",
        meta,
        meta_ids,
        String(len(r4.expired)) + " snapshots expired by properties",
    )


# ── nested columns ──────────────────────────────────────────────────────────
comptime NESTED_SCHEMA_JSON = String(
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
    '"value-required":false}},'
    '{"id":5,"name":"items","required":false,"type":'
    '{"type":"list","element-id":40,"element":{"type":"struct","fields":['
    '{"id":41,"name":"sku","required":false,"type":"string"},'
    '{"id":42,"name":"qty","required":false,"type":"int"}]},'
    '"element-required":false}}]}'
)

comptime NESTED_ROWS = String(
    "["
    '{"id":0,"addr":{"city":"eu","zip":10},"tags":["a","b"],'
    '"props":{"keys":["x","y"],"values":[1,2]},'
    '"items":[{"sku":"s0","qty":3}]},'
    '{"id":1,"addr":null,"tags":[],"props":{"keys":[],"values":[]},'
    '"items":[]},'
    '{"id":2,"addr":{"city":null,"zip":30},"tags":null,"props":null,'
    '"items":null},'
    '{"id":3,"addr":{"city":"us","zip":null},"tags":["c",null],'
    '"props":{"keys":["z"],"values":[null]},'
    '"items":[{"sku":null,"qty":7},null]},'
    '{"id":4,"addr":{"city":"eu","zip":50},"tags":["d"],'
    '"props":{"keys":["k"],"values":[9]},"items":[{"sku":"s4","qty":1}]},'
    '{"id":5,"addr":{"city":"apac","zip":60},"tags":["e","f"],'
    '"props":{"keys":["a","b"],"values":[1,2]},"items":[]},'
    '{"id":6,"addr":{"city":"us","zip":70},"tags":["g"],'
    '"props":{"keys":["q"],"values":[42]},'
    '"items":[{"sku":"s6","qty":null}]},'
    '{"id":7,"addr":null,"tags":null,"props":{"keys":[],"values":[]},'
    '"items":[{"sku":"s7","qty":9}]},'
    '{"id":8,"addr":{"city":"eu","zip":80},"tags":["h","i","j"],'
    '"props":{"keys":["m"],"values":[5]},"items":null},'
    '{"id":9,"addr":{"city":"latam","zip":90},"tags":[],'
    '"props":null,"items":[{"sku":"s9","qty":2},{"sku":null,"qty":null}]},'
    '{"id":10,"addr":{"city":null,"zip":100},"tags":["k"],'
    '"props":{"keys":["n","o"],"values":[7,null]},"items":[]},'
    '{"id":11,"addr":{"city":"eu","zip":110},"tags":null,'
    '"props":{"keys":["p"],"values":[8]},"items":[{"sku":"sb","qty":4}]}'
    "]"
)
"""The rows the nested tables are written from, verbatim.

`tools/verify_written.py` reads the same text out of `nest/rows.json` and
compares PyIceberg's and DuckDB's answers against it, so the chain it checks
is JSON in -> our Arrow builder -> our Parquet writer -> somebody else's
reader -> the same JSON out. Map keys are in ascending order in every row, so
no side has to sort to agree."""


def nested_batch(schema: Schema, start: Int, n: Int) raises -> RecordBatch:
    """`n` of `NESTED_ROWS`, starting at `start`, as one `RecordBatch`."""
    var doc = parse_json(NESTED_ROWS)
    var ids = ColumnBuilder.of(schema, 1)
    var addr = NestedBuilder.of(schema, 2)
    var tags = NestedBuilder.of(schema, 3)
    var props = NestedBuilder.of(schema, 4)
    var items = NestedBuilder.of(schema, 5)
    for k in range(n):
        var row = doc.at(doc.root, start + k)
        ids.add(Datum.long_(doc.req_int(row, "id")))
        addr.add(doc.dump(doc.get(row, "addr")))
        tags.add(doc.dump(doc.get(row, "tags")))
        props.add(doc.dump(doc.get(row, "props")))
        items.add(doc.dump(doc.get(row, "items")))
    return batch_of_columns(
        [
            ids.build_tree(),
            addr.build(),
            tags.build(),
            props.build(),
            items.build(),
        ]
    )


def nested_spec(kind: String) raises -> PartitionSpec:
    """A partition spec whose source is a field *inside* a struct."""
    if kind == "unpartitioned":
        return PartitionSpec.unpartitioned()
    if kind == "ident":
        return PartitionSpec(
            0,
            [
                PartitionField.single(
                    10, 1000, String("city"), parse_transform("identity")
                )
            ],
        )
    if kind == "bucket":
        return PartitionSpec(
            0,
            [
                PartitionField.single(
                    11, 1000, String("zip_bucket"), parse_transform("bucket[4]")
                )
            ],
        )
    raise Error("unknown nested partition shape: " + kind)


def write_nested_tables(catalog: FilesystemCatalog, warehouse: String) raises:
    """The `nest` namespace: structs, lists and maps, written by this library.

    Four tables — unpartitioned on v2 and v3, and two partitioned by a leaf
    *inside* a struct, which the spec allows a partition field's `source-id`
    to name. Each is created empty and appended to twice.
    """
    var schema = Schema.parse(NESTED_SCHEMA_JSON)
    var io = FileIO.local()
    io.write_all(
        join_path(join_path(warehouse, "nest"), "rows.json"),
        NESTED_ROWS.as_bytes(),
    )
    var names: List[String] = [
        String("plain_v2"),
        String("plain_v3"),
        String("ident_v2"),
        String("bucket_v2"),
    ]
    var shapes: List[String] = [
        String("unpartitioned"),
        String("unpartitioned"),
        String("ident"),
        String("bucket"),
    ]
    var versions: List[Int] = [2, 3, 2, 2]
    for k in range(len(names)):
        var table = catalog.create_table(
            String("nest"),
            names[k],
            schema,
            nested_spec(shapes[k]),
            Dict[String, String](),
            versions[k],
        )
        var total: Int64 = 0
        for b in range(2):
            var batches = List[RecordBatch]()
            batches.append(nested_batch(schema, b * 6, 6))
            var tx = table.new_append()
            tx.add_batches(batches)
            total += tx.commit()
            table.refresh()
        print(
            "wrote nest." + names[k],
            "v" + String(versions[k]),
            String(total) + " rows",
            String(len(table.metadata.snapshots)) + " snapshots",
        )


# ── lists of primitives, through ColumnBuilder ──────────────────────────────
comptime LIST_SCHEMA_JSON = String(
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
    '{"id":6,"name":"counts","required":true,"type":'
    '{"type":"list","element-id":14,"element":"int",'
    '"element-required":false}}]}'
)

comptime LIST_ROWS = String(
    "["
    '{"id":0,"tags":["a","b"],"nums":[1,2,3],"scores":[0.5],'
    '"flags":[true,false],"counts":[1]},'
    '{"id":1,"tags":[],"nums":[],"scores":[],"flags":[],"counts":[]},'
    '{"id":2,"tags":null,"nums":null,"scores":null,"flags":null,'
    '"counts":[2,null]},'
    '{"id":3,"tags":["c",null],"nums":[-4],"scores":[null,1.25],'
    '"flags":[null],"counts":[null]},'
    '{"id":4,"tags":["d"],"nums":[9000000000000],"scores":[2.0,3.5,-1.0],'
    '"flags":[true],"counts":[3,4,5]},'
    '{"id":5,"tags":["e","f","g"],"nums":[5,6],"scores":null,'
    '"flags":[false,false],"counts":[]},'
    '{"id":6,"tags":null,"nums":[7],"scores":[6.0],"flags":null,'
    '"counts":[6]},'
    '{"id":7,"tags":["h"],"nums":null,"scores":[],"flags":[true,null,false],'
    '"counts":[7,7]},'
    '{"id":8,"tags":[],"nums":[8,8,8],"scores":[8.5],"flags":[],'
    '"counts":[null,8]},'
    '{"id":9,"tags":["i",null,"j"],"nums":[],"scores":[9.0,null],'
    '"flags":[true],"counts":[9]},'
    '{"id":10,"tags":["k"],"nums":[10],"scores":[10.25],"flags":null,'
    '"counts":[]},'
    '{"id":11,"tags":["l","m"],"nums":[-11,11],"scores":null,'
    '"flags":[false],"counts":[11,null,12]}'
    "]"
)
"""The rows the `lists` tables are written from: each list column built by
`ColumnBuilder` — `add_strings`, `add_ints`, `add_floats`, `add_bools`, and
`add_datums` for a row with a null element — not by `NestedBuilder`. The same
text goes to `lists/rows.json` for `tools/verify_written.py`."""


def _list_row(mut b: ColumnBuilder, column: String, doc: Json, row: Int) raises:
    """One row of list column `column`, typed by its column builder."""
    var at = doc.get(row, column)
    if at < 0 or doc.is_null(at):
        b.add_null()
        return
    var n = doc.size(at)
    var nulls = False
    for k in range(n):
        nulls = nulls or doc.is_null(doc.at(at, k))
    if nulls:
        var d = List[Datum]()
        for k in range(n):
            var e = doc.at(at, k)
            if doc.is_null(e):
                d.append(Datum.none())
            elif column == "tags":
                d.append(Datum.string_(doc.as_string(e)))
            elif column == "scores":
                d.append(Datum.double_(doc.as_float(e)))
            elif column == "flags":
                d.append(Datum.bool_(doc.as_bool(e)))
            elif column == "counts":
                d.append(Datum.int_(doc.as_int(e)))
            else:
                d.append(Datum.long_(doc.as_int(e)))
        b.add_datums(d)
    elif column == "tags":
        var v = List[String]()
        for k in range(n):
            v.append(doc.as_string(doc.at(at, k)))
        b.add_strings(v)
    elif column == "scores":
        var v = List[Float64]()
        for k in range(n):
            v.append(doc.as_float(doc.at(at, k)))
        b.add_floats(v)
    elif column == "flags":
        var v = List[Bool]()
        for k in range(n):
            v.append(doc.as_bool(doc.at(at, k)))
        b.add_bools(v)
    else:
        var v = List[Int64]()
        for k in range(n):
            v.append(doc.as_int(doc.at(at, k)))
        b.add_ints(v)


def list_batch(schema: Schema, start: Int, n: Int) raises -> RecordBatch:
    """`n` of `LIST_ROWS`, starting at `start`, through `batch_of`."""
    var doc = parse_json(LIST_ROWS)
    var names: List[String] = [
        String("tags"),
        String("nums"),
        String("scores"),
        String("flags"),
        String("counts"),
    ]
    var cols = List[ColumnBuilder]()
    cols.append(ColumnBuilder.of(schema, 1))
    for c in range(len(names)):
        cols.append(ColumnBuilder.of(schema, c + 2))
    for k in range(n):
        var row = doc.at(doc.root, start + k)
        cols[0].add_int(doc.req_int(row, "id"))
        for c in range(len(names)):
            _list_row(cols[c + 1], names[c], doc, row)
    return batch_of(cols)


def write_list_tables(catalog: FilesystemCatalog, warehouse: String) raises:
    """The `lists` namespace: `list<primitive>` columns built by
    `ColumnBuilder`, on v2 and v3, each created empty and appended to
    twice."""
    var schema = Schema.parse(LIST_SCHEMA_JSON)
    var io = FileIO.local()
    io.write_all(
        join_path(join_path(warehouse, "lists"), "rows.json"),
        LIST_ROWS.as_bytes(),
    )
    var versions: List[Int] = [2, 3]
    for k in range(len(versions)):
        var name = String("prim_v") + String(versions[k])
        var table = catalog.create_table(
            String("lists"),
            name,
            schema,
            PartitionSpec.unpartitioned(),
            Dict[String, String](),
            versions[k],
        )
        var total: Int64 = 0
        for b in range(2):
            var batches = List[RecordBatch]()
            batches.append(list_batch(schema, b * 6, 6))
            var tx = table.new_append()
            tx.add_batches(batches)
            total += tx.commit()
            table.refresh()
        print("wrote lists." + name, String(total) + " rows")


# ── partition spec evolution ────────────────────────────────────────────────
def _evolve_spec(mut table: Table) raises:
    """`region` removed; `day(ts)` and `bucket[4](id)` added."""
    var u = UpdateSpec()
    u.remove_field("region")
    u.add_field("ts", "day")
    u.add_field("id", "bucket[4]")
    _ = table.update_spec(u)


def _append(mut table: Table, schema: Schema, start: Int, n: Int) raises:
    var batches = List[RecordBatch]()
    batches.append(make_batch(schema, start, n))
    _ = table.append(batches)


def _plans(warehouse: String, name: String, table: Table) raises:
    """The data files this library plans for three filters, which
    `tools/verify_written.py` has PyIceberg plan as well."""
    var keys: List[String] = [
        String("region_eu"),
        String("ts_early"),
        String("id_7"),
    ]
    var filters: List[String] = [
        String('["=","region","eu"]'),
        String('["<","ts","2024-01-02T00:00:00"]'),
        String('["=","id",7]'),
    ]
    var out = String("{")
    for k in range(len(keys)):
        var dsl = filters[k]
        var tasks = table.scan().filter(dsl).plan_files()
        if k > 0:
            out += ","
        out += '"' + keys[k] + '":['
        for t in range(len(tasks)):
            if t > 0:
                out += ","
            out += '"' + tasks[t].data_file.file_path + '"'
        out += "]"
    FileIO.local().write_text(
        join_path(join_path(warehouse, "evo"), name + ".plans.json"), out + "}"
    )
    print(
        "wrote evo." + name,
        "v" + String(table.metadata.format_version),
        String(table.scan().to_table().num_rows()) + " rows",
        String(len(table.metadata.partition_specs)) + " specs",
    )


def write_evolved_tables(
    catalog: FilesystemCatalog, schema: Schema, warehouse: String
) raises:
    for v in [2, 3]:
        # Three specs: ids 0..5 by region, 6..11 by day and bucket, then
        # identity(region) back (its old field id on v2+) and ts_day gone,
        # for 12..17.
        var name = "spec_v" + String(v)
        var t = catalog.create_table(
            String("evo"),
            name,
            schema,
            spec_for(String("ident")),
            Dict[String, String](),
            v,
        )
        _append(t, schema, 0, 6)
        _evolve_spec(t)
        _append(t, schema, 6, 6)
        var u = UpdateSpec()
        u.add_field("region")
        u.remove_field("ts_day")
        _ = t.update_spec(u)
        _append(t, schema, 12, 6)
        _plans(warehouse, name, t)

        # A merge-on-read and a copy-on-write delete of ids 5 (in spec 0's
        # eu file, with id 0) and 8 (in a spec 1 file with 11 and 17).
        for which in range(2):
            var dname = ("mor_v" if which == 0 else "cow_v") + String(v)
            var d = catalog.create_table(
                String("evo"),
                dname,
                schema,
                spec_for(String("ident")),
                Dict[String, String](),
                v,
            )
            _append(d, schema, 0, 6)
            _evolve_spec(d)
            _append(d, schema, 6, 12)
            _ = d.delete_where(
                '["in","id",[5,8]]',
                "merge-on-read" if which == 0 else "copy-on-write",
            )
            d.refresh()
            _plans(warehouse, dname, d)

    # A filtered overwrite that takes rows from files of both specs.
    var o = catalog.create_table(
        String("evo"),
        String("ovw_v2"),
        schema,
        spec_for(String("ident")),
        Dict[String, String](),
        2,
    )
    _append(o, schema, 0, 6)
    _evolve_spec(o)
    _append(o, schema, 6, 12)
    var fresh = List[RecordBatch]()
    fresh.append(make_batch(schema, 100, 3))
    _ = o.overwrite(fresh, '["<","id",8]')
    o.refresh()
    _plans(warehouse, String("ovw_v2"), o)

    # The merge-on-read delete, then an expiry of everything before it.
    var e = catalog.create_table(
        String("evo"),
        String("exp_v2"),
        schema,
        spec_for(String("ident")),
        Dict[String, String](),
        2,
    )
    _append(e, schema, 0, 6)
    _evolve_spec(e)
    _append(e, schema, 6, 12)
    _ = e.delete_where('["in","id",[5,8]]', "merge-on-read")
    e.refresh()
    _ = e.expire_snapshots(-1, 1, False)
    e.refresh()
    _plans(warehouse, String("exp_v2"), e)


# ── branches and tags ───────────────────────────────────────────────────────
comptime DAY_MS: Int64 = 86400000


def write_ref_tables(catalog: FilesystemCatalog, schema: Schema) raises:
    """`refs.refs_v<n>`, step by step (`tools/verify_written.py` has the
    same plan in `REF_PLAN` and checks every ref's rows):

    1. ids 0..5 and 6..11 on main (snapshots S1, S2);
    2. tag `t_first` at S1 (max-ref-age 30 days), branch `audit` at S2
       (min-snapshots-to-keep 2, max-ref-age 10 days), branch `stale` at S1,
       tag `t_tmp` at S2;
    3. on `audit`: ids 100..102 appended, ids 1 and 101 deleted
       (merge-on-read), and `id < 3` overwritten by ids 200, 201;
    4. on `dyn`, which that write creates from main: ids 300 (eu) and 301
       (us) as a dynamic partition overwrite;
    5. ids 12..17 on main (S3);
    6. tag `t_audit` at audit's head, `t_tmp` dropped, `stale` renamed
       `old` and fast-forwarded to main;
    7. an expiry keeping one snapshot per branch unless the branch says
       otherwise: S2 and audit's first snapshot go, S1 stays for `t_first`.
    """
    for v in [2, 3]:
        var name = "refs_v" + String(v)
        var t = catalog.create_table(
            String("refs"),
            name,
            schema,
            spec_for(String("ident")),
            Dict[String, String](),
            v,
        )
        _append(t, schema, 0, 6)
        var s1 = t.metadata.current_snapshot_id
        _append(t, schema, 6, 6)
        var m = ManageSnapshots()
        m.create_tag("t_first", s1)
        m.set_max_ref_age_ms("t_first", 30 * DAY_MS)
        m.create_branch("audit")
        m.set_min_snapshots_to_keep("audit", 2)
        m.set_max_ref_age_ms("audit", 10 * DAY_MS)
        m.create_branch("stale", s1)
        m.create_tag("t_tmp", t.metadata.current_snapshot_id)
        _ = t.manage_snapshots(m)

        var audit = List[RecordBatch]()
        audit.append(make_batch(schema, 100, 3))
        _ = t.append(audit, branch="audit")
        _ = t.delete_where('["in","id",[1,101]]', "merge-on-read", "audit")
        var over = List[RecordBatch]()
        over.append(make_batch(schema, 200, 2))
        _ = t.overwrite(over, '["<","id",3]', "audit")
        var dyn = List[RecordBatch]()
        dyn.append(make_batch(schema, 300, 2))
        _ = t.dynamic_partition_overwrite(dyn, "dyn")
        t.refresh()
        _append(t, schema, 12, 6)

        var audit_head = t.metadata.refs[
            t.metadata.ref_index("audit")
        ].snapshot_id
        var after = ManageSnapshots()
        after.create_tag("t_audit", audit_head)
        after.drop_tag("t_tmp")
        after.rename_branch("stale", "old")
        after.fast_forward("old", "main")
        _ = t.manage_snapshots(after)
        var done = t.expire_snapshots(-1, 1, False)
        t.refresh()
        print(
            "wrote refs." + name,
            "v" + String(v),
            String(len(t.metadata.refs)) + " refs",
            String(len(t.metadata.snapshots)) + " snapshots",
            String(len(done.expired)) + " expired",
        )


# ── variant (v3) ────────────────────────────────────────────────────────────
comptime VARIANT_SCHEMA_JSON = String(
    '{"schema-id":0,"type":"struct","fields":['
    '{"id":1,"name":"id","required":true,"type":"long"},'
    '{"id":2,"name":"v","required":false,"type":"variant"},'
    '{"id":3,"name":"s","required":false,"type":{"type":"struct","fields":['
    '{"id":4,"name":"inner","required":false,"type":"variant"},'
    '{"id":5,"name":"n","required":false,"type":"int"}]}},'
    '{"id":6,"name":"l","required":false,"type":{"type":"list",'
    '"element-id":7,"element-required":false,"element":"variant"}}]}'
)

comptime VARIANT_ROWS = String(
    "["
    '{"id":0,"v":{"a":1,"tags":["x","y"],"ok":true,"nested":{"deep":null}},'
    '"s":{"inner":[1,2],"n":7},"l":[{"x":1},null,"two"]},'
    '{"id":1,"v":[1,2.5,-3,"s\\u00e9\\"q",null,false],'
    '"s":{"inner":"in","n":null},"l":[]},'
    '{"id":2,"v":"text","s":null,"l":null},'
    '{"id":3,"v":9876543210,"s":{"inner":null,"n":3},"l":[1.5]},'
    '{"id":4,"v":null,"s":{"inner":{"k":{}},"n":4},"l":[[],{}]},'
    '{"id":5,"v":{},"s":{"inner":-128,"n":5},"l":[true]},'
    '{"id":6,"v":[],"s":{"inner":0.001,"n":6},"l":["a","b"]},'
    '{"id":7,"v":{"a":{"b":{"c":[{"d":1}]}}},"s":{"inner":true,"n":7},'
    '"l":[null]},'
    '{"id":8,"v":-1.25e10,"s":{"inner":"","n":8},"l":[{"y":[]}]},'
    '{"id":9,"v":"a much longer string than sixty-four bytes, so it is'
    ' not a short string in the encoding","s":{"inner":32767,"n":9},'
    '"l":[2147483648]}'
    "]"
)
"""The rows the `var` tables are written from. A top-level JSON `null` is a
null cell; a `null` inside an object or array is a variant null."""


comptime INFER_ROWS = String(
    "["
    '{"id":0,"v":{"a":1,"b":"x","c":{"d":1.5e0},"tags":["p","q"]},'
    '"s":{"inner":{"k":0,"t":"w0"},"n":0},"l":[{"x":0},{"x":10}]},'
    '{"id":1,"v":{"a":300,"b":"y","c":{"d":-2.25e0,"e":null},"tags":[]},'
    '"s":{"inner":{"k":1,"t":"w1"},"n":1},"l":[{"x":1}]},'
    '{"id":2,"v":{"a":70000,"b":"","c":{},"tags":["r"],"m":1},'
    '"s":{"inner":{"k":2},"n":2},"l":null},'
    '{"id":3,"v":{"a":5000000000,"b":"z","m":"mixed"},'
    '"s":{"inner":{"k":-3,"t":"w3"},"n":3},"l":[{"x":3},{"x":-3}]},'
    '{"id":4,"v":null,"s":null,"l":[{"x":4}]},'
    '{"id":5,"v":{"a":null,"b":"w","c":{"d":0e0},"tags":[null,"s"]},'
    '"s":{"inner":{"k":5,"t":"w5"},"n":5},"l":[]},'
    '{"id":6,"v":{"b":"only b","tags":["t"],"m":[1,2]},'
    '"s":{"inner":{"k":6,"t":"w6"},"n":null},"l":[{"x":6}]},'
    '{"id":7,"v":{"a":-1,"b":"\\u00e9 \\"q\\"","c":{"d":1e300},'
    '"tags":["u","v","w"],"z":{"deep":[{"k":1}]}},'
    '"s":{"inner":{"k":7,"t":"w7"},"n":7},"l":[{"x":7},{"x":70}]},'
    '{"id":8,"v":{"a":2,"b":"a string longer than sixty-four bytes, so not'
    ' a short string in the encoding","c":{"d":3.5e0}},'
    '"s":{"inner":{"k":8,"t":"w8"},"n":8},"l":[{"x":8}]},'
    '{"id":9,"v":{},"s":{"inner":{"k":9,"t":"w9"},"n":9},"l":[{"x":9}]}'
    "]"
)
"""The rows of `var.infer_v3`: the top-level `v` holds the objects
tools/spark_oracle/spark_oracle.py has Spark shred (`SHRED_V`), so that the
shapes inferred and the bounds written can be compared file by file; `s` and
`l` hold variants of one shape each, which only we shred (Java infers the top
level alone)."""


def variant_batch(schema: Schema, start: Int, n: Int) raises -> RecordBatch:
    return variant_batch_of(schema, VARIANT_ROWS, start, n)


def variant_batch_of(
    schema: Schema, rows: String, start: Int, n: Int
) raises -> RecordBatch:
    var doc = parse_json(rows)
    var ids = ColumnBuilder.of(schema, 1)
    var v = NestedBuilder.of(schema, 2)
    var s = NestedBuilder.of(schema, 3)
    var l = NestedBuilder.of(schema, 6)
    for k in range(n):
        var row = doc.at(doc.root, start + k)
        ids.add(Datum.long_(doc.req_int(row, "id")))
        v.add(doc.dump(doc.get(row, "v")))
        s.add(doc.dump(doc.get(row, "s")))
        l.add(doc.dump(doc.get(row, "l")))
    return batch_of_columns([ids.build_tree(), v.build(), s.build(), l.build()])


def write_variant_tables(catalog: FilesystemCatalog, warehouse: String) raises:
    """The `var` namespace (v3 only): a `variant` column at the top, in a
    struct and as a list element. `plain_v3` is appended to twice;
    `mor_v3` and `cow_v3` then lose ids 1 and 6 by a deletion vector and by
    a copy-on-write rewrite. `shred_v3` is `plain_v3` with the top-level
    `v` written shredded (`write.parquet.variant-shredding.v`), and
    `nested_v3` with the variants in the struct and the list shredded by
    their dotted names (`s.inner`, `l.element`). `infer_v3` holds
    `INFER_ROWS`, every variant shredded to the shape inferred from it
    (`write.parquet.shred-variants`)."""
    var schema = Schema.parse(VARIANT_SCHEMA_JSON)
    var io = FileIO.local()
    io.write_all(
        join_path(join_path(warehouse, "var"), "rows.json"),
        VARIANT_ROWS.as_bytes(),
    )
    var names: List[String] = [
        String("plain_v3"),
        String("mor_v3"),
        String("cow_v3"),
        String("shred_v3"),
        String("nested_v3"),
        String("infer_v3"),
    ]
    io.write_all(
        join_path(join_path(warehouse, "var"), "infer_rows.json"),
        INFER_ROWS.as_bytes(),
    )
    for k in range(len(names)):
        var props = Dict[String, String]()
        var rows = VARIANT_ROWS
        if names[k] == "shred_v3":
            props[String("write.parquet.variant-shredding.v")] = String(
                "struct<a: long, ok: boolean, tags: list<string>,"
                " nested: struct<deep: string>>"
            )
        elif names[k] == "nested_v3":
            props[String("write.parquet.variant-shredding.s.inner")] = String(
                "long"
            )
            props[String("write.parquet.variant-shredding.l.element")] = String(
                "struct<x: long, y: list<long>>"
            )
        elif names[k] == "infer_v3":
            props[String("write.parquet.shred-variants")] = String("true")
            rows = INFER_ROWS
        var table = catalog.create_table(
            String("var"),
            names[k],
            schema,
            PartitionSpec.unpartitioned(),
            props^,
            3,
        )
        for b in range(2):
            var batches = List[RecordBatch]()
            batches.append(variant_batch_of(schema, rows, b * 5, 5))
            var tx = table.new_append()
            tx.add_batches(batches)
            _ = tx.commit()
            table.refresh()
        if k == 1 or k == 2:
            var mode = String("merge-on-read") if k == 1 else String(
                "copy-on-write"
            )
            _ = table.delete_where(String('["in","id",[1,6]]'), mode)
            table.refresh()
        print("wrote var." + names[k])
