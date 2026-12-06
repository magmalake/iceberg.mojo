#!/usr/bin/env python3
"""Cross-implementation parity for `SqlCatalog` — the acceptance gate.

Two directions, both against the same sqlite file:

1. **PyIceberg reads what we write.** `tools/sql_catalog_write.mojo` creates
   a namespace and a table with this repo's `SqlCatalog`, appends two
   batches, renames a table, drops a scratch one. PyIceberg's own
   `SqlCatalog`, pointed at the same `catalog.db` and warehouse, must list
   the namespace, list the (renamed) table, load it, and read the rows back
   cell-exact — plus confirm the drop and the namespace property landed,
   and read `db.evo`, whose schema we evolved (a column added, one renamed)
   between two appends, and `db.dm`, where we deleted and moved columns at
   the top level and inside a struct. PyIceberg's own `update_schema`, run
   on a copy of the original schema, says what `db.dm`'s schema must be.
   And `db.defaults` (v3), where we added columns with defaults and then
   changed two write-defaults: PyIceberg must parse every `initial-default`
   and `write-default` to the value the spec's JSON form means, read the
   rows written before the columns existed with the `initial-default`, and
   the rows we appended without them with the `write-default`.
   And `db.pe`, whose partition spec we changed between two appends:
   PyIceberg's `update_spec` on a scratch table says what the specs must be,
   and PyIceberg reads the rows, with and without a filter on either side
   of the change. And `db.br`, with a tag and a branch we made (with
   retention) and wrote to: PyIceberg must see the refs its own
   `manage_snapshots()` commits for the same calls, and read each one's
   rows.

2. **We read what PyIceberg writes.** PyIceberg creates a namespace and
   table in a second sqlite file with a pyarrow append, and this repo's own
   `iceberg-mojo cat --sql` reads it back — checked here by shelling out to
   the CLI binary and comparing its CSV output to what PyIceberg says the
   table holds — then again after PyIceberg's `update_schema` adds a column
   and a struct and renames one, with a file on each side of the change, and
   once more after it deletes and moves columns (a nested one included):
   the current snapshot without them, in PyIceberg's order, and the first
   snapshot with them. Then PyIceberg changes a table's partition spec
   between appends, and we must read its rows and plan the files PyIceberg
   plans, with filters on both the old and the new partition sources. Last,
   PyIceberg makes a tag and a branch with retention and appends to the
   branch: we must list the refs as PyIceberg does and read each one's rows.

Also checked directly against sqlite (no PyIceberg needed for this part,
since it is a property of the schema and the guard, not of either client):
the guarded `UPDATE ... WHERE metadata_location = <stale>` a concurrent
commit already moved past must affect zero rows rather than clobbering.

Usage: verify_sql_catalog.py <catalog1.db> <warehouse1> <catalog2.db> \\
           <warehouse2> <iceberg-mojo-binary>
"""
import csv
import io
import json
import os
import sqlite3
import subprocess
import sys


def region_of(i: int) -> str:
    return ["eu", "us", "apac", "latam", "emea"][i % 5]


def expected_rows(n: int):
    return [(i, region_of(i), float(i) * 1.5) for i in range(n)]


def check(cond: bool, msg: str):
    if not cond:
        raise SystemExit(f"FAIL: {msg}")
    print(f"  ok: {msg}")


def direction_one(catalog1_db: str, warehouse1: str):
    print("== direction 1: PyIceberg reads what we write")
    from pyiceberg.catalog.sql import SqlCatalog

    cat = SqlCatalog(
        "default",
        **{"uri": f"sqlite:///{catalog1_db}", "warehouse": f"file://{warehouse1}"},
    )
    namespaces = [".".join(ns) for ns in cat.list_namespaces()]
    check("db" in namespaces, "PyIceberg lists the 'db' namespace we created")

    tables = [".".join(t) for t in cat.list_tables("db")]
    check("db.rt_renamed" in tables, "PyIceberg lists the renamed table")
    check("db.rt" not in tables, "the pre-rename name is gone")
    check("db.scratch" not in tables, "the dropped scratch table is gone")

    props = cat.load_namespace_properties("db")
    check(props.get("owner") == "marius", "namespace property round-trips")

    table = cat.load_table("db.rt_renamed")
    rows = table.scan().to_arrow().to_pylist()
    rows_sorted = sorted((r["id"], r["region"], r["amount"]) for r in rows)
    check(len(rows_sorted) == 12, f"12 rows, got {len(rows_sorted)}")
    check(
        rows_sorted == expected_rows(12),
        "every row matches cell-exact what the Mojo writer wrote",
    )
    check(len(table.metadata.snapshots) == 2, "two append snapshots")

    # The guarded swap, checked with plain sqlite3 — a property of the schema
    # and the UPDATE predicate, not of either client, so this needs no
    # PyIceberg call. Simulates a writer that read the table before the two
    # real appends landed, and would clobber the pointer if the guard did not
    # hold.
    con = sqlite3.connect(catalog1_db)
    stale_location = table.metadata_location.replace(
        "00002-", "00000-"
    )  # never the real value; just needs to not match the current row
    cur = con.execute(
        "UPDATE iceberg_tables SET metadata_location = ? WHERE catalog_name = ?"
        " AND table_namespace = ? AND table_name = ? AND metadata_location = ?",
        ("bogus-should-not-land", "default", "db", "rt_renamed", stale_location),
    )
    check(cur.rowcount == 0, "a guarded swap against a stale pointer affects 0 rows")
    con.rollback()
    cur2 = con.execute(
        "SELECT metadata_location FROM iceberg_tables WHERE catalog_name = ? AND"
        " table_namespace = ? AND table_name = ?",
        ("default", "db", "rt_renamed"),
    )
    (still,) = cur2.fetchone()
    check(still == table.metadata_location, "the real pointer is untouched")
    con.close()

    # Schema evolution, committed by us: `note` (id 4) added after four rows,
    # `amount` renamed `total`, three rows with `note` after that.
    evo = cat.load_table("db.evo")
    fields = {f.name: f for f in evo.schema().fields}
    check(evo.schema().schema_id == 1, "the evolved table's current schema is 1")
    check(len(evo.metadata.schemas) == 2, "both schemas are in the metadata")
    check(evo.metadata.last_column_id == 4, "last-column-id moved to 4")
    check(
        "note" in fields and fields["note"].field_id == 4
        and not fields["note"].required
        and fields["note"].doc == "added later",
        "PyIceberg sees `note` as optional field 4 with its doc",
    )
    check(
        "total" in fields and fields["total"].field_id == 3
        and "amount" not in fields,
        "PyIceberg sees `amount` renamed to `total`, same id",
    )
    got = sorted(
        (r["id"], r["region"], r["total"], r["note"])
        for r in evo.scan().to_arrow().to_pylist()
    )
    want = [
        (i, region_of(i), float(i) * 1.5, None if i < 4 else f"n{i}")
        for i in range(7)
    ]
    check(got == want, "old files read `note` as null; new ones carry it")
    old = evo.scan(snapshot_id=evo.metadata.snapshots[0].snapshot_id)
    check(
        [f.name for f in old.projection().fields] == ["id", "region", "amount"],
        "the first snapshot keeps the schema it was written with",
    )
    check_deleted_and_moved(cat)
    check_defaults(cat)
    check_spec_evolved(cat)
    check_refs(cat)
    cat.close()


def _ref_facts(t):
    return {name: (str(r.snapshot_ref_type), r.max_ref_age_ms,
                   r.max_snapshot_age_ms, r.min_snapshots_to_keep)
            for name, r in t.refs().items()}


def _ref_ids(t, name):
    return sorted(r["id"] for r in t.scan().use_ref(name).to_arrow().to_pylist())


def check_refs(cat):
    """`db.br`: ids 0..5 tagged `t1` (max-ref-age three days), branch `dev`
    (min-snapshots-to-keep 2) with ids 6..8 added and id 0 deleted, then ids
    9..11 on main — all through our catalog."""
    import pyarrow as pa

    br = cat.load_table("db.br")
    oracle = cat.create_table("db.br_oracle", pa.schema([("id", pa.int64())]))
    oracle.append(pa.table({"id": pa.array([1], pa.int64())}))
    s = oracle.current_snapshot().snapshot_id
    with oracle.manage_snapshots() as ms:
        ms.create_tag(s, "t1", max_ref_age_ms=3 * 86_400_000)
        ms.create_branch(s, "dev", min_snapshots_to_keep=2)
    want = _ref_facts(cat.load_table("db.br_oracle"))
    cat.drop_table("db.br_oracle")
    check(_ref_facts(br) == want,
          f"our refs are what PyIceberg commits: {_ref_facts(br)} != {want}")
    check(_ref_ids(br, "main") == list(range(6)) + [9, 10, 11],
          f"main reads {_ref_ids(br, 'main')}")
    check(_ref_ids(br, "t1") == list(range(6)), f"t1 reads {_ref_ids(br, 't1')}")
    check(_ref_ids(br, "dev") == list(range(1, 9)), f"dev reads {_ref_ids(br, 'dev')}")
    dev = br.snapshot_by_id(br.refs()["dev"].snapshot_id)
    check(br.snapshot_by_id(dev.parent_snapshot_id).parent_snapshot_id
          == br.refs()["t1"].snapshot_id, "dev branched from main's first snapshot")
    check(len(br.metadata.snapshot_log) == 2, "only main's two snapshots are logged")


def check_spec_evolved(cat):
    """`db.pe`: ids 0..5 by identity(region), then `region` removed and
    bucket[4](id) added through our catalog, then ids 6..11."""
    from pyiceberg.expressions import EqualTo
    from pyiceberg.partitioning import PartitionField, PartitionSpec
    from pyiceberg.transforms import BucketTransform, IdentityTransform

    pe = cat.load_table("db.pe")
    oracle = cat.create_table(
        "db.pe_oracle",
        pe.schemas()[0],
        partition_spec=PartitionSpec(
            PartitionField(2, 1000, IdentityTransform(), "region")
        ),
    )
    with oracle.update_spec() as update:
        update.remove_field("region")
        update.add_field("id", BucketTransform(4))
    oracle = cat.load_table("db.pe_oracle")

    def layout(t):
        return (
            t.metadata.default_spec_id,
            t.metadata.last_partition_id,
            [(s.spec_id, [(f.source_id, f.field_id, str(f.transform), f.name)
                          for f in s.fields]) for s in t.metadata.partition_specs],
        )

    check(layout(pe) == layout(oracle),
          f"our spec change commits PyIceberg's specs: {layout(pe)}")
    cat.drop_table("db.pe_oracle")
    got = sorted(
        (r["id"], r["region"], r["amount"]) for r in pe.scan().to_arrow().to_pylist()
    )
    check(got == expected_rows(12), "PyIceberg reads all 12 rows across both specs")
    eu = sorted(r["id"] for r in pe.scan(row_filter=EqualTo("region", "eu"))
                .to_arrow().to_pylist())
    check(eu == [0, 5, 10], f"region = 'eu' reads ids 0, 5, 10 (got {eu})")
    seven = [r["id"] for r in pe.scan(row_filter=EqualTo("id", 7)).to_arrow().to_pylist()]
    check(seven == [7], f"id = 7 reads id 7 (got {seven})")
    specs = sorted(t.file.spec_id for t in pe.scan().plan_files())
    check(specs == [0] * 5 + [1] * (len(specs) - 5),
          f"five files of spec 0, the rest of spec 1 ({specs})")


def schema_layout(t):
    """Every field, element, key and value as (path, id), depth first."""
    from pyiceberg.types import ListType, MapType, StructType

    out = []

    def walk(ty, prefix):
        if isinstance(ty, StructType):
            for f in ty.fields:
                out.append((prefix + f.name, f.field_id))
                walk(f.field_type, prefix + f.name + ".")
        elif isinstance(ty, ListType):
            out.append((prefix + "element", ty.element_id))
            walk(ty.element_type, prefix + "element.")
        elif isinstance(ty, MapType):
            out.append((prefix + "key", ty.key_id))
            out.append((prefix + "value", ty.value_id))
            walk(ty.value_type, prefix + "value.")

    walk(t, "")
    return out


def check_deleted_and_moved(cat):
    """`db.dm`: `amount` and `geo.alt` deleted, `region` moved first and
    `geo.lon` before `geo.lat`, by us. PyIceberg applies the same four
    changes to the same starting schema in a scratch table; the two results
    must agree field for field, id for id, in order."""
    from pyiceberg.schema import Schema
    from pyiceberg.types import DoubleType, LongType, NestedField, StringType
    from pyiceberg.types import StructType

    dm = cat.load_table("db.dm")
    first = dm.metadata.snapshots[0].snapshot_id
    original = dm.schemas()[dm.metadata.snapshots[0].schema_id]
    want_original = Schema(
        NestedField(1, "id", LongType(), required=True),
        NestedField(2, "region", StringType(), required=True),
        NestedField(3, "amount", DoubleType(), required=False),
        NestedField(
            4,
            "geo",
            StructType(
                NestedField(5, "lat", DoubleType(), required=False),
                NestedField(6, "lon", DoubleType(), required=False),
                NestedField(7, "alt", DoubleType(), required=False),
            ),
            required=False,
        ),
    )
    check(
        schema_layout(original.as_struct())
        == schema_layout(want_original.as_struct()),
        "db.dm started from the schema PyIceberg's oracle starts from",
    )
    oracle = cat.create_table("db.dm_oracle", want_original)
    with oracle.update_schema() as update:
        update.delete_column("amount")
        update.delete_column("geo.alt")
        update.move_first("region")
        update.move_before("geo.lon", "geo.lat")
    oracle = cat.load_table("db.dm_oracle")
    got = schema_layout(dm.schema().as_struct())
    want = schema_layout(oracle.schema().as_struct())
    check(got == want, f"our delete+move gives PyIceberg's schema: {got}")
    check(
        dm.metadata.last_column_id == oracle.metadata.last_column_id == 7,
        "last-column-id stays at 7: deleting gives back no id",
    )
    check(len(dm.metadata.schemas) == 2, "the delete+move added one schema")
    cat.drop_table("db.dm_oracle")

    rows = dm.scan().to_arrow()
    check(
        rows.column_names == ["region", "id", "geo"],
        f"PyIceberg reads the new column order, without `amount` ({rows.column_names})",
    )
    got = sorted(
        (r["id"], r["region"], tuple(r["geo"].items())) for r in rows.to_pylist()
    )
    want = [
        (i, region_of(i), (("lon", float(-i)), ("lat", float(i))))
        for i in range(7)
    ]
    check(got == want, "every row reads back, `geo` as {lon, lat}, cell-exact")

    old = dm.scan(snapshot_id=first).to_arrow()
    check(
        old.column_names == ["id", "region", "amount", "geo"],
        "the first snapshot still has `amount`, in the old order",
    )
    got = sorted(
        (r["id"], r["amount"], tuple(r["geo"].items())) for r in old.to_pylist()
    )
    want = [
        (i, float(i) * 1.5, (("lat", float(i)), ("lon", float(-i)), ("alt", float(i * 10))))
        for i in range(4)
    ]
    check(got == want, "the deleted columns' values are all still there")


def check_defaults(cat):
    """`db.defaults`: what each default must be comes from the spec's JSON
    single-value examples, parsed here with Python's own types, not from
    anything this repo wrote."""
    import struct
    import uuid
    from datetime import date, datetime, time, timezone
    from decimal import Decimal

    def f32(x):
        return struct.unpack("<f", struct.pack("<f", x))[0]

    initial = {
        "d_bool": True,
        "d_int": 34,
        "d_long": -5,
        "d_float": 1.1,
        "d_double": 0.1,
        "d_decimal": Decimal("14.20"),
        "d_date": date(2017, 11, 16),
        "d_time": time(22, 31, 8, 123456),
        "d_ts": datetime(2017, 11, 16, 22, 31, 8, 123456),
        "d_tstz": datetime(2017, 11, 16, 22, 31, 8, 123456, tzinfo=timezone.utc),
        "d_string": "iceberg",
        "d_uuid": uuid.UUID("f79c3e09-677c-4bbd-a479-3f349cb785e7"),
        "d_fixed": bytes.fromhex("000102ff"),
        "d_binary": bytes.fromhex("0000ff"),
    }
    write = dict(initial, d_string="later", d_int=35)
    required = {"d_int", "d_string"}

    t = cat.load_table("db.defaults")
    check(t.metadata.format_version == 3, "db.defaults is a v3 table")
    fields = {f.name: f for f in t.schema().fields}
    for name, want in initial.items():
        f = fields[name]
        check(
            f.initial_default == want and type(f.initial_default) is type(want),
            f"PyIceberg parses {name}'s initial-default as {want!r}"
            f" (got {f.initial_default!r})",
        )
        check(
            f.write_default == write[name],
            f"PyIceberg parses {name}'s write-default as {write[name]!r}"
            f" (got {f.write_default!r})",
        )
        check(f.required == (name in required), f"{name} is required: {f.required}")
    alt = t.schema().find_field("geo.alt")
    check(
        alt.initial_default == 0.5 and alt.write_default == 0.5,
        "PyIceberg parses geo.alt's defaults as 0.5",
    )

    rows = sorted(t.scan().to_arrow().to_pylist(), key=lambda r: r["id"])
    check([r["id"] for r in rows] == [0, 1, 2, 3, 4], "all five rows read")
    for r in rows:
        want = initial if r["id"] < 3 else write
        which = "initial-default" if r["id"] < 3 else "write-default"
        for name, value in want.items():
            if name == "d_float":
                value = f32(value)
            if name == "d_uuid" and not isinstance(r[name], uuid.UUID):
                value = value.bytes
            check(
                r[name] == value,
                f"row {r['id']}: {name} reads its {which} {value!r}"
                f" (got {r[name]!r})",
            )
        check(
            r["geo"] == {"lat": float(r["id"]), "alt": 0.5},
            f"row {r['id']}: geo.alt reads 0.5 ({r['geo']!r})",
        )


def direction_two(catalog2_db: str, warehouse2: str, iceberg_mojo_bin: str):
    print("== direction 2: we read what PyIceberg writes")
    import pyarrow as pa
    from pyiceberg.catalog.sql import SqlCatalog
    from pyiceberg.schema import Schema
    from pyiceberg.types import DoubleType, LongType, NestedField, StringType

    cat = SqlCatalog(
        "default",
        **{
            "uri": f"sqlite:///{catalog2_db}",
            "warehouse": f"file://{warehouse2}",
            "init_catalog_tables": "true",
        },
    )
    cat.create_namespace("db2")
    schema = Schema(
        NestedField(1, "id", LongType(), required=True),
        NestedField(2, "region", StringType(), required=True),
        NestedField(3, "amount", DoubleType(), required=False),
    )
    table = cat.create_table("db2.pt", schema)
    n = 9
    arrow_table = pa.table(
        {
            "id": pa.array([i for i in range(n)], type=pa.int64()),
            "region": pa.array([region_of(i) for i in range(n)], type=pa.string()),
            "amount": pa.array([float(i) * 1.5 for i in range(n)], type=pa.float64()),
        },
        schema=table.schema().as_arrow(),
    )
    table.append(arrow_table)
    expected = expected_rows(n)

    result = subprocess.run(
        [
            iceberg_mojo_bin,
            "cat",
            "--sql",
            f"sqlite:///{catalog2_db}",
            "--table",
            "db2.pt",
            "--warehouse",
            warehouse2,
            "--select",
            "id,region,amount",
            "--format",
            "csv",
        ],
        capture_output=True,
        text=True,
        check=True,
    )
    reader = csv.reader(io.StringIO(result.stdout))
    next(reader)  # header
    got = sorted((int(r[0]), r[1], float(r[2])) for r in reader)
    check(len(got) == n, f"{n} rows read back by iceberg-mojo, got {len(got)}")
    check(
        got == expected,
        "every row iceberg-mojo reads matches what PyIceberg wrote, cell-exact",
    )

    # Schema evolution, committed by PyIceberg: we must read its new schema,
    # and null for `note` in the file written before it existed.
    from pyiceberg.types import StructType

    with table.update_schema() as update:
        update.add_column("note", StringType())
        update.rename_column("amount", "total")
        update.add_column(
            "geo",
            StructType(
                NestedField(100, "lat", DoubleType(), required=False),
            ),
        )
    table = cat.load_table("db2.pt")
    check(table.schema().schema_id == 1, "PyIceberg committed schema 1")
    more = pa.table(
        {
            "id": pa.array([9, 10], type=pa.int64()),
            "region": pa.array([region_of(9), region_of(10)], type=pa.string()),
            "total": pa.array([13.5, 15.0], type=pa.float64()),
            "note": pa.array(["n9", "n10"], type=pa.string()),
            "geo": pa.array(
                [{"lat": 1.0}, None], type=pa.struct([("lat", pa.float64())])
            ),
        },
        schema=table.schema().as_arrow(),
    )
    table.append(more)
    result = subprocess.run(
        [
            iceberg_mojo_bin,
            "cat",
            "--sql",
            f"sqlite:///{catalog2_db}",
            "--table",
            "db2.pt",
            "--warehouse",
            warehouse2,
            "--select",
            "id,total,note,geo.lat",
            "--format",
            "csv",
        ],
        capture_output=True,
        text=True,
        check=True,
    )
    reader = csv.reader(io.StringIO(result.stdout))
    header = next(reader)
    check(header == ["id", "total", "note", "geo"], f"header {header}")
    got = sorted((int(r[0]), float(r[1]), r[2], r[3]) for r in reader)
    want = [(i, float(i) * 1.5, "", "") for i in range(n)] + [
        (9, 13.5, "n9", '{"lat":1.0}'),
        (10, 15.0, "n10", ""),
    ]
    check(
        got == want,
        "iceberg-mojo reads PyIceberg's evolved table: null `note` and `geo`"
        f" in the old file, the renamed `total` by id (got {got[-3:]})",
    )

    # Deleting and moving columns, committed by PyIceberg: `region` deleted,
    # `note` moved first, `geo.lon` added and moved before `geo.lat`; two more
    # rows; then `geo.lat` deleted. We must read the current snapshot without
    # the deleted columns, in PyIceberg's order and with PyIceberg's values,
    # and the first snapshot with `region`.
    first = table.metadata.snapshots[0].snapshot_id
    with table.update_schema() as update:
        update.delete_column("region")
        update.move_first("note")
        update.add_column(("geo", "lon"), DoubleType())
        update.move_before("geo.lon", "geo.lat")
    table = cat.load_table("db2.pt")
    more = pa.table(
        {
            "note": pa.array(["n11", None], type=pa.string()),
            "id": pa.array([11, 12], type=pa.int64()),
            "total": pa.array([16.5, 18.0], type=pa.float64()),
            "geo": pa.array(
                [{"lon": -11.0, "lat": 11.0}, {"lon": -12.0, "lat": None}],
                type=pa.struct([("lon", pa.float64()), ("lat", pa.float64())]),
            ),
        },
        schema=table.schema().as_arrow(),
    )
    table.append(more)
    with table.update_schema() as update:
        update.delete_column("geo.lat")
    table = cat.load_table("db2.pt")
    names = [f.name for f in table.schema().fields]
    check(names == ["note", "id", "total", "geo"], f"PyIceberg's order {names}")

    def cell(v):
        """A PyIceberg value as `iceberg-mojo cat --format csv` prints it."""
        if v is None:
            return ""
        if isinstance(v, dict):
            return json.dumps(v, separators=(",", ":"))
        return str(v)

    def mojo_cat(*extra):
        result = subprocess.run(
            [
                iceberg_mojo_bin,
                "cat",
                "--sql",
                f"sqlite:///{catalog2_db}",
                "--table",
                "db2.pt",
                "--warehouse",
                warehouse2,
                "--format",
                "csv",
                *extra,
            ],
            capture_output=True,
            text=True,
            check=True,
        )
        reader = csv.reader(io.StringIO(result.stdout))
        return next(reader), sorted(tuple(r) for r in reader)

    def pyiceberg_rows(arrow):
        return sorted(
            tuple(cell(r[c]) for c in arrow.column_names) for r in arrow.to_pylist()
        )

    header, got = mojo_cat()
    now = table.scan().to_arrow()
    check(
        header == now.column_names,
        f"iceberg-mojo's columns are PyIceberg's, in its order: {header}",
    )
    want = pyiceberg_rows(now)
    check(
        got == want,
        "iceberg-mojo reads PyIceberg's deleted-and-moved table as PyIceberg"
        f" does (got {got[:2]}, want {want[:2]})",
    )
    header, got = mojo_cat("--snapshot", str(first))
    old = table.scan(snapshot_id=first).to_arrow()
    check(
        header == old.column_names == ["id", "region", "amount"],
        f"the first snapshot still has `region`, as written: {header}",
    )
    check(
        got == pyiceberg_rows(old),
        "and its rows, `region` included, read as PyIceberg reads them",
    )
    read_spec_evolved(cat, catalog2_db, warehouse2, iceberg_mojo_bin)
    read_refs(cat, catalog2_db, warehouse2, iceberg_mojo_bin)
    cat.close()


def read_spec_evolved(cat, catalog2_db, warehouse2, iceberg_mojo_bin):
    """PyIceberg partitions `db2.pe` by identity(region), appends, removes
    `region` and adds bucket[4](id) and truncate[2](region), appends again.
    We must read what PyIceberg reads, and plan the files PyIceberg plans,
    with and without a filter on either side of the change."""
    import pyarrow as pa
    from pyiceberg.expressions import AlwaysTrue, EqualTo, GreaterThanOrEqual
    from pyiceberg.partitioning import PartitionField, PartitionSpec
    from pyiceberg.schema import Schema
    from pyiceberg.transforms import BucketTransform, IdentityTransform, TruncateTransform
    from pyiceberg.types import DoubleType, LongType, NestedField, StringType

    schema = Schema(
        NestedField(1, "id", LongType(), required=True),
        NestedField(2, "region", StringType(), required=True),
        NestedField(3, "amount", DoubleType(), required=False),
    )
    table = cat.create_table(
        "db2.pe",
        schema,
        partition_spec=PartitionSpec(
            PartitionField(2, 1000, IdentityTransform(), "region")
        ),
    )

    def rows(start, n):
        return pa.table(
            {
                "id": pa.array(range(start, start + n), type=pa.int64()),
                "region": pa.array([region_of(i) for i in range(start, start + n)]),
                "amount": pa.array([float(i) * 1.5 for i in range(start, start + n)]),
            },
            schema=table.schema().as_arrow(),
        )

    table.append(rows(0, 6))
    with table.update_spec() as update:
        update.remove_field("region")
        update.add_field("id", BucketTransform(4))
        update.add_field("region", TruncateTransform(2))
    table = cat.load_table("db2.pe")
    table.append(rows(6, 8))
    table = cat.load_table("db2.pe")
    check(table.metadata.default_spec_id == 1, "PyIceberg committed spec 1")

    def run(*args):
        return subprocess.run(
            [iceberg_mojo_bin, args[0], "--sql", f"sqlite:///{catalog2_db}",
             "--table", "db2.pe", "--warehouse", warehouse2, *args[1:]],
            capture_output=True, text=True, check=True,
        ).stdout

    cases = [
        ("all", AlwaysTrue(), '["true"]'),
        ("region = 'eu'", EqualTo("region", "eu"), '["=","region","eu"]'),
        ("id = 7", EqualTo("id", 7), '["=","id",7]'),
        ("id >= 10", GreaterThanOrEqual("id", 10), '[">=","id",10]'),
    ]
    for label, expr, dsl in cases:
        reader = csv.reader(io.StringIO(run(
            "cat", "--select", "id,region,amount", "--format", "csv", "--filter", dsl)))
        next(reader)
        got = sorted((int(r[0]), r[1], float(r[2])) for r in reader)
        scan = table.scan(row_filter=expr)
        want = sorted((r["id"], r["region"], r["amount"]) for r in scan.to_arrow().to_pylist())
        check(got == want, f"{label}: iceberg-mojo reads PyIceberg's evolved table"
              f" as PyIceberg does ({len(got)} rows)")
        ours = sorted(f["data-file-path"].replace("file://", "")
                      for f in json.loads(run("files", "--filter", dsl)))
        theirs = sorted(t.file.file_path.replace("file://", "") for t in scan.plan_files())
        check(ours == theirs, f"{label}: we plan the {len(theirs)} files PyIceberg plans")


def read_refs(cat, catalog2_db, warehouse2, iceberg_mojo_bin):
    """PyIceberg tags its first snapshot and branches from it with
    retention, then appends to the branch; before and after the append we
    must list the refs as PyIceberg does and read each one's rows as
    PyIceberg reads them. (PyIceberg's branch append drops the branch's
    retention settings, which Java keeps; we read whatever it left.)"""
    import pyarrow as pa
    from pyiceberg.schema import Schema
    from pyiceberg.types import DoubleType, LongType, NestedField, StringType

    table = cat.create_table("db2.br", Schema(
        NestedField(1, "id", LongType(), required=True),
        NestedField(2, "region", StringType(), required=True),
        NestedField(3, "amount", DoubleType(), required=False),
    ))
    table.append(pa.table({
        "id": pa.array(range(9), type=pa.int64()),
        "region": pa.array([region_of(i) for i in range(9)]),
        "amount": pa.array([float(i) * 1.5 for i in range(9)]),
    }, schema=table.schema().as_arrow()))
    table = cat.load_table("db2.br")
    s = table.current_snapshot().snapshot_id
    with table.manage_snapshots() as ms:
        ms.create_tag(s, "pt", max_ref_age_ms=86_400_000)
        ms.create_branch(s, "pb", max_ref_age_ms=7 * 86_400_000,
                         max_snapshot_age_ms=3_600_000, min_snapshots_to_keep=3)
    table = cat.load_table("db2.br")

    def run(*args):
        return subprocess.run(
            [iceberg_mojo_bin, *args, "--sql", f"sqlite:///{catalog2_db}",
             "--table", "db2.br", "--warehouse", warehouse2],
            capture_output=True, text=True, check=True,
        ).stdout

    def same_refs(table, when):
        theirs = {r["name"]: r for r in table.inspect.refs().to_pylist()}
        # `inspect` takes its metadata table's name after the table
        # argument, which --sql makes a placeholder.
        ours = {r["name"]: r for r in json.loads(run("inspect", "db2.br", "refs"))}
        check(sorted(ours) == sorted(theirs) == ["main", "pb", "pt"],
              f"{when}: we list the refs PyIceberg made: {sorted(ours)}")
        for name, r in theirs.items():
            for k in ("snapshot_id", "max_reference_age_in_ms",
                      "min_snapshots_to_keep", "max_snapshot_age_in_ms"):
                check(ours[name][k] == r[k],
                      f"{when}: ref {name}: our {k} {ours[name][k]!r},"
                      f" PyIceberg's {r[k]!r}")
            check(ours[name]["type"].lower() == str(r["type"]).lower(),
                  f"{when}: ref {name}: we see a {ours[name]['type']},"
                  f" PyIceberg a {r['type']}")
            reader = csv.reader(io.StringIO(run(
                "cat", "--ref", name, "--select", "id", "--format", "csv")))
            next(reader)
            got = sorted(int(row[0]) for row in reader)
            want = sorted(x["id"] for x in
                          table.scan().use_ref(name).to_arrow().to_pylist())
            check(got == want,
                  f"{when}: ref {name}: we read {got}, PyIceberg reads {want}")
        return theirs

    before = same_refs(table, "made")
    check(before["pb"]["min_snapshots_to_keep"] == 3, "pb carries its retention")
    table.append(pa.table({
        "id": pa.array([100, 101], type=pa.int64()),
        "region": pa.array([region_of(100), region_of(101)]),
        "amount": pa.array([150.0, 151.5]),
    }, schema=table.schema().as_arrow()), branch="pb")
    table = cat.load_table("db2.br")
    same_refs(table, "appended")
    check(sorted(x["id"] for x in table.scan().use_ref("pb").to_arrow().to_pylist())
          == list(range(9)) + [100, 101], "PyIceberg's branch append landed")


def main():
    if len(sys.argv) != 6:
        print(__doc__)
        return 1
    catalog1_db, warehouse1, catalog2_db, warehouse2, iceberg_mojo_bin = sys.argv[1:6]
    direction_one(catalog1_db, warehouse1)
    direction_two(catalog2_db, warehouse2, iceberg_mojo_bin)
    print("== ok")
    return 0


if __name__ == "__main__":
    sys.exit(main())
