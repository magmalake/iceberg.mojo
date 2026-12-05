"""Write a table through `SqlCatalog`, for cross-implementation parity checks.

`tools/verify_sql_catalog.sh` drives this, then reads the same database back
with PyIceberg's `SqlCatalog` (and, separately, has PyIceberg write into a
fresh catalog for this repo's own `SqlCatalog` — and `iceberg-mojo cat --sql`
— to read back). `tools/verify_pg_catalog.sh` drives the same two directions
over PostgreSQL. This tool prints one `KEY value` line per fact the shell
script or the Python checker needs, so nothing has to be re-derived from
stdout parsing beyond splitting on the first space.

    sql-catalog-write <sqlite-db-path | catalog-uri> <warehouse-dir>

A bare path is taken as a sqlite file (`sqlite:///` is prepended); anything
holding `://` — `postgresql://user@host/db` — is passed through as the
catalog URI unchanged.
"""

from std.sys import argv

from parquet import RecordBatch

from iceberg.batch import (
    ColumnBuilder,
    NestedBuilder,
    batch_of,
    batch_of_columns,
)
from iceberg.types import P_DATE, P_TIME, P_TIMESTAMP, P_TIMESTAMPTZ
from iceberg.values import Datum, hex_bytes, uuid_bytes
from iceberg.catalog.sql import SqlCatalog
from iceberg.manage_snapshots import ManageSnapshots
from iceberg.schema import Schema
from iceberg.transforms import PartitionField, PartitionSpec, parse_transform
from iceberg.update_schema import UpdateSchema
from iceberg.update_spec import UpdateSpec


comptime SCHEMA_JSON = String(
    '{"schema-id":0,"type":"struct","fields":['
    '{"id":1,"name":"id","required":true,"type":"long"},'
    '{"id":2,"name":"region","required":true,"type":"string"},'
    '{"id":3,"name":"amount","required":false,"type":"double"}]}'
)
comptime REGIONS = String("eu,us,apac,latam,emea")


def region_of(i: Int) raises -> String:
    var parts = REGIONS.split(",")
    return String(parts[i % 5])


def make_batch(schema: Schema, start: Int, n: Int) raises -> RecordBatch:
    var ids = ColumnBuilder.of(schema, 1)
    var region = ColumnBuilder.of(schema, 2)
    var amount = ColumnBuilder.of(schema, 3)
    for k in range(n):
        var i = start + k
        ids.add(Datum.long_(Int64(i)))
        region.add(Datum.string_(region_of(i)))
        amount.add(Datum.double_(Float64(i) * 1.5))
    return batch_of([ids^, region^, amount^])


def make_evolved_batch(
    schema: Schema, start: Int, n: Int
) raises -> RecordBatch:
    """The evolved `db.evo`'s rows: `amount` renamed `total`, and `note`."""
    var ids = ColumnBuilder.of(schema, 1)
    var region = ColumnBuilder.of(schema, 2)
    var total = ColumnBuilder.of(schema, 3)
    var note = ColumnBuilder.of(schema, 4)
    for k in range(n):
        var i = start + k
        ids.add(Datum.long_(Int64(i)))
        region.add(Datum.string_(region_of(i)))
        total.add(Datum.double_(Float64(i) * 1.5))
        note.add(Datum.string_("n" + String(i)))
    return batch_of([ids^, region^, total^, note^])


comptime GEO_SCHEMA_JSON = String(
    '{"schema-id":0,"type":"struct","fields":['
    '{"id":1,"name":"id","required":true,"type":"long"},'
    '{"id":2,"name":"region","required":true,"type":"string"},'
    '{"id":3,"name":"amount","required":false,"type":"double"},'
    '{"id":4,"name":"geo","required":false,"type":{"type":"struct","fields":['
    '{"id":5,"name":"lat","required":false,"type":"double"},'
    '{"id":6,"name":"lon","required":false,"type":"double"},'
    '{"id":7,"name":"alt","required":false,"type":"double"}]}}]}'
)


def geo_json(i: Int, with_alt: Bool) -> String:
    """Row `i`'s `geo`: lat `i`, lon `-i`, alt `10 i` — field order does not
    matter to the builder, which matches by name."""
    var out = '{"lat":' + String(Float64(i)) + ',"lon":' + String(Float64(-i))
    if with_alt:
        out += ',"alt":' + String(Float64(i * 10))
    return out + "}"


def make_geo_batch(schema: Schema, start: Int, n: Int) raises -> RecordBatch:
    """`db.dm`'s first rows, in the schema it was created with."""
    var ids = ColumnBuilder.of(schema, 1)
    var region = ColumnBuilder.of(schema, 2)
    var amount = ColumnBuilder.of(schema, 3)
    var geo = NestedBuilder.of(schema, 4)
    for k in range(n):
        var i = start + k
        ids.add(Datum.long_(Int64(i)))
        region.add(Datum.string_(region_of(i)))
        amount.add(Datum.double_(Float64(i) * 1.5))
        geo.add(geo_json(i, True))
    return batch_of_columns(
        [
            ids.build_tree(),
            region.build_tree(),
            amount.build_tree(),
            geo.build(),
        ]
    )


comptime DEFAULTS_SCHEMA_JSON = String(
    '{"schema-id":0,"type":"struct","fields":['
    '{"id":1,"name":"id","required":true,"type":"long"},'
    '{"id":2,"name":"geo","required":false,"type":{"type":"struct","fields":['
    '{"id":3,"name":"lat","required":false,"type":"double"}]}}]}'
)


def make_defaults_batch(
    schema: Schema, start: Int, n: Int
) raises -> RecordBatch:
    """`db.defaults` rows in the schema it was created with: `id`, and `geo`
    holding only `lat` — every later column is left to its default."""
    var ids = ColumnBuilder.of(schema, 1)
    var geo = NestedBuilder.of(schema, 2)
    for k in range(n):
        var i = start + k
        ids.add(Datum.long_(Int64(i)))
        geo.add('{"lat":' + String(Float64(i)) + "}")
    return batch_of_columns([ids.build_tree(), geo.build()])


def make_trimmed_batch(
    schema: Schema, start: Int, n: Int
) raises -> RecordBatch:
    """`db.dm`'s rows after `amount` and `geo.alt` were deleted and `region`
    and `geo.lon` moved first: `region`, `id`, `geo` {`lon`, `lat`}."""
    var region = ColumnBuilder.of(schema, 2)
    var ids = ColumnBuilder.of(schema, 1)
    var geo = NestedBuilder.of(schema, 4)
    for k in range(n):
        var i = start + k
        region.add(Datum.string_(region_of(i)))
        ids.add(Datum.long_(Int64(i)))
        geo.add(geo_json(i, False))
    return batch_of_columns(
        [region.build_tree(), ids.build_tree(), geo.build()]
    )


def main() raises:
    var args = argv()
    if len(args) < 3:
        print(
            "usage: sql-catalog-write <sqlite-db-path|catalog-uri>"
            " <warehouse-dir>"
        )
        return
    var target = String(args[1])
    var warehouse = String(args[2])
    var uri = target if "://" in target else "sqlite:///" + target

    var cat = SqlCatalog.local("default", uri, warehouse)
    # A shared server keeps whatever the last run left; this tool owns the
    # catalog it is pointed at, so start from nothing either way.
    cat.destroy_tables()
    cat.create_tables()
    cat.create_namespace("db", {"owner": "marius"})

    var schema = Schema.parse(SCHEMA_JSON)
    var created = cat.create_table(
        "db",
        "rt",
        schema,
        PartitionSpec.unpartitioned(),
        Dict[String, String](),
        2,
    )
    print("NAMESPACE db")
    print("TABLE db.rt")
    print("METADATA_LOCATION_CREATED " + created.metadata_location)

    var b1 = List[RecordBatch]()
    b1.append(make_batch(schema, 0, 6))
    var after1 = cat.append("db", "rt", b1)
    print("METADATA_LOCATION_AFTER_APPEND1 " + after1.metadata_location)
    print("SNAPSHOTS_AFTER_APPEND1 " + String(len(after1.metadata.snapshots)))

    var b2 = List[RecordBatch]()
    b2.append(make_batch(schema, 6, 6))
    var after2 = cat.append("db", "rt", b2)
    print("METADATA_LOCATION_AFTER_APPEND2 " + after2.metadata_location)
    print("SNAPSHOTS_AFTER_APPEND2 " + String(len(after2.metadata.snapshots)))
    print("ROWS_AFTER_APPEND2 12")

    # A scratch table this run drops, and a rename, so the Python side can
    # confirm both operations landed in the same database.
    _ = cat.create_table("db", "scratch", schema)
    cat.drop_table("db", "scratch")
    print("DROPPED db.scratch")

    _ = cat.rename_table("db", "rt", "db", "rt_renamed")
    print("RENAMED db.rt_renamed")

    # Schema evolution: four rows, then `note` added and `amount` renamed
    # `total` through the catalog's commit path, then three rows that carry
    # `note`. PyIceberg must read the first four with a null `note`.
    _ = cat.create_table("db", "evo", schema)
    var e1 = List[RecordBatch]()
    e1.append(make_batch(schema, 0, 4))
    _ = cat.append("db", "evo", e1)
    var u = UpdateSchema()
    u.add_column("note", "string", "added later")
    u.rename_column("amount", "total")
    var evolved = cat.update_schema("db", "evo", u)
    var evolved_schema = evolved.metadata.schema()
    var e2 = List[RecordBatch]()
    e2.append(make_evolved_batch(evolved_schema, 4, 3))
    _ = cat.append("db", "evo", e2)
    print("EVOLVED db.evo " + evolved_schema.to_json())

    # Deleting and moving columns, at the top and inside a struct: four rows,
    # then `amount` and `geo.alt` deleted, `region` moved first and `geo.lon`
    # before `geo.lat`, then three rows in that layout. PyIceberg must read
    # the new layout now and the old one at the first snapshot.
    var geo_schema = Schema.parse(GEO_SCHEMA_JSON)
    _ = cat.create_table("db", "dm", geo_schema)
    var d1 = List[RecordBatch]()
    d1.append(make_geo_batch(geo_schema, 0, 4))
    _ = cat.append("db", "dm", d1)
    var dm = UpdateSchema()
    dm.delete_column("amount")
    dm.delete_column("geo.alt")
    dm.move_first("region")
    dm.move_before("geo.lon", "geo.lat")
    var trimmed = cat.update_schema("db", "dm", dm).metadata.schema()
    var d2 = List[RecordBatch]()
    d2.append(make_trimmed_batch(trimmed, 4, 3))
    _ = cat.append("db", "dm", d2)
    print("DELETED_MOVED db.dm " + trimmed.to_json())

    # Column defaults (v3): three rows, then a column of each primitive type
    # PyIceberg reads added with a default (`initial-default` and
    # `write-default` both), one inside `geo`, two of them required; then
    # `d_string` and `d_int` get new write-defaults, and two rows are
    # appended in the original shape, without any of the new columns.
    # PyIceberg must read the first three with each `initial-default` and
    # the last two with each `write-default`. The values are the spec's own
    # JSON single-value examples.
    var dschema = Schema.parse(DEFAULTS_SCHEMA_JSON)
    _ = cat.create_table(
        "db",
        "defaults",
        dschema,
        PartitionSpec.unpartitioned(),
        Dict[String, String](),
        3,
    )
    var f1 = List[RecordBatch]()
    f1.append(make_defaults_batch(dschema, 0, 3))
    _ = cat.append("db", "defaults", f1)
    var dv = UpdateSchema()
    dv.add_column("d_bool", "boolean", default=Datum.bool_(True))
    dv.add_column("d_int", "int", required=True, default=Datum.int_(34))
    dv.add_column("d_long", "long", default=Datum.long_(-5))
    dv.add_column("d_float", "float", default=Datum.float_(1.1))
    dv.add_column("d_double", "double", default=Datum.double_(0.1))
    dv.add_column("d_decimal", "decimal(9, 2)", default=Datum.string_("14.20"))
    dv.add_column("d_date", "date", default=Datum.integral(P_DATE, 17486))
    dv.add_column("d_time", "time", default=Datum.integral(P_TIME, 81068123456))
    dv.add_column(
        "d_ts",
        "timestamp",
        default=Datum.integral(P_TIMESTAMP, 1510871468123456),
    )
    dv.add_column(
        "d_tstz",
        "timestamptz",
        default=Datum.integral(P_TIMESTAMPTZ, 1510871468123456),
    )
    dv.add_column(
        "d_string", "string", required=True, default=Datum.string_("iceberg")
    )
    dv.add_column(
        "d_uuid",
        "uuid",
        default=Datum.uuid_(uuid_bytes("f79c3e09-677c-4bbd-a479-3f349cb785e7")),
    )
    dv.add_column(
        "d_fixed", "fixed[4]", default=Datum.fixed_(hex_bytes("000102ff"))
    )
    dv.add_column(
        "d_binary", "binary", default=Datum.binary_(hex_bytes("0000ff"))
    )
    dv.add_nested_column("geo", "alt", "double", default=Datum.double_(0.5))
    _ = cat.update_schema("db", "defaults", dv)
    var dw = UpdateSchema()
    dw.set_column_default("d_string", Datum.string_("later"))
    dw.set_column_default("d_int", Datum.int_(35))
    var defaulted = cat.update_schema("db", "defaults", dw).metadata.schema()
    var f2 = List[RecordBatch]()
    f2.append(make_defaults_batch(dschema, 3, 2))
    _ = cat.append("db", "defaults", f2)
    print("DEFAULTS db.defaults " + defaulted.to_json())

    # Partition spec evolution through the catalog: six rows by region,
    # then `region` removed and `bucket[4](id)` added, then six more.
    var by_region = PartitionSpec(
        0,
        [
            PartitionField.single(
                2, 1000, String("region"), parse_transform("identity")
            )
        ],
    )
    _ = cat.create_table("db", "pe", schema, by_region)
    var p1 = List[RecordBatch]()
    p1.append(make_batch(schema, 0, 6))
    _ = cat.append("db", "pe", p1)
    var us = UpdateSpec()
    us.remove_field("region")
    us.add_field("id", "bucket[4]")
    var respec = cat.update_spec("db", "pe", us)
    var p2 = List[RecordBatch]()
    p2.append(make_batch(schema, 6, 6))
    _ = cat.append("db", "pe", p2)
    print("SPEC_EVOLVED db.pe " + respec.metadata.spec().to_json())

    # Branches and tags through the catalog: ids 0..5 on main, tagged `t1`
    # (max-ref-age three days); branch `dev` (min-snapshots-to-keep 2) gets
    # ids 6..8 and loses id 0; main then gets ids 9..11.
    _ = cat.create_table("db", "br", schema)
    var r1 = List[RecordBatch]()
    r1.append(make_batch(schema, 0, 6))
    var first = cat.append("db", "br", r1)
    var refs = ManageSnapshots()
    refs.create_tag("t1", first.metadata.current_snapshot_id)
    refs.set_max_ref_age_ms("t1", 3 * 86400000)
    refs.create_branch("dev")
    refs.set_min_snapshots_to_keep("dev", 2)
    _ = cat.manage_snapshots("db", "br", refs)
    var r2 = List[RecordBatch]()
    r2.append(make_batch(schema, 6, 3))
    _ = cat.append("db", "br", r2, branch="dev")
    _ = cat.delete_where("db", "br", '["=","id",0]', branch="dev")
    var r3 = List[RecordBatch]()
    r3.append(make_batch(schema, 9, 3))
    var last = cat.append("db", "br", r3)
    print("REFS db.br " + String(len(last.metadata.refs)))

    print("OK")
