"""Our half of the Glue parity gate: write, read and commit through
`GlueCatalog`, for `tools/verify_glue_catalog.py` to check with PyIceberg's.

    glue-catalog-tool <endpoint> <warehouse> write
    glue-catalog-tool <endpoint> <warehouse> read <db> <table>
    glue-catalog-tool <endpoint> <warehouse> append <db> <table> <start> <n>

The endpoint is the mock Glue (`tests/glue_server.py`), never AWS; the
credentials are the mock's well-known test pair. `read` prints the table's
rows as CSV after a `ROWS` line; every other fact is one `KEY value` line.
"""

from std.sys import argv

from parquet import RecordBatch

from iceberg.batch import ColumnBuilder, batch_of
from iceberg.catalog.glue import GlueCatalog
from iceberg.schema import Schema
from iceberg.values import Datum


comptime SCHEMA_JSON = String(
    '{"schema-id":0,"type":"struct","fields":['
    '{"id":1,"name":"id","required":true,"type":"long"},'
    '{"id":2,"name":"region","required":true,"type":"string"},'
    '{"id":3,"name":"amount","required":false,"type":"double"}]}'
)

# Every type PyIceberg maps to a Glue column type, nested ones included, for
# the column-parity check: PyIceberg creates the same schema and the two
# `StorageDescriptor.Columns` lists must be equal.
comptime TYPES_JSON = String(
    '{"schema-id":0,"type":"struct","fields":['
    '{"id":1,"name":"id","required":true,"type":"long","doc":"key"},'
    '{"id":2,"name":"price","required":false,"type":"decimal(10, 2)"},'
    '{"id":3,"name":"at","required":false,"type":"timestamptz"},'
    '{"id":4,"name":"tags","required":false,"type":{"type":"list",'
    '"element-id":5,"element":"string","element-required":false}},'
    '{"id":6,"name":"attrs","required":false,"type":{"type":"map",'
    '"key-id":7,"key":"string","value-id":8,"value":"int",'
    '"value-required":false}},'
    '{"id":9,"name":"addr","required":false,"type":{"type":"struct",'
    '"fields":[{"id":10,"name":"city","required":false,"type":"string"},'
    '{"id":11,"name":"zip","required":false,"type":"fixed[4]"}]}},'
    '{"id":12,"name":"u","required":false,"type":"uuid"},'
    '{"id":13,"name":"t","required":false,"type":"time"},'
    '{"id":14,"name":"d","required":false,"type":"date"},'
    '{"id":15,"name":"b","required":false,"type":"binary"},'
    '{"id":16,"name":"f","required":false,"type":"float"},'
    '{"id":17,"name":"i","required":false,"type":"int"},'
    '{"id":18,"name":"ok","required":false,"type":"boolean"},'
    '{"id":19,"name":"ts","required":false,"type":"timestamp"}]}'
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


def catalog(endpoint: String, warehouse: String) raises -> GlueCatalog:
    var props = Dict[String, String]()
    props["glue.endpoint"] = endpoint
    props["glue.region"] = "us-east-1"
    props["glue.access-key-id"] = "AKIDICEBERGTEST"
    props["glue.secret-access-key"] = "iceberg-test-secret"
    props["warehouse"] = warehouse
    return GlueCatalog.from_properties("glue", props)


def main() raises:
    var args = argv()
    if len(args) < 4:
        print(
            "usage: glue-catalog-tool <endpoint> <warehouse>"
            " write | read <db> <table> | append <db> <table> <start> <n>"
        )
        return
    var cat = catalog(String(args[1]), String(args[2]))
    var cmd = String(args[3])

    if cmd == "read":
        var t = cat.load_table(String(args[4]), String(args[5]))
        print("METADATA_LOCATION " + t.metadata_location)
        print("SNAPSHOTS " + String(len(t.metadata.snapshots)))
        var rows = t.scan().to_table()
        print("ROWS " + String(rows.num_rows()))
        print(rows.to_csv(), end="")
        return

    if cmd == "append":
        var ns = String(args[4])
        var name = String(args[5])
        var schema = cat.load_table(ns, name).metadata.schema()
        var batches = List[RecordBatch]()
        batches.append(make_batch(schema, Int(args[6]), Int(args[7])))
        var after = cat.append(ns, name, batches)
        print("METADATA_LOCATION " + after.metadata_location)
        print("SNAPSHOTS " + String(len(after.metadata.snapshots)))
        return

    var props = Dict[String, String]()
    props["owner"] = "marius"
    props["Description"] = "written by iceberg.mojo"
    cat.create_namespace("db", props)
    var schema = Schema.parse(SCHEMA_JSON)
    var created = cat.create_table("db", "rt", schema)
    print("METADATA_LOCATION_CREATED " + created.metadata_location)
    var b1 = List[RecordBatch]()
    b1.append(make_batch(schema, 0, 6))
    var a1 = cat.append("db", "rt", b1)
    print("METADATA_LOCATION_AFTER_APPEND1 " + a1.metadata_location)
    var b2 = List[RecordBatch]()
    b2.append(make_batch(schema, 6, 6))
    var a2 = cat.append("db", "rt", b2)
    print("METADATA_LOCATION_AFTER_APPEND2 " + a2.metadata_location)

    _ = cat.create_table("db", "scratch", schema)
    cat.drop_table("db", "scratch")
    print("DROPPED db.scratch")
    _ = cat.rename_table("db", "rt", "db", "rt_renamed")
    print("RENAMED db.rt_renamed")

    _ = cat.create_table("db", "types", Schema.parse(TYPES_JSON))
    print("TYPES db.types")
    print("OK")
