"""AWS-signed catalogs: SigV4 on the REST catalog, and `GlueCatalog`.

Run by `pixi run test` (tests/run_tests.sh), which starts the two mocks:

* `tests/rest_server.py` ($ICEBERG_TEST_REST), which accepts a SigV4
  signature in place of the bearer token and verifies it with
  `tests/sigv4_verify.py` — for service `glue`, region `us-east-1`, the
  credentials below — so a REST client configured the way Glue's Iceberg
  endpoint wants is checked request by request;
* `tests/glue_server.py` ($ICEBERG_TEST_GLUE), a Glue Data Catalog speaking
  Glue's JSON 1.1 protocol, which verifies every request's signature the same
  way, enforces `VersionId` on `UpdateTable`, pages `GetDatabases` and
  `GetTables` two entries at a time, and has two rigged table-name prefixes:
  `conflict_once` (a concurrent writer moves the version just before our
  first `UpdateTable`) and `unknown_state` (the first `UpdateTable` is
  applied, then answered with a 500).

Neither mock is AWS. What they prove is the client's half of the protocol;
`tools/verify_glue_catalog.py` adds PyIceberg's own `GlueCatalog` on top.
Nothing here reaches AWS: the credentials are made-up test values and every
endpoint is 127.0.0.1.
"""

from std.os import getenv, makedirs
from std.testing import (
    TestSuite,
    assert_equal,
    assert_false,
    assert_raises,
    assert_true,
)

from parquet import RecordBatch

from iceberg.batch import ColumnBuilder, batch_of
from iceberg.catalog.aws import percent_decode, query_params, split_url
from iceberg.catalog.glue import (
    GlueCatalog,
    glue_columns_json,
    glue_type,
)
from iceberg.catalog.rest import RestCatalog, RestCatalogConfig
from iceberg.io import FileIO
from iceberg.json import parse_json
from iceberg.schema import Schema
from iceberg.transforms import PartitionSpec
from iceberg.update_schema import UpdateSchema
from iceberg.update_spec import UpdateSpec
from iceberg.util import uuid4
from iceberg.values import Datum


comptime TEST_KEY = String("AKIDICEBERGTEST")
comptime TEST_SECRET = String("iceberg-test-secret")

comptime SCHEMA = String(
    '{"schema-id":0,"type":"struct","fields":['
    '{"id":1,"name":"id","required":true,"type":"long"},'
    '{"id":2,"name":"region","required":true,"type":"string","doc":"where"},'
    '{"id":3,"name":"amount","required":false,"type":"double"}]}'
)

comptime NESTED_SCHEMA = String(
    '{"schema-id":0,"type":"struct","fields":['
    '{"id":1,"name":"id","required":true,"type":"long"},'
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
    '{"id":18,"name":"ok","required":false,"type":"boolean"}]}'
)


def region_of(i: Int) raises -> String:
    var parts = String("eu,us,apac").split(",")
    return String(parts[i % 3])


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


def unique(prefix: String) -> String:
    """A fresh lower-case name: the Glue mock keeps state for its lifetime."""
    var u = uuid4()
    var out = prefix
    var b = u.as_bytes()
    for k in range(8):
        out += chr(Int(b[k]))
    return out^


# ── pure functions ──────────────────────────────────────────────────────────


def test_split_url_and_query() raises:
    var p = split_url(
        "https://glue.eu-west-1.amazonaws.com:443/iceberg/v1/x?a=1"
    )
    assert_equal(p.scheme, "https")
    assert_equal(p.host, "glue.eu-west-1.amazonaws.com")
    assert_equal(p.path, "/iceberg/v1/x")
    assert_equal(p.query, "a=1")
    var q = split_url("http://127.0.0.1:8181?warehouse=s3%3A%2F%2Fb")
    assert_equal(q.host, "127.0.0.1:8181")
    assert_equal(q.path, "/")
    var params = query_params(q.query)
    assert_equal(len(params), 1)
    assert_equal(params[0].name, "warehouse")
    assert_equal(params[0].value, "s3://b")
    assert_equal(percent_decode("a%1Fb%zz"), "a\x1fb%zz")


def test_glue_type_strings() raises:
    """PyIceberg's `_IcebergSchemaToGlueType`, type by type."""
    var s = Schema.parse(NESTED_SCHEMA)
    var cols = s.columns()
    var want: List[String] = [
        "bigint",
        "decimal(10,2)",
        "timestamp",
        "array<string>",
        "map<string,int>",
        "struct<city:string,zip:binary>",
        "string",
        "string",
        "date",
        "binary",
        "float",
        "int",
        "boolean",
    ]
    assert_equal(len(cols), len(want))
    for k in range(len(cols)):
        assert_equal(glue_type(s.store, cols[k].type), want[k])


# ── REST catalog with SigV4 ─────────────────────────────────────────────────


def _rest_uri() -> String:
    return getenv("ICEBERG_TEST_REST", "")


def _sigv4_props(
    service: String = "glue", secret: String = TEST_SECRET
) -> Dict[String, String]:
    var props = Dict[String, String]()
    props["rest.sigv4-enabled"] = "true"
    props["rest.signing-name"] = service
    props["rest.signing-region"] = "us-east-1"
    props["client.access-key-id"] = TEST_KEY
    props["client.secret-access-key"] = secret
    # Glue's Iceberg endpoint takes the account id as the warehouse; here it
    # proves a signed query string.
    props["warehouse"] = "123456789012"
    return props^


def _sigv4_rest(props: Dict[String, String]) raises -> RestCatalog:
    var config = RestCatalogConfig(_rest_uri())
    config.apply_properties(props)
    return RestCatalog(config^, FileIO.local())


def test_rest_sigv4_signs_every_request() raises:
    """Config, list, HEAD, load, create and a commit, all signed for `glue`
    and every one verified by the mock; no bearer token anywhere."""
    if _rest_uri() == "":
        print("SKIP test_rest_sigv4_signs_every_request: no ICEBERG_TEST_REST")
        return
    var cat = _sigv4_rest(_sigv4_props())
    assert_true(cat.config.sigv4)
    assert_false(cat.config.has_token)
    assert_equal(cat.config.signer.service, "glue")
    cat.connect()
    assert_equal(cat.config.prefix, "ws")
    var namespaces = cat.list_namespaces()
    assert_equal(len(namespaces), 2)
    assert_true(cat.table_exists("db", "unpartitioned"))
    assert_false(cat.table_exists("db", "no_such_table"))
    # A name that travels percent-encoded: the path is signed re-encoded.
    assert_false(cat.table_exists("db", "no such/table"))
    var res = cat.load_table_result("db", "unpartitioned")
    assert_true(res.has_metadata_location)

    var schema = Schema.parse(SCHEMA)
    var name = unique("sigv4_")
    _ = cat.create_table("wr", name, schema)
    var batches = List[RecordBatch]()
    batches.append(make_batch(schema, 0, 5))
    var after = cat.append("wr", name, batches)
    assert_equal(len(after.metadata.snapshots), 1)
    assert_equal(cat.load_table("wr", name).scan().to_table().num_rows(), 5)


def test_rest_sigv4_wrong_secret_is_refused() raises:
    if _rest_uri() == "":
        print("SKIP test_rest_sigv4_wrong_secret_is_refused: no REST mock")
        return
    var cat = _sigv4_rest(_sigv4_props(secret="not-the-secret"))
    with assert_raises(contains="401"):
        cat.connect()


def test_rest_sigv4_wrong_service_is_refused() raises:
    """PyIceberg's default signing name is `execute-api`; Glue wants `glue`,
    and a signature for the wrong service must not pass."""
    if _rest_uri() == "":
        print("SKIP test_rest_sigv4_wrong_service_is_refused: no REST mock")
        return
    var props = _sigv4_props()
    _ = props.pop("rest.signing-name")
    var cat = _sigv4_rest(props)
    assert_equal(cat.config.signer.service, "execute-api")
    with assert_raises(contains="401"):
        cat.connect()


# ── GlueCatalog ─────────────────────────────────────────────────────────────


def _glue_uri() -> String:
    return getenv("ICEBERG_TEST_GLUE", "")


def _warehouse() raises -> String:
    var w = getenv("ICEBERG_TEST_GLUE_WAREHOUSE", "")
    if w == "":
        w = "build/glue-warehouse"
    makedirs(w, exist_ok=True)
    return w^


def _glue_props(secret: String = TEST_SECRET) raises -> Dict[String, String]:
    var props = Dict[String, String]()
    props["glue.endpoint"] = _glue_uri()
    props["glue.region"] = "us-east-1"
    props["glue.access-key-id"] = TEST_KEY
    props["glue.secret-access-key"] = secret
    props["warehouse"] = _warehouse()
    return props^


def _glue() raises -> GlueCatalog:
    return GlueCatalog.from_properties("glue", _glue_props())


def test_glue_endpoint_from_region() raises:
    """No `glue.endpoint`: the regional one, signed for that region. No
    request is made."""
    var props = Dict[String, String]()
    props["glue.region"] = "eu-west-1"
    props["glue.access-key-id"] = TEST_KEY
    props["glue.secret-access-key"] = TEST_SECRET
    props["glue.id"] = "123456789012"
    var cat = GlueCatalog.from_properties("glue", props)
    assert_equal(cat.endpoint, "https://glue.eu-west-1.amazonaws.com")
    assert_equal(cat.signer.region, "eu-west-1")
    assert_equal(cat.signer.service, "glue")
    assert_equal(cat.catalog_id, "123456789012")
    assert_true(cat.skip_archive)


def test_glue_namespaces() raises:
    if _glue_uri() == "":
        print("SKIP test_glue_namespaces: no ICEBERG_TEST_GLUE")
        return
    var cat = _glue()
    var ns = unique("ns_")
    var props = Dict[String, String]()
    props["owner"] = "marius"
    props["Description"] = "a test database"
    props["location"] = _warehouse() + "/custom_" + ns
    cat.create_namespace(ns, props)
    assert_true(cat.namespace_exists(ns))
    assert_false(cat.namespace_exists(ns + "_missing"))
    with assert_raises(contains="already exists"):
        cat.create_namespace(ns)
    with assert_raises(contains="nested"):
        cat.create_namespace("a.b")

    var back = cat.load_namespace_properties(ns)
    assert_equal(back["owner"], "marius")
    assert_equal(back["Description"], "a test database")
    assert_equal(back["location"], _warehouse() + "/custom_" + ns)

    var removals: List[String] = ["owner", "nope"]
    var updates = Dict[String, String]()
    updates["team"] = "data"
    var summary = cat.update_namespace_properties(ns, removals^, updates^)
    assert_equal(len(summary.removed), 1)
    assert_equal(len(summary.missing), 1)
    assert_equal(len(summary.updated), 1)
    var after = cat.load_namespace_properties(ns)
    assert_false("owner" in after)
    assert_equal(after["team"], "data")
    assert_equal(after["location"], _warehouse() + "/custom_" + ns)

    var found = False
    var all = cat.list_namespaces()
    for k in range(len(all)):
        if all[k] == ns:
            found = True
    assert_true(found)
    assert_equal(len(cat.list_namespaces(ns)), 0)

    # A table under the database's own location, then a refused drop.
    var t = cat.create_table(ns, "t", Schema.parse(SCHEMA))
    assert_equal(t.metadata.location, _warehouse() + "/custom_" + ns + "/t")
    with assert_raises(contains="not empty"):
        cat.drop_namespace(ns)
    cat.drop_table(ns, "t")
    cat.drop_namespace(ns)
    assert_false(cat.namespace_exists(ns))
    with assert_raises(contains="does not exist"):
        _ = cat.load_namespace_properties(ns)


def test_glue_pagination() raises:
    """Five tables and three databases through a mock that answers two at a
    time: every page must be followed."""
    if _glue_uri() == "":
        print("SKIP test_glue_pagination: no ICEBERG_TEST_GLUE")
        return
    var cat = _glue()
    var ns = unique("page_")
    cat.create_namespace(ns)
    cat.create_namespace(ns + "_b")
    cat.create_namespace(ns + "_c")
    var schema = Schema.parse(SCHEMA)
    for k in range(5):
        _ = cat.create_table(ns, "t" + String(k), schema)
    var tables = cat.list_tables(ns)
    assert_equal(len(tables), 5)
    for k in range(5):
        assert_equal(tables[k], "t" + String(k))
    var dbs = cat.list_namespaces()
    var mine = 0
    for k in range(len(dbs)):
        if dbs[k].startswith(ns):
            mine += 1
    assert_equal(mine, 3)


def test_glue_create_append_rename_drop() raises:
    if _glue_uri() == "":
        print("SKIP test_glue_create_append_rename_drop: no ICEBERG_TEST_GLUE")
        return
    var cat = _glue()
    var ns = unique("db_")
    cat.create_namespace(ns)
    var schema = Schema.parse(SCHEMA)
    var props = Dict[String, String]()
    props["Description"] = "orders"
    props["write.format.default"] = "parquet"
    var created = cat.create_table(
        ns, "orders", schema, PartitionSpec.unpartitioned(), props^
    )
    assert_equal(
        created.metadata.location, _warehouse() + "/" + ns + ".db/orders"
    )
    assert_true(created.metadata_location.endswith(".metadata.json"))
    assert_true("/metadata/00000-" in created.metadata_location)
    with assert_raises(contains="already exists"):
        _ = cat.create_table(ns, "orders", schema)
    with assert_raises(contains="namespace does not exist"):
        _ = cat.create_table(ns + "_missing", "orders", schema)

    # The Glue side, as PyIceberg and Java lay it out.
    var g = cat.get_glue_table(ns, "orders")
    assert_true(g.is_iceberg())
    assert_equal(g.parameters["table_type"], "ICEBERG")
    assert_equal(g.parameters["metadata_location"], created.metadata_location)
    assert_false("previous_metadata_location" in g.parameters)
    assert_equal(g.parameters["write.format.default"], "parquet")
    assert_equal(g.table_type, "EXTERNAL_TABLE")
    assert_equal(g.description, "orders")
    var sd = parse_json(g.storage_descriptor)
    assert_equal(
        sd.opt_string(sd.root, "Location", ""), created.metadata.location
    )
    var cols = sd.get(sd.root, "Columns")
    assert_equal(sd.size(cols), 3)
    var c1 = sd.at(cols, 1)
    assert_equal(sd.opt_string(c1, "Name", ""), "region")
    assert_equal(sd.opt_string(c1, "Type", ""), "string")
    assert_equal(sd.opt_string(c1, "Comment", ""), "where")
    var p1 = sd.string_map(c1, "Parameters")
    assert_equal(p1["iceberg.field.id"], "2")
    assert_equal(p1["iceberg.field.optional"], "false")
    assert_equal(p1["iceberg.field.current"], "true")
    assert_equal(
        sd.string_map(sd.at(cols, 2), "Parameters")["iceberg.field.optional"],
        "true",
    )

    var b1 = List[RecordBatch]()
    b1.append(make_batch(schema, 0, 6))
    var a1 = cat.append(ns, "orders", b1)
    var b2 = List[RecordBatch]()
    b2.append(make_batch(schema, 6, 4))
    var a2 = cat.append(ns, "orders", b2)
    assert_true("/metadata/00002-" in a2.metadata_location)
    var g2 = cat.get_glue_table(ns, "orders")
    assert_equal(g2.metadata_location(), a2.metadata_location)
    assert_equal(
        g2.parameters["previous_metadata_location"], a1.metadata_location
    )
    assert_true(g2.version_id != g.version_id)
    var loaded = cat.load_table(ns, "orders")
    assert_equal(len(loaded.metadata.snapshots), 2)
    assert_equal(loaded.scan().to_table().num_rows(), 10)
    assert_equal(cat.list_tables(ns)[0], "orders")

    var after_delete = cat.delete_where(ns, "orders", '["=","region","eu"]')
    assert_equal(after_delete.scan().to_table().num_rows(), 6)

    # Rename = create under the new name pointing at the same metadata, then
    # delete the old one.
    cat.create_namespace(ns + "_b")
    var renamed = cat.rename_table(ns, "orders", ns + "_b", "orders_v2")
    assert_equal(renamed.metadata_location, after_delete.metadata_location)
    assert_false(cat.table_exists(ns, "orders"))
    var g3 = cat.get_glue_table(ns + "_b", "orders_v2")
    assert_equal(g3.metadata_location(), after_delete.metadata_location)
    assert_equal(g3.description, "orders")
    assert_equal(renamed.scan().to_table().num_rows(), 6)
    with assert_raises(contains="does not exist"):
        _ = cat.rename_table(ns, "orders", ns, "again")

    cat.drop_table(ns + "_b", "orders_v2")
    assert_false(cat.table_exists(ns + "_b", "orders_v2"))
    with assert_raises(contains="does not exist"):
        cat.drop_table(ns + "_b", "orders_v2")


def test_glue_schema_update_updates_columns() raises:
    if _glue_uri() == "":
        print("SKIP test_glue_schema_update_updates_columns: no mock")
        return
    var cat = _glue()
    var ns = unique("evo_")
    cat.create_namespace(ns)
    _ = cat.create_table(ns, "t", Schema.parse(SCHEMA))
    var u = UpdateSchema()
    u.add_column("note", "string", "added later")
    u.rename_column("amount", "total")
    var after = cat.update_schema(ns, "t", u)
    assert_equal(len(after.metadata.schemas), 2)
    var g = cat.get_glue_table(ns, "t")
    var sd = parse_json(g.storage_descriptor)
    var cols = sd.get(sd.root, "Columns")
    # id, region, total, note from the current schema; `amount` only in the
    # old one, so it follows as not current.
    assert_equal(sd.size(cols), 5)
    assert_equal(sd.opt_string(sd.at(cols, 2), "Name", ""), "total")
    assert_equal(sd.opt_string(sd.at(cols, 3), "Name", ""), "note")
    var old = sd.at(cols, 4)
    assert_equal(sd.opt_string(old, "Name", ""), "amount")
    assert_equal(
        sd.string_map(old, "Parameters")["iceberg.field.current"], "false"
    )
    # The same columns the module builds from the metadata directly.
    assert_equal(
        sd.dump(cols), parse_json(glue_columns_json(after.metadata)).dump_root()
    )


def test_glue_spec_update() raises:
    if _glue_uri() == "":
        print("SKIP test_glue_spec_update: no ICEBERG_TEST_GLUE")
        return
    var cat = _glue()
    var ns = unique("spec_")
    cat.create_namespace(ns)
    var schema = Schema.parse(SCHEMA)
    _ = cat.create_table(ns, "t", schema)
    var u = UpdateSpec()
    u.add_field("region")
    var after = cat.update_spec(ns, "t", u)
    assert_equal(len(after.metadata.partition_specs), 2)
    var back = cat.load_table(ns, "t")
    assert_equal(back.metadata.default_spec_id, after.metadata.default_spec_id)
    assert_equal(
        cat.get_glue_table(ns, "t").metadata_location(),
        after.metadata_location,
    )
    var b = List[RecordBatch]()
    b.append(make_batch(schema, 0, 6))
    assert_equal(cat.append(ns, "t", b).scan().to_table().num_rows(), 6)


def test_glue_refuses_non_iceberg_table() raises:
    if _glue_uri() == "":
        print("SKIP test_glue_refuses_non_iceberg_table: no ICEBERG_TEST_GLUE")
        return
    var cat = _glue()
    var ns = unique("hive_")
    cat.create_namespace(ns)
    _ = cat.call(
        "CreateTable",
        '{"DatabaseName":"'
        + ns
        + '","TableInput":{"Name":"plain","TableType":"EXTERNAL_TABLE",'
        + '"Parameters":{"classification":"parquet"}}}',
    )
    _ = cat.call(
        "CreateTable",
        '{"DatabaseName":"'
        + ns
        + '","TableInput":{"Name":"hive","TableType":"EXTERNAL_TABLE",'
        + '"Parameters":{"table_type":"HIVE"}}}',
    )
    with assert_raises(contains="not an Iceberg table"):
        _ = cat.load_table(ns, "plain")
    with assert_raises(contains="not an Iceberg table"):
        _ = cat.load_table(ns, "hive")
    with assert_raises(contains="not an Iceberg table"):
        _ = cat.rename_table(ns, "hive", ns, "hive2")
    with assert_raises(contains="not an Iceberg table"):
        cat.drop_table(ns, "plain")
    with assert_raises(contains="not an Iceberg table"):
        cat.drop_table(ns, "hive")
    assert_equal(cat.get_glue_table(ns, "plain").name, "plain")
    assert_equal(cat.get_glue_table(ns, "hive").name, "hive")
    # An Iceberg table that can't be loaded can still be dropped.
    _ = cat.call(
        "CreateTable",
        '{"DatabaseName":"'
        + ns
        + '","TableInput":{"Name":"broken","TableType":"EXTERNAL_TABLE",'
        + '"Parameters":{"table_type":"ICEBERG","metadata_location":'
        + '"/no/such/00000-x.metadata.json"}}}',
    )
    assert_false(cat.table_exists(ns, "broken"))
    cat.drop_table(ns, "broken")
    with assert_raises(contains="does not exist"):
        _ = cat.get_glue_table(ns, "broken")
    var created = cat.create_table(ns, "ice", Schema.parse(SCHEMA))
    # `table_type` is compared case-insensitively, as PyIceberg and Java do.
    _ = cat.call(
        "CreateTable",
        '{"DatabaseName":"'
        + ns
        + '","TableInput":{"Name":"lower","TableType":"EXTERNAL_TABLE",'
        + '"Parameters":{"table_type":"iceberg","metadata_location":"'
        + created.metadata_location
        + '"}}}',
    )
    assert_equal(
        cat.load_table(ns, "lower").metadata.table_uuid,
        created.metadata.table_uuid,
    )
    var tables = cat.list_tables(ns)
    assert_equal(len(tables), 2)
    assert_equal(tables[0], "ice")
    assert_equal(tables[1], "lower")
    with assert_raises(contains="not empty"):
        cat.drop_namespace(ns)


def test_glue_stale_version_is_refused() raises:
    """The optimistic lock itself: a swap planned against a `VersionId` that
    another commit has since moved past must not land."""
    if _glue_uri() == "":
        print("SKIP test_glue_stale_version_is_refused: no ICEBERG_TEST_GLUE")
        return
    var cat = _glue()
    var ns = unique("lock_")
    cat.create_namespace(ns)
    var schema = Schema.parse(SCHEMA)
    var created = cat.create_table(ns, "t", schema)
    var stale = cat.get_glue_table(ns, "t")
    var b = List[RecordBatch]()
    b.append(make_batch(schema, 0, 3))
    var moved = cat.append(ns, "t", b)
    assert_false(
        cat.swap_metadata_location(
            ns, "t", stale, created.metadata, created.metadata_location
        )
    )
    assert_equal(
        cat.get_glue_table(ns, "t").metadata_location(),
        moved.metadata_location,
    )
    var fresh = cat.get_glue_table(ns, "t")
    assert_true(
        cat.swap_metadata_location(
            ns, "t", fresh, moved.metadata, moved.metadata_location
        )
    )


def test_glue_conflict_is_retried() raises:
    """`conflict_once`: another writer moves the version just before our first
    `UpdateTable`. The commit reloads, re-plans and lands exactly once."""
    if _glue_uri() == "":
        print("SKIP test_glue_conflict_is_retried: no ICEBERG_TEST_GLUE")
        return
    var cat = _glue()
    var ns = unique("cf_")
    cat.create_namespace(ns)
    var schema = Schema.parse(SCHEMA)
    _ = cat.create_table(ns, "conflict_once_t", schema)
    var before = cat.get_glue_table(ns, "conflict_once_t")
    assert_equal(before.version_id, "1")
    var b = List[RecordBatch]()
    b.append(make_batch(schema, 0, 6))
    var after = cat.append(ns, "conflict_once_t", b)
    assert_equal(len(after.metadata.snapshots), 1)
    var g = cat.get_glue_table(ns, "conflict_once_t")
    # 1 -> 2 by the rigged writer, 2 -> 3 by our retry.
    assert_equal(g.version_id, "3")
    assert_equal(g.metadata_location(), after.metadata_location)
    var back = cat.load_table(ns, "conflict_once_t")
    assert_equal(back.scan().to_table().num_rows(), 6)
    # The refused attempt's metadata file was taken back out: only the
    # created and the committed versions are left.
    var names = back.io.list_names(back.metadata.location + "/metadata")
    var metas = 0
    for k in range(len(names)):
        if names[k].endswith(".metadata.json"):
            metas += 1
    assert_equal(metas, 2)


def test_glue_applied_then_500_is_unknown_state() raises:
    """`unknown_state`: Glue applies the update and then answers 500. The
    client cannot know, so it says so — and keeps the metadata file, which
    the table now points at."""
    if _glue_uri() == "":
        print("SKIP test_glue_applied_then_500_is_unknown_state: no mock")
        return
    var cat = _glue()
    var ns = unique("us_")
    cat.create_namespace(ns)
    var schema = Schema.parse(SCHEMA)
    var created = cat.create_table(ns, "unknown_state_t", schema)
    var b = List[RecordBatch]()
    b.append(make_batch(schema, 0, 6))
    with assert_raises(contains="CommitStateUnknown"):
        _ = cat.append(ns, "unknown_state_t", b)
    var g = cat.get_glue_table(ns, "unknown_state_t")
    assert_true(g.metadata_location() != created.metadata_location)
    assert_true(cat.io.exists(g.metadata_location()))
    var back = cat.load_table(ns, "unknown_state_t")
    assert_equal(back.scan().to_table().num_rows(), 6)


def test_glue_bad_signature_is_refused() raises:
    if _glue_uri() == "":
        print("SKIP test_glue_bad_signature_is_refused: no ICEBERG_TEST_GLUE")
        return
    var cat = GlueCatalog.from_properties("glue", _glue_props("wrong"))
    with assert_raises(contains="InvalidSignatureException"):
        _ = cat.list_namespaces()


def test_glue_catalog_id_is_sent() raises:
    """`glue.id` travels as `CatalogId`: the mock keeps one catalog per id,
    and an absent id is its own account's."""
    if _glue_uri() == "":
        print("SKIP test_glue_catalog_id_is_sent: no ICEBERG_TEST_GLUE")
        return
    var plain = _glue()
    var ns = unique("cid_")
    plain.create_namespace(ns)
    var props = _glue_props()
    props["glue.id"] = "123456789012"
    assert_true(GlueCatalog.from_properties("glue", props).namespace_exists(ns))
    props["glue.id"] = "210987654321"
    var other = GlueCatalog.from_properties("glue", props)
    assert_false(other.namespace_exists(ns))
    other.create_namespace(ns + "_other")
    assert_false(plain.namespace_exists(ns + "_other"))


def main() raises:
    TestSuite.discover_tests[__functions_in_module()]().run()
