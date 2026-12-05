#!/usr/bin/env python3
"""Glue parity: PyIceberg's `GlueCatalog` and ours on the same tables, in turn.

Both clients talk to one Glue — `tests/glue_server.py`, a mock of Glue's JSON
1.1 API that verifies every SigV4 signature (boto3's as well as ours) and
enforces `VersionId` on `UpdateTable`. PyIceberg reaches it through boto3 with
`glue.endpoint`; no request goes to AWS and no real credential is used.

1. We write (`glue-catalog-tool write`): database `db` with properties, table
   `db.rt` with two appends, a scratch table dropped, a rename to
   `db.rt_renamed`, and an empty `db.types` holding every type Glue maps.
   PyIceberg lists, loads and reads it all back cell-exact, and the Glue
   table itself must look as PyIceberg would have made it.
2. PyIceberg commits to our table, we read and commit on top, PyIceberg reads
   again: three commits by two implementations through one `VersionId` chain,
   each `previous_metadata_location` naming the commit before it.
3. PyIceberg creates `db.py` and appends; we read it cell-exact and append;
   PyIceberg reads our rows.
4. The same schema created by both: `StorageDescriptor.Columns` identical.
5. A stale PyIceberg handle cannot commit over ours.

Before all that (step 0), PyIceberg's own SigV4 REST client — the way it
talks to Glue's Iceberg endpoint — is run against `tests/rest_server.py`, so
the signature verifier our REST client is tested with in
`tests/glue_test.mojo` is shown to accept botocore's signatures too.

Usage: verify_glue_catalog.py <glue-endpoint> <warehouse> <glue-catalog-tool>
"""
import csv
import io
import os
import subprocess
import sys

KEY = "AKIDICEBERGTEST"
SECRET = "iceberg-test-secret"


def check(cond, msg):
    if not cond:
        raise SystemExit(f"FAIL: {msg}")
    print(f"  ok: {msg}")


def region_of(i):
    return ["eu", "us", "apac", "latam", "emea"][i % 5]


def expected(start, n):
    return [(i, region_of(i), float(i) * 1.5) for i in range(start, start + n)]


def rows_of(table):
    return sorted((r["id"], r["region"], r["amount"])
                  for r in table.scan().to_arrow().to_pylist())


class Ours:
    def __init__(self, tool, endpoint, warehouse):
        self.base = [tool, endpoint, warehouse]

    def run(self, *args):
        out = subprocess.run(self.base + list(args), check=True,
                             capture_output=True, text=True).stdout
        return out

    def facts(self, *args):
        out = {}
        for line in self.run(*args).splitlines():
            k, _, v = line.partition(" ")
            out[k] = v
        return out

    def read(self, db, table):
        text = self.run("read", db, table)
        head, _, body = text.partition("\n" + "id,")
        facts = dict(line.partition(" ")[::2] for line in head.splitlines())
        reader = csv.DictReader(io.StringIO("id," + body))
        rows = sorted((int(r["id"]), r["region"], float(r["amount"]))
                      for r in reader)
        return facts, rows


def glue_client(endpoint):
    import boto3
    return boto3.client("glue", endpoint_url=endpoint, region_name="us-east-1",
                        aws_access_key_id=KEY, aws_secret_access_key=SECRET)


def pyiceberg_catalog(endpoint, warehouse):
    from pyiceberg.catalog.glue import GlueCatalog
    return GlueCatalog("glue", **{
        "glue.endpoint": endpoint,
        "glue.region": "us-east-1",
        "glue.access-key-id": KEY,
        "glue.secret-access-key": SECRET,
        "warehouse": "file://" + warehouse,
    })


def arrow_rows(start, n):
    import pyarrow as pa
    return pa.Table.from_pylist(
        [{"id": i, "region": r, "amount": a} for i, r, a in expected(start, n)],
        schema=pa.schema([pa.field("id", pa.int64(), nullable=False),
                          pa.field("region", pa.string(), nullable=False),
                          pa.field("amount", pa.float64())]))


def main():
    endpoint, warehouse, tool = sys.argv[1:4]
    ours = Ours(tool, endpoint, warehouse)
    glue = glue_client(endpoint)
    cat = pyiceberg_catalog(endpoint, warehouse)

    rest = os.environ.get("ICEBERG_VERIFY_REST", "")
    if rest:
        print("== 0: PyIceberg's SigV4 REST client against the same verifier")
        from pyiceberg.catalog.rest import RestCatalog
        rc = RestCatalog("rest", **{
            "uri": rest,
            "rest.sigv4-enabled": "true",
            "rest.signing-name": "glue",
            "rest.signing-region": "us-east-1",
            "client.access-key-id": KEY,
            "client.secret-access-key": SECRET,
            "client.region": "us-east-1",
            "warehouse": "123456789012",
        })
        check(("db",) in rc.list_namespaces(),
              "a signed GET /v1/config?warehouse=… and listNamespaces pass")
        check(rc.table_exists("db.unpartitioned"), "a signed HEAD passes")
        check(not rc.table_exists("db.no such table"),
              "a signed HEAD of a percent-encoded path passes (404, not 401)")
        t = rc.load_table("db.unpartitioned")
        check(t.metadata.format_version >= 1, "a signed loadTable passes")

    print("== 1: PyIceberg reads what we write")
    wrote = ours.facts("write")
    check(wrote.get("OK") == "", "our writer finished")
    check(("db",) in cat.list_namespaces(), "PyIceberg lists database db")
    props = cat.load_namespace_properties("db")
    check(props.get("owner") == "marius"
          and props.get("Description") == "written by iceberg.mojo",
          "database properties round-trip")
    tables = cat.list_tables("db")
    check(("db", "rt_renamed") in tables, "PyIceberg lists the renamed table")
    check(("db", "rt") not in tables and ("db", "scratch") not in tables,
          "the old name and the dropped table are gone")
    t = cat.load_table("db.rt_renamed")
    check(t.metadata_location == wrote["METADATA_LOCATION_AFTER_APPEND2"],
          "the rename kept the metadata location")
    check(rows_of(t) == expected(0, 12), "12 rows, cell-exact")
    check(len(t.metadata.snapshots) == 2, "two snapshots")
    g = glue.get_table(DatabaseName="db", Name="rt_renamed")["Table"]
    p = g["Parameters"]
    check(p["table_type"] == "ICEBERG", "table_type = ICEBERG")
    check(p["previous_metadata_location"]
          == wrote["METADATA_LOCATION_AFTER_APPEND1"],
          "previous_metadata_location names the commit before")
    check(g["StorageDescriptor"]["Location"] == t.metadata.location,
          "StorageDescriptor.Location is the table location")
    check(t.metadata.location == warehouse + "/db.db/rt",
          "the Hive-style default location PyIceberg uses")

    print("== 2: one VersionId chain, two writers")
    v0 = g["VersionId"]
    t.append(arrow_rows(12, 3))
    g1 = glue.get_table(DatabaseName="db", Name="rt_renamed")["Table"]
    check(g1["VersionId"] != v0, "PyIceberg's UpdateTable moved the version")
    check(g1["Parameters"]["previous_metadata_location"]
          == wrote["METADATA_LOCATION_AFTER_APPEND2"],
          "PyIceberg chained previous_metadata_location from ours")
    facts, rows = ours.read("db", "rt_renamed")
    check(rows == expected(0, 15), "we read PyIceberg's commit: 15 rows")
    check(facts["SNAPSHOTS"] == "3", "three snapshots")
    appended = ours.facts("append", "db", "rt_renamed", "15", "3")
    g2 = glue.get_table(DatabaseName="db", Name="rt_renamed")["Table"]
    check(g2["VersionId"] != g1["VersionId"], "our UpdateTable moved it again")
    check(g2["Parameters"]["previous_metadata_location"]
          == g1["Parameters"]["metadata_location"],
          "we chained previous_metadata_location from PyIceberg's")
    check(g2["Parameters"]["metadata_location"]
          == appended["METADATA_LOCATION"], "Glue points at our new file")
    t = cat.load_table("db.rt_renamed")
    check(rows_of(t) == expected(0, 18), "PyIceberg reads our commit: 18 rows")
    check(len(t.metadata.snapshots) == 4, "four snapshots")
    check(len(t.metadata.metadata_log) == 4, "four earlier metadata files")

    print("== 3: we read what PyIceberg writes")
    py = cat.create_table("db.py", schema=arrow_rows(0, 1).schema)
    py.append(arrow_rows(100, 5))
    facts, rows = ours.read("db", "py")
    check(rows == expected(100, 5), "we read PyIceberg's table: 5 rows")
    ours.facts("append", "db", "py", "105", "2")
    check(rows_of(cat.load_table("db.py")) == expected(100, 7),
          "PyIceberg reads our append to its table: 7 rows")
    check(("db", "py") in cat.list_tables("db"), "listed")

    print("== 4: Glue columns, ours vs PyIceberg's")
    # PyIceberg's create_table assigns fresh field ids, so the ids are held
    # to each table's own schema and everything else must be equal.
    ours_t = cat.load_table("db.types")
    py_t = cat.create_table("db.types_py", schema=ours_t.schema())
    a = glue.get_table(DatabaseName="db", Name="types")["Table"]
    b = glue.get_table(DatabaseName="db", Name="types_py")["Table"]

    def without_id(cols):
        out = []
        for c in cols:
            c = dict(c, Parameters=dict(c["Parameters"]))
            c["Parameters"].pop("iceberg.field.id")
            out.append(c)
        return out

    def ids(cols):
        return [(c["Name"], int(c["Parameters"]["iceberg.field.id"]))
                for c in cols]

    ca, cb = a["StorageDescriptor"]["Columns"], b["StorageDescriptor"]["Columns"]
    for x, y in zip(without_id(ca), without_id(cb)):
        if x != y:
            print("    ours:      %s\n    PyIceberg: %s" % (x, y))
    check(len(ca) == len(cb) == 14 and without_id(ca) == without_id(cb),
          "14 columns: names, Glue types, comments, optional and current"
          " flags identical")
    check(ids(ca) == [(f.name, f.field_id) for f in ours_t.schema().fields],
          "our iceberg.field.id values are our schema's ids")
    check(ids(cb) == [(f.name, f.field_id) for f in py_t.schema().fields],
          "PyIceberg's are its own (it renumbers on create)")
    check(a["TableType"] == b["TableType"] == "EXTERNAL_TABLE",
          "both are EXTERNAL_TABLE")

    print("== 5: a stale PyIceberg handle cannot commit over ours")
    stale = cat.load_table("db.rt_renamed")
    ours.facts("append", "db", "rt_renamed", "18", "1")
    from pyiceberg.exceptions import CommitFailedException
    try:
        stale.append(arrow_rows(50, 1))
        check(False, "the stale append was refused")
    except CommitFailedException:
        check(True, "the stale append was refused")
    check(rows_of(cat.load_table("db.rt_renamed")) == expected(0, 19),
          "19 rows: ours landed, the stale one did not")


if __name__ == "__main__":
    main()
