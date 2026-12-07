#!/usr/bin/env python3
"""The v3 `variant` type against an engine this repository did not write.

Two directions, both through DuckDB 1.5.5 and its `iceberg` extension — the
one engine within reach, without a JVM, that reads *and* writes Iceberg
variant columns. PyIceberg 0.11.1 has no `VariantType`: it refuses the
metadata of any table with a variant column (`Unsupported field type:
'variant'`), so it can check neither direction, and this script records
that refusal so a PyIceberg that learns the type is noticed.

1. **Ours, read by DuckDB.** `tools/write_tables.mojo` wrote the `var`
   namespace from `var/rows.json`: a variant at the top level, inside a
   struct and as a list element, appended twice (`plain_v3`), then with two
   rows deleted by a deletion vector (`mor_v3`) and by a copy-on-write
   rewrite (`cow_v3`), with the top-level variant written shredded
   (`shred_v3`), with the variants in the struct and the list shredded
   (`nested_v3`), and from `var/infer_rows.json` with every variant
   shredded to the shape inferred from the data (`infer_v3`). DuckDB's
   `iceberg_scan` must read every cell as the JSON it was written from, null
   cells and variant nulls included. Each data file is also read with
   DuckDB's Parquet reader, and its schema must carry the `VARIANT`
   annotation on the group that holds the field id, with `metadata` and
   `value` having none, and `typed_value` columns exactly under the variants
   that were shredded. fastavro reads the manifests: value and null counts
   for each variant column; no bounds for an unshredded one, and for a
   shredded one per-path bounds that hold for every value in the file.

2. **DuckDB's, read by us.** DuckDB creates a v3 table with a variant column
   in the REST catalog mock (`tests/rest_server.py`), inserts the top-level
   values of `var/rows.json` in two commits — DuckDB *shreds* what it writes,
   so these are shredded files — and deletes one row, which it does with a
   deletion vector. The Mojo CLI (`--mojo-cli`) then reads the table through
   the same catalog and must agree with DuckDB's own read, with and without a
   filter on the other column. DuckDB 1.5.5 cannot write a variant that is
   not a top-level column ("ColumnWriter of type 'VARIANT' requires a
   transform, but is not a root column"), so this direction covers top-level
   variants only.

Usage:  verify_variant.py <warehouse-dir> --mojo-cli <iceberg-mojo>
"""
import json
import os
import subprocess
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "tools"))
from variant_bounds import bounds_hold, decode_bound  # noqa: E402


class Failure(Exception):
    pass


def check(cond, message):
    if not cond:
        raise Failure(message)


def same(a, b):
    """JSON equality with numbers compared by value: a variant double
    `1000.0` and the integer `1000` it was written from agree."""
    if isinstance(a, bool) or isinstance(b, bool):
        return a is b
    if isinstance(a, (int, float)) and isinstance(b, (int, float)):
        return a == b
    if isinstance(a, list) and isinstance(b, list):
        return len(a) == len(b) and all(same(x, y) for x, y in zip(a, b))
    if isinstance(a, dict) and isinstance(b, dict):
        return a.keys() == b.keys() and all(same(a[k], b[k]) for k in a)
    return a == b


def latest_metadata(table_dir):
    md = os.path.join(table_dir, "metadata")
    best = None
    for name in os.listdir(md):
        if not name.endswith(".metadata.json"):
            continue
        v = int(name.split("-")[0])
        if best is None or v > best[0]:
            best = (v, name)
    check(best is not None, "no metadata.json under %s" % md)
    return os.path.join(md, best[1])


def _cell(text, is_null):
    """A DuckDB `::JSON` cell as a Python value; None for a null cell."""
    if is_null:
        return None
    return json.loads(text)


def _live_data_files(meta_path):
    """Every live data file entry of the current snapshot, via fastavro."""
    import fastavro

    with open(meta_path) as fh:
        meta = json.load(fh)
    current = meta.get("current-snapshot-id")
    snap = next(s for s in meta["snapshots"] if s["snapshot-id"] == current)
    out = []
    with open(snap["manifest-list"].replace("file://", ""), "rb") as fh:
        manifests = list(fastavro.reader(fh))
    for m in manifests:
        if m.get("content", 0) != 0:
            continue
        with open(m["manifest_path"].replace("file://", ""), "rb") as fh:
            for e in fastavro.reader(fh):
                if e["status"] != 2 and e["data_file"].get("content", 0) == 0:
                    out.append(e["data_file"])
    return out


def _counts(df, key):
    return {kv["key"]: kv["value"] for kv in (df.get(key) or [])}


def pyiceberg_refuses(meta_path):
    try:
        from pyiceberg.table import StaticTable

        StaticTable.from_metadata(meta_path)
    except Exception as e:
        lines = [s.strip() for s in str(e).splitlines() if s.strip()]
        hits = [s for s in lines if "variant" in s.lower()]
        return (hits or lines or [type(e).__name__])[0]
    return None


# Which variant columns each table writes shredded, by Parquet path prefix,
# and the paths that must have a typed column.
SHREDDED = {
    "shred_v3": (("v.",), ["v.typed_value.a.typed_value"]),
    "nested_v3": (("s.inner.", "l.list.element."),
                  ["s.inner.typed_value",
                   "l.list.element.typed_value.x.typed_value"]),
    "infer_v3": (("v.", "s.inner.", "l.list.element."),
                 ["v.typed_value.b.typed_value",
                  "s.inner.typed_value.k.typed_value",
                  "l.list.element.typed_value.x.typed_value"]),
}


def _values_of(rows, ids, fid):
    """The JSON values variant field `fid` holds in rows `ids`."""
    out = []
    for i in ids:
        r = rows[i]
        if fid == 2:
            out.append(r["v"])
        elif fid == 4:
            out.append(None if r["s"] is None else r["s"]["inner"])
        else:
            out.extend(r["l"] or [])
    return out


def verify_ours(warehouse, con):
    """Direction 1: the `var` tables, read by DuckDB."""
    ns = os.path.join(warehouse, "var")
    sets = {}
    for f in ("rows.json", "infer_rows.json"):
        with open(os.path.join(ns, f)) as fh:
            sets[f] = {r["id"]: r for r in json.load(fh)}
    report = []
    for name, deleted, rows_file in (
            ("plain_v3", (), "rows.json"), ("mor_v3", (1, 6), "rows.json"),
            ("cow_v3", (1, 6), "rows.json"), ("shred_v3", (), "rows.json"),
            ("nested_v3", (), "rows.json"),
            ("infer_v3", (), "infer_rows.json")):
        rows = sets[rows_file]
        meta = latest_metadata(os.path.join(ns, name))
        want = {i: r for i, r in rows.items() if i not in deleted}

        cur = con.execute(
            "SELECT id, v::JSON, v IS NULL, s IS NULL, s.inner::JSON,"
            " s.inner IS NULL, s.n, l::JSON, l IS NULL FROM iceberg_scan(?)",
            [meta],
        )
        got = {}
        for r in cur.fetchall():
            got[r[0]] = r
        check(set(got) == set(want),
              "var.%s: DuckDB read ids %s, expected %s"
              % (name, sorted(got), sorted(want)))
        for i, w in want.items():
            g = got[i]
            check(same(_cell(g[1], g[2]), w["v"]),
                  "var.%s id %d: v %r, expected %r" % (name, i, g[1], w["v"]))
            if w["s"] is None:
                check(g[3], "var.%s id %d: s should be null" % (name, i))
            else:
                check(not g[3], "var.%s id %d: s is null" % (name, i))
                check(same(_cell(g[4], g[5]), w["s"]["inner"]),
                      "var.%s id %d: s.inner %r, expected %r"
                      % (name, i, g[4], w["s"]["inner"]))
                check(g[6] == w["s"]["n"],
                      "var.%s id %d: s.n %r" % (name, i, g[6]))
            # A list of variants as JSON: a null element and a variant null
            # both print as `null`, which is also what was written.
            check(same(_cell(g[7], g[8]), w["l"]),
                  "var.%s id %d: l %r, expected %r" % (name, i, g[7], w["l"]))

        # The data files themselves, through DuckDB's Parquet reader and
        # pyarrow's view of the schema.
        import pyarrow.parquet as pq

        files = _live_data_files(meta)
        check(len(files) > 0, "var.%s: no data files" % name)
        prefixes, must = SHREDDED.get(name, ((), []))
        file_ids = {}
        for df in files:
            path = df["file_path"].replace("file://", "")
            text = str(pq.ParquetFile(path).schema)
            check("optional group field_id=2 v (Variant(1))" in text,
                  "var.%s: %s has no VARIANT group with id 2:\n%s"
                  % (name, path, text))
            check("required binary field_id=-1 metadata" in text,
                  "var.%s: metadata must be required binary with no id" % name)
            tv = [c.path for c in pq.ParquetFile(path).schema
                  if "typed_value" in c.path]
            check(all(p.startswith(prefixes) for p in tv),
                  "var.%s: typed_value columns %s outside %s"
                  % (name, tv, prefixes))
            for m in must:
                check(any(p.startswith(m) for p in tv),
                      "var.%s: no %s among %s" % (name, m, tv))
            if name == "shred_v3":
                v = pq.read_table(path, columns=["id", "v"])
                typed = v.column("v").combine_chunks().field("typed_value")
                a = typed.field("a").field("typed_value")
                ids = v.column("id").to_pylist()
                got_a = {ids[r]: a[r].as_py() for r in range(len(ids))
                         if a[r].is_valid}
                want_a = {i: rows[i]["v"]["a"] for i in ids
                          if isinstance(rows[i]["v"], dict)
                          and isinstance(rows[i]["v"].get("a"), int)}
                check(got_a == want_a,
                      "var.%s: v.typed_value.a holds %s, expected %s"
                      % (name, got_a, want_a))
            ids = []
            for i, vj, vnull in con.execute(
                "SELECT id, v::JSON, v IS NULL FROM read_parquet(?)", [path]
            ).fetchall():
                ids.append(i)
                check(same(_cell(vj, vnull), rows[i]["v"]),
                      "var.%s parquet id %d: %r" % (name, i, vj))
            file_ids[df["file_path"]] = ids

        # Metrics: counts for each variant column; bounds only for a
        # shredded one, and then they hold for every value of the file.
        values = nulls = 0
        bounded = []
        for df in files:
            vc = _counts(df, "value_counts")
            nc = _counts(df, "null_value_counts")
            for fid in (2, 4, 7):
                check(fid in vc and fid in nc,
                      "var.%s: no counts for variant field %d" % (name, fid))
            values += vc[2]
            nulls += nc[2]
            lowers = _counts(df, "lower_bounds")
            uppers = _counts(df, "upper_bounds")
            for fid in (2, 4, 7):
                if name not in SHREDDED:
                    check(fid not in lowers and fid not in uppers,
                          "var.%s: bounds for unshredded field %d" % (name, fid))
                    continue
                if fid not in lowers:
                    continue
                lo, lo_sorted = decode_bound(lowers[fid])
                hi, _ = decode_bound(uppers[fid])
                check(lo_sorted and set(hi) <= set(lo),
                      "var.%s: bound metadata of field %d" % (name, fid))
                bad = bounds_hold(lo, hi, _values_of(
                    rows, file_ids[df["file_path"]], fid))
                check(not bad, "var.%s field %d: %s" % (name, fid, bad[:3]))
                bounded.append((fid, sorted(lo)))
        if name in ("shred_v3", "nested_v3", "infer_v3"):
            check(bounded, "var.%s: no variant bounds at all" % name)
        live = len(want)
        if name == "mor_v3":
            live = len(rows)  # a deletion vector leaves the files as they are
        check(values == live,
              "var.%s: value_count of v is %d, expected %d" % (name, values, live))
        want_nulls = sum(
            1 for i, r in rows.items()
            if r["v"] is None and (name == "mor_v3" or i not in deleted))
        check(nulls == want_nulls,
              "var.%s: null_value_count of v is %d, expected %d"
              % (name, nulls, want_nulls))

        refusal = pyiceberg_refuses(meta)
        report.append({"name": "var." + name, "rows": len(want),
                       "data_files": len(files),
                       "bounded_paths": bounded,
                       "pyiceberg_0_11_1": refusal or "read it"})
        print("ok   var.%s (DuckDB iceberg_scan and read_parquet; bounds %s; "
              "PyIceberg: %s)" % (name, bounded or "none", refusal or "read it"))
    return report


def _start_rest_mock(warehouse):
    env = dict(os.environ)
    env["ICEBERG_TEST_REST_WAREHOUSE"] = warehouse
    env.setdefault("ICEBERG_TEST_REST_TOKEN", "test-token")
    proc = subprocess.Popen(
        [sys.executable, os.path.join(ROOT, "tests", "rest_server.py"),
         os.path.join(ROOT, "tests", "fixtures")],
        stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, env=env, text=True,
    )
    url = proc.stdout.readline().strip()
    check(url.startswith("http"), "the REST mock did not start")
    return proc, url, env["ICEBERG_TEST_REST_TOKEN"]


def verify_theirs(warehouse, mojo_cli):
    """Direction 2: a table DuckDB wrote (shredded), read by the Mojo CLI."""
    import duckdb
    import pyarrow.parquet as pq

    with open(os.path.join(warehouse, "var", "rows.json")) as fh:
        rows = json.load(fh)
    rest_wh = os.path.join(warehouse, "duckdb-rest")
    os.makedirs(rest_wh, exist_ok=True)
    proc, url, token = _start_rest_mock(rest_wh)
    try:
        con = duckdb.connect()
        con.execute("LOAD iceberg")
        con.execute("CREATE SECRET rest (TYPE iceberg, TOKEN '%s')" % token)
        con.execute(
            "ATTACH 'ws' AS cat (TYPE iceberg, ENDPOINT '%s', SECRET rest)" % url)
        con.execute("CREATE TABLE cat.wr.duck_var (id BIGINT, v VARIANT)"
                    " WITH ('format-version'='3')")
        for half in (rows[:5], rows[5:]):
            values = ", ".join(
                "(%d, %s)" % (r["id"], "NULL" if r["v"] is None else
                              "%s::JSON::VARIANT" % _sql_string(json.dumps(r["v"])))
                for r in half)
            con.execute("INSERT INTO cat.wr.duck_var VALUES " + values)
        con.execute("DELETE FROM cat.wr.duck_var WHERE id = 3")
        theirs = {
            i: _cell(vj, vnull) for i, vj, vnull in con.execute(
                "SELECT id, v::JSON, v IS NULL FROM cat.wr.duck_var").fetchall()
        }
        check(len(theirs) == len(rows) - 1, "DuckDB reads %d rows" % len(theirs))

        table_dir = os.path.join(rest_wh, "wr", "duck_var")
        meta = latest_metadata(table_dir)
        shredded = 0
        files = _live_data_files(meta)
        for df in files:
            path = df["file_path"].replace("file://", "")
            if "typed_value" in str(pq.ParquetFile(path).schema):
                shredded += 1
        check(any(df.get("content", 0) == 0 for df in files), "no data files")
        with open(meta) as fh:
            doc = json.load(fh)
        check(doc["format-version"] == 3, "DuckDB's table is not v3")

        base = [mojo_cli, "cat", "--rest", url, "--table", "wr.duck_var",
                "--token", token, "--format", "json"]
        ours = _mojo_rows(base)
        check(set(ours) == set(theirs),
              "duck_var: we read ids %s, DuckDB %s" % (sorted(ours), sorted(theirs)))
        for i in theirs:
            check(same(ours[i], theirs[i]),
                  "duck_var id %d: we read %r, DuckDB %r" % (i, ours[i], theirs[i]))
        one = _mojo_rows(base + ["--filter", '["=","id",5]'])
        check(list(one) == [5] and same(one[5], theirs[5]),
              "duck_var filtered on id: %r" % one)
        print("ok   DuckDB-written wr.duck_var (%d data files, %d shredded, "
              "one row deleted by DuckDB) read here as DuckDB reads it"
              % (len(files), shredded))
        return {"name": "duckdb.duck_var", "rows": len(theirs),
                "data_files": len(files), "shredded_files": shredded}
    finally:
        proc.terminate()
        proc.wait()


def _sql_string(s):
    return "'" + s.replace("'", "''") + "'"


def _mojo_rows(cmd):
    out = subprocess.run(cmd, check=True, capture_output=True, text=True).stdout
    return {r["id"]: r["v"] for r in json.loads(out)}


def main():
    warehouse = os.path.abspath(sys.argv[1])
    check("--mojo-cli" in sys.argv, "--mojo-cli <iceberg-mojo> is required")
    mojo_cli = os.path.abspath(sys.argv[sys.argv.index("--mojo-cli") + 1])
    import duckdb

    con = duckdb.connect()
    con.execute("INSTALL iceberg")
    con.execute("LOAD iceberg")
    report = []
    failures = []
    for step in (lambda: report.extend(verify_ours(warehouse, con)),
                 lambda: report.append(verify_theirs(warehouse, mojo_cli))):
        try:
            step()
        except Failure as e:
            failures.append(str(e))
            print("FAIL %s" % e)
        except Exception as e:
            failures.append("%s: %s" % (type(e).__name__, e))
            print("FAIL %s: %s" % (type(e).__name__, e))
    with open(os.path.join(warehouse, "verify_variant_report.json"), "w") as fh:
        json.dump({"tables": report, "failures": failures}, fh, indent=1)
    print("\nvariant: %d tables verified, %d failures"
          % (len(report), len(failures)))
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
