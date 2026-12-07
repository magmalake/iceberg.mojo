#!/usr/bin/env python3
"""Theta statistics and the v3 variant type against Spark and Java Iceberg.

    spark_oracle.py --work <dir> --ours <warehouse> --theta-tool <bin>
                    --mojo-cli <bin> --jars <iceberg-spark-runtime.jar>
                    [--fixtures <dir>]

`$SPARK_HOME` is a Spark binary distribution; its own PySpark and py4j are
put on the path, so the venv needs nothing but pyarrow. Everything goes
through a Hadoop catalog (`h`) on local disk, under `<work>/spark-wh`. Our
tables are loaded by their metadata file (Java's `HadoopTables` reads a path
that names a `*.metadata.json` as a static table), which is the only way into
them: our filesystem layout names metadata `<V>-<uuid>.metadata.json`, which
a Hadoop catalog does not look for. Java and DataSketches classes are reached
over py4j; DataSketches is the copy Iceberg ships (shaded) in its runtime jar.

Five checks. Each one prints what it compared:

1. **Our statistics, read by Java.** `theta-tool table` wrote `db.typed`
   (thirteen column types, 20,000 rows, one column in estimation mode) and
   committed its statistics. Java must list the file for the current
   snapshot, with the file's real size, and read every blob with its Puffin
   reader. DataSketches must decode each blob to the estimate in its `ndv`
   property. In exact mode that estimate must be Spark's own count of the
   distinct non-empty values. With the cost-based optimizer on, Spark's
   optimizer must plan with each `ndv` as the column's distinctCount. Then
   Spark copies the rows into a table of the same schema and runs
   `CALL system.compute_table_stats`. Its sketches must hold the same hashes
   as ours: all of them in exact mode, and all those below the smaller theta
   in estimation mode. That proves each type is hashed from the same bytes.
   The one exception is uuid: Spark hashes the uuid's text, and the check
   asserts exactly that.
2. **Spark's statistics, read by us.** `theta-tool ndv` runs on that Spark
   table. `column_ndv` must be Spark's `ndv`, and our decoder must report
   Java's estimate, retained count and theta for every column.
   `theta-tool read` must re-serialize each of Spark's sketches unchanged,
   except for the unused `p` field (see `masked`).
3. **Our variants, read by Spark.** `tools/write_tables.mojo` wrote the
   `var` tables: plain, with a deletion vector, copy-on-write, with `v`
   shredded, with the variants in the struct and the list shredded
   (`nested_v3`), and with every variant shredded to the shape inferred
   from the data (`infer_v3`). Spark must read every cell as the JSON it
   was written from, for variants at the top level, in a struct and as
   list elements. `try_variant_get` must find `v.a`.
4. **Spark's variants, read by us.** Spark writes v3 tables with the same
   columns, once unshredded and once with `write.parquet.shred-variants`
   (rows it can infer a shape from), and deletes a row with a deletion
   vector. The Mojo CLI must read what Spark reads.
5. **Inferred shapes and per-path bounds, ours against Spark's.** Spark
   writes `infer_v3`'s rows with `write.parquet.shred-variants`, in the same
   two commits. File by file, the `typed_value` columns of the top-level
   `v` must be the same as ours, and the bounds the manifests hold for `v`
   are compared path by path (byte for byte where the paths are the same),
   and ours must hold for every value of the file. Then Java's
   `InclusiveMetricsEvaluator` runs `extract(v, path, type)` predicates on
   both tables' files: it must keep every file holding a matching row, and
   prune no more than on Spark's table. Iceberg 1.12 cannot evaluate them
   on any table yet (it reads the bounds as big-endian buffers and refuses
   them), so for now that step prints a note.

With `--fixtures <dir>`, the script also writes the two small Spark tables
that tests/iceberg_test.mojo reads (see `make_fixtures`).
"""
import glob
import json
import os
import re
import shutil
import subprocess
import sys

_home = os.environ["SPARK_HOME"]
sys.path[:0] = [os.path.join(_home, "python")] + glob.glob(
    os.path.join(_home, "python", "lib", "py4j-*-src.zip"))

from pyspark.sql import SparkSession  # noqa: E402

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from variant_bounds import bounds_hold, decode_bound  # noqa: E402

FAILURES = []
TYPED_COLUMNS = ["id", "n", "s", "d", "x", "f", "dec", "b", "ts", "bin", "u",
                 "tz", "fx"]


def check(cond, what):
    if cond:
        print("ok   " + what)
    else:
        print("FAIL " + what)
        FAILURES.append(what)
    return cond


def arg(name, default=None):
    if name in sys.argv:
        return sys.argv[sys.argv.index(name) + 1]
    if default is None:
        raise SystemExit("%s is required" % name)
    return default


def run(*cmd):
    return subprocess.run([str(c) for c in cmd], check=True,
                          capture_output=True, text=True).stdout


def latest_metadata(table_dir):
    md = os.path.join(table_dir, "metadata")
    best = None
    for name in os.listdir(md):
        if not name.endswith(".metadata.json"):
            continue
        stem = name.split("-")[0].split(".")[0].lstrip("v")
        v = int(stem)
        if best is None or v > best[0]:
            best = (v, name)
    return os.path.join(md, best[1])


def same(a, b):
    """JSON equality with numbers compared by value."""
    if isinstance(a, bool) or isinstance(b, bool):
        return a is b
    if isinstance(a, (int, float)) and isinstance(b, (int, float)):
        return a == b
    if isinstance(a, list) and isinstance(b, list):
        return len(a) == len(b) and all(same(x, y) for x, y in zip(a, b))
    if isinstance(a, dict) and isinstance(b, dict):
        return a.keys() == b.keys() and all(same(a[k], b[k]) for k in a)
    return a == b


class Java:
    """The handful of Java classes the checks use, over py4j."""

    def __init__(self, spark):
        self.spark = spark
        self.jvm = spark._jvm
        j = self.jvm.org.apache.iceberg
        self.iceberg = j
        sk = j.shaded.org.apache.datasketches
        self.CompactSketch = sk.theta.CompactSketch
        self.UpdateSketch = sk.theta.UpdateSketch
        self.Memory = sk.memory.Memory
        self.conf = spark._jsc.hadoopConfiguration()

    def load(self, location):
        return self.iceberg.hadoop.HadoopTables(self.conf).load(location)

    def puffin_blobs(self, table, stats):
        """[(BlobMetadata, bytes)] of a statistics file, by Java's reader."""
        inp = table.io().newInputFile(stats.path())
        reader = (self.iceberg.puffin.Puffin.read(inp)
                  .withFileSize(stats.fileSizeInBytes())
                  .withFooterSize(stats.fileFooterSizeInBytes()).build())
        try:
            blobs = reader.fileMetadata().blobs()
            out = []
            it = reader.readAll(blobs).iterator()
            while it.hasNext():
                pair = it.next()
                out.append((pair.first(), bytes(
                    self.iceberg.util.ByteBuffers.toByteArray(pair.second()))))
            return out
        finally:
            reader.close()

    def sketch(self, raw):
        """A DataSketches compact sketch decoded from `raw`."""
        return self.CompactSketch.wrap(self.Memory.wrap(bytearray(raw)))

    def hashes(self, sk):
        out = set()
        it = sk.iterator()
        while it.next():
            out.add(it.get())
        return out


def masked(raw):
    """Sketch bytes without bytes 12-15 of a two- or three-long preamble:
    the update sketch's sampling probability p, which Java's compact
    serialization carries over (1.0f) and datasketches-cpp, and we, write as
    zero. Neither reads it back from a compact sketch."""
    if len(raw) >= 16 and raw[0] & 0x3F >= 2:
        return raw[:12] + raw[16:]
    return raw


def theta_blobs(java, table):
    """{field id: (properties, bytes, sketch)} of the current snapshot's
    statistics file, and that file's Java entry."""
    snap = table.currentSnapshot().snapshotId()
    files = [s for s in table.statisticsFiles() if s.snapshotId() == snap]
    if not check(len(files) == 1, "Java lists one statistics file for the "
                 "current snapshot %d (%d listed)" % (snap, len(files))):
        return {}, None
    stats = files[0]
    blobs = {}
    for meta, raw in java.puffin_blobs(table, stats):
        if meta.type() != "apache-datasketches-theta-v1":
            continue
        fields = list(meta.inputFields())
        check(len(fields) == 1, "blob has one input field (%s)" % fields)
        blobs[fields[0]] = (dict(meta.properties()), raw, java.sketch(raw),
                            meta)
    return blobs, stats


def theta_ours_to_spark(spark, java, ours_meta, work, theta_tool):
    """Check 1. Returns the Spark-written copy's table name."""
    print("\n== theta: our statistics file, read by Java Iceberg")
    t = java.load(ours_meta)
    schema = t.schema()
    blobs, stats = theta_blobs(java, t)
    if stats is None:
        return None
    path = stats.path().replace("file:", "", 1)
    while path.startswith("//"):
        path = path[1:]
    check(os.path.getsize(path) == stats.fileSizeInBytes(),
          "statistics file-size-in-bytes %d is the file's size"
          % stats.fileSizeInBytes())
    # Java's own view of the same metadata entry: what it parsed from our
    # metadata.json, blob by blob.
    entry = {b.fields()[0]: b for b in stats.blobMetadata()}
    df = spark.read.format("iceberg").load(ours_meta)
    df.createOrReplaceTempView("ours_typed")
    for name in TYPED_COLUMNS:
        fid = schema.findField(name).fieldId()
        if not check(fid in blobs, "ours %s: a theta blob for field %d"
                     % (name, fid)):
            continue
        props, raw, sk, meta = blobs[fid]
        ndv = int(props.get("ndv", "-1"))
        est = sk.getEstimate()
        check(ndv == int(est),
              "ours %s: DataSketches reads estimate %r, the blob's ndv is %d"
              % (name, est, ndv))
        check(fid in entry and dict(entry[fid].properties()).get("ndv")
              == str(ndv), "ours %s: the metadata's blob-metadata ndv agrees"
              % name)
        check(meta.snapshotId() == t.currentSnapshot().snapshotId(),
              "ours %s: blob snapshot-id is the current snapshot" % name)
        mine = os.path.join(work, "ours_%s.theta" % name)
        with open(mine, "wb") as fh:
            fh.write(raw)
        our_est = float(run(theta_tool, "read", mine).split()[0])
        check(our_est == est, "ours %s: our decoder agrees (%r)" % (name, our_est))
        if not sk.isEstimationMode():
            nonempty = ("length(%s) > 0" % name) if name in ("s", "bin") else "true"
            exact = spark.sql(
                "SELECT count(DISTINCT %s) FROM ours_typed WHERE %s"
                % (name, nonempty)).first()[0]
            check(ndv == exact, "ours %s: exact mode, ndv %d is Spark's "
                  "distinct non-empty count %d" % (name, ndv, exact))

    # Spark's planner: with the cost-based optimizer on, Iceberg's scan
    # reports each column's `ndv` from the statistics file as its
    # distinctCount.
    spark.conf.set("spark.sql.cbo.enabled", "true")
    try:
        plan = spark.read.format("iceberg").load(ours_meta)._jdf \
            .queryExecution().optimizedPlan()
        text = plan.stats().attributeStats().toString()
    finally:
        spark.conf.set("spark.sql.cbo.enabled", "false")
    planned = {m.group(1): int(m.group(2)) for m in re.finditer(
        r"(\w+)#\d+L? -> ColumnStat\(Some\((\d+)\)", text)}
    want = {name: int(blobs[schema.findField(name).fieldId()][0]["ndv"])
            for name in TYPED_COLUMNS
            if schema.findField(name).fieldId() in blobs}
    check(planned == want, "Spark's optimizer plans with our ndv for all %d "
          "columns%s" % (len(want), "" if planned == want else
                         ": %s vs %s" % (planned, want)))

    # Spark sketches the same rows in a table of the same schema.
    spark.sql("CREATE NAMESPACE IF NOT EXISTS h.oracle")
    spark.sql("DROP TABLE IF EXISTS h.oracle.typed_copy")
    ident = java.iceberg.catalog.TableIdentifier.parse("oracle.typed_copy")
    cat = java.iceberg.hadoop.HadoopCatalog(
        java.conf, os.path.join(work, "spark-wh"))
    props = java.jvm.java.util.HashMap()
    props.put("format-version", "2")
    cat.createTable(ident, schema, java.iceberg.PartitionSpec.unpartitioned(),
                    props)
    spark.sql("REFRESH TABLE h.oracle.typed_copy")
    spark.sql("INSERT INTO h.oracle.typed_copy SELECT %s FROM ours_typed"
              % ", ".join(TYPED_COLUMNS))
    out = spark.sql("CALL h.system.compute_table_stats(table => "
                    "'oracle.typed_copy')").collect()
    print("     Spark's compute_table_stats: %s" % out)
    theirs = java.load(os.path.join(work, "spark-wh", "oracle", "typed_copy"))
    tb, _ = theta_blobs(java, theirs)
    for name in TYPED_COLUMNS:
        fid = schema.findField(name).fieldId()
        if fid not in blobs or not check(fid in tb, "Spark %s: a theta blob"
                                         % name):
            continue
        a = blobs[fid][2]
        b = tb[fid][2]
        ha, hb = java.hashes(a), java.hashes(b)
        cut = min(a.getThetaLong(), b.getThetaLong())
        ha = {h for h in ha if h < cut}
        hb = {h for h in hb if h < cut}
        mode = "estimation" if (a.isEstimationMode() or b.isEstimationMode()) \
            else "exact"
        if name == "u":
            # Spark's ThetaSketchAgg takes the Iceberg type from the Spark
            # column type, and a uuid is a Spark string: it hashes the
            # 36-character text, not the 16 bytes the spec's single-value
            # serialization (and we) use. Check exactly that.
            text = java.UpdateSketch.builder().build()
            for r in spark.sql("SELECT DISTINCT u FROM ours_typed "
                               "WHERE u IS NOT NULL").collect():
                text.update(r[0])
            check(hb == java.hashes(text.compact()) and ha != hb,
                  "u: Spark sketches a uuid's text (%d hashes as DataSketches "
                  "gives for the strings), we its 16 bytes: the two do not "
                  "union (KNOWN DIFFERENCE, see the README)" % len(hb))
            continue
        check(ha == hb and len(ha) > 0,
              "%s (%s): Spark's sketch holds the same %d hashes as ours "
              "below theta (ours %d retained, est %r; Spark's %d, est %r)"
              % (name, mode, len(ha), a.getRetainedEntries(),
                 a.getEstimate(), b.getRetainedEntries(), b.getEstimate()))
        if mode == "exact":
            check(a.getEstimate() == b.getEstimate(),
                  "%s: the same exact estimate" % name)
            check(masked(blobs[fid][1]) == masked(tb[fid][1]),
                  "%s: our sketch bytes are Spark's (but for the p field)"
                  % name)
    return "typed_copy"


def theta_spark_to_ours(java, work, theta_tool):
    """Check 2."""
    print("\n== theta: Spark's statistics file, read by us")
    loc = os.path.join(work, "spark-wh", "oracle", "typed_copy")
    t = java.load(loc)
    blobs, _ = theta_blobs(java, t)
    ours = {}
    for line in run(theta_tool, "ndv", loc, *TYPED_COLUMNS).splitlines():
        name, ndv, est, n, theta = line.split()
        ours[name] = (int(ndv), float(est), int(n), int(theta))
    for name in TYPED_COLUMNS:
        fid = t.schema().findField(name).fieldId()
        if fid not in blobs:
            continue
        props, raw, sk, _ = blobs[fid]
        ndv, est, n, theta = ours[name]
        check(ndv == int(props["ndv"]),
              "Spark %s: column_ndv %d is Spark's ndv %s" % (name, ndv,
                                                             props["ndv"]))
        check((est, n, theta) == (sk.getEstimate(), sk.getRetainedEntries(),
                                  sk.getThetaLong()),
              "Spark %s: we decode estimate %r, %d retained, theta %d "
              "(Java: %r, %d, %d)" % (name, est, n, theta, sk.getEstimate(),
                                       sk.getRetainedEntries(),
                                       sk.getThetaLong()))
        src = os.path.join(work, "spark_%s.theta" % name)
        dst = os.path.join(work, "spark_%s.again" % name)
        with open(src, "wb") as fh:
            fh.write(raw)
        run(theta_tool, "read", src, dst)
        with open(dst, "rb") as fh:
            again = fh.read()
        check(masked(again) == masked(raw),
              "Spark %s: we re-serialize its %d bytes unchanged but for the "
              "p field (Java %s, ours %s)" % (name, len(raw), raw[12:16].hex(),
                                             again[12:16].hex()))


# ── variant ────────────────────────────────────────────────────────────────
def variant_rows_spark(spark, view):
    """{id: (v, s, l)} as Spark reads them, JSON-decoded."""
    out = {}
    for r in spark.sql(
        "SELECT id, to_json(v), s IS NULL, to_json(s.inner), s.n, to_json(l) "
        "FROM %s" % view
    ).collect():
        s = None if r[2] else {
            "inner": None if r[3] is None else json.loads(r[3]), "n": r[4]}
        out[r[0]] = (None if r[1] is None else json.loads(r[1]), s,
                     None if r[5] is None else json.loads(r[5]))
    return out


def compare_rows(label, got, want):
    if not check(set(got) == set(want), "%s: ids %s (want %s)"
                 % (label, sorted(got), sorted(want))):
        return
    bad = []
    for i, w in want.items():
        if not all(same(g, x) for g, x in zip(got[i], w)):
            bad.append((i, got[i], w))
    check(not bad, "%s: every cell of v, s.inner, s.n and l as written%s"
          % (label, "" if not bad else "; first mismatch %r" % (bad[0],)))


def want_rows(rows, deleted=()):
    return {r["id"]: (r["v"], r["s"], r["l"]) for r in rows
            if r["id"] not in deleted}


def variant_ours_to_spark(spark, ours_wh):
    """Check 3."""
    print("\n== variant: our tables, read by Spark")
    sets = {}
    for f in ("rows.json", "infer_rows.json"):
        with open(os.path.join(ours_wh, "var", f)) as fh:
            sets[f] = json.load(fh)
    for name, deleted, rows_file in (
            ("plain_v3", (), "rows.json"), ("mor_v3", (1, 6), "rows.json"),
            ("cow_v3", (1, 6), "rows.json"), ("shred_v3", (), "rows.json"),
            ("nested_v3", (), "rows.json"),
            ("infer_v3", (), "infer_rows.json")):
        rows = sets[rows_file]
        meta = latest_metadata(os.path.join(ours_wh, "var", name))
        df = spark.read.format("iceberg").load(meta)
        types = {f.name: f.dataType.simpleString() for f in df.schema.fields}
        check(types == {"id": "bigint", "v": "variant",
                        "s": "struct<inner:variant,n:int>",
                        "l": "array<variant>"},
              "var.%s: Spark's schema %s" % (name, types))
        df.createOrReplaceTempView("ours_var")
        compare_rows("var.%s read by Spark" % name,
                     variant_rows_spark(spark, "ours_var"),
                     want_rows(rows, deleted))
        got = {r[0]: r[1] for r in spark.sql(
            "SELECT id, try_variant_get(v, '$.a', 'bigint') FROM ours_var "
            "WHERE try_variant_get(v, '$.a', 'bigint') IS NOT NULL").collect()}
        want = {r["id"]: r["v"]["a"] for r in rows
                if isinstance(r["v"], dict) and isinstance(r["v"].get("a"), int)
                and r["id"] not in deleted}
        check(got == want, "var.%s: try_variant_get(v, '$.a') finds %s"
              % (name, got))


def _parquet_shredded(path):
    import pyarrow.parquet as pq
    return [c.path for c in pq.ParquetFile(path).schema if "typed_value" in c.path]


def _sql_str(s):
    return "NULL" if s is None else "'" + s.replace("\\", "\\\\").replace(
        "'", "\\'") + "'"


# What Spark's shredding infers from: Iceberg 1.12 shreds a top-level variant
# only when every value in the batch is of one family (here objects), and an
# object field only when its values are. `a` mixes integer widths (shredded
# as int64, the narrower rows left in the residual `value`), `m` mixes
# families (never shredded), and `c.d` is a double (`1.5e0`, where `1.5`
# would parse as a decimal). The `s` and `l` columns are rows.json's.
SHRED_V = [
    '{"a":1,"b":"x","c":{"d":1.5e0},"tags":["p","q"]}',
    '{"a":300,"b":"y","c":{"d":-2.25e0,"e":null},"tags":[]}',
    '{"a":70000,"b":"","c":{},"tags":["r"],"m":1}',
    '{"a":5000000000,"b":"z","m":"mixed"}',
    None,
    '{"a":null,"b":"w","c":{"d":0e0},"tags":[null,"s"]}',
    '{"b":"only b","tags":["t"],"m":[1,2]}',
    r'{"a":-1,"b":"\u00e9 \"q\"","c":{"d":1e300},"tags":["u","v","w"],'
    '"z":{"deep":[{"k":1}]}}',
    '{"a":2,"b":"a string longer than sixty-four bytes, so not a short '
    'string in the encoding","c":{"d":3.5e0}}',
    '{}',
]


def shred_rows(rows):
    out = []
    for r, vt in zip(rows, SHRED_V):
        out.append({"id": r["id"], "v_text": vt,
                    "v": None if vt is None else json.loads(vt),
                    "s": r["s"], "l": r["l"]})
    return out


def write_spark_variant(spark, table, rows, shred, delete=True):
    spark.sql("DROP TABLE IF EXISTS %s" % table)
    spark.sql(
        "CREATE TABLE %s (id bigint, v variant, s struct<inner: variant, "
        "n: int>, l array<variant>) USING iceberg TBLPROPERTIES ("
        "'format-version'='3', 'write.delete.mode'='merge-on-read',"
        " 'write.parquet.shred-variants'='%s')" % (table, str(shred).lower()))
    for half in (rows[:5], rows[5:]):
        vals = []
        for r in half:
            s = r["s"]
            sv = "CAST(NULL AS struct<inner: variant, n: int>)" if s is None else (
                "named_struct('inner', parse_json(%s), 'n', CAST(%s AS int))"
                % (_sql_str(None if s["inner"] is None else json.dumps(s["inner"])),
                   "NULL" if s["n"] is None else s["n"]))
            lv = ("CAST(NULL AS array<variant>)" if r["l"] is None else
                  "CAST(parse_json(%s) AS array<variant>)"
                  % _sql_str(json.dumps(r["l"])))
            vt = r.get("v_text")
            if vt is None and r["v"] is not None:
                vt = json.dumps(r["v"])
            vals.append("SELECT CAST(%d AS bigint), parse_json(%s), %s, %s" % (
                r["id"], _sql_str(vt), sv, lv))
        # One data file per commit, so that the delete below has rows to
        # keep (a file it empties is just dropped) and shredding infers its
        # shape from all five rows.
        spark.sql("INSERT INTO %s SELECT /*+ COALESCE(1) */ * FROM (%s)"
                  % (table, " UNION ALL ".join(vals)))
    if delete:
        spark.sql("DELETE FROM %s WHERE id = 3" % table)


def variant_spark_to_ours(spark, java, ours_wh, work, mojo_cli):
    """Check 4."""
    print("\n== variant: Spark's tables, read by us")
    with open(os.path.join(ours_wh, "var", "rows.json")) as fh:
        rows = json.load(fh)
    spark.sql("CREATE NAMESPACE IF NOT EXISTS h.sv")
    for name, shred in (("plain", False), ("shredded", True)):
        table = "h.sv." + name
        if shred:
            rows = shred_rows(rows)
        write_spark_variant(spark, table, rows, shred)
        loc = os.path.join(work, "spark-wh", "sv", name)
        theirs = variant_rows_spark(spark, table)
        compare_rows("Spark sv.%s read by Spark" % name, theirs,
                     want_rows(rows, (3,)))
        t = java.load(loc)
        files = []
        it = t.newScan().planFiles().iterator()
        dvs = 0
        while it.hasNext():
            task = it.next()
            files.append(task.file().location().replace("file:", "", 1))
            dvs += len(list(task.deletes()))
        shredded = [f for f in files if _parquet_shredded(f)]
        cols = sorted({p.split(".")[0] for f in shredded
                       for p in _parquet_shredded(f)})
        if shred:
            paths = sorted({p for f in shredded for p in _parquet_shredded(f)
                            if p.endswith("typed_value")})
            check(len(shredded) == len(files) and cols == ["v"],
                  "Spark sv.%s: %d of %d data files shredded, typed paths %s"
                  % (name, len(shredded), len(files), paths))
        else:
            check(not shredded, "Spark sv.%s: no data file shredded" % name)
        check(dvs > 0, "Spark sv.%s: the delete is a deletion vector "
              "(%d delete files on the scan tasks)" % (name, dvs))
        out = run(mojo_cli, "cat", loc, "--format", "json")
        ours = {}
        for r in json.loads(out):
            s = r["s"]
            ours[r["id"]] = (r["v"], s, r["l"])
        compare_rows("Spark sv.%s read by us" % name, ours,
                     {i: v for i, v in theirs.items()})


def _file_view(java, table_dir):
    """{frozenset of ids: (v's typed columns, decoded v bounds, raw bounds,
    location)} for each data file of a table, from Java's scan planning."""
    import pyarrow.parquet as pq

    t = java.load(table_dir)
    out = {}
    it = t.newScan().includeColumnStats().planFiles().iterator()
    while it.hasNext():
        f = it.next().file()
        path = f.location().replace("file:", "", 1)
        pf = pq.ParquetFile(path)
        ids = frozenset(pf.read(columns=["id"]).column("id").to_pylist())
        typed = set()
        for k in range(len(pf.schema)):
            c = pf.schema.column(k)
            if c.path.startswith("v.typed_value"):
                typed.add((c.path, c.physical_type, str(c.logical_type)))
        raw = {}
        for side, m in (("lower", f.lowerBounds()), ("upper", f.upperBounds())):
            if m is not None and m.containsKey(2):
                raw[side] = bytes(java.jvm.org.apache.iceberg.util.ByteBuffers
                                  .toByteArray(m.get(2)))
        dec = {side: decode_bound(b)[0] for side, b in raw.items()}
        out[ids] = (typed, dec, raw, f.location())
    return t, out


# Java predicates on `v`, as (path, Iceberg type, operator, literal, a
# Python test of one row's value at that path).
PRUNE_CASES = [
    ("$.a", "long", "greaterThan", 1000, lambda x: x > 1000),
    ("$.a", "long", "lessThan", 0, lambda x: x < 0),
    ("$.b", "string", "equal", "y", lambda x: x == "y"),
    ("$.c.d", "double", "lessThan", -100.0, lambda x: x < -100.0),
    ("$.c.d", "double", "greaterThan", 100.0, lambda x: x > 100.0),
]


def _at_path(v, path):
    for name in path[2:].split("."):
        if not isinstance(v, dict) or name not in v:
            return None
        v = v[name]
    return v


def variant_inference_vs_spark(spark, java, ours_wh, work):
    """Check 5."""
    print("\n== variant: inferred shapes and bounds, ours against Spark's")
    with open(os.path.join(ours_wh, "var", "infer_rows.json")) as fh:
        rows = json.load(fh)
    check([r["v"] for r in rows] == [None if t is None else json.loads(t)
                                    for t in SHRED_V],
          "infer_rows.json holds SHRED_V")
    rows = [dict(r, v_text=t) for r, t in zip(rows, SHRED_V)]
    spark.sql("CREATE NAMESPACE IF NOT EXISTS h.sv")
    write_spark_variant(spark, "h.sv.infer", rows, True, delete=False)
    by_id = {r["id"]: r for r in rows}
    ours_t, ours = _file_view(
        java, latest_metadata(os.path.join(ours_wh, "var", "infer_v3")))
    theirs_t, theirs = _file_view(
        java, os.path.join(work, "spark-wh", "sv", "infer"))
    check(set(ours) == set(theirs), "the same rows in the same files: %s, %s"
          % (sorted(map(sorted, ours)), sorted(map(sorted, theirs))))
    for ids in sorted(set(ours) & set(theirs), key=min):
        label = "file of ids %s" % sorted(ids)
        o_typed, o_dec, o_raw, _ = ours[ids]
        t_typed, t_dec, t_raw, _ = theirs[ids]
        o_phys = {(p, ph) for p, ph, _ in o_typed}
        t_phys = {(p, ph) for p, ph, _ in t_typed}
        check(o_phys == t_phys, "%s: v's typed columns as Spark's: %s"
              % (label, sorted(p for p, _ in o_phys) if o_phys == t_phys
                 else (sorted(o_phys ^ t_phys))))
        if o_typed != t_typed and o_phys == t_phys:
            print("note %s: logical annotations differ: %s" % (
                label, sorted(o_typed ^ t_typed)))
        values = [by_id[i]["v"] for i in ids]
        for side in ("lower", "upper"):
            o = o_dec.get(side, {})
            t = t_dec.get(side, {})
            common = set(o) & set(t)
            check(all(o[k] == t[k] for k in common),
                  "%s: %s bounds equal on %s%s" % (
                      label, side, sorted(common),
                      "" if all(o[k] == t[k] for k in common) else
                      ": ours %r, Spark's %r" % (
                          {k: o[k] for k in common}, {k: t[k] for k in common})))
            if set(o) != set(t):
                print("note %s: %s bounds only in ours %s, only in Spark's %s"
                      % (label, side, sorted(set(o) - set(t)),
                         sorted(set(t) - set(o))))
            if set(o) == set(t) and side in o_raw and side in t_raw:
                check(o_raw[side] == t_raw[side],
                      "%s: %s bound bytes identical to Spark's" % (label, side))
        bad = bounds_hold(o_dec.get("lower", {}), o_dec.get("upper", {}),
                          values)
        check(not bad, "%s: our bounds hold for every value%s"
              % (label, "" if not bad else ": %s" % bad[:3]))

    # Java evaluates our bounds, and prunes as it does on Spark's.
    E = java.iceberg.expressions.Expressions
    evaluator = java.iceberg.expressions.InclusiveMetricsEvaluator
    for path, typ, op, lit, match in PRUNE_CASES:
        want = {i for i, r in by_id.items()
                if isinstance(r["v"], dict)
                and _at_path(r["v"], path) is not None
                and not isinstance(_at_path(r["v"], path), (dict, list, bool))
                and match(_at_path(r["v"], path))}
        planned = []
        try:
            for t in (ours_t, theirs_t):
                expr = getattr(E, op)(E.extract("v", path, typ), lit)
                ev = evaluator(t.schema(), expr)
                it = t.newScan().includeColumnStats().planFiles().iterator()
                kept = set()
                while it.hasNext():
                    f = it.next().file()
                    if ev.eval(f):
                        kept.add(f.location())
                planned.append(kept)
        except Exception as e:  # noqa: BLE001 - Py4J wraps Java's error
            print("note Java cannot evaluate extract(v, '%s', %s) on file "
                  "metrics: %s" % (path, typ, str(e).splitlines()[0][:160]))
            continue
        ours_kept = {ids for ids, view in ours.items()
                     if view[3] in planned[0]}
        theirs_kept = {ids for ids, view in theirs.items()
                       if view[3] in planned[1]}
        missed = [sorted(ids) for ids in ours if ids & want
                  and ids not in ours_kept]
        check(not missed and ours_kept <= theirs_kept,
              "Java plans extract(v, '%s', %s) %s %r on ours: keeps %d of %d "
              "files (rows %s match; missed %s), Spark's: keeps %d"
              % (path, typ, op, lit, len(ours_kept), len(ours), sorted(want),
                 missed, len(theirs_kept)))


# ── committed fixtures ──────────────────────────────────────────────────────
FIXTURE_WAREHOUSE = "/tmp/iceberg-spark-fixtures"
"""Where `--fixtures` has Spark write, so that the absolute paths in the
committed metadata, manifests and statistics name no one's machine; the test
rebases this prefix onto tests/fixtures/spark."""


def make_fixtures(spark, java, ours_wh, out):
    """Two small tables Spark writes, copied under `out` with what Spark reads
    from them, for tests/iceberg_test.mojo to check without a JVM:
    `variant_shredded` (the shredded rows of check 4, a deletion vector) and
    `theta` (Spark's `compute_table_stats`, one column in estimation mode)."""
    print("\n== fixtures: Spark-written tables for the test suite")
    shutil.rmtree(FIXTURE_WAREHOUSE, ignore_errors=True)
    spark.sql("CREATE NAMESPACE IF NOT EXISTS fx.spark")
    with open(os.path.join(ours_wh, "var", "rows.json")) as fh:
        rows = shred_rows(json.load(fh))
    write_spark_variant(spark, "fx.spark.variant_shredded", rows, True)
    want = []
    for r in spark.sql(
        "SELECT id, to_json(v), s IS NULL, to_json(s.inner), s.n, to_json(l) "
        "FROM fx.spark.variant_shredded ORDER BY id"
    ).collect():
        want.append({"id": r[0], "v": r[1], "s_null": r[2], "inner": r[3],
                     "n": r[4], "l": r[5]})

    # The theta table: Java creates it, for the uuid column Spark SQL cannot
    # declare; Spark fills it and computes its statistics.
    cat = java.iceberg.hadoop.HadoopCatalog(java.conf, FIXTURE_WAREHOUSE)
    schema = java.iceberg.types.Types.NestedField
    t = java.iceberg.types.Types
    fields = java.jvm.java.util.ArrayList()
    fields.add(schema.required(1, "id", t.LongType.get()))
    fields.add(schema.optional(2, "s", t.StringType.get()))
    fields.add(schema.optional(3, "d", t.DateType.get()))
    fields.add(schema.optional(4, "dec", t.DecimalType.of(9, 2)))
    fields.add(schema.optional(5, "u", t.UUIDType.get()))
    props = java.jvm.java.util.HashMap()
    props.put("format-version", "2")
    cat.createTable(java.iceberg.catalog.TableIdentifier.parse("spark.theta"),
                    java.iceberg.Schema(fields),
                    java.iceberg.PartitionSpec.unpartitioned(), props)
    spark.sql("REFRESH TABLE fx.spark.theta")
    spark.sql(
        "INSERT INTO fx.spark.theta SELECT /*+ COALESCE(1) */ id,"
        " IF(id % 13 = 0, NULL, concat('k-', CAST(id % 300 AS string))),"
        " date_add(DATE'2024-01-01', CAST(id % 50 AS int)),"
        " CAST((id % 700) * 1.37 - 400 AS decimal(9,2)),"
        " concat('00000000-0000-4000-8000-', lpad(CAST(id % 80 AS string), 12, '0'))"
        " FROM range(10000)")
    spark.sql("CALL fx.system.compute_table_stats(table => 'spark.theta')")
    table = java.load(os.path.join(FIXTURE_WAREHOUSE, "spark", "theta"))
    blobs, _ = theta_blobs(java, table)
    sketches = {}
    for name in ("id", "s", "d", "dec", "u"):
        props_, _, sk, _ = blobs[table.schema().findField(name).fieldId()]
        sketches[name] = {"ndv": int(props_["ndv"]),
                          "estimate": repr(sk.getEstimate()),
                          "retained": sk.getRetainedEntries(),
                          "theta": sk.getThetaLong()}
    check(sketches["id"]["theta"] < (1 << 63) - 1,
          "fixture spark.theta: id is in estimation mode")

    os.makedirs(out, exist_ok=True)
    for name in ("variant_shredded", "theta"):
        dst = os.path.join(out, name)
        shutil.rmtree(dst, ignore_errors=True)
        shutil.copytree(os.path.join(FIXTURE_WAREHOUSE, "spark", name), dst,
                        ignore=shutil.ignore_patterns(".*.crc"))
    expected = {
        "generator": "tools/spark_oracle/spark_oracle.py --fixtures",
        "spark": spark.version,
        "iceberg": java.iceberg.IcebergBuild.version(),
        "warehouse": FIXTURE_WAREHOUSE + "/spark",
        "variant_shredded": want,
        "theta": sketches,
    }
    with open(os.path.join(out, "expected.json"), "w") as fh:
        json.dump(expected, fh, indent=1, sort_keys=True)
        fh.write("\n")
    shutil.rmtree(FIXTURE_WAREHOUSE, ignore_errors=True)
    print("ok   wrote the Spark fixtures to %s" % out)


def main():
    work = os.path.abspath(arg("--work"))
    ours_wh = os.path.abspath(arg("--ours"))
    theta_tool = os.path.abspath(arg("--theta-tool"))
    mojo_cli = os.path.abspath(arg("--mojo-cli"))
    jars = arg("--jars")
    shutil.rmtree(os.path.join(work, "spark-wh"), ignore_errors=True)
    os.makedirs(work, exist_ok=True)
    # Spark records the table owner from $SPARK_USER, else the login name;
    # a fixed one keeps it out of the committed fixtures.
    os.environ["SPARK_USER"] = "spark"
    spark = (SparkSession.builder.master("local[2]")
             .appName("iceberg-mojo-spark-oracle")
             .config("spark.jars", jars)
             .config("spark.sql.extensions", "org.apache.iceberg.spark."
                     "extensions.IcebergSparkSessionExtensions")
             .config("spark.sql.catalog.h", "org.apache.iceberg.spark.SparkCatalog")
             .config("spark.sql.catalog.h.type", "hadoop")
             .config("spark.sql.catalog.h.warehouse",
                     os.path.join(work, "spark-wh"))
             .config("spark.sql.catalog.fx", "org.apache.iceberg.spark.SparkCatalog")
             .config("spark.sql.catalog.fx.type", "hadoop")
             .config("spark.sql.catalog.fx.warehouse", FIXTURE_WAREHOUSE)
             .config("spark.sql.session.timeZone", "UTC")
             # Iceberg 1.12's vectorized Parquet reader fails on a variant
             # column whenever the table also has a nested column ("Only
             # non-nested columns are supported for vectorized reads"),
             # Spark's own tables included; the row reader has no such limit.
             .config("spark.sql.iceberg.vectorization.enabled", "false")
             .config("spark.ui.enabled", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    java = Java(spark)
    print("Spark %s, Iceberg %s" % (
        spark.version,
        java.jvm.org.apache.iceberg.IcebergBuild.version()))
    steps = [
        lambda: theta_ours_to_spark(
            spark, java, latest_metadata(os.path.join(work, "theta", "db", "typed")),
            work, theta_tool),
        lambda: theta_spark_to_ours(java, work, theta_tool),
        lambda: variant_ours_to_spark(spark, ours_wh),
        lambda: variant_spark_to_ours(spark, java, ours_wh, work, mojo_cli),
        lambda: variant_inference_vs_spark(spark, java, ours_wh, work),
    ]
    if "--fixtures" in sys.argv:
        out = os.path.abspath(arg("--fixtures"))
        steps.append(lambda: make_fixtures(spark, java, ours_wh, out))
    for step in steps:
        try:
            step()
        except Exception as e:  # noqa: BLE001 - report and go on
            jex = getattr(e, "java_exception", None)
            msg = jex.toString() if jex is not None else str(e)
            check(False, "%s: %s" % (type(e).__name__, msg.splitlines()[0]
                                     if msg else ""))
    spark.stop()
    print("\nspark oracle: %d failures" % len(FAILURES))
    for f in FAILURES:
        print("  - " + f)
    return 1 if FAILURES else 0


if __name__ == "__main__":
    sys.exit(main())
