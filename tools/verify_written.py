#!/usr/bin/env python3
"""Verify the tables `tools/write_tables.mojo` wrote — with somebody else's reader.

Every table this library writes has to be readable by PyIceberg 0.11.1 and by
DuckDB 1.5.5, and has to say the same thing about itself either way. For each
of the ten tables (five partitioning shapes x format versions 2 and 3) this
checks:

  * **rows** — PyIceberg's `to_arrow()` and DuckDB's `iceberg_scan()` against
    the rows the generator is known to have written, cell for cell;
  * **snapshots** — three of them, chained by parent, with `operation=append`
    and the standard `added-*` / `total-*` summary keys adding up;
  * **files** — `inspect.files()`: record counts, partition values, column
    sizes, value counts, null counts and the lower/upper bounds we wrote;
  * **manifests** — `inspect.manifests()`: one added manifest per snapshot,
    with the partition summaries;
  * **row lineage (v3)** — `first_row_id` on every data file, assigned in
    manifest order with no overlap, and `next-row-id` == the total. PyIceberg
    0.11.1 cannot check this one: it reads manifest lists and manifests with
    `MANIFEST_LIST_FILE_SCHEMAS[DEFAULT_READ_VERSION]`, and
    `DEFAULT_READ_VERSION` is 2, so field 520 (`first_row_id`) and the v3
    `data_file` fields 142-145 are dropped on the way in — the read-side twin
    of the write-side bug this repo's fixtures already documented. **fastavro**
    reads them without a schema of its own, so it is the oracle for the Avro
    layer: file metadata keys, entry statuses, inherited sequence numbers and
    the row-id ranges.

The `evo` namespace holds tables whose partition spec this library changed
between appends. For those PyIceberg, applying the same changes to a scratch
table of its own, says what the specs must be; PyIceberg and DuckDB read the
rows, with and without a filter; PyIceberg plans the same files we planned
for each filter; and every data file's partition tuple is what PyIceberg's
transforms of its spec give for each of the file's rows.

The `upd` namespace holds sixteen tables this library changed with one
row-level UPDATE or MERGE (copy-on-write and merge-on-read, unpartitioned and
`identity(region)`, v2 and v3). PyIceberg and DuckDB read every row, cell for
cell; the snapshot is an `overwrite` whose totals agree with its manifests;
and on v3 every changed row's file stores the `_row_id` its append gave it,
read here with pyarrow (neither reader exposes `_row_id`).

The `refs` namespace holds tables with branches and tags we made, wrote to
and expired. PyIceberg reads every ref (`refs()`: names, types, snapshot ids,
retention) and each ref's rows, and the retention settings must be what
PyIceberg's own `manage_snapshots()` commits for the same calls; DuckDB reads
the table, and each ref's snapshot where it can.

Finally it does the interop in the other direction: PyIceberg *appends* to a
table we created, which the Mojo reader then has to read; and PyIceberg
creates a tag and a branch, with retention, on a refs table and appends to
the branch, and the Mojo CLI (`--mojo-cli`) has to see those refs as
PyIceberg does and read each one's rows as PyIceberg reads them.

Usage:  verify_written.py <warehouse-dir> [--append-with-pyiceberg]
                          [--mojo-cli <iceberg-mojo>]
"""
import json
import math
import os
import sys

REGIONS = ["eu", "us", "apac", "latam", "emea"]
DAY_2024_01_01 = 19723
MICROS_PER_DAY = 86_400_000_000


def row_for(i):
    return (
        REGIONS[i % 5],
        None if i % 4 == 0 else i * 1.5,
        (DAY_2024_01_01 + i % 3) * MICROS_PER_DAY + i * 1000,
        None if i % 5 == 0 else (i % 2 == 0),
    )


def expected_rows(n=18):
    return {i: row_for(i) for i in range(n)}


def rows_of(ids):
    return {i: row_for(i) for i in ids}


# The `del` namespace: what each table's one delete or overwrite leaves.
# `region = 'eu'` is ids 0, 5, 10, 15 — one row in each of three data files,
# and one whole partition of an identity-partitioned table.
EU = [0, 5, 10, 15]
KEPT = [i for i in range(18) if i not in EU]


# What `DELETE WHERE region = 'eu'` costs each partitioning shape. The four
# rows land differently in each: in one file of an unpartitioned table they
# are two rows of the first file and one each of the other two; under
# `identity(region)` they are *whole files*, so the delete never reads a data
# file and never writes a delete file, whatever the mode says; under
# `bucket[4]` one of the affected files holds nothing else and goes too.
MOR_SHAPES = {
    "unpartitioned": {
        "total_records": 18, "position_deletes": 4,
        "delete_files": {2: 1, 3: 3}, "dvs": 3,
    },
    "ident": {
        "total_records": 14, "position_deletes": 0,
        "delete_files": {2: 0, 3: 0}, "dvs": 0,
    },
    "bucket": {
        "total_records": 17, "position_deletes": 3,
        "delete_files": {2: 2, 3: 3}, "dvs": 3,
    },
    "day": {
        "total_records": 18, "position_deletes": 4,
        "delete_files": {2: 3, 3: 4}, "dvs": 4,
    },
}

# Copy-on-write removes every affected file and rewrites what survived, so the
# table always ends up holding exactly the fourteen rows that are left. Under
# `identity(region)` there is nothing to rewrite — the whole partition goes —
# so the snapshot adds no file and is a `delete`, not an `overwrite`.
COW_OPERATIONS = {
    "unpartitioned": "overwrite",
    "ident": "delete",
    "bucket": "overwrite",
    "day": "overwrite",
}


def delete_cases():
    cases = {}
    for version in (2, 3):
        for shape, mor in MOR_SHAPES.items():
            cases["mor_%s_v%d" % (shape, version)] = {
                "ids": KEPT,
                "mode": "merge-on-read",
                "operation": "delete",
                "version": version,
                "total_records": mor["total_records"],
                "position_deletes": mor["position_deletes"],
                "dvs": mor["dvs"] if version >= 3 else 0,
                "delete_files": mor["delete_files"][version],
            }
            cases["cow_%s_v%d" % (shape, version)] = {
                "ids": KEPT,
                "mode": "copy-on-write",
                "operation": COW_OPERATIONS[shape],
                "version": version,
                "total_records": 14,
                "position_deletes": 0,
                "dvs": 0,
                "delete_files": 0,
            }
    cases["eq_v2"] = {
        "ids": [i for i in range(18) if i not in (2, 9, 16)],
        "mode": "equality",
        "operation": "delete",
        "version": 2,
        "total_records": 18,
        "position_deletes": 0,
        "equality_deletes": 3,
        "dvs": 0,
        "delete_files": 1,
        # PyIceberg 0.11.1 refuses to plan a scan with equality deletes
        # (apache/iceberg#6568), so DuckDB is the only external oracle here
        # and the refusal itself is what gets asserted.
        "pyiceberg": "refuses",
    }
    cases["mor_twice_v3"] = {
        "ids": [i for i in range(18) if i not in (0, 3)],
        "mode": "merge-on-read",
        "operation": "delete",
        "version": 3,
        "total_records": 18,
        "position_deletes": 2,
        "dvs": 1,
        "delete_files": 1,
        "snapshots": 5,
    }
    cases["ovw_all_v2"] = {
        "ids": [100, 101, 102],
        "mode": "copy-on-write",
        "operation": "overwrite",
        "version": 2,
        "total_records": 3,
        "position_deletes": 0,
        "dvs": 0,
        "delete_files": 0,
    }
    cases["ovw_filter_v3"] = {
        "ids": list(range(12)) + [200, 201],
        "mode": "copy-on-write",
        "operation": "overwrite",
        "version": 3,
        "total_records": 14,
        "position_deletes": 0,
        "dvs": 0,
        "delete_files": 0,
    }
    for version in (2, 3):
        cases["dyn_ident_v%d" % version] = {
            "ids": KEPT + [100],
            "mode": "copy-on-write",
            "operation": "overwrite",
            "version": version,
            "total_records": 15,
            "position_deletes": 0,
            "dvs": 0,
            "delete_files": 0,
        }
    return cases


# The `upd` namespace: one row-level UPDATE or MERGE per table, by this
# library, in both modes. The rows each leaves, and which ids it changed.
UPSERT_IDS = [3, 100, 7, 101]


def upsert_row(i):
    """A merge source row: region emea, amount id + 0.25, ok false."""
    return ("emea", i + 0.25, (DAY_2024_01_01 + i % 3) * MICROS_PER_DAY + i * 1000,
            False)


def upsert_cases():
    cases = {}
    for version in (2, 3):
        for shape in ("unpartitioned", "ident"):
            for mode, tag in (("copy-on-write", "cow"), ("merge-on-read", "mor")):
                suffix = "%s_%s_v%d" % (tag, shape, version)
                updated = expected_rows()
                for i in EU:
                    r = updated[i]
                    updated[i] = (r[0], 99.5, r[2], True)
                cases["upd_" + suffix] = {
                    "rows": updated, "changed": EU, "inserted": [],
                    "mode": mode, "version": version,
                }
                merged = expected_rows()
                for i in UPSERT_IDS:
                    merged[i] = upsert_row(i)
                cases["mrg_" + suffix] = {
                    "rows": merged, "changed": [3, 7], "inserted": [100, 101],
                    "mode": mode, "version": version,
                }
    return cases


def _row_ids_at(doc, snapshot_id):
    """id -> `_row_id` in snapshot `snapshot_id` of an append-only table:
    each live data file's `first_row_id` plus the row's position in it."""
    import fastavro
    import pyarrow.parquet as pq

    snap = [s for s in doc["snapshots"] if s["snapshot-id"] == snapshot_id][0]
    with open(snap["manifest-list"].replace("file://", ""), "rb") as fh:
        manifests = list(fastavro.reader(fh))
    out = {}
    for mf in manifests:
        with open(mf["manifest_path"].replace("file://", ""), "rb") as fh:
            entries = list(fastavro.reader(fh))
        first = mf.get("first_row_id")
        for e in entries:
            df = e["data_file"]
            if e["status"] == 2 or df["content"] != 0:
                continue
            base = df["first_row_id"]
            if base is None:
                # ADDED in this manifest: ids continue from the manifest's.
                base = first
                first += df["record_count"]
            ids = pq.read_table(df["file_path"].replace("file://", ""),
                                columns=["id"]).column("id").to_pylist()
            for pos, i in enumerate(ids):
                out[i] = base + pos
    return out


def verify_upsert_table(name, table_dir, con, case):
    """Rows cell for cell by both readers; the snapshot's operation and
    counts against the manifests; delete files only where merge-on-read put
    them; and, on v3, row lineage in the files the change wrote: a changed
    row stores the `_row_id` it had before the change, which is the
    `first_row_id` of its file plus its position, read from the parent
    snapshot's manifests."""
    from pyiceberg.table import StaticTable

    meta = latest_metadata(table_dir)
    doc = json.load(open(meta))
    t = StaticTable.from_metadata("file://" + meta)
    want = case["rows"]
    facts = {"name": "upd." + name, "format-version": doc["format-version"],
             "mode": case["mode"], "rows": len(want)}
    check(doc["format-version"] == case["version"],
          "%s: format-version %s" % (name, doc["format-version"]))
    compare("upd.%s/pyiceberg" % name, pyiceberg_rows(t), want)
    if con is not None:
        compare("upd.%s/duckdb" % name, duckdb_rows(con, meta), want)
        facts["duckdb_rows"] = len(want)

    snaps = t.inspect.snapshots().to_pylist()
    check(len(snaps) == 4, "%s: %d snapshots" % (name, len(snaps)))
    last = sorted(snaps, key=lambda s: s["committed_at"])[-1]
    summary = _as_dict(last["summary"])
    check(last["operation"] == "overwrite",
          "%s: operation %r" % (name, last["operation"]))
    facts["summary"] = {k: summary[k] for k in sorted(summary)}

    snap, manifests = _read_manifests(doc)
    data_files = 0
    data_records = 0
    deletes = []
    lineage = {}
    for mf, mmeta, entries in manifests:
        for e in entries:
            if e["status"] == 2:
                continue
            df = e["data_file"]
            if df["content"] != 0:
                deletes.append(df)
                continue
            data_files += 1
            data_records += df["record_count"]
            if doc["format-version"] >= 3:
                import pyarrow.parquet as pq

                f = pq.read_table(df["file_path"].replace("file://", ""))
                if "_row_id" in f.column_names:
                    for i, rid in zip(f.column("id").to_pylist(),
                                      f.column("_row_id").to_pylist()):
                        if rid is not None:
                            lineage.setdefault(i, set()).add(rid)
    check(int(summary["total-records"]) == data_records,
          "%s: total-records %s, live manifests hold %d"
          % (name, summary["total-records"], data_records))
    check(int(summary["total-data-files"]) == data_files,
          "%s: total-data-files %s != %d"
          % (name, summary["total-data-files"], data_files))
    check(int(summary["total-delete-files"]) == len(deletes),
          "%s: total-delete-files %s != %d"
          % (name, summary["total-delete-files"], len(deletes)))
    check(int(summary["total-position-deletes"])
          == sum(d["record_count"] for d in deletes),
          "%s: total-position-deletes" % name)
    if case["mode"] == "copy-on-write":
        check(not deletes, "%s: copy-on-write left delete files" % name)
    for d in deletes:
        check(d["content"] == 1, "%s: delete content %s" % (name, d["content"]))
        check(d["file_format"] == ("PUFFIN" if case["version"] >= 3 else "PARQUET"),
              "%s: delete file format %s" % (name, d["file_format"]))
    facts["delete_files"] = len(deletes)

    if doc["format-version"] >= 3:
        before = _row_ids_at(doc, snap["parent-snapshot-id"])
        for i in case["changed"]:
            check(lineage.get(i) == {before[i]},
                  "%s: changed row %d stores _row_id %r, expected %d"
                  % (name, i, lineage.get(i), before[i]))
        for i, rids in lineage.items():
            if i < 18:
                check(rids == {before[i]},
                      "%s: id %d has _row_id %r, had %d"
                      % (name, i, rids, before[i]))
        for i in case["inserted"]:
            check(i not in lineage,
                  "%s: inserted row %d must inherit a fresh _row_id" % (name, i))
        check(doc["next-row-id"] >= 18 + len(case["inserted"]),
              "%s: next-row-id %s" % (name, doc["next-row-id"]))
        facts["lineage_rows"] = len(lineage)
    return facts


def _micros(v):
    if v is None:
        return None
    if isinstance(v, int):
        return v
    # a datetime, from either reader
    import datetime as dt

    epoch = dt.datetime(1970, 1, 1, tzinfo=v.tzinfo)
    return int((v - epoch).total_seconds() * 1_000_000) + 0


def _close(a, b):
    if a is None or b is None:
        return a is None and b is None
    return math.isclose(a, b, rel_tol=1e-12, abs_tol=1e-9)


class Failure(Exception):
    pass


def check(cond, message):
    if not cond:
        raise Failure(message)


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


def pyiceberg_rows(table):
    tbl = table.scan().to_arrow()
    rows = {}
    for batch in tbl.to_pylist():
        rows[batch["id"]] = (
            batch["region"],
            batch["amount"],
            _micros(batch["ts"]),
            batch["ok"],
        )
    return rows


def duckdb_rows(con, metadata_path):
    """DuckDB is pointed at the metadata file itself.

    Its directory mode guesses `v<N>.metadata.json` from `version-hint.text`,
    which is Java's `HadoopTableOperations` spelling; every catalog-backed
    writer — this one included — uses `<V>-<uuid>.metadata.json` instead, and
    the two conventions do not mix. Naming the file is unambiguous and is what
    `tools/oracle_rows.py` does for the read fixtures too.
    """
    cur = con.execute(
        "SELECT id, region, amount, epoch_us(ts), ok FROM iceberg_scan(?)",
        [metadata_path],
    )
    rows = {}
    for r in cur.fetchall():
        rows[r[0]] = (r[1], r[2], r[3], r[4])
    return rows


def _as_dict(v):
    """A pyarrow map column comes back as a list of pairs, a struct as a dict.
    """
    if v is None:
        return {}
    if isinstance(v, dict):
        return v
    return dict(v)


def compare(label, got, want):
    check(
        set(got) == set(want),
        "%s: ids %s, expected %s" % (label, sorted(got), sorted(want)),
    )
    for i in sorted(want):
        g, w = got[i], want[i]
        check(g[0] == w[0], "%s row %d region %r != %r" % (label, i, g[0], w[0]))
        check(_close(g[1], w[1]), "%s row %d amount %r != %r" % (label, i, g[1], w[1]))
        check(g[2] == w[2], "%s row %d ts %r != %r" % (label, i, g[2], w[2]))
        check(g[3] == w[3], "%s row %d ok %r != %r" % (label, i, g[3], w[3]))


def verify_table(name, table_dir, con, want):
    from pyiceberg.table import StaticTable

    meta = latest_metadata(table_dir)
    t = StaticTable.from_metadata("file://" + meta)
    facts = {"name": name, "format-version": t.metadata.format_version}

    # ── rows ───────────────────────────────────────────────────────────────
    compare("%s/pyiceberg" % name, pyiceberg_rows(t), want)
    facts["pyiceberg_rows"] = len(want)
    if con is not None:
        try:
            compare("%s/duckdb" % name, duckdb_rows(con, meta), want)
            facts["duckdb_rows"] = len(want)
        except Failure:
            raise
        except Exception as e:
            facts["duckdb_error"] = str(e).split("\n")[0]

    # ── snapshots ──────────────────────────────────────────────────────────
    snaps = t.inspect.snapshots().to_pylist()
    check(len(snaps) == 3, "%s: %d snapshots, expected 3" % (name, len(snaps)))
    total_records = 0
    parent = None
    for s in sorted(snaps, key=lambda s: s["committed_at"]):
        check(
            s["operation"] == "append",
            "%s: operation %r" % (name, s["operation"]),
        )
        summary = _as_dict(s["summary"])
        total_records += int(summary["added-records"])
        check(
            int(summary["total-records"]) == total_records,
            "%s: total-records %s != %d"
            % (name, summary["total-records"], total_records),
        )
        check(
            int(summary["added-data-files"]) >= 1,
            "%s: added-data-files %s" % (name, summary["added-data-files"]),
        )
        check(
            int(summary["added-files-size"]) > 0,
            "%s: added-files-size %s" % (name, summary["added-files-size"]),
        )
        check(
            s["parent_id"] == parent,
            "%s: parent_id %r != %r" % (name, s["parent_id"], parent),
        )
        parent = s["snapshot_id"]
    facts["snapshots"] = len(snaps)
    facts["total_records"] = total_records

    # ── files ──────────────────────────────────────────────────────────────
    files = t.inspect.files().to_pylist()
    check(
        sum(f["record_count"] for f in files) == len(want),
        "%s: file record counts sum to %d, expected %d"
        % (name, sum(f["record_count"] for f in files), len(want)),
    )
    for f in files:
        sizes = _as_dict(f["column_sizes"])
        counts = _as_dict(f["value_counts"])
        nulls = _as_dict(f["null_value_counts"])
        lowers = _as_dict(f["lower_bounds"])
        uppers = _as_dict(f["upper_bounds"])
        check(f["file_format"] == "PARQUET", "%s: file_format" % name)
        check(f["file_size_in_bytes"] > 0, "%s: file_size_in_bytes" % name)
        check(bool(sizes), "%s: no column_sizes" % name)
        check(bool(counts), "%s: no value_counts" % name)
        check(bool(nulls), "%s: no null_value_counts" % name)
        check(bool(lowers), "%s: no lower_bounds" % name)
        check(bool(uppers), "%s: no upper_bounds" % name)
        check(bool(f["split_offsets"]), "%s: no split_offsets" % name)
        # `id` is column 1 and never null; its bounds must bracket the rows.
        lo = int.from_bytes(lowers[1], "little", signed=True)
        hi = int.from_bytes(uppers[1], "little", signed=True)
        check(lo <= hi, "%s: id bounds inverted %d..%d" % (name, lo, hi))
        # `region` is column 2: its bounds are the raw UTF-8 of the extremes.
        rlo = lowers[2].decode()
        rhi = uppers[2].decode()
        check(rlo <= rhi, "%s: region bounds inverted %r..%r" % (name, rlo, rhi))
        check(
            counts[1] == f["record_count"],
            "%s: value_counts[id] != record_count" % name,
        )
        check(nulls[1] == 0, "%s: null_value_counts[id] != 0" % name)
        check(
            3 in nulls and nulls[3] <= f["record_count"],
            "%s: null_value_counts[amount] missing or impossible" % name,
        )
    facts["data_files"] = len(files)
    facts["partitions"] = sorted(
        {json.dumps(f["partition"], default=str) for f in files}
    )

    # ── manifests ──────────────────────────────────────────────────────────
    manifests = t.inspect.manifests().to_pylist()
    check(
        len(manifests) == 3,
        "%s: %d manifests in the current snapshot, expected 3"
        % (name, len(manifests)),
    )
    check(
        sum(m["added_data_files_count"] for m in manifests) == len(files),
        "%s: manifest added counts do not sum to the file count" % name,
    )
    facts["manifests"] = len(manifests)

    # ── row lineage ────────────────────────────────────────────────────────
    doc = json.load(open(meta))
    if t.metadata.format_version >= 3:
        check("next-row-id" in doc, "%s: v3 metadata has no next-row-id" % name)
        check(
            doc["next-row-id"] == len(want),
            "%s: next-row-id %s != %d"
            % (name, doc["next-row-id"], len(want)),
        )
        for s in doc["snapshots"]:
            check("first-row-id" in s, "%s: snapshot has no first-row-id" % name)
            check("added-rows" in s, "%s: snapshot has no added-rows" % name)
        firsts = sorted(s["first-row-id"] for s in doc["snapshots"])
        adds = {s["first-row-id"]: s["added-rows"] for s in doc["snapshots"]}
        at = 0
        for f in firsts:
            check(
                f == at,
                "%s: first-row-id %d does not follow the previous range (%d)"
                % (name, f, at),
            )
            at += adds[f]
        check(at == doc["next-row-id"], "%s: row ranges do not reach next-row-id" % name)
        facts["next_row_id"] = doc["next-row-id"]
        facts["row_lineage_oracle"] = "fastavro (PyIceberg drops field 520)"
    else:
        check(
            "next-row-id" not in doc,
            "%s: a v2 table must not carry next-row-id" % name,
        )
    facts.update(avro_check(name, table_dir, meta, doc))
    return facts


def avro_check(name, table_dir, meta, doc):
    """Read the manifest list and the manifests with fastavro, not PyIceberg.

    This is the only reader in the loop that decodes the Avro with the schema
    the *file* carries rather than one of its own, which is what makes it able
    to see v3's `first_row_id`.
    """
    import fastavro

    version = doc["format-version"]
    snap = [s for s in doc["snapshots"]
            if s["snapshot-id"] == doc["current-snapshot-id"]][0]
    path = snap["manifest-list"].replace("file://", "")
    with open(path, "rb") as fh:
        reader = fastavro.reader(fh)
        md = {k: v for k, v in reader.metadata.items() if k != "avro.schema"}
        entries = list(reader)
    check(
        md.get("snapshot-id") == str(snap["snapshot-id"]),
        "%s: manifest list snapshot-id %r" % (name, md.get("snapshot-id")),
    )
    check(
        md.get("format-version") == str(version),
        "%s: manifest list format-version %r" % (name, md.get("format-version")),
    )
    check(
        md.get("sequence-number") == str(snap["sequence-number"]),
        "%s: manifest list sequence-number %r" % (name, md.get("sequence-number")),
    )
    want_parent = str(snap.get("parent-snapshot-id", "null"))
    check(
        md.get("parent-snapshot-id") == want_parent,
        "%s: manifest list parent-snapshot-id %r != %r"
        % (name, md.get("parent-snapshot-id"), want_parent),
    )
    check(len(entries) == 3, "%s: %d manifest_file entries" % (name, len(entries)))

    total_rows = 0
    ranges = []
    for e in entries:
        check(e["content"] == 0, "%s: manifest content %r" % (name, e["content"]))
        check(
            e["added_files_count"] >= 1 and e["existing_files_count"] == 0
            and e["deleted_files_count"] == 0,
            "%s: manifest counts %r" % (name, e),
        )
        check(
            e["min_sequence_number"] == e["sequence_number"],
            "%s: min_sequence_number != sequence_number for an all-added manifest"
            % name,
        )
        total_rows += e["added_rows_count"]
        if version >= 3:
            check(
                e.get("first_row_id") is not None,
                "%s: a v3 manifest_file must carry first_row_id" % name,
            )
            ranges.append((e["first_row_id"], e["added_rows_count"]))
        else:
            check(
                e.get("first_row_id") is None,
                "%s: a v2 manifest_file must not carry first_row_id" % name,
            )
        # And the manifest it names.
        mpath = e["manifest_path"].replace("file://", "")
        with open(mpath, "rb") as fh:
            mr = fastavro.reader(fh)
            mmd = {k: v for k, v in mr.metadata.items() if k != "avro.schema"}
            mentries = list(mr)
        for key in ("schema", "schema-id", "partition-spec",
                    "partition-spec-id", "format-version", "content"):
            check(key in mmd, "%s: manifest metadata has no %r" % (name, key))
        check(
            mmd["content"] == "data" and mmd["format-version"] == str(version),
            "%s: manifest metadata %r" % (name, mmd),
        )
        json.loads(mmd["schema"])
        json.loads(mmd["partition-spec"])
        check(
            len(mentries) == e["added_files_count"],
            "%s: %d entries for added_files_count %d"
            % (name, len(mentries), e["added_files_count"]),
        )
        for me in mentries:
            check(me["status"] == 1, "%s: entry status %r" % (name, me["status"]))
            check(
                me["snapshot_id"] is not None,
                "%s: an ADDED entry names its snapshot" % name,
            )
            check(
                me["sequence_number"] is None
                and me["file_sequence_number"] is None,
                "%s: an ADDED entry inherits its sequence numbers (they must"
                " be null)" % name,
            )
            df = me["data_file"]
            check(df["content"] == 0, "%s: data_file content" % name)
            check(df["file_format"] == "PARQUET", "%s: file_format" % name)
            check(df["equality_ids"] is None, "%s: equality_ids" % name)
            check(df["sort_order_id"] == 0, "%s: sort_order_id" % name)
            if version >= 3:
                check(
                    df["first_row_id"] is None,
                    "%s: a data file's first_row_id is inherited, so it must"
                    " be null" % name,
                )
                check(df["referenced_data_file"] is None, "%s: referenced" % name)
            else:
                check(
                    "first_row_id" not in df,
                    "%s: a v2 data_file has no first_row_id field" % name,
                )

    check(
        total_rows == 18,
        "%s: manifest list rows %d != 18" % (name, total_rows),
    )
    if version >= 3:
        at = 0
        for first, n in sorted(ranges):
            check(
                first == at,
                "%s: manifest first_row_id %d does not follow %d"
                % (name, first, at),
            )
            at += n
        check(
            at == doc["next-row-id"],
            "%s: manifest row-id ranges reach %d, next-row-id is %s"
            % (name, at, doc["next-row-id"]),
        )
    return {"manifest_list_entries": len(entries), "avro_rows": total_rows}


# ── the `del` namespace: delete and overwrite ───────────────────────────────
def _read_manifests(doc):
    """Every (manifest_file, [entries]) of the current snapshot, via fastavro.

    fastavro reads with the schema each file carries, which is the only way to
    see v3's `first_row_id`, `referenced_data_file`, `content_offset` and
    `content_size_in_bytes` — PyIceberg 0.11.1 reads manifests with its v2
    schemas and drops all four.
    """
    import fastavro

    snap = [s for s in doc["snapshots"]
            if s["snapshot-id"] == doc["current-snapshot-id"]][0]
    with open(snap["manifest-list"].replace("file://", ""), "rb") as fh:
        manifests = list(fastavro.reader(fh))
    out = []
    for mf in manifests:
        with open(mf["manifest_path"].replace("file://", ""), "rb") as fh:
            reader = fastavro.reader(fh)
            meta = {k: v for k, v in reader.metadata.items()
                    if k != "avro.schema"}
            out.append((mf, meta, list(reader)))
    return snap, out


DV_MAGIC = bytes([0xD1, 0xD3, 0x39, 0x64])


def _dv_positions(name, path, referenced, offset, length):
    """Decode one of our `deletion-vector-v1` blobs with somebody else's code.

    Two independent checks on the same bytes. First the framing this library
    wrote is verified here, by hand: the big-endian length, the `D1 D3 39 64`
    magic, and a CRC-32 over both computed with `zlib`, not with hashes.mojo.
    Then `pyiceberg.table.puffin.PuffinFile` — which shares no line with
    roaring.mojo — parses the footer and deserialises the bitmap, and *its*
    positions are what the caller compares against the rows that vanished.
    """
    import zlib

    from pyiceberg.table.puffin import PuffinFile

    with open(path, "rb") as fh:
        raw = fh.read()
    blob = raw[offset:offset + length]
    check(
        len(blob) == length,
        "%s: the Puffin file is shorter than the manifest claims" % name,
    )
    declared = int.from_bytes(blob[:4], "big")
    check(
        declared == length - 8,
        "%s: deletion vector length field %d, blob is %d bytes"
        % (name, declared, length),
    )
    check(
        blob[4:8] == DV_MAGIC,
        "%s: deletion vector magic %r" % (name, blob[4:8]),
    )
    crc = int.from_bytes(blob[-4:], "big")
    check(
        crc == zlib.crc32(blob[4:-4]) & 0xFFFFFFFF,
        "%s: deletion vector CRC-32 mismatch" % name,
    )
    vectors = PuffinFile(raw)._deletion_vectors
    check(
        referenced in vectors,
        "%s: the footer has no vector for %s" % (name, referenced),
    )
    out = set()
    for bitmap in vectors[referenced]:
        out |= set(bitmap)
    return sorted(out)


def _parquet_rows(path, columns):
    import pyarrow.parquet as pq

    return pq.read_table(path.replace("file://", ""), columns=columns).to_pydict()


def verify_delete_table(name, table_dir, con, case):
    from pyiceberg.table import StaticTable

    meta = latest_metadata(table_dir)
    doc = json.load(open(meta))
    t = StaticTable.from_metadata("file://" + meta)
    want = rows_of(case["ids"])
    facts = {"name": "del." + name, "format-version": doc["format-version"],
             "mode": case["mode"], "rows": len(want)}
    check(
        doc["format-version"] == case["version"],
        "%s: format-version %s" % (name, doc["format-version"]),
    )

    # ── rows, cell for cell, by both readers ───────────────────────────────
    if case.get("pyiceberg") == "refuses":
        try:
            pyiceberg_rows(t)
            raise Failure(
                "%s: PyIceberg planned an equality-delete scan after all;"
                " it used to refuse, so this expectation is stale" % name
            )
        except Failure:
            raise
        except Exception as e:
            check(
                "equality deletes" in str(e),
                "%s: PyIceberg failed for an unexpected reason: %s" % (name, e),
            )
        facts["pyiceberg"] = "refuses equality deletes (apache/iceberg#6568)"
    else:
        compare("del.%s/pyiceberg" % name, pyiceberg_rows(t), want)
    if con is not None:
        compare("del.%s/duckdb" % name, duckdb_rows(con, meta), want)
        facts["duckdb_rows"] = len(want)

    # ── the snapshot the delete or overwrite wrote ─────────────────────────
    snaps = t.inspect.snapshots().to_pylist()
    check(
        len(snaps) == case.get("snapshots", 4),
        "%s: %d snapshots" % (name, len(snaps)),
    )
    last = sorted(snaps, key=lambda s: s["committed_at"])[-1]
    summary = _as_dict(last["summary"])
    check(
        last["operation"] == case["operation"],
        "%s: operation %r != %r" % (name, last["operation"], case["operation"]),
    )
    for key in ("total-records", "total-data-files", "total-delete-files",
                "total-position-deletes", "total-equality-deletes"):
        check(key in summary, "%s: summary has no %s" % (name, key))
    check(
        int(summary["total-records"]) == case["total_records"],
        "%s: total-records %s != %d"
        % (name, summary["total-records"], case["total_records"]),
    )
    check(
        int(summary["total-equality-deletes"])
        == case.get("equality_deletes", 0),
        "%s: total-equality-deletes %s != %d"
        % (name, summary["total-equality-deletes"],
           case.get("equality_deletes", 0)),
    )
    check(
        int(summary["total-position-deletes"]) == case["position_deletes"],
        "%s: total-position-deletes %s != %d"
        % (name, summary["total-position-deletes"], case["position_deletes"]),
    )
    check(
        int(summary["total-delete-files"]) == case["delete_files"],
        "%s: total-delete-files %s != %d"
        % (name, summary["total-delete-files"], case["delete_files"]),
    )
    if case["dvs"]:
        check(
            int(summary.get("added-dvs", 0)) > 0,
            "%s: a v3 merge-on-read delete must report added-dvs" % name,
        )
    facts["summary"] = {k: summary[k] for k in sorted(summary)}

    # ── the manifests, and what the delete files actually say ──────────────
    snap, manifests = _read_manifests(doc)
    data_files = 0
    data_records = 0
    delete_entries = []
    for mf, mmeta, entries in manifests:
        live = [e for e in entries if e["status"] != 2]
        check(live, "%s: a manifest with nothing live was kept" % name)
        for e in entries:
            df = e["data_file"]
            if e["status"] == 1:
                check(
                    e["sequence_number"] is None
                    and e["file_sequence_number"] is None,
                    "%s: an ADDED entry must inherit its sequence numbers"
                    % name,
                )
            else:
                check(
                    e["sequence_number"] is not None
                    and e["file_sequence_number"] is not None,
                    "%s: a %s entry must carry its sequence numbers; "
                    "inheritance is ADDED-only"
                    % (name, "DELETED" if e["status"] == 2 else "EXISTING"),
                )
                if doc["format-version"] >= 3 and df["content"] == 0:
                    check(
                        df["first_row_id"] is not None,
                        "%s: an EXISTING data file must carry first_row_id"
                        % name,
                    )
            if e["status"] == 2:
                continue
            if df["content"] == 0:
                data_files += 1
                data_records += df["record_count"]
            else:
                delete_entries.append(df)
    check(
        data_records == case["total_records"],
        "%s: live manifest rows %d != total-records %d"
        % (name, data_records, case["total_records"]),
    )
    check(
        data_files == int(summary["total-data-files"]),
        "%s: live data files %d != total-data-files %s"
        % (name, data_files, summary["total-data-files"]),
    )
    check(
        len(delete_entries) == case["delete_files"],
        "%s: %d live delete entries, expected %d"
        % (name, len(delete_entries), case["delete_files"]),
    )

    # ── the delete files themselves ────────────────────────────────────────
    deleted_ids = sorted(set(range(18)) - set(case["ids"]))
    positions_seen = 0
    for df in delete_entries:
        if case["mode"] == "equality":
            check(df["content"] == 2, "%s: equality delete content" % name)
            check(
                df["equality_ids"] == [1],
                "%s: equality_ids %r" % (name, df["equality_ids"]),
            )
            check(
                df["file_format"] == "PARQUET",
                "%s: equality delete format %r" % (name, df["file_format"]),
            )
            values = _parquet_rows(df["file_path"], ["id"])["id"]
            check(
                sorted(values) == [2, 9, 16],
                "%s: equality delete rows %r" % (name, values),
            )
            check(
                len(values) == df["record_count"],
                "%s: equality delete record_count" % name,
            )
            continue
        check(df["content"] == 1, "%s: delete file content != 1" % name)
        if case["dvs"]:
            check(
                df["file_format"] == "PUFFIN",
                "%s: v3 delete file format %r" % (name, df["file_format"]),
            )
            check(
                df["referenced_data_file"] is not None,
                "%s: a deletion vector needs referenced_data_file" % name,
            )
            got = _dv_positions(
                name,
                df["file_path"].replace("file://", ""),
                df["referenced_data_file"],
                df["content_offset"],
                df["content_size_in_bytes"],
            )
            check(
                len(got) == df["record_count"],
                "%s: vector holds %d positions, record_count says %d"
                % (name, len(got), df["record_count"]),
            )
            # Every position the vector names must be a row the filter hit.
            data = _parquet_rows(df["referenced_data_file"], ["id"])["id"]
            for p in got:
                check(
                    data[p] in deleted_ids or data[p] not in case["ids"],
                    "%s: vector deletes position %d (id %s), which survives"
                    % (name, p, data[p]),
                )
            positions_seen += len(got)
        else:
            check(
                df["file_format"] == "PARQUET",
                "%s: v2 delete file format %r" % (name, df["file_format"]),
            )
            rows = _parquet_rows(df["file_path"], ["file_path", "pos"])
            pairs = list(zip(rows["file_path"], rows["pos"]))
            check(
                pairs == sorted(pairs),
                "%s: a position delete file must be sorted by path then pos"
                % name,
            )
            check(
                len(pairs) == df["record_count"],
                "%s: position delete rows %d != record_count %d"
                % (name, len(pairs), df["record_count"]),
            )
            for path, pos in pairs:
                ids = _parquet_rows(path, ["id"])["id"]
                check(
                    ids[pos] not in case["ids"],
                    "%s: position delete removes id %s, which survives"
                    % (name, ids[pos]),
                )
            positions_seen += len(pairs)
    check(
        positions_seen == case["position_deletes"],
        "%s: %d delete positions, total-position-deletes says %d"
        % (name, positions_seen, case["position_deletes"]),
    )
    facts["delete_positions"] = positions_seen
    facts["delete_entries"] = len(delete_entries)

    # ── v3 row lineage survives a merge-on-read delete ─────────────────────
    if doc["format-version"] >= 3 and case["mode"] == "merge-on-read":
        check(
            doc["next-row-id"] == 18,
            "%s: a delete adds no rows, so next-row-id stays 18, not %s"
            % (name, doc["next-row-id"]),
        )
        facts["next_row_id"] = doc["next-row-id"]
    return facts


def pyiceberg_append(table_dir, start, n, namespace="db"):
    """Append `n` rows through PyIceberg to a table we created."""
    import datetime as dt
    import pyarrow as pa
    from pyiceberg.catalog.sql import SqlCatalog

    warehouse = os.path.dirname(os.path.dirname(table_dir))
    catalog = SqlCatalog(
        "interop",
        **{
            "uri": "sqlite:///%s/interop.db" % warehouse,
            "warehouse": "file://%s" % warehouse,
        },
    )
    try:
        catalog.create_namespace(namespace)
    except Exception:
        pass
    name = os.path.basename(table_dir)
    ident = "%s.%s" % (namespace, name)
    try:
        catalog.drop_table(ident)
    except Exception:
        pass
    t = catalog.register_table(ident, "file://" + latest_metadata(table_dir))
    ids = list(range(start, start + n))
    rows = rows_of(ids)
    t.append(
        pa.Table.from_pydict(
            {
                "id": ids,
                "region": [rows[i][0] for i in ids],
                "amount": [rows[i][1] for i in ids],
                "ts": [
                    dt.datetime(1970, 1, 1)
                    + dt.timedelta(microseconds=rows[i][2])
                    for i in ids
                ],
                "ok": [rows[i][3] for i in ids],
            },
            schema=t.schema().as_arrow(),
        )
    )
    t = catalog.load_table(ident)
    return t.metadata_location.replace("file://", "")


# ── nested columns ──────────────────────────────────────────────────────────
def _canon(value, t):
    """A nested value in the shape `nest/rows.json` is written in."""
    from pyiceberg.types import ListType, MapType, StructType

    if value is None:
        return None
    if isinstance(t, StructType):
        if not isinstance(value, dict):
            value = dict(value)
        return {f.name: _canon(value.get(f.name), f.field_type) for f in t.fields}
    if isinstance(t, ListType):
        return [_canon(v, t.element_type) for v in value]
    if isinstance(t, MapType):
        pairs = list(value.items()) if isinstance(value, dict) else list(value)
        return {
            "keys": [_canon(k, t.key_type) for k, _ in pairs],
            "values": [_canon(v, t.value_type) for _, v in pairs],
        }
    return value


def _holds_a_struct(t):
    """A list of structs, or a map whose value is a struct.

    **PyIceberg 0.11.1 loses the null on exactly these.** A null `list<struct>`
    comes back as `[]` — on the way *out* as well as on the way in: a fixture
    it writes itself with `None` has `[]` in the Parquet file. pyarrow reading
    the same file directly, DuckDB 1.5.5 and this library all say null, so the
    relaxation below is applied to PyIceberg's answer only.
    """
    from pyiceberg.types import ListType, MapType, StructType

    if isinstance(t, ListType):
        return isinstance(t.element_type, StructType)
    if isinstance(t, MapType):
        return isinstance(t.value_type, StructType)
    return False


def _row_diff(got, want, types, relax):
    """The name of the first column that differs, or None."""
    from pyiceberg.types import ListType

    for name in want:
        g, w = got.get(name), want[name]
        if g == w:
            continue
        if relax and w is None and _holds_a_struct(types[name]):
            empty = [] if isinstance(types[name], ListType) else {
                "keys": [], "values": []
            }
            if g == empty:
                continue
        return name
    return None


def _nested_rows(schema, records):
    out = {}
    for rec in records:
        out[rec["id"]] = {
            f.name: _canon(rec.get(f.name), f.field_type)
            for f in schema.fields
            if f.name != "id"
        }
    return out


def _leaf_names(schema):
    """{field id: dotted name} for every field of a schema, nested included."""
    out = {}

    def walk(prefix, t):
        from pyiceberg.types import ListType, MapType, StructType

        if isinstance(t, StructType):
            for f in t.fields:
                name = f.name if not prefix else prefix + "." + f.name
                out[f.field_id] = name
                walk(name, f.field_type)
        elif isinstance(t, ListType):
            out[t.element_id] = prefix + ".element"
            walk(prefix + ".element", t.element_type)
        elif isinstance(t, MapType):
            out[t.key_id] = prefix + ".key"
            walk(prefix + ".key", t.key_type)
            out[t.value_id] = prefix + ".value"
            walk(prefix + ".value", t.value_type)

    walk("", schema.as_struct())
    return out


def _metrics_by_name(table):
    """`inspect.files()` counts, summed over the files and keyed by name."""
    names = _leaf_names(table.schema())
    files = table.inspect.files()
    totals = {"value_counts": {}, "null_value_counts": {}}
    bounds = set()
    for key in ("value_counts", "null_value_counts"):
        for entry in files.column(key).to_pylist():
            for fid, count in dict(entry or {}).items():
                n = names.get(fid)
                if n is None:
                    continue
                totals[key][n] = totals[key].get(n, 0) + count
    for entry in files.column("lower_bounds").to_pylist():
        for fid in dict(entry or {}):
            if fid in names:
                bounds.add(names[fid])
    return totals, bounds


def verify_nested_table(name, table_dir, con, want, reference, ns="nest"):
    """A table with structs, lists and maps in it, read by somebody else.

    The expectation is `nest/rows.json` — the literal JSON the writer was fed
    — so what this checks end to end is: JSON in, our Arrow builder, our
    Parquet writer, PyIceberg's or DuckDB's reader, the same JSON out.
    """
    from pyiceberg.table import StaticTable

    meta = latest_metadata(table_dir)
    t = StaticTable.from_metadata("file://" + meta)
    facts = {"name": ns + "." + name, "format-version": t.metadata.format_version}

    got = _nested_rows(t.schema(), t.scan().to_arrow().to_pylist())
    check(
        set(got) == set(want),
        "%s.%s: ids %s, expected %s" % (ns, name, sorted(got), sorted(want)),
    )
    types = {f.name: f.field_type for f in t.schema().fields}
    for i in sorted(want):
        bad = _row_diff(got[i], want[i], types, relax=True)
        check(
            not bad,
            "%s.%s row %d, column %s:\n     got %s\n    want %s"
            % (ns, name, i, bad, json.dumps(got[i], sort_keys=True),
               json.dumps(want[i], sort_keys=True)),
        )
    facts["pyiceberg_rows"] = len(want)

    if con is not None:
        try:
            cur = con.execute("SELECT * FROM iceberg_scan(?)", [meta])
            cols = [d[0] for d in cur.description]
            records = [dict(zip(cols, r)) for r in cur.fetchall()]
            duck = _nested_rows(t.schema(), records)
            check(
                set(duck) == set(want),
                "%s.%s/duckdb: ids %s" % (ns, name, sorted(duck)),
            )
            for i in sorted(want):
                bad = _row_diff(duck[i], want[i], types, relax=False)
                check(
                    not bad,
                    "%s.%s/duckdb row %d, column %s:\n     got %s\n"
                    "    want %s"
                    % (ns, name, i, bad, json.dumps(duck[i], sort_keys=True),
                       json.dumps(want[i], sort_keys=True)),
                )
            facts["duckdb_rows"] = len(want)
        except Failure:
            raise
        except Exception as e:
            facts["duckdb_error"] = str(e).split("\n")[0]

    # ── metrics for the nested leaves ──────────────────────────────────────
    # The gate is against the *truth* counted from `nest/rows.json`, not
    # against PyIceberg: pyarrow 25.0.1 miscounts a fixed-width leaf under a
    # `list<struct>` (see `reference_disagrees` below). PyIceberg's numbers are
    # compared too, and every leaf on which pyarrow's own statistics contradict
    # its own data is named in the report rather than silently accepted.
    mine, my_bounds = _metrics_by_name(t)
    theirs, their_bounds, truth = reference
    for key in ("value_counts", "null_value_counts"):
        check(
            mine[key] == truth[key],
            "%s.%s %s differ from the rows written:\n     ours %s\n    "
            "truth %s" % (ns, name, key, json.dumps(mine[key], sort_keys=True),
                          json.dumps(truth[key], sort_keys=True)),
        )
    disagree = sorted(
        n for n in truth["null_value_counts"]
        if theirs["null_value_counts"].get(n) != truth["null_value_counts"][n]
    )
    for key in ("value_counts", "null_value_counts"):
        for n in mine[key]:
            if n in disagree:
                continue
            check(
                mine[key][n] == theirs[key].get(n),
                "%s.%s %s[%s] = %r, PyIceberg says %r"
                % (ns, name, key, n, mine[key][n], theirs[key].get(n)),
            )
    facts["metrics_leaves"] = len(mine["value_counts"])
    if disagree:
        facts["pyarrow_miscounts"] = disagree
    # Deliberate difference: PyIceberg downgrades any column whose name has a
    # dot in it to COUNTS (io/pyarrow.py, `is_nested`), so it writes bounds for
    # top-level columns only. We keep the truncated bounds Java-style, which is
    # what lets `addr.zip > 5` prune a whole file.
    facts["bounds_ours"] = sorted(my_bounds)
    facts["bounds_pyiceberg"] = sorted(their_bounds)
    check(
        their_bounds <= my_bounds,
        "%s.%s: PyIceberg has bounds we do not: %s"
        % (ns, name, sorted(their_bounds - my_bounds)),
    )
    return facts


def pyiceberg_nested_reference(warehouse, rows):
    """The same rows, written by PyIceberg, as a metrics yardstick.

    PyIceberg renumbers a schema on `create_table`, so the comparison is by
    dotted column name rather than by field id.
    """
    import pyarrow as pa
    from pyiceberg.catalog.sql import SqlCatalog
    from pyiceberg.schema import Schema
    from pyiceberg.types import (
        IntegerType,
        ListType,
        LongType,
        MapType,
        NestedField,
        StringType,
        StructType,
    )

    root = os.path.join(warehouse, "nestref")
    os.makedirs(os.path.join(root, "warehouse"), exist_ok=True)
    cat = SqlCatalog(
        "ref",
        **{
            "uri": "sqlite:///" + os.path.join(root, "catalog.db"),
            "warehouse": "file://" + os.path.join(root, "warehouse"),
        },
    )
    try:
        cat.create_namespace("ref")
    except Exception:
        pass
    schema = Schema(
        NestedField(1, "id", LongType(), required=True),
        NestedField(2, "addr", StructType(
            NestedField(10, "city", StringType(), required=False),
            NestedField(11, "zip", IntegerType(), required=False),
        ), required=False),
        NestedField(3, "tags", ListType(
            element_id=20, element_type=StringType(), element_required=False
        ), required=False),
        NestedField(4, "props", MapType(
            key_id=30, key_type=StringType(), value_id=31,
            value_type=LongType(), value_required=False,
        ), required=False),
        NestedField(5, "items", ListType(
            element_id=40,
            element_type=StructType(
                NestedField(41, "sku", StringType(), required=False),
                NestedField(42, "qty", IntegerType(), required=False),
            ),
            element_required=False,
        ), required=False),
    )
    try:
        cat.drop_table("ref.nested")
    except Exception:
        pass
    import shutil

    shutil.rmtree(os.path.join(root, "warehouse", "ref", "nested"), ignore_errors=True)
    t = cat.create_table("ref.nested", schema=schema)
    sa = t.schema().as_arrow()
    data = {}
    for f in t.schema().fields:
        if f.name == "props":
            values = [
                None if r["props"] is None
                else list(zip(r["props"]["keys"], r["props"]["values"]))
                for r in rows
            ]
        else:
            values = [r[f.name] for r in rows]
        data[f.name] = pa.array(values, type=sa.field(f.name).type)
    # Two appends, as the Mojo writer does, so the file counts line up.
    t.append(pa.table({k: v[:6] for k, v in data.items()}, schema=sa))
    t.append(pa.table({k: v[6:] for k, v in data.items()}, schema=sa))
    theirs, bounds = _metrics_by_name(t)
    return theirs, bounds, _counted_metrics(rows, t.schema())


def pyiceberg_reference_like(warehouse, table_dir, rows, label):
    """The same rows, written by PyIceberg into a table with our table's
    schema, as a metrics yardstick — for tables whose columns PyIceberg can
    build from plain Python lists (no maps)."""
    import shutil

    import pyarrow as pa
    from pyiceberg.catalog.sql import SqlCatalog
    from pyiceberg.table import StaticTable

    ours = StaticTable.from_metadata("file://" + latest_metadata(table_dir))
    root = os.path.join(warehouse, label + "ref")
    os.makedirs(os.path.join(root, "warehouse"), exist_ok=True)
    cat = SqlCatalog(
        "ref",
        **{
            "uri": "sqlite:///" + os.path.join(root, "catalog.db"),
            "warehouse": "file://" + os.path.join(root, "warehouse"),
        },
    )
    try:
        cat.create_namespace("ref")
    except Exception:
        pass
    try:
        cat.drop_table("ref." + label)
    except Exception:
        pass
    shutil.rmtree(os.path.join(root, "warehouse", "ref", label), ignore_errors=True)
    t = cat.create_table("ref." + label, schema=ours.schema())
    sa = t.schema().as_arrow()
    data = {
        f.name: pa.array([r[f.name] for r in rows], type=sa.field(f.name).type)
        for f in t.schema().fields
    }
    half = len(rows) // 2
    t.append(pa.table({k: v[:half] for k, v in data.items()}, schema=sa))
    t.append(pa.table({k: v[half:] for k, v in data.items()}, schema=sa))
    theirs, bounds = _metrics_by_name(t)
    return theirs, bounds, _counted_metrics(rows, t.schema())


def _counted_metrics(rows, schema):
    """What the Parquet level records *must* say, counted from the rows.

    One slot per leaf per row, except under a repeated group: a list with `n`
    entries contributes `n` slots to every leaf beneath it, and an empty **or**
    null one contributes a single null slot — which is exactly one level
    record, the shape Dremel gives an absent container.
    """
    out = {}
    for r in rows:
        _emit(r, schema.as_struct(), "", out)
    return {
        "value_counts": {k: v[0] for k, v in out.items()},
        "null_value_counts": {k: v[1] for k, v in out.items()},
    }


def _emit(value, t, prefix, out):
    from pyiceberg.types import ListType, MapType, StructType

    if isinstance(t, StructType):
        for f in t.fields:
            name = f.name if not prefix else prefix + "." + f.name
            v = None if value is None else value.get(f.name)
            _emit(v, f.field_type, name, out)
        return
    if isinstance(t, ListType):
        name = prefix + ".element"
        if not value:
            _emit_absent(t.element_type, name, out)
        else:
            for v in value:
                _emit(v, t.element_type, name, out)
        return
    if isinstance(t, MapType):
        kn, vn = prefix + ".key", prefix + ".value"
        pairs = []
        if value:
            pairs = list(zip(value["keys"], value["values"]))
        if not pairs:
            _emit_absent(t.key_type, kn, out)
            _emit_absent(t.value_type, vn, out)
        else:
            for k, v in pairs:
                _emit(k, t.key_type, kn, out)
                _emit(v, t.value_type, vn, out)
        return
    slot = out.setdefault(prefix, [0, 0])
    slot[0] += 1
    if value is None:
        slot[1] += 1


def _emit_absent(t, prefix, out):
    """One null slot for every leaf under an absent container."""
    from pyiceberg.types import ListType, MapType, StructType

    if isinstance(t, StructType):
        for f in t.fields:
            _emit_absent(f.field_type, prefix + "." + f.name, out)
    elif isinstance(t, ListType):
        _emit_absent(t.element_type, prefix + ".element", out)
    elif isinstance(t, MapType):
        _emit_absent(t.key_type, prefix + ".key", out)
        _emit_absent(t.value_type, prefix + ".value", out)
    else:
        slot = out.setdefault(prefix, [0, 0])
        slot[0] += 1
        slot[1] += 1


def _referenced_files(t):
    """Every file the table's metadata still names: manifest lists,
    manifests, data and delete files of every retained snapshot."""
    io = t.io
    out = set()
    for snap in t.metadata.snapshots:
        out.add(snap.manifest_list)
        for mf in snap.manifests(io):
            out.add(mf.manifest_path)
            for e in mf.fetch_manifest_entry(io, discard_deleted=True):
                out.add(e.data_file.file_path)
    return {p[len("file://"):] if p.startswith("file://") else p for p in out}


def verify_expired_table(name, table_dir, con, expect):
    """A table this library expired: the rows it had before the expiry, the
    snapshots the policy kept, every file they name present, and no data or
    manifest file left that nothing names."""
    from pyiceberg.table import StaticTable

    meta = latest_metadata(table_dir)
    doc = json.load(open(meta))
    t = StaticTable.from_metadata("file://" + meta)
    want = sorted(expect["ids"])
    got = sorted(r["id"] for r in t.scan(selected_fields=("id",)).to_arrow().to_pylist())
    check(got == want, "exp.%s/pyiceberg: ids %s != %s" % (name, got, want))
    if con is not None:
        rows = con.execute(
            "SELECT id FROM iceberg_scan('%s') ORDER BY id" % meta
        ).fetchall()
        dgot = [r[0] for r in rows]
        check(dgot == want, "exp.%s/duckdb: ids %s != %s" % (name, dgot, want))
    snaps = t.inspect.snapshots().to_pylist()
    check(
        len(snaps) == expect["snapshots"],
        "exp.%s: %d snapshots, expected %d" % (name, len(snaps), expect["snapshots"]),
    )
    ids = {s["snapshot-id"] for s in doc["snapshots"]}
    for e in doc.get("snapshot-log", []):
        check(e["snapshot-id"] in ids, "exp.%s: snapshot-log names an expired snapshot" % name)
    check(
        len(doc.get("metadata-log", [])) == expect["metadata_log"],
        "exp.%s: metadata-log has %d entries" % (name, len(doc.get("metadata-log", []))),
    )
    for e in doc.get("metadata-log", []):
        path = e["metadata-file"]
        path = path[len("file://"):] if path.startswith("file://") else path
        check(os.path.exists(path), "exp.%s: metadata-log names a missing %s" % (name, path))
    referenced = _referenced_files(t)
    for path in referenced:
        check(os.path.exists(path), "exp.%s: %s is referenced but gone" % (name, path))
    on_disk = set()
    for root, _dirs, files in os.walk(table_dir):
        for f in files:
            if f.endswith((".parquet", ".avro", ".puffin")):
                on_disk.add(os.path.join(root, f))
    left = sorted(p for p in on_disk if os.path.abspath(p) not in
                  {os.path.abspath(r) for r in referenced})
    check(not left, "exp.%s: files nothing references: %s" % (name, left))
    md_files = [f for f in os.listdir(os.path.join(table_dir, "metadata"))
                if f.endswith(".metadata.json")]
    if doc.get("properties", {}).get(
            "write.metadata.delete-after-commit.enabled") == "true":
        check(
            len(md_files) == expect["metadata_log"] + 1,
            "exp.%s: %d metadata files with delete-after-commit" % (name, len(md_files)),
        )
    return {"name": "exp." + name, "rows": len(want), "snapshots": len(snaps),
            "files": len(referenced), "metadata_files": len(md_files)}


# ── partition spec evolution ────────────────────────────────────────────────
# `evo.*`: ids 0..5 written under identity(region) (spec 0), then `region`
# removed and day(ts) + bucket[4](id) added (spec 1), then the rest.
EVO_STEP_1 = "remove region; add day(ts), bucket[4](id)"
EVO_STEP_2 = "add identity(region) back; remove ts_day"
ALL18 = list(range(18))
EVO_CASES = {
    "spec_v2": {"ids": ALL18, "steps": [EVO_STEP_1, EVO_STEP_2]},
    "spec_v3": {"ids": ALL18, "steps": [EVO_STEP_1, EVO_STEP_2]},
    "mor_v2": {"ids": [i for i in ALL18 if i not in (5, 8)], "steps": [EVO_STEP_1]},
    "mor_v3": {"ids": [i for i in ALL18 if i not in (5, 8)], "steps": [EVO_STEP_1]},
    "cow_v2": {"ids": [i for i in ALL18 if i not in (5, 8)], "steps": [EVO_STEP_1]},
    "cow_v3": {"ids": [i for i in ALL18 if i not in (5, 8)], "steps": [EVO_STEP_1]},
    "ovw_v2": {"ids": list(range(8, 18)) + [100, 101, 102], "steps": [EVO_STEP_1]},
    "exp_v2": {"ids": [i for i in ALL18 if i not in (5, 8)], "steps": [EVO_STEP_1],
               "snapshots": 1},
}
EVO_FILTERS = {
    "region_eu": (("EqualTo", "region", "eu"), lambda i: row_for(i)[0] == "eu"),
    "ts_early": (
        ("LessThan", "ts", "2024-01-02T00:00:00"),
        lambda i: row_for(i)[2] < (DAY_2024_01_01 + 1) * MICROS_PER_DAY,
    ),
    "id_7": (("EqualTo", "id", 7), lambda i: i == 7),
}


def _expr(spec):
    from pyiceberg import expressions

    op, name, value = spec
    return getattr(expressions, op)(name, value)


def _spec_layout(metadata):
    return (
        metadata.default_spec_id,
        metadata.last_partition_id,
        [
            (s.spec_id, [(f.source_id, f.field_id, str(f.transform), f.name)
                         for f in s.fields])
            for s in metadata.partition_specs
        ],
    )


_SPEC_ORACLES = {}


def pyiceberg_spec_oracle(steps):
    """The specs PyIceberg's own `update_spec` commits for `steps`, on a
    scratch v2 table with the same schema and starting spec. Format v2: the
    v3 tables follow Java, which brings an old field id back on v3 as on v2
    (PyIceberg 0.11.1 only on v2, and it cannot write v3 at all)."""
    key = tuple(steps)
    if key in _SPEC_ORACLES:
        return _SPEC_ORACLES[key]
    import tempfile

    from pyiceberg.catalog.sql import SqlCatalog
    from pyiceberg.partitioning import PartitionField, PartitionSpec
    from pyiceberg.schema import Schema
    from pyiceberg.transforms import BucketTransform, DayTransform, IdentityTransform
    from pyiceberg.types import (BooleanType, DoubleType, LongType, NestedField,
                                 StringType, TimestampType)

    d = tempfile.mkdtemp()
    cat = SqlCatalog("oracle", uri="sqlite:///%s/c.db" % d, warehouse="file://" + d)
    cat.create_namespace("o")
    schema = Schema(
        NestedField(1, "id", LongType(), required=True),
        NestedField(2, "region", StringType(), required=True),
        NestedField(3, "amount", DoubleType(), required=False),
        NestedField(4, "ts", TimestampType(), required=False),
        NestedField(5, "ok", BooleanType(), required=False),
    )
    t = cat.create_table(
        "o.t", schema,
        partition_spec=PartitionSpec(PartitionField(2, 1000, IdentityTransform(), "region")),
    )
    for step in steps:
        with t.update_spec() as u:
            if step == EVO_STEP_1:
                u.remove_field("region")
                u.add_field("ts", DayTransform())
                u.add_field("id", BucketTransform(4))
            else:
                u.add_field("region", IdentityTransform())
                u.remove_field("ts_day")
        t = cat.load_table("o.t")
    _SPEC_ORACLES[key] = _spec_layout(t.metadata)
    cat.close()
    return _SPEC_ORACLES[key]


def _strip(p):
    return p[len("file://"):] if p.startswith("file://") else p


def _partition_check(name, t):
    """Every live data file's partition tuple, under the spec its manifest
    names, is what PyIceberg's transforms give for each of its rows."""
    import pyarrow.parquet as pq

    schema = t.schema()
    specs = t.specs()
    files = 0
    for task in t.scan().plan_files():
        df = task.file
        spec = specs[df.spec_id]
        check(len(df.partition) == len(spec.fields),
              "evo.%s: %s has %d partition values under spec %d" % (
                  name, df.file_path, len(df.partition), df.spec_id))
        tbl = pq.read_table(_strip(df.file_path))
        want = None
        for f in spec.fields:
            src = schema.find_field(f.source_id)
            col = tbl.column(src.name)
            if col.type.equals(__import__("pyarrow").timestamp("us")):
                col = col.cast("int64")
            fn = f.transform.transform(src.field_type)
            got = {fn(v) for v in col.to_pylist()}
            check(len(got) == 1, "evo.%s: %s mixes partitions %s" % (name, df.file_path, got))
            want = (want or ()) + (got.pop(),)
        have = tuple(df.partition[i] for i in range(len(spec.fields)))
        check(have == (want or ()),
              "evo.%s: %s partition %r, PyIceberg's transforms give %r" % (
                  name, df.file_path, have, want))
        files += 1
    return files


def _summary_check(name, t):
    """Each manifest is of one spec, and its partition summaries bound the
    partition values of the files in it."""
    from pyiceberg.conversions import from_bytes

    schema = t.schema()
    specs = t.specs()
    seen = set()
    for mf in t.current_snapshot().manifests(t.io):
        spec = specs[mf.partition_spec_id]
        seen.add(mf.partition_spec_id)
        ptype = spec.partition_type(schema)
        entries = mf.fetch_manifest_entry(t.io, discard_deleted=False)
        check(len(mf.partitions or []) == len(spec.fields),
              "evo.%s: manifest of spec %d has %d summaries" % (
                  name, mf.partition_spec_id, len(mf.partitions or [])))
        for i, summary in enumerate(mf.partitions or []):
            values = [e.data_file.partition[i] for e in entries
                      if e.data_file.partition[i] is not None]
            if not values:
                continue
            ftype = ptype.fields[i].field_type
            lo = from_bytes(ftype, summary.lower_bound)
            hi = from_bytes(ftype, summary.upper_bound)
            check(lo <= min(values) and max(values) <= hi,
                  "evo.%s: summary %d [%r, %r] does not bound %r" % (
                      name, i, lo, hi, values))
    return sorted(seen)


def verify_evolved_table(name, table_dir, con, case, plans):
    from pyiceberg.table import StaticTable

    meta = latest_metadata(table_dir)
    t = StaticTable.from_metadata("file://" + meta)
    want = rows_of(case["ids"])
    compare("evo.%s/pyiceberg" % name, pyiceberg_rows(t), want)
    facts = {"name": "evo." + name, "rows": len(want)}
    if con is not None:
        try:
            compare("evo.%s/duckdb" % name, duckdb_rows(con, meta), want)
            facts["duckdb_rows"] = len(want)
        except Failure:
            raise
        except Exception as e:
            facts["duckdb_error"] = str(e).split("\n")[0]

    oracle = pyiceberg_spec_oracle(case["steps"])
    got = _spec_layout(t.metadata)
    check(got == oracle, "evo.%s: specs %r, PyIceberg commits %r" % (name, got, oracle))
    if "snapshots" in case:
        check(len(t.metadata.snapshots) == case["snapshots"],
              "evo.%s: %d snapshots" % (name, len(t.metadata.snapshots)))

    for key, (expr, keep) in EVO_FILTERS.items():
        ids = sorted(i for i in case["ids"] if keep(i))
        scan = t.scan(row_filter=_expr(expr))
        rows = sorted(r["id"] for r in scan.to_arrow().to_pylist())
        check(rows == ids, "evo.%s/%s: PyIceberg reads ids %s, wrote %s" % (
            name, key, rows, ids))
        theirs = sorted(_strip(task.file.file_path) for task in scan.plan_files())
        ours = sorted(_strip(p) for p in plans[key])
        check(theirs == ours, "evo.%s/%s: we plan %s, PyIceberg plans %s" % (
            name, key, ours, theirs))
        if con is not None and "duckdb_rows" in facts:
            sql = {"region_eu": "region = 'eu'",
                   "ts_early": "ts < TIMESTAMP '2024-01-02 00:00:00'",
                   "id_7": "id = 7"}[key]
            d = sorted(r[0] for r in con.execute(
                "SELECT id FROM iceberg_scan(?) WHERE " + sql, [meta]).fetchall())
            check(d == ids, "evo.%s/%s: DuckDB reads ids %s" % (name, key, d))
    facts["files"] = _partition_check(name, t)
    facts["manifest_specs"] = _summary_check(name, t)
    return facts


# ── branches and tags ───────────────────────────────────────────────────────
# `refs.refs_v<n>`: what `write_ref_tables` in tools/write_tables.mojo did,
# as the rows each ref must hold. S1 is ids 0..5, S2 0..11 and S3 0..17 on
# main; `audit` branched at S2, appended 100..102, deleted 1 and 101 and
# overwrote `id < 3` with 200, 201; `dyn` was created from S2 by a dynamic
# partition overwrite with 300 (eu) and 301 (us), so the eu and us rows of S2
# are gone from it.
DAY_MS = 86_400_000
_AUDIT = [i for i in range(3, 12)] + [100, 102, 200, 201]
REF_PLAN = {
    "main": ("branch", list(range(18))),
    "old": ("branch", list(range(18))),
    "t_first": ("tag", list(range(6))),
    "audit": ("branch", _AUDIT),
    "t_audit": ("tag", _AUDIT),
    "dyn": ("branch", [2, 3, 4, 7, 8, 9, 300, 301]),
}


def _ref_facts(refs):
    return {
        name: (str(r.snapshot_ref_type), r.max_ref_age_ms,
               r.max_snapshot_age_ms, r.min_snapshots_to_keep)
        for name, r in refs.items()
    }


_REF_ORACLE = []


def pyiceberg_ref_oracle():
    """The refs PyIceberg's own `manage_snapshots()` commits for the calls
    `write_ref_tables` made, on a scratch table of its own: types and
    retention (the snapshot ids are the table's, checked by rows)."""
    if _REF_ORACLE:
        return _REF_ORACLE[0]
    import tempfile

    import pyarrow as pa
    from pyiceberg.catalog.sql import SqlCatalog

    d = tempfile.mkdtemp()
    cat = SqlCatalog("oracle", uri="sqlite:///%s/c.db" % d, warehouse="file://" + d)
    cat.create_namespace("o")
    t = cat.create_table("o.t", pa.schema([("id", pa.int64())]))
    t.append(pa.table({"id": pa.array([1], pa.int64())}))
    s = t.current_snapshot().snapshot_id
    with t.manage_snapshots() as ms:
        ms.create_tag(s, "t_first", max_ref_age_ms=30 * DAY_MS)
        ms.create_branch(s, "audit", max_ref_age_ms=10 * DAY_MS,
                         min_snapshots_to_keep=2)
        ms.create_branch(s, "dyn")
        ms.create_branch(s, "old")
        ms.create_tag(s, "t_audit")
    t = cat.load_table("o.t")
    _REF_ORACLE.append(_ref_facts(t.refs()))
    cat.close()
    return _REF_ORACLE[0]


def _ref_ids(t, name):
    return sorted(r["id"] for r in t.scan(selected_fields=("id",)).use_ref(name)
                  .to_arrow().to_pylist())


def verify_ref_table(name, table_dir, con):
    """A table with branches and tags we made: PyIceberg sees every ref as
    its own `manage_snapshots` would have made it and reads each one's rows;
    DuckDB reads the table; only main's snapshots are logged; the expiry left
    what every ref reaches and nothing else."""
    from pyiceberg.table import StaticTable

    meta = latest_metadata(table_dir)
    t = StaticTable.from_metadata("file://" + meta)
    refs = t.refs()
    check(sorted(refs) == sorted(REF_PLAN),
          "refs.%s: refs %s, expected %s" % (name, sorted(refs), sorted(REF_PLAN)))
    oracle = pyiceberg_ref_oracle()
    got = _ref_facts(refs)
    for ref in REF_PLAN:
        check(got[ref] == oracle[ref],
              "refs.%s: %s is %r, PyIceberg commits %r" % (name, ref, got[ref], oracle[ref]))
        kind, ids = REF_PLAN[ref]
        check(str(refs[ref].snapshot_ref_type) == kind,
              "refs.%s: %s is a %s" % (name, ref, refs[ref].snapshot_ref_type))
        rows = _ref_ids(t, ref)
        check(rows == sorted(ids),
              "refs.%s: PyIceberg reads %s as %s, wrote %s" % (name, ref, rows, sorted(ids)))
    by_id = {s.snapshot_id: s for s in t.metadata.snapshots}
    check(t.metadata.current_snapshot_id == refs["main"].snapshot_id,
          "refs.%s: the current snapshot is not main's head" % name)
    check(refs["old"].snapshot_id == refs["main"].snapshot_id,
          "refs.%s: old was not fast-forwarded to main" % name)
    check(refs["t_audit"].snapshot_id == refs["audit"].snapshot_id,
          "refs.%s: t_audit is not audit's head" % name)
    # S1 survives the expiry for `t_first` alone: main's ancestors from it
    # onwards (S2) are gone, and it is the root.
    first = by_id[refs["t_first"].snapshot_id]
    check(first.parent_snapshot_id is None, "refs.%s: t_first is not the root" % name)
    check(len(t.metadata.snapshots) == 5,
          "refs.%s: %d snapshots, expected 5 (S1, two of audit's, dyn's, S3)"
          % (name, len(t.metadata.snapshots)))
    audit = by_id[refs["audit"].snapshot_id]
    check(audit.parent_snapshot_id in by_id,
          "refs.%s: audit kept fewer than its min-snapshots-to-keep" % name)
    check(by_id[audit.parent_snapshot_id].parent_snapshot_id not in by_id,
          "refs.%s: audit kept more than it needed" % name)
    check(audit.summary.operation.value == "overwrite",
          "refs.%s: audit's head is a %s" % (name, audit.summary.operation))
    check(by_id[audit.parent_snapshot_id].summary.operation.value == "delete",
          "refs.%s: audit's head's parent is not the delete" % name)
    mains = {refs["main"].snapshot_id, refs["t_first"].snapshot_id}
    for e in t.metadata.snapshot_log:
        check(e.snapshot_id in mains,
              "refs.%s: snapshot-log names %d, not a main snapshot" % (name, e.snapshot_id))
    referenced = _referenced_files(t)
    for path in referenced:
        check(os.path.exists(path), "refs.%s: %s is referenced but gone" % (name, path))
    on_disk = set()
    for root, _dirs, files in os.walk(table_dir):
        for f in files:
            if f.endswith((".parquet", ".avro", ".puffin")):
                on_disk.add(os.path.abspath(os.path.join(root, f)))
    left = sorted(on_disk - {os.path.abspath(r) for r in referenced})
    check(not left, "refs.%s: files nothing references: %s" % (name, left))

    facts = {"name": "refs." + name, "refs": len(refs),
             "snapshots": len(t.metadata.snapshots)}
    if con is not None:
        try:
            compare("refs.%s/duckdb" % name, duckdb_rows(con, meta),
                    rows_of(REF_PLAN["main"][1]))
            facts["duckdb_rows"] = len(REF_PLAN["main"][1])
        except Failure:
            raise
        except Exception as e:
            facts["duckdb_error"] = str(e).split("\n")[0]
        # Each ref's snapshot, where DuckDB's `snapshot_from_id` works.
        try:
            for ref, (_kind, ids) in REF_PLAN.items():
                d = sorted(r[0] for r in con.execute(
                    "SELECT id FROM iceberg_scan(?, snapshot_from_id => ?)",
                    [meta, refs[ref].snapshot_id]).fetchall())
                check(d == sorted(ids), "refs.%s: DuckDB reads %s as %s" % (name, ref, d))
            facts["duckdb_refs"] = len(REF_PLAN)
        except Failure:
            raise
        except Exception as e:
            facts["duckdb_refs_error"] = str(e).split("\n")[0]
    return facts


def _mojo(cli, *args):
    import subprocess

    out = subprocess.run([cli] + list(args), capture_output=True, text=True)
    if out.returncode != 0:
        raise Failure("iceberg-mojo %s: %s" % (" ".join(args), out.stderr.strip()))
    return out.stdout


def pyiceberg_refs_then_mojo(table_dir, cli):
    """PyIceberg tags main, branches from `t_first` with retention, appends
    to that branch and makes another branch by appending to it; the Mojo CLI
    must list those refs as PyIceberg does and read each ref's rows as
    PyIceberg reads them."""
    import datetime as dt

    import pyarrow as pa
    from pyiceberg.catalog.sql import SqlCatalog

    warehouse = os.path.dirname(os.path.dirname(table_dir))
    catalog = SqlCatalog("interop", **{
        "uri": "sqlite:///%s/interop.db" % warehouse,
        "warehouse": "file://%s" % warehouse,
    })
    try:
        catalog.create_namespace("refs")
    except Exception:
        pass
    ident = "refs." + os.path.basename(table_dir)
    try:
        catalog.drop_table(ident)
    except Exception:
        pass
    t = catalog.register_table(ident, "file://" + latest_metadata(table_dir))
    main = t.refs()["main"].snapshot_id
    first = t.refs()["t_first"].snapshot_id
    with t.manage_snapshots() as ms:
        ms.create_tag(main, "py_tag", max_ref_age_ms=5 * DAY_MS)
        ms.create_branch(first, "py_branch", max_ref_age_ms=9 * DAY_MS,
                         max_snapshot_age_ms=2 * DAY_MS, min_snapshots_to_keep=3)
    t = catalog.load_table(ident)

    def rows(ids):
        r = rows_of(ids)
        return pa.Table.from_pydict({
            "id": ids,
            "region": [r[i][0] for i in ids],
            "amount": [r[i][1] for i in ids],
            "ts": [dt.datetime(1970, 1, 1) + dt.timedelta(microseconds=r[i][2])
                   for i in ids],
            "ok": [r[i][3] for i in ids],
        }, schema=t.schema().as_arrow())

    t.append(rows([400, 401, 402]), branch="py_branch")
    t = catalog.load_table(ident)
    t.append(rows([500]), branch="py_new")
    t = catalog.load_table(ident)
    meta = t.metadata_location.replace("file://", "")
    theirs = {r["name"]: r for r in t.inspect.refs().to_pylist()}
    ours = {r["name"]: r for r in json.loads(_mojo(cli, "inspect", meta, "refs"))}
    check(sorted(ours) == sorted(theirs),
          "pyiceberg refs: we see %s, PyIceberg %s" % (sorted(ours), sorted(theirs)))
    for name, r in theirs.items():
        o = ours[name]
        for k in ("snapshot_id", "max_reference_age_in_ms", "min_snapshots_to_keep",
                  "max_snapshot_age_in_ms"):
            check(o[k] == r[k], "pyiceberg ref %s: our %s %r, PyIceberg's %r" % (
                name, k, o[k], r[k]))
        check(o["type"].lower() == str(r["type"]).lower(),
              "pyiceberg ref %s: we see a %s, PyIceberg a %s" % (name, o["type"], r["type"]))
        want = _ref_ids(t, name)
        got = sorted(int(line) for line in _mojo(
            cli, "cat", meta, "--ref", name, "--select", "id", "--format", "csv"
        ).splitlines()[1:] if line.strip())
        check(got == want, "pyiceberg ref %s: we read %s, PyIceberg %s" % (name, got, want))
    check(_ref_ids(t, "py_branch") == list(range(6)) + [400, 401, 402],
          "pyiceberg ref py_branch: PyIceberg reads %s" % _ref_ids(t, "py_branch"))
    return {"name": ident, "pyiceberg_refs": sorted(theirs), "metadata": meta}


def main():
    warehouse = os.path.abspath(sys.argv[1])
    do_append = "--append-with-pyiceberg" in sys.argv
    mojo_cli = None
    if "--mojo-cli" in sys.argv:
        mojo_cli = os.path.abspath(sys.argv[sys.argv.index("--mojo-cli") + 1])
    db = os.path.join(warehouse, "db")
    try:
        import duckdb

        con = duckdb.connect()
        con.execute("INSTALL iceberg")
        con.execute("LOAD iceberg")
    except Exception as e:
        print("duckdb unavailable (%s); PyIceberg only" % str(e).split("\n")[0])
        con = None

    want = expected_rows()
    report = []
    failures = []
    for name in sorted(os.listdir(db)):
        table_dir = os.path.join(db, name)
        if not os.path.isdir(os.path.join(table_dir, "metadata")):
            continue
        try:
            report.append(verify_table(name, table_dir, con, want))
            print("ok   %s" % name)
        except Failure as e:
            failures.append(str(e))
            print("FAIL %s: %s" % (name, e))
        except Exception as e:
            failures.append("%s: %s" % (name, e))
            print("FAIL %s: %s: %s" % (name, type(e).__name__, e))

    cases = delete_cases()
    delns = os.path.join(warehouse, "del")
    if os.path.isdir(delns):
        for name in sorted(os.listdir(delns)):
            table_dir = os.path.join(delns, name)
            if not os.path.isdir(os.path.join(table_dir, "metadata")):
                continue
            check_case = cases.get(name)
            if check_case is None:
                failures.append("del.%s: no expectation for this table" % name)
                print("FAIL del.%s: unexpected table" % name)
                continue
            try:
                report.append(
                    verify_delete_table(name, table_dir, con, check_case)
                )
                print("ok   del.%s" % name)
            except Failure as e:
                failures.append(str(e))
                print("FAIL del.%s: %s" % (name, e))
            except Exception as e:
                failures.append("del.%s: %s" % (name, e))
                print("FAIL del.%s: %s: %s" % (name, type(e).__name__, e))
        for name in sorted(cases):
            if not os.path.isdir(os.path.join(delns, name, "metadata")):
                failures.append("del.%s was never written" % name)
                print("FAIL del.%s: missing" % name)

    upd_cases = upsert_cases()
    updns = os.path.join(warehouse, "upd")
    for name in sorted(upd_cases):
        table_dir = os.path.join(updns, name)
        try:
            check(os.path.isdir(os.path.join(table_dir, "metadata")),
                  "upd.%s was never written" % name)
            report.append(
                verify_upsert_table(name, table_dir, con, upd_cases[name])
            )
            print("ok   upd.%s" % name)
        except Failure as e:
            failures.append(str(e))
            print("FAIL upd.%s: %s" % (name, e))
        except Exception as e:
            failures.append("upd.%s: %s" % (name, e))
            print("FAIL upd.%s: %s: %s" % (name, type(e).__name__, e))

    expns = os.path.join(warehouse, "exp")
    if os.path.isdir(expns):
        expected_exp = 0
        for name in sorted(os.listdir(expns)):
            if not name.endswith(".expect.json"):
                continue
            expected_exp += 1
            tname = name[: -len(".expect.json")]
            with open(os.path.join(expns, name)) as fh:
                expect = json.load(fh)
            try:
                report.append(
                    verify_expired_table(tname, os.path.join(expns, tname), con, expect)
                )
                print("ok   exp.%s" % tname)
            except Failure as e:
                failures.append(str(e))
                print("FAIL exp.%s: %s" % (tname, e))
            except Exception as e:
                failures.append("exp.%s: %s" % (tname, e))
                print("FAIL exp.%s: %s: %s" % (tname, type(e).__name__, e))
        if expected_exp < 5:
            failures.append("exp: %d expired tables, expected 5" % expected_exp)
    else:
        failures.append("exp: the expired tables were never written")

    nest = os.path.join(warehouse, "nest")
    rows_json = os.path.join(nest, "rows.json")
    if os.path.isdir(nest) and os.path.exists(rows_json):
        with open(rows_json) as fh:
            rows = json.load(fh)
        want = {r["id"]: {k: v for k, v in r.items() if k != "id"} for r in rows}
        try:
            reference = pyiceberg_nested_reference(warehouse, rows)
        except Exception as e:
            reference = (
                {"value_counts": {}, "null_value_counts": {}},
                set(),
                {"value_counts": {}, "null_value_counts": {}},
            )
            failures.append("pyiceberg nested reference: %s" % e)
            print("FAIL nested reference: %s: %s" % (type(e).__name__, e))
        for name in sorted(os.listdir(nest)):
            table_dir = os.path.join(nest, name)
            if not os.path.isdir(os.path.join(table_dir, "metadata")):
                continue
            try:
                report.append(
                    verify_nested_table(name, table_dir, con, want, reference)
                )
                print("ok   nest.%s" % name)
            except Failure as e:
                failures.append(str(e))
                print("FAIL nest.%s: %s" % (name, e))
            except Exception as e:
                failures.append("nest.%s: %s" % (name, e))
                print("FAIL nest.%s: %s: %s" % (name, type(e).__name__, e))

    # `lists.*`: list<primitive> columns built by ColumnBuilder, not JSON.
    lists = os.path.join(warehouse, "lists")
    rows_json = os.path.join(lists, "rows.json")
    if os.path.isdir(lists) and os.path.exists(rows_json):
        with open(rows_json) as fh:
            rows = json.load(fh)
        want = {r["id"]: {k: v for k, v in r.items() if k != "id"} for r in rows}
        names = sorted(
            n for n in os.listdir(lists)
            if os.path.isdir(os.path.join(lists, n, "metadata"))
        )
        if len(names) < 2:
            failures.append("lists: %d tables, expected 2" % len(names))
        reference = None
        for name in names:
            table_dir = os.path.join(lists, name)
            try:
                if reference is None:
                    reference = pyiceberg_reference_like(
                        warehouse, table_dir, rows, "lists"
                    )
                report.append(
                    verify_nested_table(
                        name, table_dir, con, want, reference, ns="lists"
                    )
                )
                print("ok   lists.%s" % name)
            except Failure as e:
                failures.append(str(e))
                print("FAIL lists.%s: %s" % (name, e))
            except Exception as e:
                failures.append("lists.%s: %s" % (name, e))
                print("FAIL lists.%s: %s: %s" % (name, type(e).__name__, e))
    else:
        failures.append("lists: the list tables were never written")

    evo = os.path.join(warehouse, "evo")
    if os.path.isdir(evo):
        for name in sorted(EVO_CASES):
            table_dir = os.path.join(evo, name)
            try:
                with open(os.path.join(evo, name + ".plans.json")) as fh:
                    plans = json.load(fh)
                report.append(
                    verify_evolved_table(name, table_dir, con, EVO_CASES[name], plans)
                )
                print("ok   evo.%s" % name)
            except Failure as e:
                failures.append(str(e))
                print("FAIL evo.%s: %s" % (name, e))
            except Exception as e:
                failures.append("evo.%s: %s" % (name, e))
                print("FAIL evo.%s: %s: %s" % (name, type(e).__name__, e))
    else:
        failures.append("evo: the spec-evolution tables were never written")

    refns = os.path.join(warehouse, "refs")
    ref_tables = ("refs_v2", "refs_v3")
    for name in ref_tables:
        table_dir = os.path.join(refns, name)
        try:
            check(os.path.isdir(os.path.join(table_dir, "metadata")),
                  "refs.%s was never written" % name)
            report.append(verify_ref_table(name, table_dir, con))
            print("ok   refs.%s" % name)
        except Failure as e:
            failures.append(str(e))
            print("FAIL refs.%s: %s" % (name, e))
        except Exception as e:
            failures.append("refs.%s: %s" % (name, e))
            print("FAIL refs.%s: %s: %s" % (name, type(e).__name__, e))

    if do_append and not failures:
        # PyIceberg must still be able to *write* to a table we deleted from.
        for name in ("mor_unpartitioned_v2", "cow_unpartitioned_v2"):
            table_dir = os.path.join(delns, name)
            try:
                meta = pyiceberg_append(table_dir, 300, 3, namespace="del")
                print("ok   pyiceberg appended to del.%s -> %s" % (name, meta))
                report.append({"name": "del." + name, "pyiceberg_append": meta})
            except Exception as e:
                failures.append("pyiceberg append to del.%s: %s" % (name, e))
                print("FAIL pyiceberg append to del.%s: %s" % (name, e))
        for name in ("unpartitioned_v2", "ident_v2"):
            table_dir = os.path.join(db, name)
            try:
                meta = pyiceberg_append(table_dir, 18, 6)
                print("ok   pyiceberg appended to %s -> %s" % (name, meta))
                report.append({"name": name, "pyiceberg_append": meta})
            except Exception as e:
                failures.append("pyiceberg append to %s: %s" % (name, e))
                print("FAIL pyiceberg append to %s: %s" % (name, e))
        # PyIceberg's refs, read by us. v2 only: PyIceberg cannot write v3.
        if mojo_cli is None:
            failures.append("pyiceberg refs: no --mojo-cli to read them with")
        else:
            try:
                facts = pyiceberg_refs_then_mojo(
                    os.path.join(refns, "refs_v2"), mojo_cli)
                print("ok   pyiceberg refs on refs.refs_v2 read back here: %s"
                      % ", ".join(facts["pyiceberg_refs"]))
                report.append(facts)
            except Exception as e:
                failures.append("pyiceberg refs: %s" % e)
                print("FAIL pyiceberg refs: %s: %s" % (type(e).__name__, e))

    with open(os.path.join(warehouse, "verify_report.json"), "w") as fh:
        json.dump({"tables": report, "failures": failures}, fh, indent=1)
    print(
        "\n%d tables verified, %d failures" % (len(report), len(failures))
    )
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
