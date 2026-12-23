#!/usr/bin/env python3
"""The bloom filters we write through `write.parquet.bloom-filter-*`, read by
somebody else.

* **DuckDB** probes them: `parquet_bloom_probe` on the data file must never
  exclude a row group that holds the value, for any of 200 values a column,
  and must exclude nearly every row group that does not. Two exceptions:
  DuckDB never excludes by a decimal's filter; and before 2.0 it hashes the
  escaped text of a BLOB literal, so that it drops rows that are there, from
  pyarrow's files as from ours. BLOB columns (`b`, and `u`, which a bare
  Parquet read takes for one) are left out for those versions.
* **DuckDB** (`iceberg_scan`) and **PyIceberg** read the table under the same
  `=` filters and must find the row. PyIceberg reads with pyarrow, which does
  not consult bloom filters: for it the filters only have to do no harm.
* **pyarrow** reads the footer: every filter has an offset and a length, and
  `d9` and `ok`, which must have none, have none.

    verify_bloom.py <table-dir>
"""

import glob
import os
import sys

import duckdb
import pyarrow.parquet as pq
from pyiceberg.expressions import EqualTo
from pyiceberg.table import StaticTable

ROWS, GROUP = 3000, 1000
NONE = {"d9", "ok"}

root = sys.argv[1]
metadata = sorted(glob.glob(os.path.join(root, "metadata", "*.metadata.json")))[-1]
(path,) = glob.glob(os.path.join(root, "data", "*.parquet"))
failures = []

f = pq.ParquetFile(path)
columns = f.schema_arrow.names
for g in range(f.metadata.num_row_groups):
    for c, name in enumerate(columns):
        col = f.metadata.row_group(g).column(c)
        has = col.bloom_filter_offset is not None
        if has != (name not in NONE) or has != bool(col.bloom_filter_length):
            failures.append(f"{name}: filter in row group {g}: {has}")

con = duckdb.connect()
con.execute("INSTALL iceberg; LOAD iceberg")
con.execute("SET TimeZone = 'UTC'")
types = {
    r[0]: r[1] for r in con.execute(f"DESCRIBE SELECT * FROM '{path}'").fetchall()
}
rows = con.execute(
    f"SELECT {', '.join(f'{c}::VARCHAR' for c in columns)} FROM '{path}'"
).fetchall()
held = lost = right = wrong = 0
blobs_work = int(duckdb.__version__.split(".")[0]) >= 2
probed = []
for c, name in enumerate(columns):
    if name in NONE or (types[name] == "BLOB" and not blobs_work):
        continue
    probed.append(name)
    for i in range(0, ROWS, 15):
        v = rows[i][c]
        if v is None:
            continue
        literal = "'" + v.replace("'", "''") + f"'::{types[name]}"
        for g, excluded in con.execute(
            "SELECT row_group_id, bloom_filter_excludes FROM "
            f"parquet_bloom_probe('{path}', '{name}', {literal})"
        ).fetchall():
            # `day` repeats across row groups.
            there = any(r[c] == v for r in rows[g * GROUP : (g + 1) * GROUP])
            held += there
            lost += there and excluded
            if not types[name].startswith("DECIMAL"):
                right += not there and excluded
                wrong += not there and not excluded
if lost or held < 1500:
    failures.append(f"DuckDB excludes {lost} of {held} values that are there")
if wrong > 0.03 * (right + wrong):
    failures.append(f"DuckDB excludes only {right} of {right + wrong} absent ones")

table = StaticTable.from_metadata(metadata)
want = table.scan().to_arrow()
found = 0
for name in columns:
    if name in NONE or (name == "b" and not blobs_work):
        continue
    for i in (0, 1500, 2999):
        v = want.column(name)[i].as_py()
        if v is None:
            continue
        n = sum(x == v for x in want.column(name).to_pylist())
        literal = "'" + rows[i][columns.index(name)] + f"'::{types[name]}"
        (duck,) = con.execute(
            f"SELECT count(*) FROM iceberg_scan('{metadata}') "
            f"WHERE {name} = {literal}"
        ).fetchone()
        ice = table.scan(row_filter=EqualTo(name, v)).to_arrow().num_rows
        found += 1
        if (duck, ice) != (n, n):
            failures.append(f"{name} = {v}: DuckDB {duck}, PyIceberg {ice}, not {n}")

print(
    f"   DuckDB {duckdb.__version__}: {held} values of {', '.join(probed)} found in our filters, "
    f"{right} of {right + wrong} absent ones excluded; {found} filtered reads "
    "agree with PyIceberg"
)
for x in failures[:30]:
    print("FAIL", x)
sys.exit(1 if failures else 0)
