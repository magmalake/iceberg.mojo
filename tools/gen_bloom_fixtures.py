#!/usr/bin/env python3
"""Write tests/fixtures/bloom/: data files with bloom filters from two
independent writers, pyarrow (parquet-cpp) and DuckDB, under the field ids of
the schema in tests/prune_test.mojo that reads them as an Iceberg table's.

Three row groups of 2,048 rows, 300 distinct values each and none shared.
DuckDB writes no smaller row group, and a filter only for a chunk it
dictionary-encodes; the pyarrow file has no dictionaries, so that nothing but
the filters can rule its row groups out.

    uv run --no-project --python 3.14 --with pyarrow==25.0.1 \
        --with duckdb==2.0.1 python tools/gen_bloom_fixtures.py
"""

import datetime
import os
import uuid

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

OUT = "tests/fixtures/bloom"
os.makedirs(OUT, exist_ok=True)

ROWS = 2048
# 7,919 is prime to 900, so the row groups' values interleave.
keys = [(i % 300 * 3 + g) * 7919 % 900 for g in range(3) for i in range(ROWS)]
groups = [set(keys[g * ROWS : (g + 1) * ROWS]) for g in range(3)]
assert not (groups[0] & groups[1] or groups[1] & groups[2] or groups[0] & groups[2])
day = datetime.date(2020, 1, 1)
stamp = datetime.datetime(2020, 1, 1)

COLUMNS = [
    ("l", pa.int64(), lambda k: k * 1_000_000_007 - 5),
    ("i", pa.int32(), lambda k: k * 79190 - 1000),
    ("f", pa.float32(), lambda k: k * 0.25 - 3),
    ("d", pa.float64(), lambda k: k * 0.1 - 3),
    ("s", pa.string(), lambda k: f"key-{k}" + "é" * (k % 9)),
    ("b", pa.binary(), lambda k: bytes([k % 256, 0, k // 256])),
    ("u", pa.binary(16), lambda k: uuid.uuid5(uuid.NAMESPACE_OID, str(k)).bytes),
    ("day", pa.date32(), lambda k: day + datetime.timedelta(days=k)),
    (
        "ts",
        pa.timestamp("us"),
        lambda k: stamp + datetime.timedelta(microseconds=k * 12345),
    ),
]
fields = [
    pa.field(name, t, metadata={b"PARQUET:field_id": str(n + 1).encode()})
    for n, (name, t, _) in enumerate(COLUMNS)
]
arrays = [
    pa.array([None if i % 17 == 5 else f(k) for i, k in enumerate(keys)], t)
    for _, t, f in COLUMNS
]
table = pa.table(arrays, schema=pa.schema(fields))
pq.write_table(
    table,
    f"{OUT}/pyarrow.parquet",
    row_group_size=ROWS,
    use_dictionary=False,
    bloom_filter_options={c: {"ndv": 300, "fpp": 0.01} for c in table.column_names},
)
con = duckdb.connect()
con.execute("SET threads = 1")
con.register("t", table)
ids = ", ".join(f"{name}: {n + 1}" for n, (name, _, _) in enumerate(COLUMNS))
con.execute(
    "COPY (SELECT * REPLACE (CAST(hex(u) AS UUID) AS u) FROM t) "
    f"TO '{OUT}/duckdb.parquet' "
    f"(FORMAT parquet, ROW_GROUP_SIZE {ROWS}, FIELD_IDS {{{ids}}})"
)
for name in ("pyarrow", "duckdb"):
    md = pq.ParquetFile(f"{OUT}/{name}.parquet").metadata
    n = sum(
        md.row_group(g).column(c).bloom_filter_offset is not None
        for g in range(md.num_row_groups)
        for c in range(md.num_columns)
    )
    assert (md.num_row_groups, n) == (3, 27), (md.num_row_groups, n)
    print(f"{name}: {md.created_by}, {n} filters")
