# Spark-written tables: provenance

Two tables written by Spark 4.1.4 with the Iceberg Spark runtime 1.12.0
(`iceberg-spark-runtime-4.1_2.13`) into a Hadoop catalog at
`/tmp/iceberg-spark-fixtures`, then copied here without the Hadoop `.crc`
files. Regenerate them with
`pixi run spark-oracle --fixtures tests/fixtures/spark`.
`tools/spark_oracle/spark_oracle.py` (`make_fixtures`) writes them.

| table | what Spark did |
|---|---|
| `variant_shredded/` | A v3 table `(id bigint, v variant, s struct<inner variant, n int>, l array<variant>)` with `write.parquet.shred-variants=true`. Spark appended two commits of five rows, one data file each, and then deleted `id = 3`, which wrote a deletion vector. Spark inferred a shredded `v` with `a`, `b`, `c.d`, `tags`, `m` and `z.deep[].k` paths. `s.inner` and `l` are not shredded, because Iceberg shreds only top-level variants. |
| `theta/` | A v2 table `(id long, s string, d date, dec decimal(9,2), u uuid)` with 10,000 rows in one file. Java created it, because Spark SQL cannot declare a uuid column. Spark filled it and ran `CALL system.compute_table_stats`. The `id` sketch is in estimation mode and uses Spark's Alpha algorithm. |

The metadata, manifests and statistics files hold absolute paths under
`/tmp/iceberg-spark-fixtures/spark`. `expected.json` records that prefix,
and the tests rebase it onto this directory. `expected.json` also holds what
Spark and Java read from the tables: the cells as Spark's `to_json` prints
them, and each column's `ndv` with the estimate, retained count and theta
that Java's DataSketches 6.2.0 decodes. The tests are in
`tests/iceberg_test.mojo`, under "Spark-written tables".
