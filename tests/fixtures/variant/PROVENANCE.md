# Shredded Variant data files — provenance

`case-045.parquet` and `case-134.parquet` are copied unmodified from
[apache/parquet-testing](https://github.com/apache/parquet-testing)
`shredded_variant/` at commit `c2530e407a50ccd9ccefa7292d45c88582c48865`,
under the Apache License 2.0 (the licence of this repository), by way of
parquet.mojo's `tests/fixtures/parquet-testing/`. They were written by
Iceberg's own Parquet writer (`writer.model.name = avro`) and carry Iceberg
field ids: `1 id int` (required) and `2 var variant`.

| file | case | rows |
|---|---|---|
| `case-045.parquet` | `testArrayWithNestedObject`: a shredded array, two of whose rows are not arrays at all | 4 |
| `case-134.parquet` | `testPartiallyShreddedObject`: fields `a` and `b` shredded, `d` left in `value` | 1 |

The test registers both as data files of a v3 table with a `variant` column
and reads them through a scan. The expected JSON in
`tests/iceberg_test.mojo` is what DuckDB 1.5.5 reads from the same files
(`SELECT id, var::JSON FROM 'case-045.parquet'`).
