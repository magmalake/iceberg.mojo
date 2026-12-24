# iceberg.mojo

[![mojoshelf](https://mojoshelf.org/badge/iceberg-mojo.svg)](https://mojoshelf.org/tins/iceberg-mojo) [![mojo nightly](https://mojoshelf.org/badge/iceberg-mojo/nightly.svg)](https://mojoshelf.org/tins/iceberg-mojo) [![Used by](https://mojourney.dev/badge/magmalake/iceberg.mojo/used-by.svg)](https://mojourney.dev/repos/magmalake/iceberg.mojo#used-by) [![Mojo version](https://mojourney.dev/badge/magmalake/iceberg.mojo/mojo.svg)](https://mojourney.dev/repos/magmalake/iceberg.mojo)

> Part of [**magmalake**](https://magmalake.org) — data lake building blocks in Mojo.

Native, pure-Mojo **Apache Iceberg**: read a table's `metadata.json`, pick a
snapshot, decode its manifests, plan a scan, and **read the rows** — deletes
applied, filters evaluated, projection resolved by field id, **structs, lists
and maps included** — then **write**:
create a table, append to it, delete rows from it (copy-on-write, or
merge-on-read with real deletion vectors), overwrite it, and expire what is no
longer reachable. Manifests, snapshots and optimistic commits included. Over
local files, S3, GCS, Azure or plain HTTP, from a filesystem layout or a live
REST catalog. No JVM, no Python, no Rust.

```mojo
from iceberg.catalog.rest import RestCatalog, RestCatalogConfig

var config = RestCatalogConfig("https://catalog.example.com")
config.with_token(token)
config.vend_credentials = True

var catalog = RestCatalog(config^, FileIO.local())
catalog.connect()

var rows = (
    catalog.load_table("db", "orders")
    .scan()
    .filter('["and",[">","id",2],["=","region","eu"]]')
    .select(["id", "region", "amount"])
    .to_table()
)
print(rows.to_csv())
```

And the write side:

```mojo
var table = catalog.create_table("db", "orders", schema, spec)

var tx = table.new_append()
tx.add(batch)                       # an Arrow RecordBatch
_ = tx.commit()                     # manifest, manifest list, snapshot, commit

_ = table.delete_where('["<","id",100]')          # copy-on-write by default
_ = table.overwrite([batch], '["=","region","eu"]')
_ = table.dynamic_partition_overwrite([batch])    # only the partitions it hits
_ = table.update('["=","region","eu"]', '{"amount":0}')  # UPDATE ... SET ... WHERE
_ = table.merge(batch, ["id"])                    # upsert on the key columns
_ = table.expire_snapshots(keep_last=5)           # and the files nobody needs
```

```console
$ iceberg-mojo cat s3://warehouse/db/orders --filter '["=","region","eu"]' --limit 5
$ iceberg-mojo cat --rest https://catalog --table db.orders --token $TOKEN
```

## The stack

**Native reads and native writes.** Scans decode Parquet through parquet.mojo
and come out as Arrow; writes push Parquet, Avro and Puffin back through the
same tins and commit against a filesystem layout or a REST catalog. Nothing
here calls out to another implementation — the
[iceberg-rs.mojo](https://github.com/magmalake/iceberg-rs.mojo) bridge over
iceberg-rust is still a useful second opinion in the test fixtures, but **no
operation needs it any more**.

| Operation | How | Checked by |
|---|---|---|
| `create_table` | filesystem or REST `createTable` | PyIceberg, DuckDB |
| `new_append()` / `append` | new manifest, parent's carried by reference | PyIceberg, DuckDB, fastavro |
| `delete_where` — copy-on-write | affected files rewritten, originals `DELETED` | PyIceberg, DuckDB |
| `delete_where` — merge-on-read, v3 | one Puffin **deletion vector** per data file | PyIceberg, DuckDB, pyiceberg's Puffin reader + zlib CRC |
| `delete_where` — merge-on-read, v2 | **position delete files**, sorted `(file_path, pos)` | PyIceberg, DuckDB |
| metadata delete | files whose every row matches are removed unread | PyIceberg, DuckDB |
| `delete_by_equality` (v2) | an **equality delete file** and its `equality_ids` | **DuckDB** (PyIceberg refuses to plan them) |
| `overwrite(batches, filter?)` | copy-on-write delete + append, one snapshot | PyIceberg, DuckDB |
| `dynamic_partition_overwrite` | replaces exactly the partitions the rows land in | PyIceberg, DuckDB |
| `update(filter, assignments)` — both modes | matched rows rewritten with new values, or deleted in place and appended | PyIceberg, DuckDB, pyarrow (`_row_id`) |
| `merge(batch, on)` — both modes | upsert: matched rows replaced, the rest appended | PyIceberg, DuckDB, pyarrow (`_row_id`) |
| `expire_snapshots` | prunes snapshots, then unreachable files | itself, file by file |
| `remove_orphan_files` | deletes old files nothing in the metadata references; dry run by default | itself, PyIceberg, DuckDB |
| nested columns, read and written | struct / list / map, sub-field projection, nested predicates, `identity(addr.city)` | PyIceberg, DuckDB, pyarrow over the C Data Interface |

Everything under this line is another magmalake tin, consumed by source path.
iceberg.mojo is the part that knows what Iceberg *means*; the tins below know
what the bytes mean.

```
                         ┌──────────────────────────────┐
                         │        iceberg.mojo          │
                         │  metadata · snapshots        │
                         │  transforms · expressions    │
                         │  manifests · scan planning   │
                         │  puffin · reads · kernels    │
                         │  writes · commits · catalogs │
                         └───┬─────────┬─────────┬──────┘
        manifests (Avro, r/w)│         │         │data files (Parquet, r/w)
                             │         │         │
        ┌────────────────────▼──┐   ┌──▼─────────▼──────────┐
        │      avro.mojo        │   │     parquet.mojo      │
        │  OCF, field ids       │   │  pages, encodings,    │
        │  deflate/snappy/zstd  │   │  Arrow C Data, writer │
        └───────────────────────┘   └──┬─────────┬────────┬─┘
                                       │         │        │
                              ┌────────▼───┐ ┌───▼────┐ ┌─▼─────────┐
                              │thrift.mojo │ │ snappy │ │  hashes   │
                              │  footers   │ │ .mojo  │ │  .mojo    │
                              └────────────┘ └────────┘ └───────────┘
    deletion vectors                              codecs (FFI)
        ┌───────────────┐                    ┌──────────┬──────────┐
        │ roaring.mojo  │                    │zstd.mojo │ lz4.mojo │
        │ Bitmap64, DV  │                    └──────────┴──────────┘
        └───────────────┘
    cores
        ┌───────────────┐
        │ threads.mojo  │
        │ parallel_for  │
        └───────────────┘
    storage and transport
        ┌──────────────────────────────────────────────────────────┐
        │                    objectstore.mojo                      │
        │  FileIOResolver · local · http · s3 (SigV4) · gcs · azure │
        │  HttpClient over libcurl — the REST catalog's socket      │
        └──────────────────────────────────────────────────────────┘
```

`hashes.mojo` supplies the murmur3 that `bucket[N]` is *defined* in terms of;
`roaring.mojo` decodes the deletion-vector bitmap and checks its CRC;
`objectstore.mojo` (0.2.0: pooled connections, retries with backoff, S3
multipart, range coalescing) turns a location into bytes and supplies the HTTP
client an Iceberg REST catalog needs, because no Mojo HTTP package resolves
from conda.
The ZSTD and LZ4 codecs are needed because real Iceberg writers use them: of
the 271 column chunks in this repo's own fixtures, **97 are ZSTD**.
`threads.mojo` is what `ScanOptions.num_workers` spends: file scan tasks are
shared-nothing, so a scan over many files is the obvious place for a second
core — and when a scan touches too few files to use the budget, the remainder
goes to parquet.mojo's own workers, which decode row groups and column chunks
inside one file.

## Status

Every gate below was **measured**, by `pixi run test`, against fixtures
produced by three independent reference implementations: iceberg-rust 0.10.1
(through [iceberg-rs.mojo](https://github.com/magmalake/iceberg-rs.mojo)),
PyIceberg 0.11.1, and DuckDB 1.5.5's `iceberg` extension. Nothing here is
self-checked — the expected values come from them, never from this code. See
[`tests/fixtures/PROVENANCE.md`](tests/fixtures/PROVENANCE.md).

| Gate | Oracle | Result |
|---|---|---|
| **(a)** Rows returned by `to_table()`, all columns, nulls included | PyIceberg | ✅ **65 / 65 cases** (11 tables × 6 filters, less the one PyIceberg refuses), **224 rows**, compared cell-exactly |
| **(a′)** The same rows, unfiltered | DuckDB `iceberg_scan` | ✅ **12 / 12 tables**, **75 rows** |
| **(a″)** Nested rows — struct, list and map — filter by filter | **DuckDB** (PyIceberg cannot project a list or a map) | ✅ **18 / 18 cases** (3 tables × 6 filters), **74 rows** |
| **(a‴)** Sub-field projection: `select(["addr.city", "id"])` | PyIceberg | ✅ **7 / 7 projections**, the struct holding exactly the fields asked for |
| **(b)** Position deletes: deleted rows absent, counts match | PyIceberg | ✅ ids 1, 2, 5 survive of 5 written |
| **(c)** Equality deletes, incl. `null` matching `null` | **DuckDB** (PyIceberg refuses the table) | ✅ ids 1, 3, 4 survive of 6 written |
| **(d)** Deletion vectors, format v3, Puffin | **PyIceberg and DuckDB** | ✅ ids 1, 2, 5, 6 survive of 6 written; both agree |
| **(e)** Schema evolution: renamed, promoted, added columns | PyIceberg | ✅ `label` (renamed), `cnt` = 5 000 000 000 (`int`→`long`), `extra` null before it existed |
| **(f)** `s3://` end to end, eager and lazy IO | itself, vs the local read | ✅ **4 tables, 23 rows**, identical; MinIO verifies the SigV4 signatures |
| **(f′)** REST catalog, live over HTTP | itself, vs the local read | ✅ **7 tables**: 42 plans and every row identical |
| **(g)** `plan_files()` — planned data files and their deletes | PyIceberg + iceberg-rust | ✅ **48 / 48** vs PyIceberg, **47 / 48** vs iceberg-rust (see below) |
| **(h)** Table metadata parses and round-trips, field by field | both | ✅ **8 / 8 tables** |
| **(i)** Snapshot selection — current, by id, by ref, as-of | both | ✅ **24 / 24 snapshots** |
| **(j)** Partition transforms | PyIceberg + Appendix B | ✅ **252 / 252 vectors**, 87 also checking the raw 32-bit hash |
| **(k)** Manifests decode with inherited sequence numbers | the manifest lists themselves | ✅ **38 entries**, 36 inherited and 2 explicit |
| **(l)** Puffin footer vs the manifest's `content_offset` | the spec's "must exactly match" | ✅ 2 / 2 blobs |
| **(m′)** Nested schema evolution — a field added, renamed and promoted **inside a struct** | PyIceberg | ✅ `addr.country` null in the older file, `addr.city`→`addr.town` found by id, `addr.zip` `int`→`long` reading 7 000 000 000 |
| **(m″)** A partition field whose `source-id` is a nested leaf, `identity(addr.city)` | PyIceberg | ✅ written *and* read; the partition filter prunes files on the nested leaf |
| **(m‴)** Column defaults **we set** (v3) — `initial-default` and `write-default` | PyIceberg, against the spec's JSON examples | ✅ **14 primitive types** and a field inside a struct: both defaults parse to the spec's values; rows written before the columns existed read the `initial-default`, rows we appended without them hold the `write-default` |
| **(m)** Column projection rules 2–5 — partition value, name mapping, `initial-default`, null | the spec | ✅ each reached by giving the reader a schema whose ids the file does not have |
| **(n)** Tables **we write** — rows, snapshots, partition values, statistics | PyIceberg **and** DuckDB | ✅ **10 / 10 tables** (5 partition shapes × v2/v3), 18 rows each, cell-exact both ways |
| **(o)** Row lineage on tables we write | **fastavro** + the v3 spec's rules | ✅ manifest-list `first_row_id`s tile `0..next-row-id` on all 5 shapes; data files inherit (null), as the spec requires. PyIceberg cannot check this — see below |
| **(p)** PyIceberg **appends to a table we created**, and we read the result | PyIceberg | ✅ 2 tables, 18 + 6 = 24 rows, `_row_id` still intact |
| **(q)** REST commit — requirements, 409 retry, `Idempotency-Key` replay, 5xx → `CommitStateUnknown` | the REST spec, against a mock that checks | ✅ v2 and v3 create + append; a rigged 409 retried; a rigged applied-then-500 recovered by the key, landing **one** snapshot; a server that will not deduplicate reported as unknown state |
| **(q′)** Glue catalog — ours and PyIceberg's `GlueCatalog` on the same tables, in turn | PyIceberg 0.11.1 + boto3, against a local Glue mock that verifies every SigV4 signature and enforces `VersionId` (**not AWS**) | ✅ each reads the other's tables cell-exact; three commits by two implementations through one `VersionId` chain; 14 Glue columns identical to PyIceberg's; and, against the mock alone, a stale `VersionId` refused, a rigged conflict retried, a rigged applied-then-500 reported as `CommitStateUnknown` |
| **(r)** `s3://` write end to end | itself, read back | ✅ create, 2 appends, 12 rows, partition pruning; MinIO verifies every signature |
| **(s)** Tables **we delete from and overwrite** — rows, snapshots, summaries | PyIceberg **and** DuckDB | ✅ **22 / 22 tables**: merge-on-read and copy-on-write deletes across unpartitioned / identity / bucket[4] / day at v2 and v3, a second delete that merges a vector, a filtered and an unfiltered overwrite, two dynamic partition overwrites, one equality delete — cell-exact both ways |
| **(s′)** Tables whose **partition spec we changed** between appends — specs, rows, filtered rows, planned files, partition tuples | PyIceberg **and** DuckDB | ✅ **8 / 8 tables** (three specs at v2 and v3; merge-on-read and copy-on-write deletes, a filtered overwrite and an expiry across two specs): specs equal to what PyIceberg's `update_spec` commits, rows and 3 filters each read alike both ways, the files we plan the files PyIceberg plans, and every file's partition tuple PyIceberg's transforms of its rows |
| **(s″)** We read a table **PyIceberg** changed the partition spec of | PyIceberg | ✅ 4 filters (none, the old partition source, both new ones): the rows PyIceberg reads and the files it plans |
| **(t)** The **deletion vectors we write** | pyiceberg's own Puffin reader, and zlib for the CRC | ✅ every blob's length, `D1 D3 39 64` magic and CRC-32 checked here; the bitmap decoded by PyIceberg, and every position it names is a row that vanished |
| **(u)** The **position delete files we write** (v2) | pyarrow + the spec | ✅ sorted by `(file_path, pos)` under ids 2147483546 / 2147483545; every pair points at a row that vanished |
| **(v)** Manifest maintenance on a delete | fastavro | ✅ every `EXISTING`/`DELETED` entry carries its own `sequence_number`, `file_sequence_number` and (v3) `first_row_id`; every `ADDED` entry leaves them null; no manifest with nothing live survives |
| **(w)** PyIceberg **appends to a table we deleted from**, and we read the result | PyIceberg | ✅ 2 tables, 14 + 3 = 17 rows, our deletes still applied |
| **(x′)** Nested columns **we write** — rows, and per-leaf metrics | PyIceberg **and** DuckDB, against the JSON the writer was fed | ✅ **4 / 4 tables** (v2, v3, `identity(addr.city)`, `bucket[4](addr.zip)`), 12 rows each, cell-exact both ways; `value_counts` and `null_value_counts` for all **8 nested leaves** equal to the level records the rows imply |
| **(x″)** Delete and overwrite on a nested table | itself, cell by cell, before and after | ✅ a v3 **deletion vector** and a **copy-on-write rewrite** over struct + list + map columns leave every surviving row byte-identical; `overwrite`, `identity(addr.city)` and `bucket[4](addr.zip)` all round-trip |
| **(x‴)** `variant` columns **we write** (v3), and a variant table **DuckDB** wrote, read here | DuckDB 1.5.5 (`iceberg_scan` and `read_parquet`) and fastavro; PyIceberg 0.11.1 has no variant type and refuses the metadata | ✅ 3 tables of ours (top level, in a struct, as a list element; a deletion vector and a copy-on-write rewrite) read by DuckDB as the JSON they were written from, with counts and no bounds in the manifests; DuckDB's own table — **shredded** files and a deletion vector of its own — read here as DuckDB reads it; 3 more of ours **shredded** — `v` to a given shape, the variants in the struct and the list by their dotted names, and every variant to the shape inferred from the data (`write.parquet.shred-variants`) — read by DuckDB the same way, their `typed_value` columns checked with pyarrow and their per-path bounds checked against every value of each file (`tools/verify_variant.py`) |
| **(x⁗)** **Bloom filters** we write, and those other writers wrote | DuckDB 1.5.5 (`parquet_bloom_probe`) on ours; pyarrow 25.0.1 and DuckDB 2.0.1 as writers | ✅ DuckDB finds every value we wrote on 9 types and, decimals aside, excludes nearly every other (its 1.5.5 cannot probe `binary`: see [Bloom filters](#bloom-filters)); two files with 27 filters each, by pyarrow and by DuckDB, prune here to the row group that has the value. PyIceberg does not read bloom filters: it reads the same rows with them there |
| **(y)** A nested scan over the **Arrow C Data Interface** | `pyarrow.Array._import_from_c` | ✅ **20 columns** across 4 tables imported into pyarrow and equal to PyIceberg's own read — structs, lists and maps with their children |
| **(z)** Metadata tables — `snapshots`, `history`, `refs`, `metadata_log_entries`, `manifests`, `files` | PyIceberg `table.inspect` | ✅ **72 / 72** (12 tables × 6), column by column: name, Arrow type, nullability and every cell |
| **(z′)** Branches and tags **we make and write to** — ref types, snapshots, retention, each ref's rows; and refs **PyIceberg** made, read by us | PyIceberg **and** DuckDB | ✅ **2 / 2 tables** (v2, v3) with 6 refs each after an expiry; 3 PyIceberg refs over the filesystem and 3 over the SQL catalog read back alike |
| **(x)** `expire_snapshots` | itself, file by file | ✅ a dry run that touches nothing and never names a live file; an expiry that removes exactly what a copy-on-write delete orphaned; `keep_last` and an age cut; a superseded Puffin file removed while the live one stays |
| Tests | | **248 passing**, 0 skipped, on the pinned Mojo release (1.3.0); the SQL-catalog tests run twice, on sqlite and on PostgreSQL |
| CI | | 3 jobs: tests × {ubuntu, macOS}, each running the REST mock and MinIO, plus a write-interop job running PyIceberg and DuckDB against **36 tables** we wrote and importing a nested scan into pyarrow |

### The one plan disagreement, and why it is not a bug

For `["in","id",[1,4,7]]` over the `bucket[4]`-partitioned table, iceberg-rust
0.10.1 plans **5** files and this reader plans **3**. PyIceberg also plans 3,
and they are the same 3.

ids 1, 4 and 7 hash into buckets 0, 2 and 3. All three implementations keep the
bucket-0, bucket-2 and bucket-3 files. Bucket 3 also holds a file of `{3}` and a
file of `{5}`, which the *partition* filter cannot exclude — both are in bucket
3. PyIceberg and this reader then apply the predicate to each file's column
bounds and drop them; iceberg-rust does not apply `In` at that level.

A scan plan is allowed to be a superset — reading a file with no matching rows
costs time, not correctness. So this is looseness in the bridge, not an error in
either. A separate test asserts the direction that *would* be a bug: across all
48 cases this reader never plans a file the bridge does not.

## What is implemented

**Format versions 1, 2 and 3** for reading, tolerating v4 where the spec
already says to (optional `location`, relative locations, unknown fields,
unknown transforms).

### Reading rows

- **Column projection by field id**, in the spec's order: the file's column
  with that id, else an identity partition value from the manifest, else
  `schema.name-mapping.default`, else `initial-default`, else null.
- **Schema evolution** falls out of that: renamed columns are found by id,
  added columns read as null in older files, and `int`→`long`,
  `float`→`double` and decimal-precision widening are read at the file's
  physical width and produced at the table's current type. All of it applies
  **inside a struct** too — the file's children are matched to the table's
  fields by field id, so a field added, renamed, reordered or promoted within a
  struct resolves exactly as a top-level one does.
- **Nested columns** — `struct`, `list` and `map`, to any depth: `list<struct>`,
  `list<list<int>>`, `map<int, struct>`, a struct holding a list of structs.
  A column arrives as an Arrow tree (`iceberg.nested`), and every kernel a flat
  column gets has a counterpart that walks children and offsets, so deletes,
  the residual filter and `to_batches()` all work on them unchanged. Null
  containers stay distinct from empty ones.
- **Sub-field projection.** `select(["addr.city", "id"])` gives back the column
  `addr` holding only `city`, and **prunes the Parquet read to the leaves under
  it** — `addr.zip` is never decoded. On the benchmark table that is 3.5×
  faster than reading the whole struct.
- **Nested predicates.** `["=", "addr.city", "eu"]` binds to the leaf's field
  id, and the leaf is flattened out of its column with the parent structs'
  nulls folded in, so every vectorised kernel applies to it. `is-null` and
  `not-null` also bind against a struct, a list or a map itself. Row-group and
  page pruning use the nested leaf's own Parquet statistics.
- **Deletes**, in the order the spec implies: a deletion vector replaces every
  position delete file for its data file; position delete files are matched by
  the reserved ids 2147483546 / 2147483545 and filtered to this file's path;
  equality delete files match on `equality_ids`, with `null` equal to `null`.
  Scope by sequence number and partition is the planner's job and was already
  done.
- **Pruning** — row groups and pages by the residual, using Parquet statistics
  — with one rule: positions must be exact, so page pruning is skipped whenever
  a row position matters (a delete, `_pos`, or `_row_id`). Row groups are
  ruled out before their chunks are fetched.
- **Bloom filters and dictionaries**, for `=` and `in`, where min/max straddle
  the value, as they nearly always do on an id. A chunk's Parquet bloom filter,
  or its dictionary when every data page certainly uses it, can prove that no
  row of the row group matches. Combinations with `and` and `or` prune when
  they are false as a whole; `!=`, `not-in`, `not`, ranges and null tests never
  prune this way. See [Bloom filters](#bloom-filters).
- **Metadata columns** on request: `_file`, `_pos`, `_spec_id`, `_partition`,
  `_last_updated_sequence_number`, and v3's `_row_id` through `first_row_id`
  inheritance.
- **Output** as Arrow, throughout. A scan's columns are parquet.mojo
  `ArrayData` from the moment they are decoded: `iceberg.kernels` casts them to
  the table's current type, builds constant arrays for the columns a file does
  not have, turns deletes and the residual into one selection bitmap and
  applies it with a single filter pass per column. `to_batches()` hands back
  `RecordBatch`es (`export_c` gives them to anything speaking the Arrow C Data
  Interface); `to_table()` concatenates them; CSV and Appendix-D JSON are
  formatted on demand. No tagged value is materialised per cell.
- **Streaming**, for the scans whose result does not want to be held:
  `to_batch_reader()` yields the same batches in the same order one at a time,
  so a fold costs one wave of data files instead of the whole result — 319 MB
  against 978 MB on a 79.5M-row scan. See [Streaming: one wave instead of one
  result](#streaming-one-wave-instead-of-one-result).
- **Lazy IO** as an option: fetch the footer, then only the byte ranges of the
  row groups that survive statistics pruning, into a buffer the size of the
  file with everything else left zero. Parquet addresses everything by absolute
  offset, so a sparse buffer decodes exactly like the whole file — and over a
  network that is one range request per row group instead of the whole object.

### Writing rows

**Fast append** — the one write operation that never rewrites anything.

```mojo
var catalog = FilesystemCatalog.local("/warehouse")
var table = catalog.create_table("db", "orders", schema, spec)

var tx = table.new_append()
tx.add(batch)
_ = tx.commit()
```

- **Data files.** Arrow batches in, Parquet out through parquet.mojo's writer:
  columns aligned to the schema by name or field id, cast to the table's
  types, partitioned by the spec's transforms (`identity`, `bucket[N]`,
  `truncate[W]`, `year`, `month`, `day`, `hour`, `void`), one file per
  partition per batch at `data/<partition path>/<uuid>-<n>.parquet`, with
  field ids and the table's `write.parquet.*` properties (zstd by default).
  `write.parquet.page-size-bytes` is honoured; `write.parquet.row-group-size-bytes`
  is **not**, because parquet.mojo's writer splits a batch by a row count and
  converting would mean guessing a compression ratio before compressing —
  `write.parquet.row-group-size-rows` says what it means instead.
  `write.parquet.compression-level` sets the ZSTD level (1 to 22; unset is the
  codec default, and other codecs ignore it), and `write.parquet.dict-size-bytes=0`
  turns dictionary encoding off (any other value leaves it on; the writer still
  decides per column chunk whether a dictionary pays). `WriteOptions` has the
  same fields as `compression_level` and `use_dictionary`.
  `write.parquet.bloom-filter-enabled.column.<name>=true` writes [bloom
  filters](#bloom-filters).
- **Nested columns.** A struct, list or map column is aligned child by child
  **by field id**, so a batch whose struct has its fields in another order,
  under other names, or one field short still lines up with the table. The
  Iceberg `element-id`, `key-id` and `value-id` end up on the `element` and
  `key`/`value` nodes of the Parquet schema, which is where a reader looks for
  them. A partition field's `source-id` may name a **nested struct leaf** —
  `identity(addr.city)`, `bucket[4](addr.zip)` — which the spec allows and this
  writer does. `iceberg.batch.NestedBuilder` takes one JSON value per row, so a
  nested batch can be built without laying out offsets by hand.
- **Lists of primitives** need no JSON: `ColumnBuilder.of(schema, id)` on a
  `list<string>`, `list<long>`, `list<double>`, … column takes the element's
  id and `element-required` from the schema, and a row is a whole list —
  `add_strings`, `add_ints`, `add_floats`, `add_bools`, or `add_datums` for
  any element type and for null elements (`Datum.none()`); `add_null` is a
  null list, `add_strings([])` an empty one. `batch_of` takes such a builder
  beside flat ones. Reading a row back, `strings_at` / `ints_at` /
  `floats_at` / `bools_at` return `None` for a null list, and `list_at` gives
  the row's element range in the child array, with each element's validity.
  For the other nested columns, `from iceberg import ColumnTree,
  batch_of_columns, NestedBuilder` imports what they need from one place.

  ```mojo
  var ids = ColumnBuilder.of(schema, 1)
  var tags = ColumnBuilder.of(schema, 2)      # list<string>
  ids.add_int(1)
  tags.add_strings(["mojo", "iceberg"])
  ids.add_int(2)
  tags.add_null()
  var batch = batch_of([ids^, tags^])
  var row0 = strings_at(batch, 1, 0)          # Optional[List[String]]
  ```
- **Statistics.** Read back out of the footer the writer just produced —
  column sizes, value counts, null counts, and Appendix-D lower and upper
  bounds truncated the way `write.metadata.metrics.default`'s `truncate(16)`
  says, with an upper bound incremented so that truncating it does not stop
  it bounding. Whatever the writer decided the min and max were is what the
  manifest reports, which is the only way the two can agree. Nested leaves get
  the same treatment, keyed by their own field ids — the `element-id` of a
  list, the `key-id` and `value-id` of a map, every field of a struct. **This
  is where PyIceberg deliberately differs**: `pyiceberg.io.pyarrow` downgrades
  any column whose name contains a dot to `COUNTS`, so it writes no bounds for
  a nested leaf at all. Bounds are kept here, Java-style, because they are what
  lets `addr.zip > 5` prune a whole file.
- **Manifests and manifest lists.** The Avro schema is generated *per format
  version* — v1's required `snapshot_id` and `block_size_in_bytes`, v2's
  `content` / `sequence_number` / `equality_ids`, v3's `first_row_id` /
  `referenced_data_file` / `content_offset` / `content_size_in_bytes` — and
  written verbatim through `set_schema_json`, with the file metadata
  (`schema`, `schema-id`, `partition-spec`, `partition-spec-id`,
  `format-version`, `content`) a reader needs to type the `partition` column.
  ADDED entries carry null sequence numbers so that inheritance happens.
- **Snapshots.** `operation=append` with `added-data-files`, `added-records`,
  `added-files-size`, `changed-partition-count` and the `total-*` keys carried
  forward; `sequence-number = last + 1`; the parent's manifests carried into
  the new manifest list *unchanged*, keeping their sequence numbers and their
  `first_row_id` — until there are `commit.manifest.min-count-to-merge` (100)
  small data manifests of the default spec, which an append then folds into
  manifests of up to `commit.manifest.target-size-bytes` (8 MB), as Java's
  merge-append does (`commit.manifest-merge.enabled=false` turns it off; v3
  tables aren't folded). Folded entries are EXISTING and keep their snapshot
  and sequence numbers. Without it the manifest list every commit rewrites
  and every scan plans grows by one entry per commit.
- **Row lineage (v3).** The snapshot's `first-row-id` is the table's
  `next-row-id`, the new manifest is assigned it, every data file in that
  manifest inherits from it in order, and `next-row-id` advances by
  `added-rows`. Ranges never overlap, which is what makes `_row_id` stable.
- **Commit.** A filesystem table writes `<V>-<uuid>.metadata.json` and
  `version-hint.text`; a losing writer sees that the file it based its version
  on is no longer the newest, reloads and retries — the data files it already
  wrote stay valid. A REST catalog gets a `CommitTableRequest` with
  `assert-table-uuid` and `assert-ref-snapshot-id`, an `Idempotency-Key`, a
  409 that reloads and retries. The key is what makes a 5xx survivable: it is
  stable across repeats of one commit, so objectstore.mojo's client may retry
  the `POST` and a server that honours the header (the REST spec has asked for
  it since 1.11.0) replays its original answer rather than committing twice —
  the mock proves this by applying a commit, answering 500, and then replaying
  the success. Against a server that does *not* deduplicate, every attempt
  fails alike and the commit is reported as `CommitStateUnknown`: it may or
  may not have landed, and only a reload can say.
- **`iceberg.batch`** turns Mojo values into an Arrow `RecordBatch`, for
  callers whose data is not already Arrow.
- **Data files written elsewhere.** `write_data_files` writes Parquet files
  without committing them and returns their `DataFile` entries, so one
  process can write and another commit. `DataFile.encode` / `DataFile.decode`
  (with `to_bytes` / `from_bytes`, and `encode_data_files` /
  `decode_data_files` for a list) carry an entry between them as bytes:
  every field, partition values and column metrics included, in a versioned
  little-endian layout (`iceberg.wire`, `DATA_FILE_WIRE_VERSION`) that a
  reader refuses rather than misreads when the versions differ. The methods
  have the shape of dista's `Codec`, so a type wrapping a list of entries
  conforms with two one-line methods; iceberg itself doesn't depend on dista.

  ```mojo
  # on a worker
  var files = write_data_files(table.io, table.metadata.location, batches,
      table.metadata.schema(), table.metadata.spec(), 0, WriteOptions())
  var wire = List[UInt8]()
  encode_data_files(files, wire)
  # where the commit happens
  var pos = 0
  table.commit(prepare_append(table.io, table.metadata,
      decode_data_files(Span(wire), pos), Dict[String, String]()))
  ```

### Delete and overwrite

An append never rewrites anything: its manifest list is the new manifest plus
the parent's, carried by reference. Everything else has to rewrite the
manifests that mention a file it removes, and `iceberg.commit` is where that
happens. The parent's manifest list is walked once:

- a manifest that mentions nothing removed is **carried by reference** — same
  path, same counts, same `sequence_number`, `min_sequence_number` and
  `first_row_id`. A delete of one row does not touch the rest of the table;
  when every removed file comes with its partition (`FileChanges.remove`, as
  the delete and overwrite helpers do), a manifest whose partition summaries
  can't hold any of them is carried **without being opened**. Missing bounds,
  float partitions, another spec or an unknown transform open it;
- a manifest that does is **rewritten**: the entries it keeps become
  `EXISTING` with their `sequence_number`, `file_sequence_number`,
  `snapshot_id` and (v3) `first_row_id` spelled out, because inheritance is
  **ADDED-only** and a null there would silently re-date the rows — which
  would change which deletes apply to them. The entries it drops become
  `DELETED` with the same numbers, so an expiry can still find the files;
- a rewritten manifest with nothing live left is **dropped from the list**
  rather than written empty.

Every file a commit removes must be live in the snapshot it commits on, as
Java's "missing required files to delete" check demands. If another writer
removed or replaced some of them since they were read, `prepare_commit` raises
an error starting with `STALE_REMOVAL` and commits nothing; `is_stale_removal(e)`
recognises it. Don't retry the same `FileChanges` on it: plan the change again
against the current snapshot.

**Isolation levels.** A delete is planned once, on the snapshot the table (or
branch) was at, and committed on whatever the head is when the commit lands.
When another writer committed in between, the commits between the two are
checked first, with Java's rules (`MergingSnapshotProducer`, as Spark's
`SparkWrite` and `SparkPositionDeltaWrite` turn them on for each level), and
the same planned files are applied to the new head only if nothing conflicts:

| A concurrent commit that… | `serializable` (default) | `snapshot` |
|---|---|---|
| added a data file that can hold rows matching the delete's filter (partition values and column bounds decide; one that can't be ruled out conflicts) | refused | allowed |
| removed a data file the delete rewrites or removes (either mode), or one a merge-on-read delete writes deletes against, by an `overwrite` or `replace` | refused | refused |
| added a delete file or deletion vector that applies to a file a copy-on-write delete rewrites or removes | refused | refused |
| added a deletion vector for a file a v3 merge-on-read delete writes one for | refused | refused |

An append is never checked and never refused. A merge-on-read delete is not
refused when the file it writes deletes against was removed whole by a
`delete` snapshot, nor (v2) when that file got another position delete file:
Java skips both for a DELETE, as either way both deletes apply. The level is `write.delete.isolation-level` (`serializable` or
`snapshot`; `update` and `merge` read `write.update.isolation-level` and
`write.merge.isolation-level`, see below), overridden per call by
`isolation_level=`. `overwrite` and `dynamic_partition_overwrite` are checked
only when they are given an `isolation_level`, as Spark's `isolation-level`
write option: then `serializable` refuses a data file added in between that
matches the overwrite's filter (or lands in a replaced partition), and both
levels refuse a matching data file removed or a matching delete file added.
Without one they re-plan on the new head after a lost race, as before.

Only the head's ancestors back to the starting snapshot are read, and of each
only the manifests it wrote. A start that is no longer an ancestor of the head
(a rollback, say) is refused, as is a history that expired in between. A
refusal raises an error starting with `VALIDATION_FAILED` that names the
conflicting snapshot and file; `is_validation_failure(e)` recognises it (and
`STALE_REMOVAL`). It is never retried: plan the change again. A plain lost
race is still reloaded and retried, the same planned files re-applied. To plan
on one state and commit later, use `plan_delete` / `plan_overwrite` /
`plan_dynamic_partition_overwrite` and `commit_planned` (on a filesystem
table, `RestCatalog`, `SqlCatalog` and `GlueCatalog`). The rules were checked
by reading the Java sources, not by running Java against these tables:
the two-writer tests in `tests/iceberg_test.mojo` cite the method behind
every expected outcome.

`write.delete.mode` picks the strategy, and the default is **copy-on-write**,
as in Java (PyIceberg has nothing else):

- **copy-on-write** rewrites every affected data file without the matching
  rows and marks the originals `DELETED`. The result carries no delete files,
  so any reader can read it.
- **merge-on-read** leaves the rows where they are. On **v3** that is a
  deletion vector: one Puffin `deletion-vector-v1` blob per data file, and a
  manifest entry with `content=1`, `file_format=puffin`,
  `referenced_data_file`, `record_count` = cardinality, and the
  `content_offset` / `content_size_in_bytes` the footer must match exactly. On
  **v2** it is a position delete file per partition: Parquet `(file_path,
  pos)` under the reserved ids 2147483546 and 2147483545, sorted by path then
  position, with the `file_path` bounds kept in full (not truncated), as
  Java keeps them, so they say which data files the file can apply to.

A **second** merge-on-read delete against a file that already has a vector
reads the old one, unions the new positions in, and marks the old entry
`DELETED` — the spec makes a new vector absorb everything it replaces, because
a reader that finds a vector ignores every position delete file for that data
file.

Either way, a data file whose rows *all* match is removed rather than marked
up. When the scan's residual for it is already `true` — the partition
predicate proved it — the file is never opened: `DELETE WHERE region = 'eu'`
on an `identity(region)` table costs one manifest rewrite and reads no
Parquet at all.

`overwrite(batches, filter?)` is a copy-on-write delete and an append in one
`overwrite` snapshot; with no filter it replaces the table.
`dynamic_partition_overwrite(batches)` derives the filter from where the new
rows land and replaces exactly those partitions, examining no row.

### Update and merge

```mojo
var n = table.update('["<","id",100]', '{"region":"eu","amount":null}')
var r = table.merge(batch, ["id"])   # r.updated, r.inserted
```

`update(filter, assignments)` is `UPDATE t SET ... WHERE filter`: the
assignments are a JSON object of top-level primitive column to new value, in
the JSON form the filter DSL's literals take (ISO text for dates and
timestamps, a string for a decimal, hex for binary, `null`). `merge(batch,
on)` is the upsert case of `MERGE INTO t USING batch ON t.k = s.k WHEN MATCHED
THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *`: a table row whose `on`
columns equal a source row's is replaced by it (columns the batch lacks
become null, or their default), a source row that matches nothing is
appended. A key with a null in it matches nothing, two table rows with one
key are both replaced, and a source with two rows for one key is refused.
`WHEN MATCHED THEN DELETE` and per-clause conditions are not implemented.

Both write one `overwrite` snapshot, in the mode `write.update.mode` /
`write.merge.mode` picks (copy-on-write when unset, as in Java):
copy-on-write rewrites each file holding a matched row (unchanged rows, then
changed ones) and marks it `DELETED`; merge-on-read deletes the matched rows
in place — a deletion vector on v3, a position delete file on v2, as a
merge-on-read delete does — and appends their new versions. On v3 a changed
row keeps its `_row_id`, stored in the new file under the reserved field id
2147483540, and its `_last_updated_sequence_number` is left null there so a
reader dates it by the commit that wrote it; a row carried across a rewrite
unchanged stores both.

They are planned once and checked like a delete at
`write.update.isolation-level` / `write.merge.isolation-level` (or
`isolation_level=`), with what Spark adds for UPDATE and MERGE in
merge-on-read mode: a `delete` snapshot that removed a file the change
writes deletes against is a conflict, and so is any new delete file that
can apply to rows the filter matches (on v2 as well as v3). A merge's
conflict-detection filter is its source keys (`id in (...)`), so a
concurrent append is refused at `serializable` only when it can hold one of
those keys. The REST, SQL and Glue catalogs have `update` and `merge` too;
`plan_update` / `plan_merge` and `commit_planned` split planning from
committing as for a delete.

`expire_snapshots(older_than_ms, keep_last, dry_run)` drops old snapshots and
then the files nothing points at; `expire_by_properties()` does the same by
the table's own `history.expire.max-snapshot-age-ms` (five days),
`history.expire.min-snapshots-to-keep` (1) and `history.expire.max-ref-age-ms`,
and `expire(ExpirePolicy)` takes a policy with snapshot ids to keep whatever
their age (`retain`), which is how a scheduler keeps what a live job reads.
Retention follows the spec: every branch keeps its head, its last
`min-snapshots-to-keep` ancestors and the ancestors younger than the age cut
(a ref's own settings first); a tag keeps its snapshot; a branch or tag older
than `max-ref-age-ms` goes (never `main`), and so does one whose snapshot is
gone, as Java's `RemoveSnapshots` drops it. Nothing a ref reaches is removed.

The files are found with set arithmetic on manifest *paths*, so the cost is
linear in the history, not quadratic: every manifest list is read once
(batched on object storage), only the manifests that expired snapshots list
and no retained one does are opened, and a retained manifest is opened only
if it could hold one of their files live — on one line of history, only the
manifests written by the snapshots that dropped those (a rewrite or merge),
otherwise every retained manifest once. On a 1,000-snapshot table that was
591,513 manifest reads and 57 s; it is 1,097 reads and 0.27 s
(`bench/bench_expiry.mojo`, which counts requests with `FileIO.counts()`). The
pruned metadata is committed **before** any file is deleted, so an
interruption leaves orphans rather than a snapshot with holes in it.

**Old metadata files.** Every commit keeps the newest
`write.metadata.previous-versions-max` (100) entries of the `metadata-log`,
and with `write.metadata.delete-after-commit.enabled=true` deletes the files
that fell off it once the new metadata is in place. A filesystem commit no
longer lists the metadata directory: it looks for the one version it is about
to write (a prefix listing) and reads `version-hint.text`, so its cost stays
flat however many versions the table has.

**Orphan files.** `remove_orphan_files(older_than_ms, dry_run)` finds the
files nothing references at all — a failed or cancelled write's data files, a
commit that lost its race, a stray statistics file — the way Java's
`DeleteOrphanFiles` does, and more cautiously. It is a **dry run by default**:
it returns the orphans with their sizes, their count and total bytes, and
touches nothing; `dry_run=False` deletes them and reports what was deleted and
what failed. `remove_orphan_files_with(OrphanOptions)` takes the rest
(scheme and authority equivalences, the prefix-mismatch mode, the
directories, the clock). Catalog tables (REST, SQL, Glue) work the same way,
through the metadata and `FileIO` they were loaded with.

* **Referenced** is everything the current metadata reaches: the metadata
  file and every file in `metadata-log`; for every snapshot still listed (all
  branches and tags), its manifest list, its manifests and every file in
  them *whatever the entry's status* (data files, delete files, the Puffin
  files of deletion vectors — Java skips `DELETED` entries); every
  `statistics` and `partition-statistics` file; and the filesystem
  catalog's own `version-hint.text`, claims and locks.
* **Candidates** are the files under `<location>/data/` and
  `<location>/metadata/`, and `write.data.path` / `write.metadata.path` when
  they lie under the table location. One outside it is not listed (it may be
  shared with other tables) but reported in `skipped_locations`;
  `list_write_paths` lists it anyway. Names starting with `.` or `_` are
  skipped, as Java's hidden-path filter does.
* An **orphan** is a candidate no referenced location matches, with a
  modification time older than `older_than_ms` — **three days** by default.
  Less than a day is refused without `allow_short_older_than`, since a commit
  in progress has files nothing references yet. A file whose modification
  time cannot be read is never deleted.
* Locations are compared after the `FileIO`'s rebasing, with local paths
  resolved through symlinks, `s3a://` and `s3n://` taken as `s3://`,
  `%`-escapes decoded and doubled slashes collapsed. The same path under a
  different scheme or bucket that was not declared equal is an **error**
  (Java's default `prefix-mismatch-mode`), never an orphan.
* Nothing is deleted, and it raises, if a manifest list or manifest of a
  listed snapshot cannot be read, if the listing holds a newer metadata
  version than the one loaded (the table moved on, or was loaded from an old
  metadata file), or if the listing matches none of the referenced files.

Listing needs modification times: local directories, S3 and S3-compatible
stores, and GCS have them; Azure and HTTP locations are refused. On S3 an
object's time is when it was written and cannot be set back, which is why
the S3 test uses a one-second cut with the override.

### Branches and tags

`ManageSnapshots` records ref changes and commits them as one update —
`table.manage_snapshots(m)` on a filesystem table, `manage_snapshots(ns,
name, m)` on `RestCatalog`, `SqlCatalog` and `GlueCatalog`:

```mojo
from iceberg.manage_snapshots import ManageSnapshots

var m = ManageSnapshots()
m.create_branch("audit")                      # at the current snapshot
m.create_tag("v1", snapshot_id)
m.set_max_ref_age_ms("v1", 30 * 86_400_000)
m.set_min_snapshots_to_keep("audit", 2)
m.set_max_snapshot_age_ms("audit", 86_400_000)
m.replace_branch("old", "main")               # or replace_branch(name, id)
m.fast_forward("main", "audit")
m.rename_branch("audit", "audited")
m.drop_tag("t_tmp")
_ = table.manage_snapshots(m)
```

The semantics are Java's `ManageSnapshots` (`UpdateSnapshotReferencesOperation`
and `SetSnapshotOperation`): the changes are applied when the commit is
prepared, so a commit that loses a race re-applies them to the refs that won.
Refused, as Java refuses them: creating a name that exists, a missing ref, a
tag where a branch is needed and the reverse, an unknown snapshot id,
dropping or renaming `main`, branch-only retention on a tag, and a
fast-forward whose target does not descend from the branch's head. Moving
`main` moves the current snapshot and logs it. Through a REST catalog the
request sends `remove-snapshot-ref` and `set-snapshot-ref`, with
`assert-ref-snapshot-id` for every ref it touches (`null` for one that must
not exist yet).

`append`, `delete_where` (both modes), `overwrite` and
`dynamic_partition_overwrite` take an optional `branch` (and so do `update`,
`merge`, `commit_append` and `commit_planned` on the catalogs). The new snapshot's
parent is that branch's head, only that ref moves, and validation and the
manifests carried forward come from the branch's state; a branch that does
not exist yet is created from the table's current state, as Java's
`SnapshotProducer` does. Writing to a tag is refused. The default is `main`,
which behaves exactly as before. A scan reads a ref with `use_ref`.

Where PyIceberg 0.11.1 differs, this follows Java: PyIceberg's
`create_branch` and `create_tag` overwrite an existing ref, and its
`remove_branch` and `remove_tag` do not check the ref's type and will remove
`main`; it has no replace, rename, fast-forward or retention setters, and its
branch append drops the branch's retention, which Java and this code keep.
One deliberate difference from Java: `create_branch` on a table with no
snapshot is refused, where Java commits an empty snapshot — append to the
branch instead, which creates it.

`pixi run verify-writes` has PyIceberg and DuckDB read a table with tags,
branches written to (append, both deletes, overwrite, dynamic overwrite),
renamed, fast-forwarded and expired: every ref's type, snapshot and retention
equal to what PyIceberg's own `manage_snapshots()` commits, every ref's rows,
and no file a ref reaches removed. PyIceberg then adds its own tag and
branches and appends to them, and we must list and read them as it does.
`pixi run verify-sql-catalog` does both directions through the SQL catalog.

### Schema evolution

`UpdateSchema` records schema changes; each catalog commits them —
`table.update_schema(u)` on a filesystem table, `update_schema(ns, name, u)`
on `RestCatalog` and `SqlCatalog`:

```mojo
from iceberg.update_schema import UpdateSchema

var u = UpdateSchema()
u.add_column("note", "string", "free text")      # optional, top level
u.add_nested_column("addr", "zip", "int")        # into a struct
u.rename_column("amount", "total")
u.make_column_optional("region")
u.update_column_type("qty", "long")              # int → long
u.delete_column("legacy")                        # at any depth: "addr.zip"
u.move_first("id")                               # or move_before / move_after
u.add_column("qty", "int", required=True, default=Datum.int_(1))   # v3
u.set_column_default("note", Datum.string_("n/a"))                 # v3
var schema = table.update_schema(u)
```

The shape is Java's and PyIceberg's: the changes are applied to the table's
current schema when the commit is prepared, so a commit that loses a race
re-applies them to the schema that won (a column both writers add is then a
clash, not a duplicate). Each new field — and every field, element, key and
value inside its type — gets a fresh id above `last-column-id`, in the order
Java's `AssignFreshIds` uses. The result is appended to `schemas` under the
next free `schema-id` and made current; a result equal to a schema the table
already had makes that one current again, and no change commits nothing.
Through a REST catalog the request asserts `assert-table-uuid`,
`assert-current-schema-id` and `assert-last-assigned-field-id` and sends
`add-schema` + `set-current-schema` `-1`.

`union_by_name(schema)` merges a whole schema in by name, at any depth (a
list's element struct and a map's value struct included): missing fields are
added, fields it marks optional become optional, a new `doc` is taken, and
fields it does not mention are kept. Unlike PyIceberg's, it **refuses** a type
difference instead of promoting — promote explicitly with
`update_column_type`, so a caller passing a schema always hears about a type
change.

Only compatible changes: an added column is optional unless it has a
default (old rows have no value of their own), and a type change is one of
the spec's promotions. No data file is rewritten — an old file's missing
column reads as its `initial-default`, else null, by field id, and a
promoted one is cast. A scan of the table as it is uses the current schema; a
scan of a chosen snapshot uses the one it was written with, as in Java and
PyIceberg.

**Column defaults** (format v3; a v1 or v2 table refuses them, as Java
does). `add_column(..., default=)` and `add_nested_column(..., default=)` set
both the `initial-default` — what rows written before the column existed
read — and the `write-default`, and with a default the column may be
`required=True`. `set_column_default(path, value)` changes the
`write-default` only; the `initial-default` never changes once set, and a
column the table was created with gets a `write-default` and no
`initial-default`. An append whose batch has no column for a field writes its
`write-default` in every row (inside a struct too), or null when the field
is optional and has none, and fails for a required field with none; the
file's value counts and bounds are those of the values written. A default
is a `Datum` converted to the column's type where that loses nothing (an
`int` for a `long`, a `float` for a `double`, a `double` for a `float` only
when exact, the raw days, micros or nanos for a date, time or timestamp) or a string in the
type's JSON form (`"2024-05-01"`, `"14.20"`), and is stored in the spec's
JSON single-value form. A decimal default must have the column's scale, as
Java's parser requires. Only primitive columns take a default: a struct,
list or map default is refused, and so is one for `unknown`, `variant`,
`geometry` or `geography`, which the spec says default to null. Where Java
and PyIceberg differ, this follows Java: PyIceberg 0.11.1 sets defaults on
any format version and checks nothing; Java refuses an `initial-default`
below v3 (`Schema.checkCompatibility`), and here a `write-default` is
refused below v3 too, since the spec has defaults only from v3 on.

`delete_column`, `move_first`, `move_before` and `move_after` work at any
depth, a list's element struct and a map's value struct included. A deleted
column is just no longer read: its id is never reused (`last-column-id` does
not go down), a scan of an older snapshot still returns it, and
`schema.name-mapping.default` keeps its name. They refuse what Java's and
PyIceberg's `UpdateSchema` refuse — a missing field, a column the same
update also renames, promotes, makes optional or adds to, a change to a
column after deleting it, an identifier field, a list element or map key or
value, and a move relative to itself or to a field of another struct — and,
as Java does (PyIceberg does not), deleting a column the current partition
spec or default sort order uses.

`pixi run verify-sql-catalog` has PyIceberg read tables we evolved (a column
added and one renamed; columns deleted and moved, nested ones included;
columns of fourteen primitive types added with defaults, one inside a
struct, and two write-defaults changed) and has us read tables PyIceberg evolved the same
ways.

### Partition spec evolution

`UpdateSpec` records partition spec changes, in the same shape —
`table.update_spec(u)` on a filesystem table, `update_spec(ns, name, u)` on
`RestCatalog` and `SqlCatalog`:

```mojo
from iceberg.update_spec import UpdateSpec

var u = UpdateSpec()
u.add_field("ts", "day")                   # named ts_day
u.add_field("id", "bucket[16]", "shard")   # any transform the writer applies
u.remove_field("region")
u.rename_field("ts_day", "day")
var spec = table.update_spec(u)
```

The semantics are Java's `BaseUpdatePartitionSpec`. The changes are applied
to the default spec when the commit is prepared, so a commit that loses a race
re-applies them to the spec that won. New field ids come from
`last-partition-id` and are never handed to another field; on v2 and later a
field an earlier spec had (same source, same transform) comes back with its
old id. A removed field is dropped on v2+ and becomes `void` on v1, whose
readers number fields by position. A result compatible with a spec the table
already has makes that one the default again; one compatible with the default
commits nothing. Through a REST catalog the request asserts
`assert-table-uuid`, `assert-last-assigned-partition-id` and
`assert-default-spec-id` and sends `add-spec` + `set-default-spec` `-1`. Refused,
as Java refuses them: a field with the source and transform of one already
there, two time transforms of one column in one update, a name used twice or
one that names another schema column, removing or renaming a missing field
or one the same update adds, renames or removes, and a transform the source
type cannot take.

Where PyIceberg 0.11.1 differs, this follows Java: PyIceberg brings an old
field id back on v2 only, not v3; it moves a field that one update removes
and adds back to the end, where Java just cancels the removal; and it commits
a spec with two fields of one name, which Java's builder refuses.

No data file is rewritten. Appends write with the new default spec, and every
manifest holds one spec's files, with that spec's id and partition summaries
in the manifest list — a commit retried after a concurrent spec change still
puts the files it wrote into a manifest of the spec they were written with.
Reads plan each manifest by its own spec. Delete and overwrite work across
specs: a merge-on-read delete file goes under its data file's spec (one
delete manifest per spec), and a copy-on-write rewrite writes with the
default. `dynamic_partition_overwrite` is **refused** while live data files
use another spec, as Java and Lakeserve refuse it — a partition of one spec
says nothing about which partitions of another its rows are in; use
`overwrite(batches, filter)` there.

`pixi run verify-writes` has PyIceberg and DuckDB read tables whose spec we
changed between appends — rows, filtered rows and the files PyIceberg plans
for filters on both sides of the change, with deletes, an overwrite and an
expiry across specs — and checks every file's partition tuple against
PyIceberg's own transforms. `pixi run verify-sql-catalog` does the same
through the SQL catalog and has us read, filter and plan a table PyIceberg
evolved.

### Puffin and deletion vectors

`iceberg.puffin` reads a footer (`PFA1`, the little-endian size and flags, the
LZ4-or-plain JSON `FileMetadata`) and decodes `deletion-vector-v1` blobs
through roaring.mojo, which verifies the blob's big-endian length, its
`D1 D3 39 64` magic and its CRC-32. A scan never reads the footer: the delete
manifest entry already carries `content_offset` and `content_size_in_bytes`,
and the spec requires them to match it exactly, so the blob is read directly.
`apache-datasketches-theta-v1` blobs are decoded too (`read_theta_sketch`),
after undoing the blob's `compression-codec` — LZ4 or ZSTD, which is what
Spark writes them with.

`PuffinWriter` is the other direction. Blobs go into the body as they arrive,
each recording the offset and length its `BlobMetadata` will claim, and
`finish` appends `Magic payload size flags Magic` — the payload plain JSON, or
one LZ4 frame with bit 0 of the flags set, which is the only footer
compression the format defines. `add_deletion_vector` writes a
`deletion-vector-v1` blob the one way the spec allows: never compressed,
`snapshot-id` and `sequence-number` both -1, empty `fields`, and the
`referenced-data-file` and `cardinality` properties a reader needs.
`add_theta_sketch` writes a theta blob the way Java's `NDVSketchUtil` does:
ZSTD, the column's field id, the snapshot, and the `ndv` property.

**Theta sketches and table statistics.** `iceberg.theta` is an Apache
DataSketches theta sketch — MurmurHash3 x64 128 with the default seed 9001,
the QuickSelect update sketch at k = 4096, union, and the compact serial
version 3 layouts (empty, single item, exact, estimation mode) read and
written. The bit-packed serial version 4 that DataSketches writes when asked
to compress (`serialize(compress=True)` in C++, `toByteArrayCompressed()` in
Java) is read too, never written: the Puffin blob is version 3. Its tests
decode fixtures both libraries wrote byte for byte alike
(`tests/fixtures/theta_v4`, made by `tools/theta_v4/make_fixtures.py`).
`Table.compute_table_stats(columns)` sketches each column's
Appendix-D single-value bytes over the current snapshot, as Iceberg's
`ThetaSketchAgg` hashes them, writes one Puffin statistics file
(`metadata/<snapshot-id>-<uuid>.stats`) and commits it as that snapshot's
`statistics`; `RestCatalog.compute_table_stats` sends `set-statistics`, and
`SqlCatalog.compute_table_stats` and `GlueCatalog.compute_table_stats`
commit the same entry through their own swap, retrying a lost race.
`Table.column_ndv(name)` reads the estimate back — the `ndv` property when it
is there, the sketch otherwise — and `read_column_sketch` returns the sketch
to union with another engine's. `expire_snapshots` deletes the statistics
file of a snapshot it expires. `pixi run verify-theta` checks the bytes,
estimates and unions both ways against DataSketches' own Python bindings,
the hashes against `mmh3` and PyIceberg's single-value serialization, and
has PyIceberg and DuckDB read the table after the commit. `pixi run
spark-oracle` (local, needs a JDK; see [Checking against
Spark](#checking-against-spark)) has Spark 4.1 and Iceberg 1.12 read our
statistics file — Spark's optimizer plans with our `ndv` — and checks that
`compute_table_stats` in Spark sketches the same hashes for every column
type, and that we decode the sketches Spark writes to Java's estimates. Spark
builds its sketches with the Alpha update algorithm rather than QuickSelect,
so in estimation mode its bytes differ from ours while the format, and the
union, are the same. One real difference: Spark hashes a **uuid** column as
its 36-character text (its aggregate takes the Iceberg type from the Spark
column type, a string), where the spec, and we, use the 16 bytes; the ndv of
either is right, but a uuid sketch of ours and one of Spark's do not union.

### Metadata tables

`iceberg.inspect` gives a table's own metadata as Arrow `RecordBatch`es, the
same views as Java's metadata tables and PyIceberg's `table.inspect`, with
their column names and Arrow types — so one goes out over the C Data
Interface like a scan does:

| `metadata_table(name, …)` | One row per |
|---|---|
| `snapshots` | snapshot: `committed_at`, `snapshot_id`, `parent_id`, `operation`, `manifest_list`, `summary` |
| `history` | `snapshot-log` entry, with `is_current_ancestor` |
| `refs` | branch or tag, with its retention settings |
| `metadata_log_entries` | previous metadata file, plus the current one, with the snapshot current at the time |
| `manifests` | manifest of the current snapshot, with `partition_summaries` bounds as human-readable strings |
| `files` | live data or delete file of the current snapshot, with its metrics maps |

`files.partition` is the union of every partition spec the table has had,
ordered by partition field id, as in Java and PyIceberg. PyIceberg's
`readable_metrics` column is not produced yet.

```mojo
from iceberg.inspect import batch_json, metadata_table

var files = metadata_table("files", t.metadata, t.io, t.metadata_location)
print(batch_json(files))
```

### Variant (v3)

A `variant` column holds semi-structured values — JSON plus dates,
timestamps, decimals and binary — in the Parquet Variant encoding.
parquet.mojo does the encoding; this library maps the Iceberg type onto it:

- **Where it may go.** Only in a format version 3 table: `create_table` and
  `UpdateSchema` refuse it on v2 ("variant is not supported until format
  version 3"). It may be a top-level column, a struct field, a list element,
  a map key or a map value. It is never an identifier field, a partition
  source (any transform, `void` included) or a sort source, and no type
  promotes to or from it — Java's rules, since the spec calls `variant`
  neither a primitive nor a nested type.
- **Reading.** A variant column comes out as the Arrow struct parquet.mojo
  reads it as: binary `metadata` and `value`, with the extension
  `arrow.parquet.variant`. **Shredded files are read too** — parquet.mojo
  puts `typed_value` back into `value` — so a column some files shred and
  others do not reads as one. Projection, filters on other columns, every
  kind of delete and schema evolution work as for any column; a variant
  added later is null in older files. A predicate *on* a variant is
  refused, and nothing prunes by one.
- **Writing.** Appends, overwrites and copy-on-write deletes write it
  **unshredded** by default. `NestedBuilder` takes one JSON value per row (a JSON
  `null` is a null cell; a `null` inside an object or array is a variant
  null), and a column built with parquet.mojo's `VariantColumnBuilder`
  appends as it is. The manifest gets the column's size and its value and
  null counts, and no bounds.
- **Shredding on write, to a shape you give,** with the table property
  `write.parquet.variant-shredding.<column>` set to a shape in Iceberg's
  type names, such as `struct<kind: string, at: list<long>>` (`struct<…>`
  for object fields, `list<…>` for array elements, and `boolean`, `int`,
  `long`, `float`, `double`, `decimal(P, S)`, `date`,
  `time`, `timestamp[tz][_ns]`, `string`, `binary`, `uuid`). `<column>` is
  the variant's full dotted name, so a nested variant is shredded the same
  way: `v` at the top level, `s.inner` in a struct, `l.element` for a
  list's elements, `m.key` / `m.value` in a map. A name that is not a
  variant is refused; one that is not a column at all is ignored. This is
  not an Iceberg property.
- **Shredding on write, to a shape inferred from the data,** with Iceberg's
  own `write.parquet.shred-variants=true`: every variant column without an
  explicit shape gets one per data file, inferred from the file's first
  `write.parquet.variant-inference-buffer-size` rows (100), by the rules of
  Java's `VariantShreddingAnalyzer` (Iceberg 1.12): a path is shredded only
  when all its values are of one type family (integer widths widen to the
  widest seen), a top-level variant of mixed families is not shredded,
  object fields seen in fewer than 10% of the values are left out, at most
  300 per object, 50 levels deep. It differs from Java in three places:
  a field with an empty name is not
  shredded, an integer narrower than the inferred column is shredded into it
  rather than left in `value`, and variants inside a struct, list or map are
  inferred too, where Java infers top-level columns only. An explicit shape
  wins over inference. Every file written — appends, overwrites,
  copy-on-write rewrites — follows both properties; parquet.mojo puts values
  of the shape's types into `typed_value` and leaves the rest in `value`.
- **Bounds.** A shredded column's manifest entry gets the spec's per-path
  bounds: a Variant object keyed by normalized JSON path (`$['a']['b']`, or
  `$` when the whole variant is one primitive), serialized as metadata then
  value, as Java writes them. A path gets bounds when it is a shredded
  primitive under objects only (not inside an array) and its residual
  `value` holds nothing but nulls; strings and binary are truncated as
  `write.metadata.metrics.default`'s `truncate(16)` says. UUID paths get
  none (Java orders them across row groups by `UUID.compareTo`, which is not
  Parquet's order). `iceberg.variant.variant_bound_json` renders a bound as
  JSON. Nothing here prunes on them; Java does.
- **Checked against** DuckDB 1.5.5 both ways (`pixi run verify-writes`)
  and Spark 4.1 with Iceberg 1.12 both ways, shredded and not, inferred and
  nested shapes included (`pixi run spark-oracle`); the shapes we infer and
  the bounds we write are compared with Spark's for the same rows (byte for
  byte where both have the same paths). A shredded table Spark wrote is a
  test fixture.
- **Output.** `cell`, `to_json`, `to_csv` and `iceberg-mojo cat` print a
  variant as its JSON value; `variant_at` / `variant_json` read one cell of
  a batch back, and `iceberg-mojo inspect` spells the type
  `extension<arrow.parquet.variant>`.

```mojo
from iceberg import variant_json
from iceberg.batch import ColumnBuilder, NestedBuilder, batch_of_columns

var schema = Schema.parse(
    '{"type":"struct","schema-id":0,"fields":['
    '{"id":1,"name":"id","required":true,"type":"long"},'
    '{"id":2,"name":"event","required":false,"type":"variant"}]}'
)
var table = catalog.create_table("db", "events", schema, spec, props, 3)
var ids = ColumnBuilder.of(schema, 1)
var event = NestedBuilder.of(schema, 2)
ids.add(Datum.long_(1))
event.add('{"kind": "click", "at": [3, 4]}')
var tx = table.new_append()
tx.add(batch_of_columns([ids.build_tree(), event.build()]))
_ = tx.commit()

var batch = table.scan().to_table().take_batch()
variant_json(batch, 1, 0)        # {"at":[3,4],"kind":"click"}
```

### Views

`iceberg.view` reads, checks and writes **view metadata files** (view spec,
format version 1): the view's schemas, its versions with their SQL per dialect,
the version log and the properties. It covers what iceberg-cpp 0.5.0 does.

```mojo
from iceberg.io import FileIO
from iceberg.view import (
    new_view_metadata_location, read_view_metadata, write_view_metadata
)

var io = FileIO.local()
var view = read_view_metadata(io, "/wh/db/v/metadata/00001-….gz.metadata.json")
for r in view.current_version().representations:
    if case .some(q) = r.sql():
        print(q.dialect, q.sql)

view.properties.configs["comment"] = "orders by region"
var at = new_view_metadata_location(view, 2)    # 00002-<uuid>.gz.metadata.json
write_view_metadata(io, view, at)
```

**No catalog has view operations**: creating, loading, listing, replacing,
renaming or dropping a view through a catalog is not implemented, and neither
is building a new version of a view or trimming its history. A representation
of a type other than `sql` can be read, by its type only, and metadata with one
cannot be written back. The files were exchanged with PyIceberg 0.12.0 in both
directions by hand; one that it wrote is a test fixture.

### Everything under it

- **Types and schemas** — every primitive including the v3 additions
  (`unknown`, `timestamp_ns`, `timestamptz_ns`, `variant`, `geometry(C)`,
  `geography(C, A)`), `decimal(P, S)`, `fixed[L]`, nested struct/list/map with
  field ids, `initial-default` / `write-default`, identifier field ids, and
  dotted-name lookup that reaches list elements and map keys/values.
- **Table metadata** — every field in the spec's table-metadata table, the v1
  singular forms, `refs`, `snapshot-log`, `metadata-log`, `statistics` with
  blob metadata, `partition-statistics`, and the v3 `next-row-id`,
  `encryption-keys` and snapshot `first-row-id` / `added-rows` / `key-id`.
  Unknown top-level keys survive a round trip.
- **Partition transforms** — `identity`, `bucket[N]`, `truncate[W]`, `year`,
  `month`, `day`, `hour`, `void`, with correct result types, code-point string
  truncation, nanosecond timestamps truncated to microseconds before hashing,
  and unknown transforms kept verbatim and excluded from filtering as v3
  requires.
- **Expressions** — the full predicate set, binding against a schema with
  per-column literal typing, `rewrite_not`, inclusive and strict projection
  through transforms, `ManifestEvaluator` over partition summaries,
  `InclusiveMetricsEvaluator` over data-file bounds, and a row-level evaluator
  for what is left after all of that.
- **Manifests** — manifest lists (fields 500–520) and manifests
  (`manifest_entry` plus `data_file` 100–145), with sequence-number,
  snapshot-id and `first_row_id` inheritance, and partition tuples typed by the
  spec in the manifest's own Avro file metadata. Both are read through
  avro.mojo's `RecordCursor`: the file's schema is compiled into a decode plan
  once, and every field this library reads — including the partition columns
  the manifest's own spec names — is a slot number resolved once per file. A
  field a given format version does not have resolves to -1, which is how the
  version differences stay expressible.
- **Scan planning** — manifest pruning, data-file pruning by partition and by
  metrics, residuals, and delete-file association by the spec's scope rules. A
  scan carries a `ManifestCache`, so the schema and spec its manifests share —
  byte-identical across all of them, in the usual case — are parsed once
  rather than once per file.
- **Catalogs** — a filesystem catalog (`version-hint.text` or highest-versioned
  `*.metadata.json`, ties broken by `last-updated-ms`), gzipped metadata, a
  **REST catalog** over HTTPS, and a **SQL catalog** over sqlite.mojo (local
  development and PyIceberg test parity) or postgres.mojo (the same catalog,
  shared by several writers).

## Storage and catalogs

Every location the reader touches goes through `FileIO`, which is
objectstore.mojo's `FileIOResolver`: it picks a backend by URI scheme,
configures it from Iceberg's own property names, and falls back to the `AWS_*`
environment.

```mojo
var io = FileIO.local()
io.set("s3.endpoint", "https://minio.internal:9000")
io.set("s3.region", "us-east-1")
var t = Table.load("s3://warehouse/db/orders", io^)
```

| Scheme | Backend | Authentication |
|---|---|---|
| `file://`, bare paths | local | — |
| `s3://`, `s3a://`, `s3n://` | S3 | SigV4 from `s3.access-key-id` / `s3.secret-access-key` / `s3.session-token`, or `AWS_*`, or vended per-prefix credentials, or anonymous |
| `gs://`, `gcs://` | GCS over its S3-compatible XML endpoint | `gcs.oauth2.token` |
| `abfs(s)://`, `wasb(s)://`, `az://` | Azure Blob | `adls.sas-token.<account>` |
| `http(s)://` | ranged GETs | — |

`FileIO.rebase(old, new)` rewrites location prefixes before opening anything,
which is how a warehouse copied elsewhere — or the fixtures in this repo — is
readable at all. `FileIO.with_base(location)` resolves *relative* locations
against the table root, which is what a v4 table that stores them that way
needs.

### REST catalog

`RestCatalog` is `RestCatalogConfig` plus objectstore's libcurl-backed
`HttpClient`:

```mojo
var catalog = RestCatalog("https://catalog.example.com")
catalog.config.with_token(token)
catalog.config.with_warehouse("s3://warehouse")
catalog.config.vend_credentials = True
catalog.connect()                       # GET /v1/config, absorb `prefix`

for name in catalog.list_tables("db"):
    print(name)

var t = catalog.load_table("db", "orders")   # FileIO already configured
```

`GET /v1/config` (absorbing the `prefix` override), `listNamespaces`,
`listTables`, `loadTable` and a `HEAD` for existence, with 400/401/403/404/409/
419/5xx mapped onto errors that quote the server's `ErrorModel`. A loaded
table's `FileIO` is configured from the response's `config` and from every
`storage-credentials` entry, longest matching prefix first, so a vended
per-prefix STS credential is used for exactly the objects it was issued for.

`tests/rest_server.py` is a mock catalog the test runner starts; it demands
`Authorization: Bearer` and echoes the delegation header back, so the client's
headers are proved rather than assumed.

**OAuth2.** With client credentials the catalog logs in by itself:

```mojo
var config = RestCatalogConfig("https://catalog.example.com")
config.with_credential("client-id:client-secret", scope="PRINCIPAL_ROLE:ALL")
var catalog = RestCatalog(config^, FileIO.local())
catalog.connect()
```

`config.apply_properties` takes the same settings under Iceberg Java's names:

| property | default | |
|---|---|---|
| `credential` | | `client-id:client-secret`, or only a secret |
| `scope` | `catalog` | |
| `oauth2-server-uri` | `v1/oauth/tokens` | a URL, or a path under the catalog |
| `audience`, `resource` | | sent when set |
| `token-refresh-enabled` | `true` | renew the token before it expires |
| `token-exchange-enabled` | `true` | renew it by exchange before trying the credentials |
| `token-expires-in-ms` | `3600000` | a token's assumed life when the server does not say |
| `rest.auth.oauth2.trust-server-uri` | `true` | `false`: the server's config cannot change `oauth2-server-uri`, which must then be a full URL |

There is no background thread: each request first checks the token, and renews
it in the last tenth (at most five minutes) of its life. Copies of a catalog
share one token, across threads too. The server's config can set all of these
but `credential` and the last one; an HTTPS catalog cannot move the token
endpoint to plain HTTP. A token given with `with_token` is used as it is and
never renewed. When a table's `config` carries a token of its own, commits to
that table use it.

Tested against the mock, which issues tokens and refuses them once they expire;
not against a real identity provider.

**SigV4.** With PyIceberg's properties — `rest.sigv4-enabled`,
`rest.signing-name` (default `execute-api`), `rest.signing-region` and the
`client.*` credentials — every request is signed with AWS SigV4 instead of
carrying a bearer token. That is all Glue's Iceberg REST endpoint needs:

```mojo
var config = RestCatalogConfig("https://glue.eu-west-1.amazonaws.com/iceberg")
config.apply_properties({
    "rest.sigv4-enabled": "true", "rest.signing-name": "glue",
    "rest.signing-region": "eu-west-1", "warehouse": "123456789012",
})                                       # credentials: client.* or AWS_*
var catalog = RestCatalog(config^, FileIO.local())
catalog.connect()                        # the prefix comes back as catalogs/<id>
```

The REST mock accepts a SigV4 signature in place of the token and checks it
the way AWS does (`tests/sigv4_verify.py`, which botocore's signatures from
PyIceberg's own SigV4 REST client also pass). Glue itself has not been called.

### Glue catalog

`GlueCatalog` speaks the AWS Glue Data Catalog's own API — JSON 1.1 over
HTTPS, SigV4 for service `glue` — with the surface of the other catalogs:
namespaces (Glue databases, one level deep) with properties, list, load,
create, drop, rename, and the same commit operations (`append`,
`delete_where`, `overwrite`, `dynamic_partition_overwrite`, `update`, `merge`,
`update_schema`, `update_spec`), each of the writes with an optional
`branch=`, and branches and tags with `manage_snapshots` (see
[Branches and tags](#branches-and-tags)).

```mojo
from iceberg.catalog.glue import GlueCatalog

var catalog = GlueCatalog.from_properties("glue", {
    "glue.region": "eu-west-1", "warehouse": "s3://bucket/warehouse",
})
catalog.create_namespace("db")
var t = catalog.create_table("db", "orders", schema)
_ = catalog.append("db", "orders", [batch])
```

The mapping is PyIceberg's and Java's, so each reads what the other writes:
a table is a Glue table with `table_type = ICEBERG` (any case) and
`metadata_location` in its parameters, `previous_metadata_location` naming the
version before, the table properties copied in, and a `StorageDescriptor` with
the location and the columns (`iceberg.field.id`, `iceberg.field.optional`,
`iceberg.field.current`). A Glue table that is not Iceberg is refused on load,
rename and drop, and left out of `list_tables`. A commit writes the new metadata file, then
`UpdateTable` with the `VersionId` it was planned against (and `SkipArchive`,
`glue.skip-archive`, default true); a `ConcurrentModificationException` deletes
that file, reloads and retries, and a 5xx or transport failure after sending
is reported as `CommitStateUnknown` with the file kept. Glue has no rename, so
`rename_table` creates the new table pointing at the same metadata and deletes
the old one. Properties: `glue.region`, `glue.endpoint`, `glue.id` (sent as
`CatalogId`), `warehouse`, and credentials from `glue.*`, `client.*`, `s3.*`,
then `AWS_*`.

**Not verified against AWS.** `tests/glue_server.py` is the Glue the tests
use: it verifies each request's SigV4 signature, enforces `VersionId`, pages
two results at a time and has rigged conflict and applied-then-500 tables;
the branch and tag tests the other catalogs have run against it too.
`pixi run verify-glue-catalog` (gate (q′), in CI) points PyIceberg's own
`GlueCatalog` — boto3 with `glue.endpoint` — at the same mock and has both
implementations read and commit to the same tables in turn.

### SQL catalog

`SqlCatalog` runs on **sqlite.mojo or postgres.mojo**, chosen by the URI and
nothing else — every method below is the same either way. What that buys is
two different things.

Over **sqlite** a SQL catalog is **not a production catalog**: it is local
development and test parity with PyIceberg, whose quickstart default is
exactly this — a SQLite-backed `SqlCatalog` — and which is what
iceberg-rs.mojo's own fixtures already use as an oracle.

Over **PostgreSQL** the same catalog is deployable. `iceberg_tables` and
`iceberg_namespace_properties` are the tables PyIceberg's `SqlCatalog` and the
Java `JdbcCatalog` both use, the guarded `UPDATE` is a real transaction
against a real server, and several writers may share it — which is the one
thing the sqlite file cannot do. It is still not `RestCatalog`: there is no
credential vending and no server-side validation beyond the primary key.

Either way, point it at the database PyIceberg would use and each side reads
what the other wrote: same two tables, same column names, same guarded-update
concurrency scheme.

```mojo
from iceberg.catalog.sql import SqlCatalog

var catalog = SqlCatalog.local("default", "sqlite:///catalog.db", "warehouse")
catalog.create_namespace("db", {"owner": "marius"})

var t = catalog.create_table("db", "orders", schema, spec)
_ = catalog.append("db", "orders", [batch])
_ = catalog.delete_where("db", "orders", '["<","id",100]')
_ = catalog.rename_table("db", "orders", "db", "orders_v2")

# the same catalog, shared:
var shared = SqlCatalog.local(
    "default", "postgresql://iceberg@db.internal/catalog?connect_timeout=5",
    "s3://warehouse",
)
```

The URI is libpq's, so every conninfo option works — `sslmode=require`,
`connect_timeout`, `options=-csearch_path%3Dmyschema` — and it is the same
string SQLAlchemy takes, which is how PyIceberg is pointed at the same rows
(`postgresql+psycopg://…`).

Views that Java's `JdbcCatalog` or newer PyIceberg keep in the same
`iceberg_tables` (its `iceberg_type` column says which rows are views) are left
alone: no table operation lists, loads, commits to, renames or drops one. There
are no view operations, and the column is never added to a catalog without it.

Namespaces are dot-joined strings (`"db.sub"`), matching PyIceberg's own
`SqlCatalog` convention; nested namespaces are a `LIKE`-prefix match over that
string, escaped the same way PyIceberg escapes `%`, `_` and the escape
character itself. The commit path (`append`, `delete_where`, `overwrite`,
`dynamic_partition_overwrite`) writes a fresh metadata JSON file through the
same `prepare_append` / `prepare_delete` / `prepare_overwrite` machinery the
REST catalog uses, then swaps the catalog row's `metadata_location` with a
guarded `UPDATE ... WHERE metadata_location = <the value this attempt read>`
— PyIceberg's own optimistic-concurrency guard. Zero rows affected means a
concurrent commit already moved the pointer; this reloads and retries, the
same shape as the REST catalog's 409 handling, and raises once retries run
out rather than clobbering the row a successful commit just wrote.

`iceberg-mojo cat --sql sqlite:///catalog.db --table db.orders --warehouse W`
reads a table through it from the CLI, and `--sql postgresql://user@host/db`
is the same command against a server. `tools/verify_sql_catalog.py` and
`tools/verify_pg_catalog.py` are the parity checks, one per backend: writing
through `SqlCatalog` and reading the same database back with PyIceberg's, and
the other way round — including a catalog PyIceberg created from nothing over
Postgres, which this reader opens unchanged — rows compared cell-exact. The
suite's own SQL-catalog tests run twice, once per backend, whenever
`$POSTGRES_TEST_DSN` names a server (`tests/run_tests.sh` starts a throwaway
one from the conda `postgresql` package; no Docker).

## Deliberately out of scope

| Not here | Why |
|---|---|
| Compaction / `rewrite_manifests` / `rewrite_data_files` | The machinery is here — `iceberg.commit` writes a snapshot that adds and removes files — but no operation drives it, and nothing measures whether the result is any faster. |
| Row lineage for the rows `overwrite` *adds* | A v3 copy-on-write rewrite (a delete, an overwrite's filtered part, an update or a merge) now stores each moved row's `_row_id` and `_last_updated_sequence_number` in the new file, and an updated or merged row keeps its `_row_id`. The new rows an `overwrite` or `dynamic_partition_overwrite` adds are new rows and get fresh ids, as Java gives them. |
| `MERGE ... WHEN MATCHED THEN DELETE`, conditional clauses, SQL | `merge` is the upsert case only; the filter DSL and a JSON object of assignments stand in for SQL. |
| Removing a position delete *file* when a vector absorbs it | One position delete file can serve several data files, so dropping it would resurrect rows in the others. The superseded *vectors* are removed; a leftover position delete file is inert, because a reader that finds a vector ignores them. |
| Equality deletes on a partitioned table, or on v3 | One unpartitioned equality delete file applies everywhere; pairing one with a partition tuple needs a caller who knows the data. v3 replaced them with deletion vectors and v4 deprecates writing them. |
| Dynamic partition overwrite across partition specs | `UpdateSpec` changes a table's spec, and appends, deletes and overwrites work across specs; a dynamic partition overwrite is refused while live files use a spec other than the default, because their partitions cannot be compared with the new rows'. |
| Writing **format version 1** | The v1 manifest schemas are generated and would be written, but nothing verifies them — v1 has no writers left to check against. v2 and v3 are gated end to end. |
| A predicate *inside* a list or a map | `a.b > 5` on a struct leaf works; `tags.element = 'x'` is refused, because "the row matches" is not a question a per-row filter can answer about a repeated field. `is null` on the container itself does work. |
| A default that is itself a struct, list or map | A primitive default resolves at any depth, on read and on write, which is the case schema evolution produces. `UpdateSchema` refuses to set a nested default, and a nested default in metadata someone else wrote falls back to null — which is what the spec tells a reader that does not understand a default to do anyway. |
| Non-Parquet data files | ORC and Avro data files are rejected by name. Parquet is what every writer in reach produces. |
| Brotli-compressed Parquet | No Brotli in Mojo. Everything else — uncompressed, Snappy, GZIP, ZSTD, LZ4 — works. |
| Views in a catalog | View metadata files are read and written (`iceberg.view`); no catalog creates, loads, lists, replaces, renames or drops a view. |
| Encryption | Neither Parquet modular encryption nor Iceberg's `encryption-keys` are applied. |
| A *safe* filesystem commit over an object store | There is no atomic create-if-absent on S3, so two writers can both believe they won. The spec says the same; use a REST catalog. |
| `remote-signing` delegation | `vended-credentials` is implemented; remote signing is not. |
| Some variant bounds | No bounds for paths inside a variant array, nor for UUID paths, as Java writes none for the first and orders the second differently from Parquet. Nothing here prunes on variant bounds. |

## Performance

**For an end-to-end measurement, see
[taxibench.example](https://github.com/magmalake/taxibench.example)**: eight
analytical queries over 79,478,796 NYC taxi trips as an Iceberg table, answered
by this library and by PyIceberg 0.11.1, with every answer diffed between the
two before any timing is quoted. It reports p50 with p90 beside it, runs each
query in its own process, and names the thread count on both sides — pyarrow
reads Parquet multi-threaded by default and does not announce it.

At 0.7.2 that suite totals **3164.8 ms against PyIceberg's 4247.5 ms** on one
thread and **901.9 ms against 1514.1 ms** across ten, ahead on every query in
both legs. It is also where 0.7.0 through 0.7.2 came from: profiling it found
the four gaps those releases closed — no intra-file parallelism, no
metadata-only `count()`, a residual evaluated a row at a time, and a scan that
read whole files to decode four columns of nineteen.

The rest of this section is the in-repo microbenchmark, which measures one
library against one fixture rather than a whole query.

`pixi run bench` builds a one-million-row table over four data files and times
whole scans — metadata, plan, Parquet decode, casts, deletes, filter — then
runs the same scans through PyIceberg. Both sides take the **best of three,
warm**: one cold run measures the page cache and the allocator (or the
interpreter) warming up as much as it measures the scan, and it measures them
differently for the two implementations. M4, six columns (two longs, a string,
a double, a timestamp, a boolean), ZSTD — which is what PyIceberg writes.

| Scan | 0.3.1 | **0.4.0, one core** | **0.4.0, 4 workers** | PyIceberg 0.11.1 |
|---|---|---|---|---|
| full scan, 1 M rows × 6 columns | 163 ms | **35.6 ms** — 28.1 M rows/s | **12.0 ms** — 82.8 M rows/s | 7.9 ms — 126 M rows/s |
| the same, `to_table` | 159 ms | **43.3 ms** — 23.1 M rows/s | **15.5 ms** — 64.5 M rows/s | — |
| projection to 2 of 6 columns | 53 ms | **13.7 ms** — 72.7 M rows/s | **5.3 ms** — 187 M rows/s | 5.5 ms — 183 M rows/s |
| `region = 'eu'` → 200 k rows | 165 ms | **48.6 ms** — 4.1 M rows/s | **16.1 ms** — 12.4 M rows/s | 9.7 ms — 20.6 M rows/s |
| `id > 900000` → 100 k rows | 39 ms | **11.7 ms** — 8.5 M rows/s | 12.1 ms | 5.6 ms — 17.7 M rows/s |
| full scan, lazy IO | 169 ms | **35.5 ms** — 28.2 M rows/s | — | — |

`id > 900000` does not move with workers, and should not: statistics pruning
leaves one data file, so there is one task to hand out.

PyIceberg's column is **one process, not one core** — `to_arrow()` hands each
file to pyarrow, which uses its own thread pool. Against a single pyarrow
thread the same four files decode in 26.8 ms, so the comparable single-core
gap on the full scan is about 1.3×, and at four workers about 1.5×.

### Bloom filters

Off by default. Set these table properties, with the column's full dotted name
(`id`, `user.email`, `tags.element`, `m.key`), or `WriteOptions.bloom_filters`:

| property | default | |
|---|---|---|
| `write.parquet.bloom-filter-enabled.column.<name>` | unset | `true` writes a filter for the column into every row group of every new data file |
| `write.parquet.bloom-filter-fpp.column.<name>` | 0.01 | the false-positive rate |
| `write.parquet.bloom-filter-ndv.column.<name>` | unset | distinct values to size for; unset, the row group's own |
| `write.parquet.bloom-filter-max-bytes` | 1048576 | the largest filter; past it the false-positive rate rises |

These are Iceberg's own. `write.parquet.bloom-filter-adaptive-enabled` is
ignored: a filter without an `ndv` is always sized by what the row group holds.
A renamed column needs the property under its new name. Delete files get no
filters.

**What prunes.** `=` and `in` on `int`, `long`, `float`, `double`, `date`,
`time`, `timestamp`, `timestamptz`, their `_ns` forms, `string`, `binary`,
`uuid`, `fixed` and `decimal`, at the top level or in a struct, also in a file
from before `int` → `long`, `float` → `double` or a wider decimal. **What does
not**, and reads the row group instead: `boolean` (Parquet has no filter for
it), NaN, a file whose times are in another unit than the column's or `INT96`,
a decimal at another scale or in a `BYTE_ARRAY`, a file without field ids, and
any filter that is corrupt, empty or of an unknown kind.

**Decimals.** A filter is written for a decimal of precision 37 or 38 only. This
library stores every decimal in 16 bytes and a filter hashes the stored bytes;
Iceberg Java hashes the fewest bytes the precision needs, so on our files it
would take a value that is there for absent. Filters other engines wrote on
decimals are read.

**`binary`, `fixed` and DuckDB.** DuckDB before 2.0 loses rows when it filters a
`binary` column that has a bloom filter, whoever wrote the file: it hashes the
escaped text of the literal (seen with 1.5.5 on a pyarrow file; 2.0.1 is
right). Leave the filter off such columns if an older DuckDB reads the table.

**When a filter is read.** Only after min/max left the row group open, only if
an absent value would drop it, and only if the filter is at most half of what
the row group's selected chunks weigh. On object storage the filters of a file
cost one more round trip, so a file whose open row groups add up to less than
1 MiB is read without, unless the filters came with the footer (its last
512 KiB are fetched in one request, and filters sit just before it).
`ScanOptions.probe = False` turns this off.

**What it buys.** `pixi run bench-bloom` looks up one random UUID in 4 million
rows: four files of four row groups, `id uuid, account long, amount double,
note string`, filters on `id` and `account`. Min/max rule out none of the 16 row
groups. One thread, M4; the median of 7 runs of 20 lookups, every run within 8%
of it for local files and 5% for the object store. The object store is a server
on 127.0.0.1 that waits 20 ms before each answer and has no bandwidth limit, so
its MB cost less time than a real one's.

| lookup | | MB read | local files | object store |
|---|---|---|---|---|
| an id that is there, all columns | no filters | 182.7 | 226 ms | 380 ms |
| | **filters** | **21.8** (28.1) | **15.7 ms** | **207 ms** |
| the same, `account` only | no filters | 98.1 | 30.9 ms | 174 ms |
| | **filters** | **16.5** (22.8) | **3.3 ms** | 175 ms |
| an id that is nowhere, all columns | no filters | 182.7 | 231 ms | 377 ms |
| | **filters** | **10.5** (16.8) | **1.3 ms** | **132 ms** |

(In brackets, the object store's own count: nearby ranges are fetched as one,
gaps included.) The second pair is the case to know about: with few bytes to
save and a fast network, the extra round trip eats the gain. The filters add
9.3% to these files (180.6 MB to 197.4 MB) and about 1% to the time of writing
them: 1.195 s without (1.171 to 1.196) and 1.203 s with (1.201 to 1.219), three
runs each.

### Where the 163 ms was

`pixi run profile` splits a scan into stages, so a fix can be aimed rather than
guessed at. Almost all of it was in one place, and that place was not this
repository.

| stage | what it covers | 0.4.0 |
|---|---|---|
| `load` | find the metadata file, parse the JSON | 0.2 ms |
| `plan` | manifest list, manifests, entries, residuals | 0.9 ms |
| `io` | read the four data files | 1.7 ms |
| `open` | the Thrift footers | 0.1 ms |
| `decode` | parquet.mojo, nothing of Iceberg's | 32.4 ms |
| `read` | decode plus cast, deletes, residual, assembly | 35.3 ms |
| — the Iceberg layer alone | `read` minus `decode` | **2.9 ms** |
| `concat` | stitching the batches into one `ScanResult` | 7.9 ms |

**1. zstd.mojo opened libzstd once per Parquet page — 153 ms of the 163.** The
bench table is ZSTD (PyIceberg's default) and its four files hold 332 pages;
`zstd.decompress` did a `dlopen`/`dlclose` per call, which on macOS costs about
450 µs whether or not the library is already resident. Decompressing all 332
pages took **152.9 ms**, of which about 25 ms was libzstd. Fixed in zstd.mojo
0.1.1, along with the identical bug in lz4.mojo 0.1.1: the handle now lives in
a process-wide `_Global`, opened on first use and never closed. The same 332
pages now decompress in **33.5 ms**, and the fixed cost of a small
`zstd.decompress` went from ~415 µs to ~1.4 µs.

**2. parquet.mojo assembled each Arrow value a byte at a time.** `load_i64` and
friends did eight bounds-checked loads and eight shifts per `int64`; Arrow's
values buffer is the target's own layout, so it is one unaligned load.
Comparing a million `int64`s went from 10.2 ms to 1.7 ms (parquet.mojo 0.3.2).

**3. `batch_size` defaulted to 8192**, which chopped each row group into 31
batches. It does not save memory — `ParquetReader._load` materialises the whole
column chunk either way — and it multiplies the per-batch work: `concat` for
the million-row scan was 15.6 ms at 8192 and is 7.9 ms with one batch per row
group. (It costs nothing measurable in `decode`; an earlier reading that said
otherwise was measuring a cold page cache.)

**4. The kernels stopped working one row at a time where they did not have to.**
`filter_array` copies each maximal *run* of kept rows with one `extend` instead
of moving a fixed-width value byte by byte; `concat_into` never materialises an
all-ones validity bitmap when neither side has a null; a comparison operator
resolves to three booleans once instead of being re-dispatched per row; and a
UTF-8 column's predicate reads its own 32-bit offsets rather than calling
`value_extent` per row. Together: `to_table` 51 → 43 ms, `filter id>900000`
19 → 13 ms.

**5. The residual's own bool-per-row vector is the selection vector.** A batch
used to allocate a second million-entry `List[Bool]`, fill it with `True`, and
walk it to AND in what `_selection` had just computed. When there are no
position deletes — the common case — the residual's answer *is* the answer.

**6. `lazy` IO filled its sparse buffer one byte at a time**, twice, and made a
whole extra copy of it for the probe reader. It now reads the row-group extents
in offset order and fills the buffer front to back with `extend`: 47.1 → 35.5
ms, which matters because `lazy` is what the `s3://` path uses.

What is left is Parquet decoding, and about 25 ms of that 32 is libzstd.

### More than one core

`ScanOptions.num_workers` — 1 (the default, and what every caller had before
0.4.0), 0 for one per core, or a count — reads data files on
[threads.mojo](https://github.com/magmalake/threads.mojo) workers. File scan
tasks are shared-nothing: each opens its own file, decodes into its own arena,
applies its own deletes and evaluates its own residual. Each writes its result
into its own slot, so the merge afterwards is by task index and the rows and
their order do not depend on which worker finished first — there is a test for
exactly that, over every fixture table, at 1, 2, 4 and 8 workers. Concatenating
for `to_table` parallelises along the other axis: one task per column, each the
only writer of its own arena.

`pixi run bench` also builds a two-million-row table over **eight** data files:

| workers | `to_table` | speedup | `to_batches` | speedup |
|---|---|---|---|---|
| 1 | 88.7 ms | 1.00× | 71.4 ms | 1.00× |
| 2 | 48.2 ms | 1.84× | 38.8 ms | 1.84× |
| 4 | 31.1 ms | 2.85× | 22.9 ms | 3.11× |
| 8 | **25.4 ms** | 3.49× | **17.6 ms** | 4.04× |

PyIceberg reads the same table in 15.1 ms in one process.

**~4× is the ceiling, and it is not a scheduling problem.** Decoding Parquet is
mostly moving bytes, and threads.mojo's own parallel-memcpy benchmark stops
scaling at four workers on this machine for the same reason. `to_table` scales
slightly worse than `to_batches` because the concatenation it adds is a second
pass over every byte.

A scan with a `limit` ignores the file axis and stays sequential: stopping
early is only meaningful in order. It still reads each file it visits with the
whole budget, on the second axis below.

#### The second axis: inside one file

Files are only one of the two axes a scan can spend threads on, and it is the
one that runs out first. A query that touches a single data file has exactly
one file scan task, so before parquet-mojo 0.7.0 it ran on one core however
many workers were asked for — while pyarrow multithreaded across the row
groups inside that same file.

`num_workers` is therefore a budget for the scan rather than a count of files.
`_worker_split` fills the file axis first, because file scan tasks are the
coarser and the more independent unit, and hands whatever the plan is too
narrow to use to `ParquetReader.num_workers`, which spends it on the *(row
group, leaf)* pairs inside each file. The two never nest past the budget: with
`w` workers over `n` files the split is `min(w, n)` files at once and `w //
min(w, n)` threads in each, so `n >= w` — every plan wide enough to saturate
the file axis on its own — reads one file per thread exactly as it always did.

Measured against the 79.5M-row NYC-taxi table in
[taxibench.example](https://github.com/magmalake/taxibench.example) (24 monthly
files, ~1.3 GB, M4 with four performance cores; p50 of seven timed runs after a
warm-up, p90 in brackets), on the query that reads all 19 columns of one
3.5M-row file:

| workers | q7, one file, 19 columns | speedup |
|---|---|---|
| 1 | 181.7 ms (183.9) | 1.00× |
| 2 | 113.4 ms (116.3) | 1.60× |
| 3 | 90.3 ms (91.8) | 2.01× |
| 4 | 78.4 ms (79.1) | 2.32× |
| 6 | 71.7 ms (77.1) | 2.54× |
| 8 | 67.8 ms (68.8) | 2.68× |
| 10 | **64.4 ms** (66.2) | 2.82× |

This query did not move at all before — 187 ms on one worker and 191 ms on
ten, because one file is one task. PyIceberg 0.11.1 reads it in 255 ms on one
thread and 88.6 ms on ten, so the same query moved from **0.46×** to
**1.36×** its speed, and iceberg.mojo is now the faster of the two at every
worker count rather than only at one. The 24-file queries take the unchanged
path and did not move.

**The bend is at four workers, and the ceiling is what stays sequential.**
Fitting Amdahl's law to that ladder puts the serial fraction at 25–28%, which
predicts a ceiling near 3.5–4×, and four is this machine's performance-core
count rather than its ten total. That quarter of the work is what a scan does
on the calling thread after the decode returns: casting each batch to the
table's current types, evaluating the residual, applying deletes and
assembling Arrow. That, not the worker count, is where the next factor is.

### Streaming: one wave instead of one result

`to_batches()` returns a `List[RecordBatch]`, so a scan's peak memory is the
size of its whole result. That is fine for the queries in the suite above,
which all have a predicate that cuts the output down first, and it is exactly
wrong for a scan that returns most of a large table. `to_batch_reader()`
returns a `BatchReader` instead, which hands the batches out as it reads them,
so a caller that folds holds one wave rather than one result:

```mojo
var reader = t.scan().to_batch_reader(options)
while True:
    var batch = reader.next_batch()
    if not batch:
        break
    rows += batch.take().num_rows

# or, with the loop sugar — see below for why the check is not optional
var loop = t.scan().to_batch_reader(options)
for batch in loop.batches():
    rows += batch.num_rows
loop.raise_if_failed()
```

The same 79.5M-row table, one `double` column, 24 files, folded to a row
count. Peak RSS is `/usr/bin/time -l`'s maximum resident set size, one scan per
process because a high-water mark cannot be re-taken; p50 of seven processes
with p90 beside it, on an M4 with two other builds running (load average 1.9 to
2.6 throughout, and every leg measured under the same load):

| | peak RSS p50 (p90) | scan p50 (p90) |
|---|---:|---:|
| `to_batches()`, 1 worker | 978 MB (1043) | 549 ms (700) |
| **`to_batch_reader()`, 1 worker** | **319 MB (319)** | **463 ms (467)** |
| `to_batches()`, 4 workers | 1229 MB (1304) | 202 ms (450) |
| `to_batch_reader()`, 4 workers | 949 MB (1003) | 218 ms (225) |
| `to_batches()`, 8 workers | 1874 MB (1971) | 179 ms (209) |
| `to_batch_reader()`, 8 workers | 1637 MB (1810) | 189 ms (218) |

**Rows come back in the order `to_batches()` returns them, at every worker
count.** The reader consumes the plan in *waves* of `min(num_workers, files)`
data files: a wave goes through the same `_read_files` and the same merge by
task index, its batches are handed out in task order, and only then is the next
wave started. The alternative — yielding each file as its worker finished —
would have made a scan's row order depend on which core won a race, and so
differ between two runs of the same query on the same data.

What the wave costs is a barrier at its end, and that is the 6–8% the threaded
rows above give up: a wave is done when its slowest file is, where `to_batches`
would have moved that worker straight on to the next file. The memory saved
shrinks the same way, because a wave of `w` files is `w` files in flight — the
single-threaded scan, where the wave is one file, is where the 3.1× is. Single
threaded is also the case the issue was raised for: PyIceberg's streaming
`to_arrow_batch_reader()` holds 0.59 GB on the same query.

`Iterator.__next__` may raise only `StopIteration`, so a read that fails inside
`for batch in reader.batches()` cannot carry its error out of the loop. It ends
the loop and parks the message on the reader instead, which is why
`raise_if_failed()` is part of the shape and not a nicety — without it a
truncated scan reads as a complete one. `next_batch()` has no such constraint
and raises what the read raised.

`to_table()` and `to_batches()` are unchanged and are still the right call when
the result fits: they are the convenient shape, and the measurements above put
`to_batches` and the reader within a few percent of each other on time.

**What a reader holds is a wave of tasks, not a batch.** A task is decoded
whole before its first batch is handed out, so `batch_size` does not bound
memory; `files_at_once` tasks are read together, and with `overlap_io` the
next group is fetched while this one decodes. A reader therefore holds about
`2 × files_at_once` tasks' bytes, plus their decoded rows. On one data file
that only bounds anything once the file is split
(`TableScan.with_split_size`); an unsplit file is one task. Since #138 a split
task maps its file-length read buffer itself and unmaps it when done: the
allocator's buffer, reused from one split to the next on macOS, used to keep
every page any split had filled, so the scan grew to the file. `pixi run
scan-memory` measures it; 60M rows of four `long`s, one 1.8 GB file of 60 row
groups or 60 files of one, batches of 65 536 rows, peak RSS from
`/usr/bin/time -l` on an M4 Mac mini:

| table | `files_at_once` | before | after |
|---|---:|---:|---:|
| one file, 32 MiB splits (30 tasks) | 1 | 2060 MB, 1.64 s | **228 MB, 0.39 s** |
| one file, 128 MiB splits (12 tasks) | 1 | 2243 MB, 0.90 s | **503 MB, 0.39 s** |
| 60 files | 1 | 107 MB, 0.32 s | 106 MB, 0.28 s |
| one file, 32 MiB splits | 8 (default) | 3353 MB, 1.70 s | 1452 MB, 0.45 s |
| one file, unsplit (1 task) | 8 | 3776 MB, 0.48 s | 3719 MB, 0.53 s |

The time a split saved came from the same fix's other half: every task used
to build a delete flag per row of its *file*, and walk it, even with no
deletes to apply.

### Nested columns

The same benchmark over 200 000 rows of `id long`, `addr struct<city string,
zip int>` and `tags list<string>` (two elements a row on average), which
`pixi run bench` also builds:

| Scan | 0.3.1 | **0.4.0** | PyIceberg 0.11.1 |
|---|---|---|---|
| full scan, struct + list | 63 ms | **13.5 ms** — 14.8 M rows/s | 4.4 ms — 45.3 M rows/s |
| projection `addr.city, id` | 14 ms | **4.3 ms** — 46.3 M rows/s | 3.5 ms — 56.8 M rows/s |
| `addr.city = 'eu'` → 36 923 rows | 36 ms | **15.9 ms** — 2.3 M rows/s | 5.0 ms — 7.4 M rows/s |
| `addr.zip > 90000` → 18 460 rows | 18 ms | **8.0 ms** — 2.3 M rows/s | 4.6 ms — 4.0 M rows/s |

The row worth reading is the second — **3.1× the full scan** — which is the
sub-field projection actually pruning the Parquet read rather than throwing
decoded columns away.

### Writing

The same million rows, appended to a fresh table in four commits of 250 000 —
building the Arrow batches, writing the Parquet, reading the footers back for
the statistics, writing the manifest, the manifest list and the
`metadata.json`, all inside the measurement:

| | iceberg.mojo | PyIceberg 0.11.1 |
|---|---|---|
| append 1 M rows × 6 columns, 4 commits | 233 ms — **4.28 M rows/s** | 165 ms — 6.03 M rows/s |
| Parquet written (zstd) | 3 MB | 9 MB |

1.4× slower, and the whole of that is the Parquet *encoder*: the manifest, the
manifest list and the metadata are four small Avro files and one JSON document
per commit. The 3 MB against 9 MB is a difference in dictionary encoding, not
in content — PyIceberg reads all 1 000 000 rows back out of those four files
and agrees on every column, including both null counts. (This was 917 ms
before zstd.mojo 0.1.1: the writer paid the same per-page `dlopen`.)

### Planning over many manifests

Planning touches no Parquet at all: it reads the snapshot's manifest list and
then every manifest the list does not let it skip, one `manifest_entry` per
data file. That is pure Avro. 0.4.2 moved both readers onto avro.mojo's
schema-compiled `RecordCursor`, which cut the *per-entry* cost 4.3× and left
a fixed ~114 µs per manifest that decoding entries was never part of. 0.4.3
goes after that fixed cost.

`pixi run bench` builds two tables of **500 manifests** each (one commit per
manifest, by this library's own writers), differing only in how many entries
a manifest holds, and times `plan_files()` warm, best of five. Two entry
counts is what separates the two costs — `t = manifests × (fixed + entries ×
per_entry)`, so the slope is the per-entry cost and the intercept is what
opening a manifest costs on its own:

| | 0.4.2 | **0.4.3** | |
|---|---|---|---|
| 4 entries each — 2 000 file tasks | 62.3 ms | **21.4 ms** | 2.9× |
| 20 entries each — 10 000 file tasks | 84.0 ms | **43.4 ms** | 1.9× |
| per entry | 2.71 µs | 2.74 µs | — |
| **fixed, per manifest** | **113.7 µs** | **31.9 µs** | **3.6×** |

(Measured back to back in one session on an M4; the 0.4.2 column is the same
binary the 55.4 / 74.2 ms above were taken from, on a slightly busier
machine.)

Nothing about decoding an entry changed — the per-entry column is flat, as it
should be. What changed is that a scan now carries a `ManifestCache`. Five
hundred manifests written by one writer carry five hundred byte-identical
copies of the same 5 KB `avro.schema`, the same Iceberg `schema` and the same
`partition-spec`, and 0.4.2 parsed every copy of all three. The cache is keyed
on those bytes *before* they are parsed — byte equality is the cheap
sufficient condition — and holds everything they determine: avro.mojo's
compiled decode plan, the parsed schema and spec, the partition type, and the
`_EntrySlots` slot table. The hash over the key is only a filter; a hit is
confirmed by comparing the bytes, so a collision is slow and never wrong.

**What is left.** Of the 31.9 µs a manifest still costs before its first
entry:

| | µs/manifest |
|---|---|
| `open` + `read` + `close` of the file | 11.5 |
| the manifest list's own entry for it | ~3 |
| OCF header (the metadata map) | ~2 |
| the cursor's slot buffers, one set per file | ~3 |
| shape lookup, `DataFile` assembly, evaluators | the rest |

The file read is now **36% of the fixed cost and 27% of the whole plan**, and
it is a floor: 500 files of about 4 KB, one `open`/`read`/`close` each, at
~11 µs apiece on this machine — a raw `open()` + `read_bytes()` with no
`FileIO` around it measures the same. There is no range-coalescing to be had
across separate files and caching their *contents* would be a different
promise, so this library does not. The next measurable item is the cursor's
slot buffers: one `List` per slot is allocated per file, and a cursor
recycled across files with the same plan would save about 3 µs of the 32.

### What still falls back to `Datum`

The kernels cover every comparison (`=`, `!=`, `<`, `<=`, `>`, `>=`), `in`,
`not-in`, `is-null`, `not-null`, `is-nan`, `not-nan`, `starts-with` and
`not-starts-with` over integral, floating-point and byte-shaped columns, and
`and`/`or`/`not` over the resulting bitmaps. Three shapes still build a `Datum`,
and only for the leaf that needs one:

1. **any predicate on a `decimal` column.** Arrow stores a decimal as a 16-byte
   little-endian two's complement, which a byte compare does not order.
2. **`starts-with` on a column that is not byte-shaped** — which the binder
   should already have rejected, so this is belt and braces.
3. **`ScanResult.value`, `to_csv` and `to_json`**, which are asking for a tagged
   value by definition. A nested cell has no scalar to be: `value` hands back
   its canonical JSON as a string `Datum`, and `cell` gives the same text
   without the `Datum` around it.

A predicate on a *constant* column — an identity partition value, an
`initial-default` — is evaluated once for the whole batch rather than per row.

## Install

```sh
pixi shelf add iceberg-mojo
```

Working with a coding agent? `npx skills add mojoshelf/mojoshelf --skill mojoshelf-consume --yes` teaches it to find and install tins itself — it installs the `shelf` CLI too.

That resolves the tin from [mojoshelf](https://mojoshelf.org) and adds it — along with the tins it depends on — as **pixi git source dependencies**. magmalake tins are not published to a conda channel, so `pixi add iceberg-mojo` will not find them.

`iceberg-mojo` sits at the top of the stack, so this pulls every tin beneath it — that is expected, not a misconfiguration.

Consume it with:

```
-I ../iceberg.mojo/src -I ../hashes.mojo/src -I ../avro.mojo/src \
-I ../thrift.mojo/src -I ../snappy.mojo/src -I ../parquet.mojo/src \
-I ../roaring.mojo/src -I ../objectstore.mojo/src \
-I ../zstd.mojo/src -I ../lz4.mojo/src -I ../brotli.mojo/src \
-I ../threads.mojo/src -I ../sqlite.mojo -I ../postgres.mojo/src
```

Sibling tins are consumed by **source path**, not as pixi packages:
pixi-build-mojo emits a precompiled artifact built with the pinned
`mojo-compiler` (1.3.0), and any other compiler refuses to load
it. Source paths work with any compiler that can build the sources. The four FFI tins (objectstore, zstd, lz4, brotli) are *also*
pixi git source dependencies, which is what installs their C shims into the
environment; a consumer needs the same. sqlite.mojo and postgres.mojo (the SQL
catalog's two backing stores) are the same shape — a git dependency purely so
pixi installs `libsqlite` / `libpq`, with the Mojo source itself still coming
from the path checkout — except sqlite.mojo's package directory is `sqlite/`
at its repo root, not `src/`, so the include path is `-I ../sqlite.mojo`, not
`-I ../sqlite.mojo/src`.
threads.mojo has no shim at all — it calls the pthread symbols libc already
exports — so a source checkout is all it needs. The same precompiled-package
problem (a `.mojoc` loads only in the compiler that built it) rules out EmberJson, which is why `iceberg.json` is a small in-repo
parser.

### Working on this repo instead

```sh
pixi run test              # starts the REST mock, MinIO and
                           # a throwaway PostgreSQL server
pixi run cli               # builds build/iceberg-mojo
pixi run bench             # scans and appends, against PyIceberg
pixi run bench-bloom       # point lookups with and without bloom filters
pixi run profile           # per-stage profile of a scan: where the time goes
pixi run verify-writes     # writes 10 tables; PyIceberg and DuckDB read them
pixi run verify-sql-catalog # SqlCatalog vs PyIceberg's, both directions
pixi run verify-pg-catalog  # the same, over PostgreSQL
pixi run spark-oracle      # theta stats and variants against Spark (local)
```

### Checking against Spark

`pixi run spark-oracle` checks theta statistics and variant columns against
Spark 4.1.4 with the Java Iceberg runtime 1.12.0, in both directions. It is
not part of CI, which has no JVM. It needs a JDK 17+ (`java` on `PATH` or
`JAVA_HOME`) and `uv`. On its first run it downloads the Spark binary
distribution from the Apache archive and the `iceberg-spark-runtime` jar from
Maven Central, checks their checksums, and keeps them in
`$SPARK_ORACLE_HOME` (default `build/spark-oracle`), outside git. Spark reads
our tables by their metadata file and writes its own into a Hadoop catalog
under `build/spark-oracle-work`. Each check prints `ok` or `FAIL`, and the
exit status is the verdict. `tools/spark_oracle/spark_oracle.py` describes
the five checks.

`pixi run spark-oracle --fixtures tests/fixtures/spark` also regenerates the
two small Spark-written tables in `tests/fixtures/spark`. The test suite
reads them, so CI still checks that we read Spark's files.

## API

| Module | What it gives you |
|---|---|
| `iceberg.json` | `parse_json`, `Json` — an arena DOM with exact `Int64` handling |
| `iceberg.types` | `TypeStore`, `NestedField`, the primitive kinds |
| `iceberg.schema` | `Schema` — `find_field(id)`, `find_by_name` (dotted), `select(ids)`, `struct_path` |
| `iceberg.values` | `Datum`, `compare`, Appendix-D binary and JSON single values |
| `iceberg.transforms` | `Transform`, `PartitionSpec`, `SortOrder`, `bucket_of` |
| `iceberg.expressions` | `parse_filter`, `bind`, projections, the two evaluators |
| `iceberg.metadata` | `TableMetadata`, `Snapshot`, `SnapshotRef`, snapshot selection |
| `iceberg.manifest` | `read_manifest_list_io`, `read_manifest_io`, `DataFile` (with `encode`/`decode`), `encode_data_files`, `decode_data_files`, `ManifestCache` |
| `iceberg.wire` | the byte primitives of `DataFile`'s wire form |
| `iceberg.puffin` | `PuffinFile`, `PuffinWriter`, `BlobMetadata`, `read_deletion_vector`, `read_theta_sketch` |
| `iceberg.theta` | `ThetaSketch`, `CompactThetaSketch`, `ThetaUnion`, `murmur3_x64_128` — DataSketches theta sketches |
| `iceberg.stats` | `write_table_stats`, `with_statistics`, `set_statistics_body`, `column_ndv`, `read_column_sketch` |
| `iceberg.kernels` | the columnar kernels: `cast_array`, `constant_array`, `filter_array`, `concat_into` |
| `iceberg.nested` | the same kernels for a struct/list/map tree: `cast_column`, `filter_tree`, `concat_tree`, `cell_json`, `flatten_leaf` |
| `iceberg.read` | `ScanResult`, `ScanOptions` (`limit`, `lazy`, `prune`, `probe`, `batch_size`, `num_workers`), `NameMapping`, the metadata columns |
| `iceberg.prune` | `stored_forms`, `plan_probes` — row groups ruled out by bloom filters and dictionaries |
| `iceberg.batch` | `ColumnBuilder` (`list<primitive>` too), `NestedBuilder`, `batch_of`, `batch_of_columns` — Mojo values to an Arrow batch; `list_at`, `strings_at`, `ints_at`, `floats_at`, `bools_at` — a list cell back |
| `iceberg.write` | `write_data_files`, `WriteOptions`, bound truncation, partition paths |
| `iceberg.manifest_write` | `write_manifest`, `write_manifest_list`, the per-version Avro schemas |
| `iceberg.append` | `prepare_append`, `AppendResult`, metadata file naming |
| `iceberg.commit` | `prepare_commit`, `FileChanges` — a snapshot that adds *and* removes |
| `iceberg.delete` | `prepare_delete`, `prepare_overwrite`, `write_deletion_vectors`, `write_position_deletes`, `write_equality_deletes` |
| `iceberg.update_schema` | `UpdateSchema` (`add_column`, `add_nested_column`, `rename_column`, `make_column_optional`, `update_column_type`, `delete_column`, `move_first`, `move_before`, `move_after`, `union_by_name`), `prepare_schema_update`, `schema_update_body` |
| `iceberg.update_spec` | `UpdateSpec` (`add_field`, `remove_field`, `rename_field`), `prepare_spec_update`, `spec_update_body` |
| `iceberg.manage_snapshots` | `ManageSnapshots` (`create_branch`, `create_tag`, `replace_branch`, `replace_tag`, `fast_forward`, `rename_branch`, `drop_branch`, `drop_tag`, retention setters), `prepare_ref_update`, `ref_update_body`, `branch_state`, `onto_branch` |
| `iceberg.maintain` | `expire_snapshots`, `expire_with_policy`, `ExpirePolicy`, `plan_expiry`, `delete_expired_files`, `ExpireResult` |
| `iceberg.orphans` | `remove_orphan_files`, `plan_orphan_files`, `delete_orphan_files`, `OrphanOptions`, `OrphanResult`, `referenced_locations`, `list_with_times` |
| `iceberg.metadata_log` | `trim_metadata_log`, `write.metadata.previous-versions-max`, `write.metadata.delete-after-commit.enabled` |
| `iceberg.view` | `ViewMetadata`, `ViewVersion`, `ViewRepresentation`, `ViewHistoryEntry`, `ViewProperties`, `read_view_metadata`, `write_view_metadata`, `new_view_metadata_location` |
| `iceberg.scan` | `TableScan`, `FileScanTask`, `BatchReader` — `plan_files`, `plan_files_with`, `to_table`, `to_batches`, `to_batch_reader`, `count` |
| `iceberg.inspect` | `metadata_table` — `snapshots`, `history`, `refs`, `metadata_log_entries`, `manifests`, `files` as Arrow batches; `batch_json` |
| `iceberg.io` | `FileIO` over local, S3, GCS, Azure and HTTP |
| `iceberg.catalog.filesystem` | `Table`, `AppendFiles`, `FilesystemCatalog` |
| `iceberg.catalog.rest` | `RestCatalog`, `RestCatalogConfig`, `LoadTableResult` |
| `iceberg.catalog.oauth2` | `OAuth2Config`, `OAuth2Session`: tokens for `RestCatalog` |
| `iceberg.catalog.sql` | `SqlCatalog`, `NamespacePropertiesUpdateSummary` — local dev / PyIceberg parity, not production connectivity |

```mojo
from iceberg.catalog.filesystem import Table
from iceberg.read import ScanOptions

def main() raises:
    var t = Table.load_local("/warehouse/db/orders")

    var options = ScanOptions()
    options.limit = 100
    options.lazy = True

    var wide = ScanOptions()
    wide.num_workers = 0        # one worker per core; 1 is the default

    var rows = (
        t.scan()
        .filter('["and",[">","id",2],["=","region","eu"]]')
        .select(["id", "region", "amount", "_file", "_pos"])
        .to_table(options)
    )
    print(rows.num_rows(), "rows")
    print(rows.to_json())

    for batch in t.scan().to_batches(wide):  # Arrow, straight off the kernels
        print(batch.num_rows, batch.num_columns())

    # `COUNT(*)` off the manifests: every `DataFile` carries its `record_count`,
    # so an unfiltered count reads no data file at all — 1.65 ms on the 79.5M-row
    # taxi table against PyIceberg's 12.7 ms. A scan the manifests cannot answer
    # for — one with a delete file, or a filter the partitioning does not decide
    # — falls back to reading, per file, so only the part that needs reading is
    # read.
    print(t.scan().count())

    # The same batches in the same order, one at a time, so a fold over a
    # large scan holds one wave of files instead of the whole result.
    var reader = t.scan().to_batch_reader(wide)
    var seen = 0
    for batch in reader.batches():
        seen += batch.num_rows
    reader.raise_if_failed()  # a loop cannot raise; this is where a read
    print(seen, "rows")       # failure comes out
```

Nested columns need no separate API — a dotted name is a column name, and a
nested cell prints as JSON:

```mojo
    # `addr` comes back holding only `city`; `addr.zip` is never decoded.
    var some = t.scan().select(["addr.city", "id"]).to_table()

    # A predicate on a struct leaf, and one on the container itself.
    var eu = t.scan().filter('["=","addr.city","eu"]').to_table()
    var no_tags = t.scan().filter('["is-null","tags"]').to_table()

    print(eu.cell(0, 1))     # {"city":"eu","zip":10}
    print(eu.to_json())      # nested, all the way down
    print(eu.to_csv())       # the same JSON, as one CSV field
```

Building a nested batch to write takes one JSON value per row:

```mojo
from iceberg.batch import ColumnBuilder, NestedBuilder, batch_of_columns

    var ids = ColumnBuilder.of(schema, 1)
    var addr = NestedBuilder.of(schema, 2)      # struct<city, zip>
    var tags = NestedBuilder.of(schema, 3)      # list<string>
    var props = NestedBuilder.of(schema, 4)     # map<string, long>
    ids.add(Datum.long_(1))
    addr.add('{"city":"eu","zip":10}')
    tags.add('["a","b"]')
    props.add('{"keys":["x","y"],"values":[1,2]}')
    var batch = batch_of_columns(
        [ids^.build_tree(), addr^.build(), tags^.build(), props^.build()]
    )
```

```mojo
from iceberg.batch import ColumnBuilder, batch_of
from iceberg.catalog.filesystem import FilesystemCatalog
from iceberg.schema import Schema
from iceberg.transforms import PartitionField, PartitionSpec, parse_transform
from iceberg.values import Datum

def main() raises:
    var catalog = FilesystemCatalog.local("/warehouse")
    var schema = Schema.parse(
        '{"schema-id":0,"type":"struct","fields":['
        '{"id":1,"name":"id","required":true,"type":"long"},'
        '{"id":2,"name":"region","required":true,"type":"string"}]}'
    )
    var spec = PartitionSpec(
        0,
        [
            PartitionField.single(
                2, 1000, String("region"), parse_transform("identity")
            )
        ],
    )
    var table = catalog.create_table("db", "orders", schema, spec)

    var ids = ColumnBuilder.of(schema, 1)
    var region = ColumnBuilder.of(schema, 2)
    for k in range(1000):
        ids.add(Datum.long_(Int64(k)))
        region.add(Datum.string_("eu" if k % 2 == 0 else "us"))

    var tx = table.new_append()
    tx.add(batch_of([ids^, region^]))
    print(tx.commit(), "rows committed")
    table.refresh()

    # Copy-on-write, because that is the default. `merge-on-read` writes
    # deletion vectors on v3 and position delete files on v2 — either through
    # the `write.delete.mode` table property or as an argument here.
    print(table.delete_where('["=","region","us"]'), "rows deleted")
    table.refresh()

    # And the files nothing points at any more, once the old snapshots go.
    var expired = table.expire_snapshots(keep_last=1)
    print(len(expired.expired), "snapshots,", expired.total_deleted(), "files")
```

### Filter DSL

Filters are a JSON S-expression — deliberately the same grammar
[iceberg-rs.mojo](https://github.com/magmalake/iceberg-rs.mojo) speaks, so one
filter string can be handed to both and the two plans diffed directly.

```jsonc
["=",  "col", <literal>]     ["!=", "col", <literal>]
["<",  "col", <literal>]     ["<=", "col", <literal>]
[">",  "col", <literal>]     [">=", "col", <literal>]
["is-null", "col"]           ["not-null", "col"]
["is-nan",  "col"]           ["not-nan",  "col"]
["starts-with", "col", "prefix"]        ["not-starts-with", "col", "prefix"]
["in", "col", [<literal>, …]]           ["not-in", "col", [<literal>, …]]
["and", <filter>, <filter>, …]          ["or", <filter>, <filter>, …]
["not", <filter>]            ["true"]   ["false"]
```

Literals are typed **against the column**, not by their JSON shape: `["=","id",3]`
on a `long` column produces a long, dates and timestamps accept either an ISO-8601
string or the raw integer, and decimals accept a string.

A column name may be **dotted** to reach inside a struct — `addr.city`,
`shipping.address.zip` — and such a predicate prunes on that leaf's own
statistics. `is-null` and `not-null` also apply to a struct, a list or a map
itself (`["is-null","tags"]`). Anything else on a container, and any predicate
that would have to look *inside* a list or a map (`tags.element`,
`props.value`), is refused with a message saying so.

## CLI

```sh
iceberg-mojo describe  <table>
iceberg-mojo schema    <table>
iceberg-mojo snapshots <table>
iceberg-mojo files     <table> [options]
iceberg-mojo cat       <table> [options]
iceberg-mojo inspect   <table> <name> [--schema]
iceberg-mojo remove-orphan-files <table> [--older-than 3d] [--delete]
```

`remove-orphan-files` prints the [orphan files](#delete-and-overwrite) with
their sizes, then their count and total bytes. It is a dry run unless
`--delete` is given. `--older-than` takes a duration (`36h`, `4d`; default
`3d`); under `24h` it also needs `--allow-short-older-than`.

`inspect` prints a [metadata table](#metadata-tables) as JSON rows, or its
columns and Arrow types with `--schema`.

`<table>` is a `metadata.json`, a table directory, a `file://` or `s3://` URI,
or — with `--rest URL --table NS.NAME` — a table in a REST catalog, or —
with `--sql URI --table NS.NAME` — a table in a SQL catalog (local dev / test
parity with PyIceberg, not a production catalog; see [SQL
catalog](#sql-catalog)).

| Option | |
|---|---|
| `--snapshot ID`, `--ref NAME`, `--as-of MS` | which snapshot |
| `--filter DSL` | a row filter in the DSL above |
| `--select a,b,c` | project; `cat` also takes `_file`, `_pos`, `_spec_id`, `_partition`, `_row_id`, `_last_updated_sequence_number` |
| `--limit N`, `--format csv\|json` | `cat` output |
| `--lazy` | fetch only the footer and the row groups needed |
| `--rebase FROM=TO` | rewrite location prefixes |
| `--property K=V` | a storage property, e.g. `s3.endpoint` |
| `--rest URL`, `--table NS.NAME`, `--token T`, `--warehouse W`, `--no-vend` | REST catalog |
| `--sql URI`, `--table NS.NAME`, `--warehouse W` | SQL catalog, e.g. `--sql sqlite:///catalog.db` |

```sh
iceberg-mojo cat tests/fixtures/dv_v3 \
  --rebase 'file:///…/warehouse/db=tests/fixtures'
```

## Fixtures

Twelve tables, one coherent warehouse, ~2.1 MB with their Parquet. Full detail in
[`tests/fixtures/PROVENANCE.md`](tests/fixtures/PROVENANCE.md);
`tools/make_fixtures.sh` regenerates everything.

| Table | What it is for | Built by |
|---|---|---|
| `unpartitioned` | the base case | iceberg-rust 0.10.1 |
| `ident_part` | `identity(region)` | iceberg-rust 0.10.1 |
| `bucket_part` | `bucket[4](id)` | iceberg-rust 0.10.1 |
| `day_part` | `day(ts)` | iceberg-rust 0.10.1 |
| `trunc_part` | `truncate[3](region)` | iceberg-rust 0.10.1 |
| `evolved` | add + rename a column, promote `int`→`long` | PyIceberg 0.11.1 |
| `deletes_v2` | v2 with a **position delete file** | PyIceberg + a delete-manifest writer |
| `eq_deletes_v2` | v2 with **equality deletes**, one of them on a NULL | `tools/make_delete_tables.py` |
| `dv_v3` | **v3 with two deletion vectors** in a Puffin file | `tools/make_delete_tables.py` |
| `nested_v2` | every nested shape at once: struct, `list<string>`, `map<string,long>`, `list<struct>`, `list<list<int>>`, `map<int,struct>`, struct-in-list-in-struct | `tools/make_nested_tables.py` |
| `nested_evo_v2` | schema evolution **inside** a struct: a field added, one renamed, `int`→`long` | `tools/make_nested_tables.py` |
| `nested_part_v2` | partitioned by `identity(addr.city)` — a nested struct leaf | `tools/make_nested_tables.py` |

Three of these were not writable by anything to hand, and the workarounds are
recorded rather than hidden:

- **`deletes_v2`.** PyIceberg's `Table.delete()` falls back to copy-on-write
  (*"Merge on read is not yet supported"*), so the position delete file was
  written with a `ManifestWriterV2` subclass reporting `ManifestContent.DELETES`.
- **`eq_deletes_v2`.** PyIceberg has no equality-delete writer and *refuses to
  plan* a scan of such a table at all, so DuckDB is its only oracle.
- **`nested_v2`.** PyIceberg 0.11.1 cannot answer a filter on a list or a map
  at all — `tags IS NULL` raises *"Cannot explicitly project List or Map
  types"* — so DuckDB is the only oracle for that one filter, and
  `oracle/rows_duckdb_<k>.json` exists for all six filters of all three nested
  tables. `tools/make_nested_fixtures.sh` rebuilds just these three in place.
- **`dv_v3`.** PyIceberg cannot write v3 metadata
  (`TableMetadataV3.model_dump_json` raises `NotImplementedError`) but every v3
  Avro struct is present in it, so the snapshot was assembled from those. Doing
  so surfaced a real PyIceberg bug: `ManifestWriter.new_writer` builds the
  in-memory record schema from `DEFAULT_READ_VERSION` (2) while writing the
  file at the writer's own version, so a v3 manifest silently writes null for
  `first_row_id`, `referenced_data_file`, `content_offset` and
  `content_size_in_bytes`.

Verifying the *write* path found the same bug facing the other way.
`ManifestList` and `ManifestFile` are read with
`MANIFEST_LIST_FILE_SCHEMAS[DEFAULT_READ_VERSION]` and
`MANIFEST_ENTRY_SCHEMAS[DEFAULT_READ_VERSION]`, and `DEFAULT_READ_VERSION` is
2, so field **520 (`first_row_id`)** and the v3 `data_file` fields 142–145 are
dropped on the way *in* as well. PyIceberg therefore reports `first_row_id =
None` for manifests that plainly carry it, and cannot be the oracle for v3 row
lineage. `tools/verify_written.py` uses **fastavro** for that layer instead: it
decodes with the schema the file itself carries, and confirms the manifest
list's `first_row_id` values tile `0..next-row-id` exactly.

## Notes for the next reader

Eleven things this implementation got wrong first, and the gates caught:

1. **`!=` and `not-in` must never prune on bounds.** A bound is not necessarily
   a value that occurs — string upper bounds are rounded *up* — so
   `lower == upper == X` does not prove every value is `X`.
2. **Mojo's `Int64` `//` and `%` already floor** (Python semantics, on both
   toolchains). A hand-rolled `floor_div` that "corrects" them puts every
   pre-epoch timestamp one day early.
3. **The `snapshots` array is not in chronological order.** iceberg-rust writes
   it in hash order. Find the oldest snapshot by sequence number, not position.
4. **parquet.mojo's `load_i32`/`load_i64`/`load_f32`/`load_f64` take an
   *element* index, not a byte offset.** Passing `8 * i` reads eight elements
   past where you meant, and only row 0 looks right.
5. **Row positions must survive pruning.** Delete positions are absolute
   positions in the data file, so row groups are read one at a time with their
   absolute offset, and page pruning is off whenever a position matters.
6. **A `<V>-<uuid>.metadata.json` name cannot detect a race by itself.** Two
   writers at the same version pick different uuids, so both `create` calls
   succeed and one commit is lost. Java gets atomicity here only from
   `v<N>.metadata.json`, whose name is deterministic; everything else gets it
   from a catalog. This commits by checking that the file it based its version
   on is still the newest, writing, and then checking that nobody else claimed
   the same version — which closes the window but does not eliminate it, and
   the spec says as much.
7. **Truncating an upper bound stops it bounding.** `truncate(16)` on a lower
   bound is free; on an upper bound the result has to be incremented — the
   last code point of a string, the last byte below `0xFF` of a binary — and
   when every unit is already at its maximum the bound has to be *omitted*
   rather than written short.
8. **A relative `file://` location is not a URI.** `file://build/x` parses as
   host `build`, path `/x`, so handing one to an object store's URI parser
   silently addresses the wrong thing. Local locations lose their scheme
   before they get there.
9. **A projection that reaches inside a struct renumbers it.** `select(["a.c"])`
   gives back a struct whose only field is `c`, so the child position of `c` in
   the *projected* type is 0 whatever it was in the table schema. A filter leaf
   inside that column has to record its path against the projected type, not
   against the schema, or `a.c > 5` silently reads `a.b`.
10. **A Parquet statistics predicate must address a leaf by its dotted path.**
   `addr.city` and a top-level column called `city` are two different leaves
   with the same short name; pruning on the wrong one drops rows.
11. **A null container is not an empty one.** A null list has `n + 1` equal
   offsets over an empty child, an empty list has the same offsets and a
   *valid* bit, and the difference survives Parquet only if the definition
   levels do. Half the nested fixtures exist to keep the two apart.

Two upstream bugs the nested gates turned up, both reproducible without any
Iceberg in the picture:

- **pyarrow 25.0.1 miscounts a fixed-width leaf under a `list<struct>`.**
  Write a `list<struct<s: string, i32: int32>>` in which some rows' lists are
  null or empty, and the Parquet `Statistics` for `i32` claim more non-null
  values than the file's own data contains — the empty-container slots are
  counted as present. The `string` leaf beside it is correct, and reading the
  values back gives the right answer, so it is the statistics alone.
  `tools/verify_written.py` therefore gates our `null_value_counts` against the
  level records the rows imply and names the leaves where pyarrow disagrees
  with itself.
- **PyIceberg 0.11.1 loses the null on a `list<struct>` and a
  `map<K, struct>`.** A null list of structs comes back as `[]` — on the way
  *out* as well as in: a fixture PyIceberg writes from `None` has `[]` in the
  Parquet file. pyarrow reading the same file directly, DuckDB 1.5.5 and this
  library all say null. It also cannot *filter* on a list or a map at all
  (`Cannot explicitly project List or Map types`), which is why DuckDB is the
  oracle for `["is-null","tags"]`.


## License

Apache-2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
