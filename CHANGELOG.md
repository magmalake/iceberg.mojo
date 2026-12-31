# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

Releases before 0.6.0 predate this file; their contents are in the commit log
(each release is one commit whose subject begins with its version).

## [Unreleased]

## [0.18.4] - 2026-12-31

### Changed

- Pins objectstore-mojo 0.8.3 and evloop-mojo 0.3.0, which take TLS from the [`tls`](https://github.com/magmalake/tls.mojo) package. A build from source needs `-I ../tls.mojo/src` too.

### Fixed

- A server that closes an https connection while a request is being sent is an error on Linux too. It raised `SIGPIPE`, which ended a program that doesn't ignore it.

## [0.18.3] - 2026-12-27

### Changed

- The SQL catalog uses [ehsanmok/sqlite](https://github.com/ehsanmok/sqlite) 0.3.0, not our fork of it, sqlite-mojo. An environment can't have both, and `sqlite` is also the name of conda-forge's package with the `sqlite3` command, which can't be installed beside it.

## [0.18.2] - 2026-12-26

### Changed

- Calls C through the [`libc`](https://github.com/magmalake/libc.mojo) package, as its dependencies do.
- Pins objectstore-mojo 0.8.2, evloop-mojo 0.2.0, parquet-mojo 0.18.2, arrow-mlake-mojo 0.5.4, postgres-mojo 0.4.7, threads-mojo 0.8.0, brotli-mojo 0.3.1.

## [0.18.1] - 2026-12-26

### Fixed

- Pins objectstore-mojo 0.8.1: a process forked after a request no longer
  shares its parent's connections, which could mix up their responses.

## [0.18.0] - 2026-12-26

### Changed

- Depends on parquet-mojo, which now has every codec, instead of parquet-full-mojo.
- Pins objectstore-mojo 0.8.0, evloop-mojo 0.1.3, parquet-mojo 0.18.1, lz4-mojo 0.3.0, brotli-mojo 0.3.0.
- libcurl is gone: requests go through evloop and OpenSSL. HTTP proxies (`https_proxy` and the like) are no longer used.

## [0.17.2] - 2026-12-25

### Changed

- Pins arrow-mlake-mojo 0.5.3, brotli-mojo 0.2.6, evloop-mojo 0.1.2, lz4-mojo 0.2.6, sqlite-mojo 0.4.6, parquet-mojo 0.17.3.

## [0.17.1] - 2026-12-24

### Changed

- Builds without compiler warnings: two doc strings and an unused initial value.

## [0.17.0] - 2026-12-24

### Added

- `iceberg.view`: view metadata, as in iceberg-cpp 0.5.0. `ViewMetadata`,
  `ViewVersion`, `ViewRepresentation`, `ViewHistoryEntry` and `ViewProperties`,
  with JSON both ways and `validate`; `read_view_metadata` and
  `write_view_metadata` for the files, gzipped by default. No catalog has view
  operations.
- OAuth2 login for `RestCatalog`: `config.with_credential("id:secret")`, or
  Iceberg Java's properties (`credential`, `scope`, `oauth2-server-uri`,
  `audience`, `resource`, `token-refresh-enabled`, `token-exchange-enabled`,
  `token-expires-in-ms`). The token is renewed before it expires, by exchange
  or with the credentials. `rest.auth.oauth2.trust-server-uri = false` keeps
  the server from choosing the token endpoint.
- Commits through `RestCatalog` use the token a table's `config` carries,
  exchanging it first when it is a typed one.

### Changed

- `RestCatalog.connect` takes `token` and the OAuth2 properties from the
  server's config, not only `prefix`.

### Fixed

- `SqlCatalog` no longer treats views as tables. Java's `JdbcCatalog` and newer
  PyIceberg keep views in `iceberg_tables` too, marked by an `iceberg_type`
  column that was never read: `list_tables` listed them, `drop_table` and
  `rename_table` changed their rows. Now no table operation sees them,
  creating or renaming a table onto a view's name says a view has it, and
  `drop_namespace` refuses a namespace that still holds one.
- `GlueCatalog.drop_table` refuses a Glue table that is not Iceberg; it used to
  delete it. It now calls `GetTable` first.
- `SqlCatalog.drop_namespace` refuses a namespace that has child namespaces, as
  Java's `JdbcCatalog` and PyIceberg do. It used to delete the namespace's
  properties and report success, though the namespace still existed.
- Reading gzipped table metadata checks the CRC-32 and length, so a corrupted
  file raises instead of being parsed.
- An integer that does not fit 64 bits raises. It used to wrap to another
  number, in table metadata and in filter literals: `["=","id",
  18446744073709551617]` matched `id` 1. Where the text is copied, as in column
  defaults and properties, its digits are now kept.

## [0.16.0] - 2026-12-23

### Added

- `=` and `in` rule out row groups by their Parquet bloom filters, and by their
  dictionaries when every data page is certainly dictionary-encoded, where
  min/max statistics cannot. Filters are fetched before the column chunks, and
  only where they can save more than they cost. `ScanOptions.probe = False`
  turns it off.
- Writes bloom filters for the columns named by
  `write.parquet.bloom-filter-enabled.column.<name>`, with
  `write.parquet.bloom-filter-fpp.column.<name>`,
  `write.parquet.bloom-filter-ndv.column.<name>` and
  `write.parquet.bloom-filter-max-bytes` (`WriteOptions.bloom_filters`). Unset,
  data files are byte for byte what they were. Not for decimals of precision
  up to 36, whose filters Iceberg Java would misread.
- `pixi run bench-bloom`.

### Changed

- Row groups that statistics rule out are no longer fetched. They were fetched
  and then not decoded.
- `in` is now checked against row-group min/max, and so are `=` and `in` under
  an `or`.
- `IOCounts.bytes_read` counts ranged batches (`read_ranges`,
  `read_ranges_many`) too.
- Needs parquet-mojo with `ParquetReader.bloom_filter` and
  `WriterOptions.bloom_filters`.

### Fixed

- A filter on a time or timestamp column dropped matching rows from files that
  store another unit, such as milliseconds under a microsecond column: their
  statistics were compared unscaled.

## [0.15.1] - 2026-12-21

### Changed

- Builds with pixi-build-mojo 0.3, pinned to `0.3.*`. The package stays a
  precompiled `.mojoc` (`pkg.format = "precompiled"`); 0.3 would otherwise
  ship the sources as a noarch package and reject `pkg.extra-args`.
- Pins objectstore-mojo 0.7.1, evloop-mojo 0.1.1, zstd-mojo 0.4.4, lz4-mojo 0.2.5, brotli-mojo 0.2.5, sqlite-mojo 0.4.5, postgres-mojo 0.4.5, deflate-mojo 0.3.5, avro-mojo 0.5.5, hashes-mojo 0.2.5, arrow-mlake-mojo 0.5.2, parquet-mojo 0.16.2, roaring-mojo 0.2.5, threads-mojo 0.7.5 and thrift-mojo 0.2.5.

## [0.15.0] - 2026-12-21

### Changed

- A scan opens each group of `files_at_once` data files as a pipeline per
  file, on [evloop](https://github.com/magmalake/evloop.mojo) futures
  ([flare](https://github.com/ehsanmok/flare)'s reactor, by Ehsan M.
  Kermani) through objectstore's new `objectstore.aio`: each file asks for its
  column chunks as soon as its own footer is in, instead of every file waiting
  for the slowest footer of the group. All of a group's reads are in flight
  together on the fetching thread. `ScanOptions.pipelined_open = False` keeps
  the two rounds. Rows and their order are unchanged.
- Depends on evloop-mojo, and on objectstore-mojo with `objectstore.aio`.

## [0.14.2] - 2026-12-20

### Changed

- objectstore-mojo 0.6.2: libcurl connections stay open when their thread exits,
  and requests use HTTP/1.1 only, so a batch spreads over its connections.

## [0.14.1] - 2026-12-19

### Changed

- Pins arrow-mlake-mojo 0.5.1, avro-mojo 0.5.4, brotli-mojo 0.2.4, deflate-mojo 0.3.4, hashes-mojo 0.2.4, lint-mojo 0.2.4, lz4-mojo 0.2.4, objectstore-mojo 0.6.1, parquet-mojo 0.16.1, postgres-mojo 0.4.4, roaring-mojo 0.2.4, sqlite-mojo 0.4.4, threads-mojo 0.7.4, thrift-mojo 0.2.4, zstd-mojo 0.4.3.

## [0.14.0] - 2026-12-07

### Added

- `compute_table_stats` on `SqlCatalog` and `GlueCatalog`, and decoding of serial version 4 (compressed) theta sketches (#120).
- `GlueCatalog`: branches and tags (`manage_snapshots`) and `branch=` on every write, tested against the local Glue mock (#140).
- Branches and tags: `ManageSnapshots` creates, replaces, renames, fast-forwards and drops refs with retention, and appends, deletes and overwrites can target a branch, through all three catalogs (#118).
- The v3 `variant` type: read (shredded files included), written unshredded, with counts and no bounds, refused on v2 and as a partition, sort or identifier source (#123).
- Shredded `variant` writes: the table property `write.parquet.variant-shredding.<column>` gives a top-level variant column a shape to shred to (#123).
- Variant shredding inferred from the data (`write.parquet.shred-variants`), for nested variants too, and per-path variant bounds in manifests (#123).
- Metadata tables `snapshots`, `history`, `refs`, `metadata_log_entries`, `manifests` and `files` as Arrow batches (`iceberg.inspect`), and `iceberg-mojo inspect <table> <name>` (#121).
- `UpdateSchema.delete_column`, `move_first`, `move_before` and `move_after`, at any depth, with Java's refusals (#117).
- Theta sketches: `compute_table_stats` writes and commits NDV statistics, `column_ndv` reads them, and `apache-datasketches-theta-v1` blobs are decoded (#120).
- Column defaults (v3): `add_column(..., default=)` sets `initial-default` and `write-default` and allows a required column, `set_column_default` changes `write-default`, and an append fills a missing column with its `write-default` (#124).
- Partition spec evolution: `UpdateSpec` adds, removes and renames partition fields, committed through the filesystem, REST and SQL catalogs (#116).
- `GlueCatalog` for the AWS Glue Data Catalog, and SigV4 signing for `RestCatalog` (`rest.sigv4-enabled`), tested against local mocks, not AWS (#122).
- `remove_orphan_files` and `iceberg-mojo remove-orphan-files`: delete files under the table location that no retained snapshot or metadata file references, older than three days, as a dry run unless asked (#91).
- Row-level `update(filter, assignments)` and `merge(batch, on)` (upsert), copy-on-write or merge-on-read, isolation-checked, through every catalog (#115).
- `list<primitive>` columns through `ColumnBuilder` and `batch_of` (`add_strings`, `add_ints`, `add_floats`, `add_bools`, `add_datums`), the readers `list_at`, `strings_at`, `ints_at`, `floats_at`, `bools_at` (#84).

### Changed

- A v3 copy-on-write rewrite keeps each moved row's `_row_id` and `_last_updated_sequence_number` instead of assigning fresh ones (#115).
- `delete_where` is planned once and checked against concurrent commits at `write.delete.isolation-level` (default `serializable`, so a concurrent append that can match the filter now refuses it); `overwrite` and `dynamic_partition_overwrite` too when given an `isolation_level` (#119).

### Fixed

- The filesystem catalog creates, commits and loads tables under `s3a://` and `s3n://` warehouses (#135).
- A streamed scan of one large file split into tasks no longer grows to the file's size on macOS, and a task without position deletes no longer allocates a flag per row of its file (#138).

## [0.13.3] - 2026-12-02

### Changed

- Pins arrow-mlake-mojo 0.4.3, avro-mojo 0.5.3, brotli-mojo 0.2.3, deflate-mojo 0.3.3, hashes-mojo 0.2.3, lint-mojo 0.2.3, lz4-mojo 0.2.3, objectstore-mojo 0.5.3, parquet-mojo 0.15.3, postgres-mojo 0.4.3, roaring-mojo 0.2.3, sqlite-mojo 0.4.3, threads-mojo 0.7.3, thrift-mojo 0.2.3, zstd-mojo 0.4.2.

## [0.13.2] - 2026-11-26

### Changed

- Pins arrow-mlake-mojo 0.4.2, avro-mojo 0.5.2, brotli-mojo 0.2.2, deflate-mojo 0.3.2, hashes-mojo 0.2.2, lint-mojo 0.2.2, lz4-mojo 0.2.2, objectstore-mojo 0.5.2, parquet-mojo 0.15.2, postgres-mojo 0.4.2, roaring-mojo 0.2.2, sqlite-mojo 0.4.2, threads-mojo 0.7.2, thrift-mojo 0.2.2, zstd-mojo 0.4.0.

## [0.13.1] - 2026-11-25

### Changed

- Pins arrow-mlake-mojo 0.4.1, avro-mojo 0.5.1, brotli-mojo 0.2.1, deflate-mojo 0.3.1, hashes-mojo 0.2.1, lint-mojo 0.2.1, lz4-mojo 0.2.1, objectstore-mojo 0.5.1, parquet-mojo 0.15.1, postgres-mojo 0.4.1, roaring-mojo 0.2.1, sqlite-mojo 0.4.1, threads-mojo 0.7.1, thrift-mojo 0.2.1, zstd-mojo 0.3.0.

## [0.13.0] - 2026-11-20

### Fixed

- **Local filesystem commits no longer rely on a complete directory
  listing** (morca-dev/morca#531). A writer also takes the version's lock,
  `<V>.lock`, created with `link(2)`, around its claim, so a `readdir` that
  misses a rival's claim while the rival removes it can't let both win the
  version. A lock older than a minute, from a writer that died, is broken.
  Object stores keep the claims alone.

## [0.12.0] - 2026-11-14

### Added

- **Empty appends.** `prepare_append` with no data files, and `prepare_commit`
  of an `append` that adds nothing, commit an `append` snapshot that writes no
  manifest and carries the parent's, as Java's `AppendFiles` does. Its
  `extra_summary` keys are kept. Deletes, overwrites and replaces that change
  nothing are still refused (#85).

### Changed

- arrow-mlake-mojo 0.3.0 (was 0.2.1).
- **Behaviour change: a commit refuses to remove files that aren't all
  current** (#83). A commit that removed some files that were no longer live
  used to go through, removing the rest and keeping both writers' rows; it
  now raises `STALE_REMOVAL` (`is_stale_removal(e)`) naming how many were
  missing, commits nothing, and removes the manifests it wrote. Callers must
  plan the change again, not retry the same `FileChanges`.

### Fixed

- **Concurrent filesystem creates of one table no longer both write version
  0** (#90). `FilesystemCatalog.create_table` now claims version 0 the way
  commits claim theirs since 0.11.1: exactly one creator writes
  `00000-<uuid>.metadata.json`, and the others raise "already exists", as a
  create after it would, once the winner's table can be loaded. A creator
  gives up after 10 s only if another died holding its claim less than a
  minute ago. Like commits, this needs storage whose listing shows every
  earlier write; it isn't safe on object stores without that guarantee.
- **A removal opens only the manifests that can hold it** (#82). With the
  partitions of the removed files (`FileChanges.remove(file, spec_id)`, which
  the delete, overwrite and dynamic-overwrite helpers now use), `prepare_commit`
  carries a manifest whose partition summaries rule them all out without
  reading it. Replacing one day of a table of 888 manifests read all 888.

## [0.11.1] - 2026-11-06

### Fixed

- **Concurrent filesystem commits no longer duplicate or lose a snapshot.**
  Writers racing on a metadata version used to write their
  `<V>-<uuid>.metadata.json` first and delete it on seeing a clash, so a reader
  could load a loser's file in that moment and commit the next version on top
  of it: the loser's retry then appended its rows a second time, or a commit
  that had won was dropped (orca.mojo#164). A commit now claims the version
  with a `<V>-<uuid>.<ms>.claim` file first and writes its metadata only if no
  other claim or metadata file of that version is there, so readers only ever
  see a winner's metadata. A claim older than a minute (a writer that died) is
  ignored and removed.

## [0.11.0] - 2026-11-06

### Added

- **A compression level for data files.** `WriteOptions.compression_level` and
  the table property `write.parquet.compression-level` (Iceberg's own name) set
  the ZSTD level, 1 to 22; unset keeps the codec default. Higher is smaller and
  slower to write, and readers see no difference. It needs parquet.mojo's
  `WriterOptions.compression_level`.
- `WriteOptions.use_dictionary` and `write.parquet.dict-size-bytes=0` to switch
  dictionary encoding off. Dictionary encoding was always on, still decided per
  column chunk by the writer.

## [0.10.0] - 2026-11-05

### Changed

- **Snapshot expiry is linear, not quadratic** (magmalake/mojo-census GAPS #27).
  It used to read every retained snapshot's manifest list and every manifest on
  it, with no cache and `List` membership: snapshots x manifests reads (591,513
  and 57 s on a local 1,000-snapshot table; ~600,000 S3 GETs on a real one).
  Every manifest list is now read once, in batches; only the manifests expired
  snapshots list and no retained one does are opened; and a retained manifest
  is opened only when it could hold one of their files live (on one line of
  history: one written by the snapshot that dropped such a manifest). The same
  table: 1,097 reads and 0.27 s; 5,000 snapshots: 9,826 reads and 1.3 s
  (`bench/bench_expiry.mojo`). With branches, tags or snapshots off the
  current line, every retained manifest is opened once.
- **Retention follows the spec.** Each branch keeps its head, its last
  `min-snapshots-to-keep` and its ancestors younger than the age cut (the
  ref's own `min-snapshots-to-keep` / `max-snapshot-age-ms` first); tags keep
  their snapshot; refs older than `max-ref-age-ms` are removed (never `main`);
  a snapshot no ref reaches is kept only by age. `keep_last` is now a floor
  per branch rather than on the table's total. The snapshot log loses every
  entry up to the last expired one, and statistics files of expired snapshots
  are removed and deleted.
- **A filesystem commit no longer lists the metadata directory** (twice). It
  looks for the version it is about to write with one prefix listing
  (`FileIO.list_names_with_prefix`) and reads `version-hint.text`, which
  catches a writer so far behind that the next version was deleted; loading
  and `refresh()` step forward from the hint or the version in hand. A
  commit's requests stay flat with history (8 locally, at 30 versions or
  3,000). `next_metadata_version` also reads `v<N>.metadata.json` names
  rather than falling back to the metadata log's length.
- **Appends fold small manifests** (merge-append, as Java's default append):
  once there are `commit.manifest.min-count-to-merge` (100) small data
  manifests of the default spec, they are rewritten into manifests of up to
  `commit.manifest.target-size-bytes` (8 MB). One manifest per commit made the
  manifest list every commit rewrites grow for ever: on 5,000 snapshots,
  expired to 168, a commit took 30 ms; it takes 5.9 ms.
  `commit.manifest-merge.enabled=false` keeps the old behaviour; v3 tables are
  not folded yet.

### Added

- `write.metadata.previous-versions-max` (100) bounds the `metadata-log` on
  every commit (filesystem and SQL catalogs), and
  `write.metadata.delete-after-commit.enabled` deletes the metadata files
  that fell off it after the commit succeeds (`iceberg.metadata_log`).
- `history.expire.max-snapshot-age-ms`, `history.expire.min-snapshots-to-keep`
  and `history.expire.max-ref-age-ms` drive `Table.expire_by_properties()`;
  `Table.expire(ExpirePolicy)` takes a policy, with `retain` for snapshot ids
  never to expire. `ExpireResult` reports `removed_refs`,
  `deleted_statistics`, `manifest_lists_read`, `manifests_read` and whether
  every retained manifest had to be read (`reachable`). `Table.expire*`
  reloads and decides again when another writer commits first.
- `FileIO.counts()` / `reset_counts()`: the requests a `FileIO` and its copies
  made, by kind (`IOCounts`).
- `bench/bench_expiry.mojo` (`pixi run bench-expiry`): a long hourly history,
  its commit cost as it grows, and an expiry's requests and time.
- The write-interop job expires five tables (copy-on-write, merge-on-read v3
  deletion vectors, a partition overwrite, merged manifests, and old metadata
  deleted after commit) and has PyIceberg 0.11.1 and DuckDB 1.5.5 read them
  back: the same rows as before, every file the retained snapshots name still
  there, and none that nothing names.

## [0.9.1] - 2026-11-05

### Added

- A wire form for data file entries, so files written in one process can be
  committed by another (#68): `DataFile.encode` / `DataFile.decode`,
  `to_bytes` / `from_bytes`, and `encode_data_files` / `decode_data_files`
  for a list, with `Datum.encode`/`decode` and `ColumnMetrics.encode`/`decode`
  under them. Every field round-trips, partition values and metrics
  included; the layout is versioned (`DATA_FILE_WIRE_VERSION`, 1) and
  bounds-checked. The signatures match dista's `Codec`, without iceberg
  depending on dista.

### Changed

- Built against deflate-mojo 0.2.0, avro-mojo 0.4.5 and parquet-full-mojo
  0.1.10, the versions the registry serves.

## [0.9.0] - 2026-11-04

### Changed

- Needs parquet-mojo with magmalake/parquet.mojo#59 (the streaming
  writer). Each data file goes through `ParquetWriter.write_batch_to` and
  `finish_to`, and its `data_file` is built from the footer the writer
  returns (`data_file_from_footer`) — nothing is read back out of the
  bytes. `WriteOptions.num_workers` encodes each file's pages on that many
  threads; the files are the same at any setting. One GH Archive hour
  writes in 375 ms on four threads against 783 ms on one (M4).

- `write_data_files` no longer copies a batch on its way to Parquet. A
  column whose name, field id and Arrow type already match the table's
  schema (`tree_matches`) is written straight out of the batch's arena;
  only a column that has to be cast or renamed, or is missing and gets its
  default, is built, once, by `cast_tree`. An unpartitioned batch — or one
  whose rows all land in one partition — is written from where it is
  instead of through `aligned[k].copy()` and `write_parquet`'s
  `subtree_copy`, and a partitioned one is filtered straight out of it.
  The files are byte-for-byte those the copying path wrote. One GH Archive
  hour (170,233 rows in 50,000-row batches, day-partitioned) now peaks at
  0.96–1.14 GB instead of 1.86 GB (magmalake/iceberg.mojo#69).
- `data_file_from_parquet` parses only the footer, over the bytes in place,
  instead of handing a copy of the whole file to a reader.
- `align_batch` casts each column once, from the batch, instead of copying
  it and then casting the copy.

### Added

- `ColumnBuilder.add_bytes`, `add_int`, `add_float` and `add_bool` append
  a value straight to the column's Arrow buffers, with no `Datum` per cell
  (mojo-census GAPS.md entry 22), and `take` hands the array over without
  the copy `build` makes. They mix with `add(Datum)` in order. 250,000
  `long`s: 1.1 ms, against 1.7 ms to add them as `Datum`s and another
  ~1.9 ms to build those.
- `encode_parquet(arena, roots, schema, options)`: one Parquet file of
  arrays already aligned to the schema, from any arena.
- `tree_matches`: whether a column is already what `cast_tree` would make
  of it.

## [0.8.7] - 2026-11-04

### Changed

- Built against objectstore-mojo 0.4.2 (objectstore-shim 0.2.1), the S3
  multipart fix; the development environments pin the same revision.

## [0.8.6] - 2026-11-03

### Changed

- Built against deflate-mojo 0.1.3 (gzip), avro-mojo 0.4.4 and
  parquet-full-mojo 0.1.8 (with parquet-mojo 0.11.7), the versions the
  registry serves.

### Added

- Schema evolution as a write: `UpdateSchema` adds optional columns (top
  level, or inside a struct, a list's element or a map's value), renames
  fields, makes them optional, widens `int`→`long`, `float`→`double` and
  decimal precision, and merges a schema in by name (`union_by_name`, which
  refuses type changes). New fields get fresh ids from `last-column-id`; the
  new schema is appended and made current. Committed by
  `Table.update_schema`, `RestCatalog.update_schema` (with
  `assert-current-schema-id` and `assert-last-assigned-field-id`, then
  `add-schema` and `set-current-schema`) and `SqlCatalog.update_schema`;
  a lost race re-applies the changes to the schema that won.
  `verify-sql-catalog` checks it against PyIceberg both ways.

### Changed

- A scan that names no snapshot reads in the table's current schema, so a
  column added since the last commit shows up (null) without waiting for
  one. A scan of a chosen snapshot still uses that snapshot's schema.

## [0.8.5] - 2026-11-03

### Changed

- Built against the shim-loading fix releases: zstd-mojo 0.1.5, lz4-mojo
  0.1.4, brotli-mojo 0.1.4, objectstore-mojo 0.4.1, postgres-mojo 0.3.3,
  sqlite-mojo 0.3.5 and parquet-full-mojo 0.1.7 (with parquet-mojo 0.11.6).
  Their libraries are found without `CONDA_PREFIX` (next to the executable,
  its `../lib`, the binary's rpath), and a missing one raises an Error
  instead of aborting. The development environments pin the same revisions.

## [0.8.4] - 2026-11-02

### Fixed

- Built against the versions the registry serves: objectstore-mojo 0.4.0,
  arrow-mlake-mojo 0.2.1 and parquet-full-mojo 0.1.6. 0.8.3 pinned
  objectstore and arrow-mlake commits the registry did not resolve to, so
  installing it from the shelf failed with duplicate objectstore and
  arrow-mlake records.

## [0.8.3] - 2026-11-02

### Fixed

- Snapshot ids and file UUIDs are read from `/dev/urandom` instead of
  `std.random`, which nothing seeded: every process drew the same sequence,
  so two processes committing to one table at once made snapshots with the
  same ids and overwrote each other's `snap-<id>` manifest lists. Found by
  orca's taxi backfill, four runs committing to one table at once.

## [0.8.2] - 2026-10-24

### Changed

- Built with Mojo 1.2.0, against the layer-1 tins' 1.2.0
  releases. The published 0.8.1 was built with 1.1.0, whose
  precompiled `.mojoc` a 1.2.0 compiler refuses.

## [0.8.1] - 2026-10-19

### Fixed

- `pixi shelf add iceberg-mojo` failed to solve with "encountered duplicate
  records for zstd-shim-…_source.conda". The package dependencies pinned
  avro, deflate, hashes, lz4, objectstore, arrow-mlake, postgres, roaring,
  thrift, sqlite and parquet-full at commits from before their 1.1.0 releases,
  while the registry adds the published commits. Every sibling is now pinned
  at the rev the registry published; parquet-full moves to 0.1.4, which had the
  same problem. No source changes.

## [0.8.0] - 2026-09-26

### Added

- One scan split can be exported as an Arrow C `ArrowArrayStream` (#36).
- The scan library takes a predicate, and a snapshot to plan against (#39).

### Changed

- Built with Mojo 1.1.0. `mojo-compiler` is pinned `==1.1.0` for the package
  build and required `>=1.1.0,<2` at run time, and the `nightly` environment
  tracks Mojo 1.2.0.dev. The published 0.7.7 was built with 1.0.0, whose
  precompiled `.mojoc` a 1.1.0 compiler refuses.
- The codec tins and `objectstore-mojo` (and its shim) re-locked to current
  revisions; `zstd-mojo` had been pinned at its first commit.

### Fixed

- `expire_snapshots`' test no longer depends on clock resolution (#42).

## [0.7.7] - 2026-09-11

Re-pin only: `avro-mojo` moves to 0.4.1. 0.4.0 could not be built as a package
at all — it gained a sibling dependency without the `extra-args` that put the
host prefix on the Mojo import path — so `pixi shelf add iceberg-mojo` failed
on `unable to locate module 'deflate'`. 0.7.6 is unusable for that reason and
should be skipped.


## [0.7.6] - 2026-09-11

Re-pin only. `parquet-full-mojo` moves to 0.1.2 at parquet.mojo's `c328c850`,
the commit the registry publishes both `parquet-mojo` 0.11.1 and
`parquet-full-mojo` 0.1.2 from.

This matters for consumers rather than for this repository: a package
dependency pinned at a commit the registry did not publish gives
`pixi shelf add iceberg-mojo` two source records for one package. 0.7.5 was
merged but never published, so nothing was released with the stale pin.

Follows the magmalake dependency reshuffle. No change to any Iceberg API or
on-disk behaviour.

- Raw DEFLATE moved out of `avro.mojo` into its own tin,
  [deflate.mojo](https://github.com/magmalake/deflate.mojo). Gzipped metadata
  (`*.gz.metadata.json`) in `FilesystemCatalog` decodes through `deflate-mojo`
  rather than `avro.deflate`, which no longer exists. Avro itself is unchanged
  and still required — manifests and manifest lists are Avro files.
- Depends on **`parquet-full-mojo`** instead of `parquet-mojo`, following
  parquet-mojo 0.11.1, which split the codecs needing a C library into their
  own tin. Iceberg reads and writes ZSTD, so it takes the full set; the tin
  lives in `parquet.mojo`'s `full/` subdirectory and pulls `parquet-mojo` with
  it. Nothing is lost — the dependency is now named for what it needs.
- `from parquet.ext_full import AllCodecs` became
  `from parquet_full import AllCodecs` in `read.mojo` and `write.mojo`.
- Building from **source paths** needs `-I ../deflate.mojo/src` and
  `-I ../parquet.mojo/full/src`.

## [0.7.3] - 2026-09-08

Follows its dependencies. parquet-mojo 0.9.1 moved the Arrow layer into
arrow-mlake-mojo — `ArrayData`, `ArrayArena`, `RecordBatch` and the C Data
Interface — and threads-mojo 0.5.0 moved its atomics onto `std.atomic`. Neither
changes an import path here, and **no source file in this library changed**:
203 tests pass exactly as before.

What did change is the include list, and only for builds from **source paths**.
It is now per toolchain — `$ICEBERG_INCLUDES` is set in
`[feature.nightly.activation.env]` and `[feature.stable.activation.env]` rather
than once — because threads-mojo keeps the one line that differs between Mojo
1.0.0 and nightly in a compat directory the include path selects, and pixi
documents no ordering between activation variables, so building one out of
another would be a guess. `-I ../arrow-mlake.mojo/src` joins the list for the
same reason a `-I` list has to name every package it resolves. Consumers of the
published tin need nothing.

## [0.7.2] - 2026-09-07

Pins parquet-mojo 0.8.0, whose `open_projected` / `needed_byte_ranges` this
release is built on. Patch rather than minor: no API moved — the change is
entirely in how `read_data_file` obtains its bytes.

### Changed
- **A scan fetches the column chunks its projection reaches, not the whole
  file.** The bytes now arrive in two steps with the projection between them:
  two range requests for the footer, then — once `file_fields` says which
  leaves this scan decodes — the chunks those leaves live in. On the
  eight-query [taxibench](https://github.com/magmalake/taxibench.example)
  suite over 79.5M NYC-taxi rows, single-threaded, p50 of five in a process
  per query, the total went from **4054.5 ms to 3228.3 ms** (−20%), against an
  unchanged PyIceberg 0.11.1 at 4327.9 ms — 1.07x to **1.34x**. The two
  queries that were behind are not any more: q1 444.5 ms → 289.2 ms (0.68x →
  1.04x) and q8 919.7 ms → 780.1 ms (0.87x → 1.03x). q7, which projects all
  nineteen columns, does not move (169.7 ms → 167.2 ms): there is nothing to
  skip, and the two extra range requests cost nothing measurable. Every answer
  is identical.

  This is not a decoder improvement. A like-for-like column sweep — no filter,
  so neither side reduces anything — put our per-column decode ~8.5% *cheaper*
  than pyarrow's dataset scanner already; what we were paying was a ~228 ms
  fixed cost against its ~0, and that cost was reading 47 MiB of every 60 MiB
  file that nothing then decoded. See parquet.mojo#27.

  `ParquetReader.needed_byte_ranges` is asked *after* `select_fields`, so what
  is fetched is exactly what the reader will decode rather than a guess kept
  in step with the plan by hand. Anything unexpected about the footer reads the
  whole file instead, so the fast path is an optimisation and never a
  correctness condition.

- `ScanOptions.lazy` is retained and no longer read. It fetched the footer and
  the row-group extents; a row group holds every column, so on a file of any
  width that is the whole file minus its gaps, which is why it never paid for
  itself. Fetching by column chunk does pay, so a scan now does it
  unconditionally.


## [0.7.1] - 2026-09-07

Filed under *Changed* because no API moved and every answer is identical, but
the effect is not small: on the eight-query
[taxibench](https://github.com/magmalake/taxibench.example) suite over 79.5M
NYC-taxi rows, single-threaded, the total went from **0.70x the speed of
PyIceberg 0.11.1 to 1.06x**, and the three queries that were furthest behind —
q3 at 1014 ms, q4 at 1316 ms, q8 at 1688 ms — are now 599 ms, 840 ms and
914 ms.

### Changed
- **The residual is evaluated a vector at a time, and the rows it keeps are
  compacted rather than copied run by run.** Carrying one trivially-true
  predicate over 3.5M rows cost **+45.9 ms** and now costs nothing measurable
  (−3.7 ms, inside the run-to-run spread), against pyarrow's +11.3 ms for the
  same predicate — the ~15 ns/row of issue #14 against pyarrow's ~3. Four
  things changed, all of them in the per-row work between the decode and the
  answer, measured over the whole 79.5M-row NYC-taxi table single-threaded:
  a comparison against a literal became a SIMD loop over the values buffer
  with nulls cleared afterwards from the validity bitmap rather than branched
  on per row (a three-predicate scan: 545 ms to 51 ms); `and`, `or` and `not`
  combine sixteen rows per step; the count of surviving rows is a widening sum
  instead of a branch per row (47 ms to 2.4 ms on *every* scan, filtered or
  not); and `filter_array` now chooses between its run copy and a branch-free
  compaction by selectivity, which is what a scattered equality predicate
  wanted (q3 of the taxi suite: 259 ms to 55 ms). A selection vector is still
  a `List[Bool]`; what changed is that nothing walks it one row at a time.
  Nulls, NaN and every integer width are checked against the `Datum` evaluator
  they replace over lengths that cross the vector/tail boundary in both
  directions.
- **A residual drops the conjuncts a partition already satisfies, not only the
  ones that satisfy it whole.** `ResidualEvaluator` reduced to `true` when the
  strict projection of the *entire* filter held and otherwise returned the
  filter unchanged, so
  `pickup >= '2024-06-01' and pickup < '2024-07-01' and distance > 1` on a
  month-partitioned table kept its timestamp bounds inside June — and with
  them the timestamp column, decoded on every such file for an answer the
  partition tuple had already given. Each conjunct of the top-level `and`
  spine is now projected on its own and dropped when the partition strictly
  satisfies it: on the 3.5M-row June file that is a 24.7 ms column decode
  removed per file. An `or` is one conjunct and is never taken apart, because
  dropping the side a partition satisfies would lose the rows that matched
  only the other one.

  On the [taxibench](https://github.com/magmalake/taxibench.example) suite,
  single-threaded, the two changes together take the total from 6192 ms to
  **4123 ms** against PyIceberg 0.11.1's 4281 ms — from 0.69x to 1.04x — with
  every answer unchanged. The five queries that filter on a data column move
  from 0.46–0.78x to 0.67–1.00x; what is left in them is the Parquet decode.

## [0.7.0] - 2026-09-07

### Added
- **`TableScan.count()`** — the row count off the manifests when they already
  hold it. Every `DataFile` entry carries `record_count`, so an unfiltered
  `COUNT(*)` is a walk of the manifest tree and a sum, with no data file
  opened: 1.65 ms on the 79.5M-row NYC-taxi table against PyIceberg 0.11.1's
  12.7 ms for the same call (7.7x), and against 3.1 s for the cheapest count
  available before this — a one-column `to_batches()` summing `num_rows`. The
  metadata is only used where it is exactly the answer: a task carrying any
  delete file (v2 position deletes, equality deletes or a v3 deletion vector),
  a task whose residual is not `true`, a task that is not a whole file, or one
  whose `record_count` is not positive is read instead and its surviving rows
  counted, per task, so a scan that is only partly countable pays only for the
  part that is not. `iceberg-mojo count <table>` exposes it on the CLI.
- **`TableScan.to_batch_reader()`, a streaming path for a scan.** `to_batches()`
  returns a `List[RecordBatch]`, so a scan's peak memory was the size of its
  whole result; a `BatchReader` hands the batches out as it reads them, so a
  caller that folds holds one *wave* of data files instead. On the 79.5M-row
  NYC-taxi table, one `double` column over 24 files single-threaded, peak RSS
  went from 978 MB to **319 MB** (p50 of seven processes under
  `/usr/bin/time -l`) and the scan from 549 ms to 463 ms. The rows come back in
  exactly the order `to_batches()` returns them at every `num_workers`: a wave
  is `min(num_workers, files)` files read through the existing `_read_files`
  merge-by-task-index and handed out in task order, rather than each file being
  yielded as its worker finished, which would have made a scan's row order
  depend on which core won a race. The barrier at the end of a wave costs 6–8%
  on the threaded legs, and the memory saved narrows as the wave widens
  (1229 MB → 949 MB at four workers). `to_table()` and `to_batches()` are
  unchanged. `next_batch()` raises what a read raises; `batches()` gives the
  `for`-loop shape, and because `Iterator.__next__` may raise only
  `StopIteration` a failure inside the loop ends it and is reported by
  `raise_if_failed()`.

### Changed
- **`ScanOptions.num_workers` is now a thread budget for the whole scan, not a
  file count.** It used to fan out over planned data files and nothing else, so
  a query that touched one file ran on one core however many workers were
  asked for. The budget is now filled on the file axis first, and whatever the
  plan is too narrow to use is handed to `ParquetReader.num_workers`, which
  spends it on the *(row group, leaf)* pairs inside each file. A plan with at
  least as many files as workers is unchanged, down to reading each file on
  one thread, and no scan reorders rows at any worker count. On the 79.5M-row
  NYC-taxi benchmark, an all-columns scan of a single 3.5M-row file went from
  183 ms to 64 ms (2.8×) at ten workers — from 0.46× to 1.36× the speed of
  PyIceberg 0.11.1 on that query — while the 24-file queries did not move. The
  ladder bends at four workers, the machine's performance-core count, against
  a serial fraction of 25–28%: per-batch casting, filtering and Arrow assembly
  all still happen on the calling thread.

### Fixed
- **A predicate the partition already guarantees no longer costs anything.**
  Strict projection stepped its literal exactly as inclusive projection does,
  but the two need opposite bounds: inclusive needs a *closed* bound and so
  steps `<` and `>`, while strict needs an *open* one and must step `<=` and
  `>=`. Using the inclusive stepping strictly left every strict bound one
  partition too conservative, at all four operators — so `ResidualEvaluator`
  never returned `true` and a range query on a partitioned table read and
  evaluated its filter column for every row of every file, even where the
  partition value alone settled the predicate. A month-aligned range over a
  `month(ts)` table now reduces to a literal `["true"]` residual and the
  timestamp column leaves the read set: on the 79.5M-row NYC-taxi table one
  file and one projected column went from 55.8 ms to 20.9 ms, and the suite's
  three partition-filtered queries went from 0.86×, 1.92× and 1.36× the speed
  of PyIceberg 0.11.1 to 1.84×, 2.12× and 1.47×. A mid-month range still does
  not reduce, which is correct — that partition holds rows on both sides of
  the bound. Covers `year`/`month`/`day`/`hour` on timestamps and dates and
  `truncate[W]` on integers; `truncate` on strings, binaries, decimals and
  floats stays conservative, as it does in Iceberg's Java implementation,
  because those have no adjacent value to step to. Java's
  `fixStrictTimeProjection` comes with it: Iceberg 0.10.0 and earlier wrote
  pre-epoch partition values one unit high, and this change is what newly
  enables reduction in that range, so a value that could have been written
  high is tightened by one rather than trusted.

## [0.6.1] – [0.6.7] - 2026-09-03 … 2026-09-06

Dependency re-pins and repository maintenance only; no change a consumer's
code would see. 0.6.1 re-pinned threads-mojo 0.4.0, 0.6.2/0.6.3 the
deprecation-sweep releases of avro, hashes, objectstore, roaring, sqlite and
thrift, and 0.6.4 through 0.6.7 successive parquet-mojo releases up to 0.7.0.
Alongside them: CI moved to pixi 0.78.0 and setup-pixi v0.10.2, source-
dependency environments were pinned to the stable toolchain, mojolint was
added to CI, and this repository's own sources were made to compile without
deprecation warnings.

## [0.6.0] - 2026-09-02

### Added
- **`SqlCatalog` runs on PostgreSQL**, through
  [postgres.mojo](https://github.com/magmalake/postgres.mojo) 0.2.0, alongside
  sqlite. The URI is the only difference:
  `SqlCatalog.local("default", "postgresql://user@host/db", warehouse)`, and
  every method — namespaces, properties, table CRUD, the guarded commit swap
  and its retry — behaves identically. Over Postgres the catalog is
  deployable rather than development-only: the same `iceberg_tables` /
  `iceberg_namespace_properties` schema PyIceberg's `SqlCatalog` and the Java
  `JdbcCatalog` use, with several writers able to share it.
- `iceberg.catalog._sqldriver.SqlDriver` — the two clients behind one
  interface: `execute(sql, params) -> Int` (rows affected),
  `query(sql, params) -> List[List[Optional[String]]]` (every cell as text,
  SQL NULL preserved), `begin`/`commit`/`rollback`, plus `_placeholders`
  (`?` → `$n`, skipping single-quoted literals) and `is_unique_violation`
  (SQLSTATE `23505`, or SQLite's `UNIQUE constraint failed`).
- `iceberg-mojo cat --sql postgresql://user@host/db --table db.orders` on the
  CLI.
- `pixi run verify-pg-catalog` — the PostgreSQL parity gate, mirroring
  `verify-sql-catalog`: rows written through this `SqlCatalog` read back
  cell-exact by PyIceberg's `SqlCatalog("postgresql+psycopg://…")`, and a
  catalog PyIceberg created from nothing over Postgres read back unchanged
  here.
- `scripts/pg-server.sh` and `scripts/with-pg-server.sh`, copied from
  postgres.mojo: a throwaway PostgreSQL cluster from the conda `postgresql`
  package, with no Docker and no service container. `tests/run_tests.sh`
  starts one and exports `$POSTGRES_TEST_DSN`, which is what makes the six
  SQL-catalog tests run a second time against Postgres; without it they print
  a skip line and run on sqlite alone.

### Changed
- `SqlCatalog.db` (a `sqlite.Database`) is now `SqlCatalog.driver` (a
  `SqlDriver`). The public API and constructor signature are unchanged.
- `SELECT changes()` is gone: rows affected now come from
  `sqlite.Database.changes()` and from libpq's command tag, which is why
  `sqlite-mojo` is pinned to 0.3.1 (`7af88b4`) rather than 0.3.0.
- A failed `create_table` or `rename_table` now says "table already exists"
  only for an actual unique-constraint violation, and re-raises anything else
  instead of relabelling it.

### Fixed
- `parquet.mojo` 0.4 reads Brotli pages, so `brotli.mojo` joins the source
  includes and `brotli-mojo` the dependencies; without them nothing in this
  repo compiled against the current sibling checkouts.
