# View metadata documents — provenance

| files | from |
|---|---|
| `SpecExample1.json`, `SpecExample2.json` | the two examples in Appendix A of the Iceberg view spec, `format/view-spec.md` in [apache/iceberg](https://github.com/apache/iceberg) |
| `Java*.json` | Iceberg Java's view test resources (`core/src/test/resources/org/apache/iceberg/view`, commit `524fe9ef1b4aa72be19623f667738b21a02b23b2`) |
| `Rust*.json` | [iceberg-rust](https://github.com/apache/iceberg-rust)'s `crates/iceberg/testdata/view_metadata`, commit `697abcee75b503fc106f445dae8bcfc401524dcc` |
| `PyIcebergOrders.gz.metadata.json` | made for this repository: a `ViewMetadata` built and serialized by PyIceberg 0.12.0 (`model_dump_json(by_alias=True)`) and gzipped by Python's `gzip` |

The Java and Rust documents were taken, content unchanged, from
[iceberg-cpp](https://github.com/apache/iceberg-cpp) 0.5.0's
`src/iceberg/test/view_metadata_json_fixtures.h`, which names those commits.
All of them are under the Apache License 2.0 (the licence of this repository),
copyright The Apache Software Foundation. What each one must do in
`tests/view_test.mojo`, and the malformed variants there, follow iceberg-cpp's
`view_metadata_json_test.cc` and `view_metadata_test.cc`.
