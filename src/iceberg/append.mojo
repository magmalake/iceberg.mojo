"""Fast append: new data files, a new manifest, a new snapshot.

A fast append is the one write operation that never rewrites anything. It
adds a manifest holding the files it wrote, carries every manifest of the
parent snapshot over into the new manifest list **by reference** — same path,
same sequence numbers, same `first_row_id` — and commits a snapshot whose
`operation` is `append`.

What that produces, in order:

1. data files (`iceberg.write`), one Parquet file per partition per batch;
2. one manifest of ADDED entries, with null sequence numbers so that the
   manifest list's own numbers are inherited, and — under v3 — null
   `first_row_id`s for the same reason;
3. a manifest list: the new manifest first, then the parent's, each keeping
   the values it was committed with;
4. a `Snapshot` with the standard summary keys, and the metadata edits a
   commit implies: `last-sequence-number`, `last-updated-ms`, `snapshot-log`,
   `metadata-log`, `refs.main`, and under v3 `next-row-id`.

**Row lineage (v3).** The snapshot's `first-row-id` is the table's
`next-row-id` before the commit; the new manifest is assigned that same id in
the manifest list, and every data file in it inherits an id from it in order.
The table's new `next-row-id` is `first-row-id + added-rows`. Existing
manifests keep the ids they were assigned, so no two ranges overlap. That is
the rule the v3 fixture generator encodes and the reader already implements
for the other direction.

Overwrite, delete, replace and compaction are **not** here: they need a merge
of manifests rather than an append to them, and the iceberg-rs.mojo bridge
covers them.
"""

from std.collections import Dict

from parquet import RecordBatch

from .io import FileIO, join_path
from .json import substr
from .manifest import (
    DataFile,
    ManifestEntry,
    ManifestFile,
    MANIFEST_CONTENT_DATA,
    STATUS_ADDED,
    STATUS_EXISTING,
    read_manifest_bytes,
    read_manifest_list_io,
)
from .manifest_write import write_manifest, write_manifest_list
from .metadata import (
    MAIN_BRANCH,
    REF_BRANCH,
    MetadataLogEntry,
    Snapshot,
    SnapshotLogEntry,
    SnapshotRef,
    TableMetadata,
)
from .util import now_ms, random_long, uuid4, zero_pad
from .write import WriteOptions, _partition_key, write_data_files


comptime OP_APPEND = String("append")


struct AppendResult(Copyable, Movable):
    """A prepared commit: the new metadata, and where its files went."""

    var metadata: TableMetadata
    var snapshot_id: Int64
    var manifest_list: String
    var manifest_paths: List[String]
    var data_files: List[DataFile]
    var branch: String
    """The branch the new snapshot goes on: `main` unless the commit was
    moved onto another one (`manage_snapshots.onto_branch`)."""

    def __init__(
        out self,
        var metadata: TableMetadata,
        snapshot_id: Int64,
        var manifest_list: String,
        var manifest_paths: List[String],
        var data_files: List[DataFile],
        var branch: String = MAIN_BRANCH,
    ):
        self.metadata = metadata^
        self.snapshot_id = snapshot_id
        self.manifest_list = manifest_list^
        self.manifest_paths = manifest_paths^
        self.data_files = data_files^
        self.branch = branch^

    def __init__(out self, *, copy: Self):
        self.metadata = copy.metadata.copy()
        self.snapshot_id = copy.snapshot_id
        self.manifest_list = copy.manifest_list.copy()
        self.manifest_paths = copy.manifest_paths.copy()
        self.data_files = copy.data_files.copy()
        self.branch = copy.branch.copy()

    def __init__(out self, *, deinit move: Self):
        self.metadata = move.metadata^
        self.snapshot_id = move.snapshot_id
        self.manifest_list = move.manifest_list^
        self.manifest_paths = move.manifest_paths^
        self.data_files = move.data_files^
        self.branch = move.branch^

    def added_records(self) -> Int64:
        var n: Int64 = 0
        for k in range(len(self.data_files)):
            n += self.data_files[k].record_count
        return n


def _metadata_dir(metadata: TableMetadata) -> String:
    return join_path(metadata.location, "metadata")


comptime MANIFEST_MERGE_ENABLED = String("commit.manifest-merge.enabled")
comptime MANIFEST_MIN_COUNT_TO_MERGE = String(
    "commit.manifest.min-count-to-merge"
)
comptime MANIFEST_TARGET_SIZE_BYTES = String(
    "commit.manifest.target-size-bytes"
)


def _int_prop(metadata: TableMetadata, key: String, dflt: Int) -> Int:
    var v = metadata.property_(key, "")
    if v == "":
        return dflt
    try:
        return Int(v)
    except:
        return dflt


def merge_small_manifests(
    io: FileIO,
    metadata: TableMetadata,
    snapshot_id: Int64,
    sequence_number: Int64,
    var carried: List[ManifestFile],
) raises -> List[ManifestFile]:
    """Java's merge-append: once a table's small data manifests of the
    default spec number `commit.manifest.min-count-to-merge` (100), rewrite
    them into manifests of up to `commit.manifest.target-size-bytes` (8 MB).

    Without it every append adds a manifest that is never folded, so the
    manifest list every commit reads and rewrites, and every scan plans,
    grows by one entry per commit for ever. Merged entries are EXISTING and
    keep their snapshot and sequence numbers, so nothing a reader or a
    delete file's scope sees changes. DELETED entries, which only describe
    an older snapshot's change, are dropped as Java drops them.
    `commit.manifest-merge.enabled=false` turns it off. Format v3 tables
    are left as they are: a v3 manifest's first row id is inherited by its
    added files, and folding would have to write it into each entry.
    """
    if metadata.format_version >= 3:
        return carried^
    if metadata.property_(MANIFEST_MERGE_ENABLED, "true").lower() != "true":
        return carried^
    var min_count = _int_prop(metadata, MANIFEST_MIN_COUNT_TO_MERGE, 100)
    var target = _int_prop(metadata, MANIFEST_TARGET_SIZE_BYTES, 8388608)
    var spec_id = metadata.default_spec_id
    var small = List[Int]()
    for k in range(len(carried)):
        ref mf = carried[k]
        if (
            mf.content == MANIFEST_CONTENT_DATA
            and mf.partition_spec_id == spec_id
            and Int(mf.manifest_length) < target
        ):
            small.append(k)
    if len(small) < max(min_count, 2):
        return carried^

    # Bins in list order (newest first), each up to the target size.
    var bins = List[List[Int]]()
    var current = List[Int]()
    var size = 0
    for k in range(len(small)):
        var length = Int(carried[small[k]].manifest_length)
        if len(current) > 0 and size + length > target:
            bins.append(current^)
            current = List[Int]()
            size = 0
        current.append(small[k])
        size += length
    if len(current) > 0:
        bins.append(current^)

    var replaced = Dict[Int, Int]()  # carried index -> bin, for merged bins
    var merged = List[ManifestFile]()
    for b in range(len(bins)):
        if len(bins[b]) < 2:
            continue
        var paths = List[String]()
        for k in range(len(bins[b])):
            paths.append(carried[bins[b][k]].manifest_path)
        var blobs = io.read_all_many(paths)
        var entries = List[ManifestEntry]()
        var schema = metadata.schema()
        var spec = metadata.spec()
        for k in range(len(bins[b])):
            var m = read_manifest_bytes(blobs[k].copy(), carried[bins[b][k]])
            if k == 0:
                schema = m.schema.copy()
                spec = m.partition_spec.copy()
            for j in range(len(m.entries)):
                ref e = m.entries[j]
                if not e.is_live():
                    continue
                entries.append(
                    ManifestEntry(
                        STATUS_EXISTING,
                        e.snapshot_id,
                        True,
                        e.sequence_number,
                        e.file_sequence_number,
                        e.data_file.copy(),
                    )
                )
        for k in range(len(bins[b])):
            replaced[bins[b][k]] = b
        if len(entries) == 0:
            continue  # nothing live left in any of them: drop them all
        var w = write_manifest(
            metadata.format_version,
            schema,
            spec,
            MANIFEST_CONTENT_DATA,
            snapshot_id,
            sequence_number,
            entries,
        )
        var path = join_path(_metadata_dir(metadata), uuid4() + "-m1.avro")
        io.write_all(path, Span(w.bytes))
        merged.append(
            w.to_manifest_file(
                path, spec_id, snapshot_id, sequence_number, 0, False
            )
        )
    if len(replaced) == 0:
        return carried^
    var out = List[ManifestFile]()
    for k in range(len(merged)):
        out.append(merged[k].copy())
    for k in range(len(carried)):
        if k not in replaced:
            out.append(carried[k].copy())
    return out^


def _total(metadata: TableMetadata, key: String) -> Int64:
    """A `total-*` summary key of the current snapshot, or 0."""
    try:
        var s = metadata.current_snapshot()
        return s.summary_int(key, 0)
    except:
        return 0


def prepare_append(
    io: FileIO,
    metadata: TableMetadata,
    var data_files: List[DataFile],
    var extra_summary: Dict[String, String],
    spec_id: Int = -1,
) raises -> AppendResult:
    """Write the manifest and manifest list for an append, and build the new
    table metadata. Nothing is committed: the caller persists the metadata.

    `spec_id` is the partition spec the files were written with, -1 for the
    default spec. A writer that retries after a concurrent commit passes the
    one it wrote with: if the default spec changed in between, the files
    still go into a manifest of their own spec.

    No data files is an **empty append**, as Java's `AppendFiles` commits
    one: a new `append` snapshot that adds nothing. It writes no manifest;
    its manifest list carries the parent's manifests (none, on an empty
    table), its `added-*` keys are 0 and its `total-*` keys the parent's, and
    `extra_summary` is kept on it like on any other. A writer that commits
    once per step can so commit a step that had nothing to write.
    """
    var schema = metadata.schema()
    var spec = metadata.spec() if spec_id < 0 else metadata.spec_by_id(spec_id)
    var v = metadata.format_version
    var snapshot_id = random_long()
    var sequence_number: Int64 = 0
    if v > 1:
        sequence_number = metadata.last_sequence_number + 1
    var timestamp = now_ms()

    # ── the manifest of everything this commit adds ────────────────────────
    #
    # None for an empty append: an empty manifest would only be one more
    # file for every later scan and commit to read.
    var added_rows: Int64 = 0
    for k in range(len(data_files)):
        added_rows += data_files[k].record_count
    var first_row_id = metadata.next_row_id
    var manifests = List[ManifestFile]()
    var paths = List[String]()
    if len(data_files) > 0:
        var entries = List[ManifestEntry]()
        for k in range(len(data_files)):
            entries.append(
                ManifestEntry(
                    STATUS_ADDED,
                    snapshot_id,
                    True,
                    sequence_number,
                    sequence_number,
                    data_files[k].copy(),
                )
            )
        var written = write_manifest(
            v,
            schema,
            spec,
            MANIFEST_CONTENT_DATA,
            snapshot_id,
            sequence_number,
            entries,
        )
        var manifest_path = join_path(
            _metadata_dir(metadata), uuid4() + "-m0.avro"
        )
        io.write_all(manifest_path, Span(written.bytes))
        manifests.append(
            written.to_manifest_file(
                manifest_path,
                spec.spec_id,
                snapshot_id,
                sequence_number,
                first_row_id,
                v >= 3,
            )
        )
        paths.append(manifest_path^)

    # ── the manifest list: ours, then the parent's, unchanged ──────────────
    var parent_id: Int64 = 0
    var has_parent = False
    if metadata.has_current_snapshot:
        var parent = metadata.current_snapshot()
        parent_id = parent.snapshot_id
        has_parent = True
        if parent.manifest_list != "":
            var carried = merge_small_manifests(
                io,
                metadata,
                snapshot_id,
                sequence_number,
                read_manifest_list_io(io, parent.manifest_list),
            )
            for k in range(len(carried)):
                manifests.append(carried[k].copy())

    var list_path = join_path(
        _metadata_dir(metadata),
        "snap-" + String(snapshot_id) + "-0-" + uuid4() + ".avro",
    )
    var list_bytes = write_manifest_list(
        v, snapshot_id, parent_id, has_parent, sequence_number, manifests
    )
    io.write_all(list_path, Span(list_bytes))

    # ── the snapshot ───────────────────────────────────────────────────────
    var added_size: Int64 = 0
    for k in range(len(data_files)):
        added_size += data_files[k].file_size_in_bytes
    var summary = Dict[String, String]()
    summary["operation"] = OP_APPEND
    summary["added-data-files"] = String(len(data_files))
    summary["added-records"] = String(added_rows)
    summary["added-files-size"] = String(added_size)
    summary["changed-partition-count"] = String(
        _distinct_partitions(data_files)
    )
    summary["total-records"] = String(
        _total(metadata, String("total-records")) + added_rows
    )
    summary["total-files-size"] = String(
        _total(metadata, String("total-files-size")) + added_size
    )
    summary["total-data-files"] = String(
        _total(metadata, String("total-data-files")) + Int64(len(data_files))
    )
    summary["total-delete-files"] = String(
        _total(metadata, String("total-delete-files"))
    )
    summary["total-position-deletes"] = String(
        _total(metadata, String("total-position-deletes"))
    )
    summary["total-equality-deletes"] = String(
        _total(metadata, String("total-equality-deletes"))
    )
    for entry in extra_summary.items():
        summary[entry.key] = entry.value

    var snapshot = Snapshot(
        snapshot_id,
        parent_id,
        has_parent,
        sequence_number,
        timestamp,
        list_path,
        List[String](),
        summary^,
        metadata.current_schema_id,
        True,
        first_row_id,
        v >= 3,
        added_rows,
        v >= 3,
        String(""),
        False,
    )

    # ── the new table metadata ─────────────────────────────────────────────
    var out = metadata.copy()
    out.last_sequence_number = sequence_number
    out.last_updated_ms = timestamp
    out.snapshots.append(snapshot^)
    out.current_snapshot_id = snapshot_id
    out.has_current_snapshot = True
    out.snapshot_log.append(SnapshotLogEntry(timestamp, snapshot_id))
    if metadata.metadata_file_location != "":
        out.metadata_log.append(
            MetadataLogEntry(
                metadata.last_updated_ms, metadata.metadata_file_location
            )
        )
    var at = out.ref_index(MAIN_BRANCH)
    if at >= 0:
        out.refs[at].snapshot_id = snapshot_id
    else:
        out.refs.append(
            SnapshotRef(
                MAIN_BRANCH,
                snapshot_id,
                REF_BRANCH,
                0,
                False,
                0,
                False,
                0,
                False,
            )
        )
    if v >= 3:
        out.next_row_id = first_row_id + added_rows
        out.has_next_row_id = True

    return AppendResult(out^, snapshot_id, list_path^, paths^, data_files^)


def _distinct_partitions(files: List[DataFile]) raises -> Int:
    var seen = List[String]()
    for k in range(len(files)):
        var key = _partition_key(files[k].partition)
        var found = False
        for j in range(len(seen)):
            if seen[j] == key:
                found = True
                break
        if not found:
            seen.append(key^)
    return len(seen)


def write_and_prepare_append(
    io: FileIO,
    metadata: TableMetadata,
    batches: List[RecordBatch],
) raises -> AppendResult:
    """Write `batches` as data files, then prepare the commit."""
    var options = WriteOptions.from_properties(metadata.properties)
    var files = write_data_files(
        io,
        metadata.location,
        batches,
        metadata.schema(),
        metadata.spec(),
        metadata.default_sort_order_id,
        options,
    )
    return prepare_append(io, metadata, files^, Dict[String, String]())


def next_metadata_version(metadata: TableMetadata) -> Int:
    """The `<V>` of the next `<V>-<uuid>.metadata.json`.

    Java derives it from the current file's own name, falling back to the
    length of the metadata log — which is what a table written by something
    else, or a brand new one, needs.
    """
    var name = metadata.metadata_file_location
    var slash = name.rfind("/").or_else(-1)
    if slash >= 0:
        name = substr(name, slash + 1, name.byte_length())
    var dash = name.find("-").or_else(-1)
    if dash > 0:
        var head = substr(name, 0, dash)
        var ok = head.byte_length() > 0
        var b = head.as_bytes()
        for k in range(len(b)):
            if b[k] < 48 or b[k] > 57:
                ok = False
                break
        if ok:
            try:
                return Int(head) + 1
            except:
                pass
    # `v<V>.metadata.json` (Hadoop tables) and `<V>.metadata.json`. The log
    # length is the last resort only: it is bounded by
    # `write.metadata.previous-versions-max`, so it stops counting versions.
    var digits = String("")
    var nb = name.as_bytes()
    var start = 1 if name.startswith("v") else 0
    for k in range(start, len(nb)):
        if nb[k] >= 48 and nb[k] <= 57:
            digits += chr(Int(nb[k]))
        else:
            if nb[k] != 46:  # "."
                digits = ""
            break
    if digits != "" and name.endswith(".metadata.json"):
        try:
            return Int(digits) + 1
        except:
            pass
    return len(metadata.metadata_log) + 1


def metadata_file_name(version: Int) -> String:
    return zero_pad(version, 5) + "-" + uuid4() + ".metadata.json"
