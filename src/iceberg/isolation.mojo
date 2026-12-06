"""Isolation levels: what a delete or an overwrite checks about the commits
made between the snapshot it was planned on and the head it commits onto.

A row-level change is planned on one snapshot (the *starting* snapshot) and
committed on whatever the branch head is when the commit lands. When another
writer committed in between, the change is checked against what that writer
did before it is applied again; if the check fails the change is refused with
a validation error (`is_validation_failure`) and nothing is committed. A plain
lost race with nothing conflicting in between is still reloaded and retried,
re-applying the *same* planned files to the new head.

The rules are Java's, from `MergingSnapshotProducer` as `BaseOverwriteFiles`,
`BaseRowDelta` and `BaseReplacePartitions` call it, with the validations
Spark's `SparkWrite` and `SparkPositionDeltaWrite` turn on for each level:

* **`serializable`** (the default) adds `validateAddedDataFiles`: no commit in
  between may have added a data file that could contain rows matching the
  operation's conflict-detection filter (its partition values and column
  bounds decide; a file that can't be ruled out is a conflict).
* **`snapshot`** leaves that out, and keeps the checks on the files the
  operation itself touches.

Whatever the level:

* a copy-on-write delete fails if a data file it rewrites or removes got new
  delete files in between (`validateNoNewDeletesForDataFiles`);
* a merge-on-read delete fails if a data file it writes deletes against was
  removed by an `overwrite` or `replace` in between (`validateDataFilesExist`,
  skipping `delete` snapshots as Spark's DELETE does), or got a new deletion
  vector (`validateAddedDVs`);
* a filtered overwrite fails if a data file matching its filter was removed,
  or a delete file matching it added (`validateDeletedDataFiles`,
  `validateNoNewDeleteFiles`), and a dynamic partition overwrite the same for
  its partitions;
* every removed file must still be live (`STALE_REMOVAL`, in
  `iceberg.commit`).

Only the snapshots between the start and the head are looked at — the head's
ancestors, back to the start — and only the manifests those snapshots added,
plus, for a snapshot that removed files, the parent's manifests it no longer
lists (`iceberg.commit` drops a manifest whose files are all removed, where
Java keeps it with `DELETED` entries). A start that is no longer an ancestor of the head is a failure, as is a
history that ends before reaching it. Appends are never validated.

The levels come from `write.delete.isolation-level`, and for `update` and
`merge` (`iceberg.row_update`) from `write.update.isolation-level` and
`write.merge.isolation-level`.
"""

from std.collections import Dict

from .append import OP_APPEND, AppendResult
from .commit import (
    OP_DELETE,
    OP_OVERWRITE,
    OP_REPLACE,
    FileChanges,
    RemovedFile,
    is_stale_removal,
    prepare_commit,
)
from .expressions import (
    Expr,
    InclusiveMetricsEvaluator,
    ManifestEvaluator,
    ResidualEvaluator,
    bind,
    parse_filter,
)
from .io import FileIO
from .manifest import (
    DataFile,
    Manifest,
    ManifestFile,
    STATUS_ADDED,
    STATUS_DELETED,
    read_manifest_io,
    read_manifest_list_io,
)
from .metadata import Snapshot, TableMetadata
from .schema import Schema
from .transforms import PartitionSpec
from .values import Datum, compare


comptime PROP_DELETE_ISOLATION = String("write.delete.isolation-level")
comptime PROP_UPDATE_ISOLATION = String("write.update.isolation-level")
"""The level an UPDATE (`iceberg.row_update.plan_update`) is checked at."""
comptime PROP_MERGE_ISOLATION = String("write.merge.isolation-level")
"""The level a MERGE (`iceberg.row_update.plan_merge`) is checked at."""
comptime ISOLATION_SERIALIZABLE = String("serializable")
comptime ISOLATION_SNAPSHOT = String("snapshot")

comptime POS_DELETE_FILE_PATH_ID = 2147483546
"""The reserved field id of a position delete file's `file_path` column."""

comptime VALIDATION_FAILED = "iceberg: validation failed"
"""How the error a refused concurrent change raises begins.

Like `STALE_REMOVAL` it is not a commit conflict: retrying the same planned
change can never succeed, so no catalog retries it. Plan the change again
against the current snapshot."""


def is_validation_failure(e: Error) -> Bool:
    """Whether `e` refused a change because of what a concurrent commit did:
    the isolation checks here, or a stale removal."""
    var text = String(e)
    return VALIDATION_FAILED in text or is_stale_removal(e)


def parse_isolation_level(level: String) raises -> String:
    """`level`, checked and lower-cased (Java's `IsolationLevel.fromName`)."""
    var l = level.lower()
    if l == ISOLATION_SERIALIZABLE or l == ISOLATION_SNAPSHOT:
        return l^
    raise Error(
        "iceberg: unknown isolation level '"
        + level
        + "' (serializable, snapshot)"
    )


def isolation_level_of(
    properties: Dict[String, String], key: String
) raises -> String:
    """The level table property `key` names, `serializable` when unset."""
    if key not in properties:
        return ISOLATION_SERIALIZABLE
    return parse_isolation_level(properties[key])


def delete_isolation_level(properties: Dict[String, String]) raises -> String:
    """`write.delete.isolation-level`, `serializable` when unset."""
    return isolation_level_of(properties, PROP_DELETE_ISOLATION)


def update_isolation_level(properties: Dict[String, String]) raises -> String:
    """`write.update.isolation-level`, `serializable` when unset."""
    return isolation_level_of(properties, PROP_UPDATE_ISOLATION)


def merge_isolation_level(properties: Dict[String, String]) raises -> String:
    """`write.merge.isolation-level`, `serializable` when unset."""
    return isolation_level_of(properties, PROP_MERGE_ISOLATION)


struct ConflictCheck(Copyable, Defaultable, Movable):
    """Which of Java's validations a planned change runs, and on what."""

    var level: String
    """`serializable`, `snapshot`, or empty for no isolation check."""
    var has_start: Bool
    var start_snapshot_id: Int64
    """The snapshot the change was planned on. Without one (an empty table or
    branch), the whole history of the head is checked, as Java does."""
    var filter_dsl: String
    """The conflict-detection filter, in the filter DSL."""
    var case_sensitive: Bool
    var added_data: Bool
    """`validateAddedDataFiles`: no data file added in between that matches
    the filter (or `partitions`)."""
    var deleted_data: Bool
    """`validateDeletedDataFiles`: no data file matching the filter (or
    `partitions`) removed in between."""
    var new_deletes: Bool
    """`validateNoNewDeleteFiles`: no delete file matching the filter (or
    `partitions`) added in between."""
    var by_partitions: Bool
    """The three checks above test partition membership in `partitions`
    (`BaseReplacePartitions`) rather than the filter."""
    var partitions: List[RemovedFile]
    """Spec id and partition tuple of each replaced partition; paths unused."""
    var required_files: List[String]
    """`validateDataFilesExist`: data files the change writes deletes against,
    which no `overwrite` or `replace` in between may have removed."""
    var required_skip_deletes: Bool
    """Whether a `delete` snapshot may remove a required file (Spark's DELETE
    sets it: a delete against a file that is gone deletes nothing)."""
    var replaced_files: List[RemovedFile]
    """`validateNoNewDeletesForDataFiles`: data files the change removes,
    which must not have got new delete files in between."""
    var dv_files: List[String]
    """`validateAddedDVs`: data files the change writes a deletion vector
    for, which must not have got another one in between."""
    var removed_files: List[String]
    """Data files the change removes, which no snapshot in between may have
    removed: Java's `failMissingDeletePaths`. `prepare_commit` refuses the
    same thing as `STALE_REMOVAL`; finding it here names the snapshot."""

    def __init__(out self):
        self.level = String("")
        self.has_start = False
        self.start_snapshot_id = 0
        self.filter_dsl = String('["true"]')
        self.case_sensitive = True
        self.added_data = False
        self.deleted_data = False
        self.new_deletes = False
        self.by_partitions = False
        self.partitions = []
        self.required_files = []
        self.required_skip_deletes = False
        self.replaced_files = []
        self.dv_files = []
        self.removed_files = []

    def start_at(mut self, metadata: TableMetadata):
        """Start from `metadata`'s current snapshot (a branch head, for
        `branch_state`)."""
        self.has_start = metadata.has_current_snapshot
        self.start_snapshot_id = metadata.current_snapshot_id

    def checks_anything(self) -> Bool:
        return (
            self.added_data
            or self.deleted_data
            or self.new_deletes
            or len(self.required_files) > 0
            or len(self.replaced_files) > 0
            or len(self.dv_files) > 0
            or len(self.removed_files) > 0
        )


struct PlannedChange(Copyable, Movable):
    """A delete or overwrite with its files already written: what it adds and
    removes, and what to check before committing it on a newer head."""

    var operation: String
    var files: FileChanges
    var check: ConflictCheck

    def __init__(
        out self,
        var operation: String,
        var files: FileChanges,
        var check: ConflictCheck,
    ):
        self.operation = operation^
        self.files = files^
        self.check = check^


def apply_planned(
    io: FileIO, metadata: TableMetadata, planned: PlannedChange
) raises -> AppendResult:
    """Check `planned` against the commits since its starting snapshot, then
    prepare it on `metadata`'s current snapshot (a branch head, for
    `branch_state`). Raises a validation failure instead when a concurrent
    commit conflicts; nothing is written then."""
    validate_concurrent(io, metadata, planned.check)
    return prepare_commit(
        io,
        metadata,
        planned.operation,
        planned.files.copy(),
        Dict[String, String](),
    )


def _fail(what: String, check: ConflictCheck, s: Snapshot) -> Error:
    var start = String("the table's first snapshot")
    if check.has_start:
        start = "snapshot " + String(check.start_snapshot_id)
    var level = String("")
    if check.level != "":
        level = " (" + check.level + " isolation)"
    return Error(
        VALIDATION_FAILED
        + level
        + ": snapshot "
        + String(s.snapshot_id)
        + " ("
        + s.operation()
        + "), committed after "
        + start
        + " this change was planned on, "
        + what
        + ". Nothing was committed; plan the change again against the"
        + " current snapshot."
    )


def _history(
    metadata: TableMetadata, check: ConflictCheck
) raises -> List[Snapshot]:
    """The head's ancestors after the starting snapshot, newest first (Java's
    `SnapshotUtil.ancestorsBetween`), refusing a start the head does not
    descend from."""
    var out = List[Snapshot]()
    var id = metadata.current_snapshot_id
    while True:
        if check.has_start and id == check.start_snapshot_id:
            return out^
        var k = metadata.snapshot_index(id)
        if k < 0:
            break
        out.append(metadata.snapshots[k].copy())
        if not metadata.snapshots[k].has_parent:
            if not check.has_start:
                return out^
            break
        id = metadata.snapshots[k].parent_snapshot_id
    var start = String("(none)")
    if check.has_start:
        start = String(check.start_snapshot_id)
    raise Error(
        VALIDATION_FAILED
        + ": cannot determine the history between the snapshot this change"
        + " was planned on ("
        + start
        + ") and the head it commits onto ("
        + String(metadata.current_snapshot_id)
        + "); the start is not one of the head's ancestors, or snapshots in"
        + " between have expired. Plan the change again against the current"
        + " snapshot."
    )


def _same_tuple(a: List[Datum], b: List[Datum]) raises -> Bool:
    if len(a) != len(b):
        return False
    for k in range(len(a)):
        if a[k].valid != b[k].valid:
            return False
        if a[k].valid and compare(a[k], b[k]) != 0:
            return False
    return True


def _in_partitions(
    spec_id: Int, partition: List[Datum], partitions: List[RemovedFile]
) raises -> Bool:
    for k in range(len(partitions)):
        if partitions[k].spec_id == spec_id and _same_tuple(
            partitions[k].partition, partition
        ):
            return True
    return False


def _spec_of(metadata: TableMetadata, spec_id: Int) raises -> PartitionSpec:
    if metadata.has_spec(spec_id):
        return metadata.spec_by_id(spec_id)
    return PartitionSpec.unpartitioned(spec_id)


struct _Matcher(Movable):
    """The conflict-detection filter (or partition set), applied to the files
    of one manifest at a time."""

    var by_partitions: Bool
    var partitions: List[RemovedFile]
    var row_filter: Expr
    var schema: Schema
    var metrics: InclusiveMetricsEvaluator
    var residual: Optional[ResidualEvaluator]
    var spec_id: Int
    var unpartitioned: Bool

    def __init__(
        out self, metadata: TableMetadata, check: ConflictCheck
    ) raises:
        self.by_partitions = check.by_partitions
        self.partitions = check.partitions.copy()
        self.schema = metadata.schema()
        self.row_filter = bind(
            parse_filter(check.filter_dsl), self.schema, check.case_sensitive
        )
        self.metrics = InclusiveMetricsEvaluator(self.row_filter, self.schema)
        self.residual = None
        self.spec_id = -1
        self.unpartitioned = True

    def might_hold(self, metadata: TableMetadata, mf: ManifestFile) -> Bool:
        """Whether a manifest's partition summaries leave room for a match;
        True whenever that can't be decided."""
        if self.by_partitions:
            return True
        if not mf.has_partitions or len(mf.partitions) == 0:
            return True
        try:
            var me = ManifestEvaluator(
                self.row_filter,
                _spec_of(metadata, mf.partition_spec_id),
                self.schema,
            )
            return me.eval(mf.partitions)
        except:
            return True

    def open(mut self, m: Manifest) raises:
        self.spec_id = m.partition_spec_id
        self.unpartitioned = m.partition_spec.is_unpartitioned()
        if not self.by_partitions:
            self.residual = ResidualEvaluator(
                self.row_filter, m.partition_spec, self.schema
            )

    def data_matches(self, df: DataFile) raises -> Bool:
        """A data file that can contain rows matching (Java's `filterData`:
        the inclusive partition projection, then column bounds)."""
        if self.by_partitions:
            return _in_partitions(self.spec_id, df.partition, self.partitions)
        if not self.residual.value().selects(df.partition):
            return False
        return self.metrics.eval(df.record_count, df.metrics)

    def delete_matches(self, df: DataFile) raises -> Bool:
        """A delete file that can apply to rows matching. Judged by partition
        alone: a delete file's own bounds are not on the data's columns."""
        if self.by_partitions:
            # An unpartitioned equality delete applies to every partition.
            if df.is_equality_delete() and self.unpartitioned:
                return True
            return _in_partitions(self.spec_id, df.partition, self.partitions)
        return self.residual.value().selects(df.partition)


def _applies_to(
    d: DataFile, d_spec_id: Int, d_unpartitioned: Bool, f: RemovedFile
) raises -> Bool:
    """Whether delete file `d`, committed after the starting snapshot, applies
    to data file `f`, which was live in it (so the sequence numbers already
    agree). Conservative: a position delete file without a referenced data
    file applies to every file of its partition."""
    if d.is_position_delete():
        if d.has_referenced_data_file:
            return d.referenced_data_file == f.path
        if not _paths_may_hold(d, f.path):
            return False
        return d_spec_id == f.spec_id and _same_tuple(d.partition, f.partition)
    if d.is_equality_delete():
        if d_unpartitioned:
            return True
        return d_spec_id == f.spec_id and _same_tuple(d.partition, f.partition)
    return False


def _bytes_cmp(a: Span[UInt8, _], b: Span[UInt8, _]) -> Int:
    var n = min(len(a), len(b))
    for k in range(n):
        if a[k] != b[k]:
            return -1 if a[k] < b[k] else 1
    if len(a) == len(b):
        return 0
    return -1 if len(a) < len(b) else 1


def _paths_may_hold(d: DataFile, path: String) -> Bool:
    """Whether a position delete file's `file_path` bounds leave room for
    `path` (Java's `ContentFileUtil.referencedDataFile` /
    `DeleteFileIndex` path-bound test). True without bounds."""
    for k in range(len(d.metrics)):
        ref m = d.metrics[k]
        if m.field_id != POS_DELETE_FILE_PATH_ID:
            continue
        var p = path.as_bytes()
        if m.has_lower and _bytes_cmp(p, Span(m.lower_bound)) < 0:
            return False
        if m.has_upper and _bytes_cmp(p, Span(m.upper_bound)) > 0:
            return False
    return True


def validate_concurrent(
    io: FileIO, metadata: TableMetadata, check: ConflictCheck
) raises:
    """Run `check` over the commits between its starting snapshot and
    `metadata`'s current snapshot. Raises the first conflict, naming the
    snapshot and the file."""
    if not check.checks_anything() or not metadata.has_current_snapshot:
        return
    if check.has_start and metadata.current_snapshot_id == (
        check.start_snapshot_id
    ):
        return
    var history = _history(metadata, check)
    if len(history) == 0:
        return
    var matcher = _Matcher(metadata, check)
    var required = Dict[String, Bool]()
    for k in range(len(check.required_files)):
        required[check.required_files[k]] = True
    var dvs = Dict[String, Bool]()
    for k in range(len(check.dv_files)):
        dvs[check.dv_files[k]] = True
    var removing = Dict[String, Bool]()
    for k in range(len(check.removed_files)):
        removing[check.removed_files[k]] = True
    var deletes_checked = metadata.format_version >= 2

    # Oldest first, so the error names the first commit that conflicts.
    for h in range(len(history) - 1, -1, -1):
        ref s = history[h]
        var op = s.operation()
        var want_added = check.added_data and (
            op == OP_APPEND or op == OP_OVERWRITE
        )
        var want_deleted = check.deleted_data and (
            op == OP_OVERWRITE or op == OP_DELETE or op == OP_REPLACE
        )
        var want_required = len(required) > 0 and (
            op == OP_OVERWRITE
            or op == OP_REPLACE
            or (op == OP_DELETE and not check.required_skip_deletes)
        )
        var want_removed = len(removing) > 0 and (
            op == OP_OVERWRITE or op == OP_DELETE or op == OP_REPLACE
        )
        var want_new_deletes = (
            deletes_checked
            and (check.new_deletes or len(check.replaced_files) > 0)
            and (op == OP_OVERWRITE or op == OP_DELETE)
        )
        var want_dvs = len(dvs) > 0 and (
            op == OP_OVERWRITE or op == OP_DELETE or op == OP_REPLACE
        )
        var want_data = (
            want_added or want_deleted or want_required or want_removed
        )
        var want_delete_manifests = want_new_deletes or want_dvs
        if not want_data and not want_delete_manifests:
            continue
        if s.manifest_list == "":
            continue
        var manifests = read_manifest_list_io(io, s.manifest_list)
        var want_removals = want_deleted or want_required or want_removed
        for k in range(len(manifests)):
            ref mf = manifests[k]
            # Only the manifests this snapshot wrote: everything else it
            # carries was already there at an earlier snapshot.
            if mf.added_snapshot_id != s.snapshot_id:
                continue
            if mf.is_delete_manifest():
                if not want_delete_manifests:
                    continue
                if mf.has_added_files_count and mf.added_files_count == 0:
                    continue
                _check_delete_manifest(
                    io, s, mf, check, matcher, dvs, want_new_deletes, want_dvs
                )
                continue
            var look_added = (
                want_added
                and not (mf.has_added_files_count and mf.added_files_count == 0)
                and matcher.might_hold(metadata, mf)
            )
            var look_deleted = want_removals and not (
                mf.has_deleted_files_count and mf.deleted_files_count == 0
            )
            if not look_added and not look_deleted:
                continue
            var m = read_manifest_io(io, mf.manifest_path, mf)
            matcher.open(m)
            for j in range(len(m.entries)):
                ref e = m.entries[j]
                if e.snapshot_id != s.snapshot_id:
                    continue
                ref df = e.data_file
                if e.status == STATUS_ADDED:
                    if look_added and matcher.data_matches(df):
                        raise _fail(
                            "added data file "
                            + df.file_path
                            + ", which can contain rows matching "
                            + _target(check),
                            check,
                            s,
                        )
                    continue
                if e.status != STATUS_DELETED or not look_deleted:
                    continue
                _check_removal(
                    df,
                    check,
                    matcher,
                    removing,
                    required,
                    want_removed,
                    want_required,
                    want_deleted,
                    s,
                )
        if want_removals:
            _check_dropped_manifests(
                io,
                metadata,
                s,
                manifests,
                check,
                matcher,
                removing,
                required,
                want_removed,
                want_required,
                want_deleted,
            )


def _check_removal(
    df: DataFile,
    check: ConflictCheck,
    matcher: _Matcher,
    removing: Dict[String, Bool],
    required: Dict[String, Bool],
    want_removed: Bool,
    want_required: Bool,
    want_deleted: Bool,
    s: Snapshot,
) raises:
    """A data file snapshot `s` removed, against the three checks that care."""
    if want_removed and df.file_path in removing:
        raise _fail(
            "removed data file "
            + df.file_path
            + ", which this change also removes",
            check,
            s,
        )
    if want_required and df.file_path in required:
        raise _fail(
            "removed data file "
            + df.file_path
            + ", which this change writes deletes against",
            check,
            s,
        )
    if want_deleted and matcher.data_matches(df):
        raise _fail(
            "removed data file "
            + df.file_path
            + ", which can contain rows matching "
            + _target(check),
            check,
            s,
        )


def _check_dropped_manifests(
    io: FileIO,
    metadata: TableMetadata,
    s: Snapshot,
    manifests: List[ManifestFile],
    check: ConflictCheck,
    mut matcher: _Matcher,
    removing: Dict[String, Bool],
    required: Dict[String, Bool],
    want_removed: Bool,
    want_required: Bool,
    want_deleted: Bool,
) raises:
    """The files `s` removed without a `DELETED` entry to show for it.

    Java keeps a rewritten manifest whose entries are all `DELETED` in the
    snapshot that deleted them; `iceberg.commit` drops it from the list
    instead. So a data manifest of the parent's that `s` no longer lists had
    its live files removed by `s` — unless `s` lists them live again in a
    manifest it wrote (a manifest rewrite moves them, it does not remove
    them)."""
    if not s.has_parent:
        return
    var at = metadata.snapshot_index(s.parent_snapshot_id)
    if at < 0 or metadata.snapshots[at].manifest_list == "":
        return
    var listed = Dict[String, Bool]()
    for k in range(len(manifests)):
        listed[manifests[k].manifest_path] = True
    var before = read_manifest_list_io(io, metadata.snapshots[at].manifest_list)
    var dropped = List[Manifest]()
    for k in range(len(before)):
        ref mf = before[k]
        if mf.is_delete_manifest() or mf.manifest_path in listed:
            continue
        if (
            mf.has_added_files_count
            and mf.has_existing_files_count
            and mf.added_files_count + mf.existing_files_count == 0
        ):
            continue
        dropped.append(read_manifest_io(io, mf.manifest_path, mf))
    if len(dropped) == 0:
        return
    # What `s` lists live in the manifests it wrote.
    var live_now = Dict[String, Bool]()
    for k in range(len(manifests)):
        ref mf = manifests[k]
        if mf.is_delete_manifest() or mf.added_snapshot_id != s.snapshot_id:
            continue
        var m = read_manifest_io(io, mf.manifest_path, mf)
        for j in range(len(m.entries)):
            if m.entries[j].is_live():
                live_now[m.entries[j].data_file.file_path] = True
    for d in range(len(dropped)):
        matcher.open(dropped[d])
        for j in range(len(dropped[d].entries)):
            ref e = dropped[d].entries[j]
            if not e.is_live() or e.data_file.file_path in live_now:
                continue
            _check_removal(
                e.data_file,
                check,
                matcher,
                removing,
                required,
                want_removed,
                want_required,
                want_deleted,
                s,
            )


def _target(check: ConflictCheck) -> String:
    if check.by_partitions:
        return String("the partitions this change replaces")
    return "the filter " + check.filter_dsl


def _check_delete_manifest(
    io: FileIO,
    s: Snapshot,
    mf: ManifestFile,
    check: ConflictCheck,
    mut matcher: _Matcher,
    dvs: Dict[String, Bool],
    want_new_deletes: Bool,
    want_dvs: Bool,
) raises:
    """The delete files snapshot `s` added, in one manifest it wrote. Only
    ADDED entries count: anything else it lists is older than `s`, and a
    delete file added by an earlier snapshot in between is found in the
    manifest that snapshot wrote."""
    var m = read_manifest_io(io, mf.manifest_path, mf)
    matcher.open(m)
    var unpartitioned = m.partition_spec.is_unpartitioned()
    for j in range(len(m.entries)):
        ref e = m.entries[j]
        if e.status != STATUS_ADDED or e.snapshot_id != s.snapshot_id:
            continue
        ref d = e.data_file
        if want_dvs and d.is_deletion_vector():
            if d.referenced_data_file in dvs:
                raise _fail(
                    "added a deletion vector for data file "
                    + d.referenced_data_file
                    + ", which this change also writes a deletion vector for",
                    check,
                    s,
                )
        if not want_new_deletes:
            continue
        for r in range(len(check.replaced_files)):
            if _applies_to(
                d, m.partition_spec_id, unpartitioned, check.replaced_files[r]
            ):
                raise _fail(
                    "added delete file "
                    + d.file_path
                    + " for data file "
                    + check.replaced_files[r].path
                    + ", which this change rewrites or removes",
                    check,
                    s,
                )
        if check.new_deletes and matcher.delete_matches(d):
            raise _fail(
                "added delete file "
                + d.file_path
                + ", which can apply to rows matching "
                + _target(check),
                check,
                s,
            )
