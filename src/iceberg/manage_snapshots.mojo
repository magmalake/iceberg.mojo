"""Branches and tags: create, replace, rename and drop them, set their
retention, and write to a branch other than `main`.

    var m = ManageSnapshots()
    m.create_branch("audit")                     # at the current snapshot
    m.create_tag("v1", snapshot_id)
    m.set_max_ref_age_ms("v1", 7 * 86400000)
    m.set_min_snapshots_to_keep("audit", 5)
    _ = table.manage_snapshots(m)                 # a filesystem table
    _ = rest.manage_snapshots("db", "orders", m)  # or through a catalog

    _ = table.append(batches, branch="audit")     # main does not move

The shape is `UpdateSpec`'s and the semantics are Java's `ManageSnapshots`
(`UpdateSnapshotReferencesOperation`): the changes are recorded now and
applied, in order, to the table's refs when the commit is prepared, so a
commit that loses a race applies them again to the refs that won — and is
refused if they no longer make sense there.

* `create_branch(name, snapshot_id)` and `create_tag(name, snapshot_id)`
  add a ref; a branch made without a snapshot id starts at the table's
  current snapshot when the change is committed.
* `replace_branch(name, snapshot_id)`, `replace_branch(name, to)` (to the
  head of ref `to`) and `replace_tag(name, snapshot_id)` move a ref and keep
  its retention settings. `fast_forward(branch, to)` is `replace_branch` to
  the head of `to`, allowed only when the branch's head is an ancestor of
  (or is) that head.
* `drop_branch`, `drop_tag` and `rename_branch` remove or rename one.
* `set_max_ref_age_ms` (branches and tags), `set_max_snapshot_age_ms` and
  `set_min_snapshots_to_keep` (branches only) are the retention settings
  `expire_snapshots` honours.

Refused, as Java refuses them: creating a ref whose name is taken; changing,
renaming or dropping one that does not exist; a tag where a branch is needed
or the reverse; a snapshot id the table does not have; dropping or renaming
`main`; a fast-forward whose target is not a descendant of the branch's
head; and a retention setting that is not positive, or one only a branch can
have set on a tag.

Moving `main` moves the table's current snapshot with it, and adds a
`snapshot-log` entry, as Java's metadata builder does.

Through a REST catalog the request carries `assert-table-uuid` and, for every
ref it changes or removes, `assert-ref-snapshot-id` with the id it had when
the change was prepared — null for a ref that did not exist yet — and the
updates are `remove-snapshot-ref` for each ref removed (a rename removes the
old name) and then `set-snapshot-ref` for each ref created or changed, with
its retention settings.

**Writes to a branch** (`branch_state` and `onto_branch`). An append, delete,
overwrite or dynamic partition overwrite that names a branch is planned and
validated against that branch's head, carries that branch's manifests, and
commits a snapshot whose parent is that head; only that ref moves, and
`main`, the current snapshot and the `snapshot-log` are left alone. A branch
that does not exist yet is created by the first write to it, from the
table's current state (Java's `SnapshotUtil.latestSnapshot`), and a write to
a tag is refused (Java's `SnapshotProducer.targetBranch`).

**Where PyIceberg differs** (0.11.1), this follows Java: PyIceberg's
`create_branch` and `create_tag` overwrite a ref that already exists,
its `remove_branch` and `remove_tag` drop whichever kind of ref has that name
(`main` included), and it has no `replace_*`, `rename_branch`,
`fast_forward` or retention setters at all.

One difference from Java, on purpose: Java's `createBranch(name)` on a table
without a snapshot commits an empty snapshot to start the branch from. Here
that is refused, and an append (even of nothing) to the new branch does the
same thing.
"""

from .append import AppendResult
from .json import json_quote
from .metadata import (
    MAIN_BRANCH,
    REF_BRANCH,
    REF_TAG,
    MetadataLogEntry,
    SnapshotLogEntry,
    SnapshotRef,
    TableMetadata,
)
from .util import now_ms


comptime _CREATE_BRANCH = 0
comptime _CREATE_TAG = 1
comptime _REPLACE_BRANCH = 2
comptime _REPLACE_BRANCH_TO = 3
comptime _FAST_FORWARD = 4
comptime _REPLACE_TAG = 5
comptime _DROP_BRANCH = 6
comptime _DROP_TAG = 7
comptime _RENAME_BRANCH = 8
comptime _MIN_SNAPSHOTS = 9
comptime _MAX_SNAPSHOT_AGE = 10
comptime _MAX_REF_AGE = 11

comptime CURRENT_SNAPSHOT: Int64 = -1
"""`create_branch`'s default: the table's current snapshot at commit time."""


@fieldwise_init
struct _RefOp(Copyable, Movable):
    var kind: Int
    var name: String
    var other: String
    """A rename's new name, or the ref a replace or fast-forward goes to."""
    var value: Int64
    """A snapshot id, or a retention setting."""


struct ManageSnapshots(Copyable, Defaultable, Movable):
    """Ref changes, recorded now and applied at commit time."""

    var ops: List[_RefOp]

    def __init__(out self):
        self.ops = []

    def is_empty(self) -> Bool:
        return len(self.ops) == 0

    def _add(
        mut self, kind: Int, name: String, other: String, value: Int64
    ) raises:
        if name == "":
            raise Error("iceberg: a branch or tag name cannot be empty")
        self.ops.append(_RefOp(kind, name, other, value))

    def create_branch(
        mut self, name: String, snapshot_id: Int64 = CURRENT_SNAPSHOT
    ) raises:
        """A new branch at `snapshot_id`, or at the current snapshot."""
        self._add(_CREATE_BRANCH, name, String(""), snapshot_id)

    def create_tag(mut self, name: String, snapshot_id: Int64) raises:
        """A new tag naming `snapshot_id`."""
        self._add(_CREATE_TAG, name, String(""), snapshot_id)

    def replace_branch(mut self, name: String, snapshot_id: Int64) raises:
        """Point branch `name` at `snapshot_id`, keeping its retention."""
        self._add(_REPLACE_BRANCH, name, String(""), snapshot_id)

    def replace_branch(mut self, name: String, to: String) raises:
        """Point branch `name` at the head of ref `to`, keeping its
        retention. Unlike `fast_forward`, the two need not be related."""
        if to == "":
            raise Error("iceberg: a branch or tag name cannot be empty")
        self._add(_REPLACE_BRANCH_TO, name, to, 0)

    def fast_forward(mut self, branch: String, to: String) raises:
        """Move `branch` to the head of ref `to`, which must descend from
        the branch's head."""
        if to == "":
            raise Error("iceberg: a branch or tag name cannot be empty")
        self._add(_FAST_FORWARD, branch, to, 0)

    def replace_tag(mut self, name: String, snapshot_id: Int64) raises:
        """Point tag `name` at `snapshot_id`, keeping its retention."""
        self._add(_REPLACE_TAG, name, String(""), snapshot_id)

    def drop_branch(mut self, name: String) raises:
        self._add(_DROP_BRANCH, name, String(""), 0)

    def drop_tag(mut self, name: String) raises:
        self._add(_DROP_TAG, name, String(""), 0)

    def rename_branch(mut self, name: String, new_name: String) raises:
        if new_name == "":
            raise Error("iceberg: a branch or tag name cannot be empty")
        self._add(_RENAME_BRANCH, name, new_name, 0)

    def set_min_snapshots_to_keep(mut self, branch: String, n: Int) raises:
        """The fewest snapshots `expire_snapshots` keeps on `branch`."""
        if n <= 0:
            raise Error("iceberg: min snapshots to keep must be greater than 0")
        self._add(_MIN_SNAPSHOTS, branch, String(""), Int64(n))

    def set_max_snapshot_age_ms(mut self, branch: String, ms: Int64) raises:
        """How old a snapshot on `branch` may get before it can expire."""
        if ms <= 0:
            raise Error("iceberg: max snapshot age must be greater than 0 ms")
        self._add(_MAX_SNAPSHOT_AGE, branch, String(""), ms)

    def set_max_ref_age_ms(mut self, name: String, ms: Int64) raises:
        """How old the snapshot a non-main branch or a tag names may get
        before `expire_snapshots` drops the ref."""
        if ms <= 0:
            raise Error("iceberg: max reference age must be greater than 0 ms")
        self._add(_MAX_REF_AGE, name, String(""), ms)

    def apply(self, metadata: TableMetadata) raises -> List[SnapshotRef]:
        """The table's refs with the changes applied, in order."""
        var refs = refs_of(metadata)
        for k in range(len(self.ops)):
            _apply_one(metadata, refs, self.ops[k])
        return refs^


def refs_of(metadata: TableMetadata) -> List[SnapshotRef]:
    """The table's refs, with `main` at the current snapshot when a table
    written without refs (v1, or an old writer) leaves it out."""
    var refs = metadata.refs.copy()
    if metadata.ref_index(MAIN_BRANCH) < 0 and metadata.has_current_snapshot:
        refs.append(_new_ref(MAIN_BRANCH, metadata.current_snapshot_id, True))
    return refs^


def _new_ref(name: String, snapshot_id: Int64, branch: Bool) -> SnapshotRef:
    return SnapshotRef(
        name,
        snapshot_id,
        REF_BRANCH if branch else REF_TAG,
        0,
        False,
        0,
        False,
        0,
        False,
    )


def _find(refs: List[SnapshotRef], name: String) -> Int:
    for k in range(len(refs)):
        if refs[k].name == name:
            return k
    return -1


def _known(metadata: TableMetadata, name: String, snapshot_id: Int64) raises:
    if metadata.snapshot_index(snapshot_id) < 0:
        raise Error(
            "iceberg: cannot set "
            + name
            + " to unknown snapshot: "
            + String(snapshot_id)
        )


def _branch(refs: List[SnapshotRef], name: String, what: String) raises -> Int:
    """The position of branch `name`; raises if it is missing or a tag."""
    var at = _find(refs, name)
    if at < 0:
        raise Error("iceberg: " + what + " does not exist: " + name)
    if not refs[at].is_branch():
        raise Error("iceberg: ref " + name + " is a tag not a branch")
    return at


def _tag(refs: List[SnapshotRef], name: String) raises -> Int:
    var at = _find(refs, name)
    if at < 0:
        raise Error("iceberg: tag does not exist: " + name)
    if refs[at].is_branch():
        raise Error("iceberg: ref " + name + " is a branch not a tag")
    return at


def is_ancestor_of(
    metadata: TableMetadata, snapshot_id: Int64, ancestor_id: Int64
) -> Bool:
    """Whether `ancestor_id` is `snapshot_id` or one of its ancestors (Java's
    `SnapshotUtil.isAncestorOf`)."""
    var id = snapshot_id
    var steps = 0
    while steps <= len(metadata.snapshots):
        if id == ancestor_id:
            return True
        var at = metadata.snapshot_index(id)
        if at < 0 or not metadata.snapshots[at].has_parent:
            return False
        id = metadata.snapshots[at].parent_snapshot_id
        steps += 1
    return False


def _apply_one(
    metadata: TableMetadata, mut refs: List[SnapshotRef], op: _RefOp
) raises:
    var kind = op.kind
    if kind == _CREATE_BRANCH or kind == _CREATE_TAG:
        if _find(refs, op.name) >= 0:
            raise Error("iceberg: ref " + op.name + " already exists")
        var id = op.value
        if kind == _CREATE_BRANCH and id == CURRENT_SNAPSHOT:
            if not metadata.has_current_snapshot:
                raise Error(
                    "iceberg: cannot create branch "
                    + op.name
                    + ": the table has no current snapshot (append to the"
                    + " branch instead)"
                )
            id = metadata.current_snapshot_id
        _known(metadata, op.name, id)
        refs.append(_new_ref(op.name, id, kind == _CREATE_BRANCH))
    elif kind == _REPLACE_BRANCH:
        var at = _branch(refs, op.name, "branch")
        _known(metadata, op.name, op.value)
        refs[at].snapshot_id = op.value
    elif kind == _REPLACE_BRANCH_TO or kind == _FAST_FORWARD:
        var at = _find(refs, op.name)
        var to = _find(refs, op.other)
        if at < 0:
            raise Error("iceberg: branch to update does not exist: " + op.name)
        if to < 0:
            raise Error("iceberg: ref does not exist: " + op.other)
        if not refs[at].is_branch():
            raise Error("iceberg: ref " + op.name + " is a tag not a branch")
        var target = refs[to].snapshot_id
        if kind == _FAST_FORWARD and not is_ancestor_of(
            metadata, target, refs[at].snapshot_id
        ):
            raise Error(
                "iceberg: cannot fast-forward: "
                + op.name
                + " is not an ancestor of "
                + op.other
            )
        _known(metadata, op.name, target)
        refs[at].snapshot_id = target
    elif kind == _REPLACE_TAG:
        var at = _tag(refs, op.name)
        _known(metadata, op.name, op.value)
        refs[at].snapshot_id = op.value
    elif kind == _DROP_BRANCH:
        if op.name == MAIN_BRANCH:
            raise Error("iceberg: cannot remove main branch")
        var at = _branch(refs, op.name, "branch")
        _ = refs.pop(at)
    elif kind == _DROP_TAG:
        var at = _tag(refs, op.name)
        _ = refs.pop(at)
    elif kind == _RENAME_BRANCH:
        if op.name == MAIN_BRANCH:
            raise Error("iceberg: cannot rename main branch")
        var at = _branch(refs, op.name, "branch")
        if _find(refs, op.other) >= 0:
            raise Error("iceberg: ref " + op.other + " already exists")
        var moved = refs.pop(at)
        moved.name = op.other
        refs.append(moved^)
    elif kind == _MIN_SNAPSHOTS or kind == _MAX_SNAPSHOT_AGE:
        var at = _find(refs, op.name)
        if at < 0:
            raise Error("iceberg: branch does not exist: " + op.name)
        if not refs[at].is_branch():
            var setting = String("min-snapshots-to-keep")
            if kind == _MAX_SNAPSHOT_AGE:
                setting = "max-snapshot-age-ms"
            raise Error("iceberg: tags do not support setting " + setting)
        if kind == _MIN_SNAPSHOTS:
            refs[at].min_snapshots_to_keep = op.value
            refs[at].has_min_snapshots_to_keep = True
        else:
            refs[at].max_snapshot_age_ms = op.value
            refs[at].has_max_snapshot_age_ms = True
    else:
        var at = _find(refs, op.name)
        if at < 0:
            raise Error("iceberg: ref does not exist: " + op.name)
        refs[at].max_ref_age_ms = op.value
        refs[at].has_max_ref_age_ms = True


def _same(a: SnapshotRef, b: SnapshotRef) -> Bool:
    return (
        a.snapshot_id == b.snapshot_id
        and a.type == b.type
        and a.has_min_snapshots_to_keep == b.has_min_snapshots_to_keep
        and (
            not a.has_min_snapshots_to_keep
            or a.min_snapshots_to_keep == b.min_snapshots_to_keep
        )
        and a.has_max_snapshot_age_ms == b.has_max_snapshot_age_ms
        and (
            not a.has_max_snapshot_age_ms
            or a.max_snapshot_age_ms == b.max_snapshot_age_ms
        )
        and a.has_max_ref_age_ms == b.has_max_ref_age_ms
        and (not a.has_max_ref_age_ms or a.max_ref_age_ms == b.max_ref_age_ms)
    )


@fieldwise_init
struct RefCommit(Copyable, Movable):
    """What committing a `ManageSnapshots` would do to one table metadata."""

    var metadata: TableMetadata
    """The table metadata after the change. Not persisted."""
    var removed: List[String]
    """Refs the change removes (a rename removes the old name)."""
    var set: List[SnapshotRef]
    """Refs the change creates or changes, as they will be."""

    def changed(self) -> Bool:
        """False when the refs end up as they were: nothing to commit."""
        return len(self.removed) + len(self.set) > 0


def prepare_ref_update(
    metadata: TableMetadata, update: ManageSnapshots
) raises -> RefCommit:
    """Apply `update` to `metadata`'s refs and build the metadata a commit
    would write. Nothing is persisted: the caller commits it."""
    var before = refs_of(metadata)
    var after = update.apply(metadata)
    var removed = List[String]()
    for k in range(len(before)):
        if _find(after, before[k].name) < 0:
            removed.append(before[k].name)
    var set = List[SnapshotRef]()
    for k in range(len(after)):
        var was = _find(before, after[k].name)
        if was < 0 or not _same(before[was], after[k]):
            set.append(after[k].copy())
    if len(removed) + len(set) == 0:
        return RefCommit(metadata.copy(), removed^, set^)

    var out = metadata.copy()
    var stamp = now_ms()
    out.refs = after.copy()
    var main = _find(after, MAIN_BRANCH)
    if main >= 0 and (
        not metadata.has_current_snapshot
        or after[main].snapshot_id != metadata.current_snapshot_id
    ):
        out.current_snapshot_id = after[main].snapshot_id
        out.has_current_snapshot = True
        out.snapshot_log.append(
            SnapshotLogEntry(stamp, after[main].snapshot_id)
        )
    out.last_updated_ms = stamp
    if metadata.metadata_file_location != "":
        out.metadata_log.append(
            MetadataLogEntry(
                metadata.last_updated_ms, metadata.metadata_file_location
            )
        )
    return RefCommit(out^, removed^, set^)


def _snapshot_id_json(metadata: TableMetadata, name: String) -> String:
    """The id ref `name` has in `metadata`, or null when it has none."""
    var refs = refs_of(metadata)
    var at = _find(refs, name)
    if at < 0:
        return String("null")
    return String(refs[at].snapshot_id)


def set_snapshot_ref_json(r: SnapshotRef) -> String:
    """A `set-snapshot-ref` update: the ref, type and retention settings."""
    var out = (
        String('{"action":"set-snapshot-ref","ref-name":')
        + json_quote(r.name)
        + ',"type":'
        + json_quote(r.type)
        + ',"snapshot-id":'
        + String(r.snapshot_id)
    )
    if r.has_min_snapshots_to_keep:
        out += ',"min-snapshots-to-keep":' + String(r.min_snapshots_to_keep)
    if r.has_max_snapshot_age_ms:
        out += ',"max-snapshot-age-ms":' + String(r.max_snapshot_age_ms)
    if r.has_max_ref_age_ms:
        out += ',"max-ref-age-ms":' + String(r.max_ref_age_ms)
    out += "}"
    return out^


def assert_ref_json(metadata: TableMetadata, name: String) -> String:
    """`assert-ref-snapshot-id` for ref `name` as `metadata` has it (null
    when it has none: the ref must not exist)."""
    return (
        '{"type":"assert-ref-snapshot-id","ref":'
        + json_quote(name)
        + ',"snapshot-id":'
        + _snapshot_id_json(metadata, name)
        + "}"
    )


def ref_update_body(
    namespace: String,
    table: String,
    current: TableMetadata,
    commit: RefCommit,
) raises -> String:
    """The REST `CommitTableRequest` for a ref change.

    Every ref the change touches is asserted to be where `current` has it,
    so a concurrent change to any of them is a 409 and the change is
    applied again to the refs that won.
    """
    var out = String('{"identifier":{"namespace":[')
    var parts = namespace.split(".")
    for k in range(len(parts)):
        if k > 0:
            out += ","
        out += json_quote(String(parts[k]))
    out += '],"name":' + json_quote(table) + "}"
    out += ',"requirements":['
    out += (
        '{"type":"assert-table-uuid","uuid":'
        + json_quote(current.table_uuid)
        + "}"
    )
    var asserted = List[String]()
    for k in range(len(commit.removed)):
        if commit.removed[k] not in asserted:
            asserted.append(commit.removed[k])
    for k in range(len(commit.set)):
        if commit.set[k].name not in asserted:
            asserted.append(commit.set[k].name)
    for k in range(len(asserted)):
        out += "," + assert_ref_json(current, asserted[k])
    out += '],"updates":['
    var first = True
    for k in range(len(commit.removed)):
        if not first:
            out += ","
        first = False
        out += (
            '{"action":"remove-snapshot-ref","ref-name":'
            + json_quote(commit.removed[k])
            + "}"
        )
    for k in range(len(commit.set)):
        if not first:
            out += ","
        first = False
        out += set_snapshot_ref_json(commit.set[k])
    out += "]}"
    return out^


# ── writing to a branch ────────────────────────────────────────────────────


def branch_state(
    metadata: TableMetadata, branch: String
) raises -> TableMetadata:
    """`metadata` as a write to `branch` sees it: the branch's head as the
    current snapshot. A branch that does not exist yet starts from the
    table's current snapshot, as Java's `SnapshotUtil.latestSnapshot` has it;
    a tag cannot be written to.

    Hand the result to `prepare_append`, `prepare_delete`, … and what they
    return to `onto_branch`.
    """
    if branch == "":
        raise Error("iceberg: a branch name cannot be empty")
    var out = metadata.copy()
    if branch == MAIN_BRANCH:
        return out^
    var at = metadata.ref_index(branch)
    if at < 0:
        return out^
    if not metadata.refs[at].is_branch():
        raise Error(
            "iceberg: "
            + branch
            + " is a tag, not a branch. Tags cannot be targets for producing"
            + " snapshots"
        )
    out.current_snapshot_id = metadata.refs[at].snapshot_id
    out.has_current_snapshot = True
    return out^


def onto_branch(
    var result: AppendResult, base: TableMetadata, branch: String
) raises -> AppendResult:
    """Move a commit prepared on `branch_state(base, branch)` onto `branch`:
    that ref (created when missing, its retention kept otherwise) names the
    new snapshot, while the current snapshot, `main` and the `snapshot-log`
    stay as `base` has them."""
    result.branch = branch
    if branch == MAIN_BRANCH:
        return result^
    var id = result.snapshot_id
    result.metadata.current_snapshot_id = base.current_snapshot_id
    result.metadata.has_current_snapshot = base.has_current_snapshot
    result.metadata.snapshot_log = base.snapshot_log.copy()
    result.metadata.refs = base.refs.copy()
    var at = result.metadata.ref_index(branch)
    if at >= 0:
        if not result.metadata.refs[at].is_branch():
            raise Error(
                "iceberg: "
                + branch
                + " is a tag, not a branch. Tags cannot be targets for"
                + " producing snapshots"
            )
        result.metadata.refs[at].snapshot_id = id
    else:
        result.metadata.refs.append(_new_ref(branch, id, True))
    return result^
