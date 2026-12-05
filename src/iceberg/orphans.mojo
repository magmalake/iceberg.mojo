"""Removing orphan files: what sits under a table's location that no part of
its current metadata references.

`expire_snapshots` deletes what *it* unreferences. Nothing it does finds the
files no snapshot ever named: data files of a write that failed or lost its
commit race, a metadata file of a commit that never landed, a statistics file
whose commit was retried, files left by an expiry that was interrupted. This
module finds them the way Java's `DeleteOrphanFiles` action does — list the
table's directories, take away everything the metadata reaches, keep what is
too young to judge — and it is deliberately more cautious than Java wherever
the two could disagree.

**Referenced** is everything reachable from the current metadata:

* the current metadata file and every file in its `metadata-log`;
* for every snapshot it still lists (all branches, tags and unreferenced
  snapshots alike), its manifest list (or v1 inline manifests), every manifest
  on it, and every file in every manifest, whatever the entry's status: data
  files, position and equality delete files, and the Puffin files deletion
  vectors live in. Java skips `DELETED` entries; they are kept here, since a
  file one retained snapshot marks deleted is one an older retained snapshot
  may still read;
* every `statistics` and `partition-statistics` file.

The filesystem catalog's own files are never candidates: `version-hint.text`,
commit claims (`*.claim`) and version locks (`*.lock`).

**Candidates** are the files listed under `<location>/data/` and
`<location>/metadata/`, plus `write.data.path`, `write.metadata.path` and the
older `write.folder-storage.path` / `write.object-storage.path` when they lie
under the table location. One that lies elsewhere is *not* listed unless the
caller asks (`list_write_paths`): such a path is often shared by many tables
(object-storage layouts are), and every other table's files would look
unreferenced from here. It is reported in `skipped_locations` instead. Files
and directories whose names start with `.` or `_` are skipped as Java's
hidden-path filter does (`_x=1` partition directories are not hidden).

A candidate is an **orphan** only if no referenced location matches it and
its modification time is older than `older_than_ms` (three days by default).
A file whose modification time cannot be read is never an orphan. An
`older_than_ms` under a day is refused without `allow_short_older_than`,
because a commit in progress has files nothing references yet.

**Comparing locations.** Metadata may name an object `s3a://b/k` and a
listing return `s3://b/k`; a local table may be reached through a symlink.
Both sides are resolved through the `FileIO` (its `rebase` prefixes
included), local paths are made absolute with symlinks resolved, schemes are
mapped through `equal_schemes` (`s3a` and `s3n` are `s3`, `gcs` is `gs`) and
authorities through `equal_authorities`, `%XX` escapes are decoded and
repeated slashes collapsed. A listed file whose path matches a referenced one
but whose scheme or authority does not is an error (Java's default
`prefix-mismatch-mode=ERROR`), or kept with `PREFIX_MISMATCH_IGNORE`; it is
never deleted.

**When it refuses.** Nothing is deleted, and an error is raised, if any
manifest list or manifest of a listed snapshot cannot be read; if the listing
holds a metadata file of a later version than the loaded one (the table moved
on since it was loaded, or it was loaded from an old metadata file); if the
current metadata file lies under a listed directory but the listing did not
match it; or if the listing found files and matched none of the referenced
ones, which means the two sides are spelled differently in a way the rules
above do not cover.

`dry_run` is the default: it reports the orphans, their sizes and totals, and
touches nothing.

Listing needs sizes and modification times, which local directories, S3 (and
S3-compatible stores) and GCS provide. Azure listings here carry no
modification time, and plain HTTP cannot list, so both are refused.
"""

from std.collections import Dict
from std.os import listdir, lstat
from std.os.path import realpath

from objectstore import GcsClient, S3Client, split_gcs_uri, split_s3_uri

from .io import FileIO, basename, dirname, is_local_location, strip_scheme
from .json import substr
from .manifest import (
    ManifestCache,
    ManifestFile,
    read_manifest_bytes_cached,
    read_manifest_list_bytes_cached,
)
from .metadata import TableMetadata
from .util import now_ms
from .values import days_from_civil


comptime DAY_MS: Int64 = 86_400_000
comptime DEFAULT_ORPHAN_AGE_MS: Int64 = 3 * DAY_MS
"""Three days, Java's default: longer than any write should take."""
comptime MIN_ORPHAN_AGE_MS: Int64 = DAY_MS
"""The shortest `older_than_ms` taken without `allow_short_older_than`."""
comptime PREFIX_MISMATCH_ERROR = 0
"""A listed file that matches a referenced one on path but not on scheme or
authority stops the run with an error (Java's default)."""
comptime PREFIX_MISMATCH_IGNORE = 1
"""Such a file is kept, and counted in `kept_mismatch`."""
comptime _BATCH = 64
"""Files fetched per `read_all_many`."""


def _write_path_properties() -> List[String]:
    return [
        "write.data.path",
        "write.metadata.path",
        "write.folder-storage.path",
        "write.object-storage.path",
    ]


struct OrphanOptions(Copyable, Defaultable, Movable):
    """How `remove_orphan_files` decides, and whether it deletes."""

    var older_than_ms: Int64
    """A file is old enough to be an orphan when its modification time is
    more than this many milliseconds before `now_ms`."""
    var dry_run: Bool
    """Report only (the default). Deleting takes `dry_run = False`."""
    var allow_short_older_than: Bool
    """Accept an `older_than_ms` under a day."""
    var now_ms: Int64
    var prefix_mismatch: Int
    """`PREFIX_MISMATCH_ERROR` (default) or `PREFIX_MISMATCH_IGNORE`."""
    var equal_schemes: Dict[String, String]
    """Scheme -> the scheme it is the same as. `s3a`, `s3n` -> `s3` and
    `gcs` -> `gs` by default."""
    var equal_authorities: Dict[String, String]
    """Authority (bucket, host) -> the one it is the same as. None by
    default."""
    var locations: List[String]
    """Directories to list instead of the table's own; empty for those."""
    var list_write_paths: Bool
    """List `write.data.path` and friends even when they lie outside the
    table location. Only for a path no other table writes under."""

    def __init__(out self):
        self.older_than_ms = DEFAULT_ORPHAN_AGE_MS
        self.dry_run = True
        self.allow_short_older_than = False
        self.now_ms = now_ms()
        self.prefix_mismatch = PREFIX_MISMATCH_ERROR
        self.equal_schemes = Dict[String, String]()
        self.equal_schemes["s3a"] = "s3"
        self.equal_schemes["s3n"] = "s3"
        self.equal_schemes["gcs"] = "gs"
        self.equal_authorities = Dict[String, String]()
        self.locations = []
        self.list_write_paths = False

    def __init__(out self, older_than_ms: Int64, dry_run: Bool):
        self = Self()
        self.older_than_ms = older_than_ms
        self.dry_run = dry_run


@fieldwise_init
struct ListedFile(Copyable, Movable):
    """A file a listing returned, as the listing named it."""

    var location: String
    var size: Int
    var mtime_ms: Int64
    var has_mtime: Bool
    var delete_as: String
    """The location to delete it by: the listed directory as the caller
    spelled it (before rebasing), plus the file's key under it, so that a
    delete resolves, and picks its credentials, like every other access."""


struct OrphanResult(Copyable, Defaultable, Movable):
    """What `remove_orphan_files` found, and what it did about it."""

    var orphans: List[ListedFile]
    """Unreferenced and older than the cut: deleted unless `dry_run`."""
    var orphan_bytes: Int
    var deleted: List[String]
    var deleted_bytes: Int
    var failed: List[String]
    """Orphans whose delete raised; `failures` holds the errors, in order."""
    var failures: List[String]
    var dry_run: Bool
    var listed: Int
    """Files the listing returned, hidden ones included."""
    var referenced: Int
    """Distinct locations the metadata references."""
    var matched: Int
    """Listed files that are referenced."""
    var kept_recent: Int
    var kept_no_mtime: Int
    var kept_hidden: Int
    var kept_protected: Int
    """Catalog files: `version-hint.text`, `*.claim`, `*.lock`."""
    var kept_mismatch: Int
    var locations: List[String]
    """The directories listed."""
    var skipped_locations: List[String]
    """Write paths outside the table location, not listed."""

    def __init__(out self):
        self.orphans = []
        self.orphan_bytes = 0
        self.deleted = []
        self.deleted_bytes = 0
        self.failed = []
        self.failures = []
        self.dry_run = True
        self.listed = 0
        self.referenced = 0
        self.matched = 0
        self.kept_recent = 0
        self.kept_no_mtime = 0
        self.kept_hidden = 0
        self.kept_protected = 0
        self.kept_mismatch = 0
        self.locations = []
        self.skipped_locations = []

    def count(self) -> Int:
        return len(self.orphans)


# ── what the metadata references ────────────────────────────────────────────


def _read_batch(
    io: FileIO, paths: List[String], start: Int, end: Int, what: String
) raises -> List[List[UInt8]]:
    """`paths[start:end]`, read at once; on failure, one by one, so the error
    names the file that could not be read."""
    var some = List[String](capacity=end - start)
    for k in range(start, end):
        some.append(paths[k])
    try:
        return io.read_all_many(some)
    except:
        pass
    var out = List[List[UInt8]]()
    for k in range(len(some)):
        try:
            out.append(io.read_all(some[k]))
        except e:
            raise Error(
                "iceberg: remove_orphan_files: cannot read "
                + what
                + " "
                + some[k]
                + " ("
                + String(e)
                + "); nothing was deleted"
            )
    return out^


def _inline_manifest(
    path: String, spec_id: Int, snapshot_id: Int64
) -> ManifestFile:
    """A v1 inline manifest path as the `ManifestFile` the reader wants."""
    return ManifestFile(
        path,
        0,
        spec_id,
        0,
        0,
        0,
        snapshot_id,
        0,
        False,
        0,
        False,
        0,
        False,
        0,
        False,
        0,
        False,
        0,
        False,
        [],
        False,
        [],
        0,
        False,
    )


def _add(mut out: List[String], mut seen: Dict[String, Bool], path: String):
    if path != "" and path not in seen:
        seen[path] = True
        out.append(path)


def referenced_locations(
    io: FileIO, metadata: TableMetadata, metadata_location: String
) raises -> List[String]:
    """Every location the table's current metadata reaches, as the metadata
    spells it (see the module doc). Raises if a manifest list or manifest
    cannot be read: an incomplete answer here would turn live files into
    orphans."""
    var out = List[String]()
    var seen = Dict[String, Bool]()
    _add(out, seen, metadata_location)
    _add(out, seen, metadata.metadata_file_location)
    for k in range(len(metadata.metadata_log)):
        _add(out, seen, metadata.metadata_log[k].metadata_file)
    for k in range(len(metadata.statistics)):
        _add(out, seen, metadata.statistics[k].statistics_path)
    for k in range(len(metadata.partition_statistics)):
        _add(out, seen, metadata.partition_statistics[k].statistics_path)

    var lists = List[String]()
    var manifests = List[String]()
    var infos = List[ManifestFile]()
    var seen_manifests = Dict[String, Bool]()
    for k in range(len(metadata.snapshots)):
        ref s = metadata.snapshots[k]
        if s.manifest_list != "":
            if s.manifest_list not in seen:
                lists.append(s.manifest_list)
            _add(out, seen, s.manifest_list)
        for j in range(len(s.manifests)):
            ref p = s.manifests[j]
            _add(out, seen, p)
            if p not in seen_manifests:
                seen_manifests[p] = True
                manifests.append(p)
                infos.append(
                    _inline_manifest(p, metadata.default_spec_id, s.snapshot_id)
                )

    var cache = ManifestCache()
    var start = 0
    while start < len(lists):
        var end = min(start + _BATCH, len(lists))
        var blobs = _read_batch(io, lists, start, end, "manifest list")
        for i in range(end - start):
            var mfs: List[ManifestFile]
            try:
                mfs = read_manifest_list_bytes_cached(blobs[i].copy(), cache)
            except e:
                raise Error(
                    "iceberg: remove_orphan_files: cannot decode manifest list "
                    + lists[start + i]
                    + " ("
                    + String(e)
                    + "); nothing was deleted"
                )
            for j in range(len(mfs)):
                ref p = mfs[j].manifest_path
                _add(out, seen, p)
                if p not in seen_manifests:
                    seen_manifests[p] = True
                    manifests.append(p)
                    infos.append(mfs[j].copy())
        start = end

    start = 0
    while start < len(manifests):
        var end = min(start + _BATCH, len(manifests))
        var blobs = _read_batch(io, manifests, start, end, "manifest")
        for i in range(end - start):
            try:
                var m = read_manifest_bytes_cached(
                    blobs[i].copy(), infos[start + i], cache
                )
                # Every status: see the module doc.
                for j in range(len(m.entries)):
                    _add(out, seen, m.entries[j].data_file.file_path)
            except e:
                raise Error(
                    "iceberg: remove_orphan_files: cannot decode manifest "
                    + manifests[start + i]
                    + " ("
                    + String(e)
                    + "); nothing was deleted"
                )
        start = end
    return out^


# ── comparing locations ─────────────────────────────────────────────────────


@fieldwise_init
struct _Normal(Copyable, Movable):
    var scheme: String
    var authority: String
    var path: String

    def prefix(self) -> String:
        return self.scheme + "://" + self.authority


def _hex(c: UInt8) -> Int:
    if Int(c) >= ord("0") and Int(c) <= ord("9"):
        return Int(c) - ord("0")
    if Int(c) >= ord("a") and Int(c) <= ord("f"):
        return Int(c) - ord("a") + 10
    if Int(c) >= ord("A") and Int(c) <= ord("F"):
        return Int(c) - ord("A") + 10
    return -1


def _clean_path(path: String) -> String:
    """`%XX` decoded, runs of `/` collapsed, no trailing `/`."""
    var b = path.as_bytes()
    var out = List[UInt8](capacity=len(b))
    var i = 0
    while i < len(b):
        var c = b[i]
        if Int(c) == ord("%") and i + 2 < len(b):
            var hi = _hex(b[i + 1])
            var lo = _hex(b[i + 2])
            if hi >= 0 and lo >= 0:
                c = UInt8(hi * 16 + lo)
                i += 2
        if (
            Int(c) == ord("/")
            and len(out) > 0
            and Int(out[len(out) - 1]) == ord("/")
        ):
            i += 1
            continue
        out.append(c)
        i += 1
    while len(out) > 1 and Int(out[len(out) - 1]) == ord("/"):
        _ = out.pop()
    return String(StringSpan(unsafe_from_utf8=Span(out)))


def _lower(s: String) -> String:
    return s.lower()


struct _Canon(Movable):
    """Local paths made absolute with symlinks resolved, directory by
    directory, cached."""

    var dirs: Dict[String, String]

    def __init__(out self):
        self.dirs = Dict[String, String]()

    def local(mut self, path: String) -> String:
        """`path`'s directory through `realpath`, joined to its name. A
        directory that does not exist is left as it is: nothing listed can
        be in it."""
        var dir = dirname(path)
        var name = basename(path)
        if path.find("/").or_else(-1) < 0:
            dir = String(".")
        if dir == "":
            dir = String("/")
        if dir not in self.dirs:
            var real = dir
            try:
                real = realpath(dir)
            except:
                pass
            self.dirs[dir] = real
        var d = self.dirs.get(dir, dir)
        if d.endswith("/"):
            return d + name
        return d + "/" + name


def _normalize(
    resolved: String, options: OrphanOptions, mut canon: _Canon
) -> _Normal:
    """A resolved location (a bare local path or a URI) split into scheme,
    authority and path, each in the form used for comparison."""
    var scheme = String("file")
    var authority = String("")
    var path: String
    var sep = resolved.find("://").or_else(-1)
    if sep < 0:
        path = resolved
        if path.startswith("file:"):
            path = substr(path, 5, path.byte_length())
    else:
        scheme = _lower(substr(resolved, 0, sep))
        var rest = substr(resolved, sep + 3, resolved.byte_length())
        var slash = rest.find("/").or_else(-1)
        if slash < 0:
            authority = rest
            path = String("/")
        else:
            authority = substr(rest, 0, slash)
            path = substr(rest, slash, rest.byte_length())
    if scheme == "file":
        if authority == "localhost":
            authority = String("")
        path = canon.local(_clean_path(path))
    path = _clean_path(path)
    scheme = options.equal_schemes.get(scheme, scheme)
    authority = options.equal_authorities.get(authority, authority)
    return _Normal(scheme^, authority^, path^)


def _is_hidden(relative: String) -> Bool:
    """Java's `PartitionAwareHiddenPathFilter`: a component starting with `.`,
    or with `_` unless it is a `_name=value` partition directory."""
    var parts = relative.split("/")
    for k in range(len(parts)):
        var p = String(parts[k])
        if p.startswith("."):
            return True
        if p.startswith("_") and "=" not in p:
            return True
    return False


def _metadata_version(name: String) -> Int:
    """`00005-<uuid>.metadata.json`, `v5.metadata.json` (and `.gz`) -> 5;
    -1 for anything else."""
    if not name.endswith(".metadata.json"):
        return -1
    var b = name.as_bytes()
    var i = 0
    if len(b) > 0 and Int(b[0]) == ord("v"):
        i = 1
    var v = 0
    var digits = 0
    while i < len(b) and Int(b[i]) >= ord("0") and Int(b[i]) <= ord("9"):
        v = v * 10 + Int(b[i]) - ord("0")
        digits += 1
        i += 1
    if digits == 0 or digits > 12:
        return -1
    if i < len(b) and Int(b[i]) != ord("-") and Int(b[i]) != ord("."):
        return -1
    return v


def _is_catalog_file(name: String) -> Bool:
    """The filesystem catalog's own files, never orphans."""
    return (
        name == "version-hint.text"
        or name.endswith(".claim")
        or name.endswith(".lock")
    )


# ── listing with sizes and modification times ───────────────────────────────


def _digits(s: String, at: Int, n: Int) -> Int:
    """The decimal number in bytes `[at, at+n)`, or -1."""
    var b = s.as_bytes()
    var v = 0
    for k in range(at, at + n):
        var c = Int(b[k])
        if Int(c) < ord("0") or Int(c) > ord("9"):
            return -1
        v = v * 10 + c - ord("0")
    return v


def parse_iso8601_ms(s: String) -> Optional[Int64]:
    """`2026-12-05T10:11:12.345Z` (or `+00:00`) -> epoch milliseconds; None
    for anything else, so a time that cannot be read is never taken for an
    old one."""
    var b = s.as_bytes()
    if len(b) < 20:
        return None
    var y = _digits(s, 0, 4)
    var mo = _digits(s, 5, 2)
    var d = _digits(s, 8, 2)
    var h = _digits(s, 11, 2)
    var mi = _digits(s, 14, 2)
    var sec = _digits(s, 17, 2)
    if (
        y < 0
        or mo < 1
        or mo > 12
        or d < 1
        or d > 31
        or h < 0
        or h > 23
        or mi < 0
        or mi > 59
        or sec < 0
        or sec > 60
        or Int(b[4]) != ord("-")
        or Int(b[7]) != ord("-")
        or (Int(b[10]) != ord("T") and Int(b[10]) != ord(" "))
        or Int(b[13]) != ord(":")
        or Int(b[16]) != ord(":")
    ):
        return None
    var i = 19
    var ms = 0
    if i < len(b) and Int(b[i]) == ord("."):
        i += 1
        var scale = 100
        while i < len(b) and Int(b[i]) >= ord("0") and Int(b[i]) <= ord("9"):
            ms += (Int(b[i]) - ord("0")) * scale
            scale //= 10
            i += 1
    var rest = substr(s, i, len(b))
    if rest != "Z" and rest != "+00:00" and rest != "+0000":
        return None
    var days = days_from_civil(Int64(y), Int64(mo), Int64(d))
    return (
        days * DAY_MS
        + Int64(h) * 3_600_000
        + Int64(mi) * 60_000
        + Int64(sec) * 1000
        + Int64(ms)
    )


comptime _S_IFMT = 0o170000
comptime _S_IFDIR = 0o040000
comptime _S_IFREG = 0o100000


def _under(key: String, prefix: String, dir: String) -> String:
    """`dir` + what follows `prefix` in `key`; "" if `key` is not under it."""
    if not key.startswith(prefix):
        return String("")
    return dir + substr(key, prefix.byte_length(), key.byte_length())


def _list_local(
    root: String, as_dir: String, mut out: List[ListedFile], mut skipped: Int
) raises:
    """Every regular file under `root`. Symbolic links are neither followed
    nor listed: a link's target is not the table's to delete."""
    var top: String
    try:
        top = realpath(root)
    except:
        return
    var st = lstat(top)
    if Int(st.st_mode) & _S_IFMT != _S_IFDIR:
        return
    var stack = List[String]()
    stack.append(top)
    while len(stack) > 0:
        var dir = stack.pop()
        var names = listdir(dir)
        for k in range(len(names)):
            var child = dir
            if not child.endswith("/"):
                child += "/"
            child += String(names[k])
            var cs = lstat(child)
            var kind = Int(cs.st_mode) & _S_IFMT
            if kind == _S_IFDIR:
                stack.append(child^)
            elif kind == _S_IFREG:
                var ms = (
                    Int64(cs.st_mtimespec.tv_sec) * 1000
                    + Int64(cs.st_mtimespec.tv_nsec) // 1_000_000
                )
                var top_slash = top if top.endswith("/") else top + "/"
                var by = _under(child, top_slash, as_dir)
                out.append(ListedFile(child^, Int(cs.st_size), ms, True, by^))
            else:
                skipped += 1


def list_with_times(io: FileIO, root: String) raises -> List[ListedFile]:
    """Every file under the directory `root`, with its size and modification
    time, named as the store names it. Local, S3 (`s3`, `s3a`, `s3n`) and GCS
    only: anything else raises, as its listing has no modification times."""
    var out = List[ListedFile]()
    var dir = root
    if not dir.endswith("/"):
        dir += "/"
    var target = io.resolve(dir)
    if is_local_location(target):
        var skipped = 0
        _list_local(strip_scheme(target), dir, out, skipped)
        return out^
    var sep = target.find("://").or_else(-1)
    var scheme = _lower(substr(target, 0, sep))
    if scheme == "s3" or scheme == "s3a" or scheme == "s3n":
        var parts = split_s3_uri(target)
        var client = S3Client(
            io.resolver.s3_config_for(io.absolute(dir)), io.resolver.http.copy()
        )
        var res = client.list_all(parts[0], parts[1])
        for k in range(len(res.objects)):
            ref o = res.objects[k]
            var t = parse_iso8601_ms(o.last_modified)
            out.append(
                ListedFile(
                    String("s3://") + parts[0] + "/" + o.key,
                    o.size,
                    t.or_else(0),
                    Bool(t),
                    _under(o.key, parts[1], dir),
                )
            )
        return out^
    if scheme == "gs" or scheme == "gcs":
        var parts = split_gcs_uri(target)
        var res = GcsClient(
            io.resolver.gcs_config_for(target), io.resolver.http.copy()
        ).list_all(parts[0], parts[1])
        for k in range(len(res.objects)):
            ref o = res.objects[k]
            var t = parse_iso8601_ms(o.last_modified)
            out.append(
                ListedFile(
                    String("gs://") + parts[0] + "/" + o.key,
                    o.size,
                    t.or_else(0),
                    Bool(t),
                    _under(o.key, parts[1], dir),
                )
            )
        return out^
    raise Error(
        "iceberg: remove_orphan_files cannot list "
        + target
        + ": only local, S3 and GCS listings carry modification times"
    )


# ── the decision ────────────────────────────────────────────────────────────


def _dir_key(n: _Normal) -> String:
    """A normalized directory as a prefix string, ending in `/`."""
    var p = n.prefix() + n.path
    if not p.endswith("/"):
        p += "/"
    return p^


def _roots(
    io: FileIO,
    metadata: TableMetadata,
    options: OrphanOptions,
    mut result: OrphanResult,
    mut canon: _Canon,
) raises -> List[String]:
    """The directories to list (see the module doc), none inside another."""
    var wanted = List[String]()
    if len(options.locations) > 0:
        for k in range(len(options.locations)):
            wanted.append(options.locations[k])
    else:
        var loc = metadata.location
        while loc.endswith("/"):
            loc = substr(loc, 0, loc.byte_length() - 1)
        if loc == "":
            raise Error(
                "iceberg: remove_orphan_files: the table has no location"
            )
        wanted.append(loc + "/data")
        wanted.append(loc + "/metadata")
        var table_key = _dir_key(_normalize(io.resolve(loc), options, canon))
        var props = _write_path_properties()
        for p in range(len(props)):
            var v = metadata.property_(props[p], "")
            if v != "":
                var key = _dir_key(_normalize(io.resolve(v), options, canon))
                if key.startswith(table_key) or options.list_write_paths:
                    wanted.append(v)
                else:
                    result.skipped_locations.append(v)
    var keys = List[String]()
    for k in range(len(wanted)):
        keys.append(_dir_key(_normalize(io.resolve(wanted[k]), options, canon)))
    var out = List[String]()
    for k in range(len(wanted)):
        var inside = False
        for j in range(len(wanted)):
            if j == k:
                continue
            if keys[k].startswith(keys[j]) and (keys[k] != keys[j] or j < k):
                inside = True
        if not inside:
            out.append(wanted[k])
    return out^


def plan_orphan_files(
    io: FileIO,
    metadata: TableMetadata,
    metadata_location: String,
    options: OrphanOptions,
) raises -> OrphanResult:
    """Find the orphans; delete nothing. Raises in every case the module doc
    lists under "When it refuses"."""
    if (
        options.older_than_ms < MIN_ORPHAN_AGE_MS
        and not options.allow_short_older_than
    ):
        raise Error(
            "iceberg: remove_orphan_files: older_than_ms="
            + String(options.older_than_ms)
            + " is under a day; a commit in progress has files nothing"
            " references yet. Pass allow_short_older_than to insist."
        )
    if options.older_than_ms < 0:
        raise Error("iceberg: remove_orphan_files: older_than_ms is negative")
    var result = OrphanResult()
    result.dry_run = options.dry_run
    var cutoff = options.now_ms - options.older_than_ms
    var canon = _Canon()

    var roots = _roots(io, metadata, options, result, canon)
    var root_keys = List[String]()
    for k in range(len(roots)):
        root_keys.append(
            _dir_key(_normalize(io.resolve(roots[k]), options, canon))
        )

    # ── referenced, by normalized path ──────────────────────────────────────
    var refs = referenced_locations(io, metadata, metadata_location)
    result.referenced = len(refs)
    var by_path = Dict[String, List[String]]()
    var current_version = -1
    for k in range(len(refs)):
        var n = _normalize(io.resolve(refs[k]), options, canon)
        var v = _metadata_version(basename(n.path))
        if v > current_version:
            current_version = v
        if n.path not in by_path:
            by_path[n.path] = List[String]()
        by_path[n.path].append(n.prefix())
    var current = _normalize(io.resolve(metadata_location), options, canon)
    var current_listed = False
    var current_under_root = False
    var current_full = current.prefix() + current.path
    for k in range(len(root_keys)):
        if current_full.startswith(root_keys[k]):
            current_under_root = True

    # ── listed, one directory at a time ─────────────────────────────────────
    var conflicts = List[String]()
    var newer = List[String]()
    for r in range(len(roots)):
        result.locations.append(roots[r])
        var files = list_with_times(io, roots[r])
        result.listed += len(files)
        for k in range(len(files)):
            ref f = files[k]
            var n = _normalize(f.location, options, canon)
            var full = n.prefix() + n.path
            var relative = full
            if full.startswith(root_keys[r]):
                relative = substr(
                    full, root_keys[r].byte_length(), full.byte_length()
                )
            if _is_hidden(relative):
                result.kept_hidden += 1
                continue
            if n.path in by_path:
                var same = False
                ref prefixes = by_path[n.path]
                for j in range(len(prefixes)):
                    if prefixes[j] == n.prefix():
                        same = True
                if same:
                    result.matched += 1
                    if (
                        n.path == current.path
                        and n.prefix() == current.prefix()
                    ):
                        current_listed = True
                    continue
                if options.prefix_mismatch == PREFIX_MISMATCH_IGNORE:
                    result.kept_mismatch += 1
                    continue
                conflicts.append(
                    f.location + " (metadata has " + prefixes[0] + n.path + ")"
                )
                continue
            var name = basename(n.path)
            if _is_catalog_file(name):
                result.kept_protected += 1
                continue
            var version = _metadata_version(name)
            if version >= 0 and version > current_version:
                newer.append(f.location)
                continue
            if not f.has_mtime:
                result.kept_no_mtime += 1
                continue
            if f.mtime_ms >= cutoff:
                result.kept_recent += 1
                continue
            # The location it will be deleted by has to come back to this
            # very object.
            var via = _normalize(io.resolve(f.delete_as), options, canon)
            if (
                f.delete_as == ""
                or via.path != n.path
                or via.authority != n.authority
            ):
                raise Error(
                    "iceberg: remove_orphan_files: listed "
                    + f.location
                    + " but would delete it as '"
                    + f.delete_as
                    + "'. Nothing was deleted."
                )
            result.orphans.append(f.copy())
            result.orphan_bytes += f.size

    if len(conflicts) > 0:
        var msg = String(
            "iceberg: remove_orphan_files: "
            + String(len(conflicts))
            + " listed file(s) match a referenced file on path but not on"
            " scheme or authority; declare them equal (equal_schemes,"
            " equal_authorities) or use PREFIX_MISMATCH_IGNORE. Nothing was"
            " deleted. First: "
        )
        msg += conflicts[0]
        raise Error(msg)
    if len(newer) > 0:
        raise Error(
            "iceberg: remove_orphan_files: "
            + newer[0]
            + " is a later metadata version than the one loaded ("
            + metadata_location
            + "); the table changed since it was loaded, or was loaded from"
            " an old metadata file. Reload it and try again. Nothing was"
            " deleted."
        )
    if current_under_root and not current_listed:
        raise Error(
            "iceberg: remove_orphan_files: the current metadata file "
            + metadata_location
            + " lies under a listed directory but the listing did not match"
            " it, so locations are not being compared correctly. Nothing was"
            " deleted."
        )
    if result.matched == 0 and len(result.orphans) > 0 and len(refs) > 0:
        raise Error(
            "iceberg: remove_orphan_files: the listing matched none of the "
            + String(len(refs))
            + " referenced files, so locations are not being compared"
            " correctly. Nothing was deleted."
        )
    return result^


def delete_orphan_files(io: FileIO, mut result: OrphanResult):
    """Delete what `plan_orphan_files` found, recording what was deleted and
    what failed. Nothing happens on a dry run.

    Each is deleted by `delete_as`, its location as the caller would spell
    it, so the `FileIO` rebases it and picks its credentials once, as for any
    other file. One without (a key the store returned outside the prefix it
    was asked for) is not deleted.
    """
    if result.dry_run:
        return
    for k in range(len(result.orphans)):
        ref f = result.orphans[k]
        if f.delete_as == "":
            result.failed.append(f.location)
            result.failures.append(
                String("listed outside the directory asked for; not deleted")
            )
            continue
        try:
            io.delete(f.delete_as)
            result.deleted.append(f.location)
            result.deleted_bytes += f.size
        except e:
            result.failed.append(f.location)
            result.failures.append(String(e))


def remove_orphan_files(
    io: FileIO,
    metadata: TableMetadata,
    metadata_location: String,
    options: OrphanOptions,
) raises -> OrphanResult:
    """Find the files nothing in `metadata` references that are older than
    `options.older_than_ms`, and unless `options.dry_run` (the default),
    delete them. See the module doc for every rule; any doubt raises before
    anything is deleted."""
    var result = plan_orphan_files(io, metadata, metadata_location, options)
    delete_orphan_files(io, result)
    return result^
