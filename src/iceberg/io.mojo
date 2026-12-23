"""File access: locations in, bytes out — over local files, S3, GCS, Azure or
plain HTTP.

Iceberg metadata stores **absolute** locations — a manifest list names its
manifests by full URI, a manifest names its data files by full URI. That is
fine in place and awkward everywhere else: a table copied to another path, a
warehouse mounted somewhere new, or a test fixture checked into a repo all need
those locations redirected without touching the metadata. `FileIO` therefore
resolves every location through an ordered list of prefix rewrites before
opening it. `FileIO.local()` does none; `rebase(old, new)` adds one.

The backends come from [objectstore.mojo](https://github.com/magmalake/objectstore.mojo):
`FileIOResolver` picks one by URI scheme, configures it from Iceberg property
names (`s3.endpoint`, `s3.access-key-id`, `gcs.oauth2.token`,
`adls.sas-token.<account>`, …) and from the `storage-credentials` a REST
catalog vends, and falls back to the `AWS_*` environment. Everything above this
line only ever sees a location and a byte range.

`InputFile` is objectstore's trait, a superset of the one this module used to
declare: `location`, `exists`, `read_all` as before, plus `length` and
`read_range`, which is what a Parquet reader needs in order to fetch a footer
without downloading the whole file.
"""

from std.collections import Dict
from std.memory import ArcPointer
from std.os import listdir
from std.os.path import exists as path_exists

from objectstore.fileio import (
    AnyInputFile,
    FileIOResolver,
)
from objectstore.fileio import AnyOutputFile
from objectstore.aio import ReadRangesMany
from objectstore.ranges import ByteRange

from .json import substr


comptime FILE_SCHEME = String("file://")


struct IOCounts(Copyable, Defaultable, Movable, Writable):
    """Requests a `FileIO` (and every copy of it) has made, by kind.

    One whole-file read, one ranged read, one existence check and one listing
    are each one request on object storage, which is the cost that matters
    there. `read_all_many` counts each file it reads.
    """

    var reads: Int
    var ranged_reads: Int
    var exists: Int
    var lists: Int
    var writes: Int
    var deletes: Int
    var bytes_read: Int

    def __init__(out self):
        self.reads = 0
        self.ranged_reads = 0
        self.exists = 0
        self.lists = 0
        self.writes = 0
        self.deletes = 0
        self.bytes_read = 0

    def requests(self) -> Int:
        return (
            self.reads
            + self.ranged_reads
            + self.exists
            + self.lists
            + self.writes
            + self.deletes
        )

    def write_to(self, mut writer: Some[Writer]):
        writer.write(
            "reads=",
            self.reads,
            " ranged=",
            self.ranged_reads,
            " exists=",
            self.exists,
            " lists=",
            self.lists,
            " writes=",
            self.writes,
            " deletes=",
            self.deletes,
            " bytes=",
            self.bytes_read,
        )


def strip_scheme(location: String) -> String:
    """`file:///a/b` -> `/a/b`. Other schemes are returned unchanged."""
    if location.startswith(FILE_SCHEME):
        return substr(
            location, FILE_SCHEME.byte_length(), location.byte_length()
        )
    return location


def is_local_location(location: String) -> Bool:
    """True when this location names an ordinary filesystem path."""
    var i = location.find("://").or_else(-1)
    if i < 0:
        return True
    return location.startswith(FILE_SCHEME)


def _listed_spelling(location: String) -> String:
    """`location` with its scheme spelled the way a listing spells it back:
    `s3a://` and `s3n://` as `s3://`, `gcs://` as `gs://`. A store lists its
    keys under one scheme whichever equivalent one it was asked with, so a
    key is compared with the prefix it was listed under only after both have
    been through this (#135)."""
    if location.startswith("s3a://") or location.startswith("s3n://"):
        return "s3://" + substr(location, 6, location.byte_length())
    if location.startswith("gcs://"):
        return "gs://" + substr(location, 6, location.byte_length())
    return location


struct FileIO(Copyable, Movable):
    """Resolves Iceberg locations to bytes.

    Rewrites are applied in the order they were added; the first prefix that
    matches wins. Properties and vended credentials configure the object-store
    backends, and are ignored for `file://`.
    """

    var resolver: FileIOResolver
    var base_location: String
    """The table's own location, used to resolve *relative* locations.

    Format v4 allows a table to store locations relative to the table root so
    that a warehouse can be moved without rewriting metadata. Absolute
    locations — anything with a scheme or a leading `/` — are untouched.
    """
    var _counts: ArcPointer[IOCounts]
    """Shared by every copy, so a table's reads add up wherever they happen."""

    def __init__(out self):
        self.resolver = FileIOResolver()
        self.base_location = ""
        self._counts = ArcPointer(IOCounts())

    def __init__(out self, var resolver: FileIOResolver):
        self.resolver = resolver^
        self.base_location = ""
        self._counts = ArcPointer(IOCounts())

    # ── accounting ─────────────────────────────────────────────────────────
    def counts(self) -> IOCounts:
        """What this `FileIO` and its copies have requested so far."""
        return self._counts[].copy()

    def reset_counts(self):
        self._counts[] = IOCounts()

    @staticmethod
    def local() -> Self:
        return Self()

    @staticmethod
    def with_properties(var properties: Dict[String, String]) -> Self:
        return Self(FileIOResolver(properties^))

    # ── configuration ──────────────────────────────────────────────────────
    def rebase(mut self, var old_prefix: String, var new_prefix: String):
        """Redirect every location under `old_prefix` to `new_prefix`."""
        self.resolver.rebase(old_prefix^, new_prefix^)

    def with_base(mut self, var location: String):
        """Set the table root that relative locations resolve against."""
        var b = location^
        while b.endswith("/"):
            b = substr(b, 0, b.byte_length() - 1)
        self.base_location = b^

    def set(mut self, var key: String, var value: String):
        """Set one storage property, using Iceberg's own property names."""
        self.resolver.set(key^, value^)

    def add_storage_credential(
        mut self, var prefix: String, var config: Dict[String, String]
    ):
        """Absorb one `storage-credentials` entry from a `loadTable` response.
        """
        self.resolver.add_storage_credential(prefix^, config^)

    def properties_for(self, location: String) -> Dict[String, String]:
        return self.resolver.properties_for(self.absolute(location))

    # ── resolution ─────────────────────────────────────────────────────────
    def resolve(self, location: String) -> String:
        """The location this one should actually be read from.

        Local locations come back as bare filesystem paths, which is what the
        callers that hand a path to `open()` or `listdir()` expect; every other
        scheme comes back as a URI.
        """
        var target = self.resolver.resolve(self.absolute(location))
        if is_local_location(target):
            return strip_scheme(target)
        return target^

    def absolute(self, location: String) -> String:
        """A relative location joined to the table root; anything else as is."""
        if self.base_location == "":
            return location
        if "://" in location or location.startswith("/"):
            return location
        return self.base_location + "/" + location

    def local_path(self, location: String) raises -> String:
        """The filesystem path for a location that must be local."""
        var target = self.resolve(location)
        if not is_local_location(target):
            raise Error("iceberg: '" + target + "' is not a local path")
        return target^

    def is_local(self, location: String) -> Bool:
        return is_local_location(self.resolver.resolve(location))

    # ── reading ────────────────────────────────────────────────────────────
    def new_input(self, location: String) raises -> AnyInputFile:
        return self.resolver.new_input(self.absolute(location))

    def read_all(self, location: String) raises -> List[UInt8]:
        var data = self.resolver.new_input(self.absolute(location)).read_all()
        self._counts[].reads += 1
        self._counts[].bytes_read += len(data)
        return data^

    def read_range(
        self, location: String, offset: Int, length: Int
    ) raises -> List[UInt8]:
        self._counts[].ranged_reads += 1
        self._counts[].bytes_read += length
        return self.resolver.new_input(self.absolute(location)).read_range(
            offset, length
        )

    def _count_ranges(self, ranges: List[ByteRange]):
        """What was asked for: coalescing may fetch the gaps too, in fewer
        requests."""
        self._counts[].ranged_reads += len(ranges)
        for ref r in ranges:
            self._counts[].bytes_read += r.length

    def read_ranges(
        self, location: String, ranges: List[ByteRange]
    ) raises -> List[List[UInt8]]:
        """Several ranges of one file, in order. On object storage nearby
        ranges are coalesced and the rest fetched at once."""
        self._count_ranges(ranges)
        return self.resolver.new_input(self.absolute(location)).read_ranges(
            ranges
        )

    def read_ranges_many(
        self, locations: List[String], ranges: List[List[ByteRange]]
    ) raises -> List[List[List[UInt8]]]:
        """`ranges[i]` of `locations[i]` for every `i`; on S3 every file's
        ranges are fetched in one batch."""
        var abs = List[String](capacity=len(locations))
        for ref loc in locations:
            abs.append(self.absolute(loc))
        for ref r in ranges:
            self._count_ranges(r)
        return self.resolver.read_ranges_many(abs, ranges)

    def read_ranges_many_async(
        self, locations: List[String], ranges: List[List[ByteRange]]
    ) raises -> ReadRangesMany:
        """`read_ranges_many` as an evloop future (`objectstore.aio`), for a
        caller inside an evloop task; `evloop.block_on` runs it from plain
        code."""
        var abs = List[String](capacity=len(locations))
        for ref loc in locations:
            abs.append(self.absolute(loc))
        for ref r in ranges:
            self._count_ranges(r)
        return ReadRangesMany(self.resolver, abs^, ranges.copy())

    def read_all_many(
        self, locations: List[String]
    ) raises -> List[List[UInt8]]:
        """Several whole files, in order; on S3 fetched at once."""
        var abs = List[String](capacity=len(locations))
        for ref loc in locations:
            abs.append(self.absolute(loc))
        var out = self.resolver.read_all_many(abs)
        self._counts[].reads += len(out)
        for ref d in out:
            self._counts[].bytes_read += len(d)
        return out^

    def length(self, location: String) raises -> Int:
        return self.resolver.new_input(self.absolute(location)).length()

    def read_text(self, location: String) raises -> String:
        var raw = self.read_all(location)
        return String(StringSpan(unsafe_from_utf8=Span(raw)))

    def exists(self, location: String) -> Bool:
        self._counts[].exists += 1
        try:
            return self.resolver.new_input(self.absolute(location)).exists()
        except:
            return False

    # ── writing ────────────────────────────────────────────────────────────
    def new_output(self, location: String) raises -> AnyOutputFile:
        return self.resolver.new_output(self.absolute(location))

    def write_all(self, location: String, data: Span[UInt8, _]) raises:
        """Overwrite `location` with `data`, creating parents as needed."""
        self._counts[].writes += 1
        self.resolver.new_output(self.absolute(location)).overwrite(data)

    def write_new(self, location: String, data: Span[UInt8, _]) raises:
        """Write `location`, failing if something is already there.

        This is the primitive an optimistic commit needs: two writers racing on
        the same metadata version must not both believe they won. Only a local
        filesystem really provides it — S3 has no atomic create, which the spec
        itself calls out — so `FilesystemCatalog` refuses to commit over an
        object store without being told to.
        """
        self._counts[].writes += 1
        self.resolver.new_output(self.absolute(location)).create(data)

    def write_text(self, location: String, text: String) raises:
        self.write_all(location, text.as_bytes())

    def delete(self, location: String) raises:
        """Remove one object. A missing one is not an error.

        The location is resolved to a bare filesystem path first when it is
        local: `list()` hands back `file://` plus whatever path it was given,
        and `file://build/x` is not a well-formed URI — a URI parser reads
        `build` as the host — so a *relative* local location has to lose its
        scheme before an object store's URI parsing gets hold of it.
        """
        self._counts[].deletes += 1
        var target = self.resolver.resolve(self.absolute(location))
        if is_local_location(target):
            target = strip_scheme(target)
        self.resolver.delete(target)

    # ── listing ────────────────────────────────────────────────────────────
    def list(self, prefix: String) raises -> List[String]:
        """Every location under `prefix`, as full URIs."""
        self._counts[].lists += 1
        return self.resolver.list(self.absolute(prefix))

    def list_names(self, directory: String) raises -> List[String]:
        """The immediate children of a directory, by name.

        Object stores have no directories, so the names are derived from the
        keys: everything under the prefix, cut at the first `/`, deduplicated.
        A local directory is listed directly.
        """
        var out = List[String]()
        var seen = Dict[String, Bool]()
        var prefix = directory
        while prefix.endswith("/"):
            prefix = substr(prefix, 0, prefix.byte_length() - 1)
        self._counts[].lists += 1
        var entries = self.resolver.list(self.absolute(prefix) + "/")
        var resolved = _listed_spelling(
            self.resolver.resolve(self.absolute(prefix))
        )
        while resolved.endswith("/"):
            resolved = substr(resolved, 0, resolved.byte_length() - 1)
        var cut = resolved.byte_length() + 1
        for k in range(len(entries)):
            var e = entries[k]
            # `list` returns local results as file:// URIs; compare on the
            # same footing as the resolved prefix.
            if is_local_location(e):
                e = strip_scheme(e)
            else:
                e = _listed_spelling(e)
            if not e.startswith(resolved) or e.byte_length() <= cut:
                continue
            var rest = substr(e, cut, e.byte_length())
            var slash = rest.find("/").or_else(-1)
            var name = rest if slash < 0 else substr(rest, 0, slash)
            if name not in seen:
                seen[name] = True
                out.append(name^)
        return out^

    def list_names_with_prefix(
        self, directory: String, name_prefix: String
    ) raises -> List[String]:
        """The files directly in `directory` whose names start with
        `name_prefix`.

        On object storage this is one `LIST` of that key prefix, so its cost
        does not grow with the number of other files in the directory, which
        is what lets a commit look for one metadata version without listing
        every version there is. A local directory is read directly.
        """
        var dir = directory
        while dir.endswith("/"):
            dir = substr(dir, 0, dir.byte_length() - 1)
        self._counts[].lists += 1
        var out = List[String]()
        var resolved = self.resolver.resolve(self.absolute(dir))
        if is_local_location(resolved):
            var path = strip_scheme(resolved)
            if not path_exists(path):
                return out^
            var names = listdir(path)
            for k in range(len(names)):
                if names[k].startswith(name_prefix):
                    out.append(names[k])
            return out^
        var entries = self.resolver.list(self.absolute(dir) + "/" + name_prefix)
        resolved = _listed_spelling(resolved)
        var cut = resolved.byte_length() + 1
        for k in range(len(entries)):
            var e = _listed_spelling(entries[k])
            if not e.startswith(resolved) or e.byte_length() <= cut:
                continue
            var rest = substr(e, cut, e.byte_length())
            if "/" not in rest and rest.startswith(name_prefix):
                out.append(rest^)
        return out^


# ── path helpers ────────────────────────────────────────────────────────────
def basename(path: String) -> String:
    var i = path.rfind("/").or_else(-1)
    if i < 0:
        return path
    return substr(path, i + 1, path.byte_length())


def dirname(path: String) -> String:
    var i = path.rfind("/").or_else(-1)
    if i < 0:
        return String(".")
    return substr(path, 0, i)


def join_path(a: String, b: String) -> String:
    if a == "":
        return b
    if a.endswith("/"):
        return a + b
    return a + "/" + b
