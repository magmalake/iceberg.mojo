"""View metadata: the types, their validation, and the JSON files.

A view is a named query. Its metadata file (view spec, format version 1) holds
the schemas and versions the view has had, which version is current, and for
each version one SQL text per engine dialect:

```mojo
var view = read_view_metadata(io, "s3://b/db/v/metadata/00001-….gz.metadata.json")
for r in view.current_version().representations:
    if case .some(q) = r.sql():
        print(q.dialect, q.sql)
```

This is what iceberg-cpp 0.5.0 has for views, rule for rule, and like it no
more: no catalog here creates, loads, lists or replaces a view, and nothing
builds a new version or trims the history. The properties that govern those
(`version.history.num-entries`, `replace.drop-dialect.allowed`) are only read.

Reading is strict about shape (a missing or mistyped field, an integer that
does not fit, a repeated schema or version id, an invalid schema) and lenient
about references: a current version, or a version's schema, that is not in the
file is an error when it is asked for, not when the file is read. Two SQL texts
for one dialect are kept as they are. Fields the spec does not define are
dropped.

A representation of a type other than `sql` is remembered by its type only, so
metadata that has one can be read but not written: writing would lose it.
"""

from std.collections import Dict, Set
from std.utils import Variant

from deflate import gunzip, gzip

from .append import metadata_file_name
from .io import FileIO, join_path
from .json import (
    JSON_ARRAY,
    JSON_BOOL,
    JSON_INT,
    JSON_OBJECT,
    JSON_STRING,
    Json,
    json_quote,
    parse_json,
)
from .metadata import _string_map_json
from .schema import Schema
from .types import P_DOUBLE, P_FLOAT, P_UNKNOWN, TK_STRUCT


comptime VIEW_FORMAT_VERSION = 1
"""The one view format version there is."""

comptime SQL_REPRESENTATION_TYPE = String("sql")

comptime VERSION_HISTORY_SIZE = String("version.history.num-entries")
comptime DEFAULT_VERSION_HISTORY_SIZE = 10
comptime REPLACE_DROP_DIALECT_ALLOWED = String("replace.drop-dialect.allowed")
comptime VIEW_METADATA_COMPRESSION = String("write.metadata.compression-codec")
comptime DEFAULT_VIEW_METADATA_COMPRESSION = String("gzip")
comptime VIEW_WRITE_METADATA_LOCATION = String("write.metadata.path")
comptime VIEW_COMMENT = String("comment")

comptime _METADATA_SUFFIX = String(".metadata.json")
comptime _GZIP_SUFFIX = String(".gz.metadata.json")
comptime _OLD_GZIP_SUFFIX = String(".metadata.json.gz")

comptime _MAX_JSON_DEPTH = 200
comptime _INT32_MAX = Int64(2147483647)
comptime _INT32_MIN = Int64(-2147483648)


# ── representations ─────────────────────────────────────────────────────────
@fieldwise_init
struct SqlViewRepresentation(Equatable, ImplicitlyCopyable, Movable):
    """The view's query in one engine's SQL."""

    var sql: String
    var dialect: String
    """The engine the SQL is written for, such as `spark` or `trino`."""


@fieldwise_init
struct UnknownViewRepresentation(Equatable, ImplicitlyCopyable, Movable):
    """A representation of a type this build does not know: its type only."""

    var type: String


struct ViewRepresentation(Copyable, Equatable, Movable):
    """One way a version's query is written down: SQL, or a type unknown here.
    """

    var _value: Variant[SqlViewRepresentation, UnknownViewRepresentation]

    @implicit
    def __init__(out self, var value: SqlViewRepresentation):
        self._value = value^

    @implicit
    def __init__(out self, var value: UnknownViewRepresentation):
        self._value = value^

    def sql(self) -> Optional[SqlViewRepresentation]:
        """The SQL representation, or `None` if this is not one."""
        if self._value.isa[SqlViewRepresentation]():
            return self._value[SqlViewRepresentation].copy()
        return None

    def type(self) -> String:
        """`sql`, or the unknown type's name."""
        if self._value.isa[SqlViewRepresentation]():
            return SQL_REPRESENTATION_TYPE
        return self._value[UnknownViewRepresentation].type

    def __eq__(self, other: Self) -> Bool:
        if self._value.isa[SqlViewRepresentation]():
            return (
                other._value.isa[SqlViewRepresentation]()
                and self._value[SqlViewRepresentation]
                == other._value[SqlViewRepresentation]
            )
        return (
            other._value.isa[UnknownViewRepresentation]()
            and self._value[UnknownViewRepresentation]
            == other._value[UnknownViewRepresentation]
        )

    @staticmethod
    def from_json(doc: Json, i: Int) raises -> Self:
        _require_object(doc, i, "view representation")
        var type = _string(doc, i, "type")
        if is_sql_representation_type(type):
            return SqlViewRepresentation(
                _string(doc, i, "sql"), _string(doc, i, "dialect")
            )
        return UnknownViewRepresentation(_ascii_lower(type))

    def to_json(self) raises -> String:
        """Raises for an unknown type, whose content was not kept."""
        guard case .some(q) = self.sql() else:
            raise Error(
                "iceberg: cannot serialize unsupported view representation: "
                + self.type()
            )
        return (
            '{"type":"sql","sql":'
            + json_quote(q.sql)
            + ',"dialect":'
            + json_quote(q.dialect)
            + "}"
        )


def is_sql_representation_type(type: String) -> Bool:
    """Whether a representation's `type` means SQL: `sql`, in any ASCII case."""
    return _ascii_lower(type) == SQL_REPRESENTATION_TYPE


# ── versions and history ────────────────────────────────────────────────────
struct ViewVersion(Copyable, Equatable, Movable):
    """The view's definition at one point in time. Never changed once made."""

    var version_id: Int
    var schema_id: Int
    var timestamp_ms: Int64
    """When the version was created."""
    var summary: Dict[String, String]
    """About the version, such as `engine-name` and `engine-version`."""
    var representations: List[ViewRepresentation]
    var default_catalog: Optional[String]
    """The catalog of a table the query names without one. `None` is the
    catalog the view is in."""
    var default_namespace: List[String]
    """The namespace of a table the query names without one."""

    def __init__(
        out self,
        version_id: Int = 0,
        schema_id: Int = 0,
        timestamp_ms: Int64 = 0,
        var summary: Dict[String, String] = Dict[String, String](),
        var representations: List[ViewRepresentation] = List[
            ViewRepresentation
        ](),
        var default_catalog: Optional[String] = None,
        var default_namespace: List[String] = List[String](),
    ):
        self.version_id = version_id
        self.schema_id = schema_id
        self.timestamp_ms = timestamp_ms
        self.summary = summary^
        self.representations = representations^
        self.default_catalog = default_catalog^
        self.default_namespace = default_namespace^

    def __eq__(self, other: Self) -> Bool:
        return (
            self.version_id == other.version_id
            and self.schema_id == other.schema_id
            and self.timestamp_ms == other.timestamp_ms
            and self.summary == other.summary
            and self.representations == other.representations
            and self.default_catalog == other.default_catalog
            and self.default_namespace == other.default_namespace
        )

    @staticmethod
    def from_json(doc: Json, i: Int) raises -> Self:
        _require_object(doc, i, "view version")
        var v = Self(
            _int32(doc, i, "version-id"),
            _int32(doc, i, "schema-id"),
            _int64(doc, i, "timestamp-ms"),
        )
        _ = _field(doc, i, "summary")
        v.summary = _string_map(doc, i, "summary")
        var reprs = _array(doc, i, "representations")
        for k in range(doc.size(reprs)):
            v.representations.append(
                ViewRepresentation.from_json(doc, doc.at(reprs, k))
            )
        if not doc.is_null(doc.get(i, "default-catalog")):
            v.default_catalog = _string(doc, i, "default-catalog")
        var levels = _array(doc, i, "default-namespace")
        for k in range(doc.size(levels)):
            var level = doc.at(levels, k)
            if doc.kind(level) != JSON_STRING:
                raise Error("iceberg: 'default-namespace' must hold strings")
            var name = doc.as_string(level)
            if "\0" in name:
                raise Error("iceberg: 'default-namespace' must not contain NUL")
            v.default_namespace.append(name^)
        return v^

    def to_json(self) raises -> String:
        var out = String('{"version-id":') + String(self.version_id)
        out += ',"timestamp-ms":' + String(self.timestamp_ms)
        out += ',"schema-id":' + String(self.schema_id)
        out += ',"summary":' + _string_map_json(self.summary)
        if case .some(catalog) = self.default_catalog:
            out += ',"default-catalog":' + json_quote(catalog)
        out += ',"default-namespace":['
        for k in range(len(self.default_namespace)):
            out += "," if k > 0 else ""
            out += json_quote(self.default_namespace[k])
        out += '],"representations":['
        for k in range(len(self.representations)):
            out += "," if k > 0 else ""
            out += self.representations[k].to_json()
        out += "]}"
        return out^


@fieldwise_init
struct ViewHistoryEntry(Copyable, Equatable, Movable):
    """One change of the current version. Rolling back adds another entry."""

    var timestamp_ms: Int64
    var version_id: Int

    @staticmethod
    def from_json(doc: Json, i: Int) raises -> Self:
        _require_object(doc, i, "view history entry")
        return Self(
            _int64(doc, i, "timestamp-ms"), _int32(doc, i, "version-id")
        )

    def to_json(self) -> String:
        return (
            '{"timestamp-ms":'
            + String(self.timestamp_ms)
            + ',"version-id":'
            + String(self.version_id)
            + "}"
        )


# ── properties ──────────────────────────────────────────────────────────────
struct ViewProperties(Copyable, Equatable, Movable):
    """A view's properties: a string map, with typed reads of the known ones.

    `configs` is what is in the file; a default never gets into it.
    """

    var configs: Dict[String, String]

    @implicit
    def __init__(
        out self, var configs: Dict[String, String] = Dict[String, String]()
    ):
        self.configs = configs^

    def __eq__(self, other: Self) -> Bool:
        return self.configs == other.configs

    def version_history_size(self) raises -> Int:
        """`version.history.num-entries`: how many versions to keep. Raises
        if it is not a 32-bit integer."""
        guard case .some(text) = self.configs.get(VERSION_HISTORY_SIZE) else:
            return DEFAULT_VERSION_HISTORY_SIZE
        try:
            var n = Int(text)
            if Int64(n) >= _INT32_MIN and Int64(n) <= _INT32_MAX:
                return n
        except:
            pass
        raise Error(
            "iceberg: "
            + VERSION_HISTORY_SIZE
            + " is not a 32-bit integer: '"
            + text
            + "'"
        )

    def replace_drop_dialect_allowed(self) -> Bool:
        """`replace.drop-dialect.allowed`: whether replacing the view may lose
        a dialect it had. Anything but `true` is false."""
        return (
            _ascii_lower(self._get(REPLACE_DROP_DIALECT_ALLOWED, "false"))
            == "true"
        )

    def metadata_compression(self) -> String:
        """`write.metadata.compression-codec`: `gzip` or `none`."""
        return self._get(
            VIEW_METADATA_COMPRESSION, DEFAULT_VIEW_METADATA_COMPRESSION
        )

    def write_metadata_location(self) -> String:
        """`write.metadata.path`: the directory for metadata files; `""` is
        `metadata` under the view's location."""
        return self._get(VIEW_WRITE_METADATA_LOCATION, "")

    def comment(self) -> String:
        return self._get(VIEW_COMMENT, "")

    def _get(self, key: String, dflt: String) -> String:
        return self.configs.get(key).or_else(dflt)


# ── the metadata ────────────────────────────────────────────────────────────
struct ViewMetadata(Copyable, Equatable, Movable):
    """A parsed view metadata file."""

    var format_version: Int
    var view_uuid: String
    var location: String
    var schemas: List[Schema]
    var current_version_id: Int
    var versions: List[ViewVersion]
    var version_log: List[ViewHistoryEntry]
    var properties: ViewProperties

    def __init__(out self):
        self.format_version = VIEW_FORMAT_VERSION
        self.view_uuid = String("")
        self.location = String("")
        self.schemas = []
        self.current_version_id = -1
        self.versions = []
        self.version_log = []
        self.properties = ViewProperties()

    def __eq__(self, other: Self) -> Bool:
        if len(self.schemas) != len(other.schemas):
            return False
        for k in range(len(self.schemas)):
            # A schema's JSON is everything it has.
            if self.schemas[k].to_json() != other.schemas[k].to_json():
                return False
        return (
            self.format_version == other.format_version
            and self.view_uuid == other.view_uuid
            and self.location == other.location
            and self.current_version_id == other.current_version_id
            and self.versions == other.versions
            and self.version_log == other.version_log
            and self.properties == other.properties
        )

    def validate(self) raises:
        """Raise unless the format version is 1, schema and version ids are
        unique, and each schema has unique field ids and names, no required
        field of type `unknown`, and identifier fields that can be ones.

        References to a version or schema that is not there, and two SQL texts
        for one dialect, are allowed: existing files have them.
        """
        if self.format_version != VIEW_FORMAT_VERSION:
            raise Error(
                "iceberg: unsupported view format version: "
                + String(self.format_version)
            )
        var ids = Set[Int]()
        for schema in self.schemas:
            if schema.schema_id in ids:
                raise Error(
                    "iceberg: duplicate view schema id: "
                    + String(schema.schema_id)
                )
            ids.add(schema.schema_id)
            try:
                _validate_schema(schema)
            except e:
                raise Error(
                    "iceberg: invalid view schema "
                    + String(schema.schema_id)
                    + ": "
                    + String(e)
                )
        ids = Set[Int]()
        for version in self.versions:
            if version.version_id in ids:
                raise Error(
                    "iceberg: duplicate view version id: "
                    + String(version.version_id)
                )
            ids.add(version.version_id)

    def current_version(self) raises -> ViewVersion:
        return self.version_by_id(self.current_version_id)

    def version_by_id(self, id: Int) raises -> ViewVersion:
        for version in self.versions:
            if version.version_id == id:
                return version.copy()
        raise Error("iceberg: no view version with id " + String(id))

    def current_schema(self) raises -> Schema:
        """The schema of the current version."""
        return self.schema_by_id(self.current_version().schema_id)

    def schema_by_id(self, id: Int) raises -> Schema:
        for schema in self.schemas:
            if schema.schema_id == id:
                return schema.copy()
        raise Error("iceberg: no view schema with id " + String(id))

    # ── JSON ───────────────────────────────────────────────────────────────
    @staticmethod
    def parse(text: String) raises -> Self:
        _check_depth(text)
        var doc = parse_json(text)
        return Self.from_json(doc, doc.root)

    @staticmethod
    def from_json(doc: Json, i: Int) raises -> Self:
        """Parse and `validate`."""
        _require_object(doc, i, "view metadata")
        var m = Self()
        m.format_version = _int32(doc, i, "format-version")
        if m.format_version != VIEW_FORMAT_VERSION:
            raise Error(
                "iceberg: unsupported view format version: "
                + String(m.format_version)
            )
        m.view_uuid = _string(doc, i, "view-uuid")
        m.location = _string(doc, i, "location")
        m.current_version_id = _int32(doc, i, "current-version-id")
        var schemas = _array(doc, i, "schemas")
        for k in range(doc.size(schemas)):
            var s = doc.at(schemas, k)
            _check_schema_json(doc, s)
            m.schemas.append(Schema.from_json(doc, s))
        var versions = _array(doc, i, "versions")
        for k in range(doc.size(versions)):
            m.versions.append(ViewVersion.from_json(doc, doc.at(versions, k)))
        var log = _array(doc, i, "version-log")
        for k in range(doc.size(log)):
            m.version_log.append(
                ViewHistoryEntry.from_json(doc, doc.at(log, k))
            )
        m.properties = ViewProperties(_string_map(doc, i, "properties"))
        m.validate()
        return m^

    def to_json(self) raises -> String:
        """Raises if a version, current or not, has a representation of an
        unknown type."""
        var out = String('{"view-uuid":') + json_quote(self.view_uuid)
        out += ',"format-version":' + String(self.format_version)
        out += ',"location":' + json_quote(self.location)
        if len(self.properties.configs) > 0:
            out += ',"properties":' + _string_map_json(self.properties.configs)
        out += ',"schemas":['
        for k in range(len(self.schemas)):
            out += "," if k > 0 else ""
            out += self.schemas[k].to_json()
        out += '],"current-version-id":' + String(self.current_version_id)
        out += ',"versions":['
        for k in range(len(self.versions)):
            out += "," if k > 0 else ""
            out += self.versions[k].to_json()
        out += '],"version-log":['
        for k in range(len(self.version_log)):
            out += "," if k > 0 else ""
            out += self.version_log[k].to_json()
        out += "]}"
        return out^


# ── files ───────────────────────────────────────────────────────────────────
def new_view_metadata_location(
    metadata: ViewMetadata, version: Int
) raises -> String:
    """A fresh location for the view's metadata file number `version`:
    `00001-<uuid>.gz.metadata.json`, in `write.metadata.path` or else in
    `metadata` under the view's location. The name carries the codec, so it is
    `.metadata.json` when `write.metadata.compression-codec` is `none`.
    """
    var codec = metadata.properties.metadata_compression()
    var name = metadata_file_name(version)
    if _ascii_lower(codec) == "gzip":
        name = String(name.removesuffix(_METADATA_SUFFIX)) + _GZIP_SUFFIX
    elif _ascii_lower(codec) != "none":
        raise Error("iceberg: unknown metadata compression codec: " + codec)
    var directory = metadata.properties.write_metadata_location()
    if directory == "":
        directory = join_path(metadata.location, "metadata")
    return join_path(directory, name)


def read_view_metadata(io: FileIO, location: String) raises -> ViewMetadata:
    """Read one view metadata file, un-gzipping it if its name says so."""
    var data = io.read_all(location)
    if _is_gzip_name(location):
        data = gunzip(Span(data))
    return ViewMetadata.parse(String(from_utf8=Span(data)))


def write_view_metadata(
    io: FileIO, metadata: ViewMetadata, location: String
) raises:
    """Validate the metadata and write it to a new file, gzipped if the name
    says so; `new_view_metadata_location` makes such a name. Raises if the file
    exists, as far as the storage can tell (see `FileIO.write_new`).
    """
    var gzipped = _is_gzip_name(location)
    metadata.validate()
    var text = metadata.to_json()
    if gzipped:
        io.write_new(location, gzip(text.as_bytes()))
    else:
        io.write_new(location, text.as_bytes())


def _is_gzip_name(location: String) raises -> Bool:
    if location.endswith(_GZIP_SUFFIX) or location.endswith(_OLD_GZIP_SUFFIX):
        return True
    if location.endswith(_METADATA_SUFFIX):
        return False
    raise Error("iceberg: not a metadata file name: " + location)


# ── schema rules ────────────────────────────────────────────────────────────
def _validate_schema(schema: Schema) raises:
    var ids = Set[Int]()
    var names = Set[String]()
    for f in schema.flat:
        if f.id in ids:
            raise Error("duplicate field id: " + String(f.id))
        ids.add(f.id)
        if f.name in names:
            raise Error("duplicate field name: " + f.name)
        names.add(f.name)
        if (
            f.required
            and schema.store.is_primitive(f.type)
            and schema.store.prim(f.type) == P_UNKNOWN
        ):
            raise Error("unknown type field '" + f.name + "' must be optional")
    for id in schema.identifier_field_ids:
        _validate_identifier_field(schema, id)


def _validate_identifier_field(schema: Schema, id: Int) raises:
    var why = String("")
    var at = schema.find_index(id)
    if at < 0:
        why = "field does not exist"
    else:
        ref f = schema.flat[at]
        if not schema.store.is_primitive(f.type) or schema.store.is_variant(
            f.type
        ):
            why = "not a primitive type field"
        elif not f.required:
            why = "not a required field"
        elif (
            schema.store.prim(f.type) == P_FLOAT
            or schema.store.prim(f.type) == P_DOUBLE
        ):
            why = "must not be float or double field"
        var up = f.parent
        while up >= 0 and why == "":
            ref p = schema.flat[up]
            if schema.store.kind(p.type) != TK_STRUCT or not p.required:
                why = "must not be nested in '" + p.name + "'"
            up = p.parent
    if why != "":
        raise Error(
            "cannot use field " + String(id) + " as an identifier field: " + why
        )


def _check_schema_json(doc: Json, i: Int) raises:
    """The shape `Schema.from_json` takes for granted."""
    _require_object(doc, i, "view schema")
    if _string(doc, i, "type") != "struct":
        raise Error("iceberg: a view schema must be a struct")
    if not doc.is_null(doc.get(i, "schema-id")):
        _ = _int32(doc, i, "schema-id")
    if not doc.is_null(doc.get(i, "identifier-field-ids")):
        var ids = _array(doc, i, "identifier-field-ids")
        for k in range(doc.size(ids)):
            _ = _as_int32(doc, doc.at(ids, k), "identifier-field-ids")
    _check_type_json(doc, i)


def _check_type_json(doc: Json, i: Int) raises:
    if doc.kind(i) == JSON_STRING:
        return
    _require_object(doc, i, "type")
    match _string(doc, i, "type"):
        case "struct":
            var fields = _array(doc, i, "fields")
            for k in range(doc.size(fields)):
                var f = doc.at(fields, k)
                _require_object(doc, f, "field")
                _ = _int32(doc, f, "id")
                _ = _string(doc, f, "name")
                _require_bool(doc, f, "required")
                _check_type_json(doc, _field(doc, f, "type"))
        case "list":
            _ = _int32(doc, i, "element-id")
            _require_bool(doc, i, "element-required")
            _check_type_json(doc, _field(doc, i, "element"))
        case "map":
            _ = _int32(doc, i, "key-id")
            _ = _int32(doc, i, "value-id")
            _require_bool(doc, i, "value-required")
            _check_type_json(doc, _field(doc, i, "key"))
            _check_type_json(doc, _field(doc, i, "value"))
        case _:
            pass


# ── strict JSON reads ───────────────────────────────────────────────────────
# `Json`'s own accessors convert ("1" and 1.5 are integers to `as_int`), and
# skip what they do not expect. These do neither.
def _check_depth(text: String) raises:
    """Refuse nesting deep enough to overflow the parser's stack."""
    var depth = 0
    var in_string = False
    var escaped = False
    for b in text.as_bytes():
        if escaped:
            escaped = False
        elif in_string:
            escaped = b == UInt8(ord("\\"))
            in_string = b != UInt8(ord('"'))
        elif b == UInt8(ord('"')):
            in_string = True
        elif b == UInt8(ord("{")) or b == UInt8(ord("[")):
            depth += 1
            if depth > _MAX_JSON_DEPTH:
                raise Error(
                    "iceberg: JSON nested deeper than "
                    + String(_MAX_JSON_DEPTH)
                )
        elif b == UInt8(ord("}")) or b == UInt8(ord("]")):
            depth -= 1


def _require_object(doc: Json, i: Int, what: String) raises:
    if doc.kind(i) != JSON_OBJECT:
        raise Error("iceberg: " + what + " must be a JSON object")


def _field(doc: Json, i: Int, key: String) raises -> Int:
    var j = doc.get(i, key)
    if doc.is_null(j):
        raise Error("iceberg: missing '" + key + "'")
    return j


def _array(doc: Json, i: Int, key: String) raises -> Int:
    var j = _field(doc, i, key)
    if doc.kind(j) != JSON_ARRAY:
        raise Error("iceberg: '" + key + "' must be an array")
    return j


def _string(doc: Json, i: Int, key: String) raises -> String:
    var j = _field(doc, i, key)
    if doc.kind(j) != JSON_STRING:
        raise Error("iceberg: '" + key + "' must be a string")
    return doc.as_string(j)


def _require_bool(doc: Json, i: Int, key: String) raises:
    if doc.kind(_field(doc, i, key)) != JSON_BOOL:
        raise Error("iceberg: '" + key + "' must be a boolean")


def _as_int64(doc: Json, j: Int, key: String) raises -> Int64:
    if doc.kind(j) != JSON_INT:
        raise Error("iceberg: '" + key + "' must be an integer")
    if doc.nodes[j].s != "":
        raise Error("iceberg: '" + key + "' is out of range")
    return doc.as_int(j)


def _as_int32(doc: Json, j: Int, key: String) raises -> Int:
    var v = _as_int64(doc, j, key)
    if v < _INT32_MIN or v > _INT32_MAX:
        raise Error("iceberg: '" + key + "' is out of range")
    return Int(v)


def _int64(doc: Json, i: Int, key: String) raises -> Int64:
    return _as_int64(doc, _field(doc, i, key), key)


def _int32(doc: Json, i: Int, key: String) raises -> Int:
    return _as_int32(doc, _field(doc, i, key), key)


def _string_map(doc: Json, i: Int, key: String) raises -> Dict[String, String]:
    """An object of strings; empty when absent, an error when null."""
    var out = Dict[String, String]()
    if not doc.has(i, key):
        return out^
    var j = _field(doc, i, key)
    _require_object(doc, j, "'" + key + "'")
    for k in range(doc.size(j)):
        var v = doc.at(j, k)
        if doc.kind(v) != JSON_STRING:
            raise Error("iceberg: '" + key + "' must hold strings")
        out[doc.key_at(j, k)] = doc.as_string(v)
    return out^


def _ascii_lower(s: String) -> String:
    """`lower` would also fold letters outside ASCII."""
    var out = List[UInt8](capacity=s.byte_length())
    for b in s.as_bytes():
        out.append(b + 32 if b >= 65 and b <= 90 else b)
    return String(StringSpan(unsafe_from_utf8=Span(out)))
