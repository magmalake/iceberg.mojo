"""View metadata. Run by `pixi run test` (tests/run_tests.sh).

The documents in `tests/fixtures/view` are the view spec's, Java's, Rust's and
PyIceberg's own (see its PROVENANCE.md). What each must do, and the malformed
variants below, follow iceberg-cpp 0.5.0's view tests.
"""

from std.os import makedirs
from std.testing import (
    TestSuite,
    assert_equal,
    assert_false,
    assert_not_equal,
    assert_raises,
    assert_true,
)

from iceberg.io import FileIO, basename
from iceberg.json import (
    JSON_ARRAY,
    JSON_OBJECT,
    Json,
    JsonNode,
    json_quote,
    parse_json,
)
from iceberg.schema import Schema
from iceberg.view import (
    SqlViewRepresentation,
    UnknownViewRepresentation,
    ViewHistoryEntry,
    ViewMetadata,
    ViewProperties,
    ViewRepresentation,
    ViewVersion,
    is_sql_representation_type,
    new_view_metadata_location,
    read_view_metadata,
    write_view_metadata,
)

comptime FIXTURES = String("tests/fixtures/view/")
comptime VALID = String("RustViewMetadataV1Valid")


def _fixture(name: String) raises -> String:
    return FileIO.local().read_text(FIXTURES + name + ".json")


def _canonical(doc: Json, i: Int) raises -> String:
    """JSON text with sorted keys, so two documents compare by content."""
    if doc.kind(i) == JSON_ARRAY:
        var out = String("[")
        for k in range(doc.size(i)):
            out += _canonical(doc, doc.at(i, k)) + ","
        return out + "]"
    if doc.kind(i) != JSON_OBJECT:
        return doc.dump(i)
    var keys = List[String]()
    for k in range(doc.size(i)):
        keys.append(doc.key_at(i, k))
    sort(keys)
    var out = String("{")
    for key in keys:
        out += json_quote(key) + ":" + _canonical(doc, doc.get(i, key)) + ","
    return out + "}"


def _assert_same_json(a: String, b: String, what: String = "") raises:
    var x = parse_json(a)
    var y = parse_json(b)
    assert_equal(_canonical(x, x.root), _canonical(y, y.root), what)


def _edit(text: String, path: String, raw: String = "") raises -> String:
    """`text` with the value at `path` (`/versions/0/schema-id`) replaced by
    the JSON `raw`, added if it was not there, or removed if `raw` is empty."""
    comptime HOLE = "raw-json-placeholder"
    var doc = parse_json(text)
    var parts = path.split("/")
    var at = doc.root
    for k in range(1, len(parts) - 1):
        var part = String(parts[k])
        at = doc.at(at, Int(part)) if doc.kind(at) == JSON_ARRAY else doc.get(
            at, part
        )
    var last = String(parts[len(parts) - 1])
    var is_array = doc.kind(at) == JSON_ARRAY
    var slot = Int(last) if is_array else doc.size(at)
    if not is_array:
        for k in range(doc.size(at)):
            if doc.key_at(at, k) == last:
                slot = k
    if raw == "":
        _ = doc.nodes[at].children.pop(slot)
        if not is_array:
            _ = doc.nodes[at].keys.pop(slot)
        return doc.dump_root()
    var hole = doc.add(JsonNode.string_(HOLE))
    if slot == doc.size(at):
        doc.nodes[at].children.append(hole)
        if not is_array:
            doc.nodes[at].keys.append(last)
    else:
        doc.nodes[at].children[slot] = hole
    return doc.dump_root().replace('"' + String(HOLE) + '"', raw)


def _refused(text: String, what: String, why: String = "") raises:
    """`text` must not parse, and must say so rather than crash."""
    try:
        _ = ViewMetadata.parse(text)
    except e:
        assert_true(
            why in String(e),
            what + ": expected '" + why + "', got " + String(e),
        )
        return
    raise Error("accepted: " + what)


def _round_trips(text: String, what: String) raises:
    var view = ViewMetadata.parse(text)
    _assert_same_json(view.to_json(), text, what)
    var again = ViewMetadata.parse(view.to_json())
    assert_true(again == view, what)
    assert_equal(again.to_json(), view.to_json(), what)


# ── whole documents ─────────────────────────────────────────────────────────
def test_spec_examples() raises:
    var first = ViewMetadata.parse(_fixture("SpecExample1"))
    assert_equal(first.view_uuid, "fa6506c3-7681-40c8-86dc-e36561f83385")
    assert_equal(first.location, "s3://bucket/warehouse/default.db/event_agg")
    assert_equal(first.format_version, 1)
    assert_equal(first.properties.comment(), "Daily event counts")
    var v = first.current_version()
    assert_equal(v.version_id, 1)
    assert_equal(v.timestamp_ms, 1573518431292)
    assert_equal(v.default_catalog.value(), "prod")
    assert_equal(v.default_namespace, ["default"])
    assert_equal(v.summary["engine-name"], "Spark")
    assert_equal(len(v.representations), 1)
    var sql = v.representations[0].sql().value()
    assert_equal(sql.dialect, "spark")
    assert_equal(
        sql.sql,
        "SELECT\n    COUNT(1), CAST(event_ts AS DATE)\nFROM events\nGROUP BY 2",
    )
    var schema = first.current_schema()
    assert_equal(schema.schema_id, 1)
    assert_equal(schema.columns()[0].doc, "Count of events")

    var second = ViewMetadata.parse(_fixture("SpecExample2"))
    assert_equal(second.current_version_id, 2)
    assert_equal(len(second.versions), 2)
    assert_true(second.version_by_id(1) == v, "the first version is unchanged")
    assert_true(
        "prod.default.events"
        in second.current_version().representations[0].sql().value().sql
    )
    assert_equal(len(second.version_log), 2)
    assert_true(
        second.version_log[1] == ViewHistoryEntry(1573518981593, 2), "the log"
    )
    assert_true(first != second)
    _round_trips(_fixture("SpecExample1"), "SpecExample1")
    _round_trips(_fixture("SpecExample2"), "SpecExample2")


def test_reference_documents() raises:
    """The cases of iceberg-cpp's `ViewMetadataReferenceJsonTest`."""
    for name in [
        "JavaValidViewMetadata",
        "JavaViewMetadataInvalidCurrentSchema",
        "JavaViewMetadataInvalidCurrentVersion",
        "JavaViewMetadataMultipleSQLsForDialect",
        "RustViewMetadataV1Valid",
        "RustViewMetadataV1CurrentVersionNotFound",
        "RustViewMetadataV1SchemaNotFound",
    ]:
        var text = _fixture(name)
        if '"current-schema-id"' in text:
            # In Java's documents, but not in the format.
            text = _edit(text, "/current-schema-id")
        _round_trips(text, name)
        assert_true(
            ViewMetadata.parse(_fixture(name)) == ViewMetadata.parse(text), name
        )
    _refused(
        _fixture("JavaViewMetadataMissingCurrentVersion"),
        "JavaMissingVersion",
        "missing 'current-version-id'",
    )
    _refused(
        _fixture("JavaViewMetadataMissingLocation"),
        "JavaMissingLocation",
        "missing 'location'",
    )
    _refused(
        _fixture("RustViewMetadataUnsupportedVersion"),
        "RustUnsupportedVersion",
        "unsupported view format version: 2",
    )
    _refused(
        _fixture("RustViewMetadataV1MissingCurrentVersion"),
        "RustMissingVersion",
        "missing 'current-version-id'",
    )
    _refused(
        _fixture("RustViewMetadataV1MissingSchema"),
        "RustMissingSchema",
        "missing 'current-version-id'",  # which it leaves out too
    )


def test_missing_references_fail_when_used() raises:
    var no_version = ViewMetadata.parse(
        _fixture("RustViewMetadataV1CurrentVersionNotFound")
    )
    with assert_raises(contains="no view version with id 2"):
        _ = no_version.current_version()
    with assert_raises(contains="no view version with id 2"):
        _ = no_version.current_schema()
    var no_schema = ViewMetadata.parse(
        _fixture("RustViewMetadataV1SchemaNotFound")
    )
    assert_equal(no_schema.current_version().schema_id, 2)
    with assert_raises(contains="no view schema with id 2"):
        _ = no_schema.current_schema()
    assert_equal(no_schema.schema_by_id(1).schema_id, 1)


# ── malformed input ─────────────────────────────────────────────────────────
def test_required_fields() raises:
    var base = _fixture(VALID)
    for path in [
        "/view-uuid",
        "/format-version",
        "/location",
        "/schemas",
        "/current-version-id",
        "/versions",
        "/version-log",
        "/versions/0/version-id",
        "/versions/0/schema-id",
        "/versions/0/timestamp-ms",
        "/versions/0/summary",
        "/versions/0/representations",
        "/versions/0/default-namespace",
        "/versions/0/representations/0/type",
        "/versions/0/representations/0/sql",
        "/versions/0/representations/0/dialect",
        "/version-log/0/version-id",
        "/version-log/0/timestamp-ms",
        "/schemas/0/type",
        "/schemas/0/fields",
        "/schemas/0/fields/0/id",
        "/schemas/0/fields/0/name",
        "/schemas/0/fields/0/required",
        "/schemas/0/fields/0/type",
    ]:
        _refused(_edit(base, path), path, "missing")
        _refused(_edit(base, path, "null"), path + " null", "missing")


def test_wrong_shapes() raises:
    var base = _fixture(VALID)
    for text in ["", "{", "null", "[]", "true", "1", '"metadata"', "{} x"]:
        _refused(text, text)
    for path in [
        "/schemas",
        "/versions",
        "/version-log",
        "/versions/0/representations",
        "/versions/0/default-namespace",
        "/schemas/0/fields",
    ]:
        for raw in ["{}", "1", '"x"', "false"]:
            _refused(_edit(base, path, raw), path + raw, "must be an array")
    for path in [
        "/schemas/0",
        "/schemas/0/fields/0",
        "/versions/0",
        "/version-log/0",
        "/versions/0/representations/0",
        "/properties",
        "/versions/0/summary",
    ]:
        _refused(_edit(base, path, "[]"), path, "must be a JSON object")
    for path in [
        "/view-uuid",
        "/location",
        "/properties/comment",
        "/versions/0/default-catalog",
        "/versions/0/default-namespace/0",
        "/versions/0/summary/engine-name",
        "/versions/0/representations/0/type",
        "/versions/0/representations/0/sql",
        "/versions/0/representations/0/dialect",
    ]:
        _refused(_edit(base, path, "1"), path, "string")
    _refused(_edit(base, "/properties", "null"), "null properties", "missing")
    _refused(
        _edit(base, "/versions/0/default-namespace/0", '"a\\u0000b"'),
        "NUL",
        "must not contain NUL",
    )


def test_nested_schema_shapes() raises:
    """A malformed nested type is an error at any depth."""
    var base = _fixture(VALID)
    comptime TYPE = "/schemas/0/fields/0/type"
    comptime GOOD = '{"type":"struct","fields":[]}'
    comptime BAD = '{"type":"struct","fields":{}}'
    for holder in [
        "@",
        '{"type":"list","element-id":3,"element-required":false,"element":@}',
        (
            '{"type":"map","key-id":3,"key":@,"value-id":4,"value":"int",'
            '"value-required":false}'
        ),
        (
            '{"type":"map","key-id":3,"key":"int","value-id":4,"value":@,'
            '"value-required":false}'
        ),
    ]:
        _round_trips(_edit(base, TYPE, holder.replace("@", GOOD)), holder)
        _refused(_edit(base, TYPE, holder.replace("@", BAD)), holder, "array")
    _refused(_edit(base, TYPE, '{"type":"list"}'), "empty list", "missing")
    _refused(_edit(base, TYPE, '{"type":"map"}'), "empty map", "missing")
    _refused(_edit(base, TYPE, "3"), "a number", "must be a JSON object")
    _round_trips(_edit(base, "/schemas/0/fields", "[]"), "no fields")


def test_integers_are_exact() raises:
    var base = _fixture(VALID)
    for path in [
        "/format-version",
        "/current-version-id",
        "/schemas/0/schema-id",
        "/schemas/0/fields/0/id",
        "/versions/0/version-id",
        "/versions/0/schema-id",
        "/versions/0/timestamp-ms",
        "/version-log/0/version-id",
        "/version-log/0/timestamp-ms",
    ]:
        for raw in [
            "true",
            '"1"',
            "1.0",
            "1.5",
            "18446744073709551615",
            "18446744073709551617",
            "9223372036854775808",
            "-9223372036854775809",
        ]:
            _refused(_edit(base, path, raw), path + " " + raw)
    _refused(_edit(base, "/format-version", "257"), "257")
    for raw in ["4294967296", "2147483648", "-2147483649"]:
        _refused(_edit(base, "/current-version-id", raw), raw, "out of range")
    for raw in ["9223372036854775807", "-9223372036854775808"]:
        var text = _edit(base, "/versions/0/timestamp-ms", raw)
        text = _edit(text, "/version-log/0/timestamp-ms", raw)
        _round_trips(text, raw)
        assert_equal(
            String(ViewMetadata.parse(text).versions[0].timestamp_ms), raw
        )
    # A number nobody reads may be any size.
    var extra = _edit(base, "/vendor-counter", "18446744073709551616")
    assert_true(ViewMetadata.parse(extra) == ViewMetadata.parse(base))


def test_deep_nesting_is_an_error() raises:
    var base = _fixture(VALID)
    var deep = String("0")
    for _ in range(199):
        deep = "[" + deep + "]"
    _ = ViewMetadata.parse(_edit(base, "/extra", deep))
    _refused(_edit(base, "/extra", "[" + deep + "]"), "depth 201", "deeper")
    _refused(String("[") * 100000, "100000 deep", "deeper")
    # Brackets in a string are not nesting.
    var text = json_quote(String('["{\\') * 300)
    _round_trips(_edit(base, "/versions/0/representations/0/sql", text), "sql")


# ── leniency ────────────────────────────────────────────────────────────────
def test_optional_fields() raises:
    var text = _edit(_fixture(VALID), "/properties")
    text = _edit(text, "/versions/0/default-catalog")
    text = _edit(text, "/versions/0/default-namespace", "[]")
    _round_trips(text, "without the optional fields")
    var view = ViewMetadata.parse(text)
    assert_equal(len(view.properties.configs), 0)
    assert_false(Bool(view.versions[0].default_catalog))
    assert_equal(len(view.versions[0].default_namespace), 0)
    text = _edit(text, "/versions/0/default-catalog", "null")
    assert_true(ViewMetadata.parse(text) == view, "null is absent")

    # A schema without an id has id 0.
    for raw in ["", "null"]:
        var s = _edit(_fixture(VALID), "/versions/0/schema-id", "0")
        s = _edit(s, "/schemas/0/schema-id", raw)
        assert_equal(ViewMetadata.parse(s).current_schema().schema_id, 0)


def test_questionable_metadata_is_kept() raises:
    """What a writer should not write, but a reader has to live with: the
    cases of iceberg-cpp's `RoundTripsLegacyMetadata`, and some schemas."""
    var base = _fixture(VALID)
    for edit in [
        ("/view-uuid", '"x"'),
        ("/location", '""'),
        ("/schemas", "[]"),
        ("/versions", "[]"),
        ("/current-version-id", "99"),
        ("/versions/0/schema-id", "99"),
        ("/version-log/0/version-id", "99"),
        ("/versions/0/representations/0/sql", '""'),
        ("/versions/0/representations/0/dialect", '""'),
        ("/schemas/0/fields/0/name", '""'),
        ("/schemas/0/fields/0/write-default", "7"),
        ("/schemas/0/fields/0/type", '"unknown"'),
        ("/schemas/0/fields/0/type", '"timestamp_ns"'),
    ]:
        _round_trips(_edit(base, edit[0], edit[1]), String(edit[0]))
    # Two texts for one dialect, whichever way its case is folded.
    var again = '{"type":"sql","sql":"SELECT 2","dialect":"SPARK"}'
    _round_trips(
        _edit(base, "/versions/0/representations/1", again), "dialects"
    )


# ── representations ─────────────────────────────────────────────────────────
def _representation(text: String) raises -> ViewRepresentation:
    var doc = parse_json(text)
    return ViewRepresentation.from_json(doc, doc.root)


def test_representations() raises:
    var sql = ViewRepresentation(SqlViewRepresentation("SELECT 1", "spark"))
    assert_equal(sql.type(), "sql")
    assert_equal(sql.sql().value().dialect, "spark")
    for type in ["sql", "SQL", "SqL"]:
        assert_true(is_sql_representation_type(type))
        var r = _representation(
            '{"type":"' + type + '","sql":"SELECT 1","dialect":"spark"}'
        )
        assert_true(r == sql)
        assert_true('"type":"sql"' in r.to_json())
        with assert_raises(contains="missing 'sql'"):
            _ = _representation('{"type":"' + type + '"}')

    # Any other type is known by its name only. U+017F is not an "s".
    for pair in [("CyPhEr", "cypher"), ("", ""), ("ſql", "ſql")]:
        var r = _representation(
            '{"type":"' + String(pair[0]) + '","payload":{"answer":42}}'
        )
        assert_equal(r.type(), pair[1])
        assert_false(Bool(r.sql()))
        assert_true(r == ViewRepresentation(UnknownViewRepresentation(pair[1])))
        assert_true(r != sql)
        with assert_raises(contains="unsupported view representation"):
            _ = r.to_json()


def test_unknown_representation_reads_but_does_not_write() raises:
    """Even in a version that is not the current one."""
    var text = _edit(
        _fixture("SpecExample2"),
        "/versions/0/representations/1",
        '{"type":"FuTuRe","payload":[9007199254740993.0,18446744073709551616]}',
    )
    var view = ViewMetadata.parse(text)
    view.validate()
    assert_true(Bool(view.current_version().representations[0].sql()))
    assert_equal(view.versions[0].representations[1].type(), "future")
    with assert_raises(contains="unsupported view representation: future"):
        _ = view.to_json()
    var path = _scratch() + "/00001-future.metadata.json"
    with assert_raises(contains="unsupported view representation: future"):
        write_view_metadata(FileIO.local(), view, path)
    assert_false(FileIO.local().exists(path))


# ── validation ──────────────────────────────────────────────────────────────
def _view(schema: String) raises -> ViewMetadata:
    var m = ViewMetadata()
    m.schemas = [
        Schema.parse(
            '{"type":"struct","schema-id":0,"fields":[' + schema + "]}"
        )
    ]
    return m^


def _field(id: Int, name: String, type: String, required: Bool) -> String:
    var req = "true" if required else "false"
    return String(
        t'{{"id":{id},"name":"{name}","required":{req},"type":{type}}}'
    )


def test_validate() raises:
    var empty = ViewMetadata()
    assert_equal(empty.format_version, 1)
    assert_equal(empty.current_version_id, -1)
    empty.validate()
    assert_true(ViewVersion() == ViewVersion(0, 0, 0))

    var view = ViewMetadata.parse(_fixture(VALID))
    view.format_version = 2
    with assert_raises(contains="unsupported view format version: 2"):
        view.validate()

    view = ViewMetadata.parse(_fixture(VALID))
    view.schemas.append(view.schemas[0].copy())
    with assert_raises(contains="duplicate view schema id: 1"):
        view.validate()
    view = ViewMetadata.parse(_fixture(VALID))
    view.versions.append(view.versions[0].copy())
    with assert_raises(contains="duplicate view version id: 1"):
        view.validate()

    var a = _field(1, "a", '"int"', False)
    with assert_raises(contains="duplicate field id: 1"):
        _view(a + "," + _field(1, "b", '"int"', False)).validate()
    with assert_raises(contains="duplicate field id: 1"):
        var inner = '{"type":"struct","fields":[' + a + "]}"
        _view(a + "," + _field(2, "s", inner, False)).validate()
    with assert_raises(contains="duplicate field name: a"):
        _view(a + "," + _field(2, "a", '"int"', False)).validate()
    with assert_raises(contains="unknown type field 'u' must be optional"):
        _view(_field(1, "u", '"unknown"', True)).validate()
    _view(
        _field(1, "u", '"unknown"', False)
        + ","
        + _field(2, "t", '"timestamp_ns"', False)
    ).validate()

    # The same through the parser.
    var base = _fixture(VALID)
    _refused(
        _edit(base, "/schemas/0/fields/1/id", "1"), "ids", "duplicate field id"
    )
    _refused(
        _edit(base, "/schemas/0/fields/1/name", '"event_count"'),
        "names",
        "duplicate field name",
    )


def test_identifier_fields() raises:
    var view = _view(
        _field(1, "id", '"long"', True)
        + ","
        + _field(2, "opt", '"long"', False)
        + ","
        + _field(3, "d", '"double"', True)
        + ","
        + _field(
            4,
            "s",
            '{"type":"struct","fields":['
            + _field(5, "x", '"int"', True)
            + "]}",
            True,
        )
        + ","
        + _field(
            6,
            "o",
            '{"type":"struct","fields":['
            + _field(7, "x", '"int"', True)
            + "]}",
            False,
        )
    )
    view.schemas[0].identifier_field_ids = [1, 5]
    view.validate()
    assert_true(ViewMetadata.parse(view.to_json()) == view)
    for bad in [
        (9, "does not exist"),
        (2, "not a required field"),
        (3, "float or double"),
        (4, "not a primitive type"),
        (7, "must not be nested in 'o'"),
    ]:
        view.schemas[0].identifier_field_ids = [bad[0]]
        with assert_raises(contains=bad[1]):
            view.validate()


# ── equality ────────────────────────────────────────────────────────────────
def test_equality() raises:
    var base = _fixture(VALID)
    var view = ViewMetadata.parse(base)
    assert_true(view == ViewMetadata.parse(base))
    assert_true(view == view.copy())
    for edit in [
        ("/view-uuid", '"x"'),
        ("/location", '"x"'),
        ("/current-version-id", "9"),
        ("/properties/comment", '"x"'),
        ("/properties/more", '"x"'),
        ("/version-log", "[]"),
        ("/version-log/0/timestamp-ms", "1"),
        ("/schemas/0/schema-id", "9"),
        ("/schemas/0/fields/0/name", '"x"'),
        ("/schemas/0/fields/0/doc", '"x"'),
        ("/schemas/0/fields/0/required", "true"),
        ("/versions", "[]"),
        ("/versions/0/version-id", "9"),
        ("/versions/0/schema-id", "9"),
        ("/versions/0/timestamp-ms", "9"),
        ("/versions/0/summary", "{}"),
        ("/versions/0/default-catalog", "null"),
        ("/versions/0/default-namespace", "[]"),
        ("/versions/0/representations", "[]"),
        ("/versions/0/representations/0/sql", '"x"'),
        ("/versions/0/representations/0/dialect", '"x"'),
        ("/versions/0/representations/0/type", '"x"'),
    ]:
        assert_true(
            ViewMetadata.parse(_edit(base, edit[0], edit[1])) != view,
            String(edit[0]),
        )


# ── properties ──────────────────────────────────────────────────────────────
def test_properties() raises:
    var p = ViewProperties()
    assert_equal(p.version_history_size(), 10)
    assert_false(p.replace_drop_dialect_allowed())
    assert_equal(p.metadata_compression(), "gzip")
    assert_equal(p.write_metadata_location(), "")
    assert_equal(p.comment(), "")
    assert_equal(len(p.configs), 0, "a default is not a property")

    p = ViewProperties(
        {
            "version.history.num-entries": "25",
            "replace.drop-dialect.allowed": "TRUE",
            "write.metadata.compression-codec": "none",
            "write.metadata.path": "s3://bucket/view-metadata",
            "comment": "View description",
            "custom.property": "custom value",
        }
    )
    assert_equal(p.version_history_size(), 25)
    assert_true(p.replace_drop_dialect_allowed())
    assert_equal(p.metadata_compression(), "none")
    assert_equal(p.write_metadata_location(), "s3://bucket/view-metadata")
    assert_equal(p.comment(), "View description")
    assert_equal(p.configs["custom.property"], "custom value")
    p.configs["replace.drop-dialect.allowed"] = "yes"
    assert_false(p.replace_drop_dialect_allowed())
    # Wrong only when it is asked for.
    for bad in ["many", "2147483648", "", "1.5"]:
        p.configs["version.history.num-entries"] = String(bad)
        with assert_raises(contains="is not a 32-bit integer"):
            _ = p.version_history_size()


# ── files ───────────────────────────────────────────────────────────────────
def _scratch() raises -> String:
    var root = String("build/view-files")
    makedirs(root, exist_ok=True)
    return root


def test_new_locations() raises:
    var view = ViewMetadata.parse(_fixture(VALID))
    var at = new_view_metadata_location(view, 1)
    assert_true(
        at.startswith(
            "s3://bucket/warehouse/default.db/event_agg/metadata/00001-"
        ),
        at,
    )
    assert_true(at.endswith(".gz.metadata.json"), at)
    assert_equal(basename(at).byte_length(), 6 + 36 + 17)
    assert_not_equal(at, new_view_metadata_location(view, 1))

    view.properties.configs["write.metadata.path"] = "s3://other/m/"
    view.properties.configs["write.metadata.compression-codec"] = "NONE"
    at = new_view_metadata_location(view, 12)
    assert_true(at.startswith("s3://other/m/00012-"), at)
    assert_true(at.endswith(".metadata.json"), at)
    assert_false(at.endswith(".gz.metadata.json"), at)
    view.properties.configs["write.metadata.compression-codec"] = "lzma"
    with assert_raises(contains="unknown metadata compression codec: lzma"):
        _ = new_view_metadata_location(view, 1)


def test_files_round_trip() raises:
    var io = FileIO.local()
    var view = ViewMetadata.parse(_fixture("SpecExample2"))
    view.properties.configs["write.metadata.path"] = _scratch()
    for codec in ["", "gzip", "none"]:
        if codec != "":
            view.properties.configs["write.metadata.compression-codec"] = codec
        var at = new_view_metadata_location(view, 2)
        write_view_metadata(io, view, at)
        var raw = io.read_all(at)
        var zipped = raw[0] == 0x1F and raw[1] == 0x8B
        assert_equal(zipped, codec != "none", codec)
        assert_true(read_view_metadata(io, at) == view, at)
        with assert_raises():
            write_view_metadata(io, view, at)  # never over an existing file
        io.delete(at)

    # The older spelling of a gzipped name.
    var old = _scratch() + "/v1.metadata.json.gz"
    io.delete(old)
    write_view_metadata(io, view, old)
    assert_equal(io.read_all(old)[0], 0x1F)
    assert_true(read_view_metadata(io, old) == view)

    with assert_raises(contains="not a metadata file name"):
        write_view_metadata(io, view, _scratch() + "/view.json")
    view.format_version = 2
    var bad = _scratch() + "/00003-bad.metadata.json"
    with assert_raises(contains="unsupported view format version"):
        write_view_metadata(io, view, bad)
    assert_false(io.exists(bad))


def test_reads_what_pyiceberg_wrote() raises:
    """PyIceberg 0.12.0's JSON, gzipped by zlib."""
    var io = FileIO.local()
    var at = FIXTURES + "PyIcebergOrders.gz.metadata.json"
    var view = read_view_metadata(io, at)
    var v = view.current_version()
    assert_equal(v.version_id, 2)
    assert_equal(v.default_namespace, ["db", "sub"])
    assert_equal(
        v.representations[0].sql().value().sql,
        "SELECT *\nFROM orders\tWHERE \"région\" = 'é😀'",
    )
    assert_false(Bool(view.version_by_id(1).default_catalog))
    var schema = view.current_schema()
    assert_equal(schema.schema_id, 3)
    assert_equal(schema.identifier_field_ids, [1])
    assert_equal(schema.find_by_name("addr.city").id, 6)
    assert_equal(schema.find_by_name("région").id, 2)
    assert_equal(view.properties.version_history_size(), 25)

    # A damaged file is an error.
    var raw = io.read_all(at)
    raw[len(raw) // 2] ^= 0xFF
    var damaged = _scratch() + "/damaged.gz.metadata.json"
    io.write_all(damaged, raw)
    with assert_raises():
        _ = read_view_metadata(io, damaged)
    io.write_all(damaged, _fixture(VALID).as_bytes())
    with assert_raises():
        _ = read_view_metadata(io, damaged)  # not gzip at all


def main() raises:
    TestSuite.discover_tests[__functions_in_module()]().run()
