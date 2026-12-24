"""The AWS Glue Data Catalog, spoken natively: Glue's own JSON API, SigV4.

A Glue *database* is a namespace and a Glue *table* whose `Parameters` say
`table_type = ICEBERG` (compared case-insensitively) is an Iceberg table; its
`metadata_location` parameter names the current metadata file, which lives
with the data, and `previous_metadata_location` the one before. That mapping,
the columns written into the table's `StorageDescriptor` and the commit
protocol are PyIceberg's and Java's `GlueCatalog`'s, so a table either of them
writes reads here and the other way round.

Requests are AWS JSON 1.1: a `POST /` to `https://glue.<region>.amazonaws.com`
(or `glue.endpoint`) with `X-Amz-Target: AWSGlue.<Operation>`, signed with
SigV4 for service `glue` (see `iceberg.catalog.aws` for where credentials come
from). `glue.id` is sent as `CatalogId` on every request, for a catalog in
another account. `GetDatabases` and `GetTables` are followed through
`NextToken` to the end.

A commit writes the new metadata file and then swaps the pointer with
`UpdateTable`, naming the `VersionId` the commit was planned against —
Glue's optimistic lock. `ConcurrentModificationException` means another
writer got there first: the new file is deleted, the table reloaded and the
operation planned again. A 5xx or a transport failure *after* the request was
sent leaves the outcome unknown; that is reported as `CommitStateUnknown`, as
the REST catalog reports it, and the new metadata file is left where it is,
because the table may now point at it. `SkipArchive` follows
`glue.skip-archive` (default true, as in PyIceberg).

Glue has no rename: `rename_table` creates the new table pointing at the same
metadata and then deletes the old one, rolling the new one back if that
fails. Glue has no nested namespaces either: a dotted namespace is refused.

Not verified against AWS itself — only against `tests/glue_server.py`, a mock
that checks every signature and enforces `VersionId`, and against PyIceberg's
`GlueCatalog` (boto3) pointed at that mock.
"""

from std.collections import Dict

from objectstore.http import Header, HttpClient, Response
from parquet import RecordBatch

from ..append import (
    AppendResult,
    metadata_file_name,
    next_metadata_version,
    prepare_append,
)
from ..delete import (
    plan_delete_where,
    plan_dynamic_partition_overwrite,
    plan_overwrite,
    prepare_dynamic_partition_overwrite,
    prepare_overwrite,
)
from ..isolation import PlannedChange, apply_planned
from ..row_update import plan_merge_on, plan_update_where
from ..io import FileIO, dirname, join_path
from ..json import Json, json_quote, parse_json, substr
from ..manage_snapshots import (
    ManageSnapshots,
    branch_state,
    onto_branch,
    prepare_ref_update,
)
from ..manifest import DataFile
from ..metadata import MAIN_BRANCH, TableMetadata
from ..metadata_log import (
    delete_after_commit,
    delete_metadata_files,
    trim_metadata_log,
)
from ..schema import Schema
from ..stats import with_statistics, write_table_stats
from ..transforms import PartitionSpec
from ..types import (
    P_BINARY,
    P_BOOLEAN,
    P_DATE,
    P_DECIMAL,
    P_DOUBLE,
    P_FIXED,
    P_FLOAT,
    P_INT,
    P_LONG,
    P_STRING,
    P_TIME,
    P_TIMESTAMP,
    P_TIMESTAMPTZ,
    P_UUID,
    TK_LIST,
    TK_MAP,
    TK_STRUCT,
    TypeStore,
)
from ..update_schema import UpdateSchema, prepare_schema_update
from ..update_spec import UpdateSpec, prepare_spec_update
from ..write import WriteOptions, write_data_files
from .aws import AwsSigner
from .filesystem import Table, new_table_metadata, read_metadata_file
from .rest import COMMIT_DELETE, COMMIT_DYNAMIC, COMMIT_OVERWRITE
from .sql import NamespacePropertiesUpdateSummary


comptime GLUE_SERVICE = String("glue")
comptime GLUE_TARGET_PREFIX = String("AWSGlue.")
comptime GLUE_CONTENT_TYPE = String("application/x-amz-json-1.1")

comptime GLUE_ID = String("glue.id")
comptime GLUE_ENDPOINT = String("glue.endpoint")
comptime GLUE_REGION = String("glue.region")
comptime GLUE_SKIP_ARCHIVE = String("glue.skip-archive")

comptime TABLE_TYPE = String("table_type")
comptime ICEBERG_TABLE_TYPE = String("ICEBERG")
comptime METADATA_LOCATION = String("metadata_location")
comptime PREVIOUS_METADATA_LOCATION = String("previous_metadata_location")
comptime EXTERNAL_TABLE = String("EXTERNAL_TABLE")
comptime ICEBERG_FIELD_ID = String("iceberg.field.id")
comptime ICEBERG_FIELD_OPTIONAL = String("iceberg.field.optional")
comptime ICEBERG_FIELD_CURRENT = String("iceberg.field.current")

comptime CONCURRENT_MODIFICATION = String("ConcurrentModificationException")
comptime ENTITY_NOT_FOUND = String("EntityNotFoundException")
comptime ALREADY_EXISTS = String("AlreadyExistsException")

comptime _SWAPPED = 0
comptime _CONFLICT = 1


# ── JSON in and out ─────────────────────────────────────────────────────────


def _sorted_keys(m: Dict[String, String]) -> List[String]:
    var keys = List[String]()
    for entry in m.items():
        keys.append(entry.key)
    for i in range(1, len(keys)):
        var j = i
        while j > 0 and keys[j] < keys[j - 1]:
            keys.swap_elements(j, j - 1)
            j -= 1
    return keys^


def string_map_json(m: Dict[String, String]) raises -> String:
    """A string map as a JSON object, keys sorted so the bytes are stable."""
    var keys = _sorted_keys(m)
    var out = String("{")
    for k in range(len(keys)):
        if k > 0:
            out += ","
        out += json_quote(keys[k]) + ":" + json_quote(m[keys[k]])
    out += "}"
    return out^


def glue_error_type(resp: Response) -> String:
    """The exception name of a Glue error: `x-amzn-ErrorType`, else `__type`,
    with botocore's trimming (`aws.protocols#Name:http://…` -> `Name`)."""
    var raw = resp.header("x-amzn-ErrorType")
    if raw == "":
        try:
            var doc = parse_json(resp.text())
            raw = doc.opt_string(doc.root, "__type", "")
        except:
            pass
    var hash = raw.find("#").or_else(-1)
    if hash >= 0:
        raw = substr(raw, hash + 1, raw.byte_length())
    var colon = raw.find(":").or_else(-1)
    if colon >= 0:
        raw = substr(raw, 0, colon)
    return raw^


def glue_error_message(resp: Response) -> String:
    try:
        var doc = parse_json(resp.text())
        var m = doc.opt_string(doc.root, "Message", "")
        if m == "":
            m = doc.opt_string(doc.root, "message", "")
        if m != "":
            return m^
    except:
        pass
    return resp.body_excerpt(200)


def glue_error(operation: String, resp: Response) -> Error:
    var kind = glue_error_type(resp)
    return Error(
        "iceberg: Glue "
        + operation
        + " failed with "
        + String(resp.status)
        + (" (" + kind + ")" if kind != "" else "")
        + ": "
        + glue_error_message(resp)
    )


# ── Iceberg types as Glue (Hive) column types ───────────────────────────────


def glue_type(store: TypeStore, t: Int) -> String:
    """PyIceberg's `_IcebergSchemaToGlueType`: Hive spellings for what Hive
    has, the Iceberg name for the rest."""
    ref n = store.nodes[t]
    if n.kind == TK_STRUCT:
        var out = String("struct<")
        for k in range(len(n.fields)):
            if k > 0:
                out += ","
            out += n.fields[k].name + ":" + glue_type(store, n.fields[k].type)
        return out + ">"
    if n.kind == TK_LIST:
        return "array<" + glue_type(store, n.element) + ">"
    if n.kind == TK_MAP:
        return (
            "map<"
            + glue_type(store, n.key)
            + ","
            + glue_type(store, n.value)
            + ">"
        )
    if n.prim == P_BOOLEAN:
        return "boolean"
    if n.prim == P_INT:
        return "int"
    if n.prim == P_LONG:
        return "bigint"
    if n.prim == P_FLOAT:
        return "float"
    if n.prim == P_DOUBLE:
        return "double"
    if n.prim == P_DATE:
        return "date"
    if n.prim == P_TIME or n.prim == P_STRING or n.prim == P_UUID:
        return "string"
    if n.prim == P_TIMESTAMP or n.prim == P_TIMESTAMPTZ:
        return "timestamp"
    if n.prim == P_FIXED or n.prim == P_BINARY:
        return "binary"
    if n.prim == P_DECIMAL:
        return "decimal(" + String(n.precision) + "," + String(n.scale) + ")"
    return store.type_name(t)


def glue_columns_json(metadata: TableMetadata) raises -> String:
    """`StorageDescriptor.Columns`: the current schema's columns first
    (`iceberg.field.current` = true), then any column only an older schema
    still has, each named once — PyIceberg's `_to_columns`."""
    var seen = Dict[String, Bool]()
    var out = String("[")
    var first = True
    var order = List[Int]()
    for k in range(len(metadata.schemas)):
        if metadata.schemas[k].schema_id == metadata.current_schema_id:
            order.append(k)
    for k in range(len(metadata.schemas)):
        if metadata.schemas[k].schema_id != metadata.current_schema_id:
            order.append(k)
    for o in range(len(order)):
        ref s = metadata.schemas[order[o]]
        var current = s.schema_id == metadata.current_schema_id
        var cols = s.columns()
        for k in range(len(cols)):
            ref f = cols[k]
            if f.name in seen:
                continue
            seen[f.name] = True
            if not first:
                out += ","
            first = False
            out += '{"Name":' + json_quote(f.name)
            out += ',"Type":' + json_quote(glue_type(s.store, f.type))
            if f.has_doc:
                out += ',"Comment":' + json_quote(f.doc)
            out += ',"Parameters":{'
            out += json_quote(ICEBERG_FIELD_ID) + ":" + json_quote(String(f.id))
            out += (
                ","
                + json_quote(ICEBERG_FIELD_OPTIONAL)
                + ":"
                + json_quote("false" if f.required else "true")
            )
            out += (
                ","
                + json_quote(ICEBERG_FIELD_CURRENT)
                + ":"
                + json_quote("true" if current else "false")
            )
            out += "}}"
    out += "]"
    return out^


def glue_table_input_json(
    name: String,
    metadata: TableMetadata,
    metadata_location: String,
    previous_metadata_location: String,
    var parameters: Dict[String, String],
) raises -> String:
    """A `TableInput` for an Iceberg table — PyIceberg's
    `_construct_table_input`: `EXTERNAL_TABLE`, the existing parameters with
    `table_type`, `metadata_location`, `previous_metadata_location` and the
    table properties laid over them, the columns, the table location, and the
    `Description` property as the description."""
    parameters[TABLE_TYPE] = ICEBERG_TABLE_TYPE
    parameters[METADATA_LOCATION] = metadata_location
    if previous_metadata_location != "":
        parameters[PREVIOUS_METADATA_LOCATION] = previous_metadata_location
    for entry in metadata.properties.items():
        parameters[entry.key] = entry.value
    var out = String('{"Name":') + json_quote(name)
    out += ',"TableType":' + json_quote(EXTERNAL_TABLE)
    out += ',"Parameters":' + string_map_json(parameters)
    out += ',"StorageDescriptor":{"Columns":' + glue_columns_json(metadata)
    out += ',"Location":' + json_quote(metadata.location) + "}"
    if "Description" in metadata.properties:
        out += ',"Description":' + json_quote(
            metadata.properties["Description"]
        )
    out += "}"
    return out^


struct GlueTable(Copyable, Movable):
    """A Glue `Table` as `GetTable` returns it — what the catalog needs of it.
    """

    var database: String
    var name: String
    var version_id: String
    var table_type: String
    """The Glue `TableType` (`EXTERNAL_TABLE`), not the Iceberg marker."""
    var parameters: Dict[String, String]
    var owner: String
    var description: String
    var has_description: Bool
    var storage_descriptor: String
    """`StorageDescriptor`, verbatim JSON, or `""`."""

    def __init__(out self):
        self.database = ""
        self.name = ""
        self.version_id = ""
        self.table_type = ""
        self.parameters = Dict[String, String]()
        self.owner = ""
        self.description = ""
        self.has_description = False
        self.storage_descriptor = ""

    @staticmethod
    def from_json(doc: Json, i: Int) raises -> Self:
        var t = Self()
        t.database = doc.opt_string(i, "DatabaseName", "")
        t.name = doc.opt_string(i, "Name", "")
        t.version_id = doc.opt_string(i, "VersionId", "")
        t.table_type = doc.opt_string(i, "TableType", "")
        t.parameters = doc.string_map(i, "Parameters")
        t.owner = doc.opt_string(i, "Owner", "")
        var d = doc.get(i, "Description")
        if d >= 0 and not doc.is_null(d):
            t.description = doc.as_string(d)
            t.has_description = True
        var sd = doc.get(i, "StorageDescriptor")
        if sd >= 0 and not doc.is_null(sd):
            t.storage_descriptor = doc.dump(sd)
        return t^

    def is_iceberg(self) -> Bool:
        """`Parameters.table_type` is `ICEBERG`, in any case."""
        var tt = self.parameters.get(TABLE_TYPE, "")
        return tt.lower() == "iceberg"

    def metadata_location(self) -> String:
        return self.parameters.get(METADATA_LOCATION, "")


def _check_namespace(namespace: String) raises:
    if namespace == "":
        raise Error("iceberg: Glue needs a database name; got an empty one")
    if "." in namespace:
        raise Error("iceberg: Glue has no nested namespaces: " + namespace)


def _unknown_state(namespace: String, name: String, why: String) -> Error:
    return Error(
        "iceberg: CommitStateUnknown — the commit of "
        + namespace
        + "."
        + name
        + " "
        + why
        + " and may or may not have been applied; reload the table before"
        + " retrying"
    )


struct GlueCatalog(Movable):
    """An Iceberg catalog over the AWS Glue Data Catalog.

    ```mojo
    var props = Dict[String, String]()
    props["glue.region"] = "eu-west-1"
    props["warehouse"] = "s3://bucket/warehouse"
    var cat = GlueCatalog.from_properties("glue", props)
    cat.create_namespace("db")
    var t = cat.create_table("db", "orders", schema)
    _ = cat.append("db", "orders", batches)
    ```

    Properties: `glue.region` (else `client.region`, `s3.region`,
    `AWS_REGION`), `glue.endpoint` (else `https://glue.<region>.amazonaws.com`),
    `glue.id`, `glue.skip-archive`, `warehouse` (where a table goes when its
    database has no location), and the credentials of `iceberg.catalog.aws`.
    """

    var name: String
    var warehouse: String
    var endpoint: String
    var catalog_id: String
    var skip_archive: Bool
    var signer: AwsSigner
    var client: HttpClient
    var io: FileIO

    def __init__(
        out self,
        var name: String,
        properties: Dict[String, String],
        var io: FileIO,
    ) raises:
        self.name = name^
        self.warehouse = properties.get("warehouse", "")
        while self.warehouse.endswith("/"):
            self.warehouse = substr(
                self.warehouse, 0, self.warehouse.byte_length() - 1
            )
        var endpoint = properties.get(GLUE_ENDPOINT, "")
        self.signer = AwsSigner.from_properties(
            properties,
            "glue",
            GLUE_SERVICE,
            GLUE_REGION,
            # An endpoint override is a test server or a Glue-compatible
            # metastore; the instance role is never what signs for those.
            allow_instance_role=endpoint == "",
        )
        if endpoint == "":
            endpoint = "https://glue." + self.signer.region + ".amazonaws.com"
        while endpoint.endswith("/"):
            endpoint = substr(endpoint, 0, endpoint.byte_length() - 1)
        self.endpoint = endpoint^
        self.catalog_id = properties.get(GLUE_ID, "")
        var skip = properties.get(GLUE_SKIP_ARCHIVE, "true").lower()
        self.skip_archive = not (skip == "false" or skip == "0")
        self.client = HttpClient()
        self.io = io^

    @staticmethod
    def from_properties(
        var name: String, properties: Dict[String, String]
    ) raises -> Self:
        """A catalog whose `FileIO` is configured from the same properties."""
        return Self(
            name^, properties, FileIO.with_properties(properties.copy())
        )

    # ── the wire ─────────────────────────────────────────────────────────────

    def _with_catalog_id(self, body: String) -> String:
        """`CatalogId` spliced into a request object when `glue.id` is set."""
        if self.catalog_id == "":
            return body
        var rest = substr(body, 1, body.byte_length())
        var sep = String(",") if rest != "}" else String("")
        return '{"CatalogId":' + json_quote(self.catalog_id) + sep + rest

    def send(self, operation: String, body: String) raises -> Response:
        """One signed `AWSGlue.<operation>` request; the response whatever its
        status. Raises only on transport failure.

        Reads (`Get*`) are retried on throttling, 5xx and transport failures
        like any idempotent request; writes are sent once, because a `POST`
        Glue may have acted on must not be repeated blindly.
        """
        var payload = self._with_catalog_id(body)
        var headers = List[Header]()
        headers.append(Header("Content-Type", GLUE_CONTENT_TYPE))
        headers.append(Header("X-Amz-Target", GLUE_TARGET_PREFIX + operation))
        var signed = self.signer.sign(
            "POST", self.endpoint + "/", headers, payload.as_bytes()
        )
        if operation.startswith("Get"):
            var reader = self.client.copy()
            reader.retry.retry_non_idempotent = True
            return reader.post(self.endpoint + "/", payload.as_bytes(), signed)
        return self.client.post(self.endpoint + "/", payload.as_bytes(), signed)

    def call(self, operation: String, body: String) raises -> String:
        """`send`, raising a Glue error for anything but a 2xx."""
        var resp = self.send(operation, body)
        if not resp.ok():
            var err = glue_error(operation, resp)
            raise err^
        return resp.text()

    # ── namespaces ───────────────────────────────────────────────────────────

    def list_namespaces(self, parent: String = "") raises -> List[String]:
        """Every database, through every `GetDatabases` page. A parent has
        no children: Glue namespaces are one level deep."""
        var out = List[String]()
        if parent != "":
            return out^
        var token = String("")
        while True:
            var body = String("{}")
            if token != "":
                body = '{"NextToken":' + json_quote(token) + "}"
            var doc = parse_json(self.call("GetDatabases", body))
            var arr = doc.get(doc.root, "DatabaseList")
            if arr >= 0:
                for k in range(doc.size(arr)):
                    out.append(doc.req_string(doc.at(arr, k), "Name"))
            token = doc.opt_string(doc.root, "NextToken", "")
            if token == "":
                break
        return out^

    def _get_database(self, namespace: String) raises -> Response:
        _check_namespace(namespace)
        return self.send(
            "GetDatabase", '{"Name":' + json_quote(namespace) + "}"
        )

    def namespace_exists(self, namespace: String) raises -> Bool:
        if namespace == "" or "." in namespace:
            return False
        var resp = self._get_database(namespace)
        if resp.ok():
            return True
        if glue_error_type(resp) == ENTITY_NOT_FOUND:
            return False
        var err = glue_error("GetDatabase", resp)
        raise err^

    def load_namespace_properties(
        self, namespace: String
    ) raises -> Dict[String, String]:
        """The database's `Parameters`, plus `location` (`LocationUri`) and
        `Description` — PyIceberg's view of a Glue database."""
        var resp = self._get_database(namespace)
        if not resp.ok():
            if glue_error_type(resp) == ENTITY_NOT_FOUND:
                raise Error("iceberg: namespace does not exist: " + namespace)
            var err = glue_error("GetDatabase", resp)
            raise err^
        var doc = parse_json(resp.text())
        var db = doc.get(doc.root, "Database")
        var out = doc.string_map(db, "Parameters")
        var loc = doc.opt_string(db, "LocationUri", "")
        if loc != "":
            out["location"] = loc
        var d = doc.get(db, "Description")
        if d >= 0 and not doc.is_null(d):
            out["Description"] = doc.as_string(d)
        return out^

    @staticmethod
    def _database_input(
        namespace: String, properties: Dict[String, String]
    ) raises -> String:
        """`DatabaseInput`: `Description` and `location` have fields of their
        own, everything else is a parameter."""
        var params = Dict[String, String]()
        var out = String('{"Name":') + json_quote(namespace)
        for entry in properties.items():
            if entry.key == "Description":
                out += ',"Description":' + json_quote(entry.value)
            elif entry.key == "location":
                out += ',"LocationUri":' + json_quote(entry.value)
            else:
                params[entry.key] = entry.value
        out += ',"Parameters":' + string_map_json(params) + "}"
        return out^

    def create_namespace(
        mut self,
        namespace: String,
        properties: Dict[String, String] = Dict[String, String](),
    ) raises:
        _check_namespace(namespace)
        var resp = self.send(
            "CreateDatabase",
            '{"DatabaseInput":'
            + Self._database_input(namespace, properties)
            + "}",
        )
        if resp.ok():
            return
        if glue_error_type(resp) == ALREADY_EXISTS:
            raise Error("iceberg: namespace already exists: " + namespace)
        var err = glue_error("CreateDatabase", resp)
        raise err^

    def drop_namespace(mut self, namespace: String) raises:
        """Only an empty database can go — no table of any kind in it."""
        _check_namespace(namespace)
        var resp = self.send(
            "GetTables", '{"DatabaseName":' + json_quote(namespace) + "}"
        )
        if not resp.ok():
            if glue_error_type(resp) == ENTITY_NOT_FOUND:
                raise Error("iceberg: namespace does not exist: " + namespace)
            var err = glue_error("GetTables", resp)
            raise err^
        var doc = parse_json(resp.text())
        var arr = doc.get(doc.root, "TableList")
        if arr >= 0 and doc.size(arr) > 0:
            raise Error(
                "iceberg: namespace "
                + namespace
                + " is not empty: it has tables"
            )
        _ = self.call(
            "DeleteDatabase", '{"Name":' + json_quote(namespace) + "}"
        )

    def update_namespace_properties(
        mut self,
        namespace: String,
        var removals: List[String] = List[String](),
        var updates: Dict[String, String] = Dict[String, String](),
    ) raises -> NamespacePropertiesUpdateSummary:
        """Read, change, write back with `UpdateDatabase`."""
        var current = self.load_namespace_properties(namespace)
        var removed = List[String]()
        var missing = List[String]()
        for k in range(len(removals)):
            if removals[k] in updates:
                raise Error(
                    "iceberg: property is both removed and updated: "
                    + removals[k]
                )
            if removals[k] in current:
                removed.append(removals[k])
                _ = current.pop(removals[k])
            else:
                missing.append(removals[k])
        var updated = List[String]()
        for entry in updates.items():
            updated.append(entry.key)
            current[entry.key] = entry.value
        _ = self.call(
            "UpdateDatabase",
            '{"Name":'
            + json_quote(namespace)
            + ',"DatabaseInput":'
            + Self._database_input(namespace, current)
            + "}",
        )
        return NamespacePropertiesUpdateSummary(removed^, updated^, missing^)

    # ── tables ───────────────────────────────────────────────────────────────

    def list_glue_tables(self, namespace: String) raises -> List[GlueTable]:
        """Every table in the database, Iceberg or not, through every page."""
        _check_namespace(namespace)
        var out = List[GlueTable]()
        var token = String("")
        while True:
            var body = '{"DatabaseName":' + json_quote(namespace)
            if token != "":
                body += ',"NextToken":' + json_quote(token)
            body += "}"
            var resp = self.send("GetTables", body)
            if not resp.ok():
                if glue_error_type(resp) == ENTITY_NOT_FOUND:
                    raise Error(
                        "iceberg: namespace does not exist: " + namespace
                    )
                var err = glue_error("GetTables", resp)
                raise err^
            var doc = parse_json(resp.text())
            var arr = doc.get(doc.root, "TableList")
            if arr >= 0:
                for k in range(doc.size(arr)):
                    out.append(GlueTable.from_json(doc, doc.at(arr, k)))
            token = doc.opt_string(doc.root, "NextToken", "")
            if token == "":
                break
        return out^

    def list_tables(self, namespace: String) raises -> List[String]:
        """The Iceberg tables in the database; other Glue tables are skipped."""
        var all = self.list_glue_tables(namespace)
        var out = List[String]()
        for k in range(len(all)):
            if all[k].is_iceberg():
                out.append(all[k].name)
        return out^

    def get_glue_table(
        self, namespace: String, name: String
    ) raises -> GlueTable:
        """`GetTable`, Iceberg or not."""
        _check_namespace(namespace)
        var resp = self.send(
            "GetTable",
            '{"DatabaseName":'
            + json_quote(namespace)
            + ',"Name":'
            + json_quote(name)
            + "}",
        )
        if not resp.ok():
            if glue_error_type(resp) == ENTITY_NOT_FOUND:
                raise Error(
                    "iceberg: table does not exist: " + namespace + "." + name
                )
            var err = glue_error("GetTable", resp)
            raise err^
        var doc = parse_json(resp.text())
        var t = doc.get(doc.root, "Table")
        if t < 0:
            raise Error("iceberg: Glue GetTable answered without a Table")
        return GlueTable.from_json(doc, t)

    def _require_iceberg(
        self, glue: GlueTable, namespace: String, name: String
    ) raises:
        """Refuse what is not an Iceberg table."""
        if TABLE_TYPE not in glue.parameters:
            raise Error(
                "iceberg: Glue table "
                + namespace
                + "."
                + name
                + " has no table_type parameter; it is not an Iceberg table"
            )
        if not glue.is_iceberg():
            raise Error(
                "iceberg: Glue table "
                + namespace
                + "."
                + name
                + " is not an Iceberg table (table_type = "
                + glue.parameters.get(TABLE_TYPE, "")
                + ")"
            )

    def _table_of(
        self, glue: GlueTable, namespace: String, name: String
    ) raises -> Table:
        """Refuse what is not an Iceberg table; read what is."""
        self._require_iceberg(glue, namespace, name)
        var loc = glue.metadata_location()
        if loc == "":
            raise Error(
                "iceberg: Glue table "
                + namespace
                + "."
                + name
                + " has no metadata_location parameter"
            )
        var m = read_metadata_file(self.io, loc)
        return Table(m^, loc, self.io.copy(), namespace + "." + name)

    def load_table(self, namespace: String, name: String) raises -> Table:
        var glue = self.get_glue_table(namespace, name)
        return self._table_of(glue, namespace, name)

    def table_exists(self, namespace: String, name: String) raises -> Bool:
        try:
            _ = self.load_table(namespace, name)
            return True
        except:
            return False

    def default_table_location(
        self, namespace: String, name: String
    ) raises -> String:
        """The Hive layout PyIceberg uses for Glue: the database's
        `location` + `/<table>`, else `<warehouse>/<db>.db/<table>`."""
        var props = self.load_namespace_properties(namespace)
        var dbloc = props.get("location", "")
        if dbloc != "":
            while dbloc.endswith("/"):
                dbloc = substr(dbloc, 0, dbloc.byte_length() - 1)
            return dbloc + "/" + name
        if self.warehouse == "":
            raise Error(
                "iceberg: no location for "
                + namespace
                + "."
                + name
                + ": the database has none and no warehouse is set"
            )
        return self.warehouse + "/" + namespace + ".db/" + name

    def _create_glue_table(
        self, namespace: String, name: String, table_input: String
    ) raises:
        var resp = self.send(
            "CreateTable",
            '{"DatabaseName":'
            + json_quote(namespace)
            + ',"TableInput":'
            + table_input
            + "}",
        )
        if resp.ok():
            return
        var kind = glue_error_type(resp)
        if kind == ALREADY_EXISTS:
            raise Error(
                "iceberg: table already exists: " + namespace + "." + name
            )
        if kind == ENTITY_NOT_FOUND:
            raise Error("iceberg: namespace does not exist: " + namespace)
        var err = glue_error("CreateTable", resp)
        raise err^

    def create_table(
        mut self,
        namespace: String,
        name: String,
        schema: Schema,
        spec: PartitionSpec = PartitionSpec.unpartitioned(),
        var properties: Dict[String, String] = Dict[String, String](),
        format_version: Int = 2,
        location: String = String(""),
    ) raises -> Table:
        """`00000-<uuid>.metadata.json` under the table's location, then a
        Glue table pointing at it. A refused `CreateTable` takes the file back
        out."""
        _check_namespace(namespace)
        var loc = location
        if loc == "":
            loc = self.default_table_location(namespace, name)
        while loc.endswith("/"):
            loc = substr(loc, 0, loc.byte_length() - 1)
        var m = new_table_metadata(
            loc, schema, spec, properties^, format_version
        )
        var path = join_path(join_path(loc, "metadata"), metadata_file_name(0))
        self.io.write_new(path, m.to_json().as_bytes())
        m.metadata_file_location = path
        try:
            self._create_glue_table(
                namespace,
                name,
                glue_table_input_json(
                    name, m, path, String(""), Dict[String, String]()
                ),
            )
        except e:
            try:
                self.io.delete(path)
            except:
                pass
            raise e
        return Table(m^, path^, self.io.copy(), namespace + "." + name)

    def drop_table(mut self, namespace: String, name: String) raises:
        """Delete the Glue table, if it is an Iceberg one. As in PyIceberg, the
        data and metadata files stay where they are; they need not be readable.

        `DeleteTable` takes no condition, so the table is looked at first
        (`GetTable`)."""
        self._require_iceberg(
            self.get_glue_table(namespace, name), namespace, name
        )
        var resp = self.send(
            "DeleteTable",
            '{"DatabaseName":'
            + json_quote(namespace)
            + ',"Name":'
            + json_quote(name)
            + "}",
        )
        if resp.ok():
            return
        if glue_error_type(resp) == ENTITY_NOT_FOUND:
            raise Error(
                "iceberg: table does not exist: " + namespace + "." + name
            )
        var err = glue_error("DeleteTable", resp)
        raise err^

    def rename_table(
        mut self,
        from_namespace: String,
        from_name: String,
        to_namespace: String,
        to_name: String,
    ) raises -> Table:
        """Glue has no rename: create `to` with the same parameters, storage
        descriptor, owner and description — so pointing at the same metadata
        — then delete `from`. If the delete fails the new table is dropped
        again and the error raised."""
        var glue = self.get_glue_table(from_namespace, from_name)
        _ = self._table_of(glue, from_namespace, from_name)
        _check_namespace(to_namespace)
        var inp = String('{"Name":') + json_quote(to_name)
        inp += ',"TableType":' + json_quote(
            glue.table_type if glue.table_type != "" else EXTERNAL_TABLE
        )
        if glue.owner != "":
            inp += ',"Owner":' + json_quote(glue.owner)
        inp += ',"Parameters":' + string_map_json(glue.parameters)
        if glue.storage_descriptor != "":
            inp += ',"StorageDescriptor":' + glue.storage_descriptor
        if glue.has_description:
            inp += ',"Description":' + json_quote(glue.description)
        inp += "}"
        self._create_glue_table(to_namespace, to_name, inp)
        try:
            self.drop_table(from_namespace, from_name)
        except e:
            var note = String(" The new table was rolled back.")
            try:
                self.drop_table(to_namespace, to_name)
            except:
                note = (
                    " Rolling back "
                    + to_namespace
                    + "."
                    + to_name
                    + " failed too; remove it by hand."
                )
            raise Error(
                "iceberg: rename of "
                + from_namespace
                + "."
                + from_name
                + " could not drop the old table: "
                + String(e)
                + note
            )
        return self.load_table(to_namespace, to_name)

    # ── the commit path ──────────────────────────────────────────────────────

    def _swap(
        self,
        namespace: String,
        name: String,
        glue: GlueTable,
        old_location: String,
        new_metadata: TableMetadata,
        new_location: String,
    ) raises -> Int:
        """`UpdateTable` behind the `VersionId` the commit was planned
        against. `_SWAPPED`, or `_CONFLICT` for a concurrent modification;
        anything else raises — a 5xx or a transport failure as
        `CommitStateUnknown`."""
        if glue.version_id == "":
            raise Error(
                "iceberg: cannot commit "
                + namespace
                + "."
                + name
                + ": Glue returned no VersionId to lock on"
            )
        var body = String('{"DatabaseName":') + json_quote(namespace)
        body += ',"TableInput":' + glue_table_input_json(
            name,
            new_metadata,
            new_location,
            old_location,
            glue.parameters.copy(),
        )
        body += ',"SkipArchive":' + (
            String("true") if self.skip_archive else String("false")
        )
        body += ',"VersionId":' + json_quote(glue.version_id) + "}"
        var resp: Response
        try:
            resp = self.send("UpdateTable", body)
        except e:
            raise _unknown_state(
                namespace, name, "failed in transport (" + String(e) + ")"
            )
        if resp.ok():
            return _SWAPPED
        if resp.status >= 500:
            raise _unknown_state(
                namespace,
                name,
                "returned "
                + String(resp.status)
                + " ("
                + glue_error_type(resp)
                + ": "
                + glue_error_message(resp)
                + ")",
            )
        if glue_error_type(resp) == CONCURRENT_MODIFICATION:
            return _CONFLICT
        if glue_error_type(resp) == ENTITY_NOT_FOUND:
            raise Error(
                "iceberg: table does not exist: " + namespace + "." + name
            )
        var err = glue_error("UpdateTable", resp)
        raise err^

    def swap_metadata_location(
        self,
        namespace: String,
        name: String,
        glue: GlueTable,
        new_metadata: TableMetadata,
        new_location: String,
    ) raises -> Bool:
        """The bare pointer swap, for callers that wrote `new_location`
        themselves: True if Glue took it, False if `glue.version_id` was no
        longer current. The previous location is the one `glue` names."""
        return (
            self._swap(
                namespace,
                name,
                glue,
                glue.metadata_location(),
                new_metadata,
                new_location,
            )
            == _SWAPPED
        )

    def _commit(
        self,
        namespace: String,
        name: String,
        glue: GlueTable,
        loaded: Table,
        var metadata: TableMetadata,
    ) raises -> Optional[Table]:
        """Write `metadata` as the next version and swap it in. The new table
        on success, None on a conflict (the file is deleted again)."""
        var version = next_metadata_version(metadata)
        var new_path = join_path(
            dirname(loaded.metadata_location), metadata_file_name(version)
        )
        var forgotten = trim_metadata_log(metadata)
        self.io.write_new(new_path, metadata.to_json().as_bytes())
        var outcome: Int
        try:
            outcome = self._swap(
                namespace,
                name,
                glue,
                loaded.metadata_location,
                metadata,
                new_path,
            )
        except e:
            # Unknown state keeps the file: the table may point at it now.
            if "CommitStateUnknown" not in String(e):
                try:
                    self.io.delete(new_path)
                except:
                    pass
            raise e
        if outcome == _CONFLICT:
            try:
                self.io.delete(new_path)
            except:
                pass
            return None
        if len(forgotten) > 0 and delete_after_commit(metadata):
            _ = delete_metadata_files(self.io, forgotten)
        var out = loaded.copy()
        out.metadata = metadata^
        out.metadata.metadata_file_location = new_path
        out.metadata_location = new_path^
        return out^

    def _conflict_error(
        self, namespace: String, name: String, attempts: Int
    ) -> Error:
        return Error(
            "iceberg: commit failed — table has been updated by another"
            " process (Glue ConcurrentModificationException, "
            + String(attempts)
            + " attempts): "
            + namespace
            + "."
            + name
        )

    def commit_append(
        mut self,
        namespace: String,
        name: String,
        data_files: List[DataFile],
        retries: Int = 4,
        branch: String = MAIN_BRANCH,
    ) raises -> Table:
        """Commit already-written data files as one append snapshot (to
        `branch`, whose head is then the parent, when it is not `main`)."""
        var attempt = 0
        while True:
            var glue = self.get_glue_table(namespace, name)
            var loaded = self._table_of(glue, namespace, name)
            var result = onto_branch(
                prepare_append(
                    loaded.io,
                    branch_state(loaded.metadata, branch),
                    data_files.copy(),
                    Dict[String, String](),
                ),
                loaded.metadata,
                branch,
            )
            var done = self._commit(
                namespace, name, glue, loaded, result.metadata.copy()
            )
            if done:
                return done.take()
            attempt += 1
            if attempt > retries:
                raise self._conflict_error(namespace, name, attempt)

    def append(
        mut self,
        namespace: String,
        name: String,
        batches: List[RecordBatch],
        retries: Int = 4,
        branch: String = MAIN_BRANCH,
    ) raises -> Table:
        """Write `batches` into the table's location, then commit them (to
        `branch` when it is not `main`)."""
        var loaded = self.load_table(namespace, name)
        # A tag is refused before anything is written.
        _ = branch_state(loaded.metadata, branch)
        var options = WriteOptions.from_properties(loaded.metadata.properties)
        var files = write_data_files(
            loaded.io,
            loaded.metadata.location,
            batches,
            loaded.metadata.schema(),
            loaded.metadata.spec(),
            loaded.metadata.default_sort_order_id,
            options,
        )
        return self.commit_append(namespace, name, files, retries, branch)

    def commit_change(
        mut self,
        namespace: String,
        name: String,
        kind: Int,
        filter_dsl: String,
        batches: List[RecordBatch],
        mode: String,
        retries: Int = 4,
        isolation_level: String = String(""),
        branch: String = MAIN_BRANCH,
    ) raises -> Table:
        """A delete or an overwrite. An overwrite without an
        `isolation_level` is re-planned from scratch after a conflict; a
        delete, and an overwrite with one, are planned once and committed by
        `commit_planned`'s rules. To `branch`, planned against its head, when
        it is not `main`.
        """
        if kind == COMMIT_DELETE or isolation_level != "":
            var start = self.load_table(namespace, name)
            var state = branch_state(start.metadata, branch)
            var planned: PlannedChange
            if kind == COMMIT_DELETE:
                planned = plan_delete_where(
                    start.io, state, filter_dsl, mode, isolation_level
                )
            elif kind == COMMIT_OVERWRITE:
                planned = plan_overwrite(
                    start.io, state, batches, filter_dsl, isolation_level
                )
            else:
                planned = plan_dynamic_partition_overwrite(
                    start.io, state, batches, isolation_level
                )
            return self.commit_planned(
                namespace, name, planned, retries, branch
            )
        var attempt = 0
        while True:
            var glue = self.get_glue_table(namespace, name)
            var loaded = self._table_of(glue, namespace, name)
            var state = branch_state(loaded.metadata, branch)
            var result: AppendResult
            if kind == COMMIT_OVERWRITE:
                result = prepare_overwrite(
                    loaded.io, state, batches, filter_dsl
                )
            else:
                result = prepare_dynamic_partition_overwrite(
                    loaded.io, state, batches
                )
            result = onto_branch(result^, loaded.metadata, branch)
            var done = self._commit(
                namespace, name, glue, loaded, result.metadata.copy()
            )
            if done:
                return done.take()
            attempt += 1
            if attempt > retries:
                raise self._conflict_error(namespace, name, attempt)

    def commit_planned(
        mut self,
        namespace: String,
        name: String,
        planned: PlannedChange,
        retries: Int = 4,
        branch: String = MAIN_BRANCH,
    ) raises -> Table:
        """Commit a change planned once (`plan_delete`, `plan_overwrite`,
        `plan_dynamic_partition_overwrite`) on a state of the table that may
        be older than the catalog's.

        Each attempt loads the table, checks the commits since the change's
        starting snapshot against the head of `branch`
        (`isolation.apply_planned`) and commits the same files on top of it.
        A `ConcurrentModificationException` tries again; a validation failure
        raises at once, before anything is written.
        """
        var attempt = 0
        while True:
            var glue = self.get_glue_table(namespace, name)
            var loaded = self._table_of(glue, namespace, name)
            var result = onto_branch(
                apply_planned(
                    loaded.io, branch_state(loaded.metadata, branch), planned
                ),
                loaded.metadata,
                branch,
            )
            var done = self._commit(
                namespace, name, glue, loaded, result.metadata.copy()
            )
            if done:
                return done.take()
            attempt += 1
            if attempt > retries:
                raise self._conflict_error(namespace, name, attempt)

    def update_schema(
        mut self,
        namespace: String,
        name: String,
        update: UpdateSchema,
        retries: Int = 4,
    ) raises -> Table:
        """Schema changes through the same swap; the Glue columns follow."""
        var attempt = 0
        while True:
            var glue = self.get_glue_table(namespace, name)
            var loaded = self._table_of(glue, namespace, name)
            var c = prepare_schema_update(loaded.metadata, update)
            if not c.changed:
                return loaded^
            var done = self._commit(
                namespace, name, glue, loaded, c.metadata.copy()
            )
            if done:
                return done.take()
            attempt += 1
            if attempt > retries:
                raise self._conflict_error(namespace, name, attempt)

    def update_spec(
        mut self,
        namespace: String,
        name: String,
        update: UpdateSpec,
        retries: Int = 4,
    ) raises -> Table:
        """Partition spec changes through the same swap."""
        var attempt = 0
        while True:
            var glue = self.get_glue_table(namespace, name)
            var loaded = self._table_of(glue, namespace, name)
            var c = prepare_spec_update(loaded.metadata, update)
            if not c.changed:
                return loaded^
            var done = self._commit(
                namespace, name, glue, loaded, c.metadata.copy()
            )
            if done:
                return done.take()
            attempt += 1
            if attempt > retries:
                raise self._conflict_error(namespace, name, attempt)

    def compute_table_stats(
        mut self,
        namespace: String,
        name: String,
        columns: List[String] = List[String](),
        retries: Int = 4,
    ) raises -> Table:
        """Sketch `columns` (every top-level primitive column when empty) over
        the current snapshot, write the Puffin statistics file into the
        table's location and commit it as that snapshot's statistics
        (`set-statistics`) through the same swap.

        A `ConcurrentModificationException` deletes both files, reloads and
        sketches whatever snapshot is current then. An unknown outcome keeps
        them, because the table may point at them now. See `iceberg.stats`;
        `Table.column_ndv` reads the estimates back.
        """
        var attempt = 0
        while True:
            var glue = self.get_glue_table(namespace, name)
            var loaded = self._table_of(glue, namespace, name)
            var stats = write_table_stats(loaded.io, loaded.metadata, columns)
            var done: Optional[Table]
            try:
                done = self._commit(
                    namespace,
                    name,
                    glue,
                    loaded,
                    with_statistics(loaded.metadata, stats),
                )
            except e:
                if "CommitStateUnknown" not in String(e):
                    try:
                        loaded.io.delete(stats.statistics_path)
                    except:
                        pass
                raise e
            if done:
                return done.take()
            try:
                loaded.io.delete(stats.statistics_path)
            except:
                pass
            attempt += 1
            if attempt > retries:
                raise self._conflict_error(namespace, name, attempt)

    def manage_snapshots(
        mut self,
        namespace: String,
        name: String,
        update: ManageSnapshots,
        retries: Int = 4,
    ) raises -> Table:
        """Branch and tag changes through the same swap.

        A `ConcurrentModificationException` reloads and applies the same
        changes to the refs that are there then, refusing them if they no
        longer make sense. Changes that leave the refs as they are commit
        nothing.
        """
        var attempt = 0
        while True:
            var glue = self.get_glue_table(namespace, name)
            var loaded = self._table_of(glue, namespace, name)
            var c = prepare_ref_update(loaded.metadata, update)
            if not c.changed():
                return loaded^
            var done = self._commit(
                namespace, name, glue, loaded, c.metadata.copy()
            )
            if done:
                return done.take()
            attempt += 1
            if attempt > retries:
                raise self._conflict_error(namespace, name, attempt)

    def delete_where(
        mut self,
        namespace: String,
        name: String,
        filter_dsl: String,
        mode: String = String(""),
        retries: Int = 4,
        isolation_level: String = String(""),
        branch: String = MAIN_BRANCH,
    ) raises -> Table:
        """`DELETE FROM t WHERE <filter>`, committed through the catalog."""
        return self.commit_change(
            namespace,
            name,
            COMMIT_DELETE,
            filter_dsl,
            List[RecordBatch](),
            mode,
            retries,
            isolation_level,
            branch,
        )

    def overwrite(
        mut self,
        namespace: String,
        name: String,
        batches: List[RecordBatch],
        filter_dsl: String = String('["true"]'),
        retries: Int = 4,
        isolation_level: String = String(""),
        branch: String = MAIN_BRANCH,
    ) raises -> Table:
        """Delete what the filter matches and add `batches`, in one snapshot."""
        return self.commit_change(
            namespace,
            name,
            COMMIT_OVERWRITE,
            filter_dsl,
            batches,
            String(""),
            retries,
            isolation_level,
            branch,
        )

    def update(
        mut self,
        namespace: String,
        name: String,
        filter_dsl: String,
        assignments_json: String,
        mode: String = String(""),
        retries: Int = 4,
        isolation_level: String = String(""),
        branch: String = MAIN_BRANCH,
    ) raises -> Table:
        """`UPDATE t SET <assignments_json> WHERE <filter_dsl>`, committed
        through the catalog as one `overwrite` snapshot (see
        `Table.update`). Planned once and checked at `isolation_level` (else
        `write.update.isolation-level`, else `serializable`) against whatever
        was committed in between. Raises when the filter matches nothing."""
        var loaded = self.load_table(namespace, name)
        var planned = plan_update_where(
            loaded.io,
            branch_state(loaded.metadata, branch),
            filter_dsl,
            assignments_json,
            mode,
            isolation_level,
        )
        return self.commit_planned(namespace, name, planned, retries, branch)

    def merge(
        mut self,
        namespace: String,
        name: String,
        batch: RecordBatch,
        on: List[String],
        mode: String = String(""),
        retries: Int = 4,
        isolation_level: String = String(""),
        branch: String = MAIN_BRANCH,
    ) raises -> Table:
        """Upsert `batch` on the key columns `on`, committed through the
        catalog as one `overwrite` snapshot (see `Table.merge`). Planned once
        and checked at `isolation_level` (else `write.merge.isolation-level`,
        else `serializable`) against whatever was committed in between."""
        var loaded = self.load_table(namespace, name)
        var planned = plan_merge_on(
            loaded.io,
            branch_state(loaded.metadata, branch),
            batch,
            on,
            mode,
            isolation_level,
        )
        return self.commit_planned(namespace, name, planned, retries, branch)

    def dynamic_partition_overwrite(
        mut self,
        namespace: String,
        name: String,
        batches: List[RecordBatch],
        retries: Int = 4,
        isolation_level: String = String(""),
        branch: String = MAIN_BRANCH,
    ) raises -> Table:
        """Replace exactly the partitions the new rows land in."""
        return self.commit_change(
            namespace,
            name,
            COMMIT_DYNAMIC,
            String('["true"]'),
            batches,
            String(""),
            retries,
            isolation_level,
            branch,
        )
