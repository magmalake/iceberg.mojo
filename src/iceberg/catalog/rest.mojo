"""Iceberg REST catalog — URLs, headers, responses, and the socket.

The socket is objectstore.mojo's `HttpClient`, a libcurl-backed client behind a
fixed-arity C shim. It exists because no Mojo HTTP package resolves from conda
on either of this repo's environments (floki, flare, lightbug-http and
fire-http were all tried; all reported "no candidates were found"), and an
Iceberg REST catalog is HTTPS or nothing.

Three layers, separable and separately tested:

* `RestCatalogConfig` builds the URLs and headers for `GET /v1/config`,
  `loadTable`, `listNamespaces` and `listTables`, including the `prefix` a
  config response can prepend to every subsequent path, bearer authorization,
  and the `X-Iceberg-Access-Delegation: vended-credentials` header.
* `LoadTableResult` parses a `loadTable` response body — the inline
  `metadata`, its `metadata-location`, per-table `config`, and
  `storage-credentials` — into a real `TableMetadata`.
* `RestCatalog` puts a client behind them, maps HTTP status codes onto Iceberg
  error types, and hands back a `Table` whose `FileIO` is already configured
  with whatever the catalog vended.
"""

from std.collections import Dict
from std.memory import ArcPointer

from objectstore.http import Header, HttpClient, Response
from parquet import RecordBatch

from ..append import AppendResult, prepare_append
from ..delete import (
    plan_delete_where,
    plan_dynamic_partition_overwrite,
    plan_overwrite,
    prepare_dynamic_partition_overwrite,
    prepare_overwrite,
)
from ..isolation import PlannedChange, apply_planned
from ..row_update import plan_merge_on, plan_update_where
from ..io import FileIO
from ..json import json_quote, parse_json, substr
from ..manifest import DataFile
from ..manage_snapshots import (
    ManageSnapshots,
    assert_ref_json,
    branch_state,
    onto_branch,
    prepare_ref_update,
    ref_update_body,
    set_snapshot_ref_json,
)
from ..metadata import MAIN_BRANCH, REF_BRANCH, SnapshotRef, TableMetadata
from ..schema import Schema
from ..stats import set_statistics_body, write_table_stats
from ..transforms import PartitionSpec
from ..update_schema import (
    UpdateSchema,
    prepare_schema_update,
    schema_update_body,
)
from ..update_spec import UpdateSpec, prepare_spec_update, spec_update_body
from ..util import uuid4
from ..write import WriteOptions, write_data_files
from ..variant import check_variant_rules
from .aws import AwsSigner
from .filesystem import Table
from .oauth2 import OAuth2Config, OAuth2Session


comptime ACCESS_DELEGATION_HEADER = String("X-Iceberg-Access-Delegation")

comptime COMMIT_DELETE = 0
comptime COMMIT_OVERWRITE = 1
comptime COMMIT_DYNAMIC = 2
comptime VENDED_CREDENTIALS = String("vended-credentials")
comptime REMOTE_SIGNING = String("remote-signing")


@fieldwise_init
struct StorageCredential(Copyable, Movable):
    """One entry of a `loadTable` response's `storage-credentials`."""

    var prefix: String
    var config: Dict[String, String]


struct LoadTableResult(Copyable, Movable):
    """A parsed `LoadTableResult` body."""

    var metadata_location: String
    var has_metadata_location: Bool
    var metadata: TableMetadata
    var config: Dict[String, String]
    var storage_credentials: List[StorageCredential]

    def __init__(
        out self,
        var metadata_location: String,
        has_metadata_location: Bool,
        var metadata: TableMetadata,
        var config: Dict[String, String],
        var storage_credentials: List[StorageCredential],
    ):
        self.metadata_location = metadata_location^
        self.has_metadata_location = has_metadata_location
        self.metadata = metadata^
        self.config = config^
        self.storage_credentials = storage_credentials^

    @staticmethod
    def parse(body: String) raises -> Self:
        var doc = parse_json(body)
        var root = doc.root
        var mi = doc.get(root, "metadata")
        if mi < 0:
            raise Error("iceberg: loadTable response has no 'metadata' object")
        var m = TableMetadata.from_json(doc, mi)
        var loc = String("")
        var has_loc = False
        var li = doc.get(root, "metadata-location")
        if li >= 0 and not doc.is_null(li):
            loc = doc.as_string(li)
            has_loc = True
            m.metadata_file_location = loc
        var creds = List[StorageCredential]()
        var sc = doc.get(root, "storage-credentials")
        if sc >= 0 and not doc.is_null(sc):
            for k in range(doc.size(sc)):
                var e = doc.at(sc, k)
                creds.append(
                    StorageCredential(
                        doc.opt_string(e, "prefix", ""),
                        doc.string_map(e, "config"),
                    )
                )
        return Self(loc^, has_loc, m^, doc.string_map(root, "config"), creds^)


struct RestCatalogConfig(Copyable, Movable):
    """URL and header construction for the REST catalog API."""

    var uri: String
    var prefix: String
    """The `prefix` a `GET /v1/config` response asks clients to insert."""
    var token: String
    var has_token: Bool
    var warehouse: String
    var vend_credentials: Bool
    var extra_headers: List[Header]
    var sigv4: Bool
    """Sign every request with SigV4 (`rest.sigv4-enabled`)."""
    var signer: AwsSigner
    var oauth2: OAuth2Config
    """How `RestCatalog` obtains and renews a token (`with_credential`)."""

    def __init__(out self, var uri: String):
        var u = uri^
        while u.endswith("/"):
            u = substr(u, 0, u.byte_length() - 1)
        self.uri = u^
        self.prefix = ""
        self.token = ""
        self.has_token = False
        self.warehouse = ""
        self.vend_credentials = False
        self.extra_headers = []
        self.sigv4 = False
        self.signer = AwsSigner()
        self.oauth2 = OAuth2Config()

    def with_token(mut self, var token: String):
        self.token = token^
        self.has_token = True

    def with_credential(
        mut self, var credential: String, var scope: String = ""
    ):
        """Log in with OAuth2 client credentials (`client-id:client-secret`),
        for `scope` or else `catalog`.

        `RestCatalog` obtains the token, and renews it before it expires. It
        is used instead of a `with_token` one."""
        self.oauth2.properties["credential"] = credential^
        if scope != "":
            self.oauth2.properties["scope"] = scope^

    def with_warehouse(mut self, var warehouse: String):
        self.warehouse = warehouse^

    def with_sigv4(mut self, var signer: AwsSigner):
        """Sign every request with SigV4 using `signer`."""
        self.signer = signer^
        self.sigv4 = True

    def apply_properties(mut self, props: Dict[String, String]) raises:
        """PyIceberg's REST catalog properties: `token`, `warehouse`, the
        OAuth2 ones (`credential`, `scope`, `oauth2-server-uri` and the rest;
        see `iceberg.catalog.oauth2`), and
        `rest.sigv4-enabled` with `rest.signing-name` (default `execute-api`;
        `glue` for Glue's Iceberg endpoint), `rest.signing-region` and the
        `client.*` credentials (see `iceberg.catalog.aws`)."""
        if "token" in props:
            self.with_token(props["token"])
        if "warehouse" in props:
            self.with_warehouse(props["warehouse"])
        self.oauth2.apply_properties(props)
        var enabled = props.get("rest.sigv4-enabled", "false").lower()
        if enabled == "true" or enabled == "1":
            var service = props.get("rest.signing-name", "execute-api")
            self.with_sigv4(
                AwsSigner.from_properties(
                    props, "rest", service^, "rest.signing-region"
                )
            )

    def _base(self) -> String:
        if self.prefix == "":
            return self.uri + "/v1"
        return self.uri + "/v1/" + self.prefix

    # ── endpoints ──────────────────────────────────────────────────────────
    def config_url(self) -> String:
        """`GET /v1/config` — always unprefixed; it is what supplies a prefix.
        """
        var u = self.uri + "/v1/config"
        if self.warehouse != "":
            u += "?warehouse=" + url_encode(self.warehouse)
        return u^

    def namespaces_url(self, parent: String = "") -> String:
        var u = self._base() + "/namespaces"
        if parent != "":
            u += "?parent=" + url_encode(encode_namespace(parent))
        return u^

    def tables_url(self, namespace: String) -> String:
        return (
            self._base()
            + "/namespaces/"
            + url_encode(encode_namespace(namespace))
            + "/tables"
        )

    def commit_table_url(self, namespace: String, table: String) -> String:
        return self.load_table_url(namespace, table)

    def load_table_url(self, namespace: String, table: String) -> String:
        return self.tables_url(namespace) + "/" + url_encode(table)

    def headers(self) -> List[Header]:
        """The headers of every request, with the `with_token` token. A
        `RestCatalog` puts the token of its OAuth2 session there instead."""
        return self.headers_with(self.token if self.has_token else "")

    def headers_with(self, bearer: String) -> List[Header]:
        var out = List[Header]()
        out.append(Header("Accept", "application/json"))
        out.append(Header("Content-Type", "application/json"))
        if bearer != "":
            out.append(Header("Authorization", "Bearer " + bearer))
        if self.vend_credentials:
            out.append(Header(ACCESS_DELEGATION_HEADER, VENDED_CREDENTIALS))
        for k in range(len(self.extra_headers)):
            out.append(self.extra_headers[k].copy())
        return out^

    def request_headers(
        self, method: String, url: String, body: Span[UInt8, _]
    ) raises -> List[Header]:
        """`headers()`, signed with SigV4 when it is enabled."""
        if not self.sigv4:
            return self.headers()
        return self.signer.sign(method, url, self.headers(), body)

    def apply_config(mut self, body: String) raises:
        """Absorb a `GET /v1/config` response: `prefix`, `token` and the
        OAuth2 properties, from `overrides` and then `defaults`."""
        var doc = parse_json(body)
        var overrides = doc.string_map(doc.root, "overrides")
        var defaults = doc.string_map(doc.root, "defaults")
        if "prefix" in overrides:
            self.prefix = overrides["prefix"]
        elif "prefix" in defaults:
            self.prefix = defaults["prefix"]
        if "token" in overrides:
            self.with_token(overrides["token"])
        elif "token" in defaults and not self.has_token:
            self.with_token(defaults["token"])
        self.oauth2.apply_server(defaults, overrides, self.uri)

    # ── responses that need no transport ───────────────────────────────────
    @staticmethod
    def parse_namespaces(body: String) raises -> List[String]:
        """`ListNamespacesResponse` -> dotted namespace names."""
        var doc = parse_json(body)
        var out = List[String]()
        var arr = doc.get(doc.root, "namespaces")
        if arr < 0:
            return out^
        for k in range(doc.size(arr)):
            var levels = doc.at(arr, k)
            var name = String("")
            for j in range(doc.size(levels)):
                if j > 0:
                    name += "."
                name += doc.as_string(doc.at(levels, j))
            out.append(name^)
        return out^

    @staticmethod
    def parse_tables(body: String) raises -> List[String]:
        """`ListTablesResponse` -> table names."""
        var doc = parse_json(body)
        var out = List[String]()
        var arr = doc.get(doc.root, "identifiers")
        if arr < 0:
            return out^
        for k in range(doc.size(arr)):
            out.append(doc.req_string(doc.at(arr, k), "name"))
        return out^


def encode_namespace(dotted: String) -> String:
    """Multipart namespaces travel as one path segment joined by 0x1F."""
    var out = List[UInt8]()
    var b = dotted.as_bytes()
    for k in range(len(b)):
        if b[k] == 46:  # '.'
            out.append(0x1F)
        else:
            out.append(b[k])
    return String(StringSpan(unsafe_from_utf8=Span(out)))


comptime _HEXUP = String("0123456789ABCDEF")


def url_encode(s: String) -> String:
    """Percent-encode everything outside the unreserved set."""
    var out = String("")
    var b = s.as_bytes()
    for k in range(len(b)):
        var c = b[k]
        var unreserved = (
            (c >= 48 and c <= 57)
            or (c >= 65 and c <= 90)
            or (c >= 97 and c <= 122)
            or c == 45
            or c == 46
            or c == 95
            or c == 126
        )
        if unreserved:
            out += String(StringSpan(unsafe_from_utf8=Span(b)[k : k + 1]))
        else:
            out += "%"
            out += String(_HEXUP[byte=Int(c >> 4)])
            out += String(_HEXUP[byte=Int(c & 0xF)])
    return out^


# ── the socket ──────────────────────────────────────────────────────────────
def rest_error(what: String, resp: Response) raises -> Error:
    """Turn a REST error response into an Error naming what actually happened.

    The spec's `ErrorModel` carries `{"error": {"message", "type", "code"}}`;
    servers that do not send one still leave a status code worth reporting.
    """
    var detail = String("")
    try:
        var doc = parse_json(resp.text())
        var e = doc.get(doc.root, "error")
        if e >= 0:
            var msg = doc.opt_string(e, "message", "")
            var kind = doc.opt_string(e, "type", "")
            if kind != "":
                detail = kind + ": " + msg
            else:
                detail = msg^
    except:
        detail = resp.body_excerpt(200)

    var name = String("error")
    if resp.status == 400:
        name = String("bad request")
    elif resp.status == 401:
        name = String("not authenticated")
    elif resp.status == 403:
        name = String("forbidden")
    elif resp.status == 404:
        name = String("not found")
    elif resp.status == 409:
        name = String("conflict")
    elif resp.status == 419:
        name = String("credentials expired")
    elif resp.status == 503:
        name = String("service unavailable")
    elif resp.status >= 500:
        name = String("server error")
    return Error(
        "iceberg: "
        + what
        + " failed with "
        + String(resp.status)
        + " ("
        + name
        + ")"
        + (": " + detail if detail != "" else "")
    )


struct RestCatalog(Copyable, Movable):
    """An Iceberg REST catalog reachable over HTTP(S).

    ```mojo
    var cat = RestCatalog("https://catalog.example.com")
    cat.config.with_token(token)         # or with_credential("id:secret")
    cat.config.vend_credentials = True
    cat.connect()                        # GET /v1/config, absorb the prefix
    var t = cat.load_table("db", "orders")
    ```

    `connect()` is separate from construction because it does I/O, and a caller
    that already knows the prefix (or is talking to a server without one) can
    skip it.
    """

    var config: RestCatalogConfig
    var client: HttpClient
    var io: FileIO
    """The `FileIO` template every loaded table starts from — rebases and
    storage properties set here survive into each table."""
    var auth: ArcPointer[OAuth2Session]
    """The OAuth2 tokens; copies of this catalog share them."""

    def __init__(out self, var uri: String):
        self.config = RestCatalogConfig(uri^)
        self.client = HttpClient()
        self.io = FileIO.local()
        self.auth = ArcPointer(OAuth2Session())

    def __init__(out self, var config: RestCatalogConfig, var io: FileIO):
        self.config = config^
        self.client = HttpClient()
        self.io = io^
        self.auth = ArcPointer(OAuth2Session())

    def _static_token(self) -> String:
        return self.config.token.copy() if self.config.has_token else String()

    def _headers(self, table_url: String = "") raises -> List[Header]:
        """`config.headers()` with a token that is good now: the one the
        catalog issued for the table at `table_url`, if it did."""
        return self.config.headers_with(
            self.auth[].bearer(
                self.config.oauth2,
                self.config.uri,
                self._static_token(),
                self.client,
                table_url,
            )
        )

    def _request_headers(
        self, method: String, url: String, body: Span[UInt8, _]
    ) raises -> List[Header]:
        """`_headers()`, signed with SigV4 when it is enabled."""
        if not self.config.sigv4:
            return self._headers()
        return self.config.signer.sign(method, url, self._headers(), body)

    def _note_table(
        self, namespace: String, table: String, config: Dict[String, String]
    ):
        self.auth[].note_table(
            self.config.oauth2,
            self._static_token(),
            self.config.load_table_url(namespace, table),
            config,
        )

    def _get(self, url: String, what: String) raises -> String:
        var resp = self.client.get(
            url,
            self._request_headers(
                "GET", url, Span[UInt8, ImmUnsafeUntrackedOrigin]()
            ),
        )
        if not resp.ok():
            var err = rest_error(what, resp)
            raise err^
        return resp.text()

    def _post(self, url: String, body: String, what: String) raises -> String:
        var resp = self.client.post(
            url,
            body.as_bytes(),
            self._request_headers("POST", url, body.as_bytes()),
        )
        if not resp.ok():
            var err = rest_error(what, resp)
            raise err^
        return resp.text()

    def connect(mut self) raises:
        """`GET /v1/config` — absorbs `overrides`, `defaults` and `prefix`."""
        var body = self._get(self.config.config_url(), "GET /v1/config")
        self.config.apply_config(body)

    def list_namespaces(self, parent: String = "") raises -> List[String]:
        return RestCatalogConfig.parse_namespaces(
            self._get(
                self.config.namespaces_url(parent), "GET /v1/.../namespaces"
            )
        )

    def list_tables(self, namespace: String) raises -> List[String]:
        return RestCatalogConfig.parse_tables(
            self._get(self.config.tables_url(namespace), "GET /v1/.../tables")
        )

    def load_table_result(
        self, namespace: String, table: String
    ) raises -> LoadTableResult:
        var res = LoadTableResult.parse(
            self._get(
                self.config.load_table_url(namespace, table),
                "loadTable " + namespace + "." + table,
            )
        )
        self._note_table(namespace, table, res.config)
        return res^

    def table_exists(self, namespace: String, table: String) raises -> Bool:
        var url = self.config.load_table_url(namespace, table)
        var resp = self.client.head(
            url,
            self._request_headers(
                "HEAD", url, Span[UInt8, ImmUnsafeUntrackedOrigin]()
            ),
        )
        if resp.status == 404:
            return False
        if not resp.ok():
            var err = rest_error("HEAD " + namespace + "." + table, resp)
            raise err^
        return True

    def load_table(self, namespace: String, table: String) raises -> Table:
        """Load a table, configuring its `FileIO` from what the catalog says.

        The table's own `config` becomes storage properties (`s3.endpoint`,
        `s3.region`, …) and every `storage-credentials` entry is registered
        under its prefix, so a vended, per-prefix STS credential is used for
        exactly the objects it was issued for.
        """
        var res = self.load_table_result(namespace, table)
        var io = self.io.copy()
        for entry in res.config.items():
            io.set(entry.key, entry.value)
        for k in range(len(res.storage_credentials)):
            io.add_storage_credential(
                res.storage_credentials[k].prefix,
                res.storage_credentials[k].config.copy(),
            )
        var loc = res.metadata_location.copy()
        var m = res.metadata.copy()
        if m.location != "":
            io.with_base(m.location)
        return Table(m^, loc^, io^, namespace + "." + table)

    # ── writing ────────────────────────────────────────────────────────────
    def _commit(
        self,
        namespace: String,
        table: String,
        body: String,
        idempotency_key: String,
        what: String,
    ) raises -> Response:
        """One `POST .../tables/{table}`, with the `Idempotency-Key` header.

        The key is the same across retries of the *same* commit, so a server
        that saw the request but could not answer can recognise the repeat
        rather than applying it twice.
        """
        var url = self.config.commit_table_url(namespace, table)
        var headers = self._headers(url)
        headers.append(Header("Idempotency-Key", idempotency_key))
        if self.config.sigv4:
            headers = self.config.signer.sign(
                "POST", url, headers, body.as_bytes()
            )
        return self.client.post(url, body.as_bytes(), headers)

    def commit_append(
        self,
        namespace: String,
        table: String,
        data_files: List[DataFile],
        retries: Int = 4,
        spec_id: Int = -1,
        branch: String = MAIN_BRANCH,
    ) raises -> Table:
        """Commit already-written data files as one append snapshot.

        Optimistic concurrency, the way the REST spec defines it: the request
        carries `assert-table-uuid` and `assert-ref-snapshot-id` for `main`
        (or for `branch`, whose head is then the parent and the only ref that
        moves; see `iceberg.manage_snapshots`),
        so a server whose `main` has moved answers **409** and this reloads,
        rebuilds the snapshot against the new parent — the data files are
        still valid, only the manifest list has to be rewritten — and tries
        again. A **5xx** is *not* retried: the commit may well have been
        applied, and the caller is told the state is unknown rather than
        being handed a second attempt at the same append.

        Each attempt writes a fresh manifest and manifest list; the ones a
        refused attempt wrote are orphaned, exactly as in every other
        implementation, and are nobody's to read.

        There is no `next-row-id` update in the spec's `TableUpdate` list. A
        v3 server derives it from the snapshot's `first-row-id` plus its
        `added-rows`, both of which `add-snapshot` carries.
        """
        var loaded = self.load_table(namespace, table)
        var key = uuid4()
        # The spec the files are partitioned by: the default when they were
        # handed over, unless the caller says which. A retry after a
        # concurrent spec change keeps it.
        var written_spec = (
            spec_id if spec_id >= 0 else loaded.metadata.default_spec_id
        )
        var attempt = 0
        while True:
            var result = onto_branch(
                prepare_append(
                    loaded.io,
                    branch_state(loaded.metadata, branch),
                    data_files.copy(),
                    Dict[String, String](),
                    written_spec,
                ),
                loaded.metadata,
                branch,
            )
            var body = commit_append_body(
                namespace, table, loaded.metadata, result
            )
            var resp = self._commit(
                namespace, table, body, key, "commit " + table
            )
            if resp.ok():
                var out = loaded.copy()
                var doc = parse_json(resp.text())
                var loc = doc.opt_string(doc.root, "metadata-location", "")
                var meta = doc.get(doc.root, "metadata")
                if meta >= 0 and not doc.is_null(meta):
                    out.metadata = TableMetadata.from_json(doc, meta)
                else:
                    out.metadata = result.metadata.copy()
                if loc != "":
                    out.metadata.metadata_file_location = loc
                    out.metadata_location = loc^
                return out^
            if resp.status == 409 and attempt < retries:
                attempt += 1
                loaded = self.load_table(namespace, table)
                continue
            if resp.status >= 500:
                raise Error(
                    "iceberg: CommitStateUnknown — the commit of "
                    + namespace
                    + "."
                    + table
                    + " returned "
                    + String(resp.status)
                    + " and may or may not have been applied; reload the"
                    + " table before retrying: "
                    + resp.body_excerpt(200)
                )
            var err = rest_error("commit " + namespace + "." + table, resp)
            raise err^

    def commit_change(
        self,
        namespace: String,
        table: String,
        kind: Int,
        filter_dsl: String,
        batches: List[RecordBatch],
        mode: String,
        retries: Int,
        branch: String = MAIN_BRANCH,
        isolation_level: String = String(""),
    ) raises -> Table:
        """A delete or an overwrite, committed the way an append is — to
        `branch`, planned against its head, when it is not `main`.

        The `CommitTableRequest` is identical — one `add-snapshot` and one
        `set-snapshot-ref` behind the same two requirements — because the spec
        has no per-operation update action: what the snapshot *is* lives
        entirely in the manifest list it names. So the retry story is the
        same too, and one 409 reload re-plans the whole operation against the
        new parent, because a delete planned against a snapshot that has moved
        may now be missing rows a concurrent writer added.

        That re-planning is what an overwrite without an `isolation_level`
        still does. A delete, and an overwrite with one, are planned once and
        committed by `commit_planned`'s rules instead.
        """
        var loaded = self.load_table(namespace, table)
        if kind == COMMIT_DELETE or isolation_level != "":
            var state = branch_state(loaded.metadata, branch)
            var planned: PlannedChange
            if kind == COMMIT_DELETE:
                planned = plan_delete_where(
                    loaded.io, state, filter_dsl, mode, isolation_level
                )
            elif kind == COMMIT_OVERWRITE:
                planned = plan_overwrite(
                    loaded.io, state, batches, filter_dsl, isolation_level
                )
            else:
                planned = plan_dynamic_partition_overwrite(
                    loaded.io, state, batches, isolation_level
                )
            return self._commit_planned_on(
                loaded^, namespace, table, planned, retries, branch
            )
        var key = uuid4()
        var attempt = 0
        while True:
            var result: AppendResult
            var state = branch_state(loaded.metadata, branch)
            if kind == COMMIT_OVERWRITE:
                result = prepare_overwrite(
                    loaded.io, state, batches, filter_dsl
                )
            else:
                result = prepare_dynamic_partition_overwrite(
                    loaded.io, state, batches
                )
            result = onto_branch(result^, loaded.metadata, branch)
            var body = commit_append_body(
                namespace, table, loaded.metadata, result
            )
            var resp = self._commit(
                namespace, table, body, key, "commit " + table
            )
            if resp.ok():
                var out = loaded.copy()
                var doc = parse_json(resp.text())
                var loc = doc.opt_string(doc.root, "metadata-location", "")
                var meta = doc.get(doc.root, "metadata")
                if meta >= 0 and not doc.is_null(meta):
                    out.metadata = TableMetadata.from_json(doc, meta)
                else:
                    out.metadata = result.metadata.copy()
                if loc != "":
                    out.metadata.metadata_file_location = loc
                    out.metadata_location = loc^
                return out^
            if resp.status == 409 and attempt < retries:
                attempt += 1
                # A fresh key: this is a *different* commit now, planned
                # against a different parent, and must not be deduplicated
                # against the one the server refused.
                key = uuid4()
                loaded = self.load_table(namespace, table)
                continue
            if resp.status >= 500:
                raise Error(
                    "iceberg: CommitStateUnknown — the commit of "
                    + namespace
                    + "."
                    + table
                    + " returned "
                    + String(resp.status)
                    + " and may or may not have been applied; reload the"
                    + " table before retrying: "
                    + resp.body_excerpt(200)
                )
            var err = rest_error("commit " + namespace + "." + table, resp)
            raise err^

    def commit_planned(
        self,
        namespace: String,
        table: String,
        planned: PlannedChange,
        retries: Int = 4,
        branch: String = MAIN_BRANCH,
    ) raises -> Table:
        """Commit a change planned once (`plan_delete`, `plan_overwrite`,
        `plan_dynamic_partition_overwrite`) on a state of the table that may
        be older than the catalog's.

        Each attempt checks the commits since the change's starting snapshot
        against the head of `branch` (`isolation.apply_planned`) and sends
        the same files on top of it. A 409 reloads and tries again; a
        validation failure raises at once, before anything is sent.
        """
        return self._commit_planned_on(
            self.load_table(namespace, table),
            namespace,
            table,
            planned,
            retries,
            branch,
        )

    def _commit_planned_on(
        self,
        var loaded: Table,
        namespace: String,
        table: String,
        planned: PlannedChange,
        retries: Int,
        branch: String,
    ) raises -> Table:
        var key = uuid4()
        var attempt = 0
        while True:
            var result = onto_branch(
                apply_planned(
                    loaded.io, branch_state(loaded.metadata, branch), planned
                ),
                loaded.metadata,
                branch,
            )
            var body = commit_append_body(
                namespace, table, loaded.metadata, result
            )
            var resp = self._commit(
                namespace, table, body, key, "commit " + table
            )
            if resp.ok():
                var out = loaded.copy()
                var doc = parse_json(resp.text())
                var loc = doc.opt_string(doc.root, "metadata-location", "")
                var meta = doc.get(doc.root, "metadata")
                if meta >= 0 and not doc.is_null(meta):
                    out.metadata = TableMetadata.from_json(doc, meta)
                else:
                    out.metadata = result.metadata.copy()
                if loc != "":
                    out.metadata.metadata_file_location = loc
                    out.metadata_location = loc^
                return out^
            if resp.status == 409 and attempt < retries:
                attempt += 1
                # A fresh key: the snapshot sent next is a different one,
                # on a different parent.
                key = uuid4()
                loaded = self.load_table(namespace, table)
                continue
            if resp.status >= 500:
                raise Error(
                    "iceberg: CommitStateUnknown — the commit of "
                    + namespace
                    + "."
                    + table
                    + " returned "
                    + String(resp.status)
                    + " and may or may not have been applied; reload the"
                    + " table before retrying: "
                    + resp.body_excerpt(200)
                )
            var err = rest_error("commit " + namespace + "." + table, resp)
            raise err^

    def update_schema(
        self,
        namespace: String,
        table: String,
        update: UpdateSchema,
        retries: Int = 4,
    ) raises -> Table:
        """Commit schema changes through the catalog.

        The request asserts the table's uuid, its current schema id and its
        last assigned column id, and sends `add-schema` + `set-current-schema`
        (see `iceberg.update_schema`). A 409 reloads and applies the same
        changes to the schema that won; a 5xx is reported as unknown state,
        as a commit of data is. Changes that leave the schema as it is send
        nothing.
        """
        var loaded = self.load_table(namespace, table)
        var key = uuid4()
        var attempt = 0
        while True:
            var c = prepare_schema_update(loaded.metadata, update)
            if not c.changed:
                return loaded^
            var body = schema_update_body(namespace, table, loaded.metadata, c)
            var resp = self._commit(
                namespace, table, body, key, "update schema of " + table
            )
            if resp.ok():
                var out = loaded.copy()
                var doc = parse_json(resp.text())
                var loc = doc.opt_string(doc.root, "metadata-location", "")
                var meta = doc.get(doc.root, "metadata")
                if meta >= 0 and not doc.is_null(meta):
                    out.metadata = TableMetadata.from_json(doc, meta)
                else:
                    out.metadata = c.metadata.copy()
                if loc != "":
                    out.metadata.metadata_file_location = loc
                    out.metadata_location = loc^
                return out^
            if resp.status == 409 and attempt < retries:
                attempt += 1
                key = uuid4()
                loaded = self.load_table(namespace, table)
                continue
            if resp.status >= 500:
                raise Error(
                    "iceberg: CommitStateUnknown — the schema update of "
                    + namespace
                    + "."
                    + table
                    + " returned "
                    + String(resp.status)
                    + " and may or may not have been applied; reload the"
                    + " table before retrying: "
                    + resp.body_excerpt(200)
                )
            var err = rest_error(
                "update schema of " + namespace + "." + table, resp
            )
            raise err^

    def compute_table_stats(
        self,
        namespace: String,
        table: String,
        columns: List[String] = List[String](),
        retries: Int = 4,
    ) raises -> Table:
        """Sketch `columns` over the current snapshot, write the Puffin
        statistics file into the table's location and commit it with one
        `set-statistics` update behind `assert-table-uuid`. A 409 reloads and
        sketches whatever snapshot is current then; a 5xx is reported as
        unknown state. See `iceberg.stats`."""
        var loaded = self.load_table(namespace, table)
        var key = uuid4()
        var attempt = 0
        while True:
            var stats = write_table_stats(loaded.io, loaded.metadata, columns)
            var body = set_statistics_body(
                namespace, table, loaded.metadata, stats
            )
            var resp = self._commit(
                namespace, table, body, key, "set statistics of " + table
            )
            if resp.ok():
                var out = loaded.copy()
                var doc = parse_json(resp.text())
                var loc = doc.opt_string(doc.root, "metadata-location", "")
                var meta = doc.get(doc.root, "metadata")
                if meta >= 0 and not doc.is_null(meta):
                    out.metadata = TableMetadata.from_json(doc, meta)
                else:
                    out.metadata.statistics.append(stats.copy())
                if loc != "":
                    out.metadata.metadata_file_location = loc
                    out.metadata_location = loc^
                return out^
            if resp.status >= 500:
                raise Error(
                    "iceberg: CommitStateUnknown — setting the statistics of "
                    + namespace
                    + "."
                    + table
                    + " returned "
                    + String(resp.status)
                    + " and may or may not have been applied; reload the"
                    + " table before retrying: "
                    + resp.body_excerpt(200)
                )
            try:
                loaded.io.delete(stats.statistics_path)
            except:
                pass
            if resp.status == 409 and attempt < retries:
                attempt += 1
                key = uuid4()
                loaded = self.load_table(namespace, table)
                continue
            var err = rest_error(
                "set statistics of " + namespace + "." + table, resp
            )
            raise err^

    def update_spec(
        self,
        namespace: String,
        table: String,
        update: UpdateSpec,
        retries: Int = 4,
    ) raises -> Table:
        """Commit partition spec changes through the catalog.

        The request asserts the table's uuid, its last assigned partition
        field id and its default spec id, and sends `add-spec` +
        `set-default-spec` (see `iceberg.update_spec`). A 409 reloads and
        applies the same changes to the spec that won; a 5xx is reported as
        unknown state. Changes that leave the spec as it is send nothing.
        """
        var loaded = self.load_table(namespace, table)
        var key = uuid4()
        var attempt = 0
        while True:
            var c = prepare_spec_update(loaded.metadata, update)
            if not c.changed:
                return loaded^
            var body = spec_update_body(namespace, table, loaded.metadata, c)
            var resp = self._commit(
                namespace, table, body, key, "update spec of " + table
            )
            if resp.ok():
                var out = loaded.copy()
                var doc = parse_json(resp.text())
                var loc = doc.opt_string(doc.root, "metadata-location", "")
                var meta = doc.get(doc.root, "metadata")
                if meta >= 0 and not doc.is_null(meta):
                    out.metadata = TableMetadata.from_json(doc, meta)
                else:
                    out.metadata = c.metadata.copy()
                if loc != "":
                    out.metadata.metadata_file_location = loc
                    out.metadata_location = loc^
                return out^
            if resp.status == 409 and attempt < retries:
                attempt += 1
                key = uuid4()
                loaded = self.load_table(namespace, table)
                continue
            if resp.status >= 500:
                raise Error(
                    "iceberg: CommitStateUnknown — the spec update of "
                    + namespace
                    + "."
                    + table
                    + " returned "
                    + String(resp.status)
                    + " and may or may not have been applied; reload the"
                    + " table before retrying: "
                    + resp.body_excerpt(200)
                )
            var err = rest_error(
                "update spec of " + namespace + "." + table, resp
            )
            raise err^

    def manage_snapshots(
        self,
        namespace: String,
        table: String,
        update: ManageSnapshots,
        retries: Int = 4,
    ) raises -> Table:
        """Commit branch and tag changes through the catalog.

        The request asserts the table's uuid and where every ref it touches
        points, and sends `remove-snapshot-ref` and `set-snapshot-ref` (see
        `iceberg.manage_snapshots`). A 409 reloads and applies the same
        changes to the refs that won, refusing them if they no longer make
        sense there; a 5xx is reported as unknown state. Changes that leave
        the refs as they are send nothing.
        """
        var loaded = self.load_table(namespace, table)
        var key = uuid4()
        var attempt = 0
        while True:
            var c = prepare_ref_update(loaded.metadata, update)
            if not c.changed():
                return loaded^
            var body = ref_update_body(namespace, table, loaded.metadata, c)
            var resp = self._commit(
                namespace, table, body, key, "update refs of " + table
            )
            if resp.ok():
                var out = loaded.copy()
                var doc = parse_json(resp.text())
                var loc = doc.opt_string(doc.root, "metadata-location", "")
                var meta = doc.get(doc.root, "metadata")
                if meta >= 0 and not doc.is_null(meta):
                    out.metadata = TableMetadata.from_json(doc, meta)
                else:
                    out.metadata = c.metadata.copy()
                if loc != "":
                    out.metadata.metadata_file_location = loc
                    out.metadata_location = loc^
                return out^
            if resp.status == 409 and attempt < retries:
                attempt += 1
                key = uuid4()
                loaded = self.load_table(namespace, table)
                continue
            if resp.status >= 500:
                raise Error(
                    "iceberg: CommitStateUnknown — the ref update of "
                    + namespace
                    + "."
                    + table
                    + " returned "
                    + String(resp.status)
                    + " and may or may not have been applied; reload the"
                    + " table before retrying: "
                    + resp.body_excerpt(200)
                )
            var err = rest_error(
                "update refs of " + namespace + "." + table, resp
            )
            raise err^

    def delete_where(
        self,
        namespace: String,
        table: String,
        filter_dsl: String,
        mode: String = String(""),
        retries: Int = 4,
        branch: String = MAIN_BRANCH,
        isolation_level: String = String(""),
    ) raises -> Table:
        """`DELETE FROM t WHERE <filter>`, committed through the catalog,
        checked at `isolation_level` (else `write.delete.isolation-level`,
        else `serializable`) against whatever was committed in between."""
        return self.commit_change(
            namespace,
            table,
            COMMIT_DELETE,
            filter_dsl,
            List[RecordBatch](),
            mode,
            retries,
            branch,
            isolation_level,
        )

    def overwrite(
        self,
        namespace: String,
        table: String,
        batches: List[RecordBatch],
        filter_dsl: String = String('["true"]'),
        retries: Int = 4,
        branch: String = MAIN_BRANCH,
        isolation_level: String = String(""),
    ) raises -> Table:
        """Delete what the filter matches and add `batches`, in one snapshot.
        With an `isolation_level`, checked against what was committed in
        between rather than re-planned."""
        return self.commit_change(
            namespace,
            table,
            COMMIT_OVERWRITE,
            filter_dsl,
            batches,
            String(""),
            retries,
            branch,
            isolation_level,
        )

    def dynamic_partition_overwrite(
        self,
        namespace: String,
        table: String,
        batches: List[RecordBatch],
        retries: Int = 4,
        branch: String = MAIN_BRANCH,
        isolation_level: String = String(""),
    ) raises -> Table:
        """Replace exactly the partitions the new rows land in. With an
        `isolation_level`, as `overwrite`."""
        return self.commit_change(
            namespace,
            table,
            COMMIT_DYNAMIC,
            String('["true"]'),
            batches,
            String(""),
            retries,
            branch,
            isolation_level,
        )

    def update(
        self,
        namespace: String,
        table: String,
        filter_dsl: String,
        assignments_json: String,
        mode: String = String(""),
        retries: Int = 4,
        branch: String = MAIN_BRANCH,
        isolation_level: String = String(""),
    ) raises -> Table:
        """`UPDATE t SET <assignments_json> WHERE <filter_dsl>`, committed
        through the catalog as one `overwrite` snapshot (see
        `Table.update`). Planned once and checked at `isolation_level` (else
        `write.update.isolation-level`, else `serializable`) against whatever
        was committed in between. Raises when the filter matches nothing."""
        var loaded = self.load_table(namespace, table)
        var planned = plan_update_where(
            loaded.io,
            branch_state(loaded.metadata, branch),
            filter_dsl,
            assignments_json,
            mode,
            isolation_level,
        )
        return self._commit_planned_on(
            loaded^, namespace, table, planned, retries, branch
        )

    def merge(
        self,
        namespace: String,
        table: String,
        batch: RecordBatch,
        on: List[String],
        mode: String = String(""),
        retries: Int = 4,
        branch: String = MAIN_BRANCH,
        isolation_level: String = String(""),
    ) raises -> Table:
        """Upsert `batch` on the key columns `on`, committed through the
        catalog as one `overwrite` snapshot (see `Table.merge`). Planned once
        and checked at `isolation_level` (else `write.merge.isolation-level`,
        else `serializable`) against whatever was committed in between."""
        var loaded = self.load_table(namespace, table)
        var planned = plan_merge_on(
            loaded.io,
            branch_state(loaded.metadata, branch),
            batch,
            on,
            mode,
            isolation_level,
        )
        return self._commit_planned_on(
            loaded^, namespace, table, planned, retries, branch
        )

    def append(
        self,
        namespace: String,
        table: String,
        batches: List[RecordBatch],
        retries: Int = 4,
        branch: String = MAIN_BRANCH,
    ) raises -> Table:
        """Write `batches` into the table's location, then commit them (to
        `branch` when it is not `main`)."""
        var loaded = self.load_table(namespace, table)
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
        return self.commit_append(
            namespace,
            table,
            files,
            retries,
            loaded.metadata.default_spec_id,
            branch,
        )

    def create_table(
        mut self,
        namespace: String,
        table: String,
        schema: Schema,
        spec: PartitionSpec = PartitionSpec.unpartitioned(),
        var properties: Dict[String, String] = Dict[String, String](),
        format_version: Int = 2,
        location: String = String(""),
    ) raises -> Table:
        """`POST .../tables` — a `CreateTableRequest`.

        The format version travels as the `format-version` property, which is
        how every REST catalog is told; there is no field for it in the
        request body.
        """
        check_variant_rules(schema, format_version, spec, [])
        properties["format-version"] = String(format_version)
        var body = String('{"name":') + json_quote(table)
        if location != "":
            body += ',"location":' + json_quote(location)
        body += ',"schema":' + schema.to_json()
        body += ',"partition-spec":' + spec.to_json()
        body += ',"properties":' + _string_map_json(properties)
        body += "}"
        var text = self._post(
            self.config.tables_url(namespace),
            body,
            "createTable " + namespace + "." + table,
        )
        var res = LoadTableResult.parse(text)
        self._note_table(namespace, table, res.config)
        var io = self.io.copy()
        for entry in res.config.items():
            io.set(entry.key, entry.value)
        for k in range(len(res.storage_credentials)):
            io.add_storage_credential(
                res.storage_credentials[k].prefix,
                res.storage_credentials[k].config.copy(),
            )
        var m = res.metadata.copy()
        if m.location != "":
            io.with_base(m.location)
        var loc = res.metadata_location.copy()
        return Table(m^, loc^, io^, namespace + "." + table)


def _string_map_json(m: Dict[String, String]) -> String:
    var keys = List[String]()
    for entry in m.items():
        keys.append(entry.key)
    for i in range(1, len(keys)):
        var j = i
        while j > 0 and keys[j] < keys[j - 1]:
            keys.swap_elements(j, j - 1)
            j -= 1
    var out = String("{")
    for k in range(len(keys)):
        if k > 0:
            out += ","
        out += json_quote(keys[k])
        out += ":"
        try:
            out += json_quote(m[keys[k]])
        except:
            out += '""'
    out += "}"
    return out^


def commit_append_body(
    namespace: String,
    table: String,
    current: TableMetadata,
    result: AppendResult,
) raises -> String:
    """The `CommitTableRequest` an append produces.

    Two requirements, which together are exactly what an optimistic append
    needs: the table must still be the one we read (`assert-table-uuid`), and
    the branch the snapshot goes on (`main` unless `result.branch` says
    otherwise) must still point where it did when the snapshot's parent was
    chosen (`assert-ref-snapshot-id`, with a null id when it does not exist
    yet: a table with no snapshot, or a branch this commit creates). The
    branch keeps its retention settings.
    """
    var snapshot = result.metadata.snapshot_by_id(result.snapshot_id)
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
    out += "," + assert_ref_json(current, result.branch) + "]"

    var head = SnapshotRef(
        result.branch,
        result.snapshot_id,
        REF_BRANCH,
        0,
        False,
        0,
        False,
        0,
        False,
    )
    var at = current.ref_index(result.branch)
    if at >= 0:
        head = current.refs[at].copy()
        head.snapshot_id = result.snapshot_id
    out += ',"updates":['
    out += '{"action":"add-snapshot","snapshot":' + snapshot.to_json() + "}"
    out += "," + set_snapshot_ref_json(head)
    out += "]}"
    return out^
