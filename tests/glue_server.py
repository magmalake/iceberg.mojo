#!/usr/bin/env python3
"""A minimal AWS Glue Data Catalog, for `GlueCatalog`'s tests and interop.

Speaks Glue's own wire protocol — AWS JSON 1.1: `POST /` with
`X-Amz-Target: AWSGlue.<Operation>` and `Content-Type:
application/x-amz-json-1.1`, errors as `{"__type": ..., "Message": ...}` with
`x-amzn-ErrorType` — so boto3 pointed at it with `endpoint_url` works
unchanged, and PyIceberg's `GlueCatalog` with `glue.endpoint` too.

Every request must carry a SigV4 signature for service `glue` in `us-east-1`,
made with the test credentials below; `sigv4_verify` checks it against the
body that actually arrived, and an unsigned or wrongly signed request gets a
403 `InvalidSignatureException`. Nothing here is secret: the credentials are
well-known test values and the server binds 127.0.0.1.

Operations: CreateDatabase, GetDatabase, GetDatabases, UpdateDatabase,
DeleteDatabase, CreateTable, GetTable, GetTables, UpdateTable, DeleteTable.
State is in memory, per `CatalogId` (absent means this account's).

`UpdateTable` enforces `VersionId` the way Glue does: a request naming a
version that is no longer current is refused with
`ConcurrentModificationException`, and every accepted update moves the
version on. The mock is stricter than Glue in one way: it *requires*
`VersionId`, so a client that forgot optimistic locking fails loudly.

`GetDatabases` and `GetTables` page: at most `PAGE` entries per answer (or
`MaxResults`, if smaller), with a `NextToken` while there are more.

Two rigged table-name prefixes:
  * `conflict_once` — the first `UpdateTable` finds that "someone else"
    committed in between: the version moves and the request is refused with
    `ConcurrentModificationException`. A retry against the new version wins.
  * `unknown_state` — the first `UpdateTable` is applied and then answered
    with a 500, so the client cannot know whether its commit landed.

Prints its base URL on stdout and then serves forever.
"""
import json
import os
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import sigv4_verify

ACCOUNT = "123456789012"
CREDENTIALS = {
    os.environ.get("ICEBERG_TEST_SIGV4_KEY", "AKIDICEBERGTEST"):
        os.environ.get("ICEBERG_TEST_SIGV4_SECRET", "iceberg-test-secret"),
}
SERVICE = "glue"
REGION = "us-east-1"
PAGE = int(os.environ.get("ICEBERG_TEST_GLUE_PAGE", "2"))
TARGET_PREFIX = "AWSGlue."

LOCK = threading.Lock()
# {catalog id -> {database name -> {"db": Database, "tables": {name -> Table}}}}
CATALOGS = {}
RIGGED = set()


class GlueError(Exception):
    def __init__(self, kind, message, status=400):
        super().__init__(message)
        self.kind = kind
        self.message = message
        self.status = status


def _catalog(req):
    return CATALOGS.setdefault(req.get("CatalogId") or ACCOUNT, {})


def _database(req, name):
    db = _catalog(req).get(name)
    if db is None:
        raise GlueError("EntityNotFoundException",
                        "Database %s not found." % name)
    return db


def _table(req, db_name, name):
    db = _database(req, db_name)
    t = db["tables"].get(name)
    if t is None:
        raise GlueError("EntityNotFoundException",
                        "Table %s not found." % name)
    return db, t


def _page(items, req):
    try:
        start = int(req.get("NextToken") or "0")
    except ValueError:
        raise GlueError("InvalidInputException", "bad NextToken")
    size = min(PAGE, int(req.get("MaxResults") or PAGE))
    chunk = items[start:start + size]
    token = str(start + size) if start + size < len(items) else None
    return chunk, token


def _require(req, *names):
    for n in names:
        if n not in req or req[n] in (None, ""):
            raise GlueError("InvalidInputException", "%s is required" % n)


def _database_out(req, db):
    out = dict(db["db"])
    out["CatalogId"] = req.get("CatalogId") or ACCOUNT
    return out


def _table_out(req, db_name, t):
    out = json.loads(json.dumps(t["input"]))
    out["DatabaseName"] = db_name
    out["VersionId"] = str(t["version"])
    out["CatalogId"] = req.get("CatalogId") or ACCOUNT
    out["CreateTime"] = t["created"]
    out["UpdateTime"] = t["updated"]
    return out


def op_CreateDatabase(req):
    _require(req, "DatabaseInput")
    d = req["DatabaseInput"]
    _require(d, "Name")
    cat = _catalog(req)
    if d["Name"] in cat:
        raise GlueError("AlreadyExistsException",
                        "Database already exists.")
    db = {"Name": d["Name"], "Parameters": dict(d.get("Parameters") or {}),
          "CreateTime": time.time()}
    for k in ("Description", "LocationUri"):
        if k in d:
            db[k] = d[k]
    cat[d["Name"]] = {"db": db, "tables": {}}
    return {}


def op_GetDatabase(req):
    _require(req, "Name")
    return {"Database": _database_out(req, _database(req, req["Name"]))}


def op_GetDatabases(req):
    cat = _catalog(req)
    chunk, token = _page(sorted(cat), req)
    out = {"DatabaseList": [_database_out(req, cat[n]) for n in chunk]}
    if token:
        out["NextToken"] = token
    return out


def op_UpdateDatabase(req):
    _require(req, "Name", "DatabaseInput")
    db = _database(req, req["Name"])
    d = req["DatabaseInput"]
    new = {"Name": req["Name"], "Parameters": dict(d.get("Parameters") or {}),
           "CreateTime": db["db"]["CreateTime"]}
    for k in ("Description", "LocationUri"):
        if k in d:
            new[k] = d[k]
    db["db"] = new
    return {}


def op_DeleteDatabase(req):
    _require(req, "Name")
    _database(req, req["Name"])
    del _catalog(req)[req["Name"]]
    return {}


def op_CreateTable(req):
    _require(req, "DatabaseName", "TableInput")
    db = _database(req, req["DatabaseName"])
    t = req["TableInput"]
    _require(t, "Name")
    if t["Name"] in db["tables"]:
        raise GlueError("AlreadyExistsException", "Table already exists.")
    now = time.time()
    db["tables"][t["Name"]] = {"input": json.loads(json.dumps(t)),
                               "version": 1, "created": now, "updated": now}
    return {}


def op_GetTable(req):
    _require(req, "DatabaseName", "Name")
    _, t = _table(req, req["DatabaseName"], req["Name"])
    return {"Table": _table_out(req, req["DatabaseName"], t)}


def op_GetTables(req):
    _require(req, "DatabaseName")
    db = _database(req, req["DatabaseName"])
    chunk, token = _page(sorted(db["tables"]), req)
    out = {"TableList": [_table_out(req, req["DatabaseName"], db["tables"][n])
                         for n in chunk]}
    if token:
        out["NextToken"] = token
    return out


def op_UpdateTable(req):
    _require(req, "DatabaseName", "TableInput")
    t_in = req["TableInput"]
    _require(t_in, "Name")
    _, t = _table(req, req["DatabaseName"], t_in["Name"])
    if not req.get("VersionId"):
        raise GlueError("InvalidInputException",
                        "this mock requires VersionId on UpdateTable")
    name = t_in["Name"]
    key = (req["DatabaseName"], name)
    if name.startswith("conflict_once") and key not in RIGGED:
        RIGGED.add(key)
        t["version"] += 1      # somebody else's commit, just now
    if req["VersionId"] != str(t["version"]):
        raise GlueError(
            "ConcurrentModificationException",
            "Update table failed due to concurrent modifications: version %s"
            " is not the current version %s" % (req["VersionId"],
                                                 t["version"]))
    t["input"] = json.loads(json.dumps(t_in))
    t["version"] += 1
    t["updated"] = time.time()
    t["skip_archive"] = req.get("SkipArchive")
    if name.startswith("unknown_state") and key not in RIGGED:
        RIGGED.add(key)
        raise GlueError("InternalServiceException",
                        "applied, then died (rigged)", 500)
    return {}


def op_DeleteTable(req):
    _require(req, "DatabaseName", "Name")
    db, _ = _table(req, req["DatabaseName"], req["Name"])
    del db["tables"][req["Name"]]
    return {}


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def _send(self, status, obj, error_type=None):
        body = json.dumps(obj).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/x-amz-json-1.1")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("x-amzn-RequestId", "mock")
        if error_type:
            self.send_header("x-amzn-ErrorType", error_type + ":")
        self.end_headers()
        self.wfile.write(body)

    def _error(self, e):
        self._send(e.status, {"__type": e.kind, "Message": e.message},
                   e.kind)

    def do_POST(self):
        n = int(self.headers.get("Content-Length", "0"))
        raw = self.rfile.read(n) if n else b""
        why = sigv4_verify.verify(self, raw, CREDENTIALS, SERVICE, REGION)
        if why is not None:
            print("sigv4 rejected: " + why, file=sys.stderr, flush=True)
            return self._error(GlueError("InvalidSignatureException", why,
                                         403))
        target = self.headers.get("X-Amz-Target", "")
        ctype = self.headers.get("Content-Type", "")
        if not ctype.startswith("application/x-amz-json-1.1"):
            return self._error(GlueError(
                "SerializationException", "bad Content-Type %r" % ctype))
        if not target.startswith(TARGET_PREFIX):
            return self._error(GlueError(
                "UnknownOperationException", "bad target %r" % target))
        fn = globals().get("op_" + target[len(TARGET_PREFIX):])
        if fn is None:
            return self._error(GlueError(
                "UnknownOperationException", "unsupported %r" % target))
        try:
            req = json.loads(raw or b"{}")
        except ValueError as e:
            return self._error(GlueError("SerializationException", str(e)))
        try:
            with LOCK:
                out = fn(req)
        except GlueError as e:
            return self._error(e)
        return self._send(200, out)


def main():
    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    print("http://127.0.0.1:%d" % server.server_address[1], flush=True)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    threading.Event().wait()


if __name__ == "__main__":
    main()
