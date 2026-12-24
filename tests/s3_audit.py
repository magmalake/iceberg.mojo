#!/usr/bin/env python3
"""Writes down every request MinIO says it served.

    python tests/s3_audit.py <log file>

MinIO posts one JSON audit record per request to a webhook
(`MINIO_AUDIT_WEBHOOK_ENDPOINT_...`). This is that webhook: it prints its URL,
then appends a line per record to the log file,

    <api> <bucket>/<object> <status>

so that a test can count requests at the server instead of trusting the
client's own counters. Records arrive a moment after the response they are
about; see `_requests_since` in tests/block_cache_test.mojo.
"""
import json
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Lock

LOCK = Lock()


class Sink(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_POST(self):
        text = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        text = text.decode("utf-8")
        lines = []
        at = 0
        # One record, or several one after another when MinIO batches them.
        while at < len(text):
            if text[at].isspace():
                at += 1
                continue
            record, at = json.JSONDecoder().raw_decode(text, at)
            for r in record if isinstance(record, list) else [record]:
                api = r.get("api") or {}
                lines.append("%s %s/%s %s\n" % (
                    api.get("name"), api.get("bucket", ""),
                    api.get("object", ""), api.get("statusCode", 0)))
        with LOCK, open(sys.argv[1], "a") as log:
            log.writelines(lines)
        self.send_response(200)
        self.send_header("Content-Length", "0")
        self.end_headers()

    do_GET = do_POST

    def log_message(self, *args):
        pass


server = ThreadingHTTPServer(("127.0.0.1", 0), Sink)
open(sys.argv[1], "a").close()
print("http://127.0.0.1:%d/" % server.server_address[1], flush=True)
server.serve_forever()
