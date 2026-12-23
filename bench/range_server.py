#!/usr/bin/env python3
"""A read-only object store on 127.0.0.1 for bench_bloom: serves the files
under a directory as `/<bucket>/<path>`, waits a fixed time before each
answer, and counts requests and bytes. `GET /-/counts` returns and resets
them. Signatures are ignored.

    range_server.py <dir> <port> <latency-ms>
"""

import os
import re
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote, urlparse

root, port, latency = sys.argv[1], int(sys.argv[2]), float(sys.argv[3]) / 1000
lock = threading.Lock()
counts = [0, 0]


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def answer(self, status, body=b"", headers=(), length=None):
        self.send_response(status)
        for k, v in headers:
            self.send_header(k, v)
        self.send_header("Content-Length", str(len(body) if length is None else length))
        self.end_headers()
        if self.command == "GET":
            self.wfile.write(body)

    def do_GET(self):
        path = unquote(urlparse(self.path).path)
        if path == "/-/counts":
            with lock:
                text = f"{counts[0]} {counts[1]}".encode()
                counts[:] = [0, 0]
            return self.answer(200, text)
        time.sleep(latency)
        name = os.path.normpath(os.path.join(root, path.split("/", 2)[-1]))
        if not name.startswith(os.path.abspath(root)) or not os.path.isfile(name):
            return self.answer(404)
        size = os.path.getsize(name)
        lo, hi, status, headers = 0, size - 1, 200, []
        m = re.fullmatch(r"bytes=(\d*)-(\d*)", self.headers.get("Range", ""))
        if m:
            if m[1]:
                lo, hi = int(m[1]), min(int(m[2] or size - 1), size - 1)
            else:
                lo = max(size - int(m[2]), 0)
            status = 206
            headers = [("Content-Range", f"bytes {lo}-{hi}/{size}")]
        n = hi - lo + 1
        with lock:
            counts[0] += 1
            counts[1] += n if self.command == "GET" else 0
        body = b""
        if self.command == "GET":
            with open(name, "rb") as f:
                f.seek(lo)
                body = f.read(n)
        self.answer(status, body, headers, n)

    do_HEAD = do_GET


root = os.path.abspath(root)
ThreadingHTTPServer(("127.0.0.1", port), Handler).serve_forever()
