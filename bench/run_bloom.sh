#!/usr/bin/env bash
#
# Point lookups on a random UUID column with and without bloom filters:
# `pixi run bench-bloom [<rows> [<latency-ms>]]`, 4,000,000 rows and 20 ms by
# default. Local files first, then the same through bench/range_server.py, a
# server on 127.0.0.1 that counts requests and bytes.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
ROWS="${1:-4000000}"
LATENCY="${2:-20}"
DIR="$ROOT/build/bloom-bench"

mkdir -p build
mojo build bench/bench_bloom.mojo $ICEBERG_INCLUDES -o build/bench-bloom
rm -rf "$DIR"
./build/bench-bloom write "$DIR" "$ROWS"

echo "== local files"
./build/bench-bloom read "$DIR"

PORT=$(python -c "
import socket
s = socket.socket()
s.bind(('127.0.0.1', 0))
print(s.getsockname()[1])
")
python bench/range_server.py "$DIR" "$PORT" "$LATENCY" &
SERVER=$!
trap 'kill $SERVER 2>/dev/null' EXIT
for _ in $(seq 50); do
    curl -s -o /dev/null "http://127.0.0.1:$PORT/-/counts" && break
    sleep 0.1
done
echo "== object store, $LATENCY ms a request"
./build/bench-bloom read "$DIR" "$PORT"
