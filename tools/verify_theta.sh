#!/usr/bin/env bash
#
# Theta sketches and table statistics against independent implementations:
# Apache DataSketches' own Python bindings for the sketch bytes, estimates and
# unions in both directions, mmh3 for the hash, PyIceberg for the table, its
# statistics entry and the values every sketch must hold, and DuckDB for a
# read of the same table. See tools/verify_theta.py.
#
# The venv is the one `pixi run verify-writes` builds, plus datasketches,
# mmh3 and zstandard; `uv` adds whatever is missing.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

VENV="$ROOT/build/pyiceberg-venv"
WORK="${ICEBERG_THETA_ROOT:-$ROOT/build/theta-verify}"

if [ ! -x "$VENV/bin/python" ]; then
    command -v uv >/dev/null 2>&1 || {
        echo "error: uv is needed to build the verification venv" >&2; exit 1; }
    uv venv --python 3.12 "$VENV" >/dev/null
fi
if ! "$VENV/bin/python" -c "import pyiceberg, duckdb, datasketches, mmh3, zstandard" 2>/dev/null; then
    VIRTUAL_ENV="$VENV" uv pip install --quiet \
        "pyiceberg[sql-sqlite,pyarrow]==0.11.1" "duckdb==1.5.5" fastavro \
        "datasketches==5.2.0" "mmh3==5.3.2" "zstandard==0.26.0" >/dev/null
fi

mkdir -p build
echo "== building theta-tool"
mojo build tools/theta_tool.mojo $ICEBERG_INCLUDES -o build/theta-tool

rm -rf "$WORK"
echo "== checking against DataSketches, mmh3, PyIceberg and DuckDB"
"$VENV/bin/python" tools/verify_theta.py build/theta-tool "$WORK"
