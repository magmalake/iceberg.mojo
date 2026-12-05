#!/usr/bin/env bash
#
# The Glue catalog's parity gate: our `GlueCatalog` and PyIceberg's, through
# boto3, reading and committing to the same tables in turn. The shared Glue is
# tests/glue_server.py on 127.0.0.1 — a mock that verifies every SigV4
# signature and enforces `VersionId` — not AWS: nothing here reaches AWS, and
# the only credentials are the mock's made-up test pair. See
# tools/verify_glue_catalog.py for what each check asserts.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

WORK="${ICEBERG_GLUE_VERIFY_ROOT:-$ROOT/build/glue-verify}"
VENV="$ROOT/build/pyiceberg-glue-venv"

# boto3 must never find a real profile, credential file or instance role.
export AWS_CONFIG_FILE=/dev/null AWS_SHARED_CREDENTIALS_FILE=/dev/null
export AWS_EC2_METADATA_DISABLED=true
unset AWS_PROFILE AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN

if [ ! -x "$VENV/bin/python" ] \
    || ! "$VENV/bin/python" -c "import pyiceberg, pyarrow, boto3" 2>/dev/null; then
    command -v uv >/dev/null 2>&1 || {
        echo "error: uv is needed to build the verification venv" >&2; exit 1; }
    uv venv --python 3.12 "$VENV" >/dev/null
    VIRTUAL_ENV="$VENV" uv pip install --quiet \
        "pyiceberg[glue,pyarrow]==0.11.1" >/dev/null
fi

rm -rf "$WORK"
mkdir -p "$WORK/warehouse"

echo "== building glue-catalog-tool"
mkdir -p build
mojo build tools/glue_catalog_tool.mojo $ICEBERG_INCLUDES -o build/glue-catalog-tool

python tests/glue_server.py > "$WORK/glue.url" 2>"$WORK/glue.log" &
GLUE_PID=$!
trap 'kill $GLUE_PID 2>/dev/null' EXIT
for _ in $(seq 1 100); do
    [ -s "$WORK/glue.url" ] && break
    sleep 0.1
done
ENDPOINT="$(cat "$WORK/glue.url")"
echo "== glue mock at $ENDPOINT"

# The REST mock too, for PyIceberg's own SigV4 REST client: its signatures
# must pass the same verifier ours are checked by in tests/glue_test.mojo.
mkdir -p "$WORK/rest-warehouse"
ICEBERG_TEST_REST_WAREHOUSE="$WORK/rest-warehouse" \
    python tests/rest_server.py tests/fixtures > "$WORK/rest.url" 2>"$WORK/rest.log" &
REST_PID=$!
trap 'kill $GLUE_PID $REST_PID 2>/dev/null' EXIT
for _ in $(seq 1 100); do
    [ -s "$WORK/rest.url" ] && break
    sleep 0.1
done
export ICEBERG_VERIFY_REST="$(cat "$WORK/rest.url")"

echo "== verifying both directions with PyIceberg's GlueCatalog"
"$VENV/bin/python" tools/verify_glue_catalog.py \
    "$ENDPOINT" "$WORK/warehouse" "$ROOT/build/glue-catalog-tool" \
    || { echo "== mock logs:"; cat "$WORK/glue.log" "$WORK/rest.log"; exit 1; }

echo "== ok"
