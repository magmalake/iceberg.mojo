#!/usr/bin/env bash
#
# Builds the test binary, brings up the servers the tests need, runs them, and
# tears everything down.
#
# Four servers:
#   * tests/rest_server.py — a mock Iceberg REST catalog serving `/v1/config`
#     and `loadTable` out of the checked-in fixtures, and `createTable` /
#     `commitTable` into a scratch warehouse under $WORK. Always available;
#     python is a workspace dependency.
#   * a throwaway PostgreSQL cluster, started by scripts/pg-server.sh out of
#     the conda `postgresql` package (no Docker, no service container). It
#     exports $POSTGRES_TEST_DSN, which is what makes the SQL-catalog tests
#     run a second time against Postgres as well as sqlite. If the cluster
#     cannot start, those tests print a skip line and everything else still
#     runs — a missing server must never take the whole suite with it.
#   * tests/glue_server.py — a mock AWS Glue Data Catalog (JSON 1.1 API) that
#     verifies every SigV4 signature and enforces `VersionId` on commits.
#   * an S3 server for the end-to-end read over `s3://`. MinIO is strongly
#     preferred because it actually *verifies* SigV4 signatures. Found in this
#     order: $MINIO_BINARY, build/minio, `minio` on PATH, then `moto_server`.
#     If none is there the S3 tests skip with a printed reason.
#
# Nothing here is secret: MinIO's well-known test credentials are the only ones
# used, and they only ever reach a server on 127.0.0.1.
set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

WORK="$(mktemp -d "${TMPDIR:-/tmp}/iceberg-test.XXXXXX")"
PIDS=()

cleanup() {
    for pid in "${PIDS[@]:-}"; do
        [ -n "$pid" ] && kill "$pid" 2>/dev/null
    done
    sh scripts/pg-server.sh stop "$WORK/postgres" >/dev/null 2>&1
    rm -rf "$WORK"
}
trap cleanup EXIT

mkdir -p build

echo "== building tests"
mojo build tests/iceberg_test.mojo $ICEBERG_INCLUDES -o build/iceberg-test || exit 1
# Theta, pruning, the block cache, views and OAuth2 share a binary, so that the
# library is compiled once for all five. Its main names each test:
# `__functions_in_module()` of an imported file can come back incomplete, and a
# test that is not listed would go unnoticed.
{
    echo 'from std.testing import TestSuite'
    for m in theta prune block_cache view oauth2; do
        for t in $(sed -n 's/^def \(test_[a-z0-9_]*\)().*/\1/p' "tests/${m}_test.mojo"); do
            echo "from ${m}_test import $t as ${m}__$t"
        done
    done
    echo 'def main() raises:'
    echo '    var suite = TestSuite()'
    for m in theta prune block_cache view oauth2; do
        for t in $(sed -n 's/^def \(test_[a-z0-9_]*\)().*/\1/p' "tests/${m}_test.mojo"); do
            echo "    suite.test[${m}__$t]()"
        done
    done
    echo '    suite^.run()'
} > build/small_tests.mojo
mojo build build/small_tests.mojo -I tests $ICEBERG_INCLUDES -o build/small-tests || exit 1
mojo build tests/glue_test.mojo $ICEBERG_INCLUDES -o build/glue-test || exit 1

# ── PostgreSQL ─────────────────────────────────────────────────────────────
# The SQL catalog's second backend. One cluster for the whole run; each test
# drops the two catalog tables before it starts, which is what keeps them
# independent of each other on a shared server.
if sh scripts/pg-server.sh start "$WORK/postgres" > "$WORK/pg-start.log" 2>&1; then
    export POSTGRES_TEST_DSN="$(cat "$WORK/postgres/dsn")"
    echo "== postgres at $POSTGRES_TEST_DSN"
else
    echo "== no PostgreSQL server; the SQL-catalog tests will run on sqlite only"
    head -20 "$WORK/pg-start.log" 2>/dev/null
fi

# ── S3 server ──────────────────────────────────────────────────────────────
S3_PORT=$(python -c "
import socket
s = socket.socket()
s.bind(('127.0.0.1', 0))
print(s.getsockname()[1])
s.close()
")

MINIO="${MINIO_BINARY:-}"
[ -z "$MINIO" ] && [ -x "build/minio" ] && MINIO="$ROOT/build/minio"
[ -z "$MINIO" ] && command -v minio >/dev/null 2>&1 && MINIO="$(command -v minio)"

S3_KIND=none
if [ -n "$MINIO" ]; then
    echo "== starting minio ($MINIO) on :$S3_PORT"
    # MinIO answers 507 Insufficient Storage when its drive is nearly full,
    # which a developer machine can easily be; $ICEBERG_TEST_MINIO_DATA points
    # it somewhere with room (a RAM disk, say). CI runners have plenty.
    MINIO_DATA="${ICEBERG_TEST_MINIO_DATA:-$WORK/minio-data}"
    mkdir -p "$MINIO_DATA"
    # MinIO reports every request it serves to this webhook, which is how the
    # block cache tests count GETs at the server.
    export ICEBERG_TEST_S3_AUDIT="$WORK/s3-audit.log"
    python tests/s3_audit.py "$ICEBERG_TEST_S3_AUDIT" > "$WORK/s3-audit.url" &
    PIDS+=($!)
    for _ in $(seq 1 100); do
        [ -s "$WORK/s3-audit.url" ] && break
        sleep 0.1
    done
    MINIO_AUDIT_WEBHOOK_ENABLE_tests=on \
    MINIO_AUDIT_WEBHOOK_ENDPOINT_tests="$(cat "$WORK/s3-audit.url")" \
    MINIO_ROOT_USER=minioadmin MINIO_ROOT_PASSWORD=minioadmin \
        "$MINIO" server "$MINIO_DATA" --address ":$S3_PORT" \
        > "$WORK/minio.log" 2>&1 &
    PIDS+=($!)
    export AWS_ACCESS_KEY_ID=minioadmin
    export AWS_SECRET_ACCESS_KEY=minioadmin
    S3_KIND=minio
elif python -c "import moto" 2>/dev/null; then
    echo "== starting moto_server on :$S3_PORT (signatures are NOT verified)"
    python -m moto.server -p "$S3_PORT" -H 127.0.0.1 > "$WORK/moto.log" 2>&1 &
    PIDS+=($!)
    export AWS_ACCESS_KEY_ID=testing
    export AWS_SECRET_ACCESS_KEY=testing
    S3_KIND=moto
else
    echo "== no S3 server available (set MINIO_BINARY, put one at build/minio,"
    echo "   or install moto) — the S3 end-to-end tests will skip"
fi

if [ "$S3_KIND" != "none" ]; then
    export AWS_REGION=us-east-1
    export AWS_ENDPOINT_URL_S3="http://127.0.0.1:$S3_PORT"
    BUCKET=iceberg-test
    ready=0
    for _ in $(seq 1 150); do
        if curl -s -o /dev/null "http://127.0.0.1:$S3_PORT/minio/health/live" \
            || curl -s -o /dev/null "http://127.0.0.1:$S3_PORT/"; then
            ready=1
            break
        fi
        sleep 0.2
    done
    if [ "$ready" != "1" ]; then
        echo "== S3 server never became ready; skipping those tests"
    elif python tests/s3_fixtures.py "http://127.0.0.1:$S3_PORT" "$BUCKET" \
            "$AWS_ACCESS_KEY_ID" "$AWS_SECRET_ACCESS_KEY" tests/fixtures \
            unpartitioned ident_part deletes_v2 evolved; then
        export ICEBERG_TEST_S3="s3://$BUCKET/db"
        export ICEBERG_TEST_S3_PREFIX="s3://$BUCKET/"
        echo "== s3 warehouse at $ICEBERG_TEST_S3 ($S3_KIND)"
    else
        echo "== fixture upload failed; skipping S3 tests"
    fi
fi

# ── REST catalog mock ──────────────────────────────────────────────────────
export ICEBERG_TEST_REST_TOKEN=test-token
# The `wr` namespace the commit tests write into. Under $WORK so it is torn
# down with everything else.
export ICEBERG_TEST_REST_WAREHOUSE="$WORK/rest-warehouse"
mkdir -p "$ICEBERG_TEST_REST_WAREHOUSE"
python tests/rest_server.py tests/fixtures > "$WORK/rest.url" 2>"$WORK/rest.log" &
PIDS+=($!)
for _ in $(seq 1 100); do
    [ -s "$WORK/rest.url" ] && break
    sleep 0.1
done
if [ -s "$WORK/rest.url" ]; then
    export ICEBERG_TEST_REST="$(cat "$WORK/rest.url")"
    echo "== rest catalog mock at $ICEBERG_TEST_REST"
else
    echo "== rest catalog mock failed to start; those tests will skip"
    cat "$WORK/rest.log" 2>/dev/null | head -20
fi

# ── Glue Data Catalog mock ─────────────────────────────────────────────────
# Glue's JSON 1.1 API with every SigV4 signature verified and `VersionId`
# enforced; see tests/glue_server.py. The tables it is told about live under
# $WORK too.
export ICEBERG_TEST_GLUE_WAREHOUSE="$WORK/glue-warehouse"
mkdir -p "$ICEBERG_TEST_GLUE_WAREHOUSE"
python tests/glue_server.py > "$WORK/glue.url" 2>"$WORK/glue.log" &
PIDS+=($!)
for _ in $(seq 1 100); do
    [ -s "$WORK/glue.url" ] && break
    sleep 0.1
done
if [ -s "$WORK/glue.url" ]; then
    export ICEBERG_TEST_GLUE="$(cat "$WORK/glue.url")"
    echo "== glue catalog mock at $ICEBERG_TEST_GLUE"
else
    echo "== glue catalog mock failed to start; those tests will skip"
    cat "$WORK/glue.log" 2>/dev/null | head -20
fi

echo "== running tests"
ICEBERG_TEST_ORPHAN_ROOT="$WORK/orphans" ./build/iceberg-test
status=$?
# A process of its own, because a peak resident size cannot be re-taken: a
# streamed scan of one 256 MB file in 16 split tasks must stay well under the
# file (#138). It writes the file under $WORK, which the cleanup removes.
echo "== running the scan memory check"
./build/iceberg-test --scan-memory "$WORK/scan-memory" || status=1
rm -rf "$WORK/scan-memory"
echo "== running theta sketch, table statistics, pruning, block cache, view and OAuth2 tests"
ICEBERG_TEST_BLOCK_CACHE="$WORK/block-cache" ./build/small-tests || status=1
echo "== running SigV4 and Glue catalog tests"
./build/glue-test || status=1
exit $status
