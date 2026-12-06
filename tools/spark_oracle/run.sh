#!/usr/bin/env bash
#
# Theta statistics and v3 variant columns against Spark with the Java Iceberg
# runtime, both directions. See tools/spark_oracle/spark_oracle.py for what is
# compared. Local only, and not in CI (no JVM there):
#
#     pixi run spark-oracle
#
# Needs a JDK 17+ (`java` on PATH or $JAVA_HOME) and `uv`. Spark and the
# Iceberg runtime are downloaded once, checksummed, into $SPARK_ORACLE_HOME
# (default: build/spark-oracle), never into the repository; the venv there
# holds pyarrow alone, since Spark's own PySpark is used.
#
#     SPARK_ORACLE_HOME   where Spark, the jar and the venv live
#     SPARK_ORACLE_WORK   scratch tables (default: build/spark-oracle-work)
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT"

SPARK_VERSION=4.1.4
ICEBERG_VERSION=1.12.0
RUNTIME=iceberg-spark-runtime-4.1_2.13
HOME_DIR="${SPARK_ORACLE_HOME:-$ROOT/build/spark-oracle}"
WORK="${SPARK_ORACLE_WORK:-$ROOT/build/spark-oracle-work}"
SPARK_DIR="$HOME_DIR/dist/spark-$SPARK_VERSION-bin-hadoop3"
JAR="$HOME_DIR/jars/$RUNTIME-$ICEBERG_VERSION.jar"

command -v java >/dev/null 2>&1 || [ -n "${JAVA_HOME:-}" ] || {
    echo "error: a JDK 17+ is needed (java on PATH or JAVA_HOME)" >&2; exit 1; }
command -v uv >/dev/null 2>&1 || {
    echo "error: uv is needed to build the venv" >&2; exit 1; }
if [ -z "${JAVA_HOME:-}" ]; then
    JAVA_HOME="$(java -XshowSettings:properties -version 2>&1 \
        | sed -n 's/^ *java.home = //p')"
    export JAVA_HOME
fi

mkdir -p "$HOME_DIR/dist" "$HOME_DIR/jars"
if [ ! -d "$SPARK_DIR" ]; then
    tgz="$HOME_DIR/spark-$SPARK_VERSION-bin-hadoop3.tgz"
    url="https://archive.apache.org/dist/spark/spark-$SPARK_VERSION/spark-$SPARK_VERSION-bin-hadoop3.tgz"
    echo "== fetching Spark $SPARK_VERSION"
    curl -sfL -o "$tgz" "$url"
    want="$(curl -sfL "$url.sha512" | awk '{print $1}')"
    got="$(shasum -a 512 "$tgz" | awk '{print $1}')"
    [ "$want" = "$got" ] || { echo "error: Spark checksum mismatch" >&2; exit 1; }
    tar xzf "$tgz" -C "$HOME_DIR/dist"
    rm -f "$tgz"
fi
if [ ! -f "$JAR" ]; then
    url="https://repo1.maven.org/maven2/org/apache/iceberg/$RUNTIME/$ICEBERG_VERSION/$RUNTIME-$ICEBERG_VERSION.jar"
    echo "== fetching $RUNTIME $ICEBERG_VERSION"
    curl -sfL -o "$JAR.part" "$url"
    want="$(curl -sfL "$url.sha1")"
    got="$(shasum -a 1 "$JAR.part" | awk '{print $1}')"
    [ "$want" = "$got" ] || { echo "error: jar checksum mismatch" >&2; exit 1; }
    mv "$JAR.part" "$JAR"
fi
VENV="$HOME_DIR/venv"
if ! "$VENV/bin/python" -c "import pyarrow" 2>/dev/null; then
    [ -x "$VENV/bin/python" ] || uv venv --python 3.12 "$VENV" >/dev/null
    VIRTUAL_ENV="$VENV" uv pip install --quiet "pyarrow==26.0.1"
fi

mkdir -p build
echo "== building theta-tool, write-tables and the CLI"
mojo build tools/theta_tool.mojo $ICEBERG_INCLUDES -o build/theta-tool
mojo build tools/write_tables.mojo $ICEBERG_INCLUDES -o build/write-tables
mojo build src/main.mojo $ICEBERG_INCLUDES -o build/iceberg-mojo

rm -rf "$WORK"
mkdir -p "$WORK/theta"
echo "== writing our tables"
./build/theta-tool table "$WORK/theta" >/dev/null
./build/write-tables "$WORK/ours" >/dev/null

echo "== checking against Spark $SPARK_VERSION and Iceberg $ICEBERG_VERSION"
SPARK_HOME="$SPARK_DIR" "$VENV/bin/python" -I tools/spark_oracle/spark_oracle.py \
    --work "$WORK" --ours "$WORK/ours" --theta-tool build/theta-tool \
    --mojo-cli build/iceberg-mojo --jars "$JAR" "$@"
