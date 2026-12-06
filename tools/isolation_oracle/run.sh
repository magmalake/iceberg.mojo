#!/usr/bin/env bash
#
# Regenerates tests/fixtures/isolation_oracle.tsv: fetches the Iceberg Java
# jars from Maven Central (into $ISOLATION_ORACLE_WORK, build/isolation-oracle
# by default; never committed), compiles IsolationOracle.java and runs it.
#
# Needs a JDK 17+ (`java` and `javac` on PATH, or $JAVA_HOME). CI does not run
# this: the test in tests/iceberg_test.mojo reads the committed fixture.
#
#   bash tools/isolation_oracle/run.sh          # rewrite the fixture
#   bash tools/isolation_oracle/run.sh --check  # compare against it only
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
WORK="${ISOLATION_ORACLE_WORK:-$ROOT/build/isolation-oracle}"
FIXTURE="$ROOT/tests/fixtures/isolation_oracle.tsv"
ICEBERG_VERSION=1.12.0
MAVEN=https://repo1.maven.org/maven2

# group:artifact:version — iceberg-core and what it loads at run time here.
JARS=(
    "org.apache.iceberg:iceberg-api:$ICEBERG_VERSION"
    "org.apache.iceberg:iceberg-core:$ICEBERG_VERSION"
    "org.apache.iceberg:iceberg-common:$ICEBERG_VERSION"
    "org.apache.iceberg:iceberg-bundled-guava:$ICEBERG_VERSION"
    "org.apache.avro:avro:1.12.2"
    "com.fasterxml.jackson.core:jackson-core:2.22.2"
    "com.fasterxml.jackson.core:jackson-databind:2.22.2"
    "com.fasterxml.jackson.core:jackson-annotations:2.22"
    "com.github.ben-manes.caffeine:caffeine:3.2.4"
    "org.roaringbitmap:RoaringBitmap:1.6.23"
    "io.airlift:aircompressor:2.0.3"
    "org.slf4j:slf4j-api:2.0.18"
    "org.apache.commons:commons-compress:1.28.0"
    "commons-io:commons-io:2.20.0"
    "org.apache.commons:commons-lang3:3.19.0"
)

JAVA="java"
JAVAC="javac"
if [ -n "${JAVA_HOME:-}" ]; then
    JAVA="$JAVA_HOME/bin/java"
    JAVAC="$JAVA_HOME/bin/javac"
fi

mkdir -p "$WORK/jars" "$WORK/classes"
CP=""
for coord in "${JARS[@]}"; do
    IFS=: read -r group artifact version <<<"$coord"
    jar="$WORK/jars/$artifact-$version.jar"
    if [ ! -s "$jar" ]; then
        url="$MAVEN/${group//.//}/$artifact/$version/$artifact-$version.jar"
        echo "fetching $artifact $version" >&2
        curl -fsSL -o "$jar.part" "$url"
        mv "$jar.part" "$jar"
    fi
    CP="$CP:$jar"
done
CP="${CP#:}"

"$JAVAC" -d "$WORK/classes" -cp "$CP" "$ROOT/tools/isolation_oracle/IsolationOracle.java"
"$JAVA" -cp "$CP:$WORK/classes" IsolationOracle > "$WORK/outcomes.tsv"

# The fixture: a header naming the version, then the outcomes.
{
    echo "# Iceberg Java $ICEBERG_VERSION outcomes for tools/isolation_oracle/IsolationOracle.java"
    echo "# (regenerate: bash tools/isolation_oracle/run.sh). accept = A's commit lands,"
    echo "# refuse = a ValidationException. java = Spark's validations and filter;"
    echo "# java_mojo_filter = the same with iceberg.mojo's MERGE conflict filter;"
    echo "# expect = what iceberg.mojo must decide: java, unless note names a known difference:"
    echo "#   merge_filter: Spark's MERGE conflict-detection filter is \`true\` (an ON clause"
    echo "#   without target-only predicates pushes no filter into the scan), so at serializable"
    echo "#   any concurrently added data file conflicts. iceberg.mojo uses the source keys"
    echo "#   (one \`in\` per key column), refusing only files that can hold a matching key;"
    echo "#   Java given that same filter decides exactly as iceberg.mojo (java_mojo_filter)."
    cat "$WORK/outcomes.tsv"
} > "$WORK/fixture.tsv"

if [ "${1:-}" = "--check" ]; then
    diff -u "$FIXTURE" "$WORK/fixture.tsv"
    echo "fixture up to date" >&2
else
    cp "$WORK/fixture.tsv" "$FIXTURE"
    echo "wrote $FIXTURE" >&2
fi
