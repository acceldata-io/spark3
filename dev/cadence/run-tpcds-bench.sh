#!/usr/bin/env bash
#
# Runs the Cadence TPC-DS laptop benchmark (CadenceTpcdsBench) with plain `java` on the
# exported hive test classpath. This avoids the sbt test fork's SPARK_TESTING, -ea and
# spark.memory.debugFill settings, which would distort timings.
#
# Usage:
#   dev/cadence/run-tpcds-bench.sh --phases all
#   dev/cadence/run-tpcds-bench.sh --phases queries --runId 20261201-sf5 --queries q17,q23a
#
# Environment:
#   BENCH_ROOT   bench directory (data, warehouse, metastore, results). Default /tmp/cadence-bench.
#                Must not contain spaces (Hadoop's local file system breaks on them).
#   HEAP         driver heap. Default 14g.
#   REFRESH_CP=1 recompile and re-export the classpath (needed after code changes).

set -euo pipefail

SPARK_DIR="$(cd "$(dirname "$0")/../.." && pwd)"
BENCH_ROOT="${BENCH_ROOT:-/tmp/cadence-bench}"
CP_FILE="$BENCH_ROOT/classpath.txt"
mkdir -p "$BENCH_ROOT/logs"

if [[ ! -s "$CP_FILE" || "${REFRESH_CP:-0}" == "1" ]]; then
  echo "Compiling and exporting the hive test classpath..."
  (cd "$SPARK_DIR" && build/sbt -Phive -Pyarn "hive/Test/compile" "export hive/Test/fullClasspath") \
    > "$BENCH_ROOT/logs/export-classpath.log" 2>&1
  grep -E '^/' "$BENCH_ROOT/logs/export-classpath.log" | tail -1 > "$CP_FILE"
  if [[ ! -s "$CP_FILE" ]]; then
    echo "Classpath export failed; see $BENCH_ROOT/logs/export-classpath.log" >&2
    exit 1
  fi
fi

export SPARK_LOCAL_IP=127.0.0.1
unset SPARK_TESTING

exec java -Xmx"${HEAP:-14g}" -XX:+UseG1GC \
  -XX:+IgnoreUnrecognizedVMOptions \
  --add-modules=jdk.incubator.vector \
  --add-opens=java.base/java.lang=ALL-UNNAMED \
  --add-opens=java.base/java.lang.invoke=ALL-UNNAMED \
  --add-opens=java.base/java.lang.reflect=ALL-UNNAMED \
  --add-opens=java.base/java.io=ALL-UNNAMED \
  --add-opens=java.base/java.net=ALL-UNNAMED \
  --add-opens=java.base/java.nio=ALL-UNNAMED \
  --add-opens=java.base/java.util=ALL-UNNAMED \
  --add-opens=java.base/java.util.concurrent=ALL-UNNAMED \
  --add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED \
  --add-opens=java.base/jdk.internal.ref=ALL-UNNAMED \
  --add-opens=java.base/sun.nio.ch=ALL-UNNAMED \
  --add-opens=java.base/sun.nio.cs=ALL-UNNAMED \
  --add-opens=java.base/sun.security.action=ALL-UNNAMED \
  --add-opens=java.base/sun.util.calendar=ALL-UNNAMED \
  --add-opens=java.security.jgss/sun.security.krb5=ALL-UNNAMED \
  -Djdk.reflect.useDirectMethodHandle=false \
  -Dio.netty.tryReflectionSetAccessible=true \
  -Dderby.system.home="$BENCH_ROOT" \
  -Dlog4j2.configurationFile="$SPARK_DIR/dev/cadence/log4j2-bench.properties" \
  -cp "$(cat "$CP_FILE")" \
  org.apache.spark.sql.execution.benchmark.CadenceTpcdsBench --root "$BENCH_ROOT" "$@"
