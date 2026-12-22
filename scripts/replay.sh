#!/usr/bin/env bash
# Runs the job in one local JVM against a file. Needs a Flink 1.20 distribution
# in FLINK_HOME; the one inside `pip install apache-flink` works too.
set -euo pipefail
: "${FLINK_HOME:?set FLINK_HOME to a Flink 1.20 directory}"
JAR=${JAR:-$(dirname "$0")/../job/target/tapguard-job.jar}
exec java -Xmx2g \
  --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED \
  --add-opens=java.base/java.time=ALL-UNNAMED \
  -cp "$JAR:$FLINK_HOME/lib/*" io.tapguard.TapGuardJob "$@"
