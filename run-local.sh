#!/usr/bin/env bash
# Run the job with plain java on the classpath sbt resolved (no jar copying).
#   sbt compile && sbt -batch "export Runtime / fullClasspath" | tail -1 > classpath.txt
#   bash run-local.sh [dataDir] [outDir]
set -euo pipefail
cd "$(dirname "$0")"
java -Xmx3g -Xss32m \
  --add-opens=java.base/java.lang=ALL-UNNAMED \
  --add-opens=java.base/java.lang.invoke=ALL-UNNAMED \
  --add-opens=java.base/java.util=ALL-UNNAMED \
  --add-opens=java.base/java.nio=ALL-UNNAMED \
  --add-opens=java.base/sun.nio.ch=ALL-UNNAMED \
  --add-opens=java.base/sun.util.calendar=ALL-UNNAMED \
  -cp "$(cat classpath.txt)" CitationGraph "$@"
