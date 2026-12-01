#!/usr/bin/env bash
# Download pinned Iceberg / Hadoop AWS jars for local Spark 4.1.1.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
JAR_DIR="${SPARK_JAR_DIR:-$REPO_ROOT/.cache/jars}"
mkdir -p "$JAR_DIR"

MAVEN_BASE="${MAVEN_BASE:-https://repo1.maven.org/maven2}"

download() {
  local url="$1"
  local dest="$2"
  if [[ -f "$dest" ]]; then
    echo "present $(basename "$dest")"
    return 0
  fi
  echo "downloading $(basename "$dest")"
  curl -fL --retry 3 --retry-delay 2 -o "$dest.partial" "$url"
  mv "$dest.partial" "$dest"
}

download \
  "$MAVEN_BASE/org/apache/iceberg/iceberg-spark-runtime-4.1_2.13/1.11.0/iceberg-spark-runtime-4.1_2.13-1.11.0.jar" \
  "$JAR_DIR/iceberg-spark-runtime-4.1_2.13-1.11.0.jar"

download \
  "$MAVEN_BASE/org/apache/hadoop/hadoop-aws/3.4.1/hadoop-aws-3.4.1.jar" \
  "$JAR_DIR/hadoop-aws-3.4.1.jar"

download \
  "$MAVEN_BASE/software/amazon/awssdk/bundle/2.29.51/bundle-2.29.51.jar" \
  "$JAR_DIR/bundle-2.29.51.jar"

echo "spark_jars_ready dir=$JAR_DIR"
ls -lh "$JAR_DIR"
