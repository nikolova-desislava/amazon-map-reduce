#!/usr/bin/env bash
set -euo pipefail

if [[ $# -lt 1 ]]; then
  echo "usage: $0 <tu_user> [hdfs_input_path]" >&2
  exit 2
fi

TU_USER="$1"
INPUT_HDFS="${2:-hdfs:///user/${TU_USER}/reviews/reviews_devset.json}"
STREAMING_JAR="${HADOOP_STREAMING_JAR:-/usr/lib/hadoop/tools/lib/hadoop-streaming-3.3.6.jar}"
PYTHON_BIN="${PYTHON:-python3}"

mkdir -p outputs/cluster
"$PYTHON_BIN" jobs/review_word_count.py \
  --stopwords data/resources/stopwords.txt \
  --hadoop-streaming-jar "$STREAMING_JAR" \
  -r hadoop \
  "$INPUT_HDFS" \
  > outputs/cluster/word_count.tsv

echo "Wrote outputs/cluster/word_count.tsv"
