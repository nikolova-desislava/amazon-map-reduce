#!/usr/bin/env bash
set -euo pipefail

INPUT_JSONL="${1:-reviews_devset.json}"
STOPWORDS="${2:-stopwords.txt}"
OUTPUT_FILE="${3:-output.txt}"
# TOP_N="${TOP_N:-75}" # Not needed anymore
# RUNNER="${RUNNER:-local}" # Maybe hardode only to hadoop
RUNNER="hadoop"
COUNT_REDUCERS="${COUNT_REDUCERS:-24}"
SCORE_REDUCERS="${SCORE_REDUCERS:-24}"
TOP_MERGE_REDUCERS="${TOP_MERGE_REDUCERS:-4}"
HADOOP_STREAMING_JAR="/usr/lib/hadoop/tools/lib/hadoop-streaming-3.3.6.jar"

# if [[ "$RUNNER" == "hadoop" ]]; then
#   WORK_DIR="${WORK_DIR:-hdfs:///user/${USER}/dic2026_assignment1_work}"
# else
#   WORK_DIR="${WORK_DIR:-outputs/assignment1}"
# fi
WORK_DIR="${WORK_DIR:-hdfs:///user/${USER}/dic2026_assignment1_work}"
LOCAL_WORK_DIR="${LOCAL_WORK_DIR:-outputs/assignment1}"

PYTHON_BIN="${PYTHON:-}"
if [[ -z "$PYTHON_BIN" ]]; then
  if [[ -x .venv/bin/python ]]; then
    PYTHON_BIN=".venv/bin/python"
  else
    PYTHON_BIN="python3"
  fi
fi

# RUNNER_ARGS=(-r "$RUNNER")
# if [[ "$RUNNER" == "hadoop" && -n "${HADOOP_STREAMING_JAR:-}" ]]; then
#   RUNNER_ARGS+=(--hadoop-streaming-jar "$HADOOP_STREAMING_JAR")
# fi

RUNNER_ARGS+=(--hadoop-streaming-jar "$HADOOP_STREAMING_JAR")

COUNTS_DIR="$WORK_DIR/chi_square_counts"
TOP_TERMS_DIR="$WORK_DIR/top75_terms_per_category"
GLOBAL_COUNTS_FILE="$LOCAL_WORK_DIR/global_counts.tsv"

mkdir -p "$LOCAL_WORK_DIR"

# if [[ "$RUNNER" == "hadoop" ]]; then
#   hadoop fs -rm -r -f "$COUNTS_DIR" "$TOP_TERMS_DIR" >/dev/null 2>&1 || true
# else
#   rm -rf "$COUNTS_DIR" "$TOP_TERMS_DIR"
# fi

hadoop fs -rm -r -f "$COUNTS_DIR" "$TOP_TERMS_DIR" >/dev/null 2>&1 || true

TOTAL_START=$(date +%s)

"$PYTHON_BIN" src/chi_square_counts.py \
  --stopwords "$STOPWORDS" \
  --num-reducers "$COUNT_REDUCERS" \
  "${RUNNER_ARGS[@]}" \
  "$INPUT_JSONL" \
  --output-dir "$COUNTS_DIR" \
  --no-output

"$PYTHON_BIN" src/chi_square_global_counts.py \
  "${RUNNER_ARGS[@]}" \
  "$COUNTS_DIR" \
  > "$GLOBAL_COUNTS_FILE"

"$PYTHON_BIN" src/chi_square_top_terms.py \
  --global-counts-file "$GLOBAL_COUNTS_FILE" \
  --score-reducers "$SCORE_REDUCERS" \
  --merge-reducers "$TOP_MERGE_REDUCERS" \
  "${RUNNER_ARGS[@]}" \
  "$COUNTS_DIR" \
  --output-dir "$TOP_TERMS_DIR" \
  --no-output

"$PYTHON_BIN" src/format_output.py \
  "${RUNNER_ARGS[@]}" \
  "$TOP_TERMS_DIR" \
  > "$OUTPUT_FILE"

echo "Wrote $OUTPUT_FILE"
echo "Intermediate files are in $WORK_DIR"
TOTAL_END=$(date +%s)
TOTAL_SECONDS=$((TOTAL_END - TOTAL_START))
echo "Total time: $((TOTAL_SECONDS / 60)) minutes and $((TOTAL_SECONDS % 60)) seconds"
