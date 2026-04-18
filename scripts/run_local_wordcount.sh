#!/usr/bin/env bash
set -euo pipefail

PYTHON_BIN="${PYTHON:-}"
if [[ -z "$PYTHON_BIN" ]]; then
  if [[ -x .venv/bin/python ]]; then
    PYTHON_BIN=".venv/bin/python"
  else
    PYTHON_BIN="python3"
  fi
fi

mkdir -p outputs/local
"$PYTHON_BIN" jobs/review_word_count.py \
  --stopwords data/resources/stopwords.txt \
  -r local \
  data/raw/reviews_devset.json \
  > outputs/local/word_count.tsv

echo "Wrote outputs/local/word_count.tsv"
