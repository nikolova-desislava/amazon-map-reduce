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
"$PYTHON_BIN" jobs/category_rating_summary.py \
  -r local \
  data/raw/reviews_devset.json \
  > outputs/local/category_rating_summary.tsv

echo "Wrote outputs/local/category_rating_summary.tsv"
