#!/usr/bin/env python3
"""Small local CLI for inspecting the review dev set before running MapReduce."""

from __future__ import annotations

import argparse
from collections import Counter
from itertools import islice
from pathlib import Path

from src.reviews_mapreduce.preprocess import iter_jsonl, load_stopwords, tokenize


DEFAULT_INPUT = Path("data/raw/reviews_devset.json")
DEFAULT_STOPWORDS = Path("data/resources/stopwords.txt")


def inspect_dataset(input_path: Path, limit: int | None) -> None:
    fields: Counter[str] = Counter()
    categories: Counter[str] = Counter()
    ratings: Counter[str] = Counter()
    missing_review_text = 0
    total = 0

    rows = iter_jsonl(input_path)
    if limit is not None:
        rows = islice(rows, limit)

    for review in rows:
        total += 1
        fields.update(review.keys())
        categories.update([review.get("category") or "UNKNOWN"])
        ratings.update([str(review.get("overall"))])
        if not review.get("reviewText"):
            missing_review_text += 1

    print(f"input: {input_path}")
    print(f"records_scanned: {total}")
    print(f"missing_reviewText: {missing_review_text}")
    print("fields:")
    for field, count in fields.most_common():
        print(f"  {field}: {count}")
    print("top_categories:")
    for category, count in categories.most_common(10):
        print(f"  {category}: {count}")
    print("ratings:")
    for rating, count in sorted(ratings.items()):
        print(f"  {rating}: {count}")


def sample_tokens(input_path: Path, stopwords_path: Path, records: int) -> None:
    stopwords = load_stopwords(stopwords_path)
    for idx, review in enumerate(islice(iter_jsonl(input_path), records), start=1):
        tokens = tokenize(review.get("reviewText"), stopwords)
        print(f"record {idx}: {tokens[:50]}")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)

    inspect_parser = subparsers.add_parser("inspect", help="Print basic JSONL schema/statistics.")
    inspect_parser.add_argument("--input", type=Path, default=DEFAULT_INPUT)
    inspect_parser.add_argument("--limit", type=int, default=None)

    tokens_parser = subparsers.add_parser("sample-tokens", help="Print tokenized examples.")
    tokens_parser.add_argument("--input", type=Path, default=DEFAULT_INPUT)
    tokens_parser.add_argument("--stopwords", type=Path, default=DEFAULT_STOPWORDS)
    tokens_parser.add_argument("--records", type=int, default=3)

    return parser


def main() -> None:
    args = build_parser().parse_args()
    if args.command == "inspect":
        inspect_dataset(args.input, args.limit)
    elif args.command == "sample-tokens":
        sample_tokens(args.input, args.stopwords, args.records)


if __name__ == "__main__":
    main()

