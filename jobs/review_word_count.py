#!/usr/bin/env python3
"""MRJob word-count baseline over the reviewText field of review JSONL input."""

from __future__ import annotations

import json
import re

from mrjob.job import MRJob


TOKEN_DELIMITER_PATTERN = "[ \\t\\n\\r0-9()\\[\\]{}.!?,;:+=\\-_\\\"'`~#@&*%\\u20ac$\\u00a7\\\\/]+"
TOKEN_SPLIT_RE = re.compile(TOKEN_DELIMITER_PATTERN)


class ReviewWordCount(MRJob):
    """Count normalized review tokens.

    Input is expected to be JSON Lines with a reviewText field, matching
    data/raw/reviews_devset.json.
    """

    def configure_args(self) -> None:
        super().configure_args()
        self.add_file_arg(
            "--stopwords",
            default=None,
            help="Optional path to a newline-separated stopword file.",
        )

    def mapper_init(self) -> None:
        self.stopwords: set[str] = set()
        if self.options.stopwords:
            with open(self.options.stopwords, encoding="utf-8") as handle:
                self.stopwords = {line.strip().lower() for line in handle if line.strip()}

    def mapper(self, _, line: str):
        try:
            review = json.loads(line)
        except json.JSONDecodeError:
            return

        text = review.get("reviewText") or ""
        for raw_token in TOKEN_SPLIT_RE.split(text):
            token = raw_token.lower()
            if len(token) <= 1:
                continue
            if token in self.stopwords:
                continue
            yield token, 1

    def combiner(self, token: str, counts):
        yield token, sum(counts)

    def reducer(self, token: str, counts):
        yield token, sum(counts)


if __name__ == "__main__":
    ReviewWordCount.run()

