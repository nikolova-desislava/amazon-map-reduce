#!/usr/bin/env python3
"""Count document statistics required for chi-square feature selection.

The job reads Amazon review JSON Lines records and emits four count types:

* TOTAL: total number of reviews
* CATEGORY: number of reviews per category
* TERM: number of reviews containing each unigram term
* TERM_CATEGORY: number of reviews in each category containing each term

Terms are counted by document frequency, not raw frequency. A review that
contains the same term multiple times contributes one count for that term.
"""

from __future__ import annotations

import json
import re

from mrjob.job import MRJob
from mrjob.step import MRStep


TOKEN_DELIMITER_PATTERN = "[ \\t\\n\\r0-9()\\[\\]{}.!?,;:+=\\-_\\\"'`~#@&*%\\u20ac$\\u00a7\\\\/]+"
TOKEN_SPLIT_RE = re.compile(TOKEN_DELIMITER_PATTERN)


class ChiSquareCounts(MRJob):
    """First MapReduce job: emit and sum the counts needed by chi-square."""

    def configure_args(self) -> None:
        super().configure_args()
        self.add_file_arg(
            "--stopwords",
            required=True,
            help="Path to newline-separated stopwords.",
        )
        self.add_passthru_arg(
            "--num-reducers",
            type=int,
            default=24,
            help="Number of reducers for the document-counting job.",
        )

    def steps(self):
        return [
            MRStep(
                mapper_init=self.mapper_init,
                mapper=self.mapper,
                combiner=self.combiner,
                reducer=self.reducer,
                jobconf={
                    "mapreduce.job.reduces": str(self.options.num_reducers),
                    "mapred.reduce.tasks": str(self.options.num_reducers),
                },
            )
        ]

    def mapper_init(self) -> None:
        with open(self.options.stopwords, encoding="utf-8") as handle:
            self.stopwords = {line.strip().lower() for line in handle if line.strip()}

    def mapper(self, _, line: str):
        try:
            review = json.loads(line)
        except json.JSONDecodeError:
            return

        category = review.get("category") or "UNKNOWN"
        unique_terms = set(self._tokenize(review.get("reviewText")))

        yield ("TOTAL",), 1
        yield ("CATEGORY", category), 1

        for term in unique_terms:
            yield ("TERM", term), 1
            yield ("TERM_CATEGORY", term, category), 1

    def combiner(self, key, counts):
        yield key, sum(counts)

    def reducer(self, key, counts):
        yield key, sum(counts)

    def _tokenize(self, text: str | None) -> list[str]:
        if not text:
            return []

        tokens: list[str] = []
        for raw_token in TOKEN_SPLIT_RE.split(text):
            token = raw_token.lower()
            if len(token) <= 1:
                continue
            if token in self.stopwords:
                continue
            tokens.append(token)
        return tokens


if __name__ == "__main__":
    ChiSquareCounts.run()
