#!/usr/bin/env python3
"""Count document statistics required for chi-square feature selection.

The job reads the Amazon review JSON lines records and yields four count types:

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

    def configure_args(self):
        """Register the stopword side file required by the mappers."""
        super().configure_args()
        self.add_file_arg("--stopwords", required=True)

    def mapper_init(self):
        """Load the stopword list once per mapper process."""
        with open(self.options.stopwords, encoding="utf-8") as handle:
            self.stopwords = {line.strip().lower() for line in handle if line.strip()}

    def mapper(self, _, line: str):
        """Emit document-frequency count records for one review.

        Args:
            _: Unused input key provided by Hadoop Streaming.
            line: One JSON-encoded review record.

        Yields:
            tuple[tuple[str, ...], int]: Count records for the total review
            count, category count, term document frequency, and
            term-category document frequency.
        """
        try:
            review = json.loads(line)
        except json.JSONDecodeError:
            return

        category = review.get("category") or "UNKNOWN"
        unique_terms = set(self.tokenize(review.get("reviewText")))

        yield ("TOTAL",), 1
        yield ("CATEGORY", category), 1

        for term in unique_terms:
            yield ("TERM", term), 1
            yield ("TERM_CATEGORY", term, category), 1

    def combiner(self, key, counts):
        """Sum partial counts locally before the shuffle phase.

        Args:
            key: Count-table key emitted by the mapper.
            counts: Partial counts associated with ``key``.

        Yields:
            tuple[tuple[str, ...], int]: The partially aggregated count.
        """
        yield key, sum(counts)

    def reducer(self, key, counts):
        """Produce the final aggregated count for one key.

        Args:
            key: Count-table key emitted by the mapper.
            counts: All counts associated with ``key`` after shuffle/sort.

        Yields:
            tuple[tuple[str, ...], int]: The final count for ``key``.
        """
        yield key, sum(counts)

    def tokenize(self, text: str | None):
        """Split review text into normalized unigrams.

        Args:
            text: Raw review text or ``None``.

        Returns:
            list[str]: Lowercased tokens with delimiters, single-character
            terms, and stopwords removed.
        """
        if not text:
            return []

        tokens: list[str] = []
        for raw_token in TOKEN_SPLIT_RE.split(text):
            token = raw_token.lower()
            if len(token) <= 1 or token in self.stopwords:
                continue
            tokens.append(token)
        return tokens

    def steps(self):
        """Define the count-aggregation pipeline.

        Returns:
            list[MRStep]: A single MapReduce step with mapper, combiner, and
            reducer configured.
        """
        return [
            MRStep(
                mapper_init=self.mapper_init,
                mapper=self.mapper,
                combiner=self.combiner,
                reducer=self.reducer,
                jobconf={
                    "mapreduce.job.reduces": str(24),
                    "mapred.reduce.tasks": str(24),
                },
            )
        ]


if __name__ == "__main__":
    ChiSquareCounts.run()
