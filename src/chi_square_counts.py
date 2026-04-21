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

    """Configure command-line arguments for the MapReduce job. We add a required argument for the path to the stopwords file, 
    which will allow dynamic passing of the stopwords.txt file."""
    def configure_args(self):
        super().configure_args()
        self.add_file_arg(
            "--stopwords",
            required=True,
            help="Path to newline-separated stopwords.",
        )

    """Before processing any of the reviews, we read and store the stopwords in the mapper initialization step.
    This  method is used to efficiently load the stopwords into memory for use during the mapping phase."""
    def mapper_init(self):
        with open(self.options.stopwords, encoding="utf-8") as handle:
            self.stopwords = {line.strip().lower() for line in handle if line.strip()}

    def mapper(self, _, line: str):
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
        yield key, sum(counts)

    def reducer(self, key, counts):
        yield key, sum(counts)

    """Tokenize text into a list of normalized terms, excluding stopwords. Tokens are split based on the assignment requirements.
    The method returns a list of the resulting tokens."""
    def tokenize(self, text: str | None):
        if not text:
            return []

        tokens: list[str] = []
        for raw_token in TOKEN_SPLIT_RE.split(text):
            token = raw_token.lower()
            if len(token) <= 1 or token in self.stopwords:
                continue
            tokens.append(token)
        return tokens  

    """Main method where we define the steps of the MapReduce job. In this case, we have a single step only."""
    def steps(self):
        return [
            MRStep(
                mapper_init = self.mapper_init,
                mapper = self.mapper,
                combiner = self.combiner,
                reducer = self.reducer,
                jobconf = {
                    "mapreduce.job.reduces": str(24),
                    "mapred.reduce.tasks": str(24),
                },
            )
        ]


if __name__ == "__main__":
    ChiSquareCounts.run()
