#!/usr/bin/env python3
"""Compute chi-square scores and keep the top terms per category.

Input is the full count table produced by ``chi_square_counts.py``. The small
global count table produced by ``chi_square_global_counts.py`` is passed through
``--global-counts-file`` so each reducer can load the total review count and
category counts.
"""

from __future__ import annotations

import heapq
import json
from pathlib import Path

from mrjob.job import MRJob
from mrjob.step import MRStep


class ChiSquareTopTerms(MRJob):
    """Second MapReduce job: score every term/category pair and keep top N."""

    def configure_args(self) -> None:
        super().configure_args()
        self.add_file_arg(
            "--global-counts-file",
            required=True,
            help="Output file produced by src/chi_square_global_counts.py.",
        )
        self.add_passthru_arg(
            "--top-n",
            type=int,
            default=75,
            help="Number of highest chi-square terms to keep per category.",
        )

    def steps(self):
        return [
            MRStep(
                mapper=self.mapper_group_counts_by_term,
                reducer_init=self.reducer_score_init,
                reducer=self.reducer_score_term,
            ),
            MRStep(reducer=self.reducer_keep_top_terms),
        ]

    def mapper_group_counts_by_term(self, _, line: str):
        key, value = self._parse_mrjob_line(line)
        if not key:
            return

        count_type = key[0]
        if count_type == "TERM":
            yield key[1], ("TERM", int(value))
        elif count_type == "TERM_CATEGORY":
            yield key[1], ("TERM_CATEGORY", key[2], int(value))

    def reducer_score_init(self) -> None:
        self.total_reviews = 0
        self.category_counts: dict[str, int] = {}

        for key, value in self._iter_count_file(self.options.global_counts_file):
            if not key:
                continue
            if key[0] == "TOTAL":
                self.total_reviews = int(value)
            elif key[0] == "CATEGORY":
                self.category_counts[key[1]] = int(value)

        if self.total_reviews <= 0:
            raise ValueError("Missing TOTAL count in counts file.")
        if not self.category_counts:
            raise ValueError("Missing CATEGORY counts in counts file.")

    def reducer_score_term(self, term: str, rows):
        term_count = 0
        term_category_counts: dict[str, int] = {}

        for row in rows:
            row_type = row[0]
            if row_type == "TERM":
                term_count = int(row[1])
            elif row_type == "TERM_CATEGORY":
                term_category_counts[row[1]] = int(row[2])

        if term_count <= 0:
            return

        for category, category_count in self.category_counts.items():
            a_count = term_category_counts.get(category, 0)
            b_count = term_count - a_count
            c_count = category_count - a_count
            d_count = self.total_reviews - a_count - b_count - c_count

            denominator = (
                (a_count + b_count)
                * (c_count + d_count)
                * (a_count + c_count)
                * (b_count + d_count)
            )
            if denominator == 0:
                continue

            chi_square = (
                self.total_reviews
                * float(a_count * d_count - b_count * c_count) ** 2
                / denominator
            )

            yield category, {
                "term": term,
                "chi_square": chi_square,
                "A": a_count,
                "B": b_count,
                "C": c_count,
                "D": d_count,
                "term_count": term_count,
                "category_count": category_count,
            }

    def reducer_keep_top_terms(self, category: str, rows):
        top_rows = heapq.nlargest(
            self.options.top_n,
            rows,
            key=lambda row: (float(row["chi_square"]), row["term"]),
        )

        for rank, row in enumerate(top_rows, start=1):
            row["rank"] = rank
            yield category, row

    @staticmethod
    def _parse_mrjob_line(line: str):
        key_text, value_text = line.rstrip("\n").split("\t", 1)
        return json.loads(key_text), json.loads(value_text)

    @classmethod
    def _iter_count_file(cls, path: str):
        with Path(path).open(encoding="utf-8") as handle:
            for line in handle:
                if line.strip():
                    yield cls._parse_mrjob_line(line)


if __name__ == "__main__":
    ChiSquareTopTerms.run()
