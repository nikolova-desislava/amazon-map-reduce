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

TOP_N = 75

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
            "--score-reducers",
            type=int,
            default=24,
            help="Number of reducers for chi-square scoring and local pruning.",
        )
        self.add_passthru_arg(
            "--merge-reducers",
            type=int,
            default=4,
            help="Number of reducers for merging local top-term candidates.",
        )

    """Function to process the input, which is the output of job1 - chi_square_counts.py.
    Transforms the input lines into key-value pairs for the mapper to use."""
    def parse_input(self, line: str):
        key_text, value_text = line.rstrip("\n").split("\t", 1)
        return json.loads(key_text), json.loads(value_text)

    """This mapper method groups the counts by term, yielding the term as the key and a tuple indicating the count type and value as the value."""
    def mapper_group_counts_by_term(self, _, line: str):
        key, value = self.parse_input(line)
        if not key:
            return

        count_type = key[0]
        if count_type == "TERM":
            yield key[1], ("TERM", int(value))
        elif count_type == "TERM_CATEGORY":
            yield key[1], ("TERM_CATEGORY", key[2], int(value))

    """This reducer initialization loads the global counts from the provided file and prepares data structures for scoring.
    It reads the total number of reviews and the count of reviews per category, which are necessary for computing the chi-square scores. 
    It also initializes a heap to keep the top terms per category."""
    def reducer_score_init(self):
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
        self.local_top_by_category: dict[str, list[tuple[float, str, dict]]] = {
            category: [] for category in self.category_counts
        }

    """This reducer method computes the chi-square score (according to the formula in the slides) for each term/category pair and stores them in a heap.
    This allows for us to efficiently get the top 75 terms per category without additional memory and sorting."""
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

            row = {
                "term": term,
                "chi_square": chi_square,
                "A": a_count,
                "B": b_count,
                "C": c_count,
                "D": d_count,
                "term_count": term_count,
                "category_count": category_count,
            }
            heap = self.local_top_by_category[category]
            candidate = (chi_square, term, row)
            if len(heap) < TOP_N:
                heapq.heappush(heap, candidate)
            elif candidate > heap[0]:
                heapq.heapreplace(heap, candidate)

    """This method is called on the final heaps per category and yields the top terms for each category."""
    def reducer_score_final(self):
        for category, heap in self.local_top_by_category.items():
            # shape of heap - List[Tuple[chi_square_score, term, row_dict]]. 
            for _, _, row in heap:
                yield category, row

    """This method selects the final top 75 terms per category from the outputs of the previous reducer."""
    def reducer_keep_top_terms(self, category: str, rows):
        top_rows = heapq.nlargest(
            TOP_N,
            rows,
            key=lambda row: (float(row["chi_square"]), row["term"]),
        )

        for rank, row in enumerate(top_rows, start=1):
            row["rank"] = rank
            yield category, row

    """Helper method to read the global counts file and yield key-value pairs for the reducer initialization step."""
    @classmethod
    def _iter_count_file(cls, path: str):
        with Path(path).open(encoding="utf-8") as handle:
            for line in handle:
                if line.strip():
                    yield cls.parse_input(line)

    """Again a main method where we define the steps of the job, but this time we have two steps.
    The first step computes the chi-square scores and keeps the top terms per category locally in each reducer, 
    and the second step merges those local top terms to get the final top 75 per category."""
    def steps(self):
        return [
            MRStep(
                mapper = self.mapper_group_counts_by_term,
                reducer_init = self.reducer_score_init,
                reducer = self.reducer_score_term,
                reducer_final = self.reducer_score_final,
                jobconf = {
                    "mapreduce.job.reduces": str(self.options.score_reducers),
                    "mapred.reduce.tasks": str(self.options.score_reducers),
                },
            ),
            MRStep(
                reducer = self.reducer_keep_top_terms,
                jobconf = {
                    "mapreduce.job.reduces": str(self.options.merge_reducers),
                    "mapred.reduce.tasks": str(self.options.merge_reducers),
                },
            ),
        ]


if __name__ == "__main__":
    ChiSquareTopTerms.run()
