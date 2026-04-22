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
    """Score every term/category pair and keep the top N (N = 75)."""

    def configure_args(self) -> None:
        """Add the side file with global counts produced by chi_square_global_counts.py."""
        super().configure_args()
        self.add_file_arg("--global-counts-file", required=True)

    def parse_input(self, line: str):
        """Parse one mrjob JSON output line.

        Args:
            line: JSON key/value line.

        Returns:
            tuple[list | tuple, int | dict]: Parsed key and value from the
            upstream job output.
        """
        key_text, value_text = line.rstrip("\n").split("\t", 1)
        return json.loads(key_text), json.loads(value_text)

    def mapper_group_counts_by_term(self, _, line: str):
        """Group the counts by term, yielding the term as the key and a tuple indicating
        the count type and value as the value"

        Args:
            _: Unused input key provided by Hadoop Streaming.
            line: One JSON key/value line from the count job.

        Yields:
            tuple[str, tuple]: Term-keyed rows that are sufficient to compute
            chi-square scores in the reducer.
        """
        key, value = self.parse_input(line)
        if not key:
            return

        count_type = key[0]
        if count_type == "TERM":
            yield key[1], ("TERM", int(value))
        elif count_type == "TERM_CATEGORY":
            yield key[1], ("TERM_CATEGORY", key[2], int(value))

    def reducer_score_init(self):
        """Load global counts from the provided file and prepare data structures for scoring.
        Read the total number of reviews and the count of reviews per category, which
        are necessary for computing the chi-square scores.
        Initialize heaps to keep the top terms per category."""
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

    def reducer_score_term(self, term: str, rows):
        """Compute chi-square scores for one term across all categories and store them in a heap.
        This allows us to efficiently get the top 75 terms per category without additional
        memory and sorting.

        Args:
            term: The term being scored.
            rows: Count-table rows for ``term`` emitted by the mapper.
        """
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

            # Keep only reducer-local top candidates per category so the second
            # step merges a much smaller candidate set.
            if len(heap) < TOP_N:
                heapq.heappush(heap, candidate)
            elif candidate > heap[0]:
                heapq.heapreplace(heap, candidate)

    def reducer_keep_top_terms(self, category: str, rows):
        """Select the final top terms per category from the outputs of the previous reducer.

        Args:
            category: Product category being finalized.
            rows: Reducer-local candidate rows for ``category``.

        Yields:
            tuple[str, dict]: Final ranked rows for ``category``.
        """
        top_rows = heapq.nlargest(
            TOP_N,
            rows,
            key=lambda row: (float(row["chi_square"]), row["term"]),
        )

        for rank, row in enumerate(top_rows, start=1):
            row["rank"] = rank
            yield category, row
    
    def reducer_score_final(self):
        """This method is called on the final heaps per category and yields the top terms for each category
        after all terms are processed.

        Yields:
            tuple[str, dict]: Candidate top-term rows keyed by category.
        """
        for category, heap in self.local_top_by_category.items():
            for _, _, row in heap:
                yield category, row


    def _iter_count_file(self, path: str):
        """Helper method to read the global counts file and yield key-value pairs 
        for the reducer intiialization step.

        Args:
            path: Local path to the side file produced by the global-count job.

        Yields:
            tuple[list | tuple, int]: Parsed key/value pairs from the side file.
        """
        with Path(path).open(encoding="utf-8") as handle:
            for line in handle:
                if line.strip():
                    yield self.parse_input(line)

    def steps(self):
        """Define the 2 steps of the job:
            - First step: Compute the chi-square scores and keep the top terms per category
            locally in each reducer
            - Second step: Merge those local top terms to get the final top 75 per category

        Returns:
            list[MRStep]: List of the two steps
        """
        return [
            MRStep(
                mapper=self.mapper_group_counts_by_term,
                reducer_init=self.reducer_score_init,
                reducer=self.reducer_score_term,
                reducer_final=self.reducer_score_final,
                jobconf={
                    "mapreduce.job.reduces": str(24),
                    "mapred.reduce.tasks": str(24),
                },
            ),
            MRStep(
                reducer=self.reducer_keep_top_terms,
                jobconf={
                    "mapreduce.job.reduces": str(4),
                    "mapred.reduce.tasks": str(4),
                },
            ),
        ]


if __name__ == "__main__":
    ChiSquareTopTerms.run()
