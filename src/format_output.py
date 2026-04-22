#!/usr/bin/env python3
"""Format final assignment output from top chi-square terms.

Input is the output of ``chi_square_top_terms.py``. The job produces exactly
the required text structure:

* one line per category, sorted alphabetically, containing the top terms in
  descending chi-square order as ``term:chi_square``
* one final line containing the merged dictionary terms, unique and sorted
  alphabetically
"""

from __future__ import annotations

import json

from mrjob.job import MRJob
from mrjob.protocol import RawValueProtocol


class FormatOutput(MRJob):
    """Final job: produce category lines and the merged dictionary line.
    We use one reducer here to ensure the final output is globally ordered and to avoid post-processing.
    """

    OUTPUT_PROTOCOL = RawValueProtocol
    JOBCONF = {
        "mapreduce.job.reduces": "1",
        "mapred.reduce.tasks": "1",
    }

    def mapper(self, _, line: str):
        """Convert one scored row into category and merged-dictionary streams.

        Args:
            _: Unused input key provided by Hadoop Streaming.
            line: One JSON key/value line produced by ``chi_square_top_terms``.

        Yields:
            tuple[str, tuple]: Records keyed by ``"ALL"`` so one reducer can
            format the final output deterministically.
        """
        try:
            category_text, value_text = line.rstrip("\n").split("\t", 1)
            category = json.loads(category_text)
            row = json.loads(value_text)
        except (ValueError, json.JSONDecodeError):
            return

        term = row.get("term")
        if not term:
            return

        yield "ALL", ("CATEGORY", category, row)
        yield "ALL", ("MERGED", term)

    def reducer(self, _output_key: str, rows):
        """Collecte all the terms for each category and the merged dictionary terms, sort them,
        and format the output as required in the assignment description - one line per category and top 75 terms,
        and finally one line with the merged dictionary terms.

        Args:
            _output_key: Constant key used to route every record to one reducer.
            rows: All category rows and merged-dictionary terms.

        Yields:
            tuple[None, str]: Final plain-text output lines.
        """
        rows_by_category: dict[str, list[dict]] = {}
        merged_terms: set[str] = set()

        for row_type, *payload in rows:
            if row_type == "CATEGORY":
                category, row = payload
                rows_by_category.setdefault(category, []).append(row)
            elif row_type == "MERGED":
                merged_terms.add(payload[0])

        for category in sorted(rows_by_category):
            sorted_rows = sorted(
                rows_by_category[category],
                key=lambda row: (int(row["rank"]), -float(row["chi_square"]), row["term"]),
            )
            term_values = [
                f"{row['term']}:{float(row['chi_square']):.6f}" for row in sorted_rows
            ]
            yield None, f"{category} {' '.join(term_values)}"

        yield None, " ".join(sorted(merged_terms))


if __name__ == "__main__":
    FormatOutput.run()
