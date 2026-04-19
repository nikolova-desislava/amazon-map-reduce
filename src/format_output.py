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
    """Final job: produce category lines and the merged dictionary line."""

    OUTPUT_PROTOCOL = RawValueProtocol
    JOBCONF = {
        "mapreduce.job.reduces": "1",
        "mapred.reduce.tasks": "1",
    }

    def mapper(self, _, line: str):
        try:
            category_text, value_text = line.rstrip("\n").split("\t", 1)
            category = json.loads(category_text)
            row = json.loads(value_text)
        except (ValueError, json.JSONDecodeError):
            return

        term = row.get("term")
        if not term:
            return

        # The top-75 input is small. Sending it to one reducer keeps the final
        # assignment output globally ordered and avoids post-processing.
        yield "ALL", ("CATEGORY", category, row)
        yield "ALL", ("MERGED", term)

    def reducer(self, _output_key: str, rows):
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
