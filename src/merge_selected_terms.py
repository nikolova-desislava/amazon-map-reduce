#!/usr/bin/env python3
"""Merge selected top chi-square term lists over all categories.

Input is the output of ``chi_square_top_terms.py``. Each input row contains a
category key and a JSON value with at least a ``term`` field. The reducer emits
each selected term once.
"""

from __future__ import annotations

import json

from mrjob.job import MRJob


class MergeSelectedTerms(MRJob):
    """Third MapReduce job: deduplicate top terms selected across categories."""

    def mapper(self, _, line: str):
        try:
            _, value_text = line.rstrip("\n").split("\t", 1)
            row = json.loads(value_text)
        except (ValueError, json.JSONDecodeError):
            return

        term = row.get("term")
        if term:
            yield term, 1

    def reducer(self, term: str, _counts):
        yield term, None


if __name__ == "__main__":
    MergeSelectedTerms.run()
