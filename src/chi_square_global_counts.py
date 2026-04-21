#!/usr/bin/env python3
"""Extract the small global count table used by chi-square reducers.

Input is the output directory produced by ``chi_square_counts.py``. This job
keeps only:

* TOTAL -> total number of reviews
* CATEGORY -> number of reviews per product category

The result is intentionally small and is passed to ``chi_square_top_terms.py``
as a distributed-cache side file.
"""

from __future__ import annotations

import json

from mrjob.job import MRJob


class ChiSquareGlobalCounts(MRJob):
    """Filter the full count table down to total and category counts."""

    """Function to process the input, which is the output of job1 - chi_square_counts.py.
    Transforms the input lines into key-value pairs for the mapper to use."""
    def parse_input(line: str):
        key_text, value_text = line.rstrip("\n").split("\t", 1)
        return json.loads(key_text), json.loads(value_text)

    """This mapper method just reads the output produced by the previous job and yields only the relevant counts. 
    The input is expected to be in the format of key-value pairs, where the key is a tuple indicating the count type and the value is the count itself."""
    def mapper(self, _, line: str):
        key, value = self.parse_input(line)
        if not key:
            return

        if key[0] == "TOTAL":
            yield ("TOTAL",), int(value)
        elif key[0] == "CATEGORY":
            yield ("CATEGORY", key[1]), int(value)

    def combiner(self, key, counts):
        yield key, sum(counts)

    def reducer(self, key, counts):
        yield key, sum(counts)

if __name__ == "__main__":
    ChiSquareGlobalCounts.run()
