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

    def parse_input(self, line: str):
        """Parse one mrjob JSON output line.

        Args:
            line: One tab-separated JSON key/value line.

        Returns:
            tuple[list | tuple, int]: Parsed key and value from the count table.
        """
        key_text, value_text = line.rstrip("\n").split("\t", 1)
        return json.loads(key_text), json.loads(value_text)

    def mapper(self, _, line: str):
        """Keep only global count records from the full count table.

        Args:
            _: Unused input key provided by Hadoop Streaming.
            line: One JSON key/value line produced by ``chi_square_counts.py``.

        Yields:
            tuple[tuple[str, ...], int]: The ``TOTAL`` and ``CATEGORY`` rows
            needed by the chi-square reducers.
        """
        key, value = self.parse_input(line)
        if not key:
            return

        if key[0] == "TOTAL":
            yield ("TOTAL",), int(value)
        elif key[0] == "CATEGORY":
            yield ("CATEGORY", key[1]), int(value)

    def combiner(self, key, counts):
        """Aggregate global counts locally before the shuffle phase.

        Args:
            key: Global-count key emitted by the mapper.
            counts: Partial counts associated with ``key``.

        Yields:
            tuple[tuple[str, ...], int]: The partially aggregated count.
        """
        yield key, sum(counts)

    def reducer(self, key, counts):
        """Emit the final global count for one key.

        Args:
            key: Global-count key emitted by the mapper.
            counts: All counts associated with ``key`` after shuffle/sort.

        Yields:
            tuple[tuple[str, ...], int]: The final total for ``key``.
        """
        yield key, sum(counts)

if __name__ == "__main__":
    ChiSquareGlobalCounts.run()
