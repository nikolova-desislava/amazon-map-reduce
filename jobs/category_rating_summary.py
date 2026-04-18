#!/usr/bin/env python3
"""MRJob baseline summary of ratings by product category."""

from __future__ import annotations

import json

from mrjob.job import MRJob


class CategoryRatingSummary(MRJob):
    """Aggregate review counts, average rating, and coarse sentiment by category."""

    def mapper(self, _, line: str):
        try:
            review = json.loads(line)
        except json.JSONDecodeError:
            return

        category = review.get("category") or "UNKNOWN"
        try:
            rating = float(review.get("overall"))
        except (TypeError, ValueError):
            return

        helpful = review.get("helpful") or [0, 0]
        helpful_yes = int(helpful[0]) if len(helpful) > 0 else 0
        helpful_total = int(helpful[1]) if len(helpful) > 1 else 0

        yield category, {
            "count": 1,
            "rating_sum": rating,
            "positive": int(rating >= 4.0),
            "negative": int(rating <= 2.0),
            "helpful_yes": helpful_yes,
            "helpful_total": helpful_total,
        }

    def combiner(self, category: str, rows):
        yield category, self._merge(rows)

    def reducer(self, category: str, rows):
        merged = self._merge(rows)
        count = merged["count"]
        total_votes = merged["helpful_total"]
        yield category, {
            "count": count,
            "avg_rating": round(merged["rating_sum"] / count, 4),
            "positive_share": round(merged["positive"] / count, 4),
            "negative_share": round(merged["negative"] / count, 4),
            "helpful_ratio": round(merged["helpful_yes"] / total_votes, 4) if total_votes else None,
        }

    @staticmethod
    def _merge(rows):
        merged = {
            "count": 0,
            "rating_sum": 0.0,
            "positive": 0,
            "negative": 0,
            "helpful_yes": 0,
            "helpful_total": 0,
        }
        for row in rows:
            for key in merged:
                merged[key] += row.get(key, 0)
        return merged


if __name__ == "__main__":
    CategoryRatingSummary.run()

