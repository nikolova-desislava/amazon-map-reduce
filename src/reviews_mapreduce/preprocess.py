"""Shared preprocessing helpers for local non-MapReduce experiments."""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Iterable


# Matches the delimiter style used in the initial notebook, but keeps this
# module ASCII-only by spelling non-ASCII delimiters as Unicode escapes.
TOKEN_DELIMITER_PATTERN = "[ \\t\\n\\r0-9()\\[\\]{}.!?,;:+=\\-_\\\"'`~#@&*%\\u20ac$\\u00a7\\\\/]+"
TOKEN_SPLIT_RE = re.compile(TOKEN_DELIMITER_PATTERN)


def load_stopwords(path: str | Path) -> set[str]:
    """Load one stopword per line."""
    with Path(path).open(encoding="utf-8") as handle:
        return {line.strip().lower() for line in handle if line.strip()}


def tokenize(text: str | None, stopwords: set[str] | None = None) -> list[str]:
    """Tokenize review text with case folding, stopword removal, and length filtering."""
    if not text:
        return []

    stopwords = stopwords or set()
    tokens: list[str] = []
    for raw_token in TOKEN_SPLIT_RE.split(text):
        token = raw_token.lower()
        if len(token) <= 1:
            continue
        if token in stopwords:
            continue
        tokens.append(token)
    return tokens


def iter_jsonl(path: str | Path) -> Iterable[dict]:
    """Yield JSON objects from a JSON Lines file."""
    with Path(path).open(encoding="utf-8") as handle:
        for line_no, line in enumerate(handle, start=1):
            line = line.strip()
            if not line:
                continue
            try:
                yield json.loads(line)
            except json.JSONDecodeError as exc:
                raise ValueError(f"Invalid JSON on line {line_no} of {path}") from exc

