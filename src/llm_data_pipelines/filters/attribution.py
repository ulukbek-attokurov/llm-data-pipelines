"""Per-rule attribution for a chain of document filters.

A document can break several rules, but a chain records only the first filter that drops it. This
module reads the credited drops from the pipeline statistics and checks that no document is lost.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

_PREFIX = "dropped_"


@dataclass(frozen=True)
class FilterCount:
    """Documents that entered and left one filter, with its drop reasons."""

    name: str
    docs_in: int
    kept: int
    dropped: int
    reasons: dict[str, int]


def _total(value: Any) -> int:
    """Return a counter's total; merged statistics store either a number or a summary dict."""
    return int(value["total"] if isinstance(value, dict) else value)


def summarize_stats(stats: list[dict[str, Any]]) -> list[FilterCount]:
    """Extract one FilterCount per filter, in pipeline order, from a merged ``stats.json``."""
    out = []
    for step in stats:
        counters = step["stats"]
        if "forwarded" not in counters and "dropped" not in counters:
            continue  # readers and writers do not forward or drop documents
        reasons = {
            key.removeprefix(_PREFIX): _total(value)
            for key, value in counters.items()
            if key.startswith(_PREFIX)
        }
        out.append(
            FilterCount(
                name=step["name"],
                docs_in=_total(counters.get("total", 0)),
                kept=_total(counters.get("forwarded", 0)),
                dropped=_total(counters.get("dropped", 0)),
                reasons=dict(sorted(reasons.items(), key=lambda item: -item[1])),
            )
        )
    return out


def check_conservation(filters: list[FilterCount], docs_in: int, kept: int) -> None:
    """Raise ValueError unless every document is either kept or credited to exactly one filter."""
    expected = docs_in
    for f in filters:
        if f.docs_in != expected or f.kept + f.dropped != f.docs_in:
            raise ValueError(
                f"{f.name}: in {f.docs_in} (expected {expected}), {f.kept}+{f.dropped}"
            )
        if sum(f.reasons.values()) != f.dropped:
            raise ValueError(f"{f.name}: reasons sum to {sum(f.reasons.values())}, not {f.dropped}")
        expected = f.kept
    if expected != kept:
        raise ValueError(f"chain kept {expected}, files hold {kept}")
