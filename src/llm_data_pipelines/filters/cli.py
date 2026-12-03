"""Command line for copying, filtering and resharding Parquet documents.

Every command prints one JSON line.

Example:
    python -m llm_data_pipelines.filters.cli filter --input data --out out --tokenizer split
"""

from __future__ import annotations

import argparse
import hashlib
import json
import shutil
from collections.abc import Callable
from dataclasses import asdict
from functools import partial
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from llm_data_pipelines.filters import attribution
from llm_data_pipelines.filters import pipeline as pl
from llm_data_pipelines.filters.reshard import reshard


def count_rows(folder: Path) -> int:
    """Count rows over all Parquet files of a folder, from the footers."""
    return sum(pq.ParquetFile(f).metadata.num_rows for f in sorted(folder.glob("*.parquet")))


# Pipeline order = FineWeb's (repetition -> quality -> C4 -> FineWeb). The first rule that fires
# gets the drop, so the order is part of the result.
RULES = {
    "gopher_repetition": pl.gopher_repetition,
    "gopher_quality": pl.gopher_quality,
    "c4": pl.c4,
    "fineweb": pl.fineweb,
}


def reasons(rejected: Path) -> dict[str, int]:
    """Count drop reasons from the rejected files (metadata filter_reason, written by datatrove)."""
    files = sorted(rejected.rglob("*.parquet"))
    if not files:
        return {}
    t = pa.concat_tables(pq.read_table(f, columns=["filter_reason"]) for f in files)
    counts = t.group_by("filter_reason").aggregate([("filter_reason", "count")]).to_pylist()
    return dict(
        sorted(
            ((r["filter_reason"], r["filter_reason_count"]) for r in counts), key=lambda kv: -kv[1]
        )
    )


def kept_hash(folder: Path) -> dict[str, str]:
    """Fingerprint kept documents regardless of file layout: ids alone, and ids with text."""
    files = sorted(folder.glob("*.parquet"))
    rows = pa.concat_tables(pq.read_table(f, columns=["id", "text"]) for f in files).to_pylist()
    rows.sort(key=lambda r: (r["id"], r["text"]))
    ids, full = hashlib.sha256(), hashlib.sha256()
    for r in rows:
        ids.update(f"{r['id']}\0".encode())
        full.update(f"{r['id']}\0{r['text']}\0".encode())
    return {"ids": ids.hexdigest()[:16], "ids_text": full.hexdigest()[:16]}


def main(argv: list[str] | None = None) -> None:
    """Run one command and print its result as one JSON line."""
    p = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    sub = p.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("copy", help="copy documents, no filters")
    s.add_argument("--input", type=Path, required=True)
    s.add_argument("--glob", default="*.parquet")
    s.add_argument("--out", type=Path, required=True)
    s.add_argument("--tasks", type=int, default=1)
    s.add_argument("--workers", type=int, default=1)
    s.add_argument("--limit", type=int, default=-1)
    s = sub.add_parser("filter", help="run the rule filters")
    s.add_argument("--input", type=Path, required=True)
    s.add_argument("--glob", default="*.parquet")
    s.add_argument("--out", type=Path, required=True)
    s.add_argument("--rules", nargs="+", choices=list(RULES), default=list(RULES))
    s.add_argument("--tokenizer", choices=("spacy", "split"), default="spacy")
    s.add_argument("--reverse", action="store_true", help="run the rules in reverse order")
    s.add_argument(
        "--c4-terminal-punct", action="store_true", help="C4's end-punctuation line rule"
    )
    s.add_argument("--tasks", type=int, default=1)
    s.add_argument("--workers", type=int, default=1)
    s.add_argument("--limit", type=int, default=-1)
    s = sub.add_parser("reshard", help="rewrite the input into a chosen number of files")
    s.add_argument("--input", type=Path, required=True)
    s.add_argument("--glob", default="*.parquet")
    s.add_argument("--out", type=Path, required=True)
    s.add_argument("--files", type=int, required=True)
    s.add_argument("--rows", type=int, default=-1)
    a = p.parse_args(argv)

    if a.cmd == "copy":
        shutil.rmtree(a.out, ignore_errors=True)
        steps = [pl.reader(a.input, a.glob, a.limit), pl.writer(a.out / "kept")]
        res = pl.run(steps, a.tasks, a.workers, a.out / "logs")
        res["rows_out"] = count_rows(a.out / "kept")
        res.pop("stats")
        print(json.dumps(res))
    elif a.cmd == "reshard":
        rows = reshard(sorted(a.input.glob(a.glob)), a.out, a.files, a.rows)
        summary = {"files": len(rows), "rows": sum(rows), "min": min(rows), "max": max(rows)}
        print(json.dumps(summary))
    elif a.cmd == "filter":
        shutil.rmtree(a.out, ignore_errors=True)
        rej = a.out / "rejected"
        rules: dict[str, Callable[..., Any]] = {
            **RULES,
            "c4": partial(pl.c4, terminal_punct=a.c4_terminal_punct),
        }
        order = [r for r in RULES if r in a.rules]
        if a.reverse:
            order.reverse()
        filters = [rules[r](rej, a.tokenizer) for r in order]
        steps = [pl.reader(a.input, a.glob, a.limit), *filters, pl.writer(a.out / "kept")]
        res = pl.run(steps, a.tasks, a.workers, a.out / "logs")
        stats = res.pop("stats")
        kept = count_rows(a.out / "kept")
        drops = reasons(rej)
        res |= {
            "rules": a.rules,
            "tokenizer": a.tokenizer,
            "kept": kept,
            "dropped": sum(drops.values()),
        }
        res |= {"docs_in": kept + res["dropped"], "reasons": drops}
        per_filter = attribution.summarize_stats(stats)
        attribution.check_conservation(per_filter, res["docs_in"], kept)
        if sum(f.dropped for f in per_filter) != res["dropped"]:
            raise SystemExit("rejected files and pipeline statistics disagree")
        res["per_filter"] = [asdict(f) for f in per_filter]
        res["kept_hash"] = kept_hash(a.out / "kept")
        print(json.dumps(res))


if __name__ == "__main__":
    main()
