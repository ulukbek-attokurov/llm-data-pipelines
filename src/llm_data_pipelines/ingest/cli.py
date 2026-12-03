"""Command line for listing, downloading, verifying, sampling and profiling shards.

Examples:
    python -m llm_data_pipelines.ingest.cli sample --out data/sample.parquet
    python -m llm_data_pipelines.ingest.cli download --n 5 --concurrency 4 --dir data/raw
    python -m llm_data_pipelines.ingest.cli verify --n 5 --dir data/raw
    python -m llm_data_pipelines.ingest.cli profile --glob 'data/*.parquet' --out profile.json
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from llm_data_pipelines.ingest import download as ingest
from llm_data_pipelines.ingest import profile as prof


def main(argv: list[str] | None = None) -> None:
    """Run one command and print its result as JSON."""
    p = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    sub = p.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("list")
    s.add_argument("--n", type=int, default=5)
    s = sub.add_parser("download")
    s.add_argument("--n", type=int, default=5)
    s.add_argument("--skip", type=int, default=0, help="start at shard index `skip`")
    s.add_argument("--concurrency", type=int, default=4)
    s.add_argument("--dir", type=Path, required=True)
    s = sub.add_parser("verify")
    s.add_argument("--n", type=int, default=5)
    s.add_argument("--skip", type=int, default=0)
    s.add_argument("--dir", type=Path, required=True)
    s = sub.add_parser("profile")
    s.add_argument("--glob", required=True)
    s.add_argument("--out", type=Path, required=True)
    s.add_argument("--md", type=Path, default=None)
    s = sub.add_parser("sample", help="first row groups of the first shard, read remotely")
    s.add_argument("--out", type=Path, required=True)
    s.add_argument("--row-groups", type=int, default=5)
    a = p.parse_args(argv)

    if a.cmd == "list":
        for sp in ingest.list_shards(a.n):
            print(json.dumps(sp.__dict__))
    elif a.cmd == "download":
        rec = ingest.download_all(ingest.list_shards(a.skip + a.n)[a.skip :], a.dir, a.concurrency)
        print(json.dumps(rec))
    elif a.cmd == "verify":
        for sp in ingest.list_shards(a.skip + a.n)[a.skip :]:
            print(json.dumps(ingest.verify(a.dir / sp.path, sp.size)))
    elif a.cmd == "profile":
        res = prof.profile(a.glob)
        a.out.parent.mkdir(parents=True, exist_ok=True)
        a.out.write_text(json.dumps(res, indent=1))
        if a.md:
            a.md.write_text(prof.to_markdown(res))
        print(json.dumps({"profile": str(a.out), "rows": res.get("rows")}))
    elif a.cmd == "sample":
        rows = ingest.sample_rows(a.out, a.row_groups)
        print(json.dumps({"sample": str(a.out), "rows": rows}))


if __name__ == "__main__":
    main()
