"""Benchmark the rule filters over worker and file counts, one fresh process per run.

Example:
    python -m llm_data_pipelines.filters.sweep --input raw --work sweep --out sweep.jsonl
"""

from __future__ import annotations

import argparse
import json
import resource
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

CLI = [sys.executable, "-m", "llm_data_pipelines.filters.cli"]


def run_cli(args: list[str]) -> tuple[dict[str, Any], float]:
    """Run one CLI command; return its JSON result and wall time including process start-up."""
    t0 = time.perf_counter()
    done = subprocess.run([*CLI, *args], capture_output=True, text=True)
    wall = time.perf_counter() - t0
    if done.returncode != 0:
        raise RuntimeError(done.stderr[-2000:])
    result: dict[str, Any] = json.loads(done.stdout.strip().splitlines()[-1])
    return result, wall


def plan(workers: list[int], runs: int) -> list[tuple[int, int]]:
    """(files, workers) per run: 40 files over the worker counts, then 5 files at the largest."""
    once = [(40, w) for w in workers] + [(5, max(workers))]
    return once * runs  # interleaved, so machine drift spreads over all configurations


def main(argv: list[str] | None = None) -> None:
    """Prepare the slices, warm up, run the worker sweep and the large attribution run."""
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--input", type=Path, required=True)
    p.add_argument("--work", type=Path, required=True)
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--rows", type=int, default=20_000)
    p.add_argument("--stats-rows", type=int, default=200_000)
    p.add_argument("--workers", type=int, nargs="+", default=[1, 2, 4, 8])
    p.add_argument("--runs", type=int, default=3)
    p.add_argument("--detach", action="store_true", help="continue in the background")
    a = p.parse_args(argv)
    if a.detach:
        args = [x for x in (argv or sys.argv[1:]) if x != "--detach"]
        with open(f"{a.out}.log", "w") as log:
            subprocess.Popen(
                [sys.executable, "-m", "llm_data_pipelines.filters.sweep", *args],
                stdin=subprocess.DEVNULL,
                stdout=log,
                stderr=log,
                start_new_session=True,
            )
        print(json.dumps({"detached": True}))
        return

    def emit(record: dict[str, Any]) -> None:
        with a.out.open("a") as f:
            f.write(json.dumps(record) + "\n")

    def slice_dir(files: int, rows: int) -> Path:
        d = Path(a.work) / f"in_{rows}_{files}"
        if not d.exists():
            src = ["--input", str(a.input), "--glob", "**/*.parquet"]
            run_cli(["reshard", *src, "--out", str(d), "--files", str(files), "--rows", str(rows)])
        return d

    def filter_run(kind: str, files: int, workers: int, rows: int) -> None:
        d = slice_dir(files, rows)
        args = ["filter", "--input", str(d), "--out", str(Path(a.work) / "out")]
        res, wall = run_cli([*args, "--tasks", str(files), "--workers", str(workers)])
        # RUSAGE_CHILDREN is a running maximum: the largest single process seen so far
        peak_kb = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss
        emit(
            {"kind": kind, "files": files, "wall_with_startup_s": round(wall, 2)}
            | {"max_process_rss_mb_so_far": round(peak_kb / 1024)}
            | res
        )

    filter_run("warmup", 40, max(a.workers), a.rows)
    for files, workers in plan(a.workers, a.runs):
        filter_run("curve", files, workers, a.rows)
    filter_run("stats", 40, max(a.workers), a.stats_rows)
    emit({"kind": "done"})


if __name__ == "__main__":
    main()
