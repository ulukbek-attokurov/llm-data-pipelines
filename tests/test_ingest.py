"""Ingestion tests; no network: downloads use a fake function, data is synthetic."""

import time
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from llm_data_pipelines.ingest import download as ingest
from llm_data_pipelines.ingest import profile as prof

SPECS = [ingest.ShardSpec(f"s/{i:03d}.parquet", 10_000_000, None) for i in range(8)]


def _fake(sleep_s: float) -> Any:
    def fn(spec: ingest.ShardSpec, local_dir: Path) -> dict[str, Any]:
        time.sleep(sleep_s)  # a blocking wait, like a socket read
        return {"path": spec.path, "bytes": spec.size, "s": sleep_s, "size_ok": True}

    return fn


def _write_documents(path: Path, n: int = 200) -> None:
    rows = [
        {
            "text": f"Document number {i}. " * (1 + i % 7),
            "id": f"doc-{i}",
            "dump": "CC-MAIN-2024-10",
            "url": f"https://www.example{i % 5}.org/page/{i}",
            "token_count": 5 * (1 + i % 7),
            "language_score": 0.9 + (i % 10) / 100,
            "score": 2.5 + (i % 20) / 10,
            "int_score": 3 + i % 3,
        }
        for i in range(n)
    ]
    pq.write_table(pa.Table.from_pylist(rows), path)


@pytest.mark.parametrize("k", [1, 4, 8])
def test_download_all_keeps_order_and_overlaps_waits(tmp_path: Path, k: int) -> None:
    rec = ingest.download_all(SPECS, tmp_path, k, fn=_fake(0.1))
    assert [r["path"] for r in rec["files"]] == [s.path for s in SPECS]
    assert rec["bytes"] == 8 * 10_000_000 and rec["concurrency"] == k
    if k == 1:
        assert rec["wall_s"] >= 0.8
    else:
        assert rec["wall_s"] < 0.7  # generous: CI machines are slow


def test_verify_accepts_a_good_file_and_rejects_a_truncated_one(tmp_path: Path) -> None:
    path = tmp_path / "docs.parquet"
    _write_documents(path)
    size = path.stat().st_size
    good = ingest.verify(path, size)
    assert good["size_ok"] and good["parquet_ok"] and good["rows"] == 200
    with path.open("r+b") as f:
        f.truncate(size // 2)
    bad = ingest.verify(path, size)
    assert not bad["size_ok"] and not bad["parquet_ok"] and bad["error"]


def test_profile_reports_counts_and_distributions(tmp_path: Path) -> None:
    path = tmp_path / "docs.parquet"
    _write_documents(path)
    p = prof.profile(str(path))
    assert p["rows"] == 200 and p["nulls"]["text"] == 0
    assert sum(r["n"] for r in p["int_score"]) == 200
    assert p["domains"]["distinct"] == 5
    assert p["duplicates"]["id_distinct_exact"] == 200
    assert "| p50 |" in prof.to_markdown(p)
