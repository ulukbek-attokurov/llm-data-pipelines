"""List, download and verify Parquet shards of a dataset on the Hugging Face Hub.

The dataset revision is pinned, so every run reads the same bytes.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

REPO = "HuggingFaceFW/fineweb-edu"
SUBDIR = "sample/10BT"
REVISION = "87f09149ef4734204d70ed1d046ddc9ca3f2b8f9"


@dataclass(frozen=True)
class ShardSpec:
    """One Parquet shard as described by the Hub, before download."""

    path: str  # path inside the repo, e.g. sample/10BT/000_00000.parquet
    size: int  # bytes, from the Hub metadata
    sha256: str | None  # LFS content hash, from the Hub metadata


def list_shards(
    n: int, repo: str = REPO, subdir: str = SUBDIR, revision: str = REVISION
) -> list[ShardSpec]:
    """Return the first n Parquet shards under `subdir` at the pinned revision (no download)."""
    from huggingface_hub import HfApi
    from huggingface_hub.hf_api import RepoFile

    tree = HfApi().list_repo_tree(repo, path_in_repo=subdir, repo_type="dataset", revision=revision)
    specs = []
    for entry in tree:
        # the tree mixes RepoFile and RepoFolder; only files have a size
        if not isinstance(entry, RepoFile) or not entry.path.endswith(".parquet"):
            continue
        lfs = getattr(entry, "lfs", None)  # big files: a pointer with size + sha256
        specs.append(ShardSpec(entry.path, entry.size, lfs.sha256 if lfs else None))
    specs.sort(key=lambda s: s.path)  # deterministic order: 000, 001, ...
    return specs[:n]


def download_one(spec: ShardSpec, local_dir: Path) -> dict[str, Any]:
    """Download one shard into local_dir (blocking), time it, compare its size with the Hub."""
    from huggingface_hub import hf_hub_download

    target = local_dir / spec.path
    # local_dir mode trusts an existing file while its mtime is not newer than the saved metadata
    # (_local_folder.py:334-339); otherwise it re-hashes and re-downloads. So "existed" is not
    # "cached": compare the file before and after the call (measured).
    before = target.stat() if target.exists() else None
    t0 = time.perf_counter()
    local = Path(
        hf_hub_download(
            REPO, spec.path, repo_type="dataset", revision=REVISION, local_dir=local_dir
        )
    )
    s = time.perf_counter() - t0
    after = local.stat()
    size = after.st_size
    cached = before is not None and (before.st_mtime_ns, before.st_size) == (
        after.st_mtime_ns,
        after.st_size,
    )
    return {
        "path": spec.path,
        "bytes": size,
        "s": round(s, 2),
        "mb_per_s": None if cached or s <= 0 else round(size / 1e6 / s, 1),  # no rate for a skip
        "size_ok": size == spec.size,
        "cached": cached,  # returned as is, nothing downloaded
        "existed": before is not None,
    }


def download_all(
    specs: list[ShardSpec],
    local_dir: Path,
    concurrency: int,
    fn: Callable[[ShardSpec, Path], dict[str, Any]] = download_one,
) -> dict[str, Any]:
    """Run fn (a blocking download) for every spec, at most `concurrency` at a time."""

    async def main() -> list[dict[str, Any]]:
        sem = asyncio.Semaphore(concurrency)  # the gate: k downloads in flight

        async def one(spec: ShardSpec) -> dict[str, Any]:
            async with sem:
                return await asyncio.to_thread(fn, spec, local_dir)  # blocking call on a thread

        return list(await asyncio.gather(*(one(s) for s in specs)))  # results in input order

    t0 = time.perf_counter()
    files = asyncio.run(main())
    wall = time.perf_counter() - t0
    total = sum(r["bytes"] for r in files)
    fetched = sum(r["bytes"] for r in files if not r.get("cached"))  # a cached file is no transfer
    return {
        "concurrency": concurrency,
        "n_files": len(files),
        "bytes": total,
        "bytes_fetched": fetched,
        "wall_s": round(wall, 2),
        "mb_per_s": round(fetched / 1e6 / wall, 1) if wall > 0 and fetched else None,
        "all_size_ok": all(r["size_ok"] for r in files),
        "files": files,
    }


def verify(path: Path, expected_size: int) -> dict[str, Any]:
    """Check integrity cheaply: size vs Hub metadata, PAR1 magic at both ends, footer parses."""
    import pyarrow.parquet as pq

    size = path.stat().st_size if path.exists() else -1
    rec: dict[str, Any] = {
        "path": str(path),
        "bytes": size,
        "size_ok": size == expected_size,
        "parquet_ok": False,
        "rows": None,
        "row_groups": None,
        "error": None,
    }
    try:
        with path.open("rb") as f:
            head = f.read(4)
            f.seek(-8, 2)  # last 8 bytes: 4-byte footer length + magic
            tail = f.read(8)
        if head != b"PAR1" or tail[4:] != b"PAR1":
            raise ValueError(f"magic bytes missing (head={head!r}, tail={tail[4:]!r})")
        md = pq.ParquetFile(path).metadata  # parses the footer: schema + row-group index
        rec.update(parquet_ok=True, rows=md.num_rows, row_groups=md.num_row_groups)
    except (OSError, ValueError) as e:  # pyarrow's ArrowInvalid is a ValueError
        rec["error"] = f"{type(e).__name__}: {e}"
    return rec


def sample_rows(path: Path, n_row_groups: int = 5, shard: int = 0) -> int:
    """Write the first row groups of one remote shard to `path`, without downloading the shard.

    Each row group of this dataset holds 1,000 documents. Returns the number of rows written.
    """
    import pyarrow.parquet as pq
    from huggingface_hub import HfFileSystem

    spec = list_shards(shard + 1)[shard]
    path.parent.mkdir(parents=True, exist_ok=True)
    with HfFileSystem().open(f"datasets/{REPO}@{REVISION}/{spec.path}", "rb") as f:
        source = pq.ParquetFile(f)
        table = source.read_row_groups(list(range(n_row_groups)))
    pq.write_table(table, path)
    return int(table.num_rows)
