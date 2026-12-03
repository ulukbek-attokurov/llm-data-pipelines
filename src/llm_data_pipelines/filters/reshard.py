"""Rewrite Parquet files into a chosen number of evenly sized files.

A file is the smallest unit of work in datatrove, so the number of input files limits how many
tasks can be busy at once. Resharding changes that limit without changing the documents.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pyarrow.parquet as pq


def reshard(inputs: list[Path], output_dir: Path, n_files: int, max_rows: int = -1) -> list[int]:
    """Copy rows from `inputs`, in order, into `n_files` Parquet files of near-equal row count.

    Args:
        inputs: source files with the same schema, read in the given order.
        output_dir: destination; must not already contain Parquet files.
        n_files: number of files to write.
        max_rows: copy only the first rows (-1 copies all).

    Returns:
        Rows written per file. Sizes differ by at most one row.
    """
    if n_files < 1:
        raise ValueError("n_files must be at least 1")
    output_dir.mkdir(parents=True, exist_ok=True)
    if any(output_dir.glob("*.parquet")):
        raise FileExistsError(f"{output_dir} already contains Parquet files")
    sources = [pq.ParquetFile(f) for f in inputs]
    if not sources:
        raise ValueError("no input files")
    total = sum(s.metadata.num_rows for s in sources)
    if max_rows >= 0:
        total = min(total, max_rows)
    if total < n_files:
        raise ValueError(f"cannot spread {total} rows over {n_files} files")
    targets = [total // n_files + (i < total % n_files) for i in range(n_files)]

    current, room = 0, targets[0]
    out: Any = pq.ParquetWriter(output_dir / f"{0:05d}.parquet", sources[0].schema_arrow)
    left = total
    try:
        for source in sources:
            for batch in source.iter_batches(batch_size=1000):
                start = 0
                while start < batch.num_rows and left > 0:
                    if room == 0:
                        out.close()
                        current += 1
                        room = targets[current]
                        path = output_dir / f"{current:05d}.parquet"
                        out = pq.ParquetWriter(path, sources[0].schema_arrow)
                    n = min(room, batch.num_rows - start)
                    out.write_batch(batch.slice(start, n))
                    start, room, left = start + n, room - n, left - n
                if left == 0:
                    return targets
    finally:
        out.close()
    return targets
