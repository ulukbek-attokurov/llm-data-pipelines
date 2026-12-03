"""Build a filter pipeline from datatrove readers, writers and quality rules."""

from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any

from datatrove.executor import LocalPipelineExecutor
from datatrove.pipeline.filters import (
    C4QualityFilter,
    FineWebQualityFilter,
    GopherQualityFilter,
    GopherRepetitionFilter,
)
from datatrove.pipeline.readers import ParquetReader
from datatrove.pipeline.writers import ParquetWriter
from datatrove.utils.word_tokenizers import WhitespaceTokenizer, WordTokenizer


def reader(input_dir: str | Path, glob: str = "*.parquet", limit: int = -1) -> ParquetReader:
    """Read Parquet rows as Documents; other columns than text and id become metadata.

    Files are the unit of work: task r of N reads files r, r+N, r+2N, ... (datatrove io.py:164-167).
    `limit` is per task (datatrove readers/base.py:51-55).
    """
    return ParquetReader(
        str(input_dir),
        glob_pattern=glob,
        read_metadata=True,  # keep url / dump / scores, so rejected docs can be inspected later
        limit=limit,
    )


def writer(output_dir: str | Path) -> ParquetWriter:
    """Write one Parquet file per task (${rank}.parquet), metadata back into columns."""
    return ParquetWriter(str(output_dir), output_filename="${rank}.parquet", expand_metadata=True)


def run(steps: list[Any], tasks: int, workers: int, logging_dir: str | Path) -> dict[str, Any]:
    """Run steps as `tasks` tasks on `workers` processes; return wall time + merged stats."""
    t0 = time.perf_counter()
    LocalPipelineExecutor(
        pipeline=steps,
        tasks=tasks,
        workers=workers,
        logging_dir=str(logging_dir),
        skip_completed=False,  # benchmarks re-run every time (resume would skip finished tasks)
    ).run()
    wall = time.perf_counter() - t0
    stats = json.loads((Path(logging_dir) / "stats.json").read_text())  # executor/local.py:149
    return {"tasks": tasks, "workers": workers, "wall_s": round(wall, 2), "stats": stats}


class SplitWords(WhitespaceTokenizer):  # type: ignore[misc]
    """Split words with str.split(), so punctuation stays attached to the word.

    datatrove's own WhitespaceTokenizer still calls spaCy's "xx" model (word_tokenizers.py:390-391);
    sentence splitting is inherited unchanged (a regex), only the word split differs.
    """

    def word_tokenize(self, text: str) -> list[str]:
        """Return the whitespace-separated words of `text`."""
        return text.split()


def word_tokenizer(name: str) -> str | WordTokenizer:
    """Return the tokenizer for 'spacy' (datatrove's English default) or 'split'."""
    if name == "spacy":
        return "en"  # datatrove: assets/tokenizer_assignment.csv, eng -> SpaCyTokenizer
    if name == "split":
        return SplitWords()
    raise ValueError(f"unknown tokenizer {name!r}")


def gopher_quality(rejected_dir: str | Path, tokenizer: str = "spacy") -> GopherQualityFilter:
    """Apply the Gopher quality rules (Rae et al. 2021) with datatrove defaults.

    Dropped docs go to <rejected_dir>/gopher_quality/, metadata["filter_reason"] set by the
    base filter (base_filter.py:76-80), so each drop reason can be read back with a real example.
    """
    return GopherQualityFilter(
        exclusion_writer=writer(Path(rejected_dir) / "gopher_quality"),
        language=word_tokenizer(tokenizer),
    )


def gopher_repetition(rejected_dir: str | Path, tokenizer: str = "spacy") -> GopherRepetitionFilter:
    """Apply the Gopher repetition rules, datatrove defaults (gopher_repetition_filter.py:78-83).

    Paragraph and line rules split on blank lines / newlines (no tokenizer); the n-gram rules use
    words, so they depend on the tokenizer like the quality rules.
    """
    return GopherRepetitionFilter(
        exclusion_writer=writer(Path(rejected_dir) / "gopher_repetition"),
        language=word_tokenizer(tokenizer),
    )


def c4(
    rejected_dir: str | Path, tokenizer: str = "spacy", terminal_punct: bool = False
) -> C4QualityFilter:
    """Apply the C4 line rules (Raffel et al. 2019; c4_filters.py:88-138).

    Per line: drop the line if it has a word > 1000 chars, < 3 words, "javascript" or a policy
    phrase (and, if terminal_punct, no end punctuation). Whole doc: drop on "lorem ipsum", "{" or
    < 5 sentences left. Kept lines are joined back into doc.text (:137): C4 edits documents.

    terminal_punct=False follows FineWeb's recipe: switching it on edits 4,036 of 4,740
    kept documents and removes 17.8 % of their characters (measured,
    results/filters/laptop_c4_edits.json).
    """
    return C4QualityFilter(
        exclusion_writer=writer(Path(rejected_dir) / "c4"),
        filter_no_terminal_punct=terminal_punct,
        language=word_tokenizer(tokenizer),  # used for sentence counting
    )


def fineweb(rejected_dir: str | Path, tokenizer: str = "spacy") -> FineWebQualityFilter:
    """Apply the FineWeb rules (fineweb_quality_filter.py:33-56, defaults :14-20).

    Drop if < 12 % of lines end in punctuation, > 67 % of lines are <= 30 chars, > 1 % of chars
    are in duplicated lines, or newlines / words > 0.3 (a list, not prose).
    """
    return FineWebQualityFilter(
        exclusion_writer=writer(Path(rejected_dir) / "fineweb"),
        language=word_tokenizer(tokenizer),  # only the list_ratio rule uses words
    )
