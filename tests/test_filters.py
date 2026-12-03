"""Filter tests on small hand-made Parquet input; no network."""

from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from llm_data_pipelines.filters import attribution, cli
from llm_data_pipelines.filters import pipeline as pl
from llm_data_pipelines.filters.reshard import reshard

GOOD = (
    "The river flows through the old town, and the stone bridge was built after the great flood. "
    "Children walk to school with their parents while the teacher prepares a lesson on the water "
    "cycle. Clouds form when warm air rises and cools; rain then falls on the hills and feeds the "
    "streams that join the river. Farmers in the valley depend on this water for their fields, so "
    "the village keeps careful records of rainfall every season and shares them with the region. "
    "It is a quiet place."
)  # varied prose, 5 sentences, ~80 words: passes every rule


def make_input(folder: Path, files: int = 3, per_file: int = 4) -> int:
    folder.mkdir(parents=True)
    n = 0
    for f in range(files):
        rows = [
            {"text": GOOD, "id": f"d{f}-{i}", "url": f"http://x/{f}/{i}"} for i in range(per_file)
        ]
        pq.write_table(pa.Table.from_pylist(rows), folder / f"{f:03d}.parquet")
        n += per_file
    return n


def test_copy_keeps_every_doc(tmp_path: Path) -> None:
    n = make_input(tmp_path / "in")
    out = tmp_path / "out"
    res = pl.run([pl.reader(tmp_path / "in"), pl.writer(out / "kept")], 2, 2, out / "logs")
    assert cli.count_rows(out / "kept") == n == 12
    assert res["tasks"] == 2 and res["wall_s"] > 0
    kept = pq.read_table(out / "kept").column_names
    assert {"text", "id", "url"} <= set(kept)  # metadata expanded back into columns


def test_split_words_keeps_punctuation_attached() -> None:
    assert pl.SplitWords().word_tokenize("I found one. Then, I left") == [
        "I",
        "found",
        "one.",
        "Then,",
        "I",
        "left",
    ]


def test_gopher_quality_drops_short_and_bullets(tmp_path: Path) -> None:
    folder = tmp_path / "in"
    folder.mkdir()
    rows = [
        {"text": GOOD, "id": "good", "url": "u1"},
        {"text": "Too short to be a document.", "id": "short", "url": "u2"},
        {
            "text": "\n".join(f"- item number {i} of the list" for i in range(40)),
            "id": "bullets",
            "url": "u3",
        },
    ]
    pq.write_table(pa.Table.from_pylist(rows), folder / "000.parquet")
    out = tmp_path / "out"
    for tok in ("spacy", "split"):
        steps = [
            pl.reader(folder),
            pl.gopher_quality(out / tok / "rej", tok),
            pl.writer(out / tok / "kept"),
        ]
        pl.run(steps, 1, 1, out / tok / "logs")
        assert pq.read_table(out / tok / "kept").column("id").to_pylist() == ["good"]
        why = cli.reasons(out / tok / "rej")
        assert why == {"gopher_short_doc": 1, "gopher_too_many_bullets": 1}


def test_gopher_repetition_drops_repeated_lines(tmp_path: Path) -> None:
    folder = tmp_path / "in"
    folder.mkdir()
    spam = "\n".join(["Buy cheap shoes online today"] * 30 + ["Contact us for more information"])
    rows = [{"text": GOOD, "id": "good", "url": "u1"}, {"text": spam, "id": "spam", "url": "u2"}]
    pq.write_table(pa.Table.from_pylist(rows), folder / "000.parquet")
    out = tmp_path / "out"
    steps = [pl.reader(folder), pl.gopher_repetition(out / "rej", "split"), pl.writer(out / "kept")]
    pl.run(steps, 1, 1, out / "logs")
    assert pq.read_table(out / "kept").column("id").to_pylist() == ["good"]
    assert cli.reasons(out / "rej") == {"dup_line_frac": 1}  # 29 of 31 lines are repeats


def test_c4_drops_and_edits(tmp_path: Path) -> None:
    folder = tmp_path / "in"
    folder.mkdir()
    menu = "| Home | About |\n" + GOOD  # a 4-token menu line without end punctuation
    rows = [
        {"text": menu, "id": "menu", "url": "u1"},
        {
            "text": GOOD + "\nLorem ipsum dolor sit amet, consectetur adipiscing.",
            "id": "lorem",
            "url": "u2",
        },
        {
            "text": GOOD + "\nvar x = { a: 1 }; and the code goes on here.",
            "id": "code",
            "url": "u3",
        },
    ]
    pq.write_table(pa.Table.from_pylist(rows), folder / "000.parquet")
    for punct, menu_line_kept in ((False, True), (True, False)):
        out = tmp_path / f"out{punct}"
        c4 = pl.c4(out / "rej", "split", terminal_punct=punct)
        pl.run([pl.reader(folder), c4, pl.writer(out / "kept")], 1, 1, out / "logs")
        kept = pq.read_table(out / "kept").to_pylist()
        assert [r["id"] for r in kept] == ["menu"]
        assert ("| Home | About |" in kept[0]["text"]) is menu_line_kept  # C4 edits the text
        assert cli.reasons(out / "rej") == {"lorem_ipsum": 1, "curly_bracket": 1}


def test_fineweb_drops_short_lines(tmp_path: Path) -> None:
    folder = tmp_path / "in"
    folder.mkdir()
    shorts = "\n".join(f"Short line {i} here." for i in range(40))  # 40 lines <= 30 chars
    rows = [
        {"text": GOOD, "id": "good", "url": "u1"},
        {"text": shorts, "id": "shorts", "url": "u2"},
    ]
    pq.write_table(pa.Table.from_pylist(rows), folder / "000.parquet")
    out = tmp_path / "out"
    pl.run(
        [pl.reader(folder), pl.fineweb(out / "rej", "split"), pl.writer(out / "kept")],
        1,
        1,
        out / "logs",
    )
    assert pq.read_table(out / "kept").column("id").to_pylist() == ["good"]
    assert cli.reasons(out / "rej") == {"short_line_ratio": 1}


def test_attribution_accounts_for_every_document(tmp_path: Path) -> None:
    folder = tmp_path / "in"
    folder.mkdir()
    spam = "\n".join(["Buy cheap shoes online today"] * 30)
    rows = [
        {"text": GOOD, "id": "good"},
        {"text": " ".join(GOOD.split()[:40]), "id": "short"},
        {"text": spam, "id": "spam"},
    ]
    pq.write_table(pa.Table.from_pylist(rows), folder / "000.parquet")
    out = tmp_path / "out"
    steps = [
        pl.reader(folder),
        pl.gopher_repetition(out / "rej", "split"),
        pl.gopher_quality(out / "rej", "split"),
        pl.writer(out / "kept"),
    ]
    stats = pl.run(steps, 1, 1, out / "logs")["stats"]
    counts = attribution.summarize_stats(stats)
    assert [(c.docs_in, c.kept, c.dropped) for c in counts] == [(3, 2, 1), (2, 1, 1)]
    attribution.check_conservation(counts, docs_in=3, kept=1)
    with pytest.raises(ValueError, match="files hold 2"):
        attribution.check_conservation(counts, docs_in=3, kept=2)


def test_reshard_keeps_rows_in_order_and_balances_files(tmp_path: Path) -> None:
    src = tmp_path / "src"
    src.mkdir()
    pq.write_table(pa.table({"id": list(range(1500))}), src / "a.parquet")
    pq.write_table(pa.table({"id": list(range(1500, 2503))}), src / "b.parquet")
    for max_rows, expected in ((-1, 2503), (2100, 2100), (4, 4)):
        out = tmp_path / f"out{max_rows}"
        counts = reshard(sorted(src.glob("*.parquet")), out, 4, max_rows)
        files = sorted(out.glob("*.parquet"))
        ids = [i for f in files for i in pq.read_table(f)["id"].to_pylist()]
        assert ids == list(range(expected))
        assert [pq.ParquetFile(f).metadata.num_rows for f in files] == counts
        assert max(counts) - min(counts) <= 1
