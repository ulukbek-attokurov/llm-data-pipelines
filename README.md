# llm-data-pipelines

Data preparation for language-model pretraining, built and measured step by step on real web text
(FineWeb-Edu). This release covers **ingestion, profiling and rule-based filtering**. Deduplication,
distributed processing, tokenization and packing are planned and are not included yet.

## What is inside

| Package | What it does |
|---|---|
| `ingest` | Lists shards at a pinned dataset revision, downloads them concurrently, verifies them (size, Parquet magic bytes, footer) and profiles them with DuckDB |
| `filters` | Runs the Gopher, C4 and FineWeb rules with [datatrove](https://github.com/huggingface/datatrove), credits every dropped document to a rule, checks that none is lost, and fingerprints the output so parallel runs can be compared |

The filter rules are datatrove's. This repository adds the ingestion, attribution, conservation
checks, resharding, output hashing and benchmarks around them.

## Quick start

Requires Python 3.12 and [uv](https://docs.astral.sh/uv/).

```bash
uv sync
uv run python -m llm_data_pipelines.ingest.cli sample --out data/sample.parquet
uv run python -m llm_data_pipelines.filters.cli filter --input data --out out --tokenizer split
```

`sample` reads five row groups (5,000 documents) from the first shard without downloading the shard.
The filter takes about 30 s on a laptop and keeps **4,910** documents. Its JSON output ends with
`"ids_text": "3cebf3e3c0ea2659"`, a hash of the kept ids and text. `make check` runs lint, types and tests.

## Findings

All numbers were measured with the files in `results/`. Laptop and server times must not be compared
with each other.

**1. Files, not workers, limit the speedup.** datatrove never splits a file. 20,000 documents, spaCy
tokenizer, 8 dedicated CPUs, 3 runs each, median (range), from [`sweep.jsonl`](results/filters/sweep.jsonl):

| Files | Workers | Wall time | Speedup |
|---|---|---|---|
| 40 | 1 | 980 s (977–985) | 1.0× |
| 40 | 2 | 498 s (494–501) | 2.0× |
| 40 | 4 | 254 s (250–259) | 3.9× |
| 40 | 8 | 136 s (135–137) | 7.2× |
| 5 | 8 | 209 s (208–212) | 4.7× |

All runs kept the same 17,933 documents, with the same hash of ids and text.

**2. The order of the rules changes the result.** 5,000 documents, whitespace tokenizer:

| Rule order | C4 punctuation rule off | on |
|---|---|---|
| repetition → quality → C4 → FineWeb | 4,910 kept | 4,690 kept |
| reversed | 4,913 kept | 4,625 kept |

C4 edits text, so later filters judge a different document. With its punctuation rule off it edited
105 of 4,994 kept documents; with the rule on, 4,036 of 4,740, removing 17.8 % of their characters.
Sources: `laptop_split_*.json`, `laptop_splitpunct_*.json`, `laptop_c4_edits.json`.

**3. The share of dropped documents is dominated by one rule.** On 200,000 documents with the spaCy
tokenizer, 179,208 were kept (89.6 %). Of 20,792 drops, 18,979 came from `gopher_below_alpha_threshold`.
With a whitespace tokenizer the same rule dropped 6 of 5,000 documents. FineWeb-Edu is already filtered,
so these rates do not describe raw web text.

**4. Profiling 10 GB (3.66 M documents).** Median length 2,930 characters (p99 34,838); 1.35 % of rows
repeat a URL. Shards are blocks of crawl dumps, so the first few shards are not a random sample. The
full report is in [docs/data_profile_fineweb_edu.md](docs/data_profile_fineweb_edu.md).

**5. A truncated shard can pass a naive check.** The Hub client returned a truncated file as valid when
its modification time was old. `verify` compares size and footer with the Hub metadata and rejects it
([log](results/ingest/truncated_shard.txt)).

## Limitations

- Download speeds are single runs (`results/ingest/dl_*.json`): 93.7 MB/s one at a time and 130.7 MB/s
  with four at once, on different shards, so they are not a controlled comparison.
- The 200,000-document run is a single run. Counts are deterministic; the time is not a benchmark.
- `max_process_rss_mb_so_far` in the sweep includes the parent process that hashes the output. It is
  not the memory use of the filters.
- DuckDB `approx_quantile` is not bit-repeatable; HyperLogLog counts are approximate (−5.7 % on URLs).
- English rules on one dataset. Filter thresholds are datatrove's defaults and were not tuned.

## Data and references

Data: [FineWeb-Edu](https://huggingface.co/datasets/HuggingFaceFW/fineweb-edu) (Lozhkov et al., 2024),
released under ODC-By 1.0; its use is also subject to the Common Crawl terms of use. The data is
downloaded from the Hub and is not redistributed here. Rules: Rae et al. 2021 (Gopher), Raffel et al.
2019 (C4), Penedo et al. 2024 (FineWeb).

## How this was made

The code and documentation were written with an AI coding assistant (Claude), which also ran most of
the benchmarks. The author set the goals and scope, made the project decisions, ran the checks of each
step and reviewed the work.

## License

MIT, see [LICENSE](LICENSE). The licence covers the code, not the dataset.
