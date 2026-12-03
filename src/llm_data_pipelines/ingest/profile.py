"""Profile Parquet shards with DuckDB, one streaming scan per query."""

from __future__ import annotations

import time
from typing import Any

QS = (0.01, 0.1, 0.5, 0.9, 0.99)
QNAMES = ("p1", "p10", "p50", "p90", "p99")
# host = text between "scheme://" and the first / : ? #, lower-cased, without a leading "www."
HOST = r"regexp_replace(lower(regexp_extract(url, '^[a-zA-Z]+://([^/:?#]+)', 1)), '^www\.', '')"


def _q(values: list[Any]) -> dict[str, float]:
    return {k: float(v) for k, v in zip(QNAMES, values, strict=True)}


def profile(glob: str) -> dict[str, Any]:
    """Compute schema, sizes, nulls, score / language / dump distributions, domains, duplicates."""
    import duckdb

    con = duckdb.connect()
    src = f"read_parquet('{glob}')"
    timing: dict[str, float] = {}

    def run(name: str, sql: str) -> list[tuple[Any, ...]]:
        t0 = time.perf_counter()
        rows = con.execute(sql).fetchall()
        timing[name] = round(time.perf_counter() - t0, 3)
        return rows

    qs = list(QS)
    cols = [r[0] for r in run("schema", f"DESCRIBE SELECT * FROM {src}")]

    # A: sizes and score quantiles (the only query that reads the big `text` column)
    (a,) = run(
        "sizes",
        f"""SELECT count(*), sum(length(text)), approx_quantile(length(text), {qs}),
                   min(length(text)), max(length(text)),
                   sum(token_count), approx_quantile(token_count, {qs}),
                   approx_quantile(language_score, {qs}), approx_quantile(score, {qs})
            FROM {src}""",
    )
    rows = int(a[0])

    # B: nulls per column (count(col) skips NULLs)
    (b,) = run("nulls", f"SELECT {', '.join(f'count(*) - count({c})' for c in cols)} FROM {src}")

    # C, D, E: small columns, GROUP BY
    int_score = run("int_score", f"SELECT int_score, count(*) FROM {src} GROUP BY 1 ORDER BY 1")
    lang = run(
        "language_hist",
        f"SELECT floor(language_score * 20) / 20 AS bin, count(*) FROM {src} GROUP BY 1 ORDER BY 1",
    )
    dumps = run("dumps", f"SELECT dump, count(*) FROM {src} GROUP BY 1 ORDER BY 1")

    # F: domains: counts per host, then top 20 and the share of the top 10 / 100 hosts
    run(
        "hosts",
        f"CREATE TEMP TABLE hosts AS SELECT {HOST} AS host, count(*) AS n FROM {src} GROUP BY 1",
    )
    top20 = run("top20", "SELECT host, n FROM hosts ORDER BY n DESC, host LIMIT 20")
    (f,) = run(
        "host_shares",
        """SELECT count(*),
                  sum(n) FILTER (WHERE r <= 10) / sum(n),
                  sum(n) FILTER (WHERE r <= 100) / sum(n)
           FROM (SELECT n, row_number() OVER (ORDER BY n DESC) AS r FROM hosts)""",
    )

    # G: duplicates, exact (hash table of all values) vs HyperLogLog sketch (fixed small memory)
    (g,) = run(
        "duplicates",
        f"""SELECT count(DISTINCT url), approx_count_distinct(url),
                   count(DISTINCT id), approx_count_distinct(id)
            FROM {src}""",
    )

    return {
        "glob": glob,
        "duckdb": duckdb.__version__,
        "columns": cols,
        "rows": rows,
        "text_chars_total": int(a[1]),
        "text_chars_quantiles": _q(a[2]) | {"min": float(a[3]), "max": float(a[4])},
        "token_count_total": int(a[5]),
        "token_count_quantiles": _q(a[6]),
        "language_score_quantiles": _q(a[7]),
        "score_quantiles": _q(a[8]),
        "nulls": dict(zip(cols, (int(x) for x in b), strict=True)),
        "int_score": [{"value": int(v), "n": int(n)} for v, n in int_score],
        "language_score_hist": [{"bin": round(float(v), 2), "n": int(n)} for v, n in lang],
        "dumps": [{"dump": d, "n": int(n)} for d, n in dumps],
        "domains": {
            "distinct": int(f[0]),
            "top10_share": float(f[1]),
            "top100_share": float(f[2]),
            "top20": [{"host": h, "n": int(n)} for h, n in top20],
        },
        "duplicates": {
            "url_distinct_exact": int(g[0]),
            "url_distinct_hll": int(g[1]),
            "url_dup_rows": rows - int(g[0]),
            "id_distinct_exact": int(g[2]),
            "id_distinct_hll": int(g[3]),
            "hll_rel_error_url": round(abs(int(g[1]) - int(g[0])) / max(1, int(g[0])), 5),
        },
        "query_s": timing,
    }


def to_markdown(p: dict[str, Any]) -> str:
    """Render a Markdown report of a profile() result (all numbers measured)."""
    rows = p["rows"]

    def pct(n: float) -> str:
        return f"{100 * n / rows:.2f} %"

    out = [
        "# FineWeb-Edu data profile",
        "",
        f"Source `{p['glob']}` · DuckDB {p['duckdb']} · all numbers *measured*.",
        "",
        f"- **rows:** {rows:,} · **text:** {p['text_chars_total'] / 1e9:.2f} G chars · "
        f"**tokens:** {p['token_count_total'] / 1e9:.3f} G "
        f"({p['text_chars_total'] / p['token_count_total']:.2f} chars/token)",
        f"- **nulls:** {', '.join(f'{c} {n}' for c, n in p['nulls'].items() if n) or 'none'}",
        "",
        "## Quantiles (approx_quantile, t-digest)",
        "",
        "| q | text chars | tokens | language_score | score |",
        "|---|---|---|---|---|",
    ]
    for q in ("p1", "p10", "p50", "p90", "p99"):
        out.append(
            f"| {q} | {p['text_chars_quantiles'][q]:,.0f} | {p['token_count_quantiles'][q]:,.0f} | "
            f"{p['language_score_quantiles'][q]:.3f} | {p['score_quantiles'][q]:.3f} |"
        )
    tq = p["text_chars_quantiles"]
    out += [f"| min / max | {tq['min']:,.0f} / {tq['max']:,.0f} | | | |", ""]

    out += ["## int_score", "", "| int_score | rows | share |", "|---|---|---|"]
    out += [f"| {r['value']} | {r['n']:,} | {pct(r['n'])} |" for r in p["int_score"]]
    out += ["", "## language_score histogram (bins of 0.05, █ = 2 % of rows)", "", "```"]
    out += [
        f"{r['bin']:.2f} {'█' * round(50 * r['n'] / rows):<50} {pct(r['n'])}"
        for r in p["language_score_hist"]
    ]
    out += ["```", "", "## Dumps (crawl snapshots)", "", "| dump | rows | share |", "|---|---|---|"]
    out += [f"| {r['dump']} | {r['n']:,} | {pct(r['n'])} |" for r in p["dumps"]]

    d = p["domains"]
    out += [
        "",
        "## Domains",
        "",
        f"{d['distinct']:,} distinct hosts · top 10 = {100 * d['top10_share']:.2f} % of rows · "
        f"top 100 = {100 * d['top100_share']:.2f} %",
        "",
        "| # | host | rows |",
        "|---|---|---|",
    ]
    out += [f"| {i} | {h['host']} | {h['n']:,} |" for i, h in enumerate(d["top20"], 1)]

    u = p["duplicates"]
    out += [
        "",
        "## Duplicates (exact vs HyperLogLog)",
        "",
        "| key | distinct (exact) | distinct (HLL) | duplicate rows |",
        "|---|---|---|---|",
        f"| url | {u['url_distinct_exact']:,} | {u['url_distinct_hll']:,} | "
        f"{u['url_dup_rows']:,} |",
        f"| id | {u['id_distinct_exact']:,} | {u['id_distinct_hll']:,} | "
        f"{rows - u['id_distinct_exact']:,} |",
        "",
        "## Query times (s)",
        "",
        " · ".join(f"{k} {v}" for k, v in p["query_s"].items()),
        "",
    ]
    return "\n".join(out)
