# FineWeb-Edu data profile

Source `sample/10BT, shards 000–004` · DuckDB 2.0.0 · all numbers *measured*.

- **rows:** 3,661,000 · **text:** 17.27 G chars · **tokens:** 3.758 G (4.60 chars/token)
- **nulls:** none

## Quantiles (approx_quantile, t-digest)

| q | text chars | tokens | language_score | score |
|---|---|---|---|---|
| p1 | 470 | 105 | 0.763 | 2.516 |
| p10 | 973 | 211 | 0.892 | 2.575 |
| p50 | 2,930 | 628 | 0.946 | 2.911 |
| p90 | 8,910 | 1,934 | 0.973 | 3.588 |
| p99 | 34,838 | 7,760 | 0.987 | 4.140 |
| min / max | 174 / 640,136 | | | |

## int_score

| int_score | rows | share |
|---|---|---|
| 3 | 3,172,767 | 86.66 % |
| 4 | 485,433 | 13.26 % |
| 5 | 2,800 | 0.08 % |

## language_score histogram (bins of 0.05, █ = 2 % of rows)

```
0.65                                                    0.30 %
0.70                                                    0.50 %
0.75                                                    0.97 %
0.80 █                                                  2.31 %
0.85 ████                                               8.22 %
0.90 ██████████████████████                             43.94 %
0.95 ██████████████████████                             43.75 %
```

## Dumps (crawl snapshots)

| dump | rows | share |
|---|---|---|
| CC-MAIN-2013-20 | 81,578 | 2.23 % |
| CC-MAIN-2013-48 | 79,968 | 2.18 % |
| CC-MAIN-2014-10 | 81,536 | 2.23 % |
| CC-MAIN-2014-15 | 77,028 | 2.10 % |
| CC-MAIN-2014-23 | 87,060 | 2.38 % |
| CC-MAIN-2014-35 | 82,515 | 2.25 % |
| CC-MAIN-2014-41 | 84,900 | 2.32 % |
| CC-MAIN-2014-42 | 79,212 | 2.16 % |
| CC-MAIN-2014-49 | 69,485 | 1.90 % |
| CC-MAIN-2014-52 | 83,235 | 2.27 % |
| CC-MAIN-2015-06 | 76,748 | 2.10 % |
| CC-MAIN-2015-11 | 27,725 | 0.76 % |
| CC-MAIN-2017-26 | 81,575 | 2.23 % |
| CC-MAIN-2017-30 | 98,831 | 2.70 % |
| CC-MAIN-2017-34 | 105,095 | 2.87 % |
| CC-MAIN-2017-39 | 98,091 | 2.68 % |
| CC-MAIN-2017-43 | 114,300 | 3.12 % |
| CC-MAIN-2017-47 | 100,651 | 2.75 % |
| CC-MAIN-2017-51 | 92,798 | 2.53 % |
| CC-MAIN-2018-05 | 108,338 | 2.96 % |
| CC-MAIN-2018-09 | 109,038 | 2.98 % |
| CC-MAIN-2018-13 | 102,822 | 2.81 % |
| CC-MAIN-2018-17 | 19,776 | 0.54 % |
| CC-MAIN-2020-05 | 86,359 | 2.36 % |
| CC-MAIN-2020-10 | 86,184 | 2.35 % |
| CC-MAIN-2020-16 | 110,582 | 3.02 % |
| CC-MAIN-2020-24 | 92,656 | 2.53 % |
| CC-MAIN-2020-29 | 118,635 | 3.24 % |
| CC-MAIN-2020-34 | 91,577 | 2.50 % |
| CC-MAIN-2020-40 | 128,981 | 3.52 % |
| CC-MAIN-2020-45 | 98,652 | 2.69 % |
| CC-MAIN-2020-50 | 97,149 | 2.65 % |
| CC-MAIN-2021-04 | 70,616 | 1.93 % |
| CC-MAIN-2023-14 | 117,071 | 3.20 % |
| CC-MAIN-2023-23 | 155,688 | 4.25 % |
| CC-MAIN-2023-40 | 175,826 | 4.80 % |
| CC-MAIN-2023-50 | 169,885 | 4.64 % |
| CC-MAIN-2024-10 | 118,834 | 3.25 % |

## Domains

1,092,924 distinct hosts · top 10 = 2.35 % of rows · top 100 = 7.46 %

| # | host | rows |
|---|---|---|
| 1 | en.wikipedia.org | 25,065 |
| 2 | reference.com | 9,721 |
| 3 | britannica.com | 9,139 |
| 4 | enotes.com | 9,015 |
| 5 | phys.org | 6,774 |
| 6 | teacherspayteachers.com | 5,515 |
| 7 | newscientist.com | 5,509 |
| 8 | sciencedaily.com | 5,367 |
| 9 | redorbit.com | 4,970 |
| 10 | eurekalert.org | 4,871 |
| 11 | bookrags.com | 4,706 |
| 12 | slideplayer.com | 4,526 |
| 13 | en.wikisource.org | 4,298 |
| 14 | oxforddictionaries.com | 4,052 |
| 15 | simple.wikipedia.org | 3,418 |
| 16 | theguardian.com | 3,307 |
| 17 | factmonster.com | 3,214 |
| 18 | everything2.com | 3,191 |
| 19 | gardenguides.com | 3,174 |
| 20 | livescience.com | 2,996 |

## Duplicates (exact vs HyperLogLog)

| key | distinct (exact) | distinct (HLL) | duplicate rows |
|---|---|---|---|
| url | 3,611,480 | 3,406,374 | 49,520 |
| id | 3,661,000 | 3,659,727 | 0 |

## Query times (s)

schema 0.04 · sizes 78.447 · nulls 3.195 · int_score 0.111 · language_hist 0.13 · dumps 0.101 · hosts 0.541 · top20 0.005 · host_shares 0.026 · duplicates 0.806
