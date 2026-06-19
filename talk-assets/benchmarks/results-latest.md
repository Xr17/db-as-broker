# Benchmarks — db-queue-poc (latest)

_Généré le 2026-06-03T11:58:50.672272_

Machine : Mac OS X / 14 CPU / 12288 MB heap

## Bench 6b — Contention WT : sans bucket vs avec bucket

50000 jobs préchargés par cellule, sleep nul, 5s par run, warm-up 5s puis 3 runs (médiane). K=32.

### Mode `NO_BUCKET`

| Workers | Throughput (msg/s) | WT conflicts Δ | Conflicts/op | Empty returns |
|--------:|-------------------:|---------------:|-------------:|--------------:|
| 1 | 492 | 0 | 0,00 | 0 |
| 10 | 2568 | 48 446 | 3,74 | 0 |
| 25 | 3529 | 122 714 | 6,94 | 0 |
| 50 | 2653 | 129 705 | 9,51 | 0 |
| 100 | 2163 | 141 094 | 12,89 | 0 |
| 200 | 1955 | 135 240 | 13,56 | 0 |
| 300 | 2356 | 151 700 | 12,63 | 0 |
| 500 | 2519 | 160 598 | 12,64 | 0 |
| 750 | 2019 | 155 302 | 14,63 | 0 |
| 1000 | 2047 | 150 862 | 13,78 | 0 |
| 1500 | 2053 | 160 646 | 14,53 | 0 |

### Mode `BUCKETED`

| Workers | Throughput (msg/s) | WT conflicts Δ | Conflicts/op | Empty returns |
|--------:|-------------------:|---------------:|-------------:|--------------:|
| 1 | 525 | 0 | 0,00 | 0 |
| 10 | 3247 | 1 540 | 0,09 | 0 |
| 25 | 6279 | 4 268 | 0,14 | 0 |
| 50 | 6233 | 5 669 | 0,18 | 0 |
| 100 | 6003 | 7 121 | 0,22 | 0 |
| 200 | 6175 | 6 607 | 0,21 | 0 |
| 300 | 5532 | 6 546 | 0,24 | 0 |
| 500 | 6423 | 6 796 | 0,21 | 0 |
| 750 | 6389 | 7 032 | 0,22 | 0 |
| 1000 | 6022 | 6 338 | 0,21 | 0 |
| 1500 | 6008 | 6 790 | 0,22 | 0 |

**Lecture :** sans bucket, conflicts/op grimpe avec les workers. Avec bucket K=32, il devrait rester proche de 0 — la contention WT est éparpillée sur 32 top-docs indépendants.


