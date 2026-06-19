# Benchmarks — db-queue-poc (local-capped-contention-bucket)

_Généré le 2026-06-02T22:39:37.426279_

Machine : Mac OS X / 2 CPU / 2048 MB heap

## Bench 6b — Contention WT : sans bucket vs avec bucket

50000 jobs préchargés par cellule, sleep nul, 5s par run, warm-up 5s puis 2 runs (médiane). K=32.

### Mode `NO_BUCKET`

| Workers | Throughput (msg/s) | WT conflicts Δ | Conflicts/op | Empty returns |
|--------:|-------------------:|---------------:|-------------:|--------------:|
| 1 | 673 | 0 | 0,00 | 0 |
| 10 | 2754 | 48 354 | 3,51 | 0 |
| 25 | 3631 | 118 126 | 6,48 | 0 |
| 50 | 2610 | 129 940 | 9,92 | 0 |
| 100 | 2224 | 143 582 | 12,79 | 0 |
| 200 | 2072 | 141 834 | 13,40 | 0 |

### Mode `BUCKETED`

| Workers | Throughput (msg/s) | WT conflicts Δ | Conflicts/op | Empty returns |
|--------:|-------------------:|---------------:|-------------:|--------------:|
| 1 | 673 | 0 | 0,00 | 0 |
| 10 | 3282 | 1 062 | 0,06 | 0 |
| 25 | 6234 | 3 533 | 0,11 | 0 |
| 50 | 6888 | 5 091 | 0,15 | 0 |
| 100 | 6513 | 6 472 | 0,20 | 0 |
| 200 | 6387 | 6 399 | 0,20 | 0 |

**Lecture :** sans bucket, conflicts/op grimpe avec les workers. Avec bucket K=32, il devrait rester proche de 0 — la contention WT est éparpillée sur 32 top-docs indépendants.


