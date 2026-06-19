# Benchmarks — db-queue-poc (local)

_Généré le 2026-06-05T18:55:43.263227_

Machine : Mac OS X / 14 CPU / 12288 MB heap

## Bench 24 — Queue interne (1 fetcher centralise Mongo, W workers consomment en mémoire)

100000 jobs préchargés par cellule. Durée = 5s. Warm-up 2s, 2 runs, **médiane**.

Modes :
- **SORTED** : baseline.
- **BUCKETED(32)** : spread contention sur K=32 top-docs.
- **IQ(1F,b=50)** : 1 fetcher fixe, batch=50.
- **IQ(AUTO,b=50)** : fetchers = max(1, W/50) — scale avec les workers.

### Throughput (msg/s)

| Workers | SORTED | BUCKETED(32) | IQ 1F | IQ AUTO (fetchers) |
|--------:|-------:|-------------:|------:|-------------------:|
| 10 | 2546 | 3101 | 5991 | 6093 (1F) |
| 50 | 3823 | 6937 | 9067 | 9027 (1F) |
| 100 | 2524 | 7508 | 8618 | 10361 (2F) |
| 200 | 2357 | 8001 | 8275 | 9549 (4F) |
| 500 | 2282 | 7291 | 7986 | 9465 (10F) |
| 1000 | 2242 | 7667 | 7575 | 9414 (20F) |

### Retries WiredTiger / op

| Workers | SORTED | BUCKETED(32) | IQ 1F | IQ AUTO |
|--------:|-------:|-------------:|------:|--------:|
| 10 | 4,42 | 0,10 | 0,00 | 0,00 |
| 50 | 10,33 | 0,20 | 0,00 | 0,00 |
| 100 | 14,90 | 0,28 | 0,00 | 0,75 |
| 200 | 15,57 | 0,26 | 0,00 | 1,71 |
| 500 | 15,13 | 0,28 | 0,00 | 1,98 |
| 1000 | 14,97 | 0,28 | 0,00 | 1,57 |


