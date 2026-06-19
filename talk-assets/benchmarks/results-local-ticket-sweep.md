# Benchmarks — db-queue-poc (local-ticket-sweep)

_Généré le 2026-06-03T18:08:25.537791_

Machine : Mac OS X / 14 CPU / 12288 MB heap

## Bench 15 — WT ticket sweep (wiredTigerConcurrentWriteTransactions)

wiredTigerConcurrentWriteTransactions sweep · job 50 ms · K=32 · warm-up 5s + 3 runs 10s (médiane).

### Mode `SORTED` — Débit (msg/s)

| Tickets\Workers | 100w | 200w | 500w | 1000w |
|---|---:|---:|---:|---:|
| 64 | 1789 | 1622 | 1668 | 1462 |
| 128 *(défaut)* | 1811 | 2186 | 1763 | 1441 |
| 256 | 1783 | 1549 | 1685 | 1331 |
| 512 | 1814 | 1764 | 1530 | 1525 |

### Mode `BUCKETED` — Débit (msg/s)

| Tickets\Workers | 100w | 200w | 500w | 1000w |
|---|---:|---:|---:|---:|
| 64 | 1629 | 3327 | 5056 | 6468 |
| 128 *(défaut)* | 1661 | 3320 | 6495 | 6227 |
| 256 | 1629 | 3323 | 6447 | 6337 |
| 512 | 1644 | 3328 | 6361 | 6257 |



