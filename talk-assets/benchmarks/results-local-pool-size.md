# Benchmarks — db-queue-poc (local-pool-size)

_Généré le 2026-06-03T18:37:53.774270_

Machine : Mac OS X / 14 CPU / 12288 MB heap

## Bench 17 — MongoDB connection pool sweep

BUCKETED K=32 · 1000 workers · job 100 ms · 15s par mesure · warm-up 5s.

| maxPoolSize | Débit (msg/s) | Latence lockNext médian (ms) | Latence markDone médian (ms) | CPU système % |
|---:|---:|---:|---:|---:|
| 100 | 5989 | 17,34 | 25,37 | 58,0 |
| 200 | 4630 | 37,79 | 63,51 | 53,4 |
| 500 | 4690 | 66,60 | 61,49 | 50,4 |
| 1000 | 4751 | 61,75 | 58,36 | 50,8 |
| 2000 | 4399 | 70,01 | 67,62 | 51,1 |


