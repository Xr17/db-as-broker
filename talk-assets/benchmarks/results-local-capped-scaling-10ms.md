# Benchmarks — db-queue-poc (local-capped-scaling-10ms)

_Généré le 2026-06-02T22:14:10.483695_

Machine : Mac OS X / 2 CPU / 2048 MB heap

## Bench 1b — Throughput scaling (no-bucket vs bucketed K=32, up to 300w)

Préchargement : 250000 jobs PENDING (avec champ `bucket` pour le mode bucketed). Traitement simulé : 10 ms (sleep). Run = 12 s × 2 répétitions (médiane), warm-up 5 s par cellule.

**Théorique** = `workers × 100` msg/s (durée job 10 ms).

### Mode `NO_BUCKET`

| Workers | Throughput (msg/s) | Théorique | Efficacité | p50 (ms) | p99 (ms) |
|--------:|-------------------:|----------:|-----------:|---------:|---------:|
| 1 | 50,3 | 100 | 50,3% | 19 | 26 |
| 10 | 682,6 | 1000 | 68,3% | 14 | 21 |
| 25 | 1845,3 | 2500 | 73,8% | 13 | 20 |
| 50 | 3101,3 | 5000 | 62,0% | 13 | 54 |
| 100 | 2376,6 | 10000 | 23,8% | 21 | 208 |
| 150 | 2368,5 | 15000 | 15,8% | 63 | 296 |
| 200 | 1893,2 | 20000 | 9,5% | 93 | 392 |
| 250 | 2028,3 | 25000 | 8,1% | 102 | 398 |
| 300 | 1759,5 | 30000 | 5,9% | 149 | 500 |

### Mode `BUCKETED`

| Workers | Throughput (msg/s) | Théorique | Efficacité | p50 (ms) | p99 (ms) |
|--------:|-------------------:|----------:|-----------:|---------:|---------:|
| 1 | 45,8 | 100 | 45,8% | 21 | 29 |
| 10 | 592,0 | 1000 | 59,2% | 16 | 22 |
| 25 | 1491,6 | 2500 | 59,7% | 16 | 21 |
| 50 | 2928,6 | 5000 | 58,6% | 16 | 21 |
| 100 | 5353,9 | 10000 | 53,5% | 17 | 42 |
| 150 | 6467,3 | 15000 | 43,1% | 18 | 67 |
| 200 | 6168,6 | 20000 | 30,8% | 21 | 81 |
| 250 | 6128,5 | 25000 | 24,5% | 28 | 88 |
| 300 | 5949,0 | 30000 | 19,8% | 45 | 103 |



