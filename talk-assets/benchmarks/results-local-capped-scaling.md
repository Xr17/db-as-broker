# Benchmarks — db-queue-poc (local-capped-scaling)

_Généré le 2026-06-02T19:08:07.528961_

Machine : Mac OS X / 2 CPU / 2048 MB heap

## Bench 1b — Throughput scaling (no-bucket vs bucketed K=32, up to 300w)

Préchargement : 80000 jobs PENDING (avec champ `bucket` pour le mode bucketed). Traitement simulé : 50 ms (sleep). Run = 12 s × 2 répétitions (médiane), warm-up 5 s par cellule.

**Théorique** = `workers × 20` msg/s (durée job 50 ms).

### Mode `NO_BUCKET`

| Workers | Throughput (msg/s) | Théorique | Efficacité | p50 (ms) | p99 (ms) |
|--------:|-------------------:|----------:|-----------:|---------:|---------:|
| 1 | 15,9 | 20 | 79,6% | 62 | 69 |
| 10 | 157,5 | 200 | 78,7% | 63 | 70 |
| 25 | 409,4 | 500 | 81,9% | 60 | 72 |
| 50 | 843,8 | 1000 | 84,4% | 57 | 79 |
| 100 | 1760,5 | 2000 | 88,0% | 54 | 93 |
| 150 | 2079,0 | 3000 | 69,3% | 55 | 243 |
| 200 | 1841,8 | 4000 | 46,0% | 97 | 349 |
| 250 | 1659,2 | 5000 | 33,2% | 144 | 491 |
| 300 | 1531,9 | 6000 | 25,5% | 190 | 551 |

### Mode `BUCKETED`

| Workers | Throughput (msg/s) | Théorique | Efficacité | p50 (ms) | p99 (ms) |
|--------:|-------------------:|----------:|-----------:|---------:|---------:|
| 1 | 15,6 | 20 | 77,8% | 63 | 70 |
| 10 | 151,2 | 200 | 75,6% | 66 | 77 |
| 25 | 380,0 | 500 | 76,0% | 66 | 75 |
| 50 | 782,3 | 1000 | 78,2% | 63 | 78 |
| 100 | 1630,0 | 2000 | 81,5% | 60 | 72 |
| 150 | 2506,5 | 3000 | 83,6% | 59 | 68 |
| 200 | 3336,5 | 4000 | 83,4% | 59 | 70 |
| 250 | 4182,6 | 5000 | 83,7% | 58 | 76 |
| 300 | 5047,6 | 6000 | 84,1% | 57 | 95 |



