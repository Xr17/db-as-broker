# Benchmarks — db-queue-poc (local-capped-scaling-100ms)

_Généré le 2026-06-02T22:34:13.263916_

Machine : Mac OS X / 2 CPU / 2048 MB heap

## Bench 1b — Throughput scaling (no-bucket vs bucketed K=32, up to 300w)

Préchargement : 50000 jobs PENDING (avec champ `bucket` pour le mode bucketed). Traitement simulé : 100 ms (sleep). Run = 12 s × 2 répétitions (médiane), warm-up 5 s par cellule.

**Théorique** = `workers × 10` msg/s (durée job 100 ms).

### Mode `NO_BUCKET`

| Workers | Throughput (msg/s) | Théorique | Efficacité | p50 (ms) | p99 (ms) |
|--------:|-------------------:|----------:|-----------:|---------:|---------:|
| 1 | 8,8 | 10 | 87,7% | 113 | 119 |
| 10 | 86,5 | 100 | 86,5% | 115 | 123 |
| 25 | 211,9 | 250 | 84,8% | 118 | 127 |
| 50 | 432,6 | 500 | 86,5% | 114 | 134 |
| 100 | 899,2 | 1000 | 89,9% | 107 | 146 |
| 150 | 1367,1 | 1500 | 91,1% | 107 | 140 |
| 200 | 1832,5 | 2000 | 91,6% | 105 | 152 |
| 250 | 2161,9 | 2500 | 86,5% | 105 | 258 |
| 300 | 1733,8 | 3000 | 57,8% | 151 | 539 |

### Mode `BUCKETED`

| Workers | Throughput (msg/s) | Théorique | Efficacité | p50 (ms) | p99 (ms) |
|--------:|-------------------:|----------:|-----------:|---------:|---------:|
| 1 | 8,7 | 10 | 87,0% | 114 | 126 |
| 10 | 86,1 | 100 | 86,1% | 116 | 123 |
| 25 | 212,5 | 250 | 85,0% | 118 | 125 |
| 50 | 416,2 | 500 | 83,2% | 120 | 131 |
| 100 | 836,3 | 1000 | 83,6% | 117 | 140 |
| 150 | 1337,9 | 1500 | 89,2% | 111 | 123 |
| 200 | 1760,2 | 2000 | 88,0% | 111 | 131 |
| 250 | 2215,5 | 2500 | 88,6% | 111 | 139 |
| 300 | 2660,8 | 3000 | 88,7% | 111 | 126 |



