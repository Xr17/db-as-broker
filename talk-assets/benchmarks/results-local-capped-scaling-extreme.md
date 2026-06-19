# Benchmarks — db-queue-poc (local-capped-scaling-extreme)

_Généré le 2026-06-02T22:52:06.161104_

Machine : Mac OS X / 2 CPU / 2048 MB heap

## Bench 1b — Throughput scaling (no-bucket vs bucketed K=32, up to 300w)

Préchargement : 576000 jobs PENDING (avec champ `bucket` pour le mode bucketed). Traitement simulé : 50 ms (sleep). Run = 12 s × 2 répétitions (médiane), warm-up 5 s par cellule.

**Théorique** = `workers × 20` msg/s (durée job 50 ms).

### Mode `NO_BUCKET`

| Workers | Throughput (msg/s) | Théorique | Efficacité | p50 (ms) | p99 (ms) |
|--------:|-------------------:|----------:|-----------:|---------:|---------:|
| 500 | 1179,8 | 10000 | 11,8% | 304 | 1639 |
| 1000 | 1024,2 | 20000 | 5,1% | 656 | 4114 |
| 1500 | 1068,0 | 30000 | 3,6% | 974 | 5948 |
| 2000 | 952,3 | 40000 | 2,4% | 1361 | 8407 |

### Mode `BUCKETED`

| Workers | Throughput (msg/s) | Théorique | Efficacité | p50 (ms) | p99 (ms) |
|--------:|-------------------:|----------:|-----------:|---------:|---------:|
| 500 | 4940,8 | 10000 | 49,4% | 94 | 201 |
| 1000 | 4492,8 | 20000 | 22,5% | 206 | 430 |
| 1500 | 3949,9 | 30000 | 13,2% | 383 | 697 |
| 2000 | 3795,8 | 40000 | 9,5% | 502 | 981 |



