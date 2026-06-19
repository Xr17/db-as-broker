# Benchmarks — db-queue-poc (local-capped-scaling-adaptive)

_Généré le 2026-06-03T08:01:41.399439_

Machine : Mac OS X / 2 CPU / 2048 MB heap

## Bench 1b — Throughput scaling (no-bucket vs bucketed K=32, up to 300w)

Préchargement : 576000 jobs PENDING (avec champ `bucket` pour les modes bucketed). Traitement simulé : 50 ms (sleep). Run = 12 s × 2 répétitions (médiane), warm-up 5 s par cellule.

**Théorique** = `workers × 20` msg/s (durée job 50 ms).
**Modes sélectionnés** : [ADAPTIVE_BUCKETED]
**ADAPTIVE_BUCKETED** : K = min(1024, max(32, workers/5)) — on aligne le nombre de buckets sur la concurrence.

### Mode `ADAPTIVE_BUCKETED`

| Workers | K | Throughput (msg/s) | Théorique | Efficacité | p50 (ms) | p99 (ms) |
|--------:|--:|-------------------:|----------:|-----------:|---------:|---------:|
| 1 | 32 | 15,6 | 20 | 78,0% | 64 | 71 |
| 10 | 32 | 156,2 | 200 | 78,1% | 63 | 75 |
| 25 | 32 | 385,1 | 500 | 77,0% | 64 | 75 |
| 50 | 32 | 777,0 | 1000 | 77,7% | 63 | 75 |
| 100 | 32 | 1631,0 | 2000 | 81,6% | 60 | 80 |
| 150 | 32 | 2485,7 | 3000 | 82,9% | 59 | 73 |
| 200 | 40 | 3294,1 | 4000 | 82,4% | 59 | 78 |
| 250 | 50 | 3925,4 | 5000 | 78,5% | 60 | 118 |
| 300 | 60 | 4566,0 | 6000 | 76,1% | 61 | 108 |
| 500 | 100 | 5377,4 | 10000 | 53,8% | 88 | 196 |
| 1000 | 200 | 4759,4 | 20000 | 23,8% | 200 | 399 |
| 1500 | 300 | 4434,4 | 30000 | 14,8% | 306 | 724 |
| 2000 | 400 | 3307,3 | 40000 | 8,3% | 585 | 1061 |



