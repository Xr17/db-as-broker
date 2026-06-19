# Benchmarks — db-queue-poc (atlas-m10)

_Généré le 2026-05-27T21:39:39.136590_

Machine : Mac OS X / 14 CPU / 12288 MB heap

## Bench 1 — Throughput by workers

Préchargement : 100000 jobs PENDING. Traitement simulé : 100ms. Run borné à 30s par palier. Warm-up 5s puis 3 runs / palier, **médiane**.

| Workers | Throughput (msg/s) | Latence p50 (ms) | Latence p99 (ms) | Jobs traités |
|--------:|-------------------:|-----------------:|-----------------:|-------------:|
| 1 | 7,0 | 142 | 167 | 210 |
| 5 | 34,9 | 142 | 152 | 1050 |
| 10 | 69,4 | 143 | 167 | 2090 |
| 25 | 159,5 | 144 | 510 | 4807 |
| 50 | 102,6 | 497 | 1015 | 3108 |
| 100 | 102,1 | 759 | 2761 | 3210 |

```mermaid
xychart-beta
    title "Bench 1 — Throughput (msg/s) par nombre de workers"
    x-axis "Workers" [1, 5, 10, 25, 50, 100]
    y-axis "msg/s" 0 --> 175
    line [7, 35, 69, 160, 103, 102]
```
<sub>🟦 </sub>

```mermaid
xychart-beta
    title "Bench 1 — Latences p50 / p99 (ms)"
    x-axis "Workers" [1, 5, 10, 25, 50, 100]
    y-axis "ms" 0 --> 3037
    line [142, 142, 143, 144, 497, 759]
    line [167, 152, 167, 510, 1015, 2761]
```
<sub>🟦 p50 · 🟧 p99</sub>


