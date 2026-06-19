# Benchmarks — db-queue-poc (local-write-concern)

_Généré le 2026-06-03T18:44:53.634916_

Machine : Mac OS X / 14 CPU / 12288 MB heap

## Bench 18 — Write concern + journal sweep

BUCKETED K=32 · 1000 workers · job 100 ms · 15s par config · maxPoolSize=200.

| Write concern | Débit (msg/s) | Lat. lockNext médiane (ms) | Lat. markDone médiane (ms) |
|---|---:|---:|---:|
| w=majority, j=true (défaut) | 4791 | 40,16 | 64,86 |
| w=majority, j=false | 925 | 424,06 | 436,47 |
| w=1, j=true | 4681 | 43,62 | 68,00 |
| w=1, j=false | 6267 | 11,27 | 13,50 |
| w=0 (unacknowledged) | 7828 | 10,80 | 0,05 |


