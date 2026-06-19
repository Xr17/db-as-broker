# Benchmarks — db-queue-poc (local-duration-scaling)

_Généré le 2026-06-03T16:59:24.546066_

Machine : Mac OS X / 14 CPU / 12288 MB heap

## Bench 13 — Duration × Workers scaling (SORTED, sans bucket)

SORTED (sans bucket) · 200000 jobs préchargés · warm-up 5s + 3 runs 10s (médiane).

### Débit (msg/s)

| Durée / Workers | 50w | 100w | 500w |
|---|---:|---:|---:|
| 10 ms | 2591 | 1624 | 1515 |
| 50 ms | 863 | 1796 | 1629 |
| 100 ms | 436 | 910 | 1631 |
| 250 ms | 185 | 362 | 1887 |

### Efficacité (%% du théorique)

| Durée / Workers | 50w | 100w | 500w |
|---|---:|---:|---:|
| 10 ms | 52% | 16% | 3% |
| 50 ms | 86% | 90% | 16% |
| 100 ms | 87% | 91% | 33% |
| 250 ms | 92% | 91% | 94% |

⚠️ = queue épuisée pendant un run (chiffre sous-estimé).


