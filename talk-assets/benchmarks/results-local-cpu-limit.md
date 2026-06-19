# Benchmarks — db-queue-poc (local-cpu-limit)

_Généré le 2026-06-03T19:05:47.049184_

Machine : Mac OS X / 14 CPU / 12288 MB heap

## Bench 20 — CPU limit sweep mongod container

BUCKETED K=32 · 1000 workers · job 100 ms · 3 runs 15s (médiane) · container dbqueue-mongo.

| CPUs alloués | RAM allouée | Débit (msg/s) | mongod CPU % moyen | Saturation |
|---:|---:|---:|---:|---|
| 4 | 4096 MB | 6099 | 421% | 🔥 saturé (105%) |
| 6 | 6144 MB | 8529 | 496% | ⚠️ presque (83%) |
| 8 | 8192 MB | 8559 | 550% | ✅ marge (69%) |
| 10 | 10240 MB | 8659 | 624% | ✅ marge (62%) |
| 12 | 12288 MB | 8422 | 524% | ✅ marge (44%) |

### Scaling efficiency (msg/s par CPU)

| CPUs | Débit | msg/s par CPU | Δ vs CPUs précédents |
|---:|---:|---:|---:|
| 4 | 6099 | 1525 | — |
| 6 | 8529 | 1422 | +40% |
| 8 | 8559 | 1070 | +0% |
| 10 | 8659 | 866 | +1% |
| 12 | 8422 | 702 | -3% |


