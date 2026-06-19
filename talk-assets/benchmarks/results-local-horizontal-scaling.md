# Benchmarks — db-queue-poc (local-horizontal-scaling)

_Généré le 2026-06-03T19:42:42.887546_

Machine : Mac OS X / 14 CPU / 12288 MB heap

## Bench 21 — Horizontal scaling 1 vs 2 mongods

BUCKETED K=32 · job 100 ms · 3 runs 15s (médiane) · 1000 workers répartis.

Mongo #1 : mongodb://127.0.0.1:27018/?replicaSet=rs0
Mongo #2 : mongodb://127.0.0.1:27019/?replicaSet=rs1

| Scénario | Débit M1 | Débit M2 | Débit total | Scaling vs 1 mongo |
|---|---:|---:|---:|---:|
| M1 only · 1000w | 7728 | 0 | **7728** | ×1,00 |
| M2 only · 1000w | 0 | 8116 | **8116** | ×1,05 |
| M1 + M2 · 500w + 500w | 4270 | 4259 | **8529** | ×1,10 |

### Lecture
- **M1 seul** : plafond physique d'un mongod single-node
- **M2 seul** : sanity check (devrait être ≈ M1)
- **M1 + M2** : si total ≈ 2 × M1, le scaling horizontal est confirmé


