# Benchmarks — db-queue-poc (atlas-m30-high-load)

_Généré le 2026-06-03T22:02:47.387990_

Machine : Mac OS X / 14 CPU / 12288 MB heap

## Bench 22 — Atlas high-load BUCKETED K=32 (job 50ms, 100/200/500/1000w)

BUCKETED K=32 · job 50 ms · 300000 jobs préchargés / palier · warm-up 5s + 3 runs 10s (médiane).

Pensé pour Atlas M30 (export `DBQUEUE_TEST_MONGO_URI=...`). Réplique le mode BUCKETED de Bench 14 à haute charge pour mesurer le plafond cloud cross-AZ vs local (~8 500 msg/s à 1000w en localhost).

| Workers | Débit (msg/s) | Théorique (workers × 1000/50ms) | Efficacité |
|--------:|--------------:|-------------------------------:|-----------:|
| 100 | 622 | 2000 | 31% |
| 200 | 847 | 4000 | 21% |
| 500 | 848 | 10000 | 8% |
| 1000 | 852 | 20000 | 4% |

### Lecture
- **Local 1000w BUCKETED** : ~8 500 msg/s (Bench 14, mongod 6 CPUs)
- **Si Atlas ~ local** : le RTT cross-AZ ne domine pas, c'est le CPU mongod
- **Si Atlas <<  local** : le mur cloud est le w=majority × RTT inter-AZ
- **Efficacité qui s'effondre à 500/1000w** : signe que la queue Mongo n'arrive plus à suivre


