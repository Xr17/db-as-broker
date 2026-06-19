# Benchmarks — db-queue-poc (atlas)

_Généré le 2026-05-22T11:41:34.068313_

Machine : Mac OS X / 14 CPU / 12288 MB heap

## Bench 1 — Throughput by workers

Préchargement : 100000 jobs PENDING. Traitement simulé : 100ms. Run borné à 30s par palier.

| Workers | Throughput (msg/s) | Latence p50 (ms) | Latence p99 (ms) | Jobs traités |
|--------:|-------------------:|-----------------:|-----------------:|-------------:|
| 1 | 7,1 | 141 | 148 | 212 |
| 5 | 34,1 | 143 | 250 | 1023 |
| 10 | 51,2 | 153 | 582 | 1541 |
| 25 | 84,5 | 252 | 750 | 2536 |
| 50 | 51,2 | 521 | 3724 | 1622 |
| 100 | 36,2 | 1721 | 10725 | 1139 |

```mermaid
xychart-beta
    title "Bench 1 — Throughput (msg/s) par nombre de workers"
    x-axis "Workers" [1, 5, 10, 25, 50, 100]
    y-axis "msg/s" 0 --> 92
    line [7, 34, 51, 85, 51, 36]
```
<sub>🟦 </sub>

```mermaid
xychart-beta
    title "Bench 1 — Latences p50 / p99 (ms)"
    x-axis "Workers" [1, 5, 10, 25, 50, 100]
    y-axis "ms" 0 --> 11797
    line [141, 143, 153, 252, 521, 1721]
    line [148, 250, 582, 750, 3724, 10725]
```
<sub>🟦 p50 · 🟧 p99</sub>


## Bench 2 — Contention knee

Ramp progressif. Traitement 50ms. 50000 jobs préchargés à chaque palier.

| Workers | Throughput (msg/s) | p50 (ms) | p95 (ms) | p99 (ms) |
|--------:|-------------------:|---------:|---------:|---------:|
| 10 | 36,9 | 232 | 422 | 1993 |
| 25 | 33,1 | 282 | 3264 | 4253 |
| 50 | 27,1 | 1002 | 4957 | 6508 |
| 75 | 25,1 | 3028 | 7486 | 10257 |
| 100 | 14,1 | 5485 | 14988 | 20458 |
| 150 | 15,5 | 7188 | 18257 | 18964 |
| 200 | 34,0 | 5702 | 13742 | 15740 |
| 300 | 37,2 | 3963 | 17967 | 19997 |

**Knee détecté : 25 workers** (p99 > 2× palier précédent).

```mermaid
xychart-beta
    title "Bench 2 — Throughput (msg/s)"
    x-axis "Workers" [10, 25, 50, 75, 100, 150, 200, 300]
    y-axis "msg/s" 0 --> 40
    line [37, 33, 27, 25, 14, 15, 34, 37]
```
<sub>🟦 </sub>

```mermaid
xychart-beta
    title "Bench 2 — Latences p50 vs p99 (ms) — repère le knee"
    x-axis "Workers" [10, 25, 50, 75, 100, 150, 200, 300]
    y-axis "ms" 0 --> 22503
    line [232, 282, 1002, 3028, 5485, 7188, 5702, 3963]
    line [1993, 4253, 6508, 10257, 20458, 18964, 15740, 19997]
```
<sub>🟦 p50 · 🟧 p99</sub>


## Bench 3 — Dual-write cost

10000 insertions / mode, 10 threads concurrents.

| Mode | Latence moyenne (µs) | Throughput (msg/s) |
|------|---------------------:|-------------------:|
| Simple insert | 6551 | 152,6 |
| Dual-write hors txn | 11374 | 87,9 |
| Dual-write en txn | 12701 | 78,7 |


## Bench 4 — Unique index under contention

100 producteurs concurrents × 50 rounds. Tous tentent d'insérer le même `(type, productId)`.

| Métrique | Valeur |
|---|---|
| Succès attendus | 50 |
| Succès réels | 50 |
| Rejets duplicate (code 11000) | 4950 |
| Latence p50 d'un rejet | 185 ms |
| Latence p95 d'un rejet | 711 ms |
| Latence p99 d'un rejet | 3025 ms |


## Bench 5 — Large-table polling

Précharge 1000000 jobs DONE puis 10000 jobs PENDING. 25 workers, traitement 10ms.

Préchargement DONE : 402276 ms (2485 jobs/s)

| Métrique | Valeur |
|---|---|
| Jobs DONE en table | 1000000 |
| Nouveaux PENDING | 10000 |
| Workers | 25 |
| Durée totale | 185020 ms |
| Throughput | 54,0 msg/s |


## Bench 6 — Contention metrics (writeConflicts WT + empty races)

50000 jobs préchargés par palier, sleep nul entre `lockNext` et `markDone`. Durée = 5s par palier.

| Workers | Throughput (msg/s) | Empty returns (app) | Empty/op | WT writeConflicts Δ | Conflicts/op |
|--------:|-------------------:|--------------------:|---------:|--------------------:|-------------:|
| 1 | 2 | 0 | 0,00 | 0 | 0,00 |
| 10 | 88 | 0 | 0,00 | 487 | 1,09 |
| 25 | 48 | 0 | 0,00 | 625 | 2,48 |
| 50 | 109 | 0 | 0,00 | 1 815 | 3,06 |
| 100 | 106 | 0 | 0,00 | 1 767 | 2,94 |
| 200 | 240 | 0 | 0,00 | 4 094 | 3,14 |

**Lecture :**
- _Empty/op_ : pour 1 lock réussi, combien de `findOneAndUpdate` ont vu la queue temporairement « vide » (race perdue côté app). Reste à 0 tant qu'il y a vraiment des PENDING et 1 seul worker.
- _Conflicts/op_ : retries WiredTiger par lock réussi. Mesure directe du serrage de la queue write-intent sur le top-doc.

```mermaid
xychart-beta
    title "Bench 6 — Throughput (msg/s), sleep nul"
    x-axis "Workers" [1, 10, 25, 50, 100, 200]
    y-axis "msg/s" 0 --> 264
    line [2, 88, 48, 109, 106, 240]
```
<sub>🟦 </sub>

```mermaid
xychart-beta
    title "Bench 6 — Retries WiredTiger par op réussie"
    x-axis "Workers" [1, 10, 25, 50, 100, 200]
    y-axis "conflicts/op" 0 --> 3
    line [0, 1, 2, 3, 3, 3]
```
<sub>🟦 </sub>


## Bench 7 — Sort cost : sorted vs unsorted polling

50000 jobs préchargés par mode et par palier. Durée = 5s, sleep nul.

| Workers | Throughput sorted (msg/s) | Throughput unsorted | Δ% | Conflicts/op sorted | Conflicts/op unsorted |
|--------:|--------------------------:|--------------------:|---:|--------------------:|----------------------:|
| 1 | 25 | 22 | -11,8% | 0,00 | 0,00 |
| 10 | 226 | 211 | -6,7% | 2,03 | 1,85 |
| 25 | 347 | 340 | -2,2% | 4,28 | 2,74 |
| 50 | 384 | 483 | +25,6% | 6,34 | 4,03 |
| 100 | 324 | 60 | -81,4% | 10,16 | 3,47 |
| 200 | 51 | 123 | +141,3% | 9,62 | 9,81 |

### Throughput : sorted vs unsorted

```mermaid
xychart-beta
    title "Bench 7 — Throughput (msg/s) par mode"
    x-axis "Workers" [1, 10, 25, 50, 100, 200]
    y-axis "msg/s" 0 --> 530
    line [25, 226, 347, 384, 324, 51]
    line [22, 211, 340, 483, 60, 123]
```
<sub>🟦 SORTED (priority desc, runAt asc) · 🟧 UNSORTED (no sort)</sub>

### Retries WiredTiger par opération

```mermaid
xychart-beta
    title "Bench 7 — writeConflicts par op réussie"
    x-axis "Workers" [1, 10, 25, 50, 100, 200]
    y-axis "conflicts/op" 0 --> 11
    line [0, 2, 4, 6, 10, 10]
    line [0, 2, 3, 4, 3, 10]
```
<sub>🟦 SORTED · 🟧 UNSORTED</sub>

**Lecture :**
- Si les courbes se collent, c'est que la contention est dans le serrage du doc, pas dans le tri.
- Si UNSORTED scale au-delà du plateau SORTED, le tri est responsable d'une partie de la perte.


## Bench 8 — Job duration sweep (workers × duration matrix)

Croise N workers × durée job. 50000 jobs préchargés par cellule, 5s de mesure.
L'_efficacité_ = throughput réel / throughput théorique (workers ÷ durée). 100% = la queue Mongo n'ajoute rien, le job métier est le seul facteur limitant.

### Débit (msg/s)

| Job duration | 10w | 25w | 50w | 100w |
|---|---:|---:|---:|---:|
| 1 ms | 85 | 11 | 50 | 54 |
| 10 ms | 84 | 13 | 16 | 67 |
| 25 ms | 60 | 43 | 39 | 31 |
| 50 ms | 92 | 30 | 14 | 35 |
| 100 ms | 44 | 42 | 20 | 20 |
| 250 ms | 33 | 64 | 72 | 32 |

⚠️ = queue épuisée pendant le run, mesure tronquée (le réel peut être plus haut).

### Efficacité (% du théorique)

| Job duration | 10w | 25w | 50w | 100w |
|---|---:|---:|---:|---:|
| 1 ms | 1% | 0% | 0% | 0% |
| 10 ms | 8% | 1% | 0% | 1% |
| 25 ms | 15% | 4% | 2% | 1% |
| 50 ms | 46% | 6% | 1% | 2% |
| 100 ms | 44% | 17% | 4% | 2% |
| 250 ms | 82% | 64% | 36% | 8% |

### Throughput par durée de job

```mermaid
xychart-beta
    title "Bench 8 — Throughput vs durée du job"
    x-axis "Job duration (ms)" [1, 10, 25, 50, 100, 250]
    y-axis "msg/s" 0 --> 101
    line [85, 84, 60, 92, 44, 33]
    line [11, 13, 43, 30, 42, 64]
    line [50, 16, 39, 14, 20, 72]
    line [54, 67, 31, 35, 20, 32]
```
<sub>🟦 10 workers · 🟧 25 workers · ▫ 50 workers · ▫ 100 workers</sub>

### Efficacité par durée de job

```mermaid
xychart-beta
    title "Bench 8 — Efficacité (%) vs durée du job"
    x-axis "Job duration (ms)" [1, 10, 25, 50, 100, 250]
    y-axis "%" 0 --> 110
    line [1, 8, 15, 46, 44, 82]
    line [0, 1, 4, 6, 17, 64]
    line [0, 0, 2, 1, 4, 36]
    line [0, 1, 1, 2, 2, 8]
```
<sub>🟦 10 workers · 🟧 25 workers · ▫ 50 workers · ▫ 100 workers</sub>

**Lecture :**
- À forte durée de job (≥100 ms), l'efficacité tend vers 100% : le coût Mongo devient négligeable. C'est *le* sweet spot du pattern.
- À très courte durée (≤10 ms), l'efficacité plonge : le travail métier est trop court pour amortir l'overhead du polling. Au-delà d'un certain seuil, ajouter des workers ne sert plus à rien.
- Le seuil de rentabilité (50% d'efficacité) marque la durée en dessous de laquelle on devrait envisager un autre pattern (in-memory queue, partitioning, etc.).


