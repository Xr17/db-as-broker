# Benchmarks — db-queue-poc (local-capped)

_Généré le 2026-06-02T17:25:25.626509_

Machine : Mac OS X / 2 CPU / 2048 MB heap

## Bench 1 — Throughput by workers

Préchargement : 100000 jobs PENDING. Traitement simulé : 100ms. Run borné à 30s par palier. Warm-up 5s puis 3 runs / palier, **médiane**.

| Workers | Throughput (msg/s) | Latence p50 (ms) | Latence p99 (ms) | Jobs traités |
|--------:|-------------------:|-----------------:|-----------------:|-------------:|
| 1 | 8,7 | 115 | 122 | 262 |
| 5 | 43,5 | 115 | 125 | 1305 |
| 10 | 86,7 | 115 | 124 | 2610 |
| 25 | 212,6 | 118 | 129 | 6400 |
| 50 | 443,5 | 111 | 132 | 13350 |
| 100 | 916,3 | 106 | 138 | 27597 |

```mermaid
xychart-beta
    title "Bench 1 — Throughput (msg/s) par nombre de workers"
    x-axis "Workers" [1, 5, 10, 25, 50, 100]
    y-axis "msg/s" 0 --> 1007
    line [9, 43, 87, 213, 444, 916]
```
<sub>🟦 </sub>

```mermaid
xychart-beta
    title "Bench 1 — Latences p50 / p99 (ms)"
    x-axis "Workers" [1, 5, 10, 25, 50, 100]
    y-axis "ms" 0 --> 151
    line [115, 115, 115, 118, 111, 106]
    line [122, 125, 124, 129, 132, 138]
```
<sub>🟦 p50 · 🟧 p99</sub>


## Bench 2 — Contention knee

Ramp progressif. Traitement 50ms. 50000 jobs préchargés à chaque palier. Warm-up 5s puis 3 runs / palier, **médiane**.

| Workers | Throughput (msg/s) | p50 (ms) | p95 (ms) | p99 (ms) |
|--------:|-------------------:|---------:|---------:|---------:|
| 10 | 155,8 | 64 | 69 | 71 |
| 25 | 416,8 | 59 | 66 | 69 |
| 50 | 865,4 | 55 | 66 | 75 |
| 75 | 1330,6 | 54 | 65 | 79 |
| 100 | 1818,6 | 53 | 61 | 72 |
| 150 | 1935,0 | 55 | 188 | 300 |
| 200 | 1406,9 | 105 | 309 | 588 |
| 300 | 1204,5 | 205 | 505 | 717 |

**Knee détecté : 150 workers** (p99 > 2× palier précédent).

```mermaid
xychart-beta
    title "Bench 2 — Throughput (msg/s)"
    x-axis "Workers" [10, 25, 50, 75, 100, 150, 200, 300]
    y-axis "msg/s" 0 --> 2128
    line [156, 417, 865, 1331, 1819, 1935, 1407, 1204]
```
<sub>🟦 </sub>

```mermaid
xychart-beta
    title "Bench 2 — Latences p50 vs p99 (ms) — repère le knee"
    x-axis "Workers" [10, 25, 50, 75, 100, 150, 200, 300]
    y-axis "ms" 0 --> 788
    line [64, 59, 55, 54, 53, 55, 105, 205]
    line [71, 69, 75, 79, 72, 300, 588, 717]
```
<sub>🟦 p50 · 🟧 p99</sub>


## Bench 3 — Dual-write cost

10000 insertions / mode, 10 threads concurrents.

| Mode | Latence moyenne (µs) | Throughput (msg/s) |
|------|---------------------:|-------------------:|
| Simple insert | 126 | 7904,8 |
| Dual-write hors txn | 251 | 3972,1 |
| Dual-write en txn | 198 | 5030,1 |


## Bench 6 — Contention metrics (writeConflicts WT + empty races)

50000 jobs préchargés par palier, sleep nul entre `lockNext` et `markDone`. Durée = 5s par palier. Warm-up 5s puis 3 runs, **médiane**.

| Workers | Throughput (msg/s) | Empty returns (app) | WT writeConflicts Δ | Conflicts/op |
|--------:|-------------------:|--------------------:|--------------------:|-------------:|
| 1 | 596 | 0 | 0 | 0,00 |
| 10 | 2728 | 0 | 47 836 | 3,50 |
| 25 | 3290 | 0 | 110 423 | 7,03 |
| 50 | 2205 | 0 | 113 232 | 10,21 |
| 100 | 1955 | 0 | 134 423 | 13,50 |
| 200 | 1889 | 0 | 136 210 | 13,61 |

**Lecture :**
- _Empty returns_ : pour 1 lock réussi, combien de `findOneAndUpdate` ont vu la queue temporairement « vide » (race perdue côté app). Reste à 0 tant qu'il y a vraiment des PENDING et 1 seul worker.
- _Conflicts/op_ : retries WiredTiger par lock réussi. Mesure directe du serrage de la queue write-intent sur le top-doc.

```mermaid
xychart-beta
    title "Bench 6 — Throughput (msg/s), sleep nul"
    x-axis "Workers" [1, 10, 25, 50, 100, 200]
    y-axis "msg/s" 0 --> 3619
    line [596, 2728, 3290, 2205, 1955, 1889]
```
<sub>🟦 </sub>

```mermaid
xychart-beta
    title "Bench 6 — Retries WiredTiger par op réussie"
    x-axis "Workers" [1, 10, 25, 50, 100, 200]
    y-axis "conflicts/op" 0 --> 14
    line [0, 4, 7, 10, 14, 14]
```
<sub>🟦 </sub>


## Bench 8 — Job duration sweep (workers × duration matrix)

Croise N workers × durée job. 50000 jobs préchargés par cellule, 5s de mesure.
L'_efficacité_ = throughput réel / throughput théorique (workers ÷ durée). 100% = la queue Mongo n'ajoute rien, le job métier est le seul facteur limitant.

### Débit (msg/s)

| Job duration | 10w | 25w | 50w | 100w |
|---|---:|---:|---:|---:|
| 1 ms | 2048 | 2158 | 1218 | 537 |
| 10 ms | 700 | 1788 | 1332 | 414 |
| 25 ms | 301 | 817 | 1706 | 312 |
| 50 ms | 156 | 426 | 874 | 330 |
| 100 ms | 87 | 212 | 452 | 871 |
| 250 ms | 37 | 92 | 183 | 370 |

⚠️ = queue épuisée pendant le run, mesure tronquée (le réel peut être plus haut).

### Efficacité (% du théorique)

| Job duration | 10w | 25w | 50w | 100w |
|---|---:|---:|---:|---:|
| 1 ms | 20% | 9% | 2% | 1% |
| 10 ms | 70% | 72% | 27% | 4% |
| 25 ms | 75% | 82% | 85% | 8% |
| 50 ms | 78% | 85% | 87% | 17% |
| 100 ms | 87% | 85% | 90% | 87% |
| 250 ms | 94% | 92% | 91% | 92% |

### Throughput par durée de job

```mermaid
xychart-beta
    title "Bench 8 — Throughput vs durée du job"
    x-axis "Job duration (ms)" [1, 10, 25, 50, 100, 250]
    y-axis "msg/s" 0 --> 2374
    line [2048, 700, 301, 156, 87, 37]
    line [2158, 1788, 817, 426, 212, 92]
    line [1218, 1332, 1706, 874, 452, 183]
    line [537, 414, 312, 330, 871, 370]
```
<sub>🟦 10 workers · 🟧 25 workers · ▫ 50 workers · ▫ 100 workers</sub>

### Efficacité par durée de job

```mermaid
xychart-beta
    title "Bench 8 — Efficacité (%) vs durée du job"
    x-axis "Job duration (ms)" [1, 10, 25, 50, 100, 250]
    y-axis "%" 0 --> 110
    line [20, 70, 75, 78, 87, 94]
    line [9, 72, 82, 85, 85, 92]
    line [2, 27, 85, 87, 90, 91]
    line [1, 4, 8, 17, 87, 92]
```
<sub>🟦 10 workers · 🟧 25 workers · ▫ 50 workers · ▫ 100 workers</sub>

**Lecture :**
- À forte durée de job (≥100 ms), l'efficacité tend vers 100% : le coût Mongo devient négligeable. C'est *le* sweet spot du pattern.
- À très courte durée (≤10 ms), l'efficacité plonge : le travail métier est trop court pour amortir l'overhead du polling. Au-delà d'un certain seuil, ajouter des workers ne sert plus à rien.
- Le seuil de rentabilité (50% d'efficacité) marque la durée en dessous de laquelle on devrait envisager un autre pattern (in-memory queue, partitioning, etc.).


## Bench 9 — Polling modes (SORTED / BATCH / RESERVED / BUCKETED)

50000 jobs préchargés par cellule. Durée = 5s, sleep nul. Warm-up 5s puis 3 runs / cellule, **médiane**.

Modes comparés (cf. javadoc {@link PollingModesBench}) :
- **SORTED** : baseline, `findOneAndUpdate` trié unitaire.
- **BATCH(10)** : `lockNextBatch` (3 RTT) + `markDoneBatch` (1 RTT) pour 10 jobs.
- **RESERVED(10)** : `reserveBatch` (1 updateMany) puis 10 `claimReservedNext` sans contention.
- **BUCKETED(16)** : champ `bucket = rand(0..15)` à l'enqueue, polling restreint à un bucket aléatoire.

### Throughput (msg/s)

| Workers | SORTED | BATCH(10) | RESERVED(10) | BUCKETED(16) | Meilleur Δ vs SORTED |
|--------:|-------:|--------:|----------:|----------:|---------------------:|
| 10 | 2662 | 5722 | 4680 | 3152 | +114,9% (BATCH) |
| 50 | 2587 | 4077 | 4410 | 5981 | +131,1% (BUCKETED) |
| 100 | 1879 | 2659 | 2806 | 6122 | +225,9% (BUCKETED) |
| 200 | 1872 | 2564 | 2421 | 6135 | +227,7% (BUCKETED) |

```mermaid
xychart-beta
    title "Bench 9 — Throughput (msg/s) par mode"
    x-axis "Workers" [10, 50, 100, 200]
    y-axis "msg/s" 0 --> 6748
    line [2662, 2587, 1879, 1872]
    line [5722, 4077, 2659, 2564]
    line [4680, 4410, 2806, 2421]
    line [3152, 5981, 6122, 6135]
```
<sub>🟦 SORTED · 🟧 BATCH(10) · ▫ RESERVED(10) · ▫ BUCKETED(16)</sub>

### Retries WiredTiger / op réussie

| Workers | SORTED | BATCH(10) | RESERVED(10) | BUCKETED(16) |
|--------:|-------:|--------:|----------:|----------:|
| 10 | 3,42 | 2,57 | 0,44 | 0,13 |
| 50 | 9,79 | 3,52 | 2,76 | 0,38 |
| 100 | 13,04 | 3,73 | 3,13 | 0,44 |
| 200 | 13,05 | 1,24 | 1,05 | 0,41 |

```mermaid
xychart-beta
    title "Bench 9 — Retries WiredTiger / op par mode"
    x-axis "Workers" [10, 50, 100, 200]
    y-axis "conflicts/op" 0 --> 14
    line [3, 10, 13, 13]
    line [3, 4, 4, 1]
    line [0, 3, 3, 1]
    line [0, 0, 0, 0]
```
<sub>🟦 SORTED · 🟧 BATCH(10) · ▫ RESERVED(10) · ▫ BUCKETED(16)</sub>

**Lecture :**
- _BATCH vs SORTED_ : un gain franc signifie que le RTT était le goulot d'étranglement. Sur Atlas cross-AZ, on s'attend à un gros ×N. En local (RTT ~1ms), le gain est marginal.
- _RESERVED vs BATCH_ : même opération Mongo upfront, mais N markDone individuels au lieu d'un. RESERVED doit être proche de BATCH sur l'amortissement RTT côté lock, légèrement en dessous sur le côté completion.
- _BUCKETED vs SORTED_ : divise les writeConflicts WT par ~K théorique. Si la courbe conflicts/op s'écroule sans gain de throughput, c'est que le réseau est devenu le goulot (pas la contention WT). Si throughput suit, on a gagné sur les deux fronts.


## Bench 10 — Bucket sweep (K ∈ {4, 16, 32, 64, 128})

50000 jobs préchargés par cellule. Durée = 5s, sleep nul. Warm-up 5s puis 3 runs / cellule, **médiane**.

Sweep du nombre de buckets pour identifier le point d'inflexion du gain. SORTED inclus en baseline (équivalent à K=1).

### Throughput (msg/s)

| Workers | SORTED | K=4 | K=16 | K=32 | K=64 | K=128 | Meilleur K | Δ% vs SORTED |
|--------:|-------:|----:|-----:|-----:|-----:|------:|:----------:|-------------:|
| 10 | 2632 | 3029 | 3188 | 3240 | 3190 | 3198 | K=32 | +23,1% |
| 50 | 2364 | 5485 | 6540 | 6354 | 6605 | 6779 | K=128 | +186,7% |
| 100 | 1770 | 5132 | 6223 | 6563 | 6592 | 6653 | K=128 | +275,8% |
| 200 | 1876 | 5117 | 6012 | 6466 | 6517 | 6706 | K=128 | +257,6% |

```mermaid
xychart-beta
    title "Bench 10 — Throughput (msg/s) par K"
    x-axis "Workers" [10, 50, 100, 200]
    y-axis "msg/s" 0 --> 7456
    line [2632, 2364, 1770, 1876]
    line [3029, 5485, 5132, 5117]
    line [3188, 6540, 6223, 6012]
    line [3240, 6354, 6563, 6466]
    line [3190, 6605, 6592, 6517]
    line [3198, 6779, 6653, 6706]
```
<sub>🟦 SORTED · 🟧 K=4 · ▫ K=16 · ▫ K=32 · ▫ K=64 · ▫ K=128</sub>

### Retries WiredTiger / op réussie

| Workers | SORTED | K=4 | K=16 | K=32 | K=64 | K=128 |
|--------:|-------:|----:|-----:|-----:|-----:|------:|
| 10 | 3,59 | 0,60 | 0,13 | 0,06 | 0,03 | 0,01 |
| 50 | 10,26 | 1,61 | 0,32 | 0,15 | 0,07 | 0,03 |
| 100 | 14,32 | 2,08 | 0,41 | 0,19 | 0,09 | 0,05 |
| 200 | 13,72 | 1,98 | 0,43 | 0,19 | 0,09 | 0,04 |

```mermaid
xychart-beta
    title "Bench 10 — Retries WiredTiger / op par K"
    x-axis "Workers" [10, 50, 100, 200]
    y-axis "conflicts/op" 0 --> 15
    line [4, 10, 14, 14]
    line [1, 2, 2, 2]
    line [0, 0, 0, 0]
    line [0, 0, 0, 0]
    line [0, 0, 0, 0]
    line [0, 0, 0, 0]
```
<sub>🟦 SORTED · 🟧 K=4 · ▫ K=16 · ▫ K=32 · ▫ K=64 · ▫ K=128</sub>

### Ratio BUCKETED(K) / SORTED (apples-to-apples du même run)

| Workers | K=4 | K=16 | K=32 | K=64 | K=128 |
|--------:|----:|-----:|-----:|-----:|------:|
| 10 | 1,15× | 1,21× | 1,23× | 1,21× | 1,21× |
| 50 | 2,32× | 2,77× | 2,69× | 2,79× | 2,87× |
| 100 | 2,90× | 3,51× | 3,71× | 3,72× | 3,76× |
| 200 | 2,73× | 3,21× | 3,45× | 3,47× | 3,58× |

### Lecture
- _Conflicts/op_ doit suivre le théorique en 1/K (avec workers distribués uniformément sur K buckets, la contention par top-doc baisse en 1/K).
- _Throughput_ scale jusqu'à un point d'inflexion : au-delà, la contention WT n'est plus le goulot et d'autres limites prennent le relais (CPU primary, replication w=majority, network).
- Le K optimal pratique = `nb_workers / 5 à 10`. Au-delà, on paie un index plus gros pour zéro gain.


## Bench 11 — Bucketed efficiency (SORTED vs BUCKETED+fallback × workers × duration)

Reprend la matrice de Bench 8 (workers × job_duration) mais ajoute le mode **BUCKETED(K=32) avec fallback no-bucket** pour identifier où le bucketing récupère l'efficacité perdue.

50000 jobs préchargés / cellule. Mesure 5s. Warm-up 5s puis 3 runs / cellule, médiane.

L'_efficacité_ = throughput réel / throughput théorique (workers × 1000 / job_duration). 100 % = la queue Mongo n'ajoute rien.

**Fallback BUCKETED** : si 2 tirages consécutifs sur un bucket aléatoire renvoient vide, le worker fait un `lockNext` sans filtre bucket. Évite les empty returns en cascade quand la queue se vide.

### Efficacité SORTED (% du théorique)

| Job duration | 10w | 25w | 50w | 100w |
|---|---:|---:|---:|---:|
| 1 ms | 20% | 12% | 5% | 2% |
| 10 ms | 67% | 71% | 60% | 23% |
| 25 ms | 65% | 74% | 82% | 61% |
| 50 ms | 74% | 77% | 80% | 86% |
| 100 ms | 85% | 84% | 83% | 87% |
| 250 ms | 93% | 92% | 91% | 90% |

### Efficacité BUCKETED(32) avec fallback (% du théorique)

| Job duration | 10w | 25w | 50w | 100w |
|---|---:|---:|---:|---:|
| 1 ms | 24% | 20% | 13% | 6% |
| 10 ms | 60% | 59% | 58% | 54% |
| 25 ms | 63% | 65% | 66% | 65% |
| 50 ms | 75% | 73% | 72% | 75% |
| 100 ms | 85% | 83% | 82% | 80% |
| 250 ms | 93% | 93% | 92% | 90% |

### Ratio efficacité BUCKETED / SORTED

| Job duration | 10w | 25w | 50w | 100w |
|---|---:|---:|---:|---:|
| 1 ms | 1,19× | 1,73× | 2,65× | 3,34× |
| 10 ms | 0,89× | 0,84× | 0,96× | 2,37× |
| 25 ms | 0,97× | 0,88× | 0,80× | 1,06× |
| 50 ms | 1,00× | 0,96× | 0,90× | 0,87× |
| 100 ms | 1,00× | 0,99× | 0,98× | 0,92× |
| 250 ms | 1,00× | 1,01× | 1,01× | 1,01× |

### Throughput SORTED (msg/s)

| Job duration | 10w | 25w | 50w | 100w |
|---|---:|---:|---:|---:|
| 1 ms | 2039 | 2886 | 2509 | 1943 |
| 10 ms | 672 | 1772 | 3025 | 2301 |
| 25 ms | 260 | 740 | 1649 | 2446 |
| 50 ms | 149 | 383 | 805 | 1713 |
| 100 ms | 85 | 209 | 414 | 872 |
| 250 ms | 37 | 92 | 182 | 359 |

⚠️ = queue épuisée (mesure tronquée).

### Throughput BUCKETED(32) (msg/s)

| Job duration | 10w | 25w | 50w | 100w |
|---|---:|---:|---:|---:|
| 1 ms | 2423 | 5000 | 6635 | 6487 |
| 10 ms | 601 | 1484 | 2900 | 5447 |
| 25 ms | 251 | 651 | 1320 | 2595 |
| 50 ms | 149 | 367 | 725 | 1497 |
| 100 ms | 85 | 208 | 408 | 798 |
| 250 ms | 37 | 93 | 184 | 362 |

⚠️ = queue épuisée (mesure tronquée).

### Latence p99 SORTED (ms)

| Job duration | 10w | 25w | 50w | 100w |
|---|---:|---:|---:|---:|
| 1 ms | 10 | 68 | 170 | 305 |
| 10 ms | 19 | 20 | 58 | 234 |
| 25 ms | 47 | 41 | 41 | 142 |
| 50 ms | 76 | 74 | 75 | 80 |
| 100 ms | 125 | 129 | 134 | 136 |
| 250 ms | 278 | 284 | 287 | 303 |

### Latence p99 BUCKETED(32) (ms)

| Job duration | 10w | 25w | 50w | 100w |
|---|---:|---:|---:|---:|
| 1 ms | 7 | 9 | 34 | 57 |
| 10 ms | 21 | 21 | 23 | 27 |
| 25 ms | 50 | 49 | 44 | 49 |
| 50 ms | 79 | 77 | 89 | 77 |
| 100 ms | 125 | 129 | 133 | 138 |
| 250 ms | 274 | 277 | 281 | 290 |

### Ratio p99 BUCKETED / SORTED

_<1.0 = BUCKETED a une meilleure p99 (queue d'attente plus courte). >1.0 = BUCKETED dégrade._

| Job duration | 10w | 25w | 50w | 100w |
|---|---:|---:|---:|---:|
| 1 ms | 0,70× | 0,13× | 0,20× | 0,19× |
| 10 ms | 1,11× | 1,05× | 0,40× | 0,12× |
| 25 ms | 1,06× | 1,20× | 1,07× | 0,35× |
| 50 ms | 1,04× | 1,04× | 1,19× | 0,96× |
| 100 ms | 1,00× | 1,00× | 0,99× | 1,01× |
| 250 ms | 0,99× | 0,98× | 0,98× | 0,96× |

### Charts efficacité — SORTED

```mermaid
xychart-beta
    title "Bench 11 — Efficacité SORTED (%) vs durée du job"
    x-axis "Job duration (ms)" [1, 10, 25, 50, 100, 250]
    y-axis "%" 0 --> 121
    line [20, 67, 65, 74, 85, 93]
    line [12, 71, 74, 77, 84, 92]
    line [5, 60, 82, 80, 83, 91]
    line [2, 23, 61, 86, 87, 90]
```
<sub>🟦 10 workers · 🟧 25 workers · ▫ 50 workers · ▫ 100 workers</sub>

### Charts efficacité — BUCKETED(32) avec fallback

```mermaid
xychart-beta
    title "Bench 11 — Efficacité BUCKETED (%) vs durée du job"
    x-axis "Job duration (ms)" [1, 10, 25, 50, 100, 250]
    y-axis "%" 0 --> 121
    line [24, 60, 63, 75, 85, 93]
    line [20, 59, 65, 73, 83, 93]
    line [13, 58, 66, 72, 82, 92]
    line [6, 54, 65, 75, 80, 90]
```
<sub>🟦 10 workers · 🟧 25 workers · ▫ 50 workers · ▫ 100 workers</sub>

**Lecture :**
- Aux **fortes durées de job (≥100 ms)**, SORTED et BUCKETED devraient tous deux converger vers 100 % : la contention est dérisoire quand le job dure 100× le polling Mongo. Le bucketing ne change rien.
- À **courte durée (≤10 ms)**, SORTED s'écroule (cf Bench 8) ; le bucketing **devrait** récupérer une partie de l'efficacité parce que la contention WT est divisée par K.
- Si le ratio BUCKETED/SORTED dépasse 1.0× partout, le bucketing est un gain systémique. S'il converge vers 1.0× aux hautes durées, c'est la signature attendue (bucketing inutile quand l'overhead Mongo n'est pas le goulot).
- Pour les cellules où SORTED était <50 % d'efficacité (zone rouge de Bench 8), le ratio indique combien de débit prod on récupère.


