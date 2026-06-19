# Benchmarks — db-queue-poc (atlas-m30-bucketed-efficiency)

_Généré le 2026-05-27T10:00:06.199590_

Machine : Mac OS X / 14 CPU / 12288 MB heap

## Bench 11 — Bucketed efficiency (SORTED vs BUCKETED+fallback × workers × duration)

Reprend la matrice de Bench 8 (workers × job_duration) mais ajoute le mode **BUCKETED(K=32) avec fallback no-bucket** pour identifier où le bucketing récupère l'efficacité perdue.

50000 jobs préchargés / cellule. Mesure 5s. Warm-up 5s puis 3 runs / cellule, médiane.

L'_efficacité_ = throughput réel / throughput théorique (workers × 1000 / job_duration). 100 % = la queue Mongo n'ajoute rien.

**Fallback BUCKETED** : si 2 tirages consécutifs sur un bucket aléatoire renvoient vide, le worker fait un `lockNext` sans filtre bucket. Évite les empty returns en cascade quand la queue se vide.

### Efficacité SORTED (% du théorique)

| Job duration | 10w | 25w | 50w | 100w |
|---|---:|---:|---:|---:|
| 1 ms | 3% | 2% | 2% | 1% |
| 10 ms | 22% | 20% | 14% | 5% |
| 25 ms | 41% | 40% | 33% | 17% |
| 50 ms | 56% | 56% | 51% | 34% |
| 100 ms | 72% | 70% | 69% | 62% |
| 250 ms | 87% | 85% | 83% | 81% |

### Efficacité BUCKETED(32) avec fallback (% du théorique)

| Job duration | 10w | 25w | 50w | 100w |
|---|---:|---:|---:|---:|
| 1 ms | 3% | 2% | 2% | 1% |
| 10 ms | 23% | 21% | 17% | 12% |
| 25 ms | 41% | 40% | 36% | 27% |
| 50 ms | 57% | 57% | 54% | 47% |
| 100 ms | 72% | 71% | 69% | 66% |
| 250 ms | 86% | 86% | 83% | 81% |

### Ratio efficacité BUCKETED / SORTED

| Job duration | 10w | 25w | 50w | 100w |
|---|---:|---:|---:|---:|
| 1 ms | 1,01× | 1,13× | 1,21× | 1,65× |
| 10 ms | 1,02× | 1,09× | 1,23× | 2,18× |
| 25 ms | 1,00× | 1,01× | 1,08× | 1,64× |
| 50 ms | 1,02× | 1,01× | 1,05× | 1,40× |
| 100 ms | 1,00× | 1,01× | 1,00× | 1,05× |
| 250 ms | 0,99× | 1,01× | 0,99× | 1,01× |

### Throughput SORTED (msg/s)

| Job duration | 10w | 25w | 50w | 100w |
|---|---:|---:|---:|---:|
| 1 ms | 291 | 540 | 776 | 784 |
| 10 ms | 224 | 489 | 706 | 534 |
| 25 ms | 162 | 395 | 668 | 670 |
| 50 ms | 111 | 282 | 514 | 673 |
| 100 ms | 72 | 176 | 343 | 625 |
| 250 ms | 35 | 85 | 166 | 323 |

⚠️ = queue épuisée (mesure tronquée).

### Throughput BUCKETED(32) (msg/s)

| Job duration | 10w | 25w | 50w | 100w |
|---|---:|---:|---:|---:|
| 1 ms | 294 | 612 | 937 | 1295 |
| 10 ms | 230 | 532 | 868 | 1162 |
| 25 ms | 162 | 401 | 723 | 1100 |
| 50 ms | 114 | 286 | 539 | 946 |
| 100 ms | 72 | 176 | 344 | 655 |
| 250 ms | 34 | 86 | 165 | 325 |

⚠️ = queue épuisée (mesure tronquée).

### Latence p99 SORTED (ms)

| Job duration | 10w | 25w | 50w | 100w |
|---|---:|---:|---:|---:|
| 1 ms | 45 | 64 | 117 | 314 |
| 10 ms | 53 | 62 | 111 | 454 |
| 25 ms | 73 | 81 | 115 | 352 |
| 50 ms | 99 | 103 | 136 | 289 |
| 100 ms | 146 | 152 | 171 | 220 |
| 250 ms | 295 | 304 | 321 | 362 |

### Latence p99 BUCKETED(32) (ms)

| Job duration | 10w | 25w | 50w | 100w |
|---|---:|---:|---:|---:|
| 1 ms | 42 | 53 | 78 | 114 |
| 10 ms | 52 | 56 | 77 | 126 |
| 25 ms | 70 | 86 | 83 | 130 |
| 50 ms | 94 | 104 | 114 | 140 |
| 100 ms | 152 | 154 | 165 | 192 |
| 250 ms | 297 | 298 | 318 | 340 |

### Ratio p99 BUCKETED / SORTED

_<1.0 = BUCKETED a une meilleure p99 (queue d'attente plus courte). >1.0 = BUCKETED dégrade._

| Job duration | 10w | 25w | 50w | 100w |
|---|---:|---:|---:|---:|
| 1 ms | 0,93× | 0,83× | 0,67× | 0,36× |
| 10 ms | 0,98× | 0,90× | 0,69× | 0,28× |
| 25 ms | 0,96× | 1,06× | 0,72× | 0,37× |
| 50 ms | 0,95× | 1,01× | 0,84× | 0,48× |
| 100 ms | 1,04× | 1,01× | 0,96× | 0,87× |
| 250 ms | 1,01× | 0,98× | 0,99× | 0,94× |

### Charts efficacité — SORTED

```mermaid
xychart-beta
    title "Bench 11 — Efficacité SORTED (%) vs durée du job"
    x-axis "Job duration (ms)" [1, 10, 25, 50, 100, 250]
    y-axis "%" 0 --> 121
    line [3, 22, 41, 56, 72, 87]
    line [2, 20, 40, 56, 70, 85]
    line [2, 14, 33, 51, 69, 83]
    line [1, 5, 17, 34, 62, 81]
```
<sub>🟦 10 workers · 🟧 25 workers · ▫ 50 workers · ▫ 100 workers</sub>

### Charts efficacité — BUCKETED(32) avec fallback

```mermaid
xychart-beta
    title "Bench 11 — Efficacité BUCKETED (%) vs durée du job"
    x-axis "Job duration (ms)" [1, 10, 25, 50, 100, 250]
    y-axis "%" 0 --> 121
    line [3, 23, 41, 57, 72, 86]
    line [2, 21, 40, 57, 71, 86]
    line [2, 17, 36, 54, 69, 83]
    line [1, 12, 27, 47, 66, 81]
```
<sub>🟦 10 workers · 🟧 25 workers · ▫ 50 workers · ▫ 100 workers</sub>

**Lecture :**
- Aux **fortes durées de job (≥100 ms)**, SORTED et BUCKETED devraient tous deux converger vers 100 % : la contention est dérisoire quand le job dure 100× le polling Mongo. Le bucketing ne change rien.
- À **courte durée (≤10 ms)**, SORTED s'écroule (cf Bench 8) ; le bucketing **devrait** récupérer une partie de l'efficacité parce que la contention WT est divisée par K.
- Si le ratio BUCKETED/SORTED dépasse 1.0× partout, le bucketing est un gain systémique. S'il converge vers 1.0× aux hautes durées, c'est la signature attendue (bucketing inutile quand l'overhead Mongo n'est pas le goulot).
- Pour les cellules où SORTED était <50 % d'efficacité (zone rouge de Bench 8), le ratio indique combien de débit prod on récupère.


