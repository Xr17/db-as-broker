# Benchmarks — db-queue-poc (local-modes)

_Généré le 2026-05-28T09:47:01.466405_

Machine : Mac OS X / 14 CPU / 12288 MB heap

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
| 10 | 2540 | 5669 | 4339 | 3173 | +123,2% (BATCH) |
| 50 | 3034 | 5102 | 4770 | 7078 | +133,3% (BUCKETED) |
| 100 | 3045 | 4166 | 3736 | 7983 | +162,1% (BUCKETED) |
| 200 | 3155 | 3539 | 2735 | 7753 | +145,7% (BUCKETED) |

```mermaid
xychart-beta
    title "Bench 9 — Throughput (msg/s) par mode"
    x-axis "Workers" [10, 50, 100, 200]
    y-axis "msg/s" 0 --> 8781
    line [2540, 3034, 3045, 3155]
    line [5669, 5102, 4166, 3539]
    line [4339, 4770, 3736, 2735]
    line [3173, 7078, 7983, 7753]
```
<sub>🟦 SORTED · 🟧 BATCH(10) · ▫ RESERVED(10) · ▫ BUCKETED(16)</sub>

### Retries WiredTiger / op réussie

| Workers | SORTED | BATCH(10) | RESERVED(10) | BUCKETED(16) |
|--------:|-------:|--------:|----------:|----------:|
| 10 | 4,39 | 3,03 | 0,47 | 0,17 |
| 50 | 12,07 | 3,78 | 3,30 | 0,48 |
| 100 | 16,32 | 2,79 | 2,66 | 0,59 |
| 200 | 15,73 | 0,72 | 0,72 | 0,57 |

```mermaid
xychart-beta
    title "Bench 9 — Retries WiredTiger / op par mode"
    x-axis "Workers" [10, 50, 100, 200]
    y-axis "conflicts/op" 0 --> 17
    line [4, 12, 16, 16]
    line [3, 4, 3, 1]
    line [0, 3, 3, 1]
    line [0, 0, 1, 1]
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
| 10 | 2368 | 3054 | 3134 | 3281 | 3229 | 2406 | K=32 | +38,5% |
| 50 | 2839 | 6661 | 7937 | 6970 | 7530 | 7345 | K=16 | +179,6% |
| 100 | 3187 | 6978 | 7705 | 8073 | 8693 | 8523 | K=64 | +172,8% |
| 200 | 2998 | 6590 | 9308 | 9530 | 9639 | 9501 | K=64 | +221,5% |

```mermaid
xychart-beta
    title "Bench 10 — Throughput (msg/s) par K"
    x-axis "Workers" [10, 50, 100, 200]
    y-axis "msg/s" 0 --> 10603
    line [2368, 2839, 3187, 2998]
    line [3054, 6661, 6978, 6590]
    line [3134, 7937, 7705, 9308]
    line [3281, 6970, 8073, 9530]
    line [3229, 7530, 8693, 9639]
    line [2406, 7345, 8523, 9501]
```
<sub>🟦 SORTED · 🟧 K=4 · ▫ K=16 · ▫ K=32 · ▫ K=64 · ▫ K=128</sub>

### Retries WiredTiger / op réussie

| Workers | SORTED | K=4 | K=16 | K=32 | K=64 | K=128 |
|--------:|-------:|----:|-----:|-----:|-----:|------:|
| 10 | 4,83 | 1,15 | 0,29 | 0,13 | 0,05 | 0,03 |
| 50 | 12,69 | 2,37 | 0,45 | 0,23 | 0,11 | 0,05 |
| 100 | 15,93 | 2,94 | 0,58 | 0,28 | 0,14 | 0,07 |
| 200 | 16,48 | 2,92 | 0,56 | 0,25 | 0,12 | 0,06 |

```mermaid
xychart-beta
    title "Bench 10 — Retries WiredTiger / op par K"
    x-axis "Workers" [10, 50, 100, 200]
    y-axis "conflicts/op" 0 --> 18
    line [5, 13, 16, 16]
    line [1, 2, 3, 3]
    line [0, 0, 1, 1]
    line [0, 0, 0, 0]
    line [0, 0, 0, 0]
    line [0, 0, 0, 0]
```
<sub>🟦 SORTED · 🟧 K=4 · ▫ K=16 · ▫ K=32 · ▫ K=64 · ▫ K=128</sub>

### Ratio BUCKETED(K) / SORTED (apples-to-apples du même run)

| Workers | K=4 | K=16 | K=32 | K=64 | K=128 |
|--------:|----:|-----:|-----:|-----:|------:|
| 10 | 1,29× | 1,32× | 1,39× | 1,36× | 1,02× |
| 50 | 2,35× | 2,80× | 2,46× | 2,65× | 2,59× |
| 100 | 2,19× | 2,42× | 2,53× | 2,73× | 2,67× |
| 200 | 2,20× | 3,10× | 3,18× | 3,21× | 3,17× |

### Lecture
- _Conflicts/op_ doit suivre le théorique en 1/K (avec workers distribués uniformément sur K buckets, la contention par top-doc baisse en 1/K).
- _Throughput_ scale jusqu'à un point d'inflexion : au-delà, la contention WT n'est plus le goulot et d'autres limites prennent le relais (CPU primary, replication w=majority, network).
- Le K optimal pratique = `nb_workers / 5 à 10`. Au-delà, on paie un index plus gros pour zéro gain.


