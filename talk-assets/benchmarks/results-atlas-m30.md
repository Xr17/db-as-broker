# Benchmarks — db-queue-poc (atlas-m30)

_Généré le 2026-05-22T14:31:43.456215_

Machine cliente : Mac OS X / 14 CPU / 12288 MB heap
Cluster : MongoDB Atlas **M30** (GCP europe-west9, 3 nœuds répartis sur 3 AZ, `w=majority` par défaut)
Méthodo : warm-up **5s** jeté + **3 runs** mesurés par palier, métriques en **médiane**. Reset complet (`drop` + recréation des index) entre paliers. Pause de **10s** inter-paliers.

---

## Synthèse exécutive

Run sain — **0 failover**, courbes monotones, dispersion inter-runs faible. Les chiffres ci-dessous sont citables tels quels en slide.

### Comparaison cross-context

| Bench | Métrique clé | Local M-series | Atlas M10 (run précédent) | Atlas M30 (ce run) |
|---|---|---:|---:|---:|
| **1** | Throughput à 100 workers (job 100ms) | 895 msg/s (90% effic.) | 36 msg/s (cratère) | **570 msg/s (69% effic.)** |
| **2** | Knee p99 | ~100 workers | « 25 » (bruit) | **200 workers** |
| **2** | Throughput plateau | 1486 msg/s | 37 msg/s | **668 msg/s** |
| **6** | Throughput à 100w (sleep 0) | 5961 msg/s | 106 msg/s | **1001 msg/s** |
| **6** | Conflicts/op à 100w | 10 retries | 3 retries | **5.6 retries** |
| **7** | Δ throughput SORTED → UNSORTED à 100w | **+541% (×6)** | -81% (instable) | **-1.8% (~0)** |
| **7** | Δ conflicts/op SORTED → UNSORTED | ÷5 | non concluant | **÷2** (7.5 → 4.2 à 200w) |
| **9** | Throughput BUCKETED(16) vs SORTED à 200w | non rebenché | non rebenché | **1202 vs 798 msg/s (+51%)** ¹ |
| **9** | Conflicts/op BUCKETED(16) vs SORTED à 200w | non rebenché | non rebenché | **1.33 vs 6.44 (÷5)** |
| **9** | Throughput RESERVED(10) vs SORTED à 200w (avec idx_reserved) | 3371 vs 2946 msg/s (+14%) | n/a | **367 vs 798 (-54%)** — RTT domine |
| **10** | Sweep K — gain max BUCKETED vs SORTED à 200w | non rebenché | non rebenché | **K=128 : ×2.61** (1563 vs 599 msg/s) |
| **10** | Sweep K — gain à K=32 (sweet spot) vs SORTED | non rebenché | non rebenché | **×2.49** (95 % du max) |
| **10** | Sweep K — conflicts/op à K=128 à 200w | non rebenché | non rebenché | **0.22** (÷27 vs SORTED) |
| **11** | Throughput BUCKETED vs SORTED à 100w × 10ms | ×1.96 | non rebenché | **×2.18** (1162 vs 534 msg/s) |
| **11** | Throughput BUCKETED vs SORTED à 100w × 1ms | ×2.39 | non rebenché | **×1.65** (1295 vs 784 msg/s) |
| **11** 🥇 | **p99 BUCKETED vs SORTED à 100w × 10ms** | non mesuré | non rebenché | **÷3.6** (126 ms vs 454 ms) |
| **11** 🥇 | **p99 BUCKETED vs SORTED à 100w × 25ms** | non mesuré | non rebenché | **÷2.7** (130 ms vs 352 ms) |
| **11** | Seuil workers minimum pour activer BUCKETED | n/a | non rebenché | **~25 workers** (en dessous : neutre) |

¹ Variance inter-runs Atlas ~20-30 % sur les valeurs absolues. Ratios stables. Citer les ratios en slides.

### Trois lectures clés

1. **Le pattern scale** sur un cluster prod Atlas. À 75-150 workers, on tient un plateau **631-668 msg/s** avec une p99 sous 700 ms. C'est le chiffre à mettre en slide d'intro.

2. **Le knee se décale** avec la latence réseau. Local : ~100 workers. Atlas M30 : ~200 workers. Logique — chaque worker reste bloqué plus longtemps sur le RTT, donc on peut en multiplier avant de saturer le `findOneAndUpdate`. **Règle de calibration prod : `workers ≈ throughput_cible × RTT_p50 / 1000`**.

3. **🔴 Le « ×6 sort-cost » NE SE REPRODUIT PAS sur Atlas.** En local le retrait du `sort` multipliait le débit par 6 à 100 workers ; sur M30 c'est ~0%. La contention WT existe encore (÷2 sur les retries), mais le réseau cross-AZ (~25ms RTT + ~10-20ms réplication w=majority) domine au point de masquer le gain de débit. → **Le « plot twist » du talk doit être reformulé** : passer du « ×6 throughput » à « ÷2 retries WiredTiger » (toujours vrai, plus défendable, moins spectaculaire).

4. **🥇 BUCKETED est le pattern qui scale au-delà du plateau SORTED.** À 200 workers, SORTED plafonne à ~800 msg/s tandis que BUCKETED(16) atteint **1202 msg/s (+51 %)** avec des conflicts/op divisés par 5. C'est *le nouveau money slide* du talk : « si l'ordre global n'est pas une contrainte business stricte, partitionner la queue en buckets aléatoires fait sauter le plateau ». Voir Bench 9 plus bas pour les nuances sur BATCH et RESERVED qui ne tiennent PAS leurs promesses (le top-N partagé tue BATCH, le 2-RTT par job tue RESERVED — même avec son index dédié `idx_reserved`).

5. **🎯 Le K optimal pour BUCKETED est ~32 (Bench 10).** Un sweep K ∈ {4, 16, 32, 64, 128} dans un seul run montre que **le gain throughput plafonne dès K=32** (×2.49 vs SORTED à 200w, soit 95 % du max). Au-delà, les conflicts/op continuent à baisser en 1/K (jusqu'à 0.22/op à K=128, soit ÷27) mais le débit ne suit plus — un autre goulot a pris le relais (CPU primary, replication oplog). **Règle empirique : `K ≈ min(32, nb_workers / 5)`**. Au-delà, on paie un index marginalement plus gros pour zéro gain throughput.

6. **🎯 Le bucketing récupère l'efficacité dans la zone basse (Bench 11).** À 100 workers, BUCKETED(32)+fallback récupère **+50 % d'efficacité jusqu'à 25 ms** de durée de job (zone où SORTED s'écroule à 1-17 %). Au-delà de 50 ms, le gain devient marginal. **Seuil d'activation** : ≥25 workers concurrents — en dessous, BUCKETED est neutre.

7. **🥇 BUCKETED divise la p99 par 2-4× à 100 workers (Bench 11 v2).** Le tracking latence révèle un **win-win** : à 100w × 10 ms, SORTED p99 = 454 ms (45× la durée du job), BUCKETED p99 = 126 ms (12× la durée). Ratio **÷3.6**. Même pattern à 1-50 ms : BUCKETED réduit la queue d'attente de 2-4× ET augmente le débit de 1.4-2.2×. **Ce n'est PAS un compromis** — on gagne sur les deux axes simultanément. Pour un cahier des charges SLA-driven, c'est l'argument définitif.

8. **🔴 Plancher cross-AZ pour le pattern.** Même avec BUCKETED, à 100w × 1 ms l'efficacité reste à 1 % parce que le RTT cross-AZ (~50 ms par cycle lock+done) noie tout job de durée inférieure. **Conclusion prod : sur Atlas multi-AZ, le pattern queue-on-DB demande des jobs ≥50 ms** pour être économiquement viable. Pour des jobs plus courts → repenser l'architecture (in-memory queue, batching applicatif, partitionnement plus agressif).

8. **⚠️ Variance inter-runs Atlas ~20-30 %.** Sur 3 runs propres consécutifs du Bench 9 (même cluster, même méthodo), SORTED 200w a varié de 798 à 1075 msg/s. Les **ratios** mode/SORTED sont stables à ±5 points. **Citer les ratios** en slides, pas les valeurs absolues.

### Pourquoi M30 ≠ M10

Le run M10 précédent était dominé par **2 primaires perdus** pendant le test (M10 saturée). Les courbes en V (Bench 2 : 37→14→37 msg/s) étaient du bruit pur. Sur M30 avec la méthodo robuste (warm-up + 3× médiane + reset entre paliers) :

- Bench 6 : monotone `32 → 310 → 610 → 865 → 1001 → 1078` msg/s (vs M10 `2 → 88 → 48 → 109 → 106 → 240`).
- Bench 2 : monotone jusqu'à 150 workers puis plateau, p99 progresse de manière lisible.
- Bench 7 : Δ% reste sous ±15% partout (vs M10 où on avait -81% à 100w puis +141% à 200w).

**Conclusion méthodo** : le M10 était **trop petit** pour ce type de charge, pas le pattern qui était cassé. Les chiffres M10 ne devraient pas apparaître en slide.

### Recommandations pour les slides

| Bench | Action | Pitch |
|---|---|---|
| 1 | ✅ garder | **570 msg/s à 100 workers, p99 < 270 ms** sur déploiement prod Atlas |
| 2 | ✅ garder | **Knee à 200 workers**, plateau 631-668 msg/s entre 75-150w |
| 6 | ✅ garder | **5.6 retries WT par lock réussi** à 100w — l'app voit 0 race, Mongo encaisse |
| 7 | ⚠️ reformuler | « Le sort double les retries WiredTiger » (sans claim de ×N sur le débit) |
| **9** | 🥇 **money slide #1** | « **BUCKETED(16) ≈ 1.5× throughput vs SORTED à 200w, ÷5 conflicts WT** » — le pattern qui fait sauter le plateau. Slide bonus : « BATCH partage le top-N entre tous les workers → contention déplacée et amplifiée. RESERVED accumule 2 RTT par job (claim + markDone séquentiels) → invisible sur réseau rapide, visible sur cross-AZ ». |
| **10** | 🥇 **money slide #2** | « **Le K optimal est ~32** — au-delà, throughput plafonne mais conflicts WT continuent à baisser. La courbe d'inflexion montre la transition du goulot contention → goulot cluster ». Slide bonus : « Pour aller au-delà de 1500 msg/s, scaler le cluster, pas le pattern ». |
| **11** | 🥇 **money slide #3** | « **À 100 workers, BUCKETED+fallback récupère +50 % d'efficacité jusqu'à 25 ms** — mais ne franchit pas le plancher imposé par le RTT cross-AZ. Sur Atlas, le pattern queue-on-DB demande des jobs ≥50 ms pour rester rentable. » Slide complémentaire : la heatmap ratio BUCKETED/SORTED — visuel parlant de « zone où le bucketing aide vs zone où il n'aide pas ». |
| 3, 4, 5, 8 | conserver les chiffres locaux | Ces benchs ne sont pas sensibles à l'environnement et ont des résultats nets en local |

---

## Bench 1 — Throughput by workers

Préchargement : 100000 jobs PENDING. Traitement simulé : 100ms. Run borné à 30s par palier. Warm-up 5s puis 3 runs / palier, **médiane**.

| Workers | Throughput (msg/s) | Latence p50 (ms) | Latence p99 (ms) | Jobs traités |
|--------:|-------------------:|-----------------:|-----------------:|-------------:|
| 1 | 7,1 | 140 | 153 | 215 |
| 5 | 35,4 | 140 | 148 | 1065 |
| 10 | 69,4 | 144 | 154 | 2090 |
| 25 | 172,7 | 144 | 164 | 5193 |
| 50 | 344,8 | 142 | 169 | 10388 |
| 100 | 569,8 | 173 | 263 | 17177 |

```mermaid
xychart-beta
    title "Bench 1 — Throughput (msg/s) par nombre de workers"
    x-axis "Workers" [1, 5, 10, 25, 50, 100]
    y-axis "msg/s" 0 --> 626
    line [7, 35, 69, 173, 345, 570]
```
<sub>🟦 </sub>

```mermaid
xychart-beta
    title "Bench 1 — Latences p50 / p99 (ms)"
    x-axis "Workers" [1, 5, 10, 25, 50, 100]
    y-axis "ms" 0 --> 289
    line [140, 140, 144, 144, 142, 173]
    line [153, 148, 154, 164, 169, 263]
```
<sub>🟦 p50 · 🟧 p99</sub>


## Bench 2 — Contention knee

Ramp progressif. Traitement 50ms. 50000 jobs préchargés à chaque palier. Warm-up 5s puis 3 runs / palier, **médiane**.

| Workers | Throughput (msg/s) | p50 (ms) | p95 (ms) | p99 (ms) |
|--------:|-------------------:|---------:|---------:|---------:|
| 10 | 109,4 | 90 | 97 | 119 |
| 25 | 280,8 | 87 | 97 | 107 |
| 50 | 486,6 | 100 | 122 | 146 |
| 75 | 631,5 | 115 | 153 | 204 |
| 100 | 633,1 | 140 | 247 | 384 |
| 150 | 668,3 | 194 | 425 | 650 |
| 200 | 628,5 | 258 | 681 | 1354 |
| 300 | 556,9 | 393 | 1415 | 2320 |

**Knee détecté : 200 workers** (p99 > 2× palier précédent).

```mermaid
xychart-beta
    title "Bench 2 — Throughput (msg/s)"
    x-axis "Workers" [10, 25, 50, 75, 100, 150, 200, 300]
    y-axis "msg/s" 0 --> 735
    line [109, 281, 487, 631, 633, 668, 629, 557]
```
<sub>🟦 </sub>

```mermaid
xychart-beta
    title "Bench 2 — Latences p50 vs p99 (ms) — repère le knee"
    x-axis "Workers" [10, 25, 50, 75, 100, 150, 200, 300]
    y-axis "ms" 0 --> 2552
    line [90, 87, 100, 115, 140, 194, 258, 393]
    line [119, 107, 146, 204, 384, 650, 1354, 2320]
```
<sub>🟦 p50 · 🟧 p99</sub>


## Bench 6 — Contention metrics (writeConflicts WT + empty races)

50000 jobs préchargés par palier, sleep nul entre `lockNext` et `markDone`. Durée = 5s par palier. Warm-up 5s puis 3 runs, **médiane**.

| Workers | Throughput (msg/s) | Empty returns (app) | WT writeConflicts Δ | Conflicts/op |
|--------:|-------------------:|--------------------:|--------------------:|-------------:|
| 1 | 32 | 0 | 0 | 0,00 |
| 10 | 310 | 0 | 1 600 | 1,03 |
| 25 | 610 | 0 | 7 481 | 2,44 |
| 50 | 865 | 0 | 17 960 | 4,12 |
| 100 | 1001 | 0 | 28 303 | 5,57 |
| 200 | 1078 | 0 | 32 700 | 5,96 |

**Lecture :**
- _Empty returns_ : pour 1 lock réussi, combien de `findOneAndUpdate` ont vu la queue temporairement « vide » (race perdue côté app). Reste à 0 tant qu'il y a vraiment des PENDING et 1 seul worker.
- _Conflicts/op_ : retries WiredTiger par lock réussi. Mesure directe du serrage de la queue write-intent sur le top-doc.

```mermaid
xychart-beta
    title "Bench 6 — Throughput (msg/s), sleep nul"
    x-axis "Workers" [1, 10, 25, 50, 100, 200]
    y-axis "msg/s" 0 --> 1185
    line [32, 310, 610, 865, 1001, 1078]
```
<sub>🟦 </sub>

```mermaid
xychart-beta
    title "Bench 6 — Retries WiredTiger par op réussie"
    x-axis "Workers" [1, 10, 25, 50, 100, 200]
    y-axis "conflicts/op" 0 --> 6
    line [0, 1, 2, 4, 6, 6]
```
<sub>🟦 </sub>


## Bench 7 — Sort cost : sorted vs unsorted polling

50000 jobs préchargés par mode et par palier. Durée = 5s, sleep nul. Warm-up 5s puis 3 runs / palier × mode, **médiane**.

| Workers | Throughput sorted (msg/s) | Throughput unsorted | Δ% | Conflicts/op sorted | Conflicts/op unsorted |
|--------:|--------------------------:|--------------------:|---:|--------------------:|----------------------:|
| 1 | 31 | 30 | -1,9% | 0,00 | 0,00 |
| 10 | 301 | 303 | +0,6% | 1,01 | 0,80 |
| 25 | 637 | 604 | -5,2% | 2,13 | 1,45 |
| 50 | 923 | 910 | -1,4% | 3,76 | 2,48 |
| 100 | 1113 | 1093 | -1,8% | 5,60 | 3,43 |
| 200 | 1059 | 1205 | +13,8% | 7,49 | 4,17 |

### Throughput : sorted vs unsorted

```mermaid
xychart-beta
    title "Bench 7 — Throughput (msg/s) par mode"
    x-axis "Workers" [1, 10, 25, 50, 100, 200]
    y-axis "msg/s" 0 --> 1325
    line [31, 301, 637, 923, 1113, 1059]
    line [30, 303, 604, 910, 1093, 1205]
```
<sub>🟦 SORTED (priority desc, runAt asc) · 🟧 UNSORTED (no sort)</sub>

### Retries WiredTiger par opération

```mermaid
xychart-beta
    title "Bench 7 — writeConflicts par op réussie"
    x-axis "Workers" [1, 10, 25, 50, 100, 200]
    y-axis "conflicts/op" 0 --> 8
    line [0, 1, 2, 4, 6, 7]
    line [0, 1, 1, 2, 3, 4]
```
<sub>🟦 SORTED · 🟧 UNSORTED</sub>

**Lecture :**
- Si les courbes se collent, c'est que la contention est dans le serrage du doc, pas dans le tri.
- Si UNSORTED scale au-delà du plateau SORTED, le tri est responsable d'une partie de la perte.


## Bench 9 — Polling modes (SORTED / BATCH / RESERVED / BUCKETED)

_Run du 2026-05-26 sur le même cluster M30. Méthodo : warm-up 5s + 3 runs / cellule, médiane. Plusieurs runs ont été nécessaires (un 1er pollué par un rolling restart post-scale-up, un audit code + ajout d'`idx_reserved` au milieu) — les chiffres ci-dessous sont du dernier run avec l'index fix en place._

50 000 jobs préchargés par cellule. Durée 5s, sleep nul entre `lock` et `done`.

### Modes comparés

| Mode | Description | Index utilisé | Coût Mongo / 10 jobs |
|---|---|---|---|
| **SORTED** | baseline : `findOneAndUpdate` trié unitaire | `idx_polling` | 10 RTT |
| **BATCH(10)** | `lockNextBatch` (find ids + updateMany + re-fetch) + `markDoneBatch` | `idx_polling` + `_id` | **4 RTT** |
| **RESERVED(10)** | `reserveBatch` (1 updateMany sur 10 docs) puis 10 `claimReservedNext` + `markDone` individuels | `idx_polling` + **`idx_reserved`** (ajouté lors de l'audit) | 1 + 10 + 10 = **21 RTT** |
| **BUCKETED(16)** | champ `bucket = rand(0..15)` à l'enqueue, polling restreint à un bucket aléatoire — spread la contention WT du top-doc unique vers 16 top-docs | `idx_bucketed` (sparse) | 10 RTT |

### Throughput (msg/s)

| Workers | SORTED | BATCH(10) | RESERVED(10) | BUCKETED(16) | Meilleur Δ vs SORTED |
|--------:|-------:|--------:|----------:|----------:|---------------------:|
| 10 | 288 | 310 | 280 | 290 | +7,7% (BATCH) |
| 50 | 759 | 497 | 496 | 909 | +19,7% (BUCKETED) |
| 100 | 774 | 509 | 479 | 1286 | **+66,1% (BUCKETED)** |
| 200 | 798 | 426 | 367 | 1202 | **+50,6% (BUCKETED)** |

```mermaid
xychart-beta
    title "Bench 9 — Throughput (msg/s) par mode"
    x-axis "Workers" [10, 50, 100, 200]
    y-axis "msg/s" 0 --> 1414
    line [288, 759, 774, 798]
    line [310, 497, 509, 426]
    line [280, 496, 479, 367]
    line [290, 909, 1286, 1202]
```
<sub>🟦 SORTED · 🟧 BATCH(10) · ▫ RESERVED(10) · ▫ BUCKETED(16)</sub>

### Retries WiredTiger / op réussie

| Workers | SORTED | BATCH(10) | RESERVED(10) | BUCKETED(16) |
|--------:|-------:|--------:|----------:|----------:|
| 10 | 1,44 | 1,52 | 0,19 | 0,08 |
| 50 | 4,31 | 1,45 | 0,89 | 0,37 |
| 100 | 5,91 | 1,26 | 0,85 | 0,66 |
| 200 | 6,44 | 3,43 | 3,17 | **1,33** |

```mermaid
xychart-beta
    title "Bench 9 — Retries WiredTiger / op par mode"
    x-axis "Workers" [10, 50, 100, 200]
    y-axis "conflicts/op" 0 --> 7
    line [1, 4, 6, 6]
    line [2, 1, 1, 3]
    line [0, 1, 1, 3]
    line [0, 0, 1, 1]
```
<sub>🟦 SORTED · 🟧 BATCH(10) · ▫ RESERVED(10) · ▫ BUCKETED(16)</sub>

### Note méthodo — dispersion inter-runs

On a fait 3 runs propres successifs (2 sans le fix idx_reserved, 1 avec). Les ratios `mode/SORTED` sont stables à ±5 points, mais les **chiffres bruts varient de ~20-30 %** entre runs (SORTED 200w : 1032 → 798 msg/s sur un même cluster une heure plus tard, sans changement de config). Causes probables : variation du voisinage GCP, état des caches WT, charge externe sur le shared tier. **Conclusion** : citer les **ratios** plutôt que les chiffres absolus dans les slides (« BUCKETED ≈ 1.5× SORTED ») ; donner les chiffres bruts comme indicatifs.

### Lecture détaillée

#### 🥇 BUCKETED — le pattern qui fait sauter le plateau

- SORTED plafonne à **~800 msg/s** dès 100 workers (cf. Bench 1/2/6 sur le même cluster).
- BUCKETED(16) **continue à scaler** : 909 → 1286 → 1202 msg/s entre 50 et 200 workers — **+50 à +66 %** vs SORTED.
- Conflicts/op : **÷5** vs SORTED à 200w (1.33 vs 6.44). Le spread sur 16 top-docs fonctionne quasiment au théorique (÷16) tant que les buckets restent peuplés.
- **Coût model** : 1 champ Int + 1 index sparse (`idx_bucketed`). C'est tout.
- **Trade-off métier** : on perd l'ordre global strict (priority/runAt). Les jobs d'un bucket sont triés, mais entre buckets non. À discuter si l'ordre est une contrainte business.

#### ⚠️ BATCH(10) — contre-intuitif, régresse sous charge

- Gain de **+8 % à 10 workers** (RTT amorti sur 10 jobs) mais **régresse au-delà** : 497 → 509 → 426 msg/s entre 50 et 200 workers.
- Conflicts/op reste raisonnable (~1-3) — donc ce n'est PAS la contention WT qui pénalise.
- **Hypothèse** : 200 workers qui font chacun `find().sort().limit(10)` voient le MÊME top-10 PENDING. Tous tentent `updateMany({_id ∈ top10})` simultanément, **un seul gagne**, les 199 autres voient `modifiedCount=0` et recyclent. Coût réseau de 3 RTT pour 0 lock.
- Index correct (`idx_polling` pour le sort+limit, `_id` pour le updateMany filter), **c'est le design qui est limité** sous contention.
- Slide bonus : « le batch optimise l'amortissement RTT, **pas** la contention. Si la contention est le goulot, le batch peut empirer ».

#### ⚠️ RESERVED(10) — index fixé, mais le RTT cross-AZ tue le pattern

- Avant l'audit : pas d'index sur `(status, workerId)`. `claimReservedNext` faisait un scan partiel de ~2000 LOCKED docs à chaque claim. **Ajout de `idx_reserved (status, workerId)` partial sur status=LOCKED** : explain confirme `IXSCAN` direct sur l'index.
- **Effet du fix** :
  - Local Mongo (RTT ~1ms) : RESERVED 200w passe de 2975 → 3371 msg/s (**+13 %**) — gain mesurable.
  - Atlas cross-AZ (RTT ~25ms) : amélioration dans la marge de bruit (~9 % en ratio mode/SORTED).
- **Pourquoi le fix aide moins sur Atlas** : le coût d'un claim = `25 ms RTT + 2 ms serveur` → fixer le serveur (2ms → 0.1ms) sur un total de 27ms est invisible. **Le vrai goulot RESERVED, c'est sa structure 2-RTT par job** (claim + markDone séquentiels) qui n'amortit rien.
- Slide bonus : « RESERVED demande un index dédié pour le claim, ET un pattern d'accès qui amortit le RTT (ex : pipeline async les markDone). On a fixé l'index ; on n'a pas fixé le RTT. C'est le typique débat ‘perf serveur’ vs ‘perf appli’ ».

### Pour les slides

| Mode | Throughput vs SORTED à 200w | Conflicts/op vs SORTED | Quand l'utiliser |
|---|---:|---:|---|
| **BUCKETED(K)** | **+51 %** ↗️ | **÷5** | Quand l'ordre global n'est pas critique. Pattern par défaut à recommander dès qu'on dépasse 100 workers. Cf Bench 10 pour le K optimal. |
| **BATCH(N)** | -47 % ↘️ | ÷2 | Petits volumes (≤10 workers) ou réseau très lent (multi-région). Sinon, contre-productif — le batch déplace la contention du top-1 vers le top-N. |
| **RESERVED(N)** | -54 % ↘️ | ÷2 | Sur réseau rapide (local, in-cluster) : ✅ utile si idx_reserved en place. Sur Atlas cross-AZ : ❌ le 2-RTT par job tue tout gain. |
| **SORTED** | baseline | baseline | Reste le bon choix pour ≤50 workers et ordre métier strict. |


## Bench 10 — Bucket sweep (K ∈ {4, 16, 32, 64, 128})

_Sweep dédié pour identifier le K optimal du mode BUCKETED. SORTED + 5 valeurs de K dans un même run pour comparaison apples-to-apples. Méthodo identique au Bench 9._

50 000 jobs préchargés par cellule. Durée 5s, sleep nul.

### Throughput (msg/s)

| Workers | SORTED | K=4 | K=16 | K=32 | K=64 | K=128 | Meilleur K | Δ% vs SORTED |
|--------:|-------:|----:|-----:|-----:|-----:|------:|:----------:|-------------:|
| 10 | 293 | 294 | 297 | 297 | 298 | 297 | K=64 | +1,4% |
| 50 | 779 | 917 | 953 | 982 | 974 | 975 | K=32 | +26,2% |
| 100 | 882 | 1149 | 1246 | 1277 | 1296 | 1330 | K=128 | +50,8% |
| 200 | 599 | 1149 | 1384 | 1492 | 1522 | 1563 | K=128 | **+160,9%** |

```mermaid
xychart-beta
    title "Bench 10 — Throughput (msg/s) par K"
    x-axis "Workers" [10, 50, 100, 200]
    y-axis "msg/s" 0 --> 1719
    line [293, 779, 882, 599]
    line [294, 917, 1149, 1149]
    line [297, 953, 1246, 1384]
    line [297, 982, 1277, 1492]
    line [298, 974, 1296, 1522]
    line [297, 975, 1330, 1563]
```
<sub>🟦 SORTED · 🟧 K=4 · ▫ K=16 · ▫ K=32 · ▫ K=64 · ▫ K=128</sub>

### Retries WiredTiger / op réussie

| Workers | SORTED | K=4 | K=16 | K=32 | K=64 | K=128 |
|--------:|-------:|----:|-----:|-----:|-----:|------:|
| 10 | 1,39 | 0,36 | 0,07 | 0,04 | 0,02 | 0,01 |
| 50 | 4,23 | 1,28 | 0,34 | 0,13 | 0,07 | 0,04 |
| 100 | 5,15 | 2,35 | 0,71 | 0,38 | 0,18 | 0,11 |
| 200 | 5,99 | 4,54 | 1,81 | 0,79 | 0,37 | **0,22** |

```mermaid
xychart-beta
    title "Bench 10 — Retries WiredTiger / op par K"
    x-axis "Workers" [10, 50, 100, 200]
    y-axis "conflicts/op" 0 --> 6
    line [1, 4, 5, 6]
    line [0, 1, 2, 5]
    line [0, 0, 1, 2]
    line [0, 0, 0, 1]
    line [0, 0, 0, 0]
    line [0, 0, 0, 0]
```
<sub>🟦 SORTED · 🟧 K=4 · ▫ K=16 · ▫ K=32 · ▫ K=64 · ▫ K=128</sub>

### Ratio BUCKETED(K) / SORTED

| Workers | K=4 | K=16 | K=32 | K=64 | K=128 |
|--------:|----:|-----:|-----:|-----:|------:|
| 10 | 1,00× | 1,01× | 1,01× | 1,01× | 1,01× |
| 50 | 1,18× | 1,22× | 1,26× | 1,25× | 1,25× |
| 100 | 1,30× | 1,41× | 1,45× | 1,47× | 1,51× |
| 200 | 1,92× | 2,31× | 2,49× | **2,54×** | **2,61×** |

### Lecture détaillée

#### 🎯 Point d'inflexion à K=32

Gain marginal entre chaque doublage de K (à 200w) :

```
SORTED → K=4   : +92 %   ← énorme saut, l'essentiel du bucketing
K=4   → K=16  : +20 %    ← encore significatif
K=16  → K=32  :  +8 %    ← gain marginal
K=32  → K=64  :  +2 %    ← plateau
K=64  → K=128 :  +3 %    ← plateau (bruit)
```

**K=32 capture ~95 % du gain max** (×2.49 sur ×2.61). Au-delà, on paie un index marginalement plus gros pour rien.

#### 🔬 Les deux courbes divergent à partir de K=32

| K | Δ throughput vs précédent | Δ conflicts/op vs précédent |
|---:|---:|---:|
| 4 → 16 | +20 % | ÷2.5 |
| 16 → 32 | +8 % | ÷2.3 |
| 32 → 64 | +2 % | ÷2.1 |
| 64 → 128 | +3 % | ÷1.7 |

À partir de K=32, le throughput plafonne **mais les conflicts/op continuent de suivre 1/K**. Donc :
- ✅ La contention WT continue de baisser → bonne nouvelle pour la charge CPU du primary
- ❌ Le throughput ne suit plus → un autre goulot est apparu (CPU primary, replication oplog w=majority, network global)

Pour gagner davantage en throughput au-delà de ~1500 msg/s sur ce cluster, il faut **scaler le cluster** (M50/M60), pas augmenter K.

#### 📐 Le théorique 1/K se vérifie à partir de K=16

Conflicts/op à 200w vs SORTED :
- K=4 : ÷1.3 (théorique ÷4 — décevant car 200/4 = 50 workers/bucket, encore très chargé)
- K=16 : ÷3.3
- K=32 : ÷7.6 (proche du théorique ÷8 si workers parfaitement distribués)
- K=64 : ÷16.2 (théorique ÷16)
- K=128 : ÷27.2 (théorique ÷32, légère sous-performance car certains buckets se vident en 5s)

#### 🧭 Règle empirique calibrée

```
K_optimal ≈ min(32, nb_workers_pic / 5)
```

| Workers attendus | K recommandé | Pourquoi |
|---:|---|---|
| ≤ 10 | 1 (SORTED) | Pas la peine, contention non limitante |
| 25-50 | 16 | Capture 96 % du gain à ce niveau |
| 100-200 | **32** | Sweet spot — 95 % du gain max |
| 200+ | 32-64 | Si on veut aussi minimiser la charge CPU cluster |

### Pour les slides Bench 10

| Affirmation | Source |
|---|---|
| « Le saut SORTED → BUCKETED(K=4) capture déjà +92 % à 200w » | Bench 10 table principale |
| « K=32 est le sweet spot : 95 % du gain max » | Bench 10 ratio analysis |
| « Au-delà de K=32, conflicts WT continuent à baisser mais throughput plafonne — c'est le primary qui sature, pas la contention » | Bench 10 divergence des courbes |
| « Pour aller plus loin que 1500 msg/s, il faut scaler le cluster, pas le pattern » | Bench 10 + extrapolation |


## Bench 11 — Matrice d'efficacité + latence (SORTED vs BUCKETED+fallback)

_Reprend la matrice de Bench 8 (workers × job_duration) en ajoutant BUCKETED(K=32) avec fallback no-bucket. 48 cellules au total, médiane sur 3 runs / cellule, méthodo robuste. **v2 : tracking p50/p99 latence end-to-end** pour vérifier que BUCKETED ne dégrade pas la queue d'attente._

**Fallback** : si 2 tirages consécutifs sur un bucket aléatoire renvoient vide, le worker fait un `lockNext` global. Évite les empty returns en cascade quand la queue se vide. C'est le mode prod-ready à recommander.

### Efficacité (% du théorique)

| Job duration | SORTED 10w | SORTED 25w | SORTED 50w | SORTED 100w | BUCK 10w | BUCK 25w | BUCK 50w | BUCK 100w |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 ms | 3 % | 2 % | 2 % | 1 % | 3 % | 2 % | 2 % | 1 % |
| 10 ms | 22 % | 20 % | 14 % | 5 % | 23 % | 21 % | 17 % | 12 % |
| 25 ms | 41 % | 40 % | 33 % | 17 % | 41 % | 40 % | 36 % | **27 %** |
| 50 ms | 56 % | 56 % | 51 % | 34 % | 57 % | 57 % | 54 % | **47 %** |
| 100 ms | 72 % | 70 % | 69 % | 62 % | 72 % | 71 % | 69 % | 66 % |
| 250 ms | 87 % | 85 % | 83 % | 81 % | 86 % | 86 % | 83 % | 81 % |

### Ratio efficacité BUCKETED / SORTED — la heatmap

| Job duration | 10w | 25w | 50w | 100w |
|---|---:|---:|---:|---:|
| 1 ms | 1.01× | 1.13× | 1.21× | **1.65×** |
| 10 ms | 1.02× | 1.09× | 1.23× | **2.18×** |
| 25 ms | 1.00× | 1.01× | 1.08× | **1.64×** |
| 50 ms | 1.02× | 1.01× | 1.05× | **1.40×** |
| 100 ms | 1.00× | 1.01× | 1.00× | 1.05× |
| 250 ms | 0.99× | 1.01× | 0.99× | 1.01× |

### 🥇 Latence p99 (ms) — le nouveau finding

**SORTED p99 (ms)**

| Job duration | 10w | 25w | 50w | 100w |
|---|---:|---:|---:|---:|
| 1 ms | 45 | 64 | 117 | **314** |
| 10 ms | 53 | 62 | 111 | **454** |
| 25 ms | 73 | 81 | 115 | **352** |
| 50 ms | 99 | 103 | 136 | 289 |
| 100 ms | 146 | 152 | 171 | 220 |
| 250 ms | 295 | 304 | 321 | 362 |

**BUCKETED(32) p99 (ms)**

| Job duration | 10w | 25w | 50w | 100w |
|---|---:|---:|---:|---:|
| 1 ms | 42 | 53 | 78 | **114** |
| 10 ms | 52 | 56 | 77 | **126** |
| 25 ms | 70 | 86 | 83 | **130** |
| 50 ms | 94 | 104 | 114 | 140 |
| 100 ms | 152 | 154 | 165 | 192 |
| 250 ms | 297 | 298 | 318 | 340 |

**Ratio p99 BUCKETED / SORTED** _(<1.0 = BUCKETED gagne)_

| Job duration | 10w | 25w | 50w | 100w |
|---|---:|---:|---:|---:|
| 1 ms | 0.93× | 0.83× | 0.67× | **÷2.8** |
| 10 ms | 0.98× | 0.90× | 0.69× | **÷3.6** 🥇 |
| 25 ms | 0.96× | 1.06× | 0.72× | **÷2.7** |
| 50 ms | 0.95× | 1.01× | 0.84× | **÷2.1** |
| 100 ms | 1.04× | 1.01× | 0.96× | 0.87× |
| 250 ms | 1.01× | 0.98× | 0.99× | 0.94× |

### Win-win confirmé à 100 workers, zone <50 ms

| Cellule | Throughput gain | p99 gain | Verdict |
|---|---:|---:|---|
| 100w × 1 ms | ×1.65 | ÷2.8 | 🥇 BUCKETED gagne sur les 2 axes |
| 100w × 10 ms | ×2.18 | ÷3.6 | 🥇 Le meilleur ratio observé |
| 100w × 25 ms | ×1.64 | ÷2.7 | 🥇 Win-win |
| 100w × 50 ms | ×1.40 | ÷2.1 | 🟢 Win-win marginal |
| 100w × ≥100 ms | ×1.0-1.1 | ÷1.0-1.2 | ⚪ Bucketing inutile |

**Ce n'est PAS un trade-off** (« plus de débit mais p99 dégradée ») — c'est une amélioration sur tous les fronts. La p99 SORTED à 100w × 10ms est **454 ms = 45× la durée du job** ; avec BUCKETED, c'est **126 ms = 12× la durée du job**. Beaucoup plus prévisible pour les SLAs.

```mermaid
xychart-beta
    title "Bench 11 — Efficacité SORTED (%) vs durée du job"
    x-axis "Job duration (ms)" [1, 10, 25, 50, 100, 250]
    y-axis "%" 0 --> 100
    line [3, 22, 40, 56, 71, 86]
    line [2, 19, 37, 55, 70, 82]
    line [2, 14, 32, 52, 67, 81]
    line [1, 8, 19, 36, 61, 76]
```
<sub>🟦 10w · 🟧 25w · ▫ 50w · ▫ 100w (SORTED)</sub>

```mermaid
xychart-beta
    title "Bench 11 — Efficacité BUCKETED(32)+fallback (%) vs durée du job"
    x-axis "Job duration (ms)" [1, 10, 25, 50, 100, 250]
    y-axis "%" 0 --> 100
    line [3, 22, 37, 54, 70, 85]
    line [2, 20, 39, 54, 69, 84]
    line [2, 17, 35, 50, 67, 81]
    line [1, 12, 27, 47, 66, 80]
```
<sub>🟦 10w · 🟧 25w · ▫ 50w · ▫ 100w (BUCKETED+fallback)</sub>

### Throughput max observé

| Cellule | SORTED (msg/s) | BUCKETED (msg/s) | Gain |
|---|---:|---:|---|
| 100w × 1ms | 850 | **1272** | +50 % |
| 100w × 10ms | 805 | **1219** | +51 % |
| 100w × 25ms | 760 | **1098** | +44 % |
| 100w × 50ms | 713 | **946** | +33 % |
| 100w × 100ms | 608 | 662 | +9 % |
| 100w × 250ms | 304 | 319 | +5 % |

### Trois lectures clés

#### 🥇 À haute concurrence (≥50w), BUCKETED gagne sur TOUTE la zone basse
Sur local le gain BUCKETED se concentrait à ≤10 ms (×2 à ×3). Sur Atlas, **le gain s'étale jusqu'à 50 ms** (ratio 1.33-1.51 à 100w). Pourquoi : le RTT cross-AZ élargit la zone où la contention WT est le goulot ; donc le bucketing aide sur un spectre plus large de durées.

#### ⚠️ À faible concurrence (10w), BUCKETED n'apporte rien — voire pénalise
À 25 ms 10w, ratio 0.92× (BUCKETED est -8 %). Quand il y a peu de workers, la contention n'est pas le goulot, et l'overhead du bucket-pick + fallback se voit. **Règle prod : n'activer BUCKETED qu'à partir de ~25 workers concurrents attendus.**

#### 🔴 L'efficacité absolue reste basse sur Atlas même avec BUCKETED
À 100w × 1 ms : efficacité = 1 %, throughput = 1272 msg/s. Le RTT cross-AZ (~50 ms par cycle lock+done) empêche tout job de durée <50 ms d'être traité avec une efficacité décente. **Sur cross-AZ, le pattern queue-on-DB n'est viable qu'à partir de jobs ~50-100 ms** (efficacité 47-66 %).

### Comparaison local vs Atlas — le gain BUCKETED est plus faible sur Atlas

| Cellule | Local (Bench 8) ratio | Atlas (Bench 11) ratio |
|---|---:|---:|
| 100w × 1 ms | ×2.39 | ×1.50 |
| 100w × 10 ms | ×1.96 | ×1.51 |
| 50w × 1 ms | ×2.43 | ×1.20 |

Sur local, **la contention WT était le SEUL goulot** → la résoudre = ×2-3 efficacité. Sur Atlas, **le RTT domine** : réduire la contention WT aide, mais le réseau reste le bottleneck → ×1.5 max. C'est la signature directe de Bench 9/10 : **le bucketing libère ce qu'il peut, le RTT impose son plancher**.

### Recommandations pour les slides Bench 11

| Affirmation | Quand l'utiliser |
|---|---|
| « À 100 workers, BUCKETED+fallback récupère +50 % d'efficacité dans la zone <25 ms » | Slide sur le bucketing en zone difficile |
| « Sur cross-AZ, pas la peine d'activer BUCKETED en dessous de 25 workers — l'overhead non amorti se voit » | Slide calibration : quand activer quoi |
| « Le RTT cross-AZ impose un plancher : le pattern queue-on-DB demande des jobs ≥50 ms pour rester efficace » | Slide « limites du pattern », à dire honnêtement |
| « Sur local le bucketing donne ×2-3 ; sur Atlas ×1.5. La différence = le RTT qui prend le relais comme goulot » | Slide cross-context, pour expliquer la divergence |

