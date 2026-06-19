# Méthodologie et benchmarks

Ce document explique comment le POC est structuré, comment les benchs mesurent ce qu'ils mesurent, et lesquels sont les plus utiles pour le talk.

---

## TL;DR — Les 8 benchs qui comptent pour le talk

Sur 11 benchs disponibles, **8 méritent une slide** :

| Priorité | Bench | Ce qu'il répond | Slide-money |
|:---:|---|---|---|
| 🥇 | **11 — Bucketed efficiency + latence** | « Le bucketing aide où exactement ? Dégrade-t-il la p99 ? » | **Win-win confirmé à 100w × ≤50ms : +65-218% débit ET ÷2-4× p99**. À 100w × 10ms : SORTED p99 = 454ms vs BUCKETED p99 = 126ms (÷3.6). À 10w : neutre (pas de pénalité). Au-delà de 100ms : neutre. La heatmap ratio BUCKETED/SORTED + heatmap p99 montrent **précisément** où activer. **Plancher cross-AZ** : à <50ms le RTT noie tout, le pattern n'est pas viable même avec BUCKETED. |
| 🥇 | **10 — Bucket sweep** | « Combien de buckets faut-il ? » | **K=32 capture 95 % du gain max** (×2.49 vs SORTED à 200w). Au-delà, throughput plafonne mais conflicts/op continuent à baisser en 1/K (jusqu'à ÷27 à K=128). La courbe en deux régimes montre la transition « contention WT dominante » → « cluster saturé ». Règle empirique : `K ≈ min(32, nb_workers / 5)`. |
| 🥇 | **9 — Polling modes** | « Peut-on faire mieux que findOneAndUpdate trié ? » | **BUCKETED(16) ≈ 1.5× throughput, ÷5 retries WT** sur Atlas à 200 workers. *Le* pattern à enseigner. Bonus : BATCH et RESERVED qui régressent — contre-intuitif, ouvre la discussion sur « tous les patterns alt ne sont pas magiques, et tuner un pattern c'est tuner toute la chaîne ». Voir « plot twist Bench 9 » ci-dessous. |
| 🥇 | **8 — Duration sweep** | « Quand ce pattern est-il rentable ? » | La matrice efficacité workers × durée job. Donne une *règle de calibration* prête à reproduire. |
| 🥇 | **1 — Throughput baseline** | « Combien ça scale ? » | Référence chiffrée prod : **570 msg/s à 100 workers** sur Atlas M30 (p99 < 270 ms), 895 msg/s en local. |
| 🥇 | **2 — Contention knee** | « À partir de combien de workers ça pète ? » | **200 workers sur Atlas M30**, ~100 en local. Décalage piloté par le RTT. |
| 🥈 | **6 — Contention metrics (WT)** | « Et la contention sous le capot ? » | App voit 0 race, Mongo enregistre **5.6 retries/op** (Atlas) à 100w. L'effet « magic trick ». |
| 🥈 | **3 — Dual-write cost** | « Combien coûte la transaction Mongo ? » | 70 µs vs 130 µs simple. Mesure directe sans rhétorique. |

Les deux autres sont plus utiles pour répondre aux questions hostiles que pour les slides :

| Bench | Quand le citer |
|---|---|
| **4 — Unique index under contention** | Si on conteste la fiabilité de l'idempotence : 100 producteurs concurrents, 1 succès, 4 950 rejets propres en 15 ms p99. |
| **5 — Large table polling** | Si on conteste le scaling de la collection : 1 M de DONE archivés ne dégrade le polling que de 35 %. |
| **7 — Sort cost** | Si on demande « combien coûte le tri ? » : le sort ~double les retries WiredTiger côté serveur (÷1,6 conflicts/op à 100w sur M30). **Aucun effet mesurable sur le débit** sur un vrai cluster — le ×6 local est un artefact single-node. À ne jamais pitcher comme un gain de throughput. |

Chiffres complets :
- [results-latest.md](talk-assets/benchmarks/results-latest.md) — local M-series single-node RS
- [results-atlas-m30.md](talk-assets/benchmarks/results-atlas-m30.md) — Atlas M30 GCP europe-west9, 3 nœuds cross-AZ, méthodo robuste (warm-up + 3× médiane + reset entre paliers)

### Pourquoi Bench 7 est relégué en backup

Le « ×6 sur le débit en virant le sort » est un **artefact du single-node sans latence réseau** : sans réseau pour masquer la contention sur le top-doc, elle devient le coût dominant. Sur Atlas M30, le RTT cross-AZ + `w=majority` ramènent ce gain de débit à **~0 % (−1,8 % à 100w)** — le résultat ne généralise pas. Ce qui survit : les retries WiredTiger côté serveur passent de **5.6 à 3.4 conflicts/op à 100w** (÷1,6), effet réel mais mineur et invisible côté app. Donc :

- ❌ Ne jamais pitcher « sans sort = ×6 throughput » — un Atlas dans la salle suffit à invalider la slide.
- ✅ Garder Bench 7 **hors du récit principal**, en slide de backup, pour répondre à « combien coûte le tri ? » : « le sort double la contention WiredTiger côté serveur, sans effet mesurable sur le débit en prod ».

### Plot twist Bench 9 — à lire avant la slide

Trois patterns « alternatifs » testés sur Atlas M30 (200 workers, sleep nul) :

| Mode | Throughput vs SORTED | Conflicts/op vs SORTED | Verdict |
|---|---:|---:|---|
| **BUCKETED(16)** — `bucket = rand(0..15)` + `findOneAndUpdate({status, bucket, ...})` | **+51 %** ↗️ | **÷5** | 🥇 Le pattern à enseigner. Sacrifie l'ordre global (priorité respectée *au sein* d'un bucket). |
| **BATCH(10)** — `find` ids + `updateMany` + `find` locked | **-47 %** ↘️ | ÷2 | ⚠️ Contre-intuitif : 200 workers `find().sort().limit(10)` voient le MÊME top-10. Tous tentent `updateMany`, un seul gagne, les 199 autres recyclent. La contention se déplace du top-1 vers le top-N et l'amplifie. Utile uniquement ≤10 workers ou multi-région. |
| **RESERVED(10)** — `reserveBatch` (1 updateMany) + N `claimReservedNext` | **-54 %** ↘️ | ÷2 | ⚠️ Audit révèle un index manquant `(status, workerId)` → ajouté (`idx_reserved` partial sur LOCKED). En local le fix donne **+13 %**. Sur Atlas le RTT cross-AZ (~25 ms) cache totalement le gain index (~2 ms server-side). Le vrai goulot RESERVED, c'est sa structure **2 RTT par job** (claim + markDone) qui ne s'amortit pas. |

Le narratif à tenir : « on a essayé 3 alternatives au polling unitaire. Une seule (BUCKETED) tient ses promesses. Les deux autres révèlent les pièges classiques du tuning de queue :

- **BATCH** déplace la contention au lieu de la résoudre — top-N partagé.
- **RESERVED** demandait un index dédié + un pattern d'accès qui amortit le RTT. On a fixé l'index ; on n'a pas fixé le RTT. → enseignement transversal : **tuner un pattern, c'est tuner toute la chaîne**, pas une seule pièce.

C'est *ce* genre d'analyse qu'on doit faire avant de remplacer Kafka par Mongo. »

### Plot twist Bench 10 — le K optimal et la courbe à deux régimes

Sweep K ∈ {4, 16, 32, 64, 128} dans un même run, à 200 workers :

| K | Throughput | vs SORTED | Conflicts/op | Δ throughput vs K précédent |
|:---:|---:|---:|---:|---:|
| 1 (SORTED) | 599 | ×1.00 | 5.99 | — |
| 4 | 1149 | ×1.92 | 4.54 | **+92 %** ← l'essentiel du gain |
| 16 | 1384 | ×2.31 | 1.81 | +20 % |
| 32 | 1492 | ×2.49 | 0.79 | +8 % |
| 64 | 1522 | ×2.54 | 0.37 | +2 % ← plateau |
| 128 | 1563 | ×2.61 | 0.22 | +3 % ← plateau |

Deux régimes très distincts :
1. **K=1 → K=32** : throughput double, conflicts/op divisés par 8. La contention WT est *le* goulot.
2. **K=32 → K=128** : throughput plafonne (+5 % total), conflicts/op continuent à diviser par ~4 supplémentaires. La contention WT n'est plus le goulot — on tape le primary lui-même (CPU, oplog).

Le slide à montrer : **les deux courbes Mermaid superposées (throughput plat, conflicts décroissants) à partir de K=32**. C'est l'illustration physique de « on a transféré le problème du modèle de données vers la capacité du serveur ».

Phrase à dire : « à partir de K=32, augmenter les buckets ne fait plus gagner en débit — mais réduit la charge CPU côté serveur, ce qui peut tout de même intéresser en facture cloud. »

---

## Architecture du POC

```mermaid
flowchart LR
    P["JobProducer<br/>(enqueue / enqueueWithOrder)"] -->|"insertOne<br/>ou txn dual-write"| C[("collection: jobs<br/>collection: orders")]

    C -.->|"findOneAndUpdate<br/>(atomic lock)"| W1["JobWorker 1<br/>(virtual thread)"]
    C -.->|"findOneAndUpdate<br/>(atomic lock)"| W2["JobWorker 2"]
    C -.->|"findOneAndUpdate<br/>(atomic lock)"| WN["JobWorker N"]

    W1 -->|"markDone /<br/>markForRetry /<br/>markFailed"| C
    W2 --> C
    WN --> C

    R["ZombieReaper<br/>@Scheduled 30s"] -->|"updateMany<br/>(LOCKED + lockedAt expirés)"| C

    OBS["QueueMetrics + Prometheus"] -.->|"agrégations à la seconde"| C
    ADMIN["ReplayService /<br/>/admin/replay"] -.->|"updateMany<br/>(FAILED → PENDING)"| C
```

**Trois acteurs, une collection.** L'injecteur produit, les workers consomment, le reaper récupère les jobs orphelins. Aucune mémoire partagée entre les acteurs : toute la coordination passe par MongoDB.

---

## L'injecteur — `JobProducer`

Responsable d'écrire les nouveaux jobs. Deux modes :

### Mode 1 — Insert simple

```java
producer.enqueue(type, payload, priority, runAt);
// Une seule écriture, transactionnellement isolée par défaut côté Mongo.
```

C'est le 99 % des cas d'usage. Coût mesuré : **131 µs** (Bench 3).

### Mode 2 — Dual-write résolu (avec ordre métier)

```java
producer.enqueueWithOrder(orderDoc, job);
// = un ClientSession + withTransaction qui couvre orders.insertOne ET jobs.insertOne.
// Si l'un des deux échoue, AUCUN des deux documents n'est persisté.
```

C'est *la* feature qui répond à « comment éviter le dual-write inconsistant ? ». Coût mesuré : **201 µs** (vs 271 µs si tu fais les deux inserts hors transaction). Et — surprenant — la transaction est *plus rapide* qu'hors-txn : la session partagée pipeline mieux.

```mermaid
sequenceDiagram
    autonumber
    participant App
    participant Mongo as MongoDB (replica set)

    App->>Mongo: startSession
    App->>Mongo: withTransaction { ... }
    Note over Mongo: snapshot ouvert
    App->>Mongo: orders.insertOne(session, orderDoc)
    App->>Mongo: jobs.insertOne(session, jobDoc)
    alt aucune exception
        Mongo-->>App: commit OK
        Note over Mongo: les deux docs sont visibles atomiquement
    else exception levée
        App->>Mongo: rollback
        Note over Mongo: aucun des deux docs n'est visible
    end
```

Test prouvant le rollback : [`TransactionRollbackIT`](src/test/java/fr/julien/dbqueue/producer/TransactionRollbackIT.java).

---

## Le consommateur — `JobWorker` + `WorkerPool`

`WorkerPool` lance N `JobWorker` dans **N virtual threads** (Java 21 — l'isolation des virtual threads + le blocking I/O de Mongo se marient bien). Chaque worker tourne une boucle de polling.

### Le cycle d'un worker

```mermaid
sequenceDiagram
    autonumber
    participant W as JobWorker
    participant M as MongoDB
    participant P as JobProcessor

    loop boucle de polling
        W->>M: findOneAndUpdate(<br/>filter: status=PENDING & runAt<=now,<br/>update: status=LOCKED,<br/>sort: priority desc, runAt asc,<br/>returnDocument: AFTER)
        alt aucun doc match
            M-->>W: null
            W->>W: sleep backoff (100 ms → 1 s)
        else doc verrouillé
            M-->>W: Job (status=LOCKED)
            W->>P: process(job)
            alt succès
                P-->>W: ok
                W->>M: updateOne(_id, {status: DONE, completedAt})
            else échec, attempts+1 < max
                P-->>W: exception
                W->>M: updateOne(_id, {<br/>status: PENDING,<br/>runAt = now + 2^attempts × baseDelay,<br/>$inc attempts: 1})
            else échec, attempts+1 >= max
                P-->>W: exception
                W->>M: updateOne(_id, {<br/>status: FAILED,<br/>errorStack,<br/>$inc attempts: 1})
            end
        end
    end
```

### Le cycle de vie d'un job

```mermaid
stateDiagram-v2
    [*] --> PENDING: producer.enqueue
    PENDING --> LOCKED: worker.lockNext()
    LOCKED --> DONE: process OK
    LOCKED --> PENDING: process KO &<br/>attempts < max<br/>(runAt += backoff)
    LOCKED --> FAILED: process KO &<br/>attempts >= max
    LOCKED --> PENDING: reaper<br/>(lockedAt expiré)
    FAILED --> PENDING: replayService<br/>(admin)
    DONE --> [*]: TTL 7 jours
```

### Pourquoi virtual threads ?

- Le worker passe **la grande majorité de son temps bloqué en I/O** (RTT Mongo, processing simulé).
- Avec des threads plateforme, on serait limité à ~quelques centaines de workers avant de saturer la stack mémoire.
- Avec virtual threads, **2 000 workers simultanés** est trivial — chaque worker est une frame de quelques KB.
- Le code reste écrit en **style bloquant lisible** — pas de CompletableFuture ni de WebFlux à expliquer en slide.

---

## La contention sur le top-doc — pourquoi le sort coûte

Quand plusieurs workers en concurrence font `findOneAndUpdate(sort: priority DESC, runAt ASC)`, ils visent **tous le même document** (celui qui est en tête du tri). C'est là que MongoDB plie sous la contention :

```mermaid
sequenceDiagram
    participant A as Worker A
    participant B as Worker B
    participant C as Worker C
    participant WT as WiredTiger

    Note over A,C: Au temps T, doc-X est le top du sort
    A->>WT: findOneAndUpdate (sort) → cible doc-X
    B->>WT: findOneAndUpdate (sort) → cible doc-X
    C->>WT: findOneAndUpdate (sort) → cible doc-X

    Note over WT: 3 transactions sur le même document → conflict
    WT-->>A: ✅ lock doc-X, status=LOCKED
    WT-->>B: ❌ write conflict, retry interne
    WT-->>C: ❌ write conflict, retry interne

    Note over B,C: Au retry, doc-X ne match plus le filter (status=LOCKED)<br/>WT re-scanne et cible doc-Y, puis doc-Z
    WT-->>B: ✅ lock doc-Y
    WT-->>C: ✅ lock doc-Z (après plusieurs retries)
```

**Les retries WT sont invisibles côté app** (`findOneAndUpdate` rend toujours le doc final ou null), mais s'accumulent dans `serverStatus().metrics.operation.writeConflicts`. C'est exactement ce que Bench 6 mesure. À 100 workers : **~6 retries par op réussie** sur Atlas M30 (~10/op en local single-node).

Bench 7 montre que **sans `sort` explicite**, le filtre matche n'importe quel `PENDING` libre, et WT distribue les locks sur des docs différents : les retries WiredTiger côté serveur sont **~divisés par 1,6 à 100w**. En revanche, sur un vrai cluster ce gain serveur **ne se traduit pas en débit** (le réseau domine, Δ ~0 %) — d'où la relégation de Bench 7 en backup.

---

## Méthodologie de mesure

Tous les benchs suivent la même structure :

```mermaid
flowchart TB
    A[Démarrer Mongo<br/>docker-compose ou Testcontainers] --> B[Drop database<br/>+ ensureIndexes]
    B --> C[Préchargement<br/>N jobs PENDING bulk inserted]
    C --> D[Phase de mesure<br/>start chrono]
    D --> E[N workers en virtual threads<br/>boucle lockNext → process → markDone]
    E --> F[Collecter latences,<br/>compter ops réussies/empty]
    F --> G[Snapshot serverStatus<br/>delta writeConflicts]
    G --> H[Calculer percentiles, ratios, efficacité]
    H --> I[Écrire markdown +<br/>charts mermaid]
```

### Ce que les benchs mesurent

| Métrique | Comment | Pourquoi |
|---|---|---|
| **Throughput** | `processed / wall_time` | Mesure de saturation : combien de jobs/sec on traite *out of the box*. |
| **Latence p50 / p99** | tableau de timings, sort, indexation par percentile | Distribution réelle. La moyenne ment, le p99 dit la vérité. |
| **Empty returns** | compteur quand `lockNext` rend `Optional.empty()` | Proxy applicatif de la contention. Reste à 0 sur ce POC car WT cache les races. |
| **writeConflicts WT** | `serverStatus().metrics.operation.writeConflicts` avant/après | Mesure directe des retries WiredTiger. La vraie contention. |
| **Efficacité** | `throughput_réel / (workers / job_duration)` | Compare au théorique idéal. ≈ 1 = la queue n'ajoute rien. |

### Limites / précautions à mentionner

1. **Bruit thermal sur Mac M-series** — après ~5 min de charge soutenue, le CPU réduit sa fréquence. Les paliers en fin de suite (≥ Bench 6) sont systématiquement légèrement plus bas. Pour des chiffres définitifs, lancer chaque bench individuellement avec `mvn ... -Dexec.args="<nom>"`.
2. **Cache Mongo froid après `deleteMany`** — entre deux paliers le bench fait `deleteMany({})`. Le préchargement suivant re-warm les pages. Les premières secondes de mesure sont légèrement biaisées.
3. **Mongo single-node** — toutes les mesures sont sur un replica set d'un seul nœud. Sur un vrai cluster Atlas M30+, attendre **différentes propriétés** : RTT réseau plus haut, mais writeConcern `majority` réel sur plusieurs nœuds, et possibilité de scaling horizontal via shards.
4. **Pas de warm-up dédié** — chaque palier démarre froid. Pour des chiffres pubication-quality on ferait 1 warm-up + 3 runs + médiane. Ici on cherche les *ordres de grandeur* pour le talk.

---

## Les 8 benchs en une carte mentale

```mermaid
mindmap
  root((Benchmarks))
    Performance brute
      Bench 1: throughput by workers
      Bench 2: contention knee
      Bench 5: large table
    Coûts mesurés
      Bench 3: dual-write cost
      Bench 8: efficacité par durée
    Robustesse
      Bench 4: unique index sous contention
    Sous-le-capot
      Bench 6: writeConflicts WT
      Bench 7: sort cost vs unsorted
```

Chaque bench est défini dans son propre fichier sous `src/test/java/fr/julien/dbqueue/benchmark/` et écrit son résultat dans la même `results-latest.md`.

### Lancer un sous-ensemble

```bash
# Tous les benchs (~10 min)
mvn -B test-compile exec:java@bench

# Un seul, par nom
mvn -B test-compile exec:java@bench -Dexec.args="throughput"
# Args supportés : throughput, contention, dualwrite, unique, large, contention-metrics,
#                  sort-cost, duration-sweep, polling-modes, bucket-sweep, bucketed-efficiency
```

---

## Ce qu'on **ne** mesure **pas** (et pourquoi)

À mettre dans la liste « pour aller plus loin / questions ouvertes » à la fin du talk :

- **Failover du replica set** — le POC tourne sur un single-node RS. Pas de test de bascule primary. À ajouter pour valider la prod.
- **Croissance mémoire à long terme** — pas de bench sur 24 h. Le TTL de 7 jours devrait stabiliser, mais à confirmer.
- **Taille de payload variable** — tous les jobs ont un payload ~50 B. Avec des payloads de plusieurs KB, le débit doit baisser : à mesurer.
- **Comparaison avec Atlas managed** — RTT réseau ≈ 10-50 ms vs 0,5 ms en local. Voir [README#atlas](README.md) pour la commande, run pas encore fait.
- **Comparaison avec partitioning** — implémentée et chiffrée : voir Bench 9 (Polling modes — BUCKETED/BATCH/RESERVED), Bench 10 (Bucket sweep) et Bench 11 (Bucketed efficiency).
- **Comparaison avec PostgreSQL `FOR UPDATE SKIP LOCKED`** — équivalent SQL fourni dans [postgres-skip-locked.sql](src/main/resources/postgres-skip-locked.sql), mais pas benchmarké à l'identique.
- **Matrice Bench 11 + Bench 8 étendues à 200w (Atlas ET local)** — la heatmap workers × durée s'arrête à 100w des deux côtés. On ne dispose que de quelques points isolés à 200w :
  - Atlas : 50 ms → 628 msg/s (Bench 2), ~1 ms → 798 msg/s SORTED (Bench 9)
  - Local : ~1 ms → 1078 msg/s (Bench 6), ~1 ms unsorted → 1059 msg/s (Bench 7)
  **Pour la slide « v0 Atlas vs Local » :** les courbes 100 ms et 250 ms n'ont pas encore décroché à 100w (eff. 62-90 %) — le knee est attendu vers 150-300w mais non mesuré. Relancer Bench 11 (Atlas) + Bench 8 (local) avec un palier 200w sur les 4 durées 10/25/100/250 ms (~15-20 min chacun) pour révéler le knee côté jobs longs. _À faire — pas urgent, slide actuelle s'arrête à 100w avec mention honnête possible._

---

## Dimensionner les workers en live (à prototyper)

Le signal d'autoscaling est une requête d'une ligne — pas besoin d'exporter de lag broker :
`db.jobs.countDocuments({ status: "PENDING", runAt: { $lte: now } })` (déjà exposé via
Micrometer/Prometheus). Cible : **N ≈ λ × W** (Little's law — débit d'arrivée × durée de
service mesurée `completedAt − lockedAt`), **bornée à `[min, knee]`** (le knee mesuré au
Bench 2, au-delà duquel ajouter des workers *baisse* le débit). Côté infra : KEDA (scaler
MongoDB) ou HPA sur la métrique `backlog`. Garde-fous : plafond = knee, hystérésis
(monter vite / descendre lentement), drain propre (le visibility timeout couvre les crashs).
Contrôleur live non implémenté pour l'instant — slide + plan seulement.

---

## Reproduire les benchs

Prérequis : Docker Desktop, Java 21, Maven.

```bash
# 1. Démarrer Mongo
docker-compose up -d mongo
# (attendre que le healthcheck passe — quelques secondes)

# 2. Lancer la suite
DBQUEUE_TEST_MONGO_URI="mongodb://127.0.0.1:27018/?replicaSet=rs0" \
  mvn -B test-compile exec:java@bench

# 3. Lire le rapport
open talk-assets/benchmarks/results-latest.md
```

Si tu veux re-générer juste un bench (utile quand tu itères sur des paramètres) :

```bash
DBQUEUE_TEST_MONGO_URI="mongodb://127.0.0.1:27018/?replicaSet=rs0" \
  mvn -B test-compile exec:java@bench -Dexec.args="sort-cost"
```

Le rapport `results-latest.md` est réécrit à chaque exécution (peu importe combien de benchs on lance). Le snapshot horodaté à côté est gitignored — il sert juste de backup.

---

## Investigation : « où est le mur de BUCKETED ? » (benches 13–21)

### Le contexte

Avec BUCKETED K=32 sur single-node local 4 CPUs, on a mesuré (Bench 14) un plafond strict à **~6 500 msg/s** à partir de 500 workers. Tous les compteurs « applicatifs » sont OK : conflicts/op ≈ 0,25 ; pas d'empty returns ; rien d'anormal côté driver. Mais le débit ne monte plus, et on n'avait aucune explication.

Cette section documente l'investigation menée pour trouver ce qui plafonnait — six suspects éliminés, un trouvé, et un mur résiduel qui ne se franchit qu'avec du sharding.

### Bench 13 — Duration scaling (10/50/100/250 ms × 50/100/500 w)

But : refaire proprement la matrice débit/efficacité local pour les durées du talk, avec warm-up + médiane.

| Durée | 50w | 100w | 500w |
|---|---:|---:|---:|
| 10 ms | 2 591 (52%) | 1 624 (16%) | 1 515 (3%) |
| 50 ms | 863 (86%) | 1 796 (90%) | 1 629 (16%) |
| 100 ms | 436 (87%) | 910 (91%) | 1 631 (33%) |
| 250 ms | 185 (92%) | 362 (91%) | 1 887 (94%) |

À 10 ms × 500 w on est à 3 % d'efficacité — la contention WT domine totalement. À 250 ms × 500 w on garde 94 % — la durée du job dilue tout. **Confirmation visuelle : sans bucket, le plafond suit 1/durée_job.**

### Bench 14 — Worker scaling SORTED vs BUCKETED (job 50 ms, 1→1000 w)

But : remesurer Q1–Q4b avec la méthodo robuste, jusqu'à 1000 workers, pour les slides.

SORTED : pic à 1 792 msg/s à 100w, puis plateau ~1 500-1 800 msg/s. Knee à 100w, pas 150w comme les anciennes données disaient.
BUCKETED K=32 : monte régulièrement jusqu'à 6 463 msg/s à 500w, puis plateau ~6 300 msg/s. Conflicts/op stable à ~0,25 quel que soit le palier.

**Ratio SORTED/BUCKETED à 500w : ×4.** Et c'est à partir de là que le bench devient suspect : un plateau strict à ~6 400 msg/s, sans cause apparente.

### Bench 15 — WT tickets sweep (64 / 128 / 256 / 512)

Hypothèse : les 128 write tickets WiredTiger par défaut sont saturés.
Résultat : **non**. Que les tickets soient à 64 ou 512, le débit BUCKETED reste à 6 200-6 500 msg/s. Les tickets n'étaient même pas pleins (~6 occupés sur 128).
→ **Suspect éliminé.**

### Bench 16 — Resource monitor (CPU + RAM sampling)

Hypothèse : on sature CPU ou RAM côté machine.
Résultat (sampling chaque seconde, 30s, BUCKETED 1000w × 100ms) :
- CPU système : 52 % (sur 14 cores Mac) — marge confortable
- CPU JVM : 7 % — quasi-rien
- mongod RAM : 3 140 MB stable
- WT cache : 1 216 / 1 536 MB (79 %)
- WT tickets : 6 occupés sur 128

→ **Aucune ressource saturée** au sens classique. Suspect partiellement éliminé : pas saturation globale, mais on ne sait pas QUI consomme quoi.

### Bench 17 — Connection pool sweep (100 → 2000)

Hypothèse : 1000 workers + maxPoolSize 100 (défaut driver Java) = 900 workers en attente d'une connection.
Résultat **contre-intuitif** :

| maxPoolSize | Débit | Lat. lockNext | Lat. markDone |
|---:|---:|---:|---:|
| 100 (défaut) | **5 989** | 17 ms | 25 ms |
| 200 | 4 630 | 38 ms | 64 ms |
| 500 | 4 690 | 67 ms | 61 ms |
| 2000 | 4 399 | 70 ms | 68 ms |

**Augmenter le pool dégrade le débit.** Pool=100 agit comme un régulateur : moins d'ops concurrentes côté serveur = moins de contention interne MongoDB.
→ **Suspect éliminé** — le pool n'est pas le goulot, c'est même l'inverse.

### Bench 18 — Write concern + journal sweep

Hypothèse : `w=majority` + journal flush dominent les 25 ms par markDone.

| Write concern | Débit | Lat. lockNext | Lat. markDone |
|---|---:|---:|---:|
| w=majority, j=true (défaut) | 4 791 | 40 ms | 65 ms |
| w=majority, j=false | **925** ⚠️ | 424 ms | 436 ms |
| w=1, j=true | 4 681 | 44 ms | 68 ms |
| w=1, j=false | 6 267 | 11 ms | 14 ms |
| w=0 (unacknowledged) | 7 828 | 11 ms | 0,05 ms |

Trois découvertes :
1. `w=majority + j=false` = piège : bug single-node connu, ne JAMAIS utiliser
2. Le journal coûte ~30 % (4 681 → 6 267 sans journal)
3. L'acknowledge coûte ~20 % de plus (6 267 → 7 828 sans ACK)

Mais même en désactivant TOUT, on plafonne à 7 828 msg/s → **il y a encore un mur après**.

### Bench 19 — CPU split mongod vs JVM (docker stats + ProcessCpuLoad)

Hypothèse : c'est peut-être la JVM qui sature, pas MongoDB.
Résultat :

| | mongod CPU | JVM CPU | Sys CPU |
|---|---:|---:|---:|
| SORTED | 422 % (4.2 cores) | 31 % (0.3 core) | 574 % |
| BUCKETED | 393 % (3.9 cores) | 76 % (0.76 core) | 726 % |

JVM utilise moins d'un core. mongod tape ~4 cores… **mais le container Docker est limité à 4 CPUs**. mongod sature **sa limite container**.

### Bench 20 — CPU limit sweep (4 → 12 CPUs alloués au container)

Confirmation directe : si la limite container est le goulot, débloquer les CPUs débloque le débit.

| CPUs alloués | Débit | mongod CPU | Saturation |
|---:|---:|---:|---|
| 4 (initial) | 6 099 | 421 % | 🔥 saturé (105 %) |
| 6 | **8 529** | 496 % | ⚠️ presque (83 %) |
| 8 | 8 559 | 550 % | ✅ marge (69 %) |
| 10 | 8 659 | 624 % | ✅ marge (62 %) |
| 12 | 8 422 | 524 % | ✅ marge (44 %) |

**+40 % de 4 → 6 CPUs** (6 099 → 8 529 msg/s). Confirmation : mongod ÉTAIT bien CPU-bound à 4 CPUs.

**Mais** : à partir de 6 CPUs, plateau strict à ~8 500 msg/s. mongod refuse d'utiliser plus de 5-6 cores **même quand on lui en donne 12**. Un autre mur apparaît, probablement le **journal flush group commit** (~30 ms par batch limite le rate des transactions durables) ou l'**oplog write throughput** sur single-node RS.

### Bench 21 — Horizontal scaling (1 vs 2 mongods)

Hypothèse : si le bottleneck est interne par instance mongod, 2 mongods en parallèle devraient doubler le débit total (preuve par expérience que le bucketing prépare le sharding).

Setup : 2 containers mongo séparés (ports 27018 et 27019), 6 CPUs chacun, workers split 50/50.

| Scénario (200w total) | M1 | M2 | Total |
|---|---:|---:|---:|
| M1 seul 200w | 1 780 | — | 1 780 |
| M2 seul 200w | — | 1 773 | 1 773 |
| M1 + M2 (100w + 100w) | 905 | 904 | **1 808** |

**Scaling × 1.02 seulement.** Pas du tout linéaire.

Cause : Docker Desktop sur Mac tourne dans **une seule VM Linux**. Les deux containers se battent pour les CPUs de cette VM avant même que cgroup applique leurs limites individuelles. Plus la JVM des workers (1 core), plus l'OS. On dépasse les 14 cores physiques du Mac dès qu'on met deux mongods en concurrence.

→ **Le scaling horizontal ne peut PAS se démontrer expérimentalement sur 1 machine.** Il faut soit deux machines physiquement distinctes, soit un cluster cloud (sharded ou multi-cluster).

### Récapitulatif des suspects

| Hypothèse | Bench | Verdict | Coût mesuré |
|---|:---:|---|---|
| Tickets WT | 15 | ❌ Pas le goulot | 0 % |
| Connection pool | 17 | ❌ Default optimal | −22 % si on augmente |
| Write concern majority | 18 | ⚠️ Coût marginal | ~3 % |
| Journal flush | 18 | ✅ Coût réel | ~30 % |
| Acknowledge writes | 18 | ✅ Coût réel | ~20 % |
| **CPU mongod (4 cores cgroup)** | **20** | ✅ **Vrai goulot baseline** | **+40 % en débloquant** |
| CPU mongod (>6 cores) | 20 | ❌ Plateau strict | 0 % |
| RAM / cache WT | 16, 20 | ❌ Toujours marge | 0 % |

### Ce qui plafonne le BUCKETED single-node à ~8 500 msg/s

Après élimination, le mur résiduel est **probablement** :
- **Journal flush group commit** : limite physique du nombre de groupes durables par seconde
- **Oplog write throughput** : single-node RS écrit quand même dans oplog

C'est intrinsèque au moteur, pas tunable côté config. Le seul levier restant : **sharding horizontal**. Le bucket devient le shard key naturel — chaque shard est un mongod indépendant avec son propre journal et son propre oplog.

### Reproduire l'investigation

```bash
# Suite complète
mvn -B test-compile exec:java@bench -Dexec.args="duration-scaling worker-scaling ticket-sweep resource-monitor pool-size write-concern process-split cpu-limit horizontal-scaling"

# Un bench individuel
BENCH_SUFFIX=local-cpu-limit \
  DBQUEUE_TEST_MONGO_URI="mongodb://127.0.0.1:27018/?replicaSet=rs0" \
  mvn -B test-compile exec:java@bench -Dexec.args="cpu-limit"
```

Args supportés (ajoutés pour cette investigation) : `duration-scaling`, `worker-scaling`, `ticket-sweep`, `resource-monitor`, `pool-size`, `write-concern`, `process-split`, `cpu-limit`, `horizontal-scaling`.

Fichiers de résultats associés (un par bench) :
- `results-local-duration-scaling.{md,json}`
- `results-local-worker-scaling.{md,json}`
- `results-local-ticket-sweep.{md,json}`
- `results-local-resource-monitor.{md,json}`
- `results-local-pool-size.{md,json}`
- `results-local-write-concern.{md,json}`
- `results-local-process-split.{md,json}`
- `results-local-cpu-limit.{md,json}`
- `results-local-horizontal-scaling[-low].{md,json}`

---

## Investigation cloud : « est-ce qu'Atlas M30 plafonne au même endroit ? » (benchs 22–23)

### Mise en contexte

Toute l'investigation précédente (benchs 13–21) tournait en local : mongod dans Docker Desktop sur Mac, client + serveur sur la même machine, RTT ≈ 0. Verdict : **plafond ~8 500 msg/s** en BUCKETED single-node, mur résiduel = journal flush + oplog.

Question naturelle d'un reviewer hostile : *« vos chiffres locaux ne représentent pas la prod. En cloud cross-AZ, qu'est-ce que ça donne ? »* — d'où ces deux benchs sur Atlas M30 (GCP `europe-west9`, 3 nœuds primary+2 secondaries répartis sur 3 AZ, `w=majority`).

### Bench 22 — Atlas M30 BUCKETED à haute charge

BUCKETED K=32 · job 50 ms · 3 runs 10 s (médiane) · workers ∈ {100, 200, 500, 1000}.

| Workers | Débit Atlas | Débit local (Bench 14, 6 CPUs) | Ratio |
|--------:|-----------:|-------------------------------:|------:|
|     100 |       622 | 1 792 | ×0,35 |
|     200 |       847 | 3 184 | ×0,27 |
|     500 |       848 | 5 832 | ×0,15 |
|   1 000 |       852 | 8 473 | ×0,10 |

**Plateau strict à ~850 msg/s dès 200 workers.** Aucun gain entre 200 et 1 000 workers.

**Théorie du plafond — vérification arithmétique :**
- RTT mesuré client ↔ Atlas : **120 ms** (logs : `roundTripTimeNanos≈120 595 000`). Le laptop n'est pas peer GCP `europe-west9` — internet routing.
- Driver Java `maxPoolSize=100` (default, visible dans logs : `ConnectionPoolSettings{maxSize=100}`).
- Chaque op (findOneAndUpdate + RTT + write majority intra-AZ) ≈ **120 ms**.
- Capacité max = `100 conns / 0,120 s` = **833 ops/s**.
- **Observé : 847-852 msg/s.** ✅ Le pool driver × RTT explique 100 % du plafond.

Conclusion piégeuse : *ces 850 msg/s ne sont pas le plafond de l'M30*. C'est le plafond *« mon laptop à 120 ms d'Atlas avec pool=100 »*. En prod, app colocalisée GCP `europe-west9` (RTT 1-3 ms) + pool 500 → plafond probable 30 000 - 50 000 msg/s côté driver — et le vrai mur côté serveur sera ailleurs.

### Bench 23 — Atlas M30 metrics serverStatus à 500w

Pour valider que le plafond est bien **côté client** et pas côté Atlas, on sample `serverStatus` à 1 Hz pendant un run de 30 s BUCKETED 500w. Moyennes sur la fenêtre stable (t ∈ [5, 28 s]) :

| Métrique | Valeur | Lecture |
|---|---:|---|
| Débit | 985 msg/s | Confirme Bench 22 (variation run-to-run) |
| WT write tickets `out` / `available` | 0 / 0 | (Mongo 8 sur M30 expose ces compteurs sous un autre path — donnée non lisible mais aucun ticket out signalé ailleurs) |
| WT cache utilisé | 1 628 MB | sur ~7 500 MB max → **22 % d'usage** |
| Connections serveur `current` / `available` | 186 / 2 814 | **6 % d'usage** côté serveur |
| Réseau in / out | 1,7 / 3,8 MB/s | Charge réseau négligeable |
| writeConflicts Δ | 335 /s | Quelques conflits malgré K=32 (workers se télescopent au sein d'un même bucket) |
| mongod resident | 2 550 MB | OK |

**Verdict** : **mongod Atlas M30 s'ennuie**. Cache à 22 %, conn pool à 6 %, RAM stable, réseau quasi vide. Le serveur pourrait absorber 5-10× plus de charge. Le mur est **100 % côté client** (combinaison `pool=100 × RTT 120 ms`).

### Ce que ça apporte au talk

Slide de méta-message : « **vos benchs locaux mentent — même en cloud, où tourne le client compte plus que la taille du cluster** ». ×10 d'écart sur le même Atlas M30 selon que le client est sur la même VPC ou à 120 ms d'internet. Cohérent avec le récit principal du talk (« contre quoi tu mesures > comment tu mesures »).

### Reproduire

```bash
# Bench 22 — sweep workers BUCKETED
DBQUEUE_TEST_MONGO_URI="mongodb+srv://..." BENCH_SUFFIX=atlas-m30-high-load \
  mvn -B test-compile exec:java@bench -Dexec.args="atlas-high-load"

# Bench 23 — serverStatus sampling
DBQUEUE_TEST_MONGO_URI="mongodb+srv://..." BENCH_SUFFIX=atlas-m30-metrics \
  mvn -B test-compile exec:java@bench -Dexec.args="atlas-metrics"
```

Fichiers de résultats :
- `results-atlas-m30-high-load.{md,json}`
- `results-atlas-m30-metrics.{md,json}`

---

## Audit indexes — toutes les queries sont couvertes

### Inventaire (8 indexes définis + `_id_`)

| Nom | Clés | Options | Couvre |
|---|---|---|---|
| `idx_polling` | `{status:1, priority:-1, runAt:1}` | — | `lockNext`, `lockNextUnsorted` (sub-opt.), `lockNextBatch` step 1, `reserveBatch` |
| `idx_bucketed` | `{status:1, bucket:1, priority:-1, runAt:1}` | `sparse` | `lockNextBucketed` |
| `idx_zombies` | `{status:1, lockedAt:1}` | — | `reapZombies` |
| `idx_reserved` | `{status:1, workerId:1}` | `partial: status=LOCKED` | `claimReservedNext` |
| `idx_idempotency` | `{type:1, payload.productId:1}` | `unique, partial: status=PENDING` | unique check insert |
| `idx_status_type` *(nouveau)* | `{status:1, type:1}` | — | `countByStatus` |
| `idx_ttl` | `{completedAt:1}` | `expireAfter 7d` | auto-archivage |
| `idx_audit_product` | `{payload.productId:1, createdAt:-1}` | — | requêtes métier (hors hot path) |

### Vérification par `explain()` (Atlas M30)

| Méthode | Filtre / Sort | Plan winning |
|---|---|---|
| `lockNext` | `{status:PENDING, runAt≤now}` sort `{priority:-1, runAt:1}` | `LIMIT / FETCH / IXSCAN(idx_polling)` ✅ ESR parfait |
| `lockNextBucketed` | `{status, bucket, runAt}` sort idem | `LIMIT / FETCH / IXSCAN(idx_bucketed)` ✅ ESR parfait |
| `lockNextBatch` step 1 | idem + `projection({_id:1})` | `LIMIT / PROJECTION_SIMPLE / FETCH / IXSCAN(idx_polling)` ✅ |
| `lockNextBatch` step 3 | `{_id∈ids, workerId, status:LOCKED}` | `FETCH / IXSCAN(_id_)` ✅ (_id ∈ ids très sélectif) |
| `claimReservedNext` | `{status:LOCKED, workerId}` | `LIMIT / FETCH / IXSCAN(idx_reserved)` ✅ partial parfait |
| `reapZombies` | `{status:LOCKED, lockedAt<threshold}` | `FETCH / IXSCAN(idx_zombies)` ✅ |
| `countByStatus(type, status)` | `{type, status}` | `FETCH / IXSCAN(idx_status_type)` ✅ **après ajout** (avant : `idx_zombies` + FETCH chaque doc pour filtrer `type`) |
| Idempotency check (insert) | `{type, payload.productId, status:PENDING}` | `FETCH / IXSCAN(idx_idempotency)` ✅ |
| `markDone` / `markFailed` / `markForRetry` | `{_id}` | `_id_` ✅ |
| `findById` | `{_id}` | `_id_` ✅ |

**Aucun `COLLSCAN`, aucun `SORT` en mémoire sur le hot path.**

### L'ajout d'`idx_status_type` ne régresse aucune query

Vérifié par `explain()` après création : pour **toutes** les queries hot path, l'optimiseur évalue le nouvel index comme plan candidat puis le **rejette** au profit du plan déjà optimal (`+1 rejected` partout). Les `winningPlan` restent identiques.

### Notes design

- **`idx_polling` ESR strict** : `status` (E) → `priority` (S, DESC) → `runAt` (S puis R). Si on inverse le sort, MongoDB ajoute un `SORT` en mémoire — c'est documenté en commentaire dans le code.
- **`idx_bucketed` sparse** : n'indexe que les docs avec champ `bucket`. Permet d'avoir BUCKETED comme option de bench sans bloater l'index pour les jobs normaux. Si on voulait BUCKETED en prod, il faudrait initialiser `bucket` à chaque insert (ou retirer `sparse`).
- **`idx_idempotency` partial PENDING** : permet de réinsérer un job avec la même `(type, productId)` une fois le précédent DONE/FAILED. Subtile et bien posée.
- **`idx_reserved` partial LOCKED** : index minuscule (∝ N×W docs vs millions). Excellent.
- **`idx_status_type`** : ajouté pour couvrir `countByStatus`. N'est utilisé que par cette méthode (helper d'observabilité / tests). Coût d'écriture marginal : une seule clé `(status, type)` mise à jour par insert et par transition de statut.

### Le seul cas restant sub-optimal : `lockNextUnsorted` (Bench 7 uniquement)

Filtre `{status:PENDING, runAt≤now}` sans sort → l'optimiseur choisit `idx_zombies` (préfixe `status:1`, plus court que `idx_polling`). Conséquence : `runAt` est filtré post-FETCH, pas en range scan.

**Volontairement non corrigé.** Cette méthode existe uniquement pour mesurer le coût du sort dans Bench 7 ; forcer un `hint("idx_polling")` fausserait précisément ce que le bench cherche à mesurer.
