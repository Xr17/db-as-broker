# db-queue-poc

POC pédagogique : **utiliser MongoDB comme moteur de queue de tâches**, en remplacement de Kafka / RabbitMQ / Pub/Sub pour les cas d'usage métier classiques. Support du talk *« Et si votre base de données était le broker qu'il vous fallait ? »*.

Stack : Java 21 (records, virtual threads), Spring Boot 3.4, driver MongoDB sync **sans Spring Data** (pour voir les requêtes brutes), Micrometer + Prometheus, Testcontainers, JMH.

> **Disclaimer** — Ce projet est à des fins **pédagogiques uniquement**. Il illustre les mécanismes d'une queue pilotée par base de données mais n'est **pas production-ready** : pas de gestion des erreurs exhaustive, pas de hardening sécurité, pas de tests de charge à l'échelle, configuration simplifiée à dessein. Ne pas utiliser tel quel en production.

---

## Démarrage rapide

```bash
# Mongo en single-node replica set (transactions activées)
docker-compose up -d mongo

# Build + run
mvn -q package -DskipTests
java -jar target/db-queue-poc-0.1.0-SNAPSHOT.jar
```

App sur `http://localhost:8080`, MongoDB sur `127.0.0.1:27018` (port décalé pour éviter un conflit avec un mongod local sur 27017) :

- **Dashboard live** : `/` (vanilla JS, refresh toutes les secondes)
- **Snapshot JSON** : `/admin/metrics`
- **Prometheus** : `/actuator/prometheus`
- **DLQ** : `/admin/dlq?type=price_recompute`
- **Replay** : `POST /admin/replay?type=…&category=…&from=…&to=…`

Le script `scripts/demo.sh` enchaîne « up + build + injection + ouverture du dashboard ».

---

## Plan de démo live (5 minutes)

1. **Démarrer** : `./scripts/demo.sh`. Le dashboard s'ouvre, la queue se remplit, les workers la vident en direct.
2. **Montrer le polling atomique** (slide + mongosh) :
   ```javascript
   db.jobs.findOneAndUpdate(
     { status: "PENDING", runAt: { $lte: new Date() } },
     { $set: { status: "LOCKED", lockedAt: new Date(), workerId: "demo" } },
     { sort: { priority: -1, runAt: 1 }, returnNewDocument: true }
   )
   ```
3. **Montrer les indexes** :
   ```javascript
   db.jobs.getIndexes()
   ```
   Souligner l'unique partiel — l'idempotence pour 10 caractères de JSON.
4. **Forcer un FAILED** : modifier `dbqueue.simulation.failure-rate: 1.0` au démarrage, injecter 10 jobs, montrer la transition vers FAILED après 5 retries, montrer la stacktrace dans `db.jobs.find({status:"FAILED"})`.
5. **Replay chirurgical** : bouton « Replay FAILED » du dashboard. Une seule `updateMany`, pas de code, pas de pipeline ETL.

---

## Lancer les tests

```bash
# Unitaires purs (sans Mongo)
mvn test

# Intégration (`*IT`). Deux options :
#   a) Testcontainers — démarre un Mongo 7 jetable par classe (lent au 1er run)
mvn test -Dtest='*IT,*Test' -DfailIfNoTests=false

#   b) Sur le Mongo de docker-compose (plus rapide) — pose la variable d'env :
docker-compose up -d mongo
DBQUEUE_TEST_MONGO_URI="mongodb://127.0.0.1:27018/?replicaSet=rs0&w=majority" \
  mvn test -Dtest='*IT,*Test' -DfailIfNoTests=false
```

> **Docker Desktop ≥ 4.x sur Mac** : Testcontainers/docker-java 3.4.x peine à
> négocier l'API contre Docker engine 29 (min API 1.44). Préférer l'option (b)
> tant que ce n'est pas corrigé en amont.

Les tests d'intégration les plus parlants :

- `WorkerContentionIT` : **100 workers concurrents** sur 1000 jobs → exactement 1000 traitements, jamais plus.
- `TransactionRollbackIT` : un échec entre `orders.insert` et `jobs.insert` ne laisse aucun document.
- `IdempotencyIT` : l'index unique partiel bloque les doublons en PENDING uniquement.
- `ZombieReaperIT` : un worker qui crashe voit son job repris.

---

## Lancer les benchmarks

```bash
# Réutilise le Mongo de docker-compose (recommandé sur Docker Desktop 4.x)
docker-compose up -d mongo
DBQUEUE_TEST_MONGO_URI="mongodb://127.0.0.1:27018/?replicaSet=rs0&w=majority" \
  mvn test-compile exec:java@bench

# Sans la variable d'env, BenchmarkRunner démarre son propre Testcontainer Mongo.

# Un seul bench
mvn test-compile exec:java@bench -Dexec.args="throughput"
# Args supportés : throughput, contention, dualwrite, unique, large, contention-metrics,
#                  sort-cost, duration-sweep, polling-modes, bucket-sweep, bucketed-efficiency

# Bench 5 « grosse table » avec 10M de jobs (lent !)
mvn test-compile exec:java@bench -Dexec.args="large" -Dbench.large.size=10000000
```

Rapport généré : `talk-assets/benchmarks/results-latest.md` (versionné) + snapshot horodaté gitignored.

---

## Tableau récapitulatif

Deux environnements de mesure :
- **Local** : MacBook M-series, 14 CPU, Mongo 7 single-node RS dans Docker. Réseau ~1 ms.
- **Atlas M30** : 3 nœuds GCP europe-west9, 3 AZ, `w=majority`. Réseau cross-AZ ~25 ms RTT.

Méthodologie Atlas M30 (« robuste ») : warm-up 5 s jeté + 3 runs / palier, **médiane**, reset complet de la collection entre paliers.

Rapports complets : [results-latest.md](talk-assets/benchmarks/results-latest.md) (local) · [results-atlas-m30.md](talk-assets/benchmarks/results-atlas-m30.md) (Atlas).

| Bench | Mesure clé | Local | Atlas M30 |
|-------|-----------|------:|----------:|
| 1 — Throughput | msg/s à 100 workers (job 100 ms) | **895 msg/s** (90 % effic.) | **570 msg/s** (69 % effic.) |
| 2 — Contention | knee pratique (p99 ×2) | ~100 workers | **200 workers** |
| 2 — Contention | throughput plateau | 1486 msg/s | **668 msg/s** |
| 3 — Dual-write cost | latence moyenne enqueue (local) | insert **131 µs** · txn **201 µs** · 2 inserts hors-txn **271 µs** | non rebenché |
| 4 — Unique index | p99 d'un rejet `11000` sous 100 producteurs (local) | **15 ms** | non rebenché |
| 5 — Large table | débit avec 1M DONE en table (local) | **1616 msg/s** | non rebenché |
| 6 — Contention WT | retries WiredTiger / op à 100w (sleep nul) | **10/op** (throughput 5961 msg/s) | **5.6/op** (throughput 1001 msg/s) |
| 7 — Sort cost (backup) | Δ retries WiredTiger SORTED → UNSORTED (serveur) | contention exagérée (single-node) | **÷1,6 à 100w** — pas d'effet débit |
| 9 — Polling modes | Throughput BUCKETED(16) vs SORTED à 200w | non rebenché | **+51 %** (1202 vs 798 msg/s)¹ |
| 9 — Polling modes | Conflicts/op BUCKETED(16) vs SORTED à 200w | non rebenché | **÷5** (1.33 vs 6.44) |
| 9 — Polling modes | Throughput BATCH(10) vs SORTED à 200w | non rebenché | **-47 %** (426 vs 798) ⚠️ régression |
| 9 — Polling modes | Throughput RESERVED(10) vs SORTED à 200w | **+13 %** local (avec idx_reserved) | **-54 %** Atlas (RTT 2 RTT/job domine) |
| 10 — Bucket sweep | Gain max BUCKETED vs SORTED à 200w | non rebenché | **K=128 : ×2.61** (1563 vs 599 msg/s) |
| 10 — Bucket sweep | Sweet spot pratique | non rebenché | **K=32 : ×2.49** (95 % du gain max) |
| 10 — Bucket sweep | Conflicts/op à K=128 à 200w | non rebenché | **0.22** (÷27 vs SORTED — quasi zéro contention) |
| 11 — Bucketed efficiency | Throughput BUCKETED+fallback à 100w × 10ms | ×1.96 | **×2.18** (1162 vs 534 msg/s) |
| 11 — Bucketed efficiency | Throughput BUCKETED+fallback à 100w × 1ms | ×2.39 | **×1.65** (1295 vs 784 msg/s) |
| 11 — Bucketed efficiency 🥇 | **p99 BUCKETED vs SORTED à 100w × 10ms** | non mesuré | **÷3.6** (126 ms vs 454 ms) |
| 11 — Bucketed efficiency 🥇 | **p99 BUCKETED vs SORTED à 100w × 25ms** | non mesuré | **÷2.7** (130 ms vs 352 ms) |
| 11 — Bucketed efficiency | Seuil minimum pour activer BUCKETED | n/a | **~25 workers** (en dessous : neutre) |

¹ Variance inter-runs Atlas ~20-30 % sur les valeurs absolues. Les **ratios** mode/SORTED sont stables — préférez-les pour les slides.

**À retenir pour les slides :**

- **Le pattern scale en prod**. Atlas M30 tient un plateau **631-668 msg/s** entre 75 et 150 workers, p99 sous 700 ms. C'est le chiffre de référence à donner pour un déploiement réaliste.
- **Le knee se décale avec la latence réseau**. Local : ~100 workers. Atlas cross-AZ : ~200 workers. Logique — chaque worker reste bloqué plus longtemps sur le RTT, donc on peut en multiplier avant de saturer le `findOneAndUpdate`. **Règle de calibration : `workers ≈ throughput_cible × RTT_p50 / 1000`**.
- **L'idempotence par index unique partiel ne coûte que ~15 ms p99** sous contention extrême (mesuré en local — opération server-side, peu sensible à l'environnement).
- **La transaction Mongo (dual-write) coûte ~70 µs** par enqueue vs insert simple, soit **~50 %** d'overhead. Et — surprenant — **plus rapide** que deux inserts séparés hors-transaction (la session partagée pipeline mieux).
- **Une table de 1M DONE archivés ne dégrade le polling que de 35 %** vs collection vide — l'index `idx_polling` fait son travail.
- **Sort cost : non citable sur le débit.** Le « ×6 throughput sans sort » est un **artefact du single-node sans latence réseau** ; le run robuste Atlas M30 donne Δ ~0 % (−1,8 % à 100w). Seul effet qui généralise : le sort ~double les retries WiredTiger côté serveur (**÷1,6 à 100w** sur M30). Effet mineur, invisible côté app → **relégué en slide de backup**, jamais pitché comme un gain de débit.
- **🥇 BUCKETED est le pattern qui fait sauter le plateau.** Ajouter un champ `bucket = rand(0..K-1)` à l'enqueue + un index sparse `(status, bucket, priority, runAt)` permet à 16 top-docs de partager la contention au lieu d'un seul. À 200 workers sur Atlas M30 : **≈ 1.5× le débit et ÷5 de retries WT** vs SORTED. Trade-off : on perd l'ordre global strict (priorité respectée *au sein* d'un bucket seulement).
- **Contre-intuitif : BATCH n'est PAS magique.** On pourrait croire que locker 10 jobs en 1 appel divise la contention par 10. Sur Atlas, c'est l'inverse au-delà de 50 workers — la contention se déplace du top-1 vers le top-10 et empire. BATCH ne sert que pour amortir le RTT à petite échelle (≤10 workers) ou en multi-région.
- **RESERVED demande deux fixs, pas un.** L'audit du code a révélé que `claimReservedNext` faisait un scan partiel des LOCKED faute d'index dédié → ajout de `idx_reserved (status, workerId)` partial. **En local le fix donne +13 % de débit**, mais **sur Atlas cross-AZ l'amélioration disparaît dans le bruit** : le vrai goulot RESERVED n'est pas l'index, c'est sa structure 2 RTT par job (claim + markDone séquentiels) qui ne s'amortit pas. L'enseignement transversal : « tuner un pattern, c'est tuner *toute* la chaîne — l'index serveur ET le pattern d'accès client ».
- **🎯 Le K optimal pour BUCKETED est ~32.** Un sweep K ∈ {4, 16, 32, 64, 128} (Bench 10) montre que le gain throughput plafonne dès K=32 : on capture 95 % du gain max (×2.49 sur ×2.61). Au-delà, les conflicts/op continuent à baisser en 1/K (jusqu'à 0.22 retries/op à K=128, ÷27 vs SORTED) mais le débit ne suit plus — **on a éliminé la contention WT, c'est maintenant le primary qui sature** (CPU, replication oplog). Règle empirique : `K ≈ min(32, nb_workers / 5)`. Pour aller au-delà de ~1500 msg/s sur ce cluster, il faut **scaler l'instance** (M50, M60), pas augmenter K.
- **🎯 Le bucketing récupère l'efficacité en zone basse, mais ne franchit pas le plancher RTT.** Bench 11 croise SORTED vs BUCKETED(32)+fallback sur la matrice workers × job_duration : à 100 workers, BUCKETED gagne **+65 % à +218 % de débit jusqu'à 50 ms** (zone où SORTED s'écroule à 1-34 %). Au-delà de 100 ms, le gain converge vers 1.0× (la contention n'est plus le goulot). **Seuil d'activation prod : ≥25 workers** — en dessous, BUCKETED est neutre. **Plancher cross-AZ** : même avec BUCKETED, à 100w × 1 ms l'efficacité reste à 1 % — le RTT (~50 ms par cycle) noie tout job <50 ms. Sur Atlas multi-AZ, le pattern queue-on-DB exige des **jobs ≥50 ms** pour rester rentable.
- **🥇 BUCKETED divise la p99 par 2-4× à 100 workers — win-win confirmé (Bench 11 v2).** Tracking latence end-to-end : à 100w × 10 ms, SORTED p99 = 454 ms (45× la durée du job), BUCKETED p99 = 126 ms (12× la durée) → **÷3.6**. Même pattern à 1-50 ms : la p99 baisse de 2-4× **en plus** du gain de débit. Ce n'est pas un compromis « plus de débit mais p99 dégradée » — c'est une amélioration sur les deux axes simultanément. À faible workers (10w), BUCKETED reste neutre (pas de pénalité visible — sur Atlas le RTT dilue l'overhead du bucket-pick).

---

## Méthodologie et schémas

Pour comprendre comment le POC est structuré (injecteur / consommateur / reaper / contention sur le top-doc) et comment chaque bench mesure ce qu'il mesure, voir **[BENCHMARKS.md](BENCHMARKS.md)** — diagrammes mermaid et reco des benchs à mettre en slide.

## Architecture en une slide

```
                ┌──────────────────────────┐
                │   JobProducer            │
                │   • enqueue              │
                │   • enqueueWithOrder()   │  ──► transaction Mongo
                └────────────┬─────────────┘
                             │ insertOne
                             ▼
                ┌──────────────────────────┐
                │   collection: jobs       │
                │   indexes:               │
                │   • idx_polling          │
                │   • idx_zombies          │
                │   • idx_idempotency (★)  │
                │   • idx_ttl              │
                │   • idx_audit_product    │
                └────┬─────────────────┬───┘
       findOneAndUpdate                 updateMany (cron 30s)
                     │                 │
                     ▼                 ▼
            ┌──────────────┐   ┌──────────────┐
            │ JobWorker × N│   │ ZombieReaper │
            │ (virtual thr)│   │              │
            └──────────────┘   └──────────────┘
```

★ Index unique partiel — la clé de l'idempotence en deux lignes de config.

---

## Pourquoi pas Spring Data ?

Volontaire. Le talk consiste à montrer que **le pattern tient en 200 lignes de code lisible**. Une abstraction Repository transformerait `findOneAndUpdate` en `@Query` magique, et perdrait le public à la première slide. Tout ce qui passe au réseau passe par `JobRepository`, en clair.

## Pourquoi pas Quartz / Spring Batch / River ?

Idem. Si le framework gère le lock, le retry et la DLQ, le talk devient une revue de fonctionnalités d'outil et perd son intérêt structurel.

---

## Comparaison rapide : PostgreSQL en SKIP LOCKED

Voir [src/main/resources/postgres-skip-locked.sql](src/main/resources/postgres-skip-locked.sql) — équivalent strict, sert de slide de transition.
