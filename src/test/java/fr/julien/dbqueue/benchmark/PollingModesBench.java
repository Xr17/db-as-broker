package fr.julien.dbqueue.benchmark;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoDatabase;
import fr.julien.dbqueue.core.Job;
import fr.julien.dbqueue.core.JobRepository;
import org.bson.Document;
import org.bson.types.ObjectId;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Bench 9 — Comparaison de stratégies de polling alternatives.
 *
 * <p>On compare 4 modes pour répondre à la question « est-ce qu'on peut faire
 * mieux que {@code findOneAndUpdate} unitaire trié quand on est limité par la
 * contention WiredTiger sur le top-doc ? » :
 *
 * <ul>
 *   <li><b>SORTED</b> (baseline) : le pattern officiel du POC,
 *       {@code findOneAndUpdate} avec sort {@code priority desc, runAt asc}.
 *       Référence à battre.</li>
 *   <li><b>BATCH(10)</b> : {@code repo.lockNextBatch} — lock 10 jobs en 3 RTT,
 *       traitement en mémoire, puis {@code markDoneBatch} en 1 RTT. Amortit le
 *       coût réseau cross-AZ.</li>
 *   <li><b>RESERVED(10)</b> : {@code repo.reserveBatch} (1 updateMany sur 10 jobs),
 *       puis 10 {@code claimReservedNext} sans contention (filtrés par workerId).
 *       Le worker n'a qu'un seul point de contention (la réservation initiale)
 *       toutes les 10 itérations.</li>
 *   <li><b>BUCKETED(16)</b> : champ {@code bucket = random(0..15)} ajouté à
 *       l'enqueue, l'index {@code idx_bucketed} spread la contention sur 16
 *       top-docs. Worker pick un bucket au hasard à chaque poll.</li>
 * </ul>
 *
 * <p>Sleep nul (comme Bench 6/7) pour isoler l'overhead Mongo. Méthodo robuste :
 * warm-up jeté + N runs par cellule, médiane.
 */
public final class PollingModesBench {

    private static final int JOBS_PER_RUN = 50_000;
    private static final int[] WORKER_COUNTS = {10, 50, 100, 200};
    private static final int DURATION_SECONDS = 5;
    private static final int BATCH_SIZE = 10;
    /** Nombre de buckets pour le mode BUCKETED. Configurable via {@code -Dbench.buckets}. */
    private static final int BUCKETS = Integer.parseInt(System.getProperty("bench.buckets", "16"));

    public enum Mode { SORTED, BATCH, RESERVED, BUCKETED }

    public static BenchResult run(MongoClient client, MongoDatabase db) throws Exception {
        JobRepository repo = new JobRepository(db);
        int repeats = BenchSupport.repeats();

        // [mode][palier] → médiane
        double[][] throughput = new double[Mode.values().length][WORKER_COUNTS.length];
        double[][] confPerOp = new double[Mode.values().length][WORKER_COUNTS.length];

        for (int wIdx = 0; wIdx < WORKER_COUNTS.length; wIdx++) {
            int workers = WORKER_COUNTS[wIdx];
            BenchSupport.logStep("Bench9", wIdx, WORKER_COUNTS.length, workers);

            for (Mode mode : Mode.values()) {
                System.out.printf("    [mode %s]%n", mode);

                // Warm-up.
                preloadFor(db, repo, mode);
                BenchSupport.logRun(0, 1, "warm-up");
                runOne(db, repo, workers, mode, BenchSupport.warmupSeconds());

                // N runs mesurés.
                double[] tps = new double[repeats];
                double[] cpo = new double[repeats];
                for (int r = 0; r < repeats; r++) {
                    preloadFor(db, repo, mode);
                    BenchSupport.logRun(r, repeats, "run");
                    Result res = runOne(db, repo, workers, mode, DURATION_SECONDS);
                    tps[r] = res.throughput;
                    cpo[r] = res.confPerOp();
                }
                throughput[mode.ordinal()][wIdx] = BenchSupport.median(tps);
                confPerOp[mode.ordinal()][wIdx] = BenchSupport.median(cpo);

                if (mode != Mode.values()[Mode.values().length - 1]) {
                    BenchSupport.pauseBetweenSteps("avant mode suivant");
                }
            }

            if (wIdx < WORKER_COUNTS.length - 1) {
                BenchSupport.pauseBetweenSteps("avant palier suivant");
            }
        }

        return formatReport(throughput, confPerOp);
    }

    /** Construit la série JSON par palier workers, avec sous-maps par mode. */
    private static List<Map<String, Object>> buildSeries(double[][] throughput, double[][] confPerOp) {
        List<Map<String, Object>> series = new ArrayList<>(WORKER_COUNTS.length);
        for (int wIdx = 0; wIdx < WORKER_COUNTS.length; wIdx++) {
            Map<String, Object> tpMap = new LinkedHashMap<>();
            Map<String, Object> cpMap = new LinkedHashMap<>();
            tpMap.put("SORTED", throughput[Mode.SORTED.ordinal()][wIdx]);
            tpMap.put("BATCH_" + BATCH_SIZE, throughput[Mode.BATCH.ordinal()][wIdx]);
            tpMap.put("RESERVED_" + BATCH_SIZE, throughput[Mode.RESERVED.ordinal()][wIdx]);
            tpMap.put("BUCKETED_" + BUCKETS, throughput[Mode.BUCKETED.ordinal()][wIdx]);
            cpMap.put("SORTED", confPerOp[Mode.SORTED.ordinal()][wIdx]);
            cpMap.put("BATCH_" + BATCH_SIZE, confPerOp[Mode.BATCH.ordinal()][wIdx]);
            cpMap.put("RESERVED_" + BATCH_SIZE, confPerOp[Mode.RESERVED.ordinal()][wIdx]);
            cpMap.put("BUCKETED_" + BUCKETS, confPerOp[Mode.BUCKETED.ordinal()][wIdx]);

            Map<String, Object> point = new LinkedHashMap<>();
            point.put("workers", WORKER_COUNTS[wIdx]);
            point.put("throughput", tpMap);
            point.put("conflicts_per_op", cpMap);
            series.add(point);
        }
        return series;
    }

    /** Précharge la collection selon le mode (bucketed → preloadWithBuckets, sinon preload standard). */
    private static void preloadFor(MongoDatabase db, JobRepository repo, Mode mode) {
        BenchSupport.resetCollection(db, repo);
        if (mode == Mode.BUCKETED) {
            BenchSupport.preloadWithBuckets(repo, JOBS_PER_RUN, BUCKETS);
        } else {
            BenchSupport.preload(repo, JOBS_PER_RUN);
        }
    }

    private static Result runOne(MongoDatabase db, JobRepository repo, int workerCount,
                                  Mode mode, int durationSeconds) throws Exception {
        long writeConflictsBefore = readWriteConflicts(db);

        AtomicInteger processed = new AtomicInteger();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(durationSeconds);

        ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor();
        long start = System.nanoTime();

        for (int i = 0; i < workerCount; i++) {
            String workerId = "pm-" + mode.name() + "-" + i;
            pool.submit(() -> runWorker(repo, workerId, mode, deadline, processed));
        }

        pool.shutdown();
        pool.awaitTermination(durationSeconds + 10L, TimeUnit.SECONDS);

        long elapsedNs = System.nanoTime() - start;
        long writeConflictsAfter = readWriteConflicts(db);
        double throughput = processed.get() / (elapsedNs / 1e9);
        return new Result(throughput, writeConflictsAfter - writeConflictsBefore, processed.get());
    }

    /** Dispatch de la boucle worker selon le mode. Toute la logique mode-specific est ici. */
    private static void runWorker(JobRepository repo, String workerId, Mode mode,
                                   long deadline, AtomicInteger processed) {
        switch (mode) {
            case SORTED -> sortedLoop(repo, workerId, deadline, processed);
            case BATCH -> batchLoop(repo, workerId, deadline, processed);
            case RESERVED -> reservedLoop(repo, workerId, deadline, processed);
            case BUCKETED -> bucketedLoop(repo, workerId, deadline, processed);
        }
    }

    private static void sortedLoop(JobRepository repo, String workerId, long deadline, AtomicInteger processed) {
        int emptyStreak = 0;
        while (System.nanoTime() < deadline) {
            Optional<Job> locked = repo.lockNext(workerId, Instant.now());
            if (locked.isEmpty()) {
                if (++emptyStreak >= 200) return;
                continue;
            }
            emptyStreak = 0;
            repo.markDone(locked.get().id(), Instant.now());
            processed.incrementAndGet();
        }
    }

    private static void batchLoop(JobRepository repo, String workerId, long deadline, AtomicInteger processed) {
        int emptyStreak = 0;
        while (System.nanoTime() < deadline) {
            List<Job> jobs = repo.lockNextBatch(workerId, Instant.now(), BATCH_SIZE);
            if (jobs.isEmpty()) {
                if (++emptyStreak >= 200) return;
                continue;
            }
            emptyStreak = 0;
            // markDoneBatch — un seul RTT pour fermer les N jobs.
            List<ObjectId> ids = jobs.stream().map(Job::id).toList();
            repo.markDoneBatch(ids, Instant.now());
            processed.addAndGet(jobs.size());
        }
    }

    private static void reservedLoop(JobRepository repo, String workerId, long deadline, AtomicInteger processed) {
        int emptyStreak = 0;
        int reservedRemaining = 0;
        while (System.nanoTime() < deadline) {
            if (reservedRemaining == 0) {
                // Phase 1 : réservation.
                reservedRemaining = repo.reserveBatch(workerId, Instant.now(), BATCH_SIZE);
                if (reservedRemaining == 0) {
                    if (++emptyStreak >= 200) return;
                    continue;
                }
                emptyStreak = 0;
            }
            // Phase 2 : claim sans contention (find, pas findOneAndUpdate).
            Optional<Job> claim = repo.claimReservedNext(workerId);
            if (claim.isEmpty()) {
                // Anomalie : on devrait avoir des reserved. On recommence un cycle.
                reservedRemaining = 0;
                continue;
            }
            repo.markDone(claim.get().id(), Instant.now());
            reservedRemaining--;
            processed.incrementAndGet();
        }
    }

    private static void bucketedLoop(JobRepository repo, String workerId, long deadline, AtomicInteger processed) {
        int emptyStreak = 0;
        while (System.nanoTime() < deadline) {
            int bucket = ThreadLocalRandom.current().nextInt(BUCKETS);
            Optional<Job> locked = repo.lockNextBucketed(workerId, Instant.now(), bucket);
            if (locked.isEmpty()) {
                // En bucketed, un bucket peut être vide alors que d'autres ne le sont pas
                // — on tolère plus de vides avant d'abandonner (BUCKETS × 50).
                if (++emptyStreak >= BUCKETS * 50) return;
                continue;
            }
            emptyStreak = 0;
            repo.markDone(locked.get().id(), Instant.now());
            processed.incrementAndGet();
        }
    }

    private static long readWriteConflicts(MongoDatabase db) {
        Document status = db.runCommand(new Document("serverStatus", 1));
        Document metrics = status.get("metrics", Document.class);
        if (metrics == null) return 0;
        Document operation = metrics.get("operation", Document.class);
        if (operation == null) return 0;
        Number n = (Number) operation.get("writeConflicts");
        return n == null ? 0 : n.longValue();
    }

    private static BenchResult formatReport(double[][] throughput, double[][] confPerOp) {
        StringBuilder md = new StringBuilder();
        md.append(JOBS_PER_RUN).append(" jobs préchargés par cellule. ")
          .append("Durée = ").append(DURATION_SECONDS).append("s, sleep nul. ")
          .append("Warm-up ").append(BenchSupport.warmupSeconds()).append("s puis ")
          .append(BenchSupport.repeats()).append(" runs / cellule, **médiane**.\n\n");
        md.append("Modes comparés (cf. javadoc {@link PollingModesBench}) :\n");
        md.append("- **SORTED** : baseline, `findOneAndUpdate` trié unitaire.\n");
        md.append("- **BATCH(").append(BATCH_SIZE).append(")** : `lockNextBatch` (3 RTT) + `markDoneBatch` (1 RTT) pour ").append(BATCH_SIZE).append(" jobs.\n");
        md.append("- **RESERVED(").append(BATCH_SIZE).append(")** : `reserveBatch` (1 updateMany) puis ").append(BATCH_SIZE).append(" `claimReservedNext` sans contention.\n");
        md.append("- **BUCKETED(").append(BUCKETS).append(")** : champ `bucket = rand(0..").append(BUCKETS - 1).append(")` à l'enqueue, polling restreint à un bucket aléatoire.\n\n");

        // ─── Throughput ───
        md.append("### Throughput (msg/s)\n\n");
        md.append("| Workers | SORTED | BATCH(").append(BATCH_SIZE).append(") | RESERVED(").append(BATCH_SIZE).append(") | BUCKETED(").append(BUCKETS).append(") | Meilleur Δ vs SORTED |\n");
        md.append("|--------:|-------:|--------:|----------:|----------:|---------------------:|\n");
        for (int wIdx = 0; wIdx < WORKER_COUNTS.length; wIdx++) {
            double sortedTp = throughput[Mode.SORTED.ordinal()][wIdx];
            double batchTp = throughput[Mode.BATCH.ordinal()][wIdx];
            double resTp = throughput[Mode.RESERVED.ordinal()][wIdx];
            double bktTp = throughput[Mode.BUCKETED.ordinal()][wIdx];
            double bestOther = Math.max(batchTp, Math.max(resTp, bktTp));
            double deltaPct = sortedTp == 0 ? 0 : (bestOther - sortedTp) / sortedTp * 100;
            String winner = bestOther == batchTp ? "BATCH" : bestOther == resTp ? "RESERVED" : "BUCKETED";
            md.append(String.format("| %d | %.0f | %.0f | %.0f | %.0f | %+.1f%% (%s) |%n",
                WORKER_COUNTS[wIdx], sortedTp, batchTp, resTp, bktTp, deltaPct, winner));
        }
        md.append("\n");

        double tpMax = 0;
        for (double[] arr : throughput) for (double v : arr) if (v > tpMax) tpMax = v;
        md.append(MermaidChart.multiLine(
            "Bench 9 — Throughput (msg/s) par mode",
            "Workers", WORKER_COUNTS, "msg/s", tpMax * 1.1,
            seriesMap(throughput)));
        md.append("\n");

        // ─── Conflicts/op ───
        md.append("### Retries WiredTiger / op réussie\n\n");
        md.append("| Workers | SORTED | BATCH(").append(BATCH_SIZE).append(") | RESERVED(").append(BATCH_SIZE).append(") | BUCKETED(").append(BUCKETS).append(") |\n");
        md.append("|--------:|-------:|--------:|----------:|----------:|\n");
        for (int wIdx = 0; wIdx < WORKER_COUNTS.length; wIdx++) {
            md.append(String.format("| %d | %.2f | %.2f | %.2f | %.2f |%n",
                WORKER_COUNTS[wIdx],
                confPerOp[Mode.SORTED.ordinal()][wIdx],
                confPerOp[Mode.BATCH.ordinal()][wIdx],
                confPerOp[Mode.RESERVED.ordinal()][wIdx],
                confPerOp[Mode.BUCKETED.ordinal()][wIdx]));
        }
        md.append("\n");

        double cMax = 0;
        for (double[] arr : confPerOp) for (double v : arr) if (v > cMax) cMax = v;
        md.append(MermaidChart.multiLine(
            "Bench 9 — Retries WiredTiger / op par mode",
            "Workers", WORKER_COUNTS, "conflicts/op", Math.max(cMax * 1.1, 1),
            seriesMap(confPerOp)));
        md.append("\n");

        md.append("**Lecture :**\n");
        md.append("- _BATCH vs SORTED_ : un gain franc signifie que le RTT était le goulot d'étranglement. Sur Atlas cross-AZ, on s'attend à un gros ×N. En local (RTT ~1ms), le gain est marginal.\n");
        md.append("- _RESERVED vs BATCH_ : même opération Mongo upfront, mais N markDone individuels au lieu d'un. RESERVED doit être proche de BATCH sur l'amortissement RTT côté lock, légèrement en dessous sur le côté completion.\n");
        md.append("- _BUCKETED vs SORTED_ : divise les writeConflicts WT par ~K théorique. Si la courbe conflicts/op s'écroule sans gain de throughput, c'est que le réseau est devenu le goulot (pas la contention WT). Si throughput suit, on a gagné sur les deux fronts.\n");

        Map<String, Object> params = new LinkedHashMap<>();
        params.put("jobs_per_run", JOBS_PER_RUN);
        params.put("duration_sec", DURATION_SECONDS);
        params.put("batch_size", BATCH_SIZE);
        params.put("buckets", BUCKETS);
        params.put("sleep", "none");
        params.put("warmup_sec", BenchSupport.warmupSeconds());
        params.put("repeats", BenchSupport.repeats());
        return BenchResult.of(md.toString(),
            "name", "Polling modes (SORTED / BATCH / RESERVED / BUCKETED)",
            "params", params,
            "series", buildSeries(throughput, confPerOp));
    }

    private record Result(double throughput, long writeConflictsDelta, int processed) {
        double confPerOp() {
            return processed == 0 ? 0 : (double) writeConflictsDelta / processed;
        }
    }

    /** Construit la Map nom→série attendue par MermaidChart.multiLine. Ordre = ordre de Mode.values(). */
    private static Map<String, double[]> seriesMap(double[][] data) {
        Map<String, double[]> m = new LinkedHashMap<>();
        m.put("SORTED", data[Mode.SORTED.ordinal()]);
        m.put("BATCH(" + BATCH_SIZE + ")", data[Mode.BATCH.ordinal()]);
        m.put("RESERVED(" + BATCH_SIZE + ")", data[Mode.RESERVED.ordinal()]);
        m.put("BUCKETED(" + BUCKETS + ")", data[Mode.BUCKETED.ordinal()]);
        return m;
    }
}
