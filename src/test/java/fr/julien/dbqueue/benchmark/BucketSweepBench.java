package fr.julien.dbqueue.benchmark;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoDatabase;
import fr.julien.dbqueue.core.Job;
import fr.julien.dbqueue.core.JobRepository;
import org.bson.Document;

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
 * Bench 10 — Sweep du nombre de buckets sur le mode BUCKETED.
 *
 * <p>Objectif : identifier la courbe de gain K → throughput et K → conflicts/op.
 * Le Bench 9 a montré que BUCKETED(16) bat SORTED, mais à partir de quelle valeur
 * de K le gain marginal s'épuise ?
 *
 * <p>Modes comparés dans un <b>même run</b> (pour éviter la variance inter-runs
 * Atlas sur la baseline SORTED) :
 * <ul>
 *   <li><b>SORTED</b> (baseline) : référence, équivalent à K=1.</li>
 *   <li><b>BUCKETED(K)</b> pour K ∈ {4, 16, 32, 64, 128} : 5 points de mesure
 *       pour tracer la courbe.</li>
 * </ul>
 *
 * <p>Méthodo identique au Bench 9 : warm-up jeté + 3 runs / cellule, médiane,
 * reset complet de la collection entre cellules. Sleep nul pour isoler
 * l'overhead Mongo.
 */
public final class BucketSweepBench {

    private static final int JOBS_PER_RUN = 50_000;
    private static final int[] WORKER_COUNTS = {10, 50, 100, 200};
    private static final int[] BUCKET_VALUES = {4, 16, 32, 64, 128};
    private static final int DURATION_SECONDS = 5;

    public static BenchResult run(MongoClient client, MongoDatabase db) throws Exception {
        JobRepository repo = new JobRepository(db);
        int repeats = BenchSupport.repeats();

        // Stockage des résultats : [config][palier] où config = 0 (SORTED) puis 1..N (BUCKETED par K).
        int configCount = 1 + BUCKET_VALUES.length;
        double[][] throughput = new double[configCount][WORKER_COUNTS.length];
        double[][] confPerOp = new double[configCount][WORKER_COUNTS.length];

        for (int wIdx = 0; wIdx < WORKER_COUNTS.length; wIdx++) {
            int workers = WORKER_COUNTS[wIdx];
            BenchSupport.logStep("Bench10", wIdx, WORKER_COUNTS.length, workers);

            // ─── SORTED (baseline, K=1) ───
            System.out.printf("    [config SORTED (K=1)]%n");
            runConfigInto(db, repo, workers, -1, throughput, confPerOp, 0, wIdx, repeats);

            // ─── BUCKETED pour chaque K ───
            for (int kIdx = 0; kIdx < BUCKET_VALUES.length; kIdx++) {
                int k = BUCKET_VALUES[kIdx];
                BenchSupport.pauseBetweenSteps("avant config suivante");
                System.out.printf("    [config BUCKETED(K=%d)]%n", k);
                runConfigInto(db, repo, workers, k, throughput, confPerOp, 1 + kIdx, wIdx, repeats);
            }

            if (wIdx < WORKER_COUNTS.length - 1) {
                BenchSupport.pauseBetweenSteps("avant palier suivant");
            }
        }

        return formatReport(throughput, confPerOp);
    }

    /** Lance warm-up + N runs et stocke médiane dans throughput[configIdx][wIdx], confPerOp[configIdx][wIdx]. */
    private static void runConfigInto(MongoDatabase db, JobRepository repo, int workers,
                                       int bucketsCount, double[][] throughput, double[][] confPerOp,
                                       int configIdx, int wIdx, int repeats) throws Exception {
        // Warm-up.
        preloadFor(db, repo, bucketsCount);
        BenchSupport.logRun(0, 1, "warm-up");
        runOne(db, repo, workers, bucketsCount, BenchSupport.warmupSeconds());

        // N runs.
        double[] tps = new double[repeats];
        double[] cpo = new double[repeats];
        for (int r = 0; r < repeats; r++) {
            preloadFor(db, repo, bucketsCount);
            BenchSupport.logRun(r, repeats, "run");
            Result res = runOne(db, repo, workers, bucketsCount, DURATION_SECONDS);
            tps[r] = res.throughput;
            cpo[r] = res.confPerOp();
        }
        throughput[configIdx][wIdx] = BenchSupport.median(tps);
        confPerOp[configIdx][wIdx] = BenchSupport.median(cpo);
    }

    /**
     * Précharge la collection. {@code bucketsCount == -1} → mode SORTED (pas de bucket).
     * Sinon → preloadWithBuckets pour la valeur de K.
     */
    private static void preloadFor(MongoDatabase db, JobRepository repo, int bucketsCount) {
        BenchSupport.resetCollection(db, repo);
        if (bucketsCount <= 0) {
            BenchSupport.preload(repo, JOBS_PER_RUN);
        } else {
            BenchSupport.preloadWithBuckets(repo, JOBS_PER_RUN, bucketsCount);
        }
    }

    private static Result runOne(MongoDatabase db, JobRepository repo, int workerCount,
                                  int bucketsCount, int durationSeconds) throws Exception {
        long writeConflictsBefore = readWriteConflicts(db);

        AtomicInteger processed = new AtomicInteger();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(durationSeconds);

        ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor();
        long start = System.nanoTime();

        for (int i = 0; i < workerCount; i++) {
            String workerId = "bsw-" + (bucketsCount > 0 ? "K" + bucketsCount : "SORTED") + "-" + i;
            pool.submit(() -> {
                if (bucketsCount <= 0) {
                    sortedLoop(repo, workerId, deadline, processed);
                } else {
                    bucketedLoop(repo, workerId, deadline, processed, bucketsCount);
                }
            });
        }

        pool.shutdown();
        pool.awaitTermination(durationSeconds + 10L, TimeUnit.SECONDS);

        long elapsedNs = System.nanoTime() - start;
        long writeConflictsAfter = readWriteConflicts(db);
        double throughput = processed.get() / (elapsedNs / 1e9);
        return new Result(throughput, writeConflictsAfter - writeConflictsBefore, processed.get());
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

    private static void bucketedLoop(JobRepository repo, String workerId, long deadline,
                                      AtomicInteger processed, int bucketsCount) {
        int emptyStreak = 0;
        while (System.nanoTime() < deadline) {
            int bucket = ThreadLocalRandom.current().nextInt(bucketsCount);
            Optional<Job> locked = repo.lockNextBucketed(workerId, Instant.now(), bucket);
            if (locked.isEmpty()) {
                // Tolérance d'empties proportionnelle à K (plus K est grand, plus on tombe
                // sur un bucket vide alors que d'autres ne le sont pas).
                if (++emptyStreak >= bucketsCount * 50) return;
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
        md.append("Sweep du nombre de buckets pour identifier le point d'inflexion du gain. ");
        md.append("SORTED inclus en baseline (équivalent à K=1).\n\n");

        // ─── Throughput ───
        md.append("### Throughput (msg/s)\n\n");
        md.append("| Workers | SORTED | K=4 | K=16 | K=32 | K=64 | K=128 | Meilleur K | Δ% vs SORTED |\n");
        md.append("|--------:|-------:|----:|-----:|-----:|-----:|------:|:----------:|-------------:|\n");
        for (int wIdx = 0; wIdx < WORKER_COUNTS.length; wIdx++) {
            double sortedTp = throughput[0][wIdx];
            int bestK = -1;
            double bestTp = sortedTp;
            for (int kIdx = 0; kIdx < BUCKET_VALUES.length; kIdx++) {
                double tp = throughput[1 + kIdx][wIdx];
                if (tp > bestTp) { bestTp = tp; bestK = BUCKET_VALUES[kIdx]; }
            }
            double deltaPct = sortedTp == 0 ? 0 : (bestTp - sortedTp) / sortedTp * 100;
            md.append(String.format("| %d | %.0f | %.0f | %.0f | %.0f | %.0f | %.0f | K=%d | %+.1f%% |%n",
                WORKER_COUNTS[wIdx], sortedTp,
                throughput[1][wIdx], throughput[2][wIdx], throughput[3][wIdx],
                throughput[4][wIdx], throughput[5][wIdx],
                bestK > 0 ? bestK : 1, deltaPct));
        }
        md.append("\n");

        double tpMax = 0;
        for (double[] arr : throughput) for (double v : arr) if (v > tpMax) tpMax = v;
        md.append(MermaidChart.multiLine(
            "Bench 10 — Throughput (msg/s) par K",
            "Workers", WORKER_COUNTS, "msg/s", tpMax * 1.1,
            tpSeriesMap(throughput)));
        md.append("\n");

        // ─── Conflicts/op ───
        md.append("### Retries WiredTiger / op réussie\n\n");
        md.append("| Workers | SORTED | K=4 | K=16 | K=32 | K=64 | K=128 |\n");
        md.append("|--------:|-------:|----:|-----:|-----:|-----:|------:|\n");
        for (int wIdx = 0; wIdx < WORKER_COUNTS.length; wIdx++) {
            md.append(String.format("| %d | %.2f | %.2f | %.2f | %.2f | %.2f | %.2f |%n",
                WORKER_COUNTS[wIdx],
                confPerOp[0][wIdx], confPerOp[1][wIdx], confPerOp[2][wIdx],
                confPerOp[3][wIdx], confPerOp[4][wIdx], confPerOp[5][wIdx]));
        }
        md.append("\n");

        double cMax = 0;
        for (double[] arr : confPerOp) for (double v : arr) if (v > cMax) cMax = v;
        md.append(MermaidChart.multiLine(
            "Bench 10 — Retries WiredTiger / op par K",
            "Workers", WORKER_COUNTS, "conflicts/op", Math.max(cMax * 1.1, 1),
            confSeriesMap(confPerOp)));
        md.append("\n");

        // ─── Ratio analysis ───
        md.append("### Ratio BUCKETED(K) / SORTED (apples-to-apples du même run)\n\n");
        md.append("| Workers | K=4 | K=16 | K=32 | K=64 | K=128 |\n");
        md.append("|--------:|----:|-----:|-----:|-----:|------:|\n");
        for (int wIdx = 0; wIdx < WORKER_COUNTS.length; wIdx++) {
            double s = throughput[0][wIdx];
            md.append(String.format("| %d | %.2f× | %.2f× | %.2f× | %.2f× | %.2f× |%n",
                WORKER_COUNTS[wIdx],
                s > 0 ? throughput[1][wIdx] / s : 0,
                s > 0 ? throughput[2][wIdx] / s : 0,
                s > 0 ? throughput[3][wIdx] / s : 0,
                s > 0 ? throughput[4][wIdx] / s : 0,
                s > 0 ? throughput[5][wIdx] / s : 0));
        }
        md.append("\n");

        md.append("### Lecture\n");
        md.append("- _Conflicts/op_ doit suivre le théorique en 1/K (avec workers distribués uniformément sur K buckets, ");
        md.append("la contention par top-doc baisse en 1/K).\n");
        md.append("- _Throughput_ scale jusqu'à un point d'inflexion : au-delà, la contention WT n'est plus le goulot et ");
        md.append("d'autres limites prennent le relais (CPU primary, replication w=majority, network).\n");
        md.append("- Le K optimal pratique = `nb_workers / 5 à 10`. Au-delà, on paie un index plus gros pour zéro gain.\n");

        // ─── JSON data ───
        List<Map<String, Object>> series = new ArrayList<>(WORKER_COUNTS.length);
        for (int wIdx = 0; wIdx < WORKER_COUNTS.length; wIdx++) {
            Map<String, Object> tpMap = new LinkedHashMap<>();
            Map<String, Object> cpMap = new LinkedHashMap<>();
            tpMap.put("SORTED", throughput[0][wIdx]);
            cpMap.put("SORTED", confPerOp[0][wIdx]);
            for (int kIdx = 0; kIdx < BUCKET_VALUES.length; kIdx++) {
                String key = "K_" + BUCKET_VALUES[kIdx];
                tpMap.put(key, throughput[1 + kIdx][wIdx]);
                cpMap.put(key, confPerOp[1 + kIdx][wIdx]);
            }
            Map<String, Object> point = new LinkedHashMap<>();
            point.put("workers", WORKER_COUNTS[wIdx]);
            point.put("throughput", tpMap);
            point.put("conflicts_per_op", cpMap);
            series.add(point);
        }

        Map<String, Object> params = new LinkedHashMap<>();
        params.put("jobs_per_run", JOBS_PER_RUN);
        params.put("duration_sec", DURATION_SECONDS);
        List<Integer> bucketValues = new ArrayList<>();
        for (int k : BUCKET_VALUES) bucketValues.add(k);
        params.put("bucket_values", bucketValues);
        params.put("sleep", "none");
        params.put("warmup_sec", BenchSupport.warmupSeconds());
        params.put("repeats", BenchSupport.repeats());
        return BenchResult.of(md.toString(),
            "name", "Bucket sweep (K ∈ {4, 16, 32, 64, 128})",
            "params", params,
            "series", series);
    }

    private static Map<String, double[]> tpSeriesMap(double[][] data) {
        Map<String, double[]> m = new LinkedHashMap<>();
        m.put("SORTED", data[0]);
        for (int i = 0; i < BUCKET_VALUES.length; i++) {
            m.put("K=" + BUCKET_VALUES[i], data[1 + i]);
        }
        return m;
    }

    private static Map<String, double[]> confSeriesMap(double[][] data) {
        return tpSeriesMap(data); // même structure, même clés
    }

    private record Result(double throughput, long writeConflictsDelta, int processed) {
        double confPerOp() {
            return processed == 0 ? 0 : (double) writeConflictsDelta / processed;
        }
    }
}
