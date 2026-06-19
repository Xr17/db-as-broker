package fr.julien.dbqueue.benchmark;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoDatabase;
import fr.julien.dbqueue.core.Job;
import fr.julien.dbqueue.core.JobRepository;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Bench 1b — Scaling throughput jusqu'à 300 workers, comparant <b>sans bucket</b>
 * vs <b>avec bucket</b> (K=32 + fallback no-bucket après 2 misses).
 *
 * <p>Diffère du {@link ThroughputBench} originel sur trois points :
 * <ul>
 *   <li>Workers pousés jusqu'à 300 pour franchir le knee (cf bench 2).</li>
 *   <li>Job duration = 50 ms (réaliste sans noyer la mécanique de queue).</li>
 *   <li>Deux modes en parallèle : NO_BUCKET (lockNext trié) et BUCKETED (lockNextBucketed
 *       avec K=32 et fallback no-bucket).</li>
 * </ul>
 *
 * <p>Le mode BUCKETED <b>conserve le tri par priority/runAt</b> à l'intérieur du
 * bucket — ce n'est pas un trade-off contre l'ordre, c'est un trade-off de
 * <em>partage de surface de contention</em>.
 *
 * <p>Sortie destinée à un graph « théorique vs sans-bucket vs avec-bucket ».
 */
public final class ThroughputScalingBench {

    /** Configurable via -Dbench.scaling.workers (CSV). Default {1,10,25,50,100,150,200,250,300}. */
    private static final int[] WORKER_COUNTS = parseWorkerList(
        System.getProperty("bench.scaling.workers", "1,10,25,50,100,150,200,250,300"));
    /** Configurable via -Dbench.scaling.processingMs. Default 50. */
    private static final long PROCESSING_MS = Long.parseLong(
        System.getProperty("bench.scaling.processingMs", "50"));
    private static final int RUN_DURATION_SEC = 12;
    private static final int BUCKETS_K = 32;
    /** Cap pour le mode ADAPTIVE pour éviter de créer trop de top-docs vides. */
    private static final int ADAPTIVE_K_MAX = 1024;
    private static final int MAX_WORKERS = maxOf(WORKER_COUNTS);
    /** Pré-charge dimensionnée pour ne pas drainer : max(80k, workers_max × theoretical_per_worker × run_sec × 1.2). */
    private static final int PRELOAD = Math.max(80_000,
        (int) (MAX_WORKERS * (1000.0 / Math.max(1, PROCESSING_MS)) * RUN_DURATION_SEC * 1.2));

    private static int[] parseWorkerList(String csv) {
        String[] parts = csv.split(",");
        int[] out = new int[parts.length];
        for (int i = 0; i < parts.length; i++) out[i] = Integer.parseInt(parts[i].trim());
        return out;
    }
    private static int maxOf(int[] a) { int m = 0; for (int v : a) if (v > m) m = v; return m; }

    public enum Mode { NO_BUCKET, BUCKETED, ADAPTIVE_BUCKETED }

    /** Sélectionner les modes à exécuter via -Dbench.scaling.modes=NO_BUCKET,ADAPTIVE_BUCKETED. */
    private static final java.util.Set<Mode> SELECTED_MODES = parseModes(
        System.getProperty("bench.scaling.modes", "NO_BUCKET,BUCKETED,ADAPTIVE_BUCKETED"));

    private static java.util.Set<Mode> parseModes(String csv) {
        java.util.Set<Mode> out = new java.util.LinkedHashSet<>();
        for (String s : csv.split(",")) out.add(Mode.valueOf(s.trim()));
        return out;
    }

    /** K à utiliser pour ce mode à ce niveau de workers. */
    private static int kForCell(Mode mode, int workers) {
        if (mode == Mode.ADAPTIVE_BUCKETED) {
            return Math.min(ADAPTIVE_K_MAX, Math.max(BUCKETS_K, workers / 5));
        }
        return BUCKETS_K;
    }

    /** Clé de sortie JSON. */
    private static String modeKey(Mode mode) {
        if (mode == Mode.NO_BUCKET) return "NO_BUCKET";
        if (mode == Mode.BUCKETED) return "BUCKETED_" + BUCKETS_K;
        return "BUCKETED_ADAPTIVE"; // K varie par palier — stocké séparément dans bucket_k
    }

    public static BenchResult run(MongoClient client, MongoDatabase db) throws Exception {
        JobRepository repo = new JobRepository(db);
        int repeats = BenchSupport.repeats();

        // throughput[mode][wIdx], p99[mode][wIdx]
        double[][] throughput = new double[Mode.values().length][WORKER_COUNTS.length];
        long[][] p99 = new long[Mode.values().length][WORKER_COUNTS.length];
        long[][] p50 = new long[Mode.values().length][WORKER_COUNTS.length];
        int[][] kUsed = new int[Mode.values().length][WORKER_COUNTS.length];

        StringBuilder md = new StringBuilder();
        md.append("Préchargement : ").append(PRELOAD).append(" jobs PENDING (avec champ `bucket` pour les modes bucketed). ")
          .append("Traitement simulé : ").append(PROCESSING_MS).append(" ms (sleep). ")
          .append("Run = ").append(RUN_DURATION_SEC).append(" s × ").append(repeats).append(" répétitions (médiane), ")
          .append("warm-up ").append(BenchSupport.warmupSeconds()).append(" s par cellule.\n\n")
          .append("**Théorique** = `workers × ").append(1000 / PROCESSING_MS).append("` msg/s ")
          .append("(durée job ").append(PROCESSING_MS).append(" ms).\n")
          .append("**Modes sélectionnés** : ").append(SELECTED_MODES).append("\n")
          .append("**ADAPTIVE_BUCKETED** : K = min(").append(ADAPTIVE_K_MAX).append(", max(")
          .append(BUCKETS_K).append(", workers/5)) — on aligne le nombre de buckets sur la concurrence.\n\n");

        for (Mode mode : Mode.values()) {
            if (!SELECTED_MODES.contains(mode)) continue;
            md.append("### Mode `").append(mode.name()).append("`\n\n");
            md.append("| Workers | K | Throughput (msg/s) | Théorique | Efficacité | p50 (ms) | p99 (ms) |\n");
            md.append("|--------:|--:|-------------------:|----------:|-----------:|---------:|---------:|\n");

            for (int i = 0; i < WORKER_COUNTS.length; i++) {
                int w = WORKER_COUNTS[i];
                int k = kForCell(mode, w);
                kUsed[mode.ordinal()][i] = k;
                BenchSupport.logStep("Bench1b-" + mode + "(K=" + k + ")", i, WORKER_COUNTS.length, w);

                // Warm-up
                BenchSupport.resetCollection(db, repo);
                preload(repo, PRELOAD, mode, k);
                BenchSupport.logRun(0, 1, "warm-up");
                runOne(repo, w, BenchSupport.warmupSeconds(), mode, k);

                double[] tps = new double[repeats];
                long[] p99sArr = new long[repeats];
                long[] p50sArr = new long[repeats];
                for (int r = 0; r < repeats; r++) {
                    BenchSupport.resetCollection(db, repo);
                    preload(repo, PRELOAD, mode, k);
                    BenchSupport.logRun(r, repeats, "run");
                    Result res = runOne(repo, w, RUN_DURATION_SEC, mode, k);
                    tps[r] = res.throughput;
                    p99sArr[r] = res.p99;
                    p50sArr[r] = res.p50;
                }
                throughput[mode.ordinal()][i] = BenchSupport.median(tps);
                p99[mode.ordinal()][i] = BenchSupport.medianLong(p99sArr);
                p50[mode.ordinal()][i] = BenchSupport.medianLong(p50sArr);

                double theo = w * (1000.0 / PROCESSING_MS);
                double eff = 100.0 * throughput[mode.ordinal()][i] / theo;
                md.append(String.format("| %d | %d | %.1f | %.0f | %.1f%% | %d | %d |%n",
                    w, k, throughput[mode.ordinal()][i], theo, eff,
                    p50[mode.ordinal()][i], p99[mode.ordinal()][i]));

                if (i < WORKER_COUNTS.length - 1) {
                    BenchSupport.pauseBetweenSteps("avant palier suivant");
                }
            }
            md.append("\n");
        }

        // ─── Data JSON ────────────────────────────────────────────────────────
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("worker_counts", WORKER_COUNTS);
        params.put("processing_ms", PROCESSING_MS);
        params.put("run_duration_sec", RUN_DURATION_SEC);
        params.put("warmup_sec", BenchSupport.warmupSeconds());
        params.put("repeats", repeats);
        params.put("preload", PRELOAD);
        params.put("buckets_k", BUCKETS_K);
        params.put("theoretical_msg_s_per_worker", 1000.0 / PROCESSING_MS);

        List<Map<String, Object>> series = new ArrayList<>(WORKER_COUNTS.length);
        for (int i = 0; i < WORKER_COUNTS.length; i++) {
            int w = WORKER_COUNTS[i];
            Map<String, Object> point = new LinkedHashMap<>();
            point.put("workers", w);
            point.put("theoretical_msg_s", w * (1000.0 / PROCESSING_MS));
            Map<String, Object> thr = new LinkedHashMap<>();
            Map<String, Object> p50Map = new LinkedHashMap<>();
            Map<String, Object> p99Map = new LinkedHashMap<>();
            Map<String, Object> kMap = new LinkedHashMap<>();
            for (Mode mode : Mode.values()) {
                if (!SELECTED_MODES.contains(mode)) continue;
                String mk = modeKey(mode);
                thr.put(mk, throughput[mode.ordinal()][i]);
                p50Map.put(mk, p50[mode.ordinal()][i]);
                p99Map.put(mk, p99[mode.ordinal()][i]);
                kMap.put(mk, kUsed[mode.ordinal()][i]);
            }
            point.put("throughput_msg_s", thr);
            point.put("p50_ms", p50Map);
            point.put("p99_ms", p99Map);
            point.put("bucket_k", kMap);
            series.add(point);
        }
        return BenchResult.of(md.toString(),
            "name", "Throughput scaling — sans bucket vs avec bucket (K=" + BUCKETS_K
                    + ", adaptif K=max(32, workers/5))",
            "params", params,
            "series", series);
    }

    private static void preload(JobRepository repo, int count, Mode mode, int k) {
        if (mode == Mode.NO_BUCKET) {
            BenchSupport.preload(repo, count);
        } else {
            BenchSupport.preloadWithBuckets(repo, count, k);
        }
    }

    private static Result runOne(JobRepository repo, int workerCount, int durationSeconds,
                                 Mode mode, int k) throws Exception {
        ConcurrentLinkedQueue<Long> latencies = new ConcurrentLinkedQueue<>();
        AtomicInteger processed = new AtomicInteger();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(durationSeconds);

        ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor();
        long start = System.nanoTime();
        for (int i = 0; i < workerCount; i++) {
            String workerId = "scale-w-" + i;
            pool.submit(() -> {
                if (mode == Mode.NO_BUCKET) {
                    noBucketLoop(repo, workerId, deadline, processed, latencies);
                } else {
                    bucketedLoop(repo, workerId, deadline, processed, latencies, k);
                }
            });
        }
        pool.shutdown();
        pool.awaitTermination(durationSeconds + 30L, TimeUnit.SECONDS);
        long elapsedNs = System.nanoTime() - start;

        long[] arr = latencies.stream().mapToLong(Long::longValue).toArray();
        long[] pp = arr.length == 0 ? new long[]{0, 0} : Percentiles.computeMs(arr, 0.50, 0.99);
        double throughput = processed.get() / (elapsedNs / 1e9);
        return new Result(throughput, pp[0], pp[1], processed.get());
    }

    private static void noBucketLoop(JobRepository repo, String workerId, long deadline,
                                     AtomicInteger processed, ConcurrentLinkedQueue<Long> latencies) {
        int emptyStreak = 0;
        while (System.nanoTime() < deadline) {
            long t0 = System.nanoTime();
            Optional<Job> locked = repo.lockNext(workerId, Instant.now());
            if (locked.isEmpty()) {
                if (++emptyStreak >= 50) return;
                try { Thread.sleep(2); } catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
                continue;
            }
            emptyStreak = 0;
            try { Thread.sleep(PROCESSING_MS); } catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
            repo.markDone(locked.get().id(), Instant.now());
            latencies.add(System.nanoTime() - t0);
            processed.incrementAndGet();
        }
    }

    /**
     * Boucle bucketed avec fallback no-bucket après 2 misses consécutifs (même
     * stratégie que {@link BucketedEfficiencyBench}).
     */
    private static void bucketedLoop(JobRepository repo, String workerId, long deadline,
                                     AtomicInteger processed, ConcurrentLinkedQueue<Long> latencies,
                                     int k) {
        int bucketMisses = 0;
        int emptyStreak = 0;
        while (System.nanoTime() < deadline) {
            long t0 = System.nanoTime();
            int bucket = ThreadLocalRandom.current().nextInt(k);
            Optional<Job> locked = repo.lockNextBucketed(workerId, Instant.now(), bucket);
            if (locked.isEmpty()) {
                bucketMisses++;
                if (bucketMisses >= 2) {
                    locked = repo.lockNext(workerId, Instant.now());
                    bucketMisses = 0;
                }
            } else {
                bucketMisses = 0;
            }
            if (locked.isEmpty()) {
                if (++emptyStreak >= Math.max(k, 50) * 50) return;
                try { Thread.sleep(2); } catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
                continue;
            }
            emptyStreak = 0;
            try { Thread.sleep(PROCESSING_MS); } catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
            repo.markDone(locked.get().id(), Instant.now());
            latencies.add(System.nanoTime() - t0);
            processed.incrementAndGet();
        }
    }

    private record Result(double throughput, long p50, long p99, int processed) {}
}
