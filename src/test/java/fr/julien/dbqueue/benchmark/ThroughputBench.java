package fr.julien.dbqueue.benchmark;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoDatabase;
import fr.julien.dbqueue.core.JobRepository;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Bench 1 — débit en msg/s à différents niveaux de parallélisme.
 *
 * <p>Préchargement : 100k jobs PENDING. Traitement = sleep 100ms.
 * Niveau de workers testé : 1, 5, 10, 25, 50, 100.
 *
 * <p>Méthodo robuste (cf {@link BenchSupport}) : à chaque palier on fait un
 * warm-up jeté puis N runs dont on garde la médiane.
 */
public final class ThroughputBench {

    private static final int TOTAL_JOBS = 100_000;
    private static final long SIMULATED_PROCESSING_MS = 100;
    private static final int[] WORKER_COUNTS = {1, 5, 10, 25, 50, 100};
    private static final int RUN_DURATION_SECONDS = 30;

    public static BenchResult run(MongoClient client, MongoDatabase db) throws Exception {
        JobRepository repo = new JobRepository(db);
        int repeats = BenchSupport.repeats();

        double[] throughputs = new double[WORKER_COUNTS.length];
        double[] p50s = new double[WORKER_COUNTS.length];
        double[] p99s = new double[WORKER_COUNTS.length];
        int[] processedMedian = new int[WORKER_COUNTS.length];
        List<Map<String, Object>> series = new ArrayList<>(WORKER_COUNTS.length);

        StringBuilder md = new StringBuilder();
        md.append("Préchargement : ").append(TOTAL_JOBS).append(" jobs PENDING. Traitement simulé : ")
          .append(SIMULATED_PROCESSING_MS).append("ms. Run borné à ")
          .append(RUN_DURATION_SECONDS).append("s par palier. ")
          .append("Warm-up ").append(BenchSupport.warmupSeconds()).append("s puis ")
          .append(repeats).append(" runs / palier, **médiane**.\n\n");
        md.append("| Workers | Throughput (msg/s) | Latence p50 (ms) | Latence p99 (ms) | Jobs traités |\n");
        md.append("|--------:|-------------------:|-----------------:|-----------------:|-------------:|\n");

        for (int i = 0; i < WORKER_COUNTS.length; i++) {
            int workers = WORKER_COUNTS[i];
            BenchSupport.logStep("Bench1", i, WORKER_COUNTS.length, workers);

            // Warm-up jeté (JIT, plans Mongo, caches WiredTiger).
            BenchSupport.resetCollection(db, repo);
            BenchSupport.preload(repo, TOTAL_JOBS);
            BenchSupport.logRun(0, 1, "warm-up");
            runOne(repo, workers, BenchSupport.warmupSeconds());

            // N runs mesurés.
            double[] tps = new double[repeats];
            long[] p50sArr = new long[repeats];
            long[] p99sArr = new long[repeats];
            int[] procArr = new int[repeats];
            for (int r = 0; r < repeats; r++) {
                BenchSupport.resetCollection(db, repo);
                BenchSupport.preload(repo, TOTAL_JOBS);
                BenchSupport.logRun(r, repeats, "run");
                Result res = runOne(repo, workers, RUN_DURATION_SECONDS);
                tps[r] = res.throughput;
                p50sArr[r] = res.p50;
                p99sArr[r] = res.p99;
                procArr[r] = res.processed;
            }

            throughputs[i] = BenchSupport.median(tps);
            p50s[i] = BenchSupport.medianLong(p50sArr);
            p99s[i] = BenchSupport.medianLong(p99sArr);
            int procMed = (int) BenchSupport.medianLong(toLong(procArr));
            processedMedian[i] = procMed;

            md.append(String.format("| %d | %.1f | %d | %d | %d |%n",
                workers, throughputs[i], (long) p50s[i], (long) p99s[i], procMed));

            Map<String, Object> point = new LinkedHashMap<>();
            point.put("workers", workers);
            point.put("throughput_msg_s", throughputs[i]);
            point.put("p50_ms", (long) p50s[i]);
            point.put("p99_ms", (long) p99s[i]);
            point.put("jobs_processed_median", procMed);
            series.add(point);

            if (i < WORKER_COUNTS.length - 1) {
                BenchSupport.pauseBetweenSteps("avant palier suivant");
            }
        }
        md.append("\n");
        md.append(MermaidChart.singleLine(
            "Bench 1 — Throughput (msg/s) par nombre de workers",
            "Workers", WORKER_COUNTS, "msg/s",
            max(throughputs) * 1.1, throughputs));
        md.append("\n");
        md.append(MermaidChart.compareLines(
            "Bench 1 — Latences p50 / p99 (ms)",
            "Workers", WORKER_COUNTS, "ms",
            Math.max(max(p50s), max(p99s)) * 1.1,
            "p50", p50s,
            "p99", p99s));

        Map<String, Object> params = new LinkedHashMap<>();
        params.put("total_jobs", TOTAL_JOBS);
        params.put("processing_ms", SIMULATED_PROCESSING_MS);
        params.put("run_duration_sec", RUN_DURATION_SECONDS);
        params.put("warmup_sec", BenchSupport.warmupSeconds());
        params.put("repeats", repeats);
        return BenchResult.of(md.toString(),
            "name", "Throughput by workers",
            "params", params,
            "series", series);
    }

    private static long[] toLong(int[] arr) {
        long[] out = new long[arr.length];
        for (int i = 0; i < arr.length; i++) out[i] = arr[i];
        return out;
    }

    private static double max(double[] arr) {
        double m = 0;
        for (double v : arr) if (v > m) m = v;
        return m;
    }

    private static Result runOne(JobRepository repo, int workerCount, int durationSeconds) throws Exception {
        ConcurrentLinkedQueue<Long> latencies = new ConcurrentLinkedQueue<>();
        AtomicInteger processed = new AtomicInteger();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(durationSeconds);

        ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor();
        long start = System.nanoTime();

        for (int i = 0; i < workerCount; i++) {
            String workerId = "bench-w-" + i;
            pool.submit(() -> {
                int emptyStreak = 0;
                while (System.nanoTime() < deadline) {
                    long t0 = System.nanoTime();
                    var locked = repo.lockNext(workerId, Instant.now());
                    if (locked.isEmpty()) {
                        if (++emptyStreak >= 50) return;
                        try { Thread.sleep(2); }
                        catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
                        continue;
                    }
                    emptyStreak = 0;
                    try { Thread.sleep(SIMULATED_PROCESSING_MS); }
                    catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
                    repo.markDone(locked.get().id(), Instant.now());
                    latencies.add(System.nanoTime() - t0);
                    processed.incrementAndGet();
                }
            });
        }

        pool.shutdown();
        pool.awaitTermination(durationSeconds + 10L, TimeUnit.SECONDS);
        long elapsedNs = System.nanoTime() - start;

        long[] arr = latencies.stream().mapToLong(Long::longValue).toArray();
        long[] pp = arr.length == 0 ? new long[]{0, 0} : Percentiles.computeMs(arr, 0.50, 0.99);
        double throughput = processed.get() / (elapsedNs / 1e9);
        return new Result(throughput, pp[0], pp[1], processed.get());
    }

    private record Result(double throughput, long p50, long p99, int processed) {}
}
