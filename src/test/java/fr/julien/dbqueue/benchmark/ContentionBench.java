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
 * Bench 2 — ramp progressif du nombre de workers jusqu'à dégradation visible
 * de la p99. Sert à identifier le « knee » au-delà duquel ajouter des workers
 * ne fait que coûter en contention sur {@code findOneAndUpdate}.
 *
 * <p>Méthodo robuste : warm-up jeté + N runs / palier, médiane par métrique.
 * Le reset complet de la collection entre paliers évite la pollution
 * séquentielle (V-shape observé sur Atlas M10).
 */
public final class ContentionBench {

    private static final int TOTAL_JOBS = 50_000;
    private static final long SIMULATED_PROCESSING_MS = 50;
    private static final int[] STEPS = {10, 25, 50, 75, 100, 150, 200, 300};
    private static final int RUN_DURATION_SECONDS = 20;

    public static BenchResult run(MongoClient client, MongoDatabase db) throws Exception {
        JobRepository repo = new JobRepository(db);
        int repeats = BenchSupport.repeats();

        double[] throughputs = new double[STEPS.length];
        double[] p50s = new double[STEPS.length];
        double[] p95s = new double[STEPS.length];
        double[] p99s = new double[STEPS.length];
        List<Map<String, Object>> series = new ArrayList<>(STEPS.length);

        StringBuilder md = new StringBuilder();
        md.append("Ramp progressif. Traitement 50ms. ").append(TOTAL_JOBS)
          .append(" jobs préchargés à chaque palier. ")
          .append("Warm-up ").append(BenchSupport.warmupSeconds()).append("s puis ")
          .append(repeats).append(" runs / palier, **médiane**.\n\n");
        md.append("| Workers | Throughput (msg/s) | p50 (ms) | p95 (ms) | p99 (ms) |\n");
        md.append("|--------:|-------------------:|---------:|---------:|---------:|\n");

        long previousP99 = 0;
        Integer knee = null;
        for (int i = 0; i < STEPS.length; i++) {
            int workers = STEPS[i];
            BenchSupport.logStep("Bench2", i, STEPS.length, workers);

            // Warm-up.
            BenchSupport.resetCollection(db, repo);
            BenchSupport.preload(repo, TOTAL_JOBS);
            BenchSupport.logRun(0, 1, "warm-up");
            runOne(repo, workers, BenchSupport.warmupSeconds());

            // N runs mesurés.
            double[] tps = new double[repeats];
            long[] p50sArr = new long[repeats];
            long[] p95sArr = new long[repeats];
            long[] p99sArr = new long[repeats];
            for (int r = 0; r < repeats; r++) {
                BenchSupport.resetCollection(db, repo);
                BenchSupport.preload(repo, TOTAL_JOBS);
                BenchSupport.logRun(r, repeats, "run");
                Result res = runOne(repo, workers, RUN_DURATION_SECONDS);
                tps[r] = res.throughput;
                p50sArr[r] = res.p50;
                p95sArr[r] = res.p95;
                p99sArr[r] = res.p99;
            }

            throughputs[i] = BenchSupport.median(tps);
            p50s[i] = BenchSupport.medianLong(p50sArr);
            p95s[i] = BenchSupport.medianLong(p95sArr);
            p99s[i] = BenchSupport.medianLong(p99sArr);

            md.append(String.format("| %d | %.1f | %d | %d | %d |%n",
                workers, throughputs[i], (long) p50s[i], (long) p95s[i], (long) p99s[i]));

            Map<String, Object> point = new LinkedHashMap<>();
            point.put("workers", workers);
            point.put("throughput_msg_s", throughputs[i]);
            point.put("p50_ms", (long) p50s[i]);
            point.put("p95_ms", (long) p95s[i]);
            point.put("p99_ms", (long) p99s[i]);
            series.add(point);

            if (knee == null && previousP99 > 0 && p99s[i] > previousP99 * 2) {
                knee = workers;
            }
            previousP99 = (long) p99s[i];

            if (i < STEPS.length - 1) {
                BenchSupport.pauseBetweenSteps("avant palier suivant");
            }
        }
        if (knee != null) {
            md.append("\n**Knee détecté : ").append(knee).append(" workers** (p99 > 2× palier précédent).\n\n");
        } else {
            md.append("\n");
        }
        md.append(MermaidChart.singleLine(
            "Bench 2 — Throughput (msg/s)",
            "Workers", STEPS, "msg/s", max(throughputs) * 1.1, throughputs));
        md.append("\n");
        md.append(MermaidChart.compareLines(
            "Bench 2 — Latences p50 vs p99 (ms) — repère le knee",
            "Workers", STEPS, "ms",
            Math.max(max(p50s), max(p99s)) * 1.1,
            "p50", p50s,
            "p99", p99s));

        Map<String, Object> params = new LinkedHashMap<>();
        params.put("total_jobs", TOTAL_JOBS);
        params.put("processing_ms", SIMULATED_PROCESSING_MS);
        params.put("run_duration_sec", RUN_DURATION_SECONDS);
        params.put("warmup_sec", BenchSupport.warmupSeconds());
        params.put("repeats", repeats);
        Map<String, Object> data = new LinkedHashMap<>();
        data.put("name", "Contention knee");
        data.put("params", params);
        if (knee != null) data.put("knee_workers", knee);
        data.put("series", series);
        return new BenchResult(md.toString(), data);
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
            String workerId = "ramp-" + i;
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
        long[] pp = arr.length == 0 ? new long[]{0, 0, 0} : Percentiles.computeMs(arr, 0.50, 0.95, 0.99);
        double throughput = processed.get() / (elapsedNs / 1e9);
        return new Result(throughput, pp[0], pp[1], pp[2]);
    }

    private record Result(double throughput, long p50, long p95, long p99) {}
}
