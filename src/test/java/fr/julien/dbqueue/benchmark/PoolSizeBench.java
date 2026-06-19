package fr.julien.dbqueue.benchmark;

import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import com.sun.management.OperatingSystemMXBean;
import fr.julien.dbqueue.core.JobRepository;
import org.bson.Document;

import java.lang.management.ManagementFactory;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Bench 17 — MongoDB connection pool size sweep.
 *
 * <p>BUCKETED K=32, 1000 workers, job 100ms, 15s.
 * Sweep maxPoolSize : 100 (défaut driver), 200, 500, 1000, 2000.
 *
 * <p>Hypothèse : à 1000 workers, si maxPoolSize=100, 900 workers attendent
 * une connection à tout moment → débit plafonné par le pool, pas par MongoDB.
 *
 * <p>Trace aussi latences moyennes per-op (lockNext + markDone) pour
 * voir si la latence augmente avec le pool plein.
 */
public final class PoolSizeBench {

    private static final int[] POOL_SIZES     = {100, 200, 500, 1000, 2000};
    private static final int   WORKERS        = 1000;
    private static final int   JOB_DURATION_MS = 100;
    private static final int   BUCKETS_K      = 32;
    private static final int   JOBS_PER_RUN   = 300_000;
    private static final int   RUN_SECONDS    = 15;

    public static BenchResult run(MongoClient unused, MongoDatabase unusedDb) throws Exception {
        // On crée notre propre client pour chaque pool size — le client externe
        // a son propre pool qu'on ne veut pas perturber.
        String uri = System.getenv("DBQUEUE_TEST_MONGO_URI");
        if (uri == null || uri.isBlank()) {
            uri = "mongodb://127.0.0.1:27018/?replicaSet=rs0";
        }

        OperatingSystemMXBean os =
            (OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();

        StringBuilder md = new StringBuilder();
        md.append("BUCKETED K=").append(BUCKETS_K).append(" · ").append(WORKERS)
          .append(" workers · job ").append(JOB_DURATION_MS).append(" ms · ")
          .append(RUN_SECONDS).append("s par mesure · warm-up ")
          .append(BenchSupport.warmupSeconds()).append("s.\n\n");
        md.append("| maxPoolSize | Débit (msg/s) | Latence lockNext médian (ms) | Latence markDone médian (ms) | CPU système % |\n");
        md.append("|---:|---:|---:|---:|---:|\n");

        List<Map<String, Object>> results = new ArrayList<>();

        for (int poolSize : POOL_SIZES) {
            System.out.printf("[Bench17] === maxPoolSize = %d ===%n", poolSize);

            ConnectionString cs = new ConnectionString(uri);
            MongoClientSettings settings = MongoClientSettings.builder()
                .applyConnectionString(cs)
                .applyToConnectionPoolSettings(b -> b
                    .maxSize(poolSize)
                    .minSize(Math.min(poolSize, 50))
                    .maxWaitTime(60, TimeUnit.SECONDS))
                .applyToSocketSettings(b -> b.connectTimeout(5, TimeUnit.SECONDS))
                .build();

            try (MongoClient client = MongoClients.create(settings)) {
                MongoDatabase db = client.getDatabase("dbqueue-bench");
                JobRepository repo = new JobRepository(db);
                repo.ensureIndexes();

                // Warm-up (jeté)
                BenchSupport.resetCollection(db, repo);
                preload(repo, JOBS_PER_RUN);
                System.out.println("  warm-up...");
                runOne(repo, BenchSupport.warmupSeconds(), null, null, null);

                // Run mesuré
                BenchSupport.resetCollection(db, repo);
                preload(repo, JOBS_PER_RUN);
                long[] lockLatencies = new long[1_000_000];
                long[] doneLatencies = new long[1_000_000];
                AtomicInteger lockIdx = new AtomicInteger();
                AtomicInteger doneIdx = new AtomicInteger();

                System.out.println("  run " + RUN_SECONDS + "s...");
                double[] cpuSamples = new double[RUN_SECONDS];
                double throughput = runOne(repo, RUN_SECONDS,
                    new LatencyBucket(lockLatencies, lockIdx),
                    new LatencyBucket(doneLatencies, doneIdx),
                    new CpuSampler(os, cpuSamples));

                long lockMedian = median(lockLatencies, lockIdx.get());
                long doneMedian = median(doneLatencies, doneIdx.get());
                double cpuMean  = mean(cpuSamples);

                md.append(String.format("| %d | %.0f | %.2f | %.2f | %.1f |%n",
                    poolSize, throughput, lockMedian / 1e6, doneMedian / 1e6, cpuMean));

                Map<String, Object> row = new LinkedHashMap<>();
                row.put("max_pool_size",          poolSize);
                row.put("throughput_msg_s",       throughput);
                row.put("lock_latency_median_ms", lockMedian / 1e6);
                row.put("done_latency_median_ms", doneMedian / 1e6);
                row.put("cpu_system_pct_mean",    cpuMean);
                results.add(row);

                BenchSupport.pauseBetweenSteps("pool=" + poolSize);
            }
        }

        Map<String, Object> params = new LinkedHashMap<>();
        params.put("pool_sizes",       intList(POOL_SIZES));
        params.put("workers",          WORKERS);
        params.put("job_duration_ms",  JOB_DURATION_MS);
        params.put("buckets_k",        BUCKETS_K);
        params.put("run_seconds",      RUN_SECONDS);

        return BenchResult.of(md.toString(),
            "name",    "MongoDB connection pool size sweep (BUCKETED K=32, 1000w × 100ms)",
            "params",  params,
            "series",  results);
    }

    // ─── Run ──────────────────────────────────────────────────────────────────

    private static double runOne(JobRepository repo, int durationSec,
                                 LatencyBucket lockBucket, LatencyBucket doneBucket,
                                 CpuSampler cpuSampler) throws Exception {
        AtomicInteger processed = new AtomicInteger();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(durationSec);
        ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor();
        long start = System.nanoTime();

        // CPU sampler thread
        Thread cpuThread = null;
        if (cpuSampler != null) {
            cpuThread = Thread.startVirtualThread(() -> {
                for (int i = 0; i < cpuSampler.samples.length && System.nanoTime() < deadline; i++) {
                    try { Thread.sleep(1000); } catch (InterruptedException e) { return; }
                    cpuSampler.samples[i] = Math.max(0, cpuSampler.os.getCpuLoad()) * 100.0;
                }
            });
        }

        for (int i = 0; i < WORKERS; i++) {
            final String workerId = "ps-" + i;
            pool.submit(() -> {
                int emptyStreak = 0;
                while (System.nanoTime() < deadline) {
                    long t0 = System.nanoTime();
                    var locked = repo.lockNextBucketed(workerId, Instant.now(),
                        ThreadLocalRandom.current().nextInt(BUCKETS_K));
                    long lockNs = System.nanoTime() - t0;
                    if (lockBucket != null) lockBucket.add(lockNs);

                    if (locked.isEmpty()) {
                        if (++emptyStreak >= 50) return;
                        try { Thread.sleep(5); } catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
                        continue;
                    }
                    emptyStreak = 0;
                    try { Thread.sleep(JOB_DURATION_MS); } catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }

                    long t1 = System.nanoTime();
                    repo.markDone(locked.get().id(), Instant.now());
                    long doneNs = System.nanoTime() - t1;
                    if (doneBucket != null) doneBucket.add(doneNs);

                    processed.incrementAndGet();
                }
            });
        }
        pool.shutdown();
        pool.awaitTermination(durationSec + 60L, TimeUnit.SECONDS);
        if (cpuThread != null) { cpuThread.interrupt(); cpuThread.join(2000); }

        return processed.get() / ((System.nanoTime() - start) / 1e9);
    }

    private static void preload(JobRepository repo, int n) {
        repo.collection().deleteMany(new Document());
        BenchSupport.preloadWithBuckets(repo, n, BUCKETS_K);
    }

    private static long median(long[] arr, int n) {
        if (n == 0) return 0;
        long[] copy = java.util.Arrays.copyOf(arr, n);
        java.util.Arrays.sort(copy);
        return copy[n / 2];
    }

    private static double mean(double[] arr) {
        double s = 0; int c = 0;
        for (double v : arr) if (v > 0) { s += v; c++; }
        return c > 0 ? s / c : 0;
    }

    private static List<Integer> intList(int[] arr) {
        List<Integer> l = new ArrayList<>();
        for (int v : arr) l.add(v);
        return l;
    }

    // ── Mini structures non-bloquantes ──
    private static final class LatencyBucket {
        final long[] arr; final AtomicInteger idx;
        LatencyBucket(long[] arr, AtomicInteger idx) { this.arr = arr; this.idx = idx; }
        void add(long v) {
            int i = idx.getAndIncrement();
            if (i < arr.length) arr[i] = v;
        }
    }
    private static final class CpuSampler {
        final OperatingSystemMXBean os; final double[] samples;
        CpuSampler(OperatingSystemMXBean os, double[] samples) { this.os = os; this.samples = samples; }
    }
}
