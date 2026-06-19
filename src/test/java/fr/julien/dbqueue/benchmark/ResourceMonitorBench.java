package fr.julien.dbqueue.benchmark;

import com.mongodb.client.MongoClient;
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
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Bench 16 — Resource monitor : CPU + RAM pendant SORTED vs BUCKETED.
 *
 * <p>1000 workers · job 100 ms · 30 s de run.
 * Sampling toutes les secondes :
 * <ul>
 *   <li>CPU système total (mongod + JVM + OS)</li>
 *   <li>CPU JVM seul (via ProcessCpuLoad)</li>
 *   <li>RAM mongod : resident MB (via serverStatus().mem)</li>
 *   <li>RAM WiredTiger cache : bytes utilisés / max</li>
 *   <li>Débit rolling (ops/s sur la dernière seconde)</li>
 *   <li>WT tickets write out</li>
 * </ul>
 */
public final class ResourceMonitorBench {

    private static final int  WORKERS         = 1000;
    private static final int  JOB_DURATION_MS = 100;
    private static final int  BUCKETS_K       = 32;
    private static final int  JOBS_PER_RUN    = 500_000;
    private static final int  RUN_SECONDS     = 30;
    private static final int  SAMPLE_INTERVAL = 1;  // secondes

    public enum Mode { SORTED, BUCKETED }

    public static BenchResult run(MongoClient client, MongoDatabase db) throws Exception {
        JobRepository repo = new JobRepository(db);

        OperatingSystemMXBean os =
            (OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();

        StringBuilder md = new StringBuilder();
        md.append(WORKERS).append(" workers · job ").append(JOB_DURATION_MS)
          .append(" ms · ").append(RUN_SECONDS).append("s · sampling ").append(SAMPLE_INTERVAL)
          .append("s · K=").append(BUCKETS_K).append(".\n\n");

        List<Map<String, Object>> allSamples = new ArrayList<>();

        for (Mode mode : Mode.values()) {
            System.out.printf("[Bench16] === %s ===%n", mode);

            // Warm-up
            BenchSupport.resetCollection(db, repo);
            preload(repo, JOBS_PER_RUN, mode);
            System.out.println("  warm-up 5s...");
            runTimed(repo, WORKERS, mode, BenchSupport.warmupSeconds(), null, null, os, db);

            // Run mesuré avec sampling
            BenchSupport.resetCollection(db, repo);
            preload(repo, JOBS_PER_RUN, mode);
            List<Map<String, Object>> samples = new ArrayList<>();
            System.out.println("  run " + RUN_SECONDS + "s...");
            double throughput = runTimed(repo, WORKERS, mode, RUN_SECONDS, samples, mode.name(), os, db);

            allSamples.addAll(samples);

            // Markdown table for this mode
            md.append("### Mode `").append(mode.name()).append("` — Débit total : **")
              .append(String.format("%.0f", throughput)).append(" msg/s**\n\n");
            md.append("| t (s) | CPU système % | CPU JVM % | mongod RAM MB | WT cache MB / max | WT write out | Débit rolling (msg/s) |\n");
            md.append("|------:|--------------:|----------:|--------------:|------------------:|-------------:|----------------------:|\n");
            for (Map<String, Object> s : samples) {
                if (!mode.name().equals(s.get("mode"))) continue;
                md.append(String.format("| %d | %.1f | %.1f | %d | %d / %d | %d | %.0f |%n",
                    s.get("t_s"),
                    (double) s.get("cpu_system_pct"),
                    (double) s.get("cpu_jvm_pct"),
                    s.get("mongod_resident_mb"),
                    s.get("wt_cache_used_mb"),
                    s.get("wt_cache_max_mb"),
                    s.get("wt_write_out"),
                    (double) s.get("throughput_rolling")
                ));
            }
            md.append("\n");

            BenchSupport.pauseBetweenSteps(mode + " done");
        }

        // Résumé comparatif
        md.append("### Résumé comparatif\n\n");
        md.append("| Métrique | SORTED | BUCKETED |\n|---|---|---|\n");
        for (String key : List.of("cpu_system_pct", "cpu_jvm_pct", "mongod_resident_mb", "wt_cache_used_mb", "wt_write_out", "throughput_rolling")) {
            double sorted   = avg(allSamples, "SORTED",   key);
            double bucketed = avg(allSamples, "BUCKETED", key);
            md.append(String.format("| %s | %.1f | %.1f |%n", key, sorted, bucketed));
        }

        // JSON
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("workers",         WORKERS);
        params.put("job_duration_ms", JOB_DURATION_MS);
        params.put("buckets_k",       BUCKETS_K);
        params.put("run_seconds",     RUN_SECONDS);
        params.put("sample_interval_s", SAMPLE_INTERVAL);

        return BenchResult.of(md.toString(),
            "name",    "Resource monitor — CPU + RAM (SORTED vs BUCKETED, 1000w × 100ms)",
            "params",  params,
            "samples", allSamples);
    }

    // ─── Run + sampling ───────────────────────────────────────────────────────

    private static double runTimed(JobRepository repo, int workerCount, Mode mode,
                                   int durationSec, List<Map<String, Object>> out,
                                   String modeLabel, OperatingSystemMXBean os,
                                   MongoDatabase db) throws Exception {
        AtomicInteger processed = new AtomicInteger();
        AtomicLong    rollingCount = new AtomicLong();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(durationSec);

        ExecutorService workers = Executors.newVirtualThreadPerTaskExecutor();
        long start = System.nanoTime();

        for (int i = 0; i < workerCount; i++) {
            final String workerId = "rm-" + i;
            workers.submit(() -> {
                int emptyStreak = 0;
                while (System.nanoTime() < deadline) {
                    var locked = (mode == Mode.BUCKETED)
                        ? repo.lockNextBucketed(workerId, Instant.now(),
                            ThreadLocalRandom.current().nextInt(BUCKETS_K))
                        : repo.lockNext(workerId, Instant.now());
                    if (locked.isEmpty()) {
                        if (++emptyStreak >= 50) return;
                        try { Thread.sleep(5); } catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
                        continue;
                    }
                    emptyStreak = 0;
                    try { Thread.sleep(JOB_DURATION_MS); } catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
                    repo.markDone(locked.get().id(), Instant.now());
                    processed.incrementAndGet();
                    rollingCount.incrementAndGet();
                }
            });
        }

        // Sampler thread
        if (out != null) {
            ScheduledExecutorService sampler = Executors.newSingleThreadScheduledExecutor();
            sampler.scheduleAtFixedRate(() -> {
                long t = TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - start);
                if (t <= 0 || t > durationSec) return;

                // CPU
                double cpuSystem = Math.max(0, os.getCpuLoad())     * 100.0;
                double cpuJvm    = Math.max(0, os.getProcessCpuLoad()) * 100.0;

                // MongoDB stats
                Document status = db.runCommand(new Document("serverStatus", 1));
                Document mem    = status.get("mem", Document.class);
                int residentMb  = mem != null ? mem.getInteger("resident", 0) : 0;

                Document wt     = status.get("wiredTiger", Document.class);
                long cacheUsed  = 0, cacheMax = 0;
                int writeOut    = 0;
                if (wt != null) {
                    Document cache = wt.get("cache", Document.class);
                    if (cache != null) {
                        cacheUsed = ((Number) cache.getOrDefault("bytes currently in the cache", 0L)).longValue();
                        cacheMax  = ((Number) cache.getOrDefault("maximum bytes configured", 1L)).longValue();
                    }
                    Document ct = wt.get("concurrentTransactions", Document.class);
                    if (ct != null) {
                        Document wr = ct.get("write", Document.class);
                        if (wr != null) writeOut = ((Number) wr.getOrDefault("out", 0)).intValue();
                    }
                }

                long rolling = rollingCount.getAndSet(0);

                Map<String, Object> sample = new LinkedHashMap<>();
                sample.put("mode",               modeLabel);
                sample.put("t_s",                t);
                sample.put("cpu_system_pct",     cpuSystem);
                sample.put("cpu_jvm_pct",        cpuJvm);
                sample.put("mongod_resident_mb", residentMb);
                sample.put("wt_cache_used_mb",   cacheUsed / (1024 * 1024));
                sample.put("wt_cache_max_mb",    cacheMax  / (1024 * 1024));
                sample.put("wt_write_out",       writeOut);
                sample.put("throughput_rolling", (double) rolling / SAMPLE_INTERVAL);
                out.add(sample);

                System.out.printf("    t=%2ds  cpu=%.0f%%  mongod=%dMB  wt_out=%d  rolling=%.0f msg/s%n",
                    t, cpuSystem, residentMb, writeOut, (double) rolling / SAMPLE_INTERVAL);

            }, SAMPLE_INTERVAL, SAMPLE_INTERVAL, TimeUnit.SECONDS);

            workers.shutdown();
            workers.awaitTermination(durationSec + 30L, TimeUnit.SECONDS);
            sampler.shutdown();
            sampler.awaitTermination(5L, TimeUnit.SECONDS);
        } else {
            workers.shutdown();
            workers.awaitTermination(durationSec + 30L, TimeUnit.SECONDS);
        }

        return processed.get() / ((System.nanoTime() - start) / 1e9);
    }

    private static double avg(List<Map<String, Object>> samples, String mode, String key) {
        return samples.stream()
            .filter(s -> mode.equals(s.get("mode")))
            .mapToDouble(s -> ((Number) s.getOrDefault(key, 0)).doubleValue())
            .average().orElse(0);
    }

    private static void preload(JobRepository repo, int n, Mode mode) {
        repo.collection().deleteMany(new Document());
        if (mode == Mode.BUCKETED) BenchSupport.preloadWithBuckets(repo, n, BUCKETS_K);
        else BenchSupport.preload(repo, n);
    }
}
