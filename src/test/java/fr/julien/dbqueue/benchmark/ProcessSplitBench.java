package fr.julien.dbqueue.benchmark;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoDatabase;
import com.sun.management.OperatingSystemMXBean;
import fr.julien.dbqueue.core.JobRepository;
import org.bson.Document;

import java.io.BufferedReader;
import java.io.InputStreamReader;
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
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Bench 19 — CPU split mongod vs JVM workers.
 *
 * <p>Répond à la question : <i>est-ce le serveur Mongo qui sature, ou le
 * process JVM qui héberge les 1000 workers ?</i>
 *
 * <p>Sampling toutes les secondes :
 * <ul>
 *   <li>mongod CPU% via {@code docker stats} (containers Docker)</li>
 *   <li>mongod RAM via {@code docker stats}</li>
 *   <li>JVM CPU% via {@link OperatingSystemMXBean#getProcessCpuLoad}</li>
 *   <li>CPU système total</li>
 * </ul>
 *
 * <p>Suppose que le container Docker s'appelle {@code dbqueue-mongo}.
 * Sinon, passe {@code -Dbench.mongoContainer=&lt;nom&gt;}.
 */
public final class ProcessSplitBench {

    private static final int  WORKERS         = 1000;
    private static final int  JOB_DURATION_MS = 100;
    private static final int  BUCKETS_K       = 32;
    private static final int  JOBS_PER_RUN    = 500_000;
    private static final int  RUN_SECONDS     = 30;

    public enum Mode { SORTED, BUCKETED }

    public static BenchResult run(MongoClient client, MongoDatabase db) throws Exception {
        String container = System.getProperty("bench.mongoContainer", "dbqueue-mongo");
        JobRepository repo = new JobRepository(db);
        OperatingSystemMXBean os = (OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();
        int cores = Runtime.getRuntime().availableProcessors();

        StringBuilder md = new StringBuilder();
        md.append(WORKERS).append(" workers · job ").append(JOB_DURATION_MS).append(" ms · ")
          .append(RUN_SECONDS).append("s · sampling 1s · K=").append(BUCKETS_K)
          .append(" · machine ").append(cores).append(" cores · container = ")
          .append(container).append(".\n\n");

        List<Map<String, Object>> allSamples = new ArrayList<>();

        for (Mode mode : Mode.values()) {
            System.out.printf("[Bench19] === %s ===%n", mode);

            BenchSupport.resetCollection(db, repo);
            preload(repo, JOBS_PER_RUN, mode);
            System.out.println("  warm-up 5s...");
            runTimed(repo, mode, BenchSupport.warmupSeconds(), null, os, container, cores);

            BenchSupport.resetCollection(db, repo);
            preload(repo, JOBS_PER_RUN, mode);
            List<Map<String, Object>> samples = new ArrayList<>();
            System.out.println("  run " + RUN_SECONDS + "s...");
            double throughput = runTimed(repo, mode, RUN_SECONDS, samples, os, container, cores);

            // Tag les samples avec le mode
            for (Map<String, Object> s : samples) s.put("mode", mode.name());
            allSamples.addAll(samples);

            md.append("### Mode `").append(mode.name()).append("` — Débit : ")
              .append(String.format("%.0f msg/s", throughput)).append("\n\n");
            md.append("| t (s) | mongod CPU % | mongod RAM MB | JVM CPU % | Sys CPU % | Débit rolling |\n");
            md.append("|---:|---:|---:|---:|---:|---:|\n");
            for (Map<String, Object> s : samples) {
                md.append(String.format("| %d | %.1f | %d | %.1f | %.1f | %.0f |%n",
                    s.get("t_s"),
                    (double) s.get("mongod_cpu_pct"),
                    s.get("mongod_mem_mb"),
                    (double) s.get("jvm_cpu_pct"),
                    (double) s.get("sys_cpu_pct"),
                    (double) s.get("throughput_rolling")));
            }
            md.append("\n");

            BenchSupport.pauseBetweenSteps(mode + " done");
        }

        // Résumé : moyennes par mode
        md.append("### Résumé\n\n");
        md.append("| Mode | mongod CPU % moy | JVM CPU % moy | Sys CPU % moy | mongod RAM MB moy |\n");
        md.append("|---|---:|---:|---:|---:|\n");
        for (Mode mode : Mode.values()) {
            String m = mode.name();
            md.append(String.format("| %s | %.1f | %.1f | %.1f | %.0f |%n",
                m,
                avg(allSamples, m, "mongod_cpu_pct"),
                avg(allSamples, m, "jvm_cpu_pct"),
                avg(allSamples, m, "sys_cpu_pct"),
                avg(allSamples, m, "mongod_mem_mb")));
        }
        md.append("\nNB : ").append(cores).append(" cores → 100% = 1 core, ")
          .append(cores * 100).append("% = tous les cores saturés.\n");

        Map<String, Object> params = new LinkedHashMap<>();
        params.put("workers",          WORKERS);
        params.put("job_duration_ms",  JOB_DURATION_MS);
        params.put("buckets_k",        BUCKETS_K);
        params.put("run_seconds",      RUN_SECONDS);
        params.put("host_cores",       cores);

        return BenchResult.of(md.toString(),
            "name",   "Process CPU split mongod vs JVM (BUCKETED K=32, 1000w × 100ms)",
            "params", params,
            "samples", allSamples);
    }

    // ─── Run + sampling ───────────────────────────────────────────────────────

    private static double runTimed(JobRepository repo, Mode mode, int durationSec,
                                   List<Map<String, Object>> out, OperatingSystemMXBean os,
                                   String container, int cores) throws Exception {
        AtomicInteger processed = new AtomicInteger();
        AtomicLong   rolling    = new AtomicLong();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(durationSec);

        ExecutorService workers = Executors.newVirtualThreadPerTaskExecutor();
        long start = System.nanoTime();

        ScheduledExecutorService sampler = null;
        if (out != null) {
            sampler = Executors.newSingleThreadScheduledExecutor();
            sampler.scheduleAtFixedRate(() -> {
                long t = TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - start);
                if (t <= 0 || t > durationSec) return;

                DockerStat stat = readDockerStats(container);
                double jvmCpu = Math.max(0, os.getProcessCpuLoad()) * 100.0 * cores;
                double sysCpu = Math.max(0, os.getCpuLoad()) * 100.0 * cores;
                long roll = rolling.getAndSet(0);

                Map<String, Object> sample = new LinkedHashMap<>();
                sample.put("t_s",                t);
                sample.put("mongod_cpu_pct",     stat.cpuPct);
                sample.put("mongod_mem_mb",      stat.memMb);
                sample.put("jvm_cpu_pct",        jvmCpu);
                sample.put("sys_cpu_pct",        sysCpu);
                sample.put("throughput_rolling", (double) roll);
                out.add(sample);

                System.out.printf("    t=%2ds  mongod=%6.1f%%  jvm=%6.1f%%  sys=%6.1f%%  mem=%dMB  rolling=%d msg/s%n",
                    t, stat.cpuPct, jvmCpu, sysCpu, stat.memMb, roll);
            }, 1, 1, TimeUnit.SECONDS);
        }

        for (int i = 0; i < WORKERS; i++) {
            final String workerId = "ps-" + i;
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
                    rolling.incrementAndGet();
                }
            });
        }
        workers.shutdown();
        workers.awaitTermination(durationSec + 30L, TimeUnit.SECONDS);
        if (sampler != null) { sampler.shutdown(); sampler.awaitTermination(5L, TimeUnit.SECONDS); }

        return processed.get() / ((System.nanoTime() - start) / 1e9);
    }

    // ─── docker stats parser ─────────────────────────────────────────────────

    private record DockerStat(double cpuPct, long memMb) {}

    private static final Pattern MEM_PAT = Pattern.compile("([0-9.]+)\\s*(GiB|MiB|KiB|GB|MB|KB)?");

    private static DockerStat readDockerStats(String container) {
        try {
            ProcessBuilder pb = new ProcessBuilder("docker", "stats", "--no-stream",
                "--format", "{{.CPUPerc}}|{{.MemUsage}}", container);
            pb.redirectErrorStream(true);
            Process p = pb.start();
            String line;
            try (BufferedReader br = new BufferedReader(new InputStreamReader(p.getInputStream()))) {
                line = br.readLine();
            }
            p.waitFor(3, TimeUnit.SECONDS);
            if (line == null || !line.contains("|")) return new DockerStat(0, 0);
            String[] parts = line.split("\\|", 2);
            double cpu = Double.parseDouble(parts[0].replace("%", "").trim());
            long mem = parseMem(parts[1].split("/")[0].trim());
            return new DockerStat(cpu, mem);
        } catch (Exception e) {
            return new DockerStat(0, 0);
        }
    }

    private static long parseMem(String s) {
        Matcher m = MEM_PAT.matcher(s);
        if (!m.find()) return 0;
        double v = Double.parseDouble(m.group(1));
        String unit = m.group(2) == null ? "MiB" : m.group(2);
        return switch (unit) {
            case "GiB", "GB" -> (long) (v * 1024);
            case "MiB", "MB" -> (long) v;
            case "KiB", "KB" -> (long) (v / 1024);
            default -> (long) v;
        };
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
