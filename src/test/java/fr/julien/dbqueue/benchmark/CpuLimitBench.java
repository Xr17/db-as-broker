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
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Bench 20 — CPU limit sweep : impact des CPUs alloués au container mongod.
 *
 * <p>Pour chaque valeur dans {@link #CPU_LIMITS} :
 * <ol>
 *   <li>{@code docker update --cpus=X --memory=Xg dbqueue-mongo}</li>
 *   <li>Attente 3 s pour stabilisation</li>
 *   <li>Warm-up 5 s + 3 runs de 15 s · BUCKETED K=32 · 1000 workers · job 100 ms</li>
 *   <li>Sample CPU mongod via {@code docker stats} toutes les 2 s</li>
 * </ol>
 *
 * <p>Hypothèse : si le bottleneck est bien le CPU mongod, le débit devrait
 * croître quasi-linéairement avec les CPUs alloués jusqu'à ce qu'autre chose
 * sature (RAM, oplog, indexs).
 *
 * <p>Restaure la config d'origine à la fin via {@code docker update}.
 */
public final class CpuLimitBench {

    /** CPUs à tester. La valeur initiale du container est lue + restaurée.
     *  Démarrage à 4 : en dessous MongoDB se fait OOM-kill (cache WT ~1.5GB + working set). */
    private static final int[] CPU_LIMITS = {4, 6, 8, 10, 12};
    /** RAM allouée = max(MIN_RAM_MB, CPUs × 1 GiB). */
    private static final int   RAM_PER_CPU_GB  = 1;
    private static final int   MIN_RAM_MB      = 4096;
    private static final int   WORKERS         = 1000;
    private static final int   JOB_DURATION_MS = 100;
    private static final int   BUCKETS_K       = 32;
    private static final int   JOBS_PER_RUN    = 300_000;
    private static final int   RUN_SECONDS     = 15;

    public static BenchResult run(MongoClient client, MongoDatabase db) throws Exception {
        String container = System.getProperty("bench.mongoContainer", "dbqueue-mongo");
        JobRepository repo = new JobRepository(db);
        int repeats = BenchSupport.repeats();
        OperatingSystemMXBean os = (OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();

        // Snapshot config initiale
        ContainerLimits original = readLimits(container);
        System.out.printf("[Bench20] Config initiale : cpus=%.1f mem=%dMB%n",
            original.cpus, original.memoryMb);

        StringBuilder md = new StringBuilder();
        md.append("BUCKETED K=").append(BUCKETS_K).append(" · ").append(WORKERS)
          .append(" workers · job ").append(JOB_DURATION_MS).append(" ms · ").append(repeats)
          .append(" runs ").append(RUN_SECONDS).append("s (médiane) · container ").append(container).append(".\n\n");
        md.append("| CPUs alloués | RAM allouée | Débit (msg/s) | mongod CPU % moyen | Saturation |\n");
        md.append("|---:|---:|---:|---:|---|\n");

        List<Map<String, Object>> results = new ArrayList<>();

        try {
            for (int cpus : CPU_LIMITS) {
                int memMb = Math.max(MIN_RAM_MB, cpus * RAM_PER_CPU_GB * 1024);
                System.out.printf("[Bench20] === Limit: %d CPUs / %d MB ===%n", cpus, memMb);
                setLimits(container, cpus, memMb);
                Thread.sleep(3_000);  // laisse mongod s'adapter
                // Sanity check : mongod doit toujours répondre
                if (!isMongoAlive(repo)) {
                    System.err.printf("[Bench20] mongod ne répond plus après set %d CPUs / %d MB — skip%n",
                        cpus, memMb);
                    continue;
                }

                // Warm-up (jeté)
                BenchSupport.resetCollection(db, repo);
                preload(repo);
                System.out.println("  warm-up...");
                runOne(repo, BenchSupport.warmupSeconds(), null, container);

                // N runs mesurés
                double[] tps = new double[repeats];
                double[] mongoCpus = new double[repeats];
                for (int r = 0; r < repeats; r++) {
                    BenchSupport.resetCollection(db, repo);
                    preload(repo);
                    BenchSupport.logRun(r, repeats, "run");
                    List<DockerStat> dockerSamples = new ArrayList<>();
                    tps[r] = runOne(repo, RUN_SECONDS, dockerSamples, container);
                    mongoCpus[r] = dockerSamples.stream().mapToDouble(s -> s.cpuPct).average().orElse(0);
                }

                double medTp  = BenchSupport.median(tps);
                double medCpu = BenchSupport.median(mongoCpus);
                String saturation = cpuSaturationLabel(medCpu, cpus);

                md.append(String.format("| %d | %d MB | %.0f | %.0f%% | %s |%n",
                    cpus, memMb, medTp, medCpu, saturation));

                Map<String, Object> row = new LinkedHashMap<>();
                row.put("cpus_allocated",     cpus);
                row.put("memory_mb",          memMb);
                row.put("throughput_msg_s",   medTp);
                row.put("mongod_cpu_pct",     medCpu);
                row.put("saturation",         saturation);
                results.add(row);

                BenchSupport.pauseBetweenSteps(cpus + " CPUs");
            }
        } finally {
            // Restaurer config originale
            System.out.printf("[Bench20] Restauration : cpus=%.1f mem=%dMB%n",
                original.cpus, original.memoryMb);
            try { setLimits(container, (int) original.cpus, (int) original.memoryMb); }
            catch (Exception e) { System.err.println("Failed to restore: " + e.getMessage()); }
        }

        // Calcule l'efficacité de scaling (débit / CPUs)
        md.append("\n### Scaling efficiency (msg/s par CPU)\n\n");
        md.append("| CPUs | Débit | msg/s par CPU | Δ vs CPUs précédents |\n|---:|---:|---:|---:|\n");
        double prev = 0;
        for (Map<String, Object> row : results) {
            int cpus = (int) row.get("cpus_allocated");
            double tp = (double) row.get("throughput_msg_s");
            double perCpu = tp / cpus;
            String delta = prev == 0 ? "—" : String.format("%+.0f%%", (tp - prev) / prev * 100);
            md.append(String.format("| %d | %.0f | %.0f | %s |%n", cpus, tp, perCpu, delta));
            prev = tp;
        }

        Map<String, Object> params = new LinkedHashMap<>();
        params.put("cpu_limits",       intList(CPU_LIMITS));
        params.put("ram_per_cpu_gb",   RAM_PER_CPU_GB);
        params.put("workers",          WORKERS);
        params.put("job_duration_ms",  JOB_DURATION_MS);
        params.put("buckets_k",        BUCKETS_K);
        params.put("run_seconds",      RUN_SECONDS);
        params.put("repeats",          repeats);
        params.put("original_cpus",    original.cpus);
        params.put("original_memory_mb", original.memoryMb);

        return BenchResult.of(md.toString(),
            "name",   "CPU limit sweep mongod container (BUCKETED K=32, 1000w × 100ms)",
            "params", params,
            "series", results);
    }

    // ─── docker update / inspect ─────────────────────────────────────────────

    private record ContainerLimits(double cpus, long memoryMb) {}

    private static ContainerLimits readLimits(String container) {
        try {
            ProcessBuilder pb = new ProcessBuilder("docker", "inspect",
                "--format", "{{.HostConfig.NanoCpus}} {{.HostConfig.Memory}}", container);
            pb.redirectErrorStream(true);
            Process p = pb.start();
            String line;
            try (BufferedReader br = new BufferedReader(new InputStreamReader(p.getInputStream()))) {
                line = br.readLine();
            }
            p.waitFor(3, TimeUnit.SECONDS);
            if (line == null) return new ContainerLimits(0, 0);
            String[] parts = line.trim().split("\\s+");
            long nanoCpus = Long.parseLong(parts[0]);
            long memBytes = Long.parseLong(parts[1]);
            return new ContainerLimits(nanoCpus / 1e9, memBytes / (1024 * 1024));
        } catch (Exception e) {
            System.err.println("readLimits failed: " + e.getMessage());
            return new ContainerLimits(0, 0);
        }
    }

    private static boolean isMongoAlive(JobRepository repo) {
        try {
            repo.collection().countDocuments();
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    private static void setLimits(String container, int cpus, int memMb) throws Exception {
        ProcessBuilder pb = new ProcessBuilder("docker", "update",
            "--cpus=" + cpus,
            "--memory=" + memMb + "m",
            "--memory-swap=" + memMb + "m",
            container);
        pb.redirectErrorStream(true);
        Process p = pb.start();
        try (BufferedReader br = new BufferedReader(new InputStreamReader(p.getInputStream()))) {
            String line;
            while ((line = br.readLine()) != null) {
                System.out.println("    [docker] " + line);
            }
        }
        int ret = p.waitFor();
        if (ret != 0) throw new RuntimeException("docker update failed: " + ret);
    }

    // ─── docker stats sampling ───────────────────────────────────────────────

    private record DockerStat(double cpuPct, long memMb) {}

    private static final Pattern MEM_PAT = Pattern.compile("([0-9.]+)\\s*(GiB|MiB|KiB|GB|MB|KB)?");

    private static DockerStat readDockerStat(String container) {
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

    private static String cpuSaturationLabel(double cpuPct, int cpusAlloc) {
        double saturationPct = cpuPct / (cpusAlloc * 100.0) * 100.0;
        if (saturationPct >= 90) return "🔥 saturé (" + Math.round(saturationPct) + "%)";
        if (saturationPct >= 70) return "⚠️ presque (" + Math.round(saturationPct) + "%)";
        return "✅ marge (" + Math.round(saturationPct) + "%)";
    }

    // ─── Run ──────────────────────────────────────────────────────────────────

    private static double runOne(JobRepository repo, int durationSec,
                                 List<DockerStat> dockerSamples, String container) throws Exception {
        AtomicInteger processed = new AtomicInteger();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(durationSec);
        ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor();
        long start = System.nanoTime();

        Thread sampler = null;
        if (dockerSamples != null) {
            sampler = Thread.startVirtualThread(() -> {
                while (System.nanoTime() < deadline) {
                    try { Thread.sleep(2_000); } catch (InterruptedException e) { return; }
                    dockerSamples.add(readDockerStat(container));
                }
            });
        }

        for (int i = 0; i < WORKERS; i++) {
            final String workerId = "cl-" + i;
            pool.submit(() -> {
                int emptyStreak = 0;
                while (System.nanoTime() < deadline) {
                    var locked = repo.lockNextBucketed(workerId, Instant.now(),
                        ThreadLocalRandom.current().nextInt(BUCKETS_K));
                    if (locked.isEmpty()) {
                        if (++emptyStreak >= 50) return;
                        try { Thread.sleep(5); } catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
                        continue;
                    }
                    emptyStreak = 0;
                    try { Thread.sleep(JOB_DURATION_MS); } catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
                    repo.markDone(locked.get().id(), Instant.now());
                    processed.incrementAndGet();
                }
            });
        }
        pool.shutdown();
        pool.awaitTermination(durationSec + 30L, TimeUnit.SECONDS);
        if (sampler != null) { sampler.interrupt(); sampler.join(2000); }

        return processed.get() / ((System.nanoTime() - start) / 1e9);
    }

    private static void preload(JobRepository repo) {
        repo.collection().deleteMany(new Document());
        BenchSupport.preloadWithBuckets(repo, JOBS_PER_RUN, BUCKETS_K);
    }

    private static List<Integer> intList(int[] arr) {
        List<Integer> l = new ArrayList<>();
        for (int v : arr) l.add(v);
        return l;
    }
}
