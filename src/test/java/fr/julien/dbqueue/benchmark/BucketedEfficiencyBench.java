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
 * Bench 11 — Matrice d'efficacité SORTED vs BUCKETED (avec fallback).
 *
 * <p>Reprend les axes de Bench 8 (workers × job_duration) mais avec deux modes
 * de polling pour identifier où le bucketing récupère l'efficacité perdue.
 *
 * <p>Bench 8 a montré qu'à faible durée de job (≤10 ms), l'efficacité plonge
 * à 10-20 % sous l'effet de la contention. Question : BUCKETED(32) rétablit-il
 * l'efficacité dans cette zone ?
 *
 * <p>Mode BUCKETED implémenté avec <b>fallback no-bucket</b> : si 2 tirages
 * consécutifs renvoient un bucket vide, le worker fallback sur {@code lockNext}
 * (sans filtre bucket) une fois. Évite les empty returns en cascade quand la
 * queue se vide. Comportement attendu en prod, donc activé par défaut.
 *
 * <p>L'efficacité = {@code throughput_réel / throughput_théorique}
 * où {@code throughput_théorique = workers × 1000 / job_duration_ms}.
 */
public final class BucketedEfficiencyBench {

    private static final int[] DURATIONS_MS = {1, 10, 25, 50, 100, 250};
    private static final int[] WORKER_COUNTS = {10, 25, 50, 100};
    private static final int BUCKETS_K = 32;
    private static final int PRELOAD_PER_CELL = 50_000;
    private static final int RUN_DURATION_SECONDS = 5;

    public enum Mode { SORTED, BUCKETED }

    public static BenchResult run(MongoClient client, MongoDatabase db) throws Exception {
        JobRepository repo = new JobRepository(db);
        int repeats = BenchSupport.repeats();

        // [mode][workerIdx][durationIdx]
        int M = Mode.values().length;
        double[][][] throughput = new double[M][WORKER_COUNTS.length][DURATIONS_MS.length];
        double[][][] efficiency = new double[M][WORKER_COUNTS.length][DURATIONS_MS.length];
        long[][][] p50 = new long[M][WORKER_COUNTS.length][DURATIONS_MS.length];
        long[][][] p99 = new long[M][WORKER_COUNTS.length][DURATIONS_MS.length];
        boolean[][][] drained = new boolean[M][WORKER_COUNTS.length][DURATIONS_MS.length];

        int cellIdx = 0;
        int totalCells = M * WORKER_COUNTS.length * DURATIONS_MS.length;

        for (Mode mode : Mode.values()) {
            for (int wi = 0; wi < WORKER_COUNTS.length; wi++) {
                for (int di = 0; di < DURATIONS_MS.length; di++) {
                    int workers = WORKER_COUNTS[wi];
                    int durationMs = DURATIONS_MS[di];
                    cellIdx++;
                    System.out.printf("  [Bench11] cell %d/%d : mode=%s, workers=%d, job=%dms%n",
                        cellIdx, totalCells, mode, workers, durationMs);

                    // Warm-up jeté.
                    preloadFor(db, repo, mode);
                    BenchSupport.logRun(0, 1, "warm-up");
                    runOne(repo, workers, durationMs, mode, BenchSupport.warmupSeconds());

                    // N runs.
                    double[] tps = new double[repeats];
                    long[] p50s = new long[repeats];
                    long[] p99s = new long[repeats];
                    boolean anyDrained = false;
                    for (int r = 0; r < repeats; r++) {
                        preloadFor(db, repo, mode);
                        BenchSupport.logRun(r, repeats, "run");
                        Result res = runOne(repo, workers, durationMs, mode, RUN_DURATION_SECONDS);
                        tps[r] = res.throughput;
                        p50s[r] = res.p50Ms;
                        p99s[r] = res.p99Ms;
                        if (res.processed >= PRELOAD_PER_CELL) anyDrained = true;
                    }
                    double tpMed = BenchSupport.median(tps);
                    double theoretical = workers * 1000.0 / durationMs;
                    double eff = theoretical == 0 ? 0 : tpMed / theoretical * 100;

                    throughput[mode.ordinal()][wi][di] = tpMed;
                    efficiency[mode.ordinal()][wi][di] = eff;
                    p50[mode.ordinal()][wi][di] = BenchSupport.medianLong(p50s);
                    p99[mode.ordinal()][wi][di] = BenchSupport.medianLong(p99s);
                    drained[mode.ordinal()][wi][di] = anyDrained;
                }
            }
        }

        return formatReport(throughput, efficiency, p50, p99, drained);
    }

    private static void preloadFor(MongoDatabase db, JobRepository repo, Mode mode) {
        BenchSupport.resetCollection(db, repo);
        if (mode == Mode.BUCKETED) {
            BenchSupport.preloadWithBuckets(repo, PRELOAD_PER_CELL, BUCKETS_K);
        } else {
            BenchSupport.preload(repo, PRELOAD_PER_CELL);
        }
    }

    private static Result runOne(JobRepository repo, int workerCount, int jobDurationMs,
                                  Mode mode, int durationSeconds) throws Exception {
        AtomicInteger processed = new AtomicInteger();
        // Latences end-to-end par job (lock + processing + done), en nanos.
        ConcurrentLinkedQueue<Long> latencies = new ConcurrentLinkedQueue<>();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(durationSeconds);

        ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor();
        long start = System.nanoTime();

        for (int i = 0; i < workerCount; i++) {
            String workerId = "eff-" + mode.name() + "-" + jobDurationMs + "-" + i;
            pool.submit(() -> {
                if (mode == Mode.SORTED) {
                    sortedLoop(repo, workerId, deadline, processed, latencies, jobDurationMs);
                } else {
                    bucketedLoop(repo, workerId, deadline, processed, latencies, jobDurationMs);
                }
            });
        }
        pool.shutdown();
        pool.awaitTermination(durationSeconds + 10L, TimeUnit.SECONDS);

        long elapsedNs = System.nanoTime() - start;
        double throughput = processed.get() / (elapsedNs / 1e9);

        long[] latArr = latencies.stream().mapToLong(Long::longValue).toArray();
        long[] pp = latArr.length == 0 ? new long[]{0, 0} : Percentiles.computeMs(latArr, 0.50, 0.99);

        return new Result(throughput, processed.get(), pp[0], pp[1]);
    }

    private static void sortedLoop(JobRepository repo, String workerId, long deadline,
                                    AtomicInteger processed, ConcurrentLinkedQueue<Long> latencies,
                                    int jobDurationMs) {
        int emptyStreak = 0;
        while (System.nanoTime() < deadline) {
            long t0 = System.nanoTime();
            Optional<Job> locked = repo.lockNext(workerId, Instant.now());
            if (locked.isEmpty()) {
                if (++emptyStreak >= 50) return;
                try { Thread.sleep(2); }
                catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
                continue;
            }
            emptyStreak = 0;
            if (jobDurationMs > 0) {
                try { Thread.sleep(jobDurationMs); }
                catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
            }
            repo.markDone(locked.get().id(), Instant.now());
            latencies.add(System.nanoTime() - t0);
            processed.incrementAndGet();
        }
    }

    /**
     * Boucle BUCKETED avec <b>fallback no-bucket</b> : si 2 tirages consécutifs
     * sur un bucket renvoient vide, le worker fait un {@code lockNext} sans
     * filtre bucket. Évite que les workers loop sur des empty returns quand la
     * queue se vide globalement.
     */
    private static void bucketedLoop(JobRepository repo, String workerId, long deadline,
                                      AtomicInteger processed, ConcurrentLinkedQueue<Long> latencies,
                                      int jobDurationMs) {
        int emptyStreak = 0;
        int bucketMisses = 0;
        while (System.nanoTime() < deadline) {
            long t0 = System.nanoTime();
            int bucket = ThreadLocalRandom.current().nextInt(BUCKETS_K);
            Optional<Job> locked = repo.lockNextBucketed(workerId, Instant.now(), bucket);
            if (locked.isEmpty()) {
                bucketMisses++;
                // Fallback après 2 misses : peut-être que d'autres buckets ont des jobs.
                if (bucketMisses >= 2) {
                    locked = repo.lockNext(workerId, Instant.now());
                    bucketMisses = 0;
                }
            } else {
                bucketMisses = 0;
            }

            if (locked.isEmpty()) {
                if (++emptyStreak >= BUCKETS_K * 50) return;
                try { Thread.sleep(2); }
                catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
                continue;
            }
            emptyStreak = 0;
            if (jobDurationMs > 0) {
                try { Thread.sleep(jobDurationMs); }
                catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
            }
            repo.markDone(locked.get().id(), Instant.now());
            latencies.add(System.nanoTime() - t0);
            processed.incrementAndGet();
        }
    }

    private static BenchResult formatReport(double[][][] throughput, double[][][] efficiency,
                                             long[][][] p50, long[][][] p99,
                                             boolean[][][] drained) {
        StringBuilder md = new StringBuilder();
        md.append("Reprend la matrice de Bench 8 (workers × job_duration) mais ajoute le mode ")
          .append("**BUCKETED(K=").append(BUCKETS_K).append(") avec fallback no-bucket** ")
          .append("pour identifier où le bucketing récupère l'efficacité perdue.\n\n");
        md.append(PRELOAD_PER_CELL).append(" jobs préchargés / cellule. Mesure ")
          .append(RUN_DURATION_SECONDS).append("s. Warm-up ")
          .append(BenchSupport.warmupSeconds()).append("s puis ")
          .append(BenchSupport.repeats()).append(" runs / cellule, médiane.\n\n");
        md.append("L'_efficacité_ = throughput réel / throughput théorique ")
          .append("(workers × 1000 / job_duration). 100 % = la queue Mongo n'ajoute rien.\n\n");

        md.append("**Fallback BUCKETED** : si 2 tirages consécutifs sur un bucket aléatoire ")
          .append("renvoient vide, le worker fait un `lockNext` sans filtre bucket. ")
          .append("Évite les empty returns en cascade quand la queue se vide.\n\n");

        // ─── Tableau efficacité SORTED ───
        md.append("### Efficacité SORTED (% du théorique)\n\n");
        renderEfficiencyTable(md, efficiency[Mode.SORTED.ordinal()], drained[Mode.SORTED.ordinal()]);

        // ─── Tableau efficacité BUCKETED ───
        md.append("### Efficacité BUCKETED(").append(BUCKETS_K).append(") avec fallback (% du théorique)\n\n");
        renderEfficiencyTable(md, efficiency[Mode.BUCKETED.ordinal()], drained[Mode.BUCKETED.ordinal()]);

        // ─── Ratio BUCKETED / SORTED ───
        md.append("### Ratio efficacité BUCKETED / SORTED\n\n");
        md.append("| Job duration |");
        for (int w : WORKER_COUNTS) md.append(" ").append(w).append("w |");
        md.append("\n|---|");
        for (int w : WORKER_COUNTS) md.append("---:|");
        md.append("\n");
        for (int di = 0; di < DURATIONS_MS.length; di++) {
            md.append("| ").append(DURATIONS_MS[di]).append(" ms |");
            for (int wi = 0; wi < WORKER_COUNTS.length; wi++) {
                double effS = efficiency[Mode.SORTED.ordinal()][wi][di];
                double effB = efficiency[Mode.BUCKETED.ordinal()][wi][di];
                double ratio = effS > 0 ? effB / effS : 0;
                md.append(String.format(" %.2f× |", ratio));
            }
            md.append("\n");
        }
        md.append("\n");

        // ─── Tableau throughput SORTED ───
        md.append("### Throughput SORTED (msg/s)\n\n");
        renderThroughputTable(md, throughput[Mode.SORTED.ordinal()], drained[Mode.SORTED.ordinal()]);

        // ─── Tableau throughput BUCKETED ───
        md.append("### Throughput BUCKETED(").append(BUCKETS_K).append(") (msg/s)\n\n");
        renderThroughputTable(md, throughput[Mode.BUCKETED.ordinal()], drained[Mode.BUCKETED.ordinal()]);

        // ─── Latence p99 SORTED ───
        md.append("### Latence p99 SORTED (ms)\n\n");
        renderLatencyTable(md, p99[Mode.SORTED.ordinal()]);

        // ─── Latence p99 BUCKETED ───
        md.append("### Latence p99 BUCKETED(").append(BUCKETS_K).append(") (ms)\n\n");
        renderLatencyTable(md, p99[Mode.BUCKETED.ordinal()]);

        // ─── Ratio p99 BUCKETED / SORTED ───
        md.append("### Ratio p99 BUCKETED / SORTED\n\n");
        md.append("_<1.0 = BUCKETED a une meilleure p99 (queue d'attente plus courte). >1.0 = BUCKETED dégrade._\n\n");
        md.append("| Job duration |");
        for (int w : WORKER_COUNTS) md.append(" ").append(w).append("w |");
        md.append("\n|---|");
        for (int w : WORKER_COUNTS) md.append("---:|");
        md.append("\n");
        for (int di = 0; di < DURATIONS_MS.length; di++) {
            md.append("| ").append(DURATIONS_MS[di]).append(" ms |");
            for (int wi = 0; wi < WORKER_COUNTS.length; wi++) {
                long pS = p99[Mode.SORTED.ordinal()][wi][di];
                long pB = p99[Mode.BUCKETED.ordinal()][wi][di];
                double ratio = pS > 0 ? (double) pB / pS : 0;
                md.append(String.format(" %.2f× |", ratio));
            }
            md.append("\n");
        }
        md.append("\n");

        // ─── Mermaid charts (efficacité par mode) ───
        double effMax = 110;
        for (double[][] arr : efficiency) for (double[] row : arr) for (double v : row) {
            if (v > effMax) effMax = v;
        }

        Map<String, double[]> effSeriesS = new LinkedHashMap<>();
        Map<String, double[]> effSeriesB = new LinkedHashMap<>();
        for (int wi = 0; wi < WORKER_COUNTS.length; wi++) {
            effSeriesS.put(WORKER_COUNTS[wi] + " workers", efficiency[Mode.SORTED.ordinal()][wi]);
            effSeriesB.put(WORKER_COUNTS[wi] + " workers", efficiency[Mode.BUCKETED.ordinal()][wi]);
        }
        md.append("### Charts efficacité — SORTED\n\n");
        md.append(MermaidChart.multiLine(
            "Bench 11 — Efficacité SORTED (%) vs durée du job",
            "Job duration (ms)", DURATIONS_MS, "%", effMax * 1.1, effSeriesS));
        md.append("\n");

        md.append("### Charts efficacité — BUCKETED(").append(BUCKETS_K).append(") avec fallback\n\n");
        md.append(MermaidChart.multiLine(
            "Bench 11 — Efficacité BUCKETED (%) vs durée du job",
            "Job duration (ms)", DURATIONS_MS, "%", effMax * 1.1, effSeriesB));
        md.append("\n");

        md.append("**Lecture :**\n");
        md.append("- Aux **fortes durées de job (≥100 ms)**, SORTED et BUCKETED devraient tous deux ");
        md.append("converger vers 100 % : la contention est dérisoire quand le job dure 100× le ");
        md.append("polling Mongo. Le bucketing ne change rien.\n");
        md.append("- À **courte durée (≤10 ms)**, SORTED s'écroule (cf Bench 8) ; le bucketing **devrait** ");
        md.append("récupérer une partie de l'efficacité parce que la contention WT est divisée par K.\n");
        md.append("- Si le ratio BUCKETED/SORTED dépasse 1.0× partout, le bucketing est un gain systémique. ");
        md.append("S'il converge vers 1.0× aux hautes durées, c'est la signature attendue (bucketing inutile ");
        md.append("quand l'overhead Mongo n'est pas le goulot).\n");
        md.append("- Pour les cellules où SORTED était <50 % d'efficacité (zone rouge de Bench 8), le ratio ");
        md.append("indique combien de débit prod on récupère.\n");

        // ─── JSON data ───
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("jobs_per_cell", PRELOAD_PER_CELL);
        params.put("duration_sec_per_cell", RUN_DURATION_SECONDS);
        params.put("buckets_k", BUCKETS_K);
        params.put("fallback", "lockNext after 2 consecutive bucket misses");
        List<Integer> wc = new ArrayList<>();
        for (int w : WORKER_COUNTS) wc.add(w);
        params.put("worker_counts", wc);
        List<Integer> durations = new ArrayList<>();
        for (int d : DURATIONS_MS) durations.add(d);
        params.put("job_durations_ms", durations);
        params.put("warmup_sec", BenchSupport.warmupSeconds());
        params.put("repeats", BenchSupport.repeats());

        List<Map<String, Object>> matrix = new ArrayList<>();
        for (int di = 0; di < DURATIONS_MS.length; di++) {
            for (int wi = 0; wi < WORKER_COUNTS.length; wi++) {
                Map<String, Object> cell = new LinkedHashMap<>();
                cell.put("workers", WORKER_COUNTS[wi]);
                cell.put("job_duration_ms", DURATIONS_MS[di]);
                Map<String, Object> tpMap = new LinkedHashMap<>();
                tpMap.put("SORTED", throughput[Mode.SORTED.ordinal()][wi][di]);
                tpMap.put("BUCKETED_" + BUCKETS_K, throughput[Mode.BUCKETED.ordinal()][wi][di]);
                Map<String, Object> effMap = new LinkedHashMap<>();
                effMap.put("SORTED", efficiency[Mode.SORTED.ordinal()][wi][di]);
                effMap.put("BUCKETED_" + BUCKETS_K, efficiency[Mode.BUCKETED.ordinal()][wi][di]);
                Map<String, Object> p50Map = new LinkedHashMap<>();
                p50Map.put("SORTED", p50[Mode.SORTED.ordinal()][wi][di]);
                p50Map.put("BUCKETED_" + BUCKETS_K, p50[Mode.BUCKETED.ordinal()][wi][di]);
                Map<String, Object> p99Map = new LinkedHashMap<>();
                p99Map.put("SORTED", p99[Mode.SORTED.ordinal()][wi][di]);
                p99Map.put("BUCKETED_" + BUCKETS_K, p99[Mode.BUCKETED.ordinal()][wi][di]);
                Map<String, Object> drainedMap = new LinkedHashMap<>();
                drainedMap.put("SORTED", drained[Mode.SORTED.ordinal()][wi][di]);
                drainedMap.put("BUCKETED_" + BUCKETS_K, drained[Mode.BUCKETED.ordinal()][wi][di]);
                cell.put("throughput_msg_s", tpMap);
                cell.put("efficiency_pct", effMap);
                cell.put("p50_ms", p50Map);
                cell.put("p99_ms", p99Map);
                cell.put("drained", drainedMap);
                matrix.add(cell);
            }
        }

        return BenchResult.of(md.toString(),
            "name", "Bucketed efficiency (workers × duration, SORTED vs BUCKETED+fallback)",
            "params", params,
            "matrix", matrix);
    }

    private static void renderEfficiencyTable(StringBuilder md, double[][] eff, boolean[][] drained) {
        md.append("| Job duration |");
        for (int w : WORKER_COUNTS) md.append(" ").append(w).append("w |");
        md.append("\n|---|");
        for (int w : WORKER_COUNTS) md.append("---:|");
        md.append("\n");
        for (int di = 0; di < DURATIONS_MS.length; di++) {
            md.append("| ").append(DURATIONS_MS[di]).append(" ms |");
            for (int wi = 0; wi < WORKER_COUNTS.length; wi++) {
                String mark = drained[wi][di] ? " ⚠️" : "";
                md.append(String.format(" %.0f%%%s |", eff[wi][di], mark));
            }
            md.append("\n");
        }
        md.append("\n");
    }

    private static void renderLatencyTable(StringBuilder md, long[][] latencyMs) {
        md.append("| Job duration |");
        for (int w : WORKER_COUNTS) md.append(" ").append(w).append("w |");
        md.append("\n|---|");
        for (int w : WORKER_COUNTS) md.append("---:|");
        md.append("\n");
        for (int di = 0; di < DURATIONS_MS.length; di++) {
            md.append("| ").append(DURATIONS_MS[di]).append(" ms |");
            for (int wi = 0; wi < WORKER_COUNTS.length; wi++) {
                md.append(" ").append(latencyMs[wi][di]).append(" |");
            }
            md.append("\n");
        }
        md.append("\n");
    }

    private static void renderThroughputTable(StringBuilder md, double[][] tp, boolean[][] drained) {
        md.append("| Job duration |");
        for (int w : WORKER_COUNTS) md.append(" ").append(w).append("w |");
        md.append("\n|---|");
        for (int w : WORKER_COUNTS) md.append("---:|");
        md.append("\n");
        for (int di = 0; di < DURATIONS_MS.length; di++) {
            md.append("| ").append(DURATIONS_MS[di]).append(" ms |");
            for (int wi = 0; wi < WORKER_COUNTS.length; wi++) {
                String mark = drained[wi][di] ? " ⚠️" : "";
                md.append(String.format(" %.0f%s |", tp[wi][di], mark));
            }
            md.append("\n");
        }
        md.append("\n⚠️ = queue épuisée (mesure tronquée).\n\n");
    }

    private record Result(double throughput, int processed, long p50Ms, long p99Ms) {}
}
