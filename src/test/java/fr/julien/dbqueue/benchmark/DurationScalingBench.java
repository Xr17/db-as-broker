package fr.julien.dbqueue.benchmark;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoDatabase;
import fr.julien.dbqueue.core.JobRepository;
import org.bson.Document;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Bench 13 — Duration × Workers scaling (SORTED, sans bucket).
 *
 * <p>Croise les durées de job cibles du talk avec les paliers de workers
 * demandés, en utilisant la méthodologie robuste :
 * warm-up jeté + {@link BenchSupport#repeats()} runs + médiane.
 *
 * <p>Durées : 10 ms, 50 ms, 100 ms, 250 ms.
 * Workers : 50, 100, 500.
 *
 * <p>Résultats stockés en JSON (réutilisable en slides) et en Markdown.
 */
public final class DurationScalingBench {

    private static final int[] DURATIONS_MS  = {10, 50, 100, 250};
    private static final int[] WORKER_COUNTS = {50, 100, 500};

    /** Nombre de jobs préchargés par cellule. Assez pour ne pas drainer en 10 s même à 500w. */
    private static final int JOBS_PER_CELL = 200_000;
    private static final int RUN_SECONDS    = 10;

    public static BenchResult run(MongoClient client, MongoDatabase db) throws Exception {
        JobRepository repo = new JobRepository(db);
        int repeats = BenchSupport.repeats();

        // [wIdx][dIdx]
        double[][] throughputs  = new double[WORKER_COUNTS.length][DURATIONS_MS.length];
        double[][] efficiencies = new double[WORKER_COUNTS.length][DURATIONS_MS.length];
        boolean[][] drained     = new boolean[WORKER_COUNTS.length][DURATIONS_MS.length];

        for (int wi = 0; wi < WORKER_COUNTS.length; wi++) {
            int workers = WORKER_COUNTS[wi];
            for (int di = 0; di < DURATIONS_MS.length; di++) {
                int durMs = DURATIONS_MS[di];
                System.out.printf("[Bench13] %d workers × %d ms%n", workers, durMs);

                // --- Warm-up (jeté) ---
                BenchSupport.resetCollection(db, repo);
                preload(repo, JOBS_PER_CELL);
                BenchSupport.logRun(0, 1, "warm-up");
                runOne(repo, workers, durMs);

                // --- N runs mesurés ---
                double[] tps = new double[repeats];
                for (int r = 0; r < repeats; r++) {
                    BenchSupport.resetCollection(db, repo);
                    preload(repo, JOBS_PER_CELL);
                    BenchSupport.logRun(r, repeats, "run");
                    RunResult res = runOne(repo, workers, durMs);
                    tps[r] = res.throughput();
                    if (r == 0) drained[wi][di] = res.processed() >= JOBS_PER_CELL;
                }

                double median = BenchSupport.median(tps);
                throughputs[wi][di]  = median;
                double theoretical   = workers * 1000.0 / durMs;
                efficiencies[wi][di] = median / theoretical * 100.0;

                BenchSupport.pauseBetweenSteps(workers + "w × " + durMs + "ms done");
            }
        }

        // ─── Markdown ────────────────────────────────────────────────────────
        StringBuilder md = new StringBuilder();
        md.append("SORTED (sans bucket) · ").append(JOBS_PER_CELL)
          .append(" jobs préchargés · warm-up ").append(BenchSupport.warmupSeconds())
          .append("s + ").append(repeats).append(" runs ").append(RUN_SECONDS)
          .append("s (médiane).\n\n");

        md.append("### Débit (msg/s)\n\n");
        appendTable(md, throughputs, drained, "%.0f");

        md.append("\n### Efficacité (%% du théorique)\n\n");
        appendTable(md, efficiencies, null, "%.0f%%");

        md.append("\n⚠️ = queue épuisée pendant un run (chiffre sous-estimé).\n");

        // ─── JSON ─────────────────────────────────────────────────────────────
        List<Map<String, Object>> matrix = new ArrayList<>();
        for (int wi = 0; wi < WORKER_COUNTS.length; wi++) {
            for (int di = 0; di < DURATIONS_MS.length; di++) {
                Map<String, Object> row = new LinkedHashMap<>();
                row.put("workers",         WORKER_COUNTS[wi]);
                row.put("job_duration_ms", DURATIONS_MS[di]);
                row.put("throughput_msg_s", throughputs[wi][di]);
                row.put("efficiency_pct",   efficiencies[wi][di]);
                row.put("drained",          drained[wi][di]);
                matrix.add(row);
            }
        }

        Map<String, Object> params = new LinkedHashMap<>();
        params.put("mode",              "SORTED");
        params.put("jobs_per_cell",     JOBS_PER_CELL);
        params.put("run_seconds",       RUN_SECONDS);
        List<Integer> wc = new ArrayList<>(); for (int w : WORKER_COUNTS) wc.add(w);
        List<Integer> ds = new ArrayList<>(); for (int d : DURATIONS_MS)  ds.add(d);
        params.put("worker_counts",     wc);
        params.put("job_durations_ms",  ds);

        return BenchResult.of(md.toString(),
            "name",   "Duration × Workers scaling (SORTED, sans bucket)",
            "params", params,
            "matrix", matrix);
    }

    // ─── Helpers ──────────────────────────────────────────────────────────────

    private static void appendTable(StringBuilder md, double[][] data,
                                    boolean[][] drained, String fmt) {
        md.append("| Durée / Workers |");
        for (int w : WORKER_COUNTS) md.append(" ").append(w).append("w |");
        md.append("\n|---|");
        for (int ignored : WORKER_COUNTS) md.append("---:|");
        md.append("\n");
        for (int di = 0; di < DURATIONS_MS.length; di++) {
            md.append("| ").append(DURATIONS_MS[di]).append(" ms |");
            for (int wi = 0; wi < WORKER_COUNTS.length; wi++) {
                String drainMark = (drained != null && drained[wi][di]) ? " ⚠️" : "";
                md.append(" ").append(String.format(fmt, data[wi][di])).append(drainMark).append(" |");
            }
            md.append("\n");
        }
    }

    private static RunResult runOne(JobRepository repo, int workerCount, int durMs) throws Exception {
        AtomicInteger processed = new AtomicInteger();
        AtomicLong    latencySum = new AtomicLong();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(RUN_SECONDS);

        ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor();
        long start = System.nanoTime();

        for (int i = 0; i < workerCount; i++) {
            final String workerId = "ds-" + durMs + "-" + i;
            pool.submit(() -> {
                int emptyStreak = 0;
                while (System.nanoTime() < deadline) {
                    var locked = repo.lockNext(workerId, Instant.now());
                    if (locked.isEmpty()) {
                        if (++emptyStreak >= 100) return;   // queue épuisée
                        try { Thread.sleep(2); } catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
                        continue;
                    }
                    emptyStreak = 0;
                    long jobStart = System.nanoTime();
                    if (durMs > 0) {
                        try { Thread.sleep(durMs); } catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
                    }
                    repo.markDone(locked.get().id(), Instant.now());
                    processed.incrementAndGet();
                    latencySum.addAndGet(System.nanoTime() - jobStart);
                }
            });
        }
        pool.shutdown();
        pool.awaitTermination(RUN_SECONDS + 30L, TimeUnit.SECONDS);

        long elapsed = System.nanoTime() - start;
        double throughput = processed.get() / (elapsed / 1e9);
        return new RunResult(throughput, processed.get());
    }

    private static void preload(JobRepository repo, int n) {
        repo.collection().deleteMany(new Document());
        BenchSupport.preload(repo, n);
    }

    private record RunResult(double throughput, int processed) {}
}
