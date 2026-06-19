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
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Bench 14 — Worker scaling : SORTED vs BUCKETED K=32 (job 50 ms).
 *
 * <p>Paliers : 1, 10, 25, 50, 100, 150, 200, 300, 500, 1000 workers.
 * Durée de job simulé : 50 ms (cas de référence du talk).
 * Buckets K : 32.
 *
 * <p>Métrique collectée par palier et par mode :
 * <ul>
 *   <li>Débit médian (msg/s) — warm-up 5s + 3 runs 10s</li>
 *   <li>WT write conflicts Δ par opération réussie</li>
 * </ul>
 *
 * <p>Alimente les slides Q1 / Q2 / Q2b / Q3 / Q4 / Q4b.
 */
public final class WorkerScalingBench {

    private static final int[] WORKER_COUNTS = {1, 10, 25, 50, 100, 150, 200, 300, 500, 1000};
    private static final int JOB_DURATION_MS = 50;
    private static final int BUCKETS_K       = 32;
    private static final int JOBS_PER_RUN    = 200_000;
    private static final int RUN_SECONDS     = 10;

    public enum Mode { SORTED, BUCKETED }

    public static BenchResult run(MongoClient client, MongoDatabase db) throws Exception {
        JobRepository repo = new JobRepository(db);
        int repeats = BenchSupport.repeats();

        int nw = WORKER_COUNTS.length;
        int nm = Mode.values().length;

        double[][] throughputs  = new double[nm][nw];
        double[][] confPerOp    = new double[nm][nw];
        long[][]   confDelta    = new long[nm][nw];

        StringBuilder md = new StringBuilder();
        md.append("SORTED vs BUCKETED(K=").append(BUCKETS_K).append(") · job ").append(JOB_DURATION_MS)
          .append(" ms · ").append(JOBS_PER_RUN).append(" jobs préchargés")
          .append(" · warm-up ").append(BenchSupport.warmupSeconds())
          .append("s + ").append(repeats).append(" runs ").append(RUN_SECONDS).append("s (médiane).\n\n");

        for (Mode mode : Mode.values()) {
            int mi = mode.ordinal();
            md.append("### Mode `").append(mode.name()).append("`\n\n");
            md.append("| Workers | Débit (msg/s) | WT conflicts Δ | Conflicts/op |\n");
            md.append("|--------:|--------------:|---------------:|-------------:|\n");

            for (int wi = 0; wi < nw; wi++) {
                int workers = WORKER_COUNTS[wi];
                System.out.printf("[Bench14-%s] %d workers%n", mode, workers);

                // Warm-up
                BenchSupport.resetCollection(db, repo);
                preload(repo, JOBS_PER_RUN, mode);
                BenchSupport.logRun(0, 1, "warm-up");
                runOne(client, db, repo, workers, mode);

                double[] tps = new double[repeats];
                long[]   cds = new long[repeats];
                for (int r = 0; r < repeats; r++) {
                    BenchSupport.resetCollection(db, repo);
                    preload(repo, JOBS_PER_RUN, mode);
                    BenchSupport.logRun(r, repeats, "run");
                    RunResult res = runOne(client, db, repo, workers, mode);
                    tps[r] = res.throughput();
                    cds[r] = res.conflictsDelta();
                }

                double medTp  = BenchSupport.median(tps);
                long   medCd  = BenchSupport.medianLong(cds);
                long   totalOps = Math.round(medTp * RUN_SECONDS);
                double cpo    = totalOps > 0 ? (double) medCd / totalOps : 0;

                throughputs[mi][wi] = medTp;
                confPerOp[mi][wi]   = cpo;
                confDelta[mi][wi]   = medCd;

                md.append(String.format("| %d | %.0f | %d | %.2f |%n", workers, medTp, medCd, cpo));

                BenchSupport.pauseBetweenSteps(mode + " " + workers + "w");
            }
            md.append("\n");
        }

        // ─── JSON ─────────────────────────────────────────────────────────────
        List<Map<String, Object>> series = new ArrayList<>();
        for (int wi = 0; wi < nw; wi++) {
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("workers", WORKER_COUNTS[wi]);
            row.put("job_duration_ms", JOB_DURATION_MS);
            Map<String, Object> th = new LinkedHashMap<>();
            Map<String, Object> cp = new LinkedHashMap<>();
            Map<String, Object> cd = new LinkedHashMap<>();
            for (Mode mode : Mode.values()) {
                String k = mode.name();
                th.put(k, throughputs[mode.ordinal()][wi]);
                cp.put(k, confPerOp[mode.ordinal()][wi]);
                cd.put(k, confDelta[mode.ordinal()][wi]);
            }
            row.put("throughput_msg_s",  th);
            row.put("conflicts_per_op",  cp);
            row.put("conflicts_delta",   cd);
            series.add(row);
        }

        Map<String, Object> params = new LinkedHashMap<>();
        params.put("job_duration_ms",  JOB_DURATION_MS);
        params.put("buckets_k",        BUCKETS_K);
        params.put("jobs_per_run",     JOBS_PER_RUN);
        params.put("run_seconds",      RUN_SECONDS);
        List<Integer> wc = new ArrayList<>(); for (int w : WORKER_COUNTS) wc.add(w);
        params.put("worker_counts",    wc);

        return BenchResult.of(md.toString(),
            "name",   "Worker scaling — SORTED vs BUCKETED K=32 (job 50ms)",
            "params", params,
            "series", series);
    }

    // ─── Run one palier ───────────────────────────────────────────────────────

    private static RunResult runOne(MongoClient client, MongoDatabase db,
                                    JobRepository repo, int workerCount, Mode mode) throws Exception {
        // Snapshot writeConflicts avant
        long wcBefore = readWriteConflicts(db);

        AtomicInteger processed = new AtomicInteger();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(RUN_SECONDS);
        ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor();
        long start = System.nanoTime();

        for (int i = 0; i < workerCount; i++) {
            final int bucket = (mode == Mode.BUCKETED) ? ThreadLocalRandom.current().nextInt(BUCKETS_K) : -1;
            final String workerId = "ws-" + i;
            pool.submit(() -> {
                int emptyStreak = 0;
                while (System.nanoTime() < deadline) {
                    var locked = (mode == Mode.BUCKETED)
                        ? repo.lockNextBucketed(workerId, Instant.now(),
                            ThreadLocalRandom.current().nextInt(BUCKETS_K))
                        : repo.lockNext(workerId, Instant.now());

                    if (locked.isEmpty()) {
                        if (++emptyStreak >= 100) return;
                        try { Thread.sleep(2); } catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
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
        pool.awaitTermination(RUN_SECONDS + 30L, TimeUnit.SECONDS);

        long elapsed = System.nanoTime() - start;
        double throughput = processed.get() / (elapsed / 1e9);
        long wcDelta = readWriteConflicts(db) - wcBefore;
        return new RunResult(throughput, processed.get(), wcDelta);
    }

    private static long readWriteConflicts(MongoDatabase db) {
        try {
            Document status = db.runCommand(new Document("serverStatus", 1));
            Document metrics = status.get("metrics", Document.class);
            if (metrics == null) return 0;
            Document operation = metrics.get("operation", Document.class);
            if (operation == null) return 0;
            Object wc = operation.get("writeConflicts");
            if (wc instanceof Number n) return n.longValue();
            return 0;
        } catch (Exception e) { return 0; }
    }

    private static void preload(JobRepository repo, int n, Mode mode) {
        repo.collection().deleteMany(new Document());
        if (mode == Mode.BUCKETED) {
            BenchSupport.preloadWithBuckets(repo, n, BUCKETS_K);
        } else {
            BenchSupport.preload(repo, n);
        }
    }

    private record RunResult(double throughput, int processed, long conflictsDelta) {}
}
