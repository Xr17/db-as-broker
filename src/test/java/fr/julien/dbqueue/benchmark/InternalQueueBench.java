package fr.julien.dbqueue.benchmark;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoDatabase;
import fr.julien.dbqueue.core.Job;
import fr.julien.dbqueue.core.JobRepository;
import org.bson.Document;
import org.bson.types.ObjectId;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Bench 24 — Queue interne : comparaison étendue.
 *
 * <p>Modes :
 * <ul>
 *   <li><b>SORTED</b>     : baseline, W findOneAndUpdate concurrents.</li>
 *   <li><b>BUCKETED(32)</b>: contention spread sur K=32 top-docs.</li>
 *   <li><b>IQ_1F</b>      : 1 fetcher, batch=50. Trouve le plafond du fetcher unique.</li>
 *   <li><b>IQ_AUTO</b>    : fetchers = max(1, W/50), batch=50.
 *       Teste si l'ajout de fetchers repousse le plafond.</li>
 * </ul>
 *
 * <p>Workers montés jusqu'à 500 pour observer la saturation.
 */
public final class InternalQueueBench {

    private static final int JOBS_PER_RUN  = 100_000;
    private static final int[] WORKER_COUNTS = {10, 50, 100, 200, 500, 1000};
    private static final int DURATION_SECONDS = 5;
    private static final int FETCH_SIZE    = 50;
    private static final int BUCKETS_K     = 32;
    /** 1 fetcher par tranche de WORKERS_PER_FETCHER workers en mode AUTO. */
    private static final int WORKERS_PER_FETCHER = 50;

    enum Mode { SORTED, BUCKETED_32, IQ_1F, IQ_AUTO }

    public static BenchResult run(MongoClient client, MongoDatabase db) throws Exception {
        JobRepository repo = new JobRepository(db);
        int repeats = BenchSupport.repeats();

        double[][] throughput = new double[Mode.values().length][WORKER_COUNTS.length];
        double[][] confPerOp  = new double[Mode.values().length][WORKER_COUNTS.length];
        int[][]    fetcherCnt = new int[Mode.values().length][WORKER_COUNTS.length];

        for (int wIdx = 0; wIdx < WORKER_COUNTS.length; wIdx++) {
            int workers = WORKER_COUNTS[wIdx];
            BenchSupport.logStep("Bench24", wIdx, WORKER_COUNTS.length, workers);

            for (Mode mode : Mode.values()) {
                System.out.printf("    [mode %s, %d workers]%n", mode, workers);
                int nFetchers = fetchersFor(mode, workers);
                fetcherCnt[mode.ordinal()][wIdx] = nFetchers;

                // Warm-up
                preloadFor(db, repo, mode);
                BenchSupport.logRun(0, 1, "warm-up");
                runOne(db, repo, workers, mode, BenchSupport.warmupSeconds());

                // N runs mesurés
                double[] tps = new double[repeats];
                double[] cpo = new double[repeats];
                for (int r = 0; r < repeats; r++) {
                    preloadFor(db, repo, mode);
                    BenchSupport.logRun(r, repeats, "run");
                    Result res = runOne(db, repo, workers, mode, DURATION_SECONDS);
                    tps[r] = res.throughput;
                    cpo[r] = res.confPerOp();
                }
                throughput[mode.ordinal()][wIdx] = BenchSupport.median(tps);
                confPerOp[mode.ordinal()][wIdx]  = BenchSupport.median(cpo);

                if (mode != Mode.values()[Mode.values().length - 1]) {
                    BenchSupport.pauseBetweenSteps("avant mode suivant");
                }
            }

            if (wIdx < WORKER_COUNTS.length - 1) {
                BenchSupport.pauseBetweenSteps("avant palier suivant");
            }
        }

        return formatReport(throughput, confPerOp, fetcherCnt);
    }

    private static int fetchersFor(Mode mode, int workers) {
        return switch (mode) {
            case IQ_1F   -> 1;
            case IQ_AUTO -> Math.max(1, workers / WORKERS_PER_FETCHER);
            default      -> 0; // pas de fetcher dédié
        };
    }

    private static void preloadFor(MongoDatabase db, JobRepository repo, Mode mode) {
        BenchSupport.resetCollection(db, repo);
        if (mode == Mode.BUCKETED_32) {
            BenchSupport.preloadWithBuckets(repo, JOBS_PER_RUN, BUCKETS_K);
        } else {
            BenchSupport.preload(repo, JOBS_PER_RUN);
        }
    }

    private static Result runOne(MongoDatabase db, JobRepository repo, int workerCount,
                                  Mode mode, int durationSeconds) throws Exception {
        long conflictsBefore = readWriteConflicts(db);
        AtomicInteger processed = new AtomicInteger();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(durationSeconds);

        ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor();
        long start = System.nanoTime();

        switch (mode) {
            case SORTED      -> submitSorted(repo, pool, workerCount, deadline, processed);
            case BUCKETED_32 -> submitBucketed(repo, pool, workerCount, deadline, processed);
            case IQ_1F       -> submitInternalQueue(repo, pool, workerCount, 1, deadline, processed);
            case IQ_AUTO     -> submitInternalQueue(repo, pool, workerCount,
                                    fetchersFor(mode, workerCount), deadline, processed);
        }

        pool.shutdown();
        pool.awaitTermination(durationSeconds + 15L, TimeUnit.SECONDS);

        long elapsed = System.nanoTime() - start;
        long conflictsAfter = readWriteConflicts(db);
        double tp = processed.get() / (elapsed / 1e9);
        return new Result(tp, conflictsAfter - conflictsBefore, processed.get());
    }

    // ─── SORTED ──────────────────────────────────────────────────────────────

    private static void submitSorted(JobRepository repo, ExecutorService pool,
                                      int workers, long deadline, AtomicInteger processed) {
        for (int i = 0; i < workers; i++) {
            String wid = "s-" + i;
            pool.submit(() -> {
                int streak = 0;
                while (System.nanoTime() < deadline) {
                    Optional<Job> j = repo.lockNext(wid, Instant.now());
                    if (j.isEmpty()) { if (++streak >= 300) return; continue; }
                    streak = 0;
                    repo.markDone(j.get().id(), Instant.now());
                    processed.incrementAndGet();
                }
            });
        }
    }

    // ─── BUCKETED ────────────────────────────────────────────────────────────

    private static void submitBucketed(JobRepository repo, ExecutorService pool,
                                        int workers, long deadline, AtomicInteger processed) {
        for (int i = 0; i < workers; i++) {
            String wid = "b-" + i;
            pool.submit(() -> {
                int streak = 0;
                while (System.nanoTime() < deadline) {
                    int bucket = ThreadLocalRandom.current().nextInt(BUCKETS_K);
                    Optional<Job> j = repo.lockNextBucketed(wid, Instant.now(), bucket);
                    if (j.isEmpty()) { if (++streak >= BUCKETS_K * 50) return; continue; }
                    streak = 0;
                    repo.markDone(j.get().id(), Instant.now());
                    processed.incrementAndGet();
                }
            });
        }
    }

    // ─── INTERNAL QUEUE ──────────────────────────────────────────────────────

    private static void submitInternalQueue(JobRepository repo, ExecutorService pool,
                                             int workerCount, int fetcherCount,
                                             long deadline, AtomicInteger processed) {
        int cap = FETCH_SIZE * fetcherCount * 6;
        BlockingQueue<Job> queue = new LinkedBlockingQueue<>(cap);
        AtomicInteger activeFetchers = new AtomicInteger(fetcherCount);
        AtomicBoolean allFetchersDone = new AtomicBoolean(false);

        for (int f = 0; f < fetcherCount; f++) {
            pool.submit(() -> fetcherLoop(repo, queue, activeFetchers, allFetchersDone, deadline));
        }
        for (int i = 0; i < workerCount; i++) {
            pool.submit(() -> consumerLoop(repo, queue, allFetchersDone, deadline, processed));
        }
    }

    /**
     * Fetcher : 2 appels par cycle.
     * <ol>
     *   <li>{@code lockBatchWithId(batchId, N)} — find N IDs + updateMany (2 RTT internes)</li>
     *   <li>{@code findLockedByBatchId(batchId)} — re-fetch via idx_reserved (1 RTT)</li>
     * </ol>
     * Plusieurs fetchers peuvent tourner en parallèle — chacun a son propre batchId.
     */
    private static void fetcherLoop(JobRepository repo, BlockingQueue<Job> queue,
                                     AtomicInteger activeFetchers,
                                     AtomicBoolean allFetchersDone, long deadline) {
        try {
            while (System.nanoTime() < deadline) {
                // Refetch seulement si la queue est sous le seuil bas
                if (queue.size() < FETCH_SIZE) {
                    String batchId = UUID.randomUUID().toString();
                    int locked = repo.lockBatchWithId(batchId, Instant.now(), FETCH_SIZE);

                    if (locked == 0) {
                        Thread.sleep(1);
                        continue;
                    }

                    List<Job> jobs = repo.findLockedByBatchId(batchId);
                    for (Job job : jobs) {
                        queue.put(job);
                    }
                } else {
                    Thread.yield();
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            if (activeFetchers.decrementAndGet() == 0) {
                allFetchersDone.set(true);
            }
        }
    }

    /** Consumer : lecture mémoire, zéro lock Mongo. */
    private static void consumerLoop(JobRepository repo, BlockingQueue<Job> queue,
                                      AtomicBoolean allFetchersDone, long deadline,
                                      AtomicInteger processed) {
        int streak = 0;
        try {
            while (System.nanoTime() < deadline) {
                Job job = queue.poll(10, TimeUnit.MILLISECONDS);
                if (job == null) {
                    if (allFetchersDone.get() && ++streak >= 5) return;
                    continue;
                }
                streak = 0;
                repo.markDone(job.id(), Instant.now());
                processed.incrementAndGet();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    // ─── Stats ───────────────────────────────────────────────────────────────

    private static long readWriteConflicts(MongoDatabase db) {
        Document status = db.runCommand(new Document("serverStatus", 1));
        Document metrics = status.get("metrics", Document.class);
        if (metrics == null) return 0;
        Document op = metrics.get("operation", Document.class);
        if (op == null) return 0;
        Number n = (Number) op.get("writeConflicts");
        return n == null ? 0 : n.longValue();
    }

    // ─── Rapport ─────────────────────────────────────────────────────────────

    private static BenchResult formatReport(double[][] throughput, double[][] confPerOp,
                                             int[][] fetcherCnt) {
        StringBuilder md = new StringBuilder();
        md.append(JOBS_PER_RUN).append(" jobs préchargés par cellule. ")
          .append("Durée = ").append(DURATION_SECONDS).append("s. ")
          .append("Warm-up ").append(BenchSupport.warmupSeconds()).append("s, ")
          .append(BenchSupport.repeats()).append(" runs, **médiane**.\n\n");

        md.append("Modes :\n");
        md.append("- **SORTED** : baseline.\n");
        md.append("- **BUCKETED(32)** : spread contention sur K=32 top-docs.\n");
        md.append("- **IQ(1F,b=50)** : 1 fetcher fixe, batch=50.\n");
        md.append("- **IQ(AUTO,b=50)** : fetchers = max(1, W/").append(WORKERS_PER_FETCHER)
          .append(") — scale avec les workers.\n\n");

        // throughput table
        md.append("### Throughput (msg/s)\n\n");
        md.append("| Workers | SORTED | BUCKETED(32) | IQ 1F | IQ AUTO (fetchers) |\n");
        md.append("|--------:|-------:|-------------:|------:|-------------------:|\n");
        for (int wIdx = 0; wIdx < WORKER_COUNTS.length; wIdx++) {
            int nf = fetcherCnt[Mode.IQ_AUTO.ordinal()][wIdx];
            md.append(String.format("| %d | %.0f | %.0f | %.0f | %.0f (%dF) |%n",
                WORKER_COUNTS[wIdx],
                throughput[Mode.SORTED.ordinal()][wIdx],
                throughput[Mode.BUCKETED_32.ordinal()][wIdx],
                throughput[Mode.IQ_1F.ordinal()][wIdx],
                throughput[Mode.IQ_AUTO.ordinal()][wIdx], nf));
        }
        md.append("\n");

        // conflicts table
        md.append("### Retries WiredTiger / op\n\n");
        md.append("| Workers | SORTED | BUCKETED(32) | IQ 1F | IQ AUTO |\n");
        md.append("|--------:|-------:|-------------:|------:|--------:|\n");
        for (int wIdx = 0; wIdx < WORKER_COUNTS.length; wIdx++) {
            md.append(String.format("| %d | %.2f | %.2f | %.2f | %.2f |%n",
                WORKER_COUNTS[wIdx],
                confPerOp[Mode.SORTED.ordinal()][wIdx],
                confPerOp[Mode.BUCKETED_32.ordinal()][wIdx],
                confPerOp[Mode.IQ_1F.ordinal()][wIdx],
                confPerOp[Mode.IQ_AUTO.ordinal()][wIdx]));
        }

        // JSON data
        List<Map<String, Object>> series = new ArrayList<>();
        for (int wIdx = 0; wIdx < WORKER_COUNTS.length; wIdx++) {
            Map<String, Object> tpMap = new LinkedHashMap<>();
            tpMap.put("SORTED",      throughput[Mode.SORTED.ordinal()][wIdx]);
            tpMap.put("BUCKETED_32", throughput[Mode.BUCKETED_32.ordinal()][wIdx]);
            tpMap.put("IQ_1F",       throughput[Mode.IQ_1F.ordinal()][wIdx]);
            tpMap.put("IQ_AUTO",     throughput[Mode.IQ_AUTO.ordinal()][wIdx]);

            Map<String, Object> cpMap = new LinkedHashMap<>();
            cpMap.put("SORTED",      confPerOp[Mode.SORTED.ordinal()][wIdx]);
            cpMap.put("BUCKETED_32", confPerOp[Mode.BUCKETED_32.ordinal()][wIdx]);
            cpMap.put("IQ_1F",       confPerOp[Mode.IQ_1F.ordinal()][wIdx]);
            cpMap.put("IQ_AUTO",     confPerOp[Mode.IQ_AUTO.ordinal()][wIdx]);

            Map<String, Object> pt = new LinkedHashMap<>();
            pt.put("workers", WORKER_COUNTS[wIdx]);
            pt.put("fetchers_auto", fetcherCnt[Mode.IQ_AUTO.ordinal()][wIdx]);
            pt.put("throughput", tpMap);
            pt.put("conflicts_per_op", cpMap);
            series.add(pt);
        }

        Map<String, Object> params = new LinkedHashMap<>();
        params.put("jobs_per_run", JOBS_PER_RUN);
        params.put("duration_sec", DURATION_SECONDS);
        params.put("fetch_size", FETCH_SIZE);
        params.put("buckets_k", BUCKETS_K);
        params.put("workers_per_fetcher", WORKERS_PER_FETCHER);
        params.put("warmup_sec", BenchSupport.warmupSeconds());
        params.put("repeats", BenchSupport.repeats());

        return BenchResult.of(md.toString(),
            "name", "Queue interne étendue (SORTED / BUCKETED / IQ-1F / IQ-AUTO)",
            "params", params,
            "series", series);
    }

    private record Result(double throughput, long writeConflictsDelta, int processed) {
        double confPerOp() {
            return processed == 0 ? 0 : (double) writeConflictsDelta / processed;
        }
    }
}
