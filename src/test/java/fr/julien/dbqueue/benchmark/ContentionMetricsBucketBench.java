package fr.julien.dbqueue.benchmark;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoDatabase;
import fr.julien.dbqueue.core.Job;
import fr.julien.dbqueue.core.JobRepository;
import org.bson.Document;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Bench 6b — Contention WiredTiger : <b>sans bucket vs avec bucket</b>.
 *
 * <p>Pendant que le {@link ContentionMetricsBench} originel mesurait combien
 * de retries WT le serveur encaisse avec le polling unitaire trié, celui-ci
 * fait la même chose en deux passes (NO_BUCKET puis BUCKETED K=32) et permet
 * de visualiser que <b>le bucketing fait littéralement disparaître la
 * contention serveur</b> — pas seulement « la déplace » ou « l'amortit ».
 *
 * <p>Sleep nul pour isoler l'overhead Mongo. On capture writeConflicts WT
 * avant/après et on calcule conflicts/op pour chaque palier et chaque mode.
 */
public final class ContentionMetricsBucketBench {

    private static final int JOBS_PER_RUN = 50_000;
    private static final int[] WORKER_COUNTS = {1, 10, 25, 50, 100, 200, 300, 500, 750, 1000, 1500};
    private static final int DURATION_SECONDS = 5;
    private static final int BUCKETS_K = 32;

    public enum Mode { NO_BUCKET, BUCKETED }

    public static BenchResult run(MongoClient client, MongoDatabase db) throws Exception {
        JobRepository repo = new JobRepository(db);
        int repeats = BenchSupport.repeats();

        // [mode][wIdx]
        double[][] throughputs = new double[Mode.values().length][WORKER_COUNTS.length];
        double[][] confPerOp = new double[Mode.values().length][WORKER_COUNTS.length];
        long[][] confDelta = new long[Mode.values().length][WORKER_COUNTS.length];
        long[][] empties = new long[Mode.values().length][WORKER_COUNTS.length];

        StringBuilder md = new StringBuilder();
        md.append(JOBS_PER_RUN).append(" jobs préchargés par cellule, sleep nul, ")
          .append(DURATION_SECONDS).append("s par run, warm-up ").append(BenchSupport.warmupSeconds())
          .append("s puis ").append(repeats).append(" runs (médiane). K=").append(BUCKETS_K).append(".\n\n");

        for (Mode mode : Mode.values()) {
            md.append("### Mode `").append(mode.name()).append("`\n\n");
            md.append("| Workers | Throughput (msg/s) | WT conflicts Δ | Conflicts/op | Empty returns |\n");
            md.append("|--------:|-------------------:|---------------:|-------------:|--------------:|\n");

            for (int i = 0; i < WORKER_COUNTS.length; i++) {
                int workers = WORKER_COUNTS[i];
                BenchSupport.logStep("Bench6b-" + mode, i, WORKER_COUNTS.length, workers);

                // Warm-up
                BenchSupport.resetCollection(db, repo);
                preload(repo, JOBS_PER_RUN, mode);
                BenchSupport.logRun(0, 1, "warm-up");
                runOne(db, repo, workers, BenchSupport.warmupSeconds(), mode);

                double[] tps = new double[repeats];
                double[] cpo = new double[repeats];
                long[] cd = new long[repeats];
                long[] em = new long[repeats];
                for (int r = 0; r < repeats; r++) {
                    BenchSupport.resetCollection(db, repo);
                    preload(repo, JOBS_PER_RUN, mode);
                    BenchSupport.logRun(r, repeats, "run");
                    Result res = runOne(db, repo, workers, DURATION_SECONDS, mode);
                    tps[r] = res.throughput;
                    cpo[r] = res.confPerOp();
                    cd[r] = res.writeConflictsDelta;
                    em[r] = res.empties;
                }
                throughputs[mode.ordinal()][i] = BenchSupport.median(tps);
                confPerOp[mode.ordinal()][i] = BenchSupport.median(cpo);
                confDelta[mode.ordinal()][i] = BenchSupport.medianLong(cd);
                empties[mode.ordinal()][i] = BenchSupport.medianLong(em);

                md.append(String.format("| %d | %.0f | %,d | %.2f | %,d |%n",
                    workers, throughputs[mode.ordinal()][i],
                    confDelta[mode.ordinal()][i], confPerOp[mode.ordinal()][i],
                    empties[mode.ordinal()][i]));

                if (i < WORKER_COUNTS.length - 1) {
                    BenchSupport.pauseBetweenSteps("avant palier suivant");
                }
            }
            md.append("\n");
        }
        md.append("**Lecture :** sans bucket, conflicts/op grimpe avec les workers. Avec bucket K=")
          .append(BUCKETS_K).append(", il devrait rester proche de 0 — la contention WT est ")
          .append("éparpillée sur ").append(BUCKETS_K).append(" top-docs indépendants.\n");

        // ─── Data JSON ────────────────────────────────────────────────────────
        List<Map<String, Object>> series = new ArrayList<>(WORKER_COUNTS.length);
        for (int i = 0; i < WORKER_COUNTS.length; i++) {
            Map<String, Object> point = new LinkedHashMap<>();
            point.put("workers", WORKER_COUNTS[i]);
            Map<String, Object> thr = new LinkedHashMap<>();
            thr.put("NO_BUCKET", throughputs[Mode.NO_BUCKET.ordinal()][i]);
            thr.put("BUCKETED_" + BUCKETS_K, throughputs[Mode.BUCKETED.ordinal()][i]);
            point.put("throughput_msg_s", thr);
            Map<String, Object> cpoMap = new LinkedHashMap<>();
            cpoMap.put("NO_BUCKET", confPerOp[Mode.NO_BUCKET.ordinal()][i]);
            cpoMap.put("BUCKETED_" + BUCKETS_K, confPerOp[Mode.BUCKETED.ordinal()][i]);
            point.put("conflicts_per_op", cpoMap);
            Map<String, Object> cdMap = new LinkedHashMap<>();
            cdMap.put("NO_BUCKET", confDelta[Mode.NO_BUCKET.ordinal()][i]);
            cdMap.put("BUCKETED_" + BUCKETS_K, confDelta[Mode.BUCKETED.ordinal()][i]);
            point.put("wt_conflicts_delta", cdMap);
            Map<String, Object> emMap = new LinkedHashMap<>();
            emMap.put("NO_BUCKET", empties[Mode.NO_BUCKET.ordinal()][i]);
            emMap.put("BUCKETED_" + BUCKETS_K, empties[Mode.BUCKETED.ordinal()][i]);
            point.put("empty_returns", emMap);
            series.add(point);
        }

        Map<String, Object> params = new LinkedHashMap<>();
        params.put("jobs_per_run", JOBS_PER_RUN);
        params.put("duration_sec", DURATION_SECONDS);
        params.put("sleep", "none");
        params.put("warmup_sec", BenchSupport.warmupSeconds());
        params.put("repeats", repeats);
        params.put("buckets_k", BUCKETS_K);
        return BenchResult.of(md.toString(),
            "name", "Contention metrics — sans bucket vs avec bucket (K=" + BUCKETS_K + ")",
            "params", params,
            "series", series);
    }

    private static void preload(JobRepository repo, int count, Mode mode) {
        if (mode == Mode.BUCKETED) {
            BenchSupport.preloadWithBuckets(repo, count, BUCKETS_K);
        } else {
            BenchSupport.preload(repo, count);
        }
    }

    private static Result runOne(MongoDatabase db, JobRepository repo, int workerCount,
                                 int durationSeconds, Mode mode) throws Exception {
        long writeConflictsBefore = readWriteConflicts(db);
        AtomicInteger processed = new AtomicInteger();
        AtomicInteger empties = new AtomicInteger();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(durationSeconds);

        ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor();
        long start = System.nanoTime();
        for (int i = 0; i < workerCount; i++) {
            String workerId = "cm-b-" + i;
            pool.submit(() -> {
                int emptyStreak = 0;
                while (System.nanoTime() < deadline) {
                    Optional<Job> locked;
                    if (mode == Mode.BUCKETED) {
                        int bucket = ThreadLocalRandom.current().nextInt(BUCKETS_K);
                        locked = repo.lockNextBucketed(workerId, Instant.now(), bucket);
                    } else {
                        locked = repo.lockNext(workerId, Instant.now());
                    }
                    if (locked.isEmpty()) {
                        empties.incrementAndGet();
                        if (++emptyStreak >= 200) return;
                        continue;
                    }
                    emptyStreak = 0;
                    repo.markDone(locked.get().id(), Instant.now());
                    processed.incrementAndGet();
                }
            });
        }
        pool.shutdown();
        pool.awaitTermination(durationSeconds + 10L, TimeUnit.SECONDS);
        long elapsedNs = System.nanoTime() - start;

        long writeConflictsAfter = readWriteConflicts(db);
        long delta = writeConflictsAfter - writeConflictsBefore;
        double throughput = processed.get() / (elapsedNs / 1e9);
        return new Result(throughput, empties.get(), delta, processed.get());
    }

    private static long readWriteConflicts(MongoDatabase db) {
        Document status = db.runCommand(new Document("serverStatus", 1));
        Document metrics = status.get("metrics", Document.class);
        if (metrics == null) return 0;
        Document operation = metrics.get("operation", Document.class);
        if (operation == null) return 0;
        Number n = (Number) operation.get("writeConflicts");
        return n == null ? 0 : n.longValue();
    }

    private record Result(double throughput, int empties, long writeConflictsDelta, int processed) {
        double confPerOp() {
            return processed == 0 ? 0 : (double) writeConflictsDelta / processed;
        }
    }
}
