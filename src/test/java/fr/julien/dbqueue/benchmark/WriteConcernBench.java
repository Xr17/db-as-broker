package fr.julien.dbqueue.benchmark;

import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.WriteConcern;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.FindOneAndUpdateOptions;
import com.mongodb.client.model.ReturnDocument;
import com.mongodb.client.model.Sorts;
import fr.julien.dbqueue.core.JobRepository;
import fr.julien.dbqueue.core.JobStatus;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.bson.types.ObjectId;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static com.mongodb.client.model.Filters.and;
import static com.mongodb.client.model.Filters.eq;
import static com.mongodb.client.model.Filters.lte;
import static com.mongodb.client.model.Updates.combine;
import static com.mongodb.client.model.Updates.set;
import static com.mongodb.client.model.Updates.unset;

/**
 * Bench 18 — Write concern + journal sweep.
 *
 * <p>BUCKETED K=32 · 1000 workers · job 100 ms · 15s par mesure.
 *
 * <p>Sweep write concerns appliqués à la collection :
 * <ul>
 *   <li>w=majority, j=true (défaut MongoDB)</li>
 *   <li>w=1, j=true</li>
 *   <li>w=1, j=false</li>
 *   <li>w=0, j=false (acknowledge=off)</li>
 * </ul>
 *
 * <p>Hypothèse : sur single-node RS, le journal flush (~30ms par batch)
 * et la majorité (=1 vote sur single-node, devrait être ~gratuite) sont
 * les goulots cachés.
 */
public final class WriteConcernBench {

    private static final int WORKERS         = 1000;
    private static final int JOB_DURATION_MS = 100;
    private static final int BUCKETS_K       = 32;
    private static final int JOBS_PER_RUN    = 300_000;
    private static final int RUN_SECONDS     = 15;

    /** Configuration testée. */
    private record Config(String label, WriteConcern wc) {}

    private static final List<Config> CONFIGS = List.of(
        new Config("w=majority, j=true (défaut)",  WriteConcern.MAJORITY.withJournal(true)),
        new Config("w=majority, j=false",          WriteConcern.MAJORITY.withJournal(false)),
        new Config("w=1, j=true",                  WriteConcern.W1.withJournal(true)),
        new Config("w=1, j=false",                 WriteConcern.W1.withJournal(false)),
        new Config("w=0 (unacknowledged)",         WriteConcern.UNACKNOWLEDGED)
    );

    public static BenchResult run(MongoClient unused, MongoDatabase unusedDb) throws Exception {
        String uri = System.getenv("DBQUEUE_TEST_MONGO_URI");
        if (uri == null || uri.isBlank()) uri = "mongodb://127.0.0.1:27018/?replicaSet=rs0";

        StringBuilder md = new StringBuilder();
        md.append("BUCKETED K=").append(BUCKETS_K).append(" · ").append(WORKERS)
          .append(" workers · job ").append(JOB_DURATION_MS).append(" ms · ")
          .append(RUN_SECONDS).append("s par config · maxPoolSize=200.\n\n");
        md.append("| Write concern | Débit (msg/s) | Lat. lockNext médiane (ms) | Lat. markDone médiane (ms) |\n");
        md.append("|---|---:|---:|---:|\n");

        ConnectionString cs = new ConnectionString(uri);
        MongoClientSettings settings = MongoClientSettings.builder()
            .applyConnectionString(cs)
            .applyToConnectionPoolSettings(b -> b.maxSize(200).minSize(50)
                .maxWaitTime(60, TimeUnit.SECONDS))
            .build();

        List<Map<String, Object>> results = new ArrayList<>();

        try (MongoClient client = MongoClients.create(settings)) {
            MongoDatabase db = client.getDatabase("dbqueue-bench");
            JobRepository repo = new JobRepository(db);
            repo.ensureIndexes();

            for (Config cfg : CONFIGS) {
                System.out.printf("[Bench18] === %s ===%n", cfg.label);
                MongoCollection<Document> coll = repo.collection().withWriteConcern(cfg.wc);

                // Warm-up
                BenchSupport.resetCollection(db, repo);
                preload(repo);
                System.out.println("  warm-up...");
                runOne(coll, BenchSupport.warmupSeconds(), null, null);

                // Run
                BenchSupport.resetCollection(db, repo);
                preload(repo);
                long[] lockL = new long[800_000];
                long[] doneL = new long[800_000];
                AtomicInteger li = new AtomicInteger();
                AtomicInteger di = new AtomicInteger();
                System.out.println("  run " + RUN_SECONDS + "s...");
                double tps = runOne(coll, RUN_SECONDS,
                    new Bucket(lockL, li), new Bucket(doneL, di));

                double lockMs = median(lockL, li.get()) / 1e6;
                double doneMs = median(doneL, di.get()) / 1e6;

                md.append(String.format("| %s | %.0f | %.2f | %.2f |%n",
                    cfg.label, tps, lockMs, doneMs));

                Map<String, Object> row = new LinkedHashMap<>();
                row.put("write_concern",            cfg.label);
                row.put("throughput_msg_s",         tps);
                row.put("lock_latency_median_ms",   lockMs);
                row.put("done_latency_median_ms",   doneMs);
                results.add(row);

                BenchSupport.pauseBetweenSteps(cfg.label);
            }
        }

        Map<String, Object> params = new LinkedHashMap<>();
        params.put("workers",          WORKERS);
        params.put("job_duration_ms",  JOB_DURATION_MS);
        params.put("buckets_k",        BUCKETS_K);
        params.put("run_seconds",      RUN_SECONDS);
        params.put("pool_size",        200);

        return BenchResult.of(md.toString(),
            "name",   "Write concern + journal sweep (BUCKETED K=32, 1000w × 100ms)",
            "params", params,
            "series", results);
    }

    // ─── Run avec collection custom (write concern) ──────────────────────────

    private static double runOne(MongoCollection<Document> coll, int durationSec,
                                 Bucket lockBucket, Bucket doneBucket) throws Exception {
        AtomicInteger processed = new AtomicInteger();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(durationSec);
        ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor();
        long start = System.nanoTime();

        for (int i = 0; i < WORKERS; i++) {
            final String workerId = "wc-" + i;
            pool.submit(() -> {
                int emptyStreak = 0;
                while (System.nanoTime() < deadline) {
                    int bucket = ThreadLocalRandom.current().nextInt(BUCKETS_K);
                    long t0 = System.nanoTime();
                    Document doc = lockNextBucketed(coll, workerId, Instant.now(), bucket);
                    long lockNs = System.nanoTime() - t0;
                    if (lockBucket != null) lockBucket.add(lockNs);

                    if (doc == null) {
                        if (++emptyStreak >= 50) return;
                        try { Thread.sleep(5); } catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
                        continue;
                    }
                    emptyStreak = 0;
                    try { Thread.sleep(JOB_DURATION_MS); } catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }

                    long t1 = System.nanoTime();
                    markDone(coll, doc.getObjectId("_id"), Instant.now());
                    long doneNs = System.nanoTime() - t1;
                    if (doneBucket != null) doneBucket.add(doneNs);

                    processed.incrementAndGet();
                }
            });
        }
        pool.shutdown();
        pool.awaitTermination(durationSec + 60L, TimeUnit.SECONDS);

        return processed.get() / ((System.nanoTime() - start) / 1e9);
    }

    private static Document lockNextBucketed(MongoCollection<Document> coll,
                                             String workerId, Instant now, int bucket) {
        Bson filter = and(
            eq("status", JobStatus.PENDING.name()),
            eq("bucket", bucket),
            lte("runAt", Date.from(now))
        );
        Bson update = combine(
            set("status",   JobStatus.LOCKED.name()),
            set("lockedAt", Date.from(now)),
            set("workerId", workerId)
        );
        FindOneAndUpdateOptions opts = new FindOneAndUpdateOptions()
            .sort(Sorts.orderBy(Sorts.descending("priority"), Sorts.ascending("runAt")))
            .returnDocument(ReturnDocument.AFTER);
        return coll.findOneAndUpdate(filter, update, opts);
    }

    private static void markDone(MongoCollection<Document> coll, ObjectId id, Instant completedAt) {
        coll.updateOne(
            eq("_id", id),
            combine(
                set("status",      JobStatus.DONE.name()),
                set("completedAt", Date.from(completedAt)),
                unset("lockedAt"),
                unset("workerId"),
                unset("lastError"),
                unset("errorStack")
            )
        );
    }

    private static void preload(JobRepository repo) {
        repo.collection().deleteMany(new Document());
        BenchSupport.preloadWithBuckets(repo, JOBS_PER_RUN, BUCKETS_K);
    }

    private static long median(long[] arr, int n) {
        if (n == 0) return 0;
        long[] copy = java.util.Arrays.copyOf(arr, n);
        java.util.Arrays.sort(copy);
        return copy[n / 2];
    }

    private static final class Bucket {
        final long[] arr; final AtomicInteger idx;
        Bucket(long[] arr, AtomicInteger idx) { this.arr = arr; this.idx = idx; }
        void add(long v) {
            int i = idx.getAndIncrement();
            if (i < arr.length) arr[i] = v;
        }
    }
}
