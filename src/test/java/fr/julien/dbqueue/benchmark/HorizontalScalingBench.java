package fr.julien.dbqueue.benchmark;

import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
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

/**
 * Bench 21 — Horizontal scaling : 1 mongod vs 2 mongods indépendants.
 *
 * <p>Démontre que le bucketing prépare le sharding naturel : avec N instances
 * MongoDB séparées, le débit total scale linéairement.
 *
 * <p>Setup :
 * <ul>
 *   <li>Mongo #1 : port 27018, replSet rs0, 6 CPUs</li>
 *   <li>Mongo #2 : port 27019, replSet rs1, 6 CPUs</li>
 * </ul>
 *
 * <p>3 scénarios :
 * <ol>
 *   <li>1000 workers sur Mongo #1 seul (baseline)</li>
 *   <li>1000 workers sur Mongo #2 seul (sanity check)</li>
 *   <li>500 workers sur Mongo #1 + 500 sur Mongo #2 (en parallèle)</li>
 * </ol>
 *
 * <p>Si le scénario 3 ≈ scénario 1 + scénario 2, scaling horizontal confirmé.
 */
public final class HorizontalScalingBench {

    /** Réduit pour éviter de saturer chaque mongod individuellement.
     *  Cible : 200w → 100w/mongo. À 100w BUCKETED, un mongod isolé fait
     *  ~1650 msg/s (loin du plafond) → si scaling horizontal pur, on attend
     *  ~3300 msg/s en parallèle. */
    private static final int WORKERS_TOTAL   = 200;
    private static final int JOB_DURATION_MS = 100;
    private static final int BUCKETS_K       = 32;
    private static final int JOBS_PER_RUN    = 300_000;
    private static final int RUN_SECONDS     = 15;

    private static final String URI1 = "mongodb://127.0.0.1:27018/?replicaSet=rs0";
    private static final String URI2 = "mongodb://127.0.0.1:27019/?replicaSet=rs1";

    public static BenchResult run(MongoClient unused, MongoDatabase unusedDb) throws Exception {
        int repeats = BenchSupport.repeats();

        StringBuilder md = new StringBuilder();
        md.append("BUCKETED K=").append(BUCKETS_K).append(" · job ").append(JOB_DURATION_MS)
          .append(" ms · ").append(repeats).append(" runs ").append(RUN_SECONDS)
          .append("s (médiane) · ").append(WORKERS_TOTAL).append(" workers répartis.\n\n");
        md.append("Mongo #1 : ").append(URI1).append("\n");
        md.append("Mongo #2 : ").append(URI2).append("\n\n");

        List<Map<String, Object>> results = new ArrayList<>();

        try (MongoClient c1 = MongoClients.create(buildSettings(URI1));
             MongoClient c2 = MongoClients.create(buildSettings(URI2))) {

            MongoDatabase db1 = c1.getDatabase("dbqueue-bench");
            MongoDatabase db2 = c2.getDatabase("dbqueue-bench");
            JobRepository repo1 = new JobRepository(db1);
            JobRepository repo2 = new JobRepository(db2);
            repo1.ensureIndexes();
            repo2.ensureIndexes();

            // ─── Scénario 1 : 1000w sur Mongo #1 seul ────────────────────────
            double s1 = runScenario("Mongo #1 seul (1000w)",
                db1, repo1, WORKERS_TOTAL,
                null,  null,  0,
                repeats);
            results.add(scenarioRow("M1 only · 1000w", s1, 0, s1));

            // ─── Scénario 2 : 1000w sur Mongo #2 seul ────────────────────────
            double s2 = runScenario("Mongo #2 seul (1000w)",
                db2, repo2, WORKERS_TOTAL,
                null,  null,  0,
                repeats);
            results.add(scenarioRow("M2 only · 1000w", 0, s2, s2));

            // ─── Scénario 3 : 500w sur M1 + 500w sur M2 ──────────────────────
            int half = WORKERS_TOTAL / 2;
            double[] tpsTotal = new double[repeats];
            double[] tps1 = new double[repeats];
            double[] tps2 = new double[repeats];

            for (int r = 0; r < repeats; r++) {
                System.out.printf("[Bench21] Scénario 3 · run %d/%d (500w M1 + 500w M2)%n", r + 1, repeats);

                BenchSupport.resetCollection(db1, repo1);
                BenchSupport.resetCollection(db2, repo2);
                preload(repo1);
                preload(repo2);

                if (r == 0) {
                    // Warm-up
                    SplitResult warmup = runSplit(repo1, repo2, half, BenchSupport.warmupSeconds());
                    System.out.printf("  warm-up: M1=%.0f M2=%.0f total=%.0f%n",
                        warmup.tp1, warmup.tp2, warmup.total);
                    BenchSupport.resetCollection(db1, repo1);
                    BenchSupport.resetCollection(db2, repo2);
                    preload(repo1);
                    preload(repo2);
                }

                SplitResult res = runSplit(repo1, repo2, half, RUN_SECONDS);
                tps1[r] = res.tp1;
                tps2[r] = res.tp2;
                tpsTotal[r] = res.total;
                System.out.printf("  run %d: M1=%.0f M2=%.0f total=%.0f%n",
                    r + 1, res.tp1, res.tp2, res.total);
            }

            double med1 = BenchSupport.median(tps1);
            double med2 = BenchSupport.median(tps2);
            double medTotal = BenchSupport.median(tpsTotal);
            results.add(scenarioRow("M1 + M2 · 500w + 500w", med1, med2, medTotal));
        }

        // ─── Markdown table ───────────────────────────────────────────────────
        md.append("| Scénario | Débit M1 | Débit M2 | Débit total | Scaling vs 1 mongo |\n");
        md.append("|---|---:|---:|---:|---:|\n");
        double baseline = (double) results.get(0).get("total_msg_s");
        for (Map<String, Object> row : results) {
            double m1 = (double) row.get("m1_msg_s");
            double m2 = (double) row.get("m2_msg_s");
            double tot = (double) row.get("total_msg_s");
            double scaling = tot / baseline;
            md.append(String.format("| %s | %.0f | %.0f | **%.0f** | ×%.2f |%n",
                row.get("scenario"), m1, m2, tot, scaling));
        }

        md.append("\n### Lecture\n");
        md.append("- **M1 seul** : plafond physique d'un mongod single-node\n");
        md.append("- **M2 seul** : sanity check (devrait être ≈ M1)\n");
        md.append("- **M1 + M2** : si total ≈ 2 × M1, le scaling horizontal est confirmé\n");

        Map<String, Object> params = new LinkedHashMap<>();
        params.put("workers_total",   WORKERS_TOTAL);
        params.put("job_duration_ms", JOB_DURATION_MS);
        params.put("buckets_k",       BUCKETS_K);
        params.put("run_seconds",     RUN_SECONDS);
        params.put("repeats",         repeats);
        params.put("uri_1",           URI1);
        params.put("uri_2",           URI2);

        return BenchResult.of(md.toString(),
            "name",   "Horizontal scaling — 1 mongod vs 2 mongods (BUCKETED K=32, 1000w × 100ms)",
            "params", params,
            "series", results);
    }

    // ─── Run scenarios ────────────────────────────────────────────────────────

    private static double runScenario(String label,
                                      MongoDatabase db, JobRepository repo, int workers,
                                      JobRepository repo2, MongoDatabase db2, int workers2,
                                      int repeats) throws Exception {
        System.out.printf("[Bench21] === %s ===%n", label);

        // Warm-up
        BenchSupport.resetCollection(db, repo);
        preload(repo);
        System.out.println("  warm-up...");
        runOne(repo, workers, BenchSupport.warmupSeconds());

        double[] tps = new double[repeats];
        for (int r = 0; r < repeats; r++) {
            BenchSupport.resetCollection(db, repo);
            preload(repo);
            BenchSupport.logRun(r, repeats, "run");
            tps[r] = runOne(repo, workers, RUN_SECONDS);
        }
        double med = BenchSupport.median(tps);
        BenchSupport.pauseBetweenSteps(label);
        return med;
    }

    private static double runOne(JobRepository repo, int workers, int durSec) throws Exception {
        AtomicInteger processed = new AtomicInteger();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(durSec);
        ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor();
        long start = System.nanoTime();

        for (int i = 0; i < workers; i++) {
            final String workerId = "hs-" + i;
            pool.submit(() -> workerLoop(repo, workerId, deadline, processed));
        }
        pool.shutdown();
        pool.awaitTermination(durSec + 30L, TimeUnit.SECONDS);
        return processed.get() / ((System.nanoTime() - start) / 1e9);
    }

    private static SplitResult runSplit(JobRepository r1, JobRepository r2,
                                        int workersPerSide, int durSec) throws Exception {
        AtomicInteger c1 = new AtomicInteger();
        AtomicInteger c2 = new AtomicInteger();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(durSec);
        ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor();
        long start = System.nanoTime();

        for (int i = 0; i < workersPerSide; i++) {
            final String w1 = "hs-m1-" + i;
            final String w2 = "hs-m2-" + i;
            pool.submit(() -> workerLoop(r1, w1, deadline, c1));
            pool.submit(() -> workerLoop(r2, w2, deadline, c2));
        }
        pool.shutdown();
        pool.awaitTermination(durSec + 30L, TimeUnit.SECONDS);

        double elapsed = (System.nanoTime() - start) / 1e9;
        return new SplitResult(c1.get() / elapsed, c2.get() / elapsed,
            (c1.get() + c2.get()) / elapsed);
    }

    private static void workerLoop(JobRepository repo, String workerId,
                                   long deadline, AtomicInteger counter) {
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
            counter.incrementAndGet();
        }
    }

    private static void preload(JobRepository repo) {
        repo.collection().deleteMany(new Document());
        BenchSupport.preloadWithBuckets(repo, JOBS_PER_RUN, BUCKETS_K);
    }

    private static MongoClientSettings buildSettings(String uri) {
        ConnectionString cs = new ConnectionString(uri);
        return MongoClientSettings.builder()
            .applyConnectionString(cs)
            .applyToConnectionPoolSettings(b -> b.maxSize(200).minSize(50)
                .maxWaitTime(60, TimeUnit.SECONDS))
            .build();
    }

    private static Map<String, Object> scenarioRow(String label, double m1, double m2, double total) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("scenario",     label);
        row.put("m1_msg_s",     m1);
        row.put("m2_msg_s",     m2);
        row.put("total_msg_s",  total);
        return row;
    }

    private record SplitResult(double tp1, double tp2, double total) {}
}
