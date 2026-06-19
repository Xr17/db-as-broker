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

/**
 * Bench 22 — Atlas high-load : BUCKETED K=32 à {100, 200, 500, 1000} workers.
 *
 * <p>Pensé pour tourner sur Atlas M30 (export {@code DBQUEUE_TEST_MONGO_URI=...}).
 * Réplique le mode BUCKETED de Bench 14 mais focus sur les paliers haute charge,
 * pour mesurer le plafond cloud cross-AZ et le comparer au plafond local
 * (~8 500 msg/s à 1000w sur localhost en BUCKETED).
 *
 * <p>Hypothèses testées :
 * <ul>
 *   <li>Sur Atlas, le mur est-il plus bas qu'en local (RTT × w=majority domine
 *       avant le CPU mongod) ?</li>
 *   <li>Le BUCKETED scale-t-il toujours linéairement jusqu'à 500/1000w sur
 *       Atlas, ou s'effondre-t-il plus tôt à cause du write concern majority
 *       cross-AZ ?</li>
 * </ul>
 *
 * <p>Métrique : débit médian (msg/s) par palier, sur warm-up 5s + 3 runs 10s.
 *
 * <p>Compatible local aussi — pas de dépendance Docker.
 */
public final class AtlasHighLoadBench {

    private static final int[] WORKER_COUNTS = {100, 200, 500, 1000};
    private static final int JOB_DURATION_MS = 50;
    private static final int BUCKETS_K       = 32;
    private static final int JOBS_PER_RUN    = 300_000;
    private static final int RUN_SECONDS     = 10;

    public static BenchResult run(MongoClient client, MongoDatabase db) throws Exception {
        JobRepository repo = new JobRepository(db);
        int repeats = BenchSupport.repeats();

        StringBuilder md = new StringBuilder();
        md.append("BUCKETED K=").append(BUCKETS_K).append(" · job ").append(JOB_DURATION_MS)
          .append(" ms · ").append(JOBS_PER_RUN).append(" jobs préchargés / palier")
          .append(" · warm-up ").append(BenchSupport.warmupSeconds())
          .append("s + ").append(repeats).append(" runs ").append(RUN_SECONDS)
          .append("s (médiane).\n\n");
        md.append("Pensé pour Atlas M30 (export `DBQUEUE_TEST_MONGO_URI=...`). ");
        md.append("Réplique le mode BUCKETED de Bench 14 à haute charge pour mesurer ");
        md.append("le plafond cloud cross-AZ vs local (~8 500 msg/s à 1000w en localhost).\n\n");
        md.append("| Workers | Débit (msg/s) | Théorique (workers × 1000/50ms) | Efficacité |\n");
        md.append("|--------:|--------------:|-------------------------------:|-----------:|\n");

        List<Map<String, Object>> series = new ArrayList<>();

        for (int workers : WORKER_COUNTS) {
            System.out.printf("[Bench22] BUCKETED %d workers%n", workers);

            // Warm-up
            BenchSupport.resetCollection(db, repo);
            BenchSupport.preloadWithBuckets(repo, JOBS_PER_RUN, BUCKETS_K);
            BenchSupport.logRun(0, 1, "warm-up");
            runOne(repo, workers, BenchSupport.warmupSeconds());

            double[] tps = new double[repeats];
            for (int r = 0; r < repeats; r++) {
                BenchSupport.resetCollection(db, repo);
                BenchSupport.preloadWithBuckets(repo, JOBS_PER_RUN, BUCKETS_K);
                BenchSupport.logRun(r, repeats, "run");
                tps[r] = runOne(repo, workers, RUN_SECONDS);
            }

            double medTp = BenchSupport.median(tps);
            double theoretical = workers * 1000.0 / JOB_DURATION_MS;
            double efficiency = medTp / theoretical;

            md.append(String.format("| %d | %.0f | %.0f | %.0f%% |%n",
                workers, medTp, theoretical, efficiency * 100));

            Map<String, Object> row = new LinkedHashMap<>();
            row.put("workers",          workers);
            row.put("job_duration_ms",  JOB_DURATION_MS);
            row.put("throughput_msg_s", medTp);
            row.put("theoretical_msg_s", theoretical);
            row.put("efficiency",       efficiency);
            series.add(row);

            BenchSupport.pauseBetweenSteps("BUCKETED " + workers + "w");
        }

        md.append("\n### Lecture\n");
        md.append("- **Local 1000w BUCKETED** : ~8 500 msg/s (Bench 14, mongod 6 CPUs)\n");
        md.append("- **Si Atlas ~ local** : le RTT cross-AZ ne domine pas, c'est le CPU mongod\n");
        md.append("- **Si Atlas <<  local** : le mur cloud est le w=majority × RTT inter-AZ\n");
        md.append("- **Efficacité qui s'effondre à 500/1000w** : signe que la queue Mongo n'arrive plus à suivre\n");

        Map<String, Object> params = new LinkedHashMap<>();
        params.put("job_duration_ms",  JOB_DURATION_MS);
        params.put("buckets_k",        BUCKETS_K);
        params.put("jobs_per_run",     JOBS_PER_RUN);
        params.put("run_seconds",      RUN_SECONDS);
        List<Integer> wc = new ArrayList<>();
        for (int w : WORKER_COUNTS) wc.add(w);
        params.put("worker_counts",    wc);

        return BenchResult.of(md.toString(),
            "name",   "Atlas high-load — BUCKETED K=32 (job 50ms, 100/200/500/1000w)",
            "params", params,
            "series", series);
    }

    private static double runOne(JobRepository repo, int workerCount, int durSec) throws Exception {
        AtomicInteger processed = new AtomicInteger();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(durSec);
        ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor();
        long start = System.nanoTime();

        for (int i = 0; i < workerCount; i++) {
            final String workerId = "ahl-" + i;
            pool.submit(() -> {
                int emptyStreak = 0;
                while (System.nanoTime() < deadline) {
                    var locked = repo.lockNextBucketed(workerId, Instant.now(),
                        ThreadLocalRandom.current().nextInt(BUCKETS_K));
                    if (locked.isEmpty()) {
                        if (++emptyStreak >= 100) return;
                        try { Thread.sleep(2); }
                        catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
                        continue;
                    }
                    emptyStreak = 0;
                    try { Thread.sleep(JOB_DURATION_MS); }
                    catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
                    repo.markDone(locked.get().id(), Instant.now());
                    processed.incrementAndGet();
                }
            });
        }
        pool.shutdown();
        pool.awaitTermination(durSec + 60L, TimeUnit.SECONDS);

        long elapsed = System.nanoTime() - start;
        return processed.get() / (elapsed / 1e9);
    }
}
