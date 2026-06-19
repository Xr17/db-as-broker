package fr.julien.dbqueue.benchmark;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoDatabase;
import fr.julien.dbqueue.core.Job;
import fr.julien.dbqueue.core.JobRepository;
import fr.julien.dbqueue.core.JobStatus;
import org.bson.Document;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Bench 5 — débit avec une grosse table.
 * Précharge {@code DONE_JOBS} jobs DONE puis mesure le débit du polling sur
 * {@code FRESH_PENDING} nouveaux PENDING. Objectif : montrer que l'index
 * {@code idx_polling} filtre efficacement même sur une grosse collection.
 *
 * <p>Par défaut on charge 1M de jobs DONE pour rester raisonnable en local.
 * Mets {@code -Dbench.large.size=10000000} pour les 10M du spec.
 */
public final class LargeTableBench {

    private static final int DEFAULT_DONE_JOBS = 1_000_000;
    private static final int FRESH_PENDING = 10_000;
    private static final int WORKERS = 25;
    private static final long SIMULATED_PROCESSING_MS = 10;

    public static BenchResult run(MongoClient client, MongoDatabase db) throws Exception {
        JobRepository repo = new JobRepository(db);
        int doneJobs = Integer.getInteger("bench.large.size", DEFAULT_DONE_JOBS);

        StringBuilder md = new StringBuilder();
        md.append("Précharge ").append(doneJobs).append(" jobs DONE puis ")
          .append(FRESH_PENDING).append(" jobs PENDING. ")
          .append(WORKERS).append(" workers, traitement ").append(SIMULATED_PROCESSING_MS).append("ms.\n\n");

        long preloadStart = System.nanoTime();
        preloadDone(repo, doneJobs);
        long preloadMs = (System.nanoTime() - preloadStart) / 1_000_000;
        md.append("Préchargement DONE : ").append(preloadMs).append(" ms (")
          .append(doneJobs * 1_000L / Math.max(1, preloadMs)).append(" jobs/s)\n\n");

        preloadPending(repo, FRESH_PENDING);

        // Lance les workers et mesure.
        AtomicInteger processed = new AtomicInteger();
        ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor();
        long start = System.nanoTime();

        for (int i = 0; i < WORKERS; i++) {
            String workerId = "large-w-" + i;
            pool.submit(() -> {
                int emptyStreak = 0;
                while (true) {
                    var locked = repo.lockNext(workerId, Instant.now());
                    if (locked.isEmpty()) {
                        if (++emptyStreak >= 50) return;
                        try { Thread.sleep(2); }
                        catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
                        continue;
                    }
                    emptyStreak = 0;
                    try { Thread.sleep(SIMULATED_PROCESSING_MS); }
                    catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
                    repo.markDone(locked.get().id(), Instant.now());
                    processed.incrementAndGet();
                }
            });
        }
        pool.shutdown();
        pool.awaitTermination(5, TimeUnit.MINUTES);
        long elapsedMs = (System.nanoTime() - start) / 1_000_000;

        double throughput = processed.get() * 1000.0 / Math.max(1, elapsedMs);
        md.append("| Métrique | Valeur |\n|---|---|\n");
        md.append("| Jobs DONE en table | ").append(doneJobs).append(" |\n");
        md.append("| Nouveaux PENDING | ").append(FRESH_PENDING).append(" |\n");
        md.append("| Workers | ").append(WORKERS).append(" |\n");
        md.append("| Durée totale | ").append(elapsedMs).append(" ms |\n");
        md.append("| Throughput | ").append(String.format("%.1f", throughput)).append(" msg/s |\n");

        Map<String, Object> data = new LinkedHashMap<>();
        data.put("name", "Large-table polling");
        data.put("params", Map.of(
            "done_jobs", doneJobs,
            "fresh_pending", FRESH_PENDING,
            "workers", WORKERS,
            "processing_ms", SIMULATED_PROCESSING_MS
        ));
        data.put("preload_done_ms", preloadMs);
        data.put("preload_done_rate_jobs_s", doneJobs * 1_000L / Math.max(1, preloadMs));
        data.put("processed", processed.get());
        data.put("elapsed_ms", elapsedMs);
        data.put("throughput_msg_s", throughput);
        return new BenchResult(md.toString(), data);
    }

    private static void preloadDone(JobRepository repo, int total) {
        List<Document> batch = new ArrayList<>(5000);
        Date now = new Date();
        for (int i = 0; i < total; i++) {
            Document d = JobRepository.toDocument(Job.newPending("price_recompute",
                Map.of("productId", "DONE-" + UUID.randomUUID()), 0, Instant.now()));
            d.put("status", JobStatus.DONE.name());
            d.put("completedAt", now);
            batch.add(d);
            if (batch.size() == 5000) {
                repo.collection().insertMany(batch);
                batch.clear();
            }
        }
        if (!batch.isEmpty()) repo.collection().insertMany(batch);
    }

    private static void preloadPending(JobRepository repo, int total) {
        List<Document> batch = new ArrayList<>(1000);
        for (int i = 0; i < total; i++) {
            batch.add(JobRepository.toDocument(Job.newPending(
                "price_recompute", Map.of("productId", "P-" + UUID.randomUUID()), 0, Instant.now())));
            if (batch.size() == 1000) {
                repo.collection().insertMany(batch);
                batch.clear();
            }
        }
        if (!batch.isEmpty()) repo.collection().insertMany(batch);
    }
}
