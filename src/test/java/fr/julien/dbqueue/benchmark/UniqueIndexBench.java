package fr.julien.dbqueue.benchmark;

import com.mongodb.MongoWriteException;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoDatabase;
import fr.julien.dbqueue.core.Job;
import fr.julien.dbqueue.core.JobRepository;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Bench 4 — comportement de l'index unique partiel sous contention.
 * 100 producteurs tentent d'insérer simultanément le même (type, productId).
 * On vérifie qu'un seul réussit, on mesure la latence des rejets (code 11000).
 */
public final class UniqueIndexBench {

    private static final int PRODUCERS = 100;
    private static final int ROUNDS = 50; // pour avoir des données statistiquement utilisables
    private static final String PRODUCT_ID = "P-SAME-FOR-ALL";

    public static BenchResult run(MongoClient client, MongoDatabase db) throws Exception {
        JobRepository repo = new JobRepository(db);

        AtomicInteger successes = new AtomicInteger();
        AtomicInteger duplicates = new AtomicInteger();
        ConcurrentLinkedQueue<Long> rejectLatencies = new ConcurrentLinkedQueue<>();

        for (int round = 0; round < ROUNDS; round++) {
            // Nettoyage entre rounds : on supprime tous les jobs PENDING.
            repo.collection().deleteMany(new org.bson.Document());

            CountDownLatch start = new CountDownLatch(1);
            CountDownLatch done = new CountDownLatch(PRODUCERS);
            ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor();

            for (int i = 0; i < PRODUCERS; i++) {
                pool.submit(() -> {
                    try {
                        start.await();
                        long t0 = System.nanoTime();
                        try {
                            repo.insert(Job.newPending("price_recompute",
                                Map.of("productId", PRODUCT_ID), 0, Instant.now()));
                            successes.incrementAndGet();
                        } catch (MongoWriteException e) {
                            if (e.getError().getCode() == 11000) {
                                duplicates.incrementAndGet();
                                rejectLatencies.add(System.nanoTime() - t0);
                            }
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } finally {
                        done.countDown();
                    }
                });
            }
            start.countDown();
            done.await(30, TimeUnit.SECONDS);
            pool.shutdown();
        }

        long[] arr = rejectLatencies.stream().mapToLong(Long::longValue).toArray();
        long[] pp = arr.length == 0 ? new long[]{0, 0, 0} : Percentiles.computeMs(arr, 0.50, 0.95, 0.99);

        StringBuilder md = new StringBuilder();
        md.append(PRODUCERS).append(" producteurs concurrents × ").append(ROUNDS).append(" rounds. ")
          .append("Tous tentent d'insérer le même `(type, productId)`.\n\n");
        md.append("| Métrique | Valeur |\n|---|---|\n");
        md.append("| Succès attendus | ").append(ROUNDS).append(" |\n");
        md.append("| Succès réels | ").append(successes.get()).append(" |\n");
        md.append("| Rejets duplicate (code 11000) | ").append(duplicates.get()).append(" |\n");
        md.append("| Latence p50 d'un rejet | ").append(pp[0]).append(" ms |\n");
        md.append("| Latence p95 d'un rejet | ").append(pp[1]).append(" ms |\n");
        md.append("| Latence p99 d'un rejet | ").append(pp[2]).append(" ms |\n");

        Map<String, Object> data = new LinkedHashMap<>();
        data.put("name", "Unique index under contention");
        data.put("params", Map.of("producers", PRODUCERS, "rounds", ROUNDS, "product_id", PRODUCT_ID));
        data.put("expected_successes", ROUNDS);
        data.put("actual_successes", successes.get());
        data.put("duplicate_rejects_11000", duplicates.get());
        data.put("reject_latency_ms", Map.of(
            "p50", pp[0],
            "p95", pp[1],
            "p99", pp[2]
        ));
        return new BenchResult(md.toString(), data);
    }
}
