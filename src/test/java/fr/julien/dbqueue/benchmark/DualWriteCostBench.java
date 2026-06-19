package fr.julien.dbqueue.benchmark;

import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import fr.julien.dbqueue.core.Job;
import fr.julien.dbqueue.core.JobRepository;
import org.bson.Document;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * Bench 3 — coût du dual-write transactionnel vs hors transaction vs insert simple.
 * Donne la latence moyenne d'un enqueue dans les trois modes.
 */
public final class DualWriteCostBench {

    private static final int ITERATIONS = 10_000;
    private static final int CONCURRENCY = 10;

    public static BenchResult run(MongoClient client, MongoDatabase db) throws Exception {
        JobRepository repo = new JobRepository(db);
        MongoCollection<Document> orders = db.getCollection("orders");

        Result simple = measure("simple insert (jobs uniquement)",
            i -> repo.insert(newJob()));

        Result noTxn = measure("orders.insert + jobs.insert (hors transaction)",
            i -> {
                orders.insertOne(new Document("productId", "p-" + UUID.randomUUID()));
                repo.insert(newJob());
            });

        Result txn = measure("orders.insert + jobs.insert (DANS une transaction)",
            i -> {
                try (ClientSession session = client.startSession()) {
                    session.withTransaction(() -> {
                        orders.insertOne(session, new Document("productId", "p-" + UUID.randomUUID()));
                        repo.insert(session, newJob());
                        return null;
                    });
                }
            });

        StringBuilder md = new StringBuilder();
        md.append(ITERATIONS).append(" insertions / mode, ").append(CONCURRENCY).append(" threads concurrents.\n\n");
        md.append("| Mode | Latence moyenne (µs) | Throughput (msg/s) |\n");
        md.append("|------|---------------------:|-------------------:|\n");
        md.append(String.format("| Simple insert | %d | %.1f |%n", simple.avgPerOpUs(), simple.throughputPerSec));
        md.append(String.format("| Dual-write hors txn | %d | %.1f |%n", noTxn.avgPerOpUs(), noTxn.throughputPerSec));
        md.append(String.format("| Dual-write en txn | %d | %.1f |%n", txn.avgPerOpUs(), txn.throughputPerSec));

        List<Map<String, Object>> modes = new ArrayList<>();
        modes.add(modeEntry("simple_insert", simple));
        modes.add(modeEntry("dualwrite_no_txn", noTxn));
        modes.add(modeEntry("dualwrite_txn", txn));
        return BenchResult.of(md.toString(),
            "name", "Dual-write cost",
            "params", Map.of("iterations", ITERATIONS, "concurrency", CONCURRENCY),
            "modes", modes);
    }

    private static Map<String, Object> modeEntry(String key, Result r) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("mode", key);
        m.put("avg_per_op_us", r.avgPerOpUs());
        m.put("throughput_msg_s", r.throughputPerSec);
        return m;
    }

    private static Job newJob() {
        return Job.newPending("price_recompute", Map.of("productId", "p-" + UUID.randomUUID()), 0, Instant.now());
    }

    private static Result measure(String label, java.util.function.IntConsumer op) throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(CONCURRENCY);
        long start = System.nanoTime();
        for (int i = 0; i < ITERATIONS; i++) {
            int finalI = i;
            pool.submit(() -> op.accept(finalI));
        }
        pool.shutdown();
        if (!pool.awaitTermination(5, TimeUnit.MINUTES)) {
            throw new IllegalStateException("Bench timeout: " + label);
        }
        long elapsedNs = System.nanoTime() - start;
        long avgPerOpNs = elapsedNs / ITERATIONS;
        double throughputPerSec = ITERATIONS * 1e9 / elapsedNs;
        return new Result(avgPerOpNs, throughputPerSec);
    }

    private record Result(long avgPerOpNs, double throughputPerSec) {
        long avgPerOpUs() { return avgPerOpNs / 1_000; }
    }
}
