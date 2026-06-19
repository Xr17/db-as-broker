package fr.julien.dbqueue.observability;

import com.mongodb.client.MongoCollection;
import fr.julien.dbqueue.core.JobRepository;
import fr.julien.dbqueue.core.JobStatus;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import jakarta.annotation.PostConstruct;
import org.bson.Document;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Observabilité gratuite : agrégations MongoDB exposées en gauges Prometheus
 * + endpoint REST pour les démos live.
 *
 * <p>Le snapshot est rafraîchi toutes les secondes. Les gauges Prometheus
 * pointent vers des {@code AtomicLong} mis à jour à chaque snapshot — c'est
 * le pattern recommandé par Micrometer pour des valeurs calculées en batch.
 */
@Component
public class QueueMetrics {

    private final JobRepository repository;
    private final MeterRegistry meterRegistry;

    /** Une gauge par (type, status). Crée à la demande pour éviter une explosion à vide. */
    private final Map<String, AtomicLong> depthGauges = new ConcurrentHashMap<>();

    private volatile Snapshot lastSnapshot = new Snapshot(List.of(), 0.0, 0.0, Instant.EPOCH);

    public QueueMetrics(JobRepository repository, MeterRegistry meterRegistry) {
        this.repository = repository;
        this.meterRegistry = meterRegistry;
    }

    @PostConstruct
    public void init() {
        refresh();
    }

    @Scheduled(fixedDelay = 1000)
    public void refresh() {
        MongoCollection<Document> coll = repository.collection();
        List<Depth> depths = new ArrayList<>();

        // Profondeur par (type, status).
        coll.aggregate(List.of(
            new Document("$group", new Document("_id",
                new Document("type", "$type").append("status", "$status"))
                .append("count", new Document("$sum", 1)))
        )).forEach(doc -> {
            Document id = doc.get("_id", Document.class);
            String type = id.getString("type");
            String status = id.getString("status");
            long count = doc.get("count", Number.class).longValue();
            depths.add(new Depth(type, status, count));
            updateGauge(type, status, count);
        });

        // Reset à zéro des gauges absentes du résultat (sinon valeurs « collées »).
        for (Map.Entry<String, AtomicLong> entry : depthGauges.entrySet()) {
            boolean stillPresent = depths.stream()
                .anyMatch(d -> gaugeKey(d.type(), d.status()).equals(entry.getKey()));
            if (!stillPresent) entry.getValue().set(0);
        }

        // Taux d'échec sur la dernière heure.
        Instant oneHourAgo = Instant.now().minus(1, ChronoUnit.HOURS);
        double failureRate = computeFailureRate(coll, oneHourAgo);

        // Latence moyenne (completedAt - createdAt) sur la dernière heure.
        double avgLatencyMs = computeAvgLatencyMs(coll, oneHourAgo);

        lastSnapshot = new Snapshot(depths, failureRate, avgLatencyMs, Instant.now());
    }

    private void updateGauge(String type, String status, long count) {
        String key = gaugeKey(type, status);
        AtomicLong holder = depthGauges.computeIfAbsent(key, k -> {
            AtomicLong v = new AtomicLong(0);
            meterRegistry.gauge("dbqueue.depth",
                Tags.of("type", type, "status", status), v, AtomicLong::doubleValue);
            return v;
        });
        holder.set(count);
    }

    private static String gaugeKey(String type, String status) {
        return type + "|" + status;
    }

    private double computeFailureRate(MongoCollection<Document> coll, Instant since) {
        long total = 0, failed = 0;
        for (Document doc : coll.aggregate(List.of(
            new Document("$match", new Document("completedAt", new Document("$gte", java.util.Date.from(since)))),
            new Document("$group", new Document("_id", "$status").append("count", new Document("$sum", 1)))
        ))) {
            long count = doc.get("count", Number.class).longValue();
            total += count;
            if (JobStatus.FAILED.name().equals(doc.getString("_id"))) failed = count;
        }
        return total == 0 ? 0.0 : (double) failed / total;
    }

    private double computeAvgLatencyMs(MongoCollection<Document> coll, Instant since) {
        for (Document doc : coll.aggregate(List.of(
            new Document("$match", new Document("status", JobStatus.DONE.name())
                .append("completedAt", new Document("$gte", java.util.Date.from(since))))
            , new Document("$project", new Document("latencyMs",
                new Document("$subtract", List.of("$completedAt", "$createdAt"))))
            , new Document("$group", new Document("_id", null)
                .append("avg", new Document("$avg", "$latencyMs")))
        ))) {
            Number avg = doc.get("avg", Number.class);
            return avg == null ? 0.0 : avg.doubleValue();
        }
        return 0.0;
    }

    public Snapshot snapshot() {
        return lastSnapshot;
    }

    public record Snapshot(List<Depth> depths, double failureRate1h, double avgLatencyMs1h, Instant takenAt) {
        public Snapshot {
            depths = depths == null ? List.of() : Collections.unmodifiableList(depths);
        }
    }

    public record Depth(String type, String status, long count) {}
}
