package fr.julien.dbqueue.ui;

import fr.julien.dbqueue.features.DelayedFeature;
import fr.julien.dbqueue.features.IdempotencyFeature;
import fr.julien.dbqueue.features.PriorityFeature;
import fr.julien.dbqueue.producer.JobProducer;
import fr.julien.dbqueue.simulation.PriceRecomputeProcessor;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Endpoints d'injection pour la démo live. Tout est synchrone et trivial —
 * c'est volontaire : la valeur du POC se voit en regardant la queue MongoDB
 * réagir, pas dans cette couche HTTP.
 */
@RestController
@RequestMapping("/demo")
public class DemoController {

    private final JobProducer producer;
    private final PriorityFeature priorityFeature;
    private final DelayedFeature delayedFeature;
    private final IdempotencyFeature idempotencyFeature;

    public DemoController(JobProducer producer, PriorityFeature priorityFeature,
                          DelayedFeature delayedFeature, IdempotencyFeature idempotencyFeature) {
        this.producer = producer;
        this.priorityFeature = priorityFeature;
        this.delayedFeature = delayedFeature;
        this.idempotencyFeature = idempotencyFeature;
    }

    @PostMapping("/enqueue")
    public Map<String, Object> enqueue(@RequestParam(defaultValue = "1") int count,
                                        @RequestParam(defaultValue = "0") int priority,
                                        @RequestParam(required = false) String category) {
        Map<String, Object> result = new LinkedHashMap<>();
        for (int i = 0; i < count; i++) {
            String productId = "prod-" + UUID.randomUUID().toString().substring(0, 8);
            Map<String, Object> payload = new HashMap<>();
            payload.put("productId", productId);
            if (category != null) payload.put("category", category);
            ObjectId id = producer.enqueue(PriceRecomputeProcessor.TYPE, payload, priority, Instant.now());
            result.put(productId, id.toHexString());
        }
        return result;
    }

    /** Inject un mix de priorités — typique d'une démo « regardez l'ordre de consommation ». */
    @PostMapping("/enqueue-mix")
    public Map<String, Integer> enqueueMix(@RequestParam(defaultValue = "1000") int total) {
        int high = 0, normal = 0;
        for (int i = 0; i < total; i++) {
            String productId = "prod-" + UUID.randomUUID().toString().substring(0, 8);
            if (ThreadLocalRandom.current().nextInt(10) == 0) {
                priorityFeature.enqueueHigh(productId);
                high++;
            } else {
                priorityFeature.enqueueNormal(productId);
                normal++;
            }
        }
        return Map.of("high", high, "normal", normal);
    }

    @PostMapping("/enqueue-delayed")
    public Map<String, String> enqueueDelayed(@RequestParam String productId,
                                                @RequestParam long delaySeconds) {
        ObjectId id = delayedFeature.enqueueDelayed(productId, Duration.ofSeconds(delaySeconds));
        return Map.of(productId, id.toHexString());
    }

    @PostMapping("/enqueue-idempotent")
    public Map<String, Object> enqueueIdempotent(@RequestParam String productId) {
        return idempotencyFeature.enqueueIfAbsent(productId)
            .<Map<String, Object>>map(id -> Map.of("inserted", true, "id", id.toHexString()))
            .orElseGet(() -> Map.of("inserted", false, "reason", "pending duplicate"));
    }

    /** Démo dual-write atomique : crée une commande + son job de recalcul de prix. */
    @PostMapping("/order")
    public Map<String, String> createOrder(@RequestParam String productId,
                                            @RequestParam(defaultValue = "1") int quantity) {
        Document order = new Document()
            .append("productId", productId)
            .append("quantity", quantity)
            .append("createdAt", new java.util.Date());
        var jobId = producer.enqueueWithOrder(order,
            fr.julien.dbqueue.core.Job.newPending(PriceRecomputeProcessor.TYPE,
                Map.of("productId", productId), 5, Instant.now()));
        return Map.of("orderProductId", productId, "jobId", jobId.toHexString());
    }
}
