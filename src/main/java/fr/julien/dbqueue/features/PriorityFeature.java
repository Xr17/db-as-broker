package fr.julien.dbqueue.features;

import fr.julien.dbqueue.producer.JobProducer;
import fr.julien.dbqueue.simulation.PriceRecomputeProcessor;
import org.bson.types.ObjectId;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.Map;

/**
 * Démo : la priorité est gérée par le tri du {@code findOneAndUpdate}
 * ({@code priority DESC, runAt ASC}) — index {@code idx_polling}.
 * Aucune logique ici, on ne fait qu'injecter des jobs avec différentes priorités.
 */
@Component
public class PriorityFeature {

    private final JobProducer producer;

    public PriorityFeature(JobProducer producer) {
        this.producer = producer;
    }

    public ObjectId enqueueHigh(String productId) {
        return producer.enqueue(PriceRecomputeProcessor.TYPE,
            Map.of("productId", productId, "tier", "vip"), 10, Instant.now());
    }

    public ObjectId enqueueNormal(String productId) {
        return producer.enqueue(PriceRecomputeProcessor.TYPE,
            Map.of("productId", productId, "tier", "std"), 0, Instant.now());
    }
}
