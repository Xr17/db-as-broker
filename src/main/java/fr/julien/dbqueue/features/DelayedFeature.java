package fr.julien.dbqueue.features;

import fr.julien.dbqueue.producer.JobProducer;
import fr.julien.dbqueue.simulation.PriceRecomputeProcessor;
import org.bson.types.ObjectId;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;

/**
 * Démo : départ différé via {@code runAt}.
 * Le filtre de polling {@code runAt <= now} fait tout le boulot — aucun scheduler
 * dédié, aucune file séparée.
 */
@Component
public class DelayedFeature {

    private final JobProducer producer;

    public DelayedFeature(JobProducer producer) {
        this.producer = producer;
    }

    public ObjectId enqueueDelayed(String productId, Duration delay) {
        Instant runAt = Instant.now().plus(delay);
        return producer.enqueue(PriceRecomputeProcessor.TYPE,
            Map.of("productId", productId), 0, runAt);
    }
}
