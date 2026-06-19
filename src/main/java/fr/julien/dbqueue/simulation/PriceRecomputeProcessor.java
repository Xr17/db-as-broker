package fr.julien.dbqueue.simulation;

import fr.julien.dbqueue.config.DbQueueProperties;
import fr.julien.dbqueue.core.Job;
import fr.julien.dbqueue.worker.JobProcessor;
import org.springframework.stereotype.Component;

import java.util.concurrent.ThreadLocalRandom;

/**
 * Simulation du recalcul de prix Decathlon : sleep + taux d'échec injecté.
 * Configurable via {@code dbqueue.simulation.*}.
 */
@Component
public class PriceRecomputeProcessor implements JobProcessor {

    public static final String TYPE = "price_recompute";

    private final DbQueueProperties properties;

    public PriceRecomputeProcessor(DbQueueProperties properties) {
        this.properties = properties;
    }

    @Override
    public String type() {
        return TYPE;
    }

    @Override
    public void process(Job job) throws Exception {
        long min = properties.simulation().processingTimeMinMs();
        long max = properties.simulation().processingTimeMaxMs();
        long sleep = min + ThreadLocalRandom.current().nextLong(Math.max(1, max - min + 1));
        Thread.sleep(sleep);

        if (ThreadLocalRandom.current().nextDouble() < properties.simulation().failureRate()) {
            throw new RuntimeException("simulated failure (price service timeout) for product="
                + (job.payload() != null ? job.payload().get("productId") : "?"));
        }
    }
}
