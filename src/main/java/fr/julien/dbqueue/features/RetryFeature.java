package fr.julien.dbqueue.features;

import fr.julien.dbqueue.config.DbQueueProperties;
import org.springframework.stereotype.Component;

/**
 * Démo : formule du backoff exponentiel.
 *
 * <p>Le calcul est volontairement extrait dans une méthode pure pour pouvoir
 * être testé unitairement ET cité dans une slide. La logique d'application
 * (incrément, transition de statut) reste dans {@link fr.julien.dbqueue.worker.JobWorker}.
 */
@Component
public class RetryFeature {

    private final DbQueueProperties properties;

    public RetryFeature(DbQueueProperties properties) {
        this.properties = properties;
    }

    /**
     * Formule du spec : {@code Math.pow(2, attempts) * baseDelay}.
     * {@code attempts} = nombre de tentatives déjà comptées (post-incrément).
     */
    public long backoffMillis(int attempts) {
        return backoffMillis(attempts, properties.job().retryBaseDelayMs());
    }

    public static long backoffMillis(int attempts, long baseDelayMs) {
        if (attempts < 1) {
            throw new IllegalArgumentException("attempts must be >= 1");
        }
        return (long) (Math.pow(2, attempts) * baseDelayMs);
    }
}
