package fr.julien.dbqueue.features;

import com.mongodb.MongoWriteException;
import fr.julien.dbqueue.producer.JobProducer;
import fr.julien.dbqueue.simulation.PriceRecomputeProcessor;
import org.bson.types.ObjectId;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.Map;
import java.util.Optional;

/**
 * Démo : index unique partiel sur {@code (type, payload.productId)} filtré sur
 * {@code status: PENDING}. Conséquence directe :
 * <ul>
 *   <li>Tant qu'un job PENDING existe pour ce produit, toute nouvelle insertion
 *       est rejetée avec un code 11000 (duplicate key).</li>
 *   <li>Dès qu'il passe DONE/FAILED, on peut réinsérer une nouvelle demande.</li>
 * </ul>
 * Code 11000 = MongoDB duplicate key (cf. {@code com.mongodb.ErrorCategory}).
 */
@Component
public class IdempotencyFeature {

    public static final int DUPLICATE_KEY_CODE = 11000;

    private final JobProducer producer;

    public IdempotencyFeature(JobProducer producer) {
        this.producer = producer;
    }

    /**
     * Tente l'insertion. Renvoie l'id du job créé, ou {@code Optional.empty()}
     * si un PENDING équivalent existe déjà — c'est la définition métier de
     * l'idempotence pour ce POC.
     */
    public Optional<ObjectId> enqueueIfAbsent(String productId) {
        try {
            return Optional.of(producer.enqueue(
                PriceRecomputeProcessor.TYPE,
                Map.of("productId", productId), 0, Instant.now()));
        } catch (MongoWriteException e) {
            if (e.getError().getCode() == DUPLICATE_KEY_CODE) {
                return Optional.empty();
            }
            throw e;
        }
    }
}
