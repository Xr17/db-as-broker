package fr.julien.dbqueue.features;

import com.mongodb.MongoWriteException;
import fr.julien.dbqueue.AbstractMongoIT;
import fr.julien.dbqueue.core.Job;
import fr.julien.dbqueue.core.JobStatus;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IdempotencyIT extends AbstractMongoIT {

    @Test
    void uniquePartialIndex_blocksDuplicatePendingForSameProduct() {
        repository.insert(Job.newPending("price_recompute", Map.of("productId", "P-42"), 0, Instant.now()));

        assertThatThrownBy(() -> repository.insert(
            Job.newPending("price_recompute", Map.of("productId", "P-42"), 0, Instant.now())))
            .isInstanceOf(MongoWriteException.class);
    }

    @Test
    void differentProduct_or_differentType_isAllowed() {
        repository.insert(Job.newPending("price_recompute", Map.of("productId", "A"), 0, Instant.now()));
        // Même type, productId différent → OK
        repository.insert(Job.newPending("price_recompute", Map.of("productId", "B"), 0, Instant.now()));
        // Même productId, type différent → OK
        repository.insert(Job.newPending("inventory_check", Map.of("productId", "A"), 0, Instant.now()));

        assertThat(repository.collection().countDocuments()).isEqualTo(3);
    }

    @Test
    void onceDone_canReenqueueSameProduct() {
        ObjectId id = repository.insert(Job.newPending("price_recompute", Map.of("productId", "P-1"), 0, Instant.now()));
        repository.markDone(id, Instant.now());
        repository.insert(Job.newPending("price_recompute", Map.of("productId", "P-1"), 0, Instant.now()));

        assertThat(repository.countByStatus("price_recompute", JobStatus.PENDING)).isEqualTo(1);
        assertThat(repository.countByStatus("price_recompute", JobStatus.DONE)).isEqualTo(1);
    }
}
