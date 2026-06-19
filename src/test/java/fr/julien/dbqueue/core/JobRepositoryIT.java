package fr.julien.dbqueue.core;

import com.mongodb.MongoWriteException;
import fr.julien.dbqueue.AbstractMongoIT;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JobRepositoryIT extends AbstractMongoIT {

    @Test
    void insertAndLockNext_returnsJobInLockedState() {
        ObjectId id = repository.insert(Job.newPending(
            "price_recompute", Map.of("productId", "p1"), 0, Instant.now()));

        Optional<Job> locked = repository.lockNext("w1", Instant.now());

        assertThat(locked).isPresent();
        assertThat(locked.get().id()).isEqualTo(id);
        assertThat(locked.get().status()).isEqualTo(JobStatus.LOCKED);
        assertThat(locked.get().workerId()).isEqualTo("w1");
        assertThat(locked.get().attempts()).isZero();
    }

    @Test
    void lockNext_respectsPriorityThenRunAt() {
        Instant now = Instant.now();
        ObjectId low = repository.insert(Job.newPending("t", Map.of("productId", "p1"), 0, now));
        ObjectId high = repository.insert(Job.newPending("t", Map.of("productId", "p2"), 10, now.plusMillis(1)));

        Optional<Job> first = repository.lockNext("w", Instant.now());
        assertThat(first).get().extracting(Job::id).isEqualTo(high);

        Optional<Job> second = repository.lockNext("w", Instant.now());
        assertThat(second).get().extracting(Job::id).isEqualTo(low);
    }

    @Test
    void lockNext_skipsJobsScheduledInTheFuture() {
        repository.insert(Job.newPending("t", Map.of("productId", "p1"), 0,
            Instant.now().plus(Duration.ofMinutes(10))));

        assertThat(repository.lockNext("w", Instant.now())).isEmpty();
    }

    @Test
    void reapZombies_resurrectsLockedJobsPastVisibilityTimeout() {
        ObjectId id = repository.insert(Job.newPending("t", Map.of("productId", "p1"), 0, Instant.now()));
        repository.lockNext("dead-worker", Instant.now());

        // Simule un lock vieux d'1h en réécrivant lockedAt directement.
        Instant oneHourAgo = Instant.now().minus(Duration.ofHours(1));
        repository.collection().updateOne(
            new org.bson.Document("_id", id),
            new org.bson.Document("$set", new org.bson.Document("lockedAt", java.util.Date.from(oneHourAgo)))
        );

        long resurrected = repository.reapZombies(Duration.ofSeconds(30), Instant.now());

        assertThat(resurrected).isEqualTo(1);
        assertThat(repository.findById(id)).get().extracting(Job::status).isEqualTo(JobStatus.PENDING);
    }

    @Test
    void uniquePartialIndex_rejectsDuplicatePending() {
        repository.insert(Job.newPending("price_recompute", Map.of("productId", "p1"), 0, Instant.now()));

        assertThatThrownBy(() -> repository.insert(
            Job.newPending("price_recompute", Map.of("productId", "p1"), 0, Instant.now())))
            .isInstanceOf(MongoWriteException.class)
            .matches(e -> ((MongoWriteException) e).getError().getCode() == 11000);
    }

    @Test
    void uniquePartialIndex_allowsReinsertAfterDone() {
        ObjectId id = repository.insert(Job.newPending("price_recompute", Map.of("productId", "p1"), 0, Instant.now()));
        repository.markDone(id, Instant.now());

        // Le partial index ne couvre que PENDING — on doit pouvoir réinsérer.
        repository.insert(Job.newPending("price_recompute", Map.of("productId", "p1"), 0, Instant.now()));

        long pending = repository.countByStatus("price_recompute", JobStatus.PENDING);
        assertThat(pending).isEqualTo(1);
    }
}
