package fr.julien.dbqueue.core;

import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Round-trip mapping {@link Job} ↔ {@link Document}. Pas de Mongo nécessaire.
 */
class JobMappingTest {

    @Test
    void roundTrip_preservesAllFields() {
        Instant now = Instant.parse("2026-05-21T10:00:00Z");
        Job original = new Job(
            new ObjectId(),
            "price_recompute",
            JobStatus.LOCKED,
            Map.of("productId", "p1", "category", "apparel"),
            7,
            now.plusSeconds(5),
            now,
            now.plusSeconds(1),
            "worker-42",
            2,
            null,
            "previous failure",
            null
        );

        Document doc = JobRepository.toDocument(original);
        Job round = JobRepository.fromDocument(doc);

        assertThat(round.id()).isEqualTo(original.id());
        assertThat(round.type()).isEqualTo(original.type());
        assertThat(round.status()).isEqualTo(original.status());
        assertThat(round.payload()).isEqualTo(original.payload());
        assertThat(round.priority()).isEqualTo(original.priority());
        assertThat(round.runAt()).isEqualTo(original.runAt());
        assertThat(round.createdAt()).isEqualTo(original.createdAt());
        assertThat(round.lockedAt()).isEqualTo(original.lockedAt());
        assertThat(round.workerId()).isEqualTo(original.workerId());
        assertThat(round.attempts()).isEqualTo(original.attempts());
        assertThat(round.lastError()).isEqualTo(original.lastError());
    }
}
