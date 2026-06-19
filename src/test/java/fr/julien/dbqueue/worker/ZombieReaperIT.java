package fr.julien.dbqueue.worker;

import fr.julien.dbqueue.AbstractMongoIT;
import fr.julien.dbqueue.core.Job;
import fr.julien.dbqueue.core.JobStatus;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class ZombieReaperIT extends AbstractMongoIT {

    @Test
    void crashedWorker_jobReclaimedByReaper() {
        ObjectId id = repository.insert(Job.newPending(
            "price_recompute", Map.of("productId", "p1"), 0, Instant.now()));

        // Worker prend le job…
        var locked = repository.lockNext("crashy-worker", Instant.now());
        assertThat(locked).isPresent();

        // … et ne termine jamais. On rembobine son lockedAt pour simuler 1h sans nouvelles.
        repository.collection().updateOne(
            new Document("_id", id),
            new Document("$set", new Document("lockedAt",
                java.util.Date.from(Instant.now().minus(Duration.ofHours(1)))))
        );

        long reaped = repository.reapZombies(Duration.ofSeconds(30), Instant.now());

        assertThat(reaped).isEqualTo(1);
        var resurrected = repository.findById(id).orElseThrow();
        assertThat(resurrected.status()).isEqualTo(JobStatus.PENDING);
        assertThat(resurrected.workerId()).isNull();
        assertThat(resurrected.lockedAt()).isNull();
    }
}
