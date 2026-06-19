package fr.julien.dbqueue.observability;

import fr.julien.dbqueue.AbstractMongoIT;
import fr.julien.dbqueue.core.Job;
import fr.julien.dbqueue.core.JobStatus;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class ReplayServiceIT extends AbstractMongoIT {

    @Test
    void replay_onlyTouchesMatchingFailedJobs() {
        Instant from = Instant.now().minus(2, ChronoUnit.HOURS);
        Instant to = Instant.now().plus(1, ChronoUnit.MINUTES);

        // Cible (apparel + FAILED + dans la fenêtre)
        ObjectId target = repository.insert(Job.newPending(
            "price_recompute", Map.of("productId", "p1", "category", "apparel"), 0, Instant.now()));
        repository.markFailed(target, Instant.now(), "boom", "stack");

        // Hors cible — mauvaise catégorie
        ObjectId other = repository.insert(Job.newPending(
            "price_recompute", Map.of("productId", "p2", "category", "shoes"), 0, Instant.now()));
        repository.markFailed(other, Instant.now(), "boom", "stack");

        // Hors cible — statut DONE
        ObjectId done = repository.insert(Job.newPending(
            "price_recompute", Map.of("productId", "p3", "category", "apparel"), 0, Instant.now()));
        repository.markDone(done, Instant.now());

        ReplayService service = new ReplayService(repository);
        long modified = service.replayFailed("price_recompute", "apparel", from, to);

        assertThat(modified).isEqualTo(1);
        assertThat(repository.findById(target).orElseThrow().status()).isEqualTo(JobStatus.PENDING);
        assertThat(repository.findById(target).orElseThrow().attempts()).isZero();
        assertThat(repository.findById(other).orElseThrow().status()).isEqualTo(JobStatus.FAILED);
        assertThat(repository.findById(done).orElseThrow().status()).isEqualTo(JobStatus.DONE);
    }
}
