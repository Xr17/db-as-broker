package fr.julien.dbqueue.features;

import fr.julien.dbqueue.AbstractMongoIT;
import fr.julien.dbqueue.core.Job;
import fr.julien.dbqueue.core.JobStatus;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class RetryDlqIT extends AbstractMongoIT {

    @Test
    void retryThenDlq_afterFiveAttempts_jobIsFAILED() {
        ObjectId id = repository.insert(Job.newPending(
            "price_recompute", Map.of("productId", "p1"), 0, Instant.now()));

        // 5 cycles : lock → markForRetry (4 fois) puis markFailed (la 5e).
        for (int i = 1; i <= 4; i++) {
            var locked = repository.lockNext("w", Instant.now());
            assertThat(locked).isPresent();
            // On force runAt = now pour pouvoir re-locker tout de suite.
            repository.markForRetry(id, Instant.now(), "boom " + i);
        }
        var fifth = repository.lockNext("w", Instant.now());
        assertThat(fifth).isPresent();
        repository.markFailed(id, Instant.now(), "boom 5", "stack-here");

        var failed = repository.findById(id).orElseThrow();
        assertThat(failed.status()).isEqualTo(JobStatus.FAILED);
        assertThat(failed.attempts()).isEqualTo(5);
        assertThat(failed.errorStack()).isEqualTo("stack-here");
        assertThat(failed.lastError()).isEqualTo("boom 5");
    }

    @Test
    void backoffFormula_matchesSpec() {
        // 2^1 * 1000 = 2000ms, 2^5 * 1000 = 32000ms
        assertThat(RetryFeature.backoffMillis(1, 1000)).isEqualTo(2000);
        assertThat(RetryFeature.backoffMillis(5, 1000)).isEqualTo(32000);
    }
}
