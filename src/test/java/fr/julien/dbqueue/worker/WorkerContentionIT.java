package fr.julien.dbqueue.worker;

import fr.julien.dbqueue.AbstractMongoIT;
import fr.julien.dbqueue.core.Job;
import fr.julien.dbqueue.core.JobStatus;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Le test qui valide la promesse cœur du POC :
 * 100 workers en parallèle, 1000 jobs → exactement 1000 traitements, jamais plus.
 *
 * <p>Pas de processor « réel » : on compte juste les locks réussis. C'est
 * suffisant pour prouver l'atomicité du {@code findOneAndUpdate}.
 */
class WorkerContentionIT extends AbstractMongoIT {

    private static final int WORKERS = 100;
    private static final int JOBS = 1000;

    @Test
    void hundredWorkersOnAThousandJobs_neverDoubleProcess() throws Exception {
        // Insère 1000 jobs PENDING avec productId uniques (pour ne pas heurter l'index idempotence).
        for (int i = 0; i < JOBS; i++) {
            repository.insert(Job.newPending("price_recompute",
                Map.of("productId", "p-" + UUID.randomUUID()), 0, Instant.now()));
        }

        AtomicInteger processed = new AtomicInteger();
        ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor();

        for (int i = 0; i < WORKERS; i++) {
            String workerId = "w-" + i;
            pool.submit(() -> {
                while (true) {
                    var locked = repository.lockNext(workerId, Instant.now());
                    if (locked.isEmpty()) return;
                    processed.incrementAndGet();
                    repository.markDone(locked.get().id(), Instant.now());
                }
            });
        }

        pool.shutdown();
        assertThat(pool.awaitTermination(60, TimeUnit.SECONDS)).isTrue();

        assertThat(processed.get()).isEqualTo(JOBS);
        assertThat(repository.countByStatus("price_recompute", JobStatus.DONE)).isEqualTo(JOBS);
        assertThat(repository.countByStatus("price_recompute", JobStatus.PENDING)).isZero();
        assertThat(repository.countByStatus("price_recompute", JobStatus.LOCKED)).isZero();
    }
}
