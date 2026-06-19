package fr.julien.dbqueue.worker;

import fr.julien.dbqueue.config.DbQueueProperties;
import fr.julien.dbqueue.core.Job;
import fr.julien.dbqueue.core.JobRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.time.Instant;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Boucle de polling d'UN worker. Schéma :
 * <ol>
 *   <li>{@code lockNext} atomique → si KO, sleep avec backoff, retry.</li>
 *   <li>Délègue au {@link JobProcessor} correspondant.</li>
 *   <li>OK → {@code markDone}. KO → retry exponentiel ou FAILED selon {@code attempts}.</li>
 * </ol>
 *
 * <p>Tourne en virtual thread (Java 21). Pas d'état partagé — chaque worker a
 * son {@code workerId} unique pour pouvoir retrouver « qui a verrouillé quoi ».
 */
public class JobWorker implements Runnable {

    private static final Logger log = LoggerFactory.getLogger(JobWorker.class);

    private final String workerId;
    private final JobRepository repository;
    private final JobProcessorRegistry registry;
    private final DbQueueProperties properties;
    private final AtomicBoolean running;

    public JobWorker(String workerId, JobRepository repository,
                     JobProcessorRegistry registry, DbQueueProperties properties,
                     AtomicBoolean running) {
        this.workerId = workerId;
        this.repository = repository;
        this.registry = registry;
        this.properties = properties;
        this.running = running;
    }

    @Override
    public void run() {
        long backoffMs = properties.workers().pollIntervalMs();
        long maxBackoffMs = properties.workers().pollBackoffMaxMs();

        while (running.get() && !Thread.currentThread().isInterrupted()) {
            try {
                Optional<Job> locked = repository.lockNext(workerId, Instant.now());
                if (locked.isPresent()) {
                    processOne(locked.get());
                    backoffMs = properties.workers().pollIntervalMs(); // reset
                } else {
                    Thread.sleep(backoffMs);
                    backoffMs = Math.min(backoffMs * 2, maxBackoffMs);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (Exception e) {
                log.error("[{}] unexpected polling error", workerId, e);
                try { Thread.sleep(properties.workers().pollIntervalMs()); }
                catch (InterruptedException ie) { Thread.currentThread().interrupt(); return; }
            }
        }
    }

    private void processOne(Job job) {
        try {
            JobProcessor processor = registry.get(job.type());
            processor.process(job);
            repository.markDone(job.id(), Instant.now());
            log.debug("[{}] DONE {}", workerId, job.id());
        } catch (Exception e) {
            handleFailure(job, e);
        }
    }

    private void handleFailure(Job job, Exception e) {
        int newAttempts = job.attempts() + 1;
        int maxRetries = properties.job().maxRetries();
        if (newAttempts >= maxRetries) {
            String stack = stacktrace(e);
            repository.markFailed(job.id(), Instant.now(), e.getMessage(), stack);
            log.warn("[{}] FAILED {} after {} attempts: {}", workerId, job.id(), newAttempts, e.getMessage());
        } else {
            // Backoff exponentiel : 2^newAttempts * baseDelay (formule du spec).
            long delayMs = (long) (Math.pow(2, newAttempts) * properties.job().retryBaseDelayMs());
            Instant nextRunAt = Instant.now().plusMillis(delayMs);
            repository.markForRetry(job.id(), nextRunAt, e.getMessage());
            log.info("[{}] retry {} #{} in {}ms: {}", workerId, job.id(), newAttempts, delayMs, e.getMessage());
        }
    }

    private static String stacktrace(Throwable t) {
        StringWriter sw = new StringWriter();
        t.printStackTrace(new PrintWriter(sw));
        return sw.toString();
    }

    public String workerId() {
        return workerId;
    }
}
