package fr.julien.dbqueue.worker;

import fr.julien.dbqueue.config.DbQueueProperties;
import fr.julien.dbqueue.core.JobRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;

/**
 * Cron dédié : remet en PENDING les jobs LOCKED expirés.
 *
 * <p>Volontairement isolé du polling principal. Point de talk : la lisibilité
 * d'un cron de 5 lignes vs. une logique de récupération inlinée dans chaque
 * worker.
 */
@Component
public class ZombieReaper {

    private static final Logger log = LoggerFactory.getLogger(ZombieReaper.class);

    private final JobRepository repository;
    private final DbQueueProperties properties;

    public ZombieReaper(JobRepository repository, DbQueueProperties properties) {
        this.repository = repository;
        this.properties = properties;
    }

    @Scheduled(fixedDelayString = "${dbqueue.reaper.interval-seconds}", timeUnit = java.util.concurrent.TimeUnit.SECONDS)
    public void reap() {
        Duration timeout = Duration.ofSeconds(properties.job().visibilityTimeoutSeconds());
        long resurrected = repository.reapZombies(timeout, Instant.now());
        if (resurrected > 0) {
            log.info("ZombieReaper: resurrected {} job(s)", resurrected);
        }
    }
}
