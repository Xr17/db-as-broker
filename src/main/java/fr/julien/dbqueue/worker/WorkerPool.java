package fr.julien.dbqueue.worker;

import fr.julien.dbqueue.config.DbQueueProperties;
import fr.julien.dbqueue.core.JobRepository;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.lang.management.ManagementFactory;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Lance N {@link JobWorker} dans des virtual threads (Java 21).
 * Un virtual thread par worker, isolé : pas de coordination en mémoire,
 * la coordination passe uniquement par {@code findOneAndUpdate} côté Mongo.
 */
@Component
public class WorkerPool {

    private static final Logger log = LoggerFactory.getLogger(WorkerPool.class);

    private final JobRepository repository;
    private final JobProcessorRegistry registry;
    private final DbQueueProperties properties;

    private final AtomicBoolean running = new AtomicBoolean(false);
    private ExecutorService executor;
    private final List<JobWorker> workers = new ArrayList<>();

    public WorkerPool(JobRepository repository, JobProcessorRegistry registry, DbQueueProperties properties) {
        this.repository = repository;
        this.registry = registry;
        this.properties = properties;
    }

    @PostConstruct
    public void start() {
        int count = properties.workers().count();
        running.set(true);
        executor = Executors.newVirtualThreadPerTaskExecutor();

        String host = ManagementFactory.getRuntimeMXBean().getName(); // pid@host

        for (int i = 0; i < count; i++) {
            String workerId = host + "-" + i + "-" + UUID.randomUUID().toString().substring(0, 8);
            JobWorker worker = new JobWorker(workerId, repository, registry, properties, running);
            workers.add(worker);
            executor.submit(worker);
        }
        log.info("WorkerPool started — {} virtual-thread workers", count);
    }

    @PreDestroy
    public void stop() {
        log.info("WorkerPool stopping…");
        running.set(false);
        if (executor != null) {
            executor.shutdown();
            try {
                if (!executor.awaitTermination(10, TimeUnit.SECONDS)) {
                    executor.shutdownNow();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                executor.shutdownNow();
            }
        }
        log.info("WorkerPool stopped");
    }

    public List<String> workerIds() {
        return workers.stream().map(JobWorker::workerId).toList();
    }

    public boolean isRunning() {
        return running.get();
    }
}
