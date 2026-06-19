package fr.julien.dbqueue.producer;

import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import fr.julien.dbqueue.config.DbQueueProperties;
import fr.julien.dbqueue.core.Job;
import fr.julien.dbqueue.core.JobRepository;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.Map;

/**
 * Insère des jobs.
 *
 * <p>{@link #enqueueWithOrder(Document, Job)} démontre LE pattern qui rend le talk
 * convaincant : un même {@code ClientSession} couvre l'insert de l'ordre métier
 * ET du job → atomicité au niveau de MongoDB, dual-write éliminé.
 *
 * <p>Test associé : {@code TransactionRollbackIT} force une exception entre les
 * deux inserts et vérifie qu'aucun document n'est persisté.
 */
@Component
public class JobProducer {

    public static final String ORDERS_COLLECTION = "orders";

    private final MongoClient client;
    private final MongoCollection<Document> orders;
    private final JobRepository jobRepository;

    public JobProducer(MongoClient client, MongoDatabase database, JobRepository jobRepository,
                       DbQueueProperties properties) {
        this.client = client;
        this.orders = database.getCollection(ORDERS_COLLECTION);
        this.jobRepository = jobRepository;
    }

    /** Insertion simple — utilisée pour les démos courantes et les benchmarks. */
    public ObjectId enqueue(Job job) {
        return jobRepository.insert(job);
    }

    public ObjectId enqueue(String type, Map<String, Object> payload) {
        return enqueue(Job.newPending(type, payload, 0, Instant.now()));
    }

    public ObjectId enqueue(String type, Map<String, Object> payload, int priority, Instant runAt) {
        return enqueue(Job.newPending(type, payload, priority, runAt));
    }

    /**
     * Le pattern « dual-write résolu » : un seul ClientSession, deux inserts,
     * un commit atomique côté MongoDB.
     */
    public ObjectId enqueueWithOrder(Document order, Job job) {
        try (ClientSession session = client.startSession()) {
            return session.withTransaction(() -> {
                orders.insertOne(session, order);
                return jobRepository.insert(session, job);
            });
        }
    }

    /**
     * Variante destinée à la démo du rollback : on insère l'ordre, puis on
     * jette volontairement. Aucun des deux documents ne doit subsister.
     */
    public void enqueueWithOrderAndForcedFailure(Document order, Job job) {
        try (ClientSession session = client.startSession()) {
            session.withTransaction(() -> {
                orders.insertOne(session, order);
                // Force l'échec entre les deux inserts pour démontrer l'atomicité.
                throw new IllegalStateException("simulated failure between orders.insert and jobs.insert");
            });
        }
    }

    public MongoCollection<Document> orders() {
        return orders;
    }
}
