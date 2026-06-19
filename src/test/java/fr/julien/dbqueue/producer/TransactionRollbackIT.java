package fr.julien.dbqueue.producer;

import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoCollection;
import fr.julien.dbqueue.AbstractMongoIT;
import fr.julien.dbqueue.core.Job;
import fr.julien.dbqueue.core.JobRepository;
import org.bson.Document;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Le test qui légitime la slide « dual-write résolu » : si l'un des deux
 * inserts échoue, on ne doit voir AUCUN document dans aucune des deux
 * collections.
 */
class TransactionRollbackIT extends AbstractMongoIT {

    @Test
    void exceptionBetweenInserts_rollsBackBothCollections() {
        MongoCollection<Document> orders = database.getCollection("orders");
        Document order = new Document("productId", "p1").append("quantity", 1);
        Job job = Job.newPending("price_recompute", Map.of("productId", "p1"), 0, Instant.now());

        assertThatThrownBy(() -> {
            try (ClientSession session = client.startSession()) {
                session.withTransaction(() -> {
                    orders.insertOne(session, order);
                    throw new IllegalStateException("forced failure");
                });
            }
        }).isInstanceOf(IllegalStateException.class);

        assertThat(orders.countDocuments()).isZero();
        assertThat(repository.collection().countDocuments()).isZero();
    }

    @Test
    void successfulTransaction_persistsBothDocuments() {
        MongoCollection<Document> orders = database.getCollection("orders");
        Document order = new Document("productId", "p1").append("quantity", 1);
        Job job = Job.newPending("price_recompute", Map.of("productId", "p1"), 0, Instant.now());

        try (ClientSession session = client.startSession()) {
            session.withTransaction(() -> {
                orders.insertOne(session, order);
                JobRepository.toDocument(job); // sanity check on mapping
                repository.insert(session, job);
                return null;
            });
        }

        assertThat(orders.countDocuments()).isEqualTo(1);
        assertThat(repository.collection().countDocuments()).isEqualTo(1);
    }
}
