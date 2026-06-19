package fr.julien.dbqueue;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import fr.julien.dbqueue.core.JobRepository;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * Base pour tous les tests d'intégration. Deux modes :
 * <ul>
 *   <li>par défaut : démarre un {@link MongoDBContainer} via Testcontainers ;</li>
 *   <li>si la variable d'environnement {@code DBQUEUE_TEST_MONGO_URI} est définie,
 *       on tape sur un Mongo externe déjà démarré (ex : {@code docker-compose up mongo}).
 *       Pratique sur Docker Desktop ≥ 4.x où testcontainers/docker-java peine à
 *       négocier l'API.</li>
 * </ul>
 * Dans les deux modes, chaque test commence par un {@code database.drop()} pour
 * partir propre.
 */
public abstract class AbstractMongoIT {

    private static final String EXTERNAL_URI_ENV = "DBQUEUE_TEST_MONGO_URI";

    protected static MongoDBContainer mongo;
    protected static MongoClient client;
    protected static MongoDatabase database;
    protected static JobRepository repository;
    private static String activeUri;

    @BeforeAll
    static void startMongo() {
        String externalUri = System.getenv(EXTERNAL_URI_ENV);
        if (externalUri != null && !externalUri.isBlank()) {
            activeUri = externalUri;
        } else {
            mongo = new MongoDBContainer(DockerImageName.parse("mongo:7"));
            mongo.start();
            activeUri = mongo.getReplicaSetUrl();
        }
        client = MongoClients.create(activeUri);
        database = client.getDatabase("dbqueue-it");
        // Reset complet : si la DB existe d'un run précédent (Mongo externe persistent),
        // on évite IndexKeySpecsConflict si la définition d'un index a changé entre runs.
        database.drop();
        repository = new JobRepository(database);
        repository.ensureIndexes();
    }

    @BeforeEach
    void resetDatabase() {
        database.drop();
        repository.ensureIndexes();
    }

    @AfterAll
    static void stopMongo() {
        if (client != null) client.close();
        if (mongo != null) mongo.stop();
    }

    protected static String connectionString() {
        return activeUri;
    }
}
