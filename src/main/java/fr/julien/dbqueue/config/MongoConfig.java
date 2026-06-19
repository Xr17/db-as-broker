package fr.julien.dbqueue.config;

import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import fr.julien.dbqueue.core.JobRepository;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.concurrent.TimeUnit;

@Configuration
public class MongoConfig {

    @Bean(destroyMethod = "close")
    public MongoClient mongoClient(DbQueueProperties props) {
        ConnectionString cs = new ConnectionString(props.mongo().uri());
        MongoClientSettings settings = MongoClientSettings.builder()
            .applyConnectionString(cs)
            .applyToSocketSettings(b -> b.connectTimeout(5, TimeUnit.SECONDS))
            .build();
        return MongoClients.create(settings);
    }

    @Bean
    public MongoDatabase mongoDatabase(MongoClient client, DbQueueProperties props) {
        return client.getDatabase(props.mongo().database());
    }

    /**
     * Crée le repository et déclenche {@code ensureIndexes()} au démarrage.
     * On ne met pas {@code @PostConstruct} dans {@link JobRepository} pour le garder
     * utilisable hors Spring (benchmarks, tests bas-niveau).
     */
    @Bean
    public JobRepository jobRepository(MongoDatabase database) {
        JobRepository repo = new JobRepository(database);
        repo.ensureIndexes();
        return repo;
    }
}
