package fr.julien.dbqueue.observability;

import com.mongodb.client.MongoCollection;
import com.mongodb.client.result.UpdateResult;
import fr.julien.dbqueue.core.JobRepository;
import fr.julien.dbqueue.core.JobStatus;
import org.bson.Document;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.Date;

import static com.mongodb.client.model.Filters.and;
import static com.mongodb.client.model.Filters.eq;
import static com.mongodb.client.model.Filters.gte;
import static com.mongodb.client.model.Filters.lt;
import static com.mongodb.client.model.Updates.combine;
import static com.mongodb.client.model.Updates.set;
import static com.mongodb.client.model.Updates.unset;

/**
 * Le « bonus track qui tue » du talk : rejeu chirurgical par WHERE SQL-like.
 * Une seule {@code updateMany} fait l'équivalent d'un script ETL maison.
 *
 * <p>Volontairement basique : pas de cap, pas de batch. C'est censé être
 * un outil d'admin appelé à la main pendant un incident.
 */
@Service
public class ReplayService {

    private final JobRepository repository;

    public ReplayService(JobRepository repository) {
        this.repository = repository;
    }

    /**
     * Remet en PENDING tous les FAILED qui matchent les critères.
     * {@code attempts} est reset à 0 pour donner une vraie nouvelle chance.
     *
     * @return nombre de jobs effectivement remis en PENDING
     */
    public long replayFailed(String type, String category, Instant from, Instant to) {
        MongoCollection<Document> coll = repository.collection();
        UpdateResult result = coll.updateMany(
            and(
                eq("type", type),
                eq("status", JobStatus.FAILED.name()),
                eq("payload.category", category),
                gte("createdAt", Date.from(from)),
                lt("createdAt", Date.from(to))
            ),
            combine(
                set("status", JobStatus.PENDING.name()),
                set("attempts", 0),
                set("runAt", Date.from(Instant.now())),
                unset("lockedAt"),
                unset("workerId"),
                unset("completedAt")
            )
        );
        return result.getModifiedCount();
    }
}
