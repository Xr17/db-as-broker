package fr.julien.dbqueue.features;

import com.mongodb.client.MongoCollection;
import fr.julien.dbqueue.core.Job;
import fr.julien.dbqueue.core.JobRepository;
import fr.julien.dbqueue.core.JobStatus;
import org.bson.Document;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;

import static com.mongodb.client.model.Filters.eq;
import static com.mongodb.client.model.Sorts.descending;

/**
 * Démo : la « DLQ » n'est pas une file séparée, c'est juste {@code status=FAILED}.
 * Le rejeu se fait via {@link fr.julien.dbqueue.observability.ReplayService}.
 * Cette feature expose une lecture simple des jobs en erreur (paginée par
 * {@code completedAt DESC}).
 */
@Component
public class DlqFeature {

    private final JobRepository repository;

    public DlqFeature(JobRepository repository) {
        this.repository = repository;
    }

    public List<Job> listFailed(String type, int limit) {
        MongoCollection<Document> coll = repository.collection();
        List<Job> result = new ArrayList<>();
        coll.find(eq("status", JobStatus.FAILED.name()))
            .filter(eq("type", type))
            .sort(descending("completedAt"))
            .limit(limit)
            .forEach(doc -> result.add(JobRepository.fromDocument(doc)));
        return result;
    }
}
