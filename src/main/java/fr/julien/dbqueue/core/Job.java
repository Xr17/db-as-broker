package fr.julien.dbqueue.core;

import org.bson.types.ObjectId;

import java.time.Instant;
import java.util.Map;

/**
 * Représentation immuable d'un job en mémoire.
 * Tous les champs nullables ({@code lockedAt}, {@code workerId}, {@code completedAt},
 * {@code lastError}, {@code errorStack}) reflètent la cardinalité réelle en base.
 */
public record Job(
    ObjectId id,
    String type,
    JobStatus status,
    Map<String, Object> payload,
    int priority,
    Instant runAt,
    Instant createdAt,
    Instant lockedAt,
    String workerId,
    int attempts,
    Instant completedAt,
    String lastError,
    String errorStack
) {
    /** Crée un job neuf prêt à être inséré. */
    public static Job newPending(String type, Map<String, Object> payload, int priority, Instant runAt) {
        Instant now = Instant.now();
        return new Job(
            null,
            type,
            JobStatus.PENDING,
            payload,
            priority,
            runAt != null ? runAt : now,
            now,
            null, null,
            0,
            null, null, null
        );
    }
}
