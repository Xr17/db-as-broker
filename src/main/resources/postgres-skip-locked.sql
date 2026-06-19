-- Équivalent du polling atomique côté PostgreSQL — pour la slide de transition.
-- À comparer avec :
--   collection.findOneAndUpdate(
--     and(eq("status","PENDING"), lte("runAt", now)),
--     combine(set("status","LOCKED"), set("lockedAt", now), set("workerId", w)),
--     sort(descending("priority"), ascending("runAt")), returnDocument=AFTER)

UPDATE jobs
SET    status     = 'LOCKED',
       locked_at  = NOW(),
       worker_id  = :worker_id
WHERE  id = (
    SELECT id
    FROM   jobs
    WHERE  status = 'PENDING' AND run_at <= NOW()
    ORDER  BY priority DESC, run_at ASC
    FOR    UPDATE SKIP LOCKED
    LIMIT  1
)
RETURNING *;
