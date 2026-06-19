package fr.julien.dbqueue.core;

import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.FindOneAndUpdateOptions;
import com.mongodb.client.model.IndexOptions;
import com.mongodb.client.model.Indexes;
import com.mongodb.client.model.ReturnDocument;
import com.mongodb.client.model.Sorts;
import com.mongodb.client.result.UpdateResult;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.bson.types.ObjectId;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static com.mongodb.client.model.Filters.and;
import static com.mongodb.client.model.Filters.eq;
import static com.mongodb.client.model.Filters.in;
import static com.mongodb.client.model.Filters.lt;
import static com.mongodb.client.model.Filters.lte;
import static com.mongodb.client.model.Updates.combine;
import static com.mongodb.client.model.Updates.inc;
import static com.mongodb.client.model.Updates.set;
import static com.mongodb.client.model.Updates.unset;

/**
 * Accès direct à la collection {@code jobs}. Pas d'abstraction — chaque méthode
 * publique correspond à UNE opération MongoDB qu'on peut montrer telle quelle
 * dans une slide.
 *
 * <p>Le mapping {@link Job} ↔ {@link Document} est fait à la main (pas de Spring
 * Data, pas de codec custom) pour que le talk montre exactement ce qui part en
 * réseau.
 */
public class JobRepository {

    public static final String COLLECTION = "jobs";

    private final MongoCollection<Document> collection;

    public JobRepository(MongoDatabase database) {
        this.collection = database.getCollection(COLLECTION);
    }

    public MongoCollection<Document> collection() {
        return collection;
    }

    // ─── Indexes ────────────────────────────────────────────────────────────

    /**
     * À appeler une fois au démarrage. Tous les index utilisés pour les démos
     * sont créés ici et nulle part ailleurs, pour que la slide « index » soit
     * lisible d'un seul coup d'œil.
     */
    public void ensureIndexes() {
        // 1. Polling principal : { status, priority DESC, runAt ASC }.
        //    L'ordre des clés DOIT matcher la sort clause du findOneAndUpdate
        //    (sinon Mongo fait un tri en mémoire sur la totalité des PENDING).
        //    Le filtre sur runAt <= now passe en index range au dernier niveau.
        collection.createIndex(
            Indexes.compoundIndex(
                Indexes.ascending("status"),
                Indexes.descending("priority"),
                Indexes.ascending("runAt")
            ),
            new IndexOptions().name("idx_polling")
        );

        // 2. Récupération des zombies : LOCKED + lockedAt vieux.
        collection.createIndex(
            Indexes.compoundIndex(
                Indexes.ascending("status"),
                Indexes.ascending("lockedAt")
            ),
            new IndexOptions().name("idx_zombies")
        );

        // 3. Idempotence : unique partiel sur PENDING uniquement.
        //    Une fois le job DONE/FAILED, on peut réinsérer une nouvelle demande pour le même produit.
        collection.createIndex(
            Indexes.ascending("type", "payload.productId"),
            new IndexOptions()
                .name("idx_idempotency")
                .unique(true)
                .partialFilterExpression(new Document("status", "PENDING"))
        );

        // 4. TTL — archivage automatique 7 jours après completedAt.
        collection.createIndex(
            Indexes.ascending("completedAt"),
            new IndexOptions()
                .name("idx_ttl")
                .expireAfter(7L, java.util.concurrent.TimeUnit.DAYS)
        );

        // 5. Audit métier : tous les jobs liés à un produit, du plus récent au plus ancien.
        collection.createIndex(
            Indexes.compoundIndex(
                Indexes.ascending("payload.productId"),
                Indexes.descending("createdAt")
            ),
            new IndexOptions().name("idx_audit_product")
        );

        // 6. Polling bucketed — utilisé uniquement par les benchs de comparaison
        //    de modes (Bench 9). Index sparse parce que la majorité des jobs
        //    n'ont PAS de champ bucket (seuls les jobs préchargés en mode
        //    bucketed l'ont). Sans sparse, l'index garde les nulls et grossit
        //    pour rien sur les autres benchs.
        collection.createIndex(
            Indexes.compoundIndex(
                Indexes.ascending("status"),
                Indexes.ascending("bucket"),
                Indexes.descending("priority"),
                Indexes.ascending("runAt")
            ),
            new IndexOptions().name("idx_bucketed").sparse(true)
        );

        // 7. Claim réservé — pour le mode RESERVED du Bench 9 (et plus
        //    largement, toute query du type "mes jobs LOCKED"). Sans cet
        //    index, claimReservedNext scanne tous les LOCKED pour trouver
        //    son workerId — sous 200 workers concurrents, ça écroule la perf.
        //    Partial filter sur status=LOCKED → l'index ne contient que les
        //    docs en cours de traitement (typiquement N×W docs où N=batchSize,
        //    W=nb workers), pas la collection entière.
        collection.createIndex(
            Indexes.compoundIndex(
                Indexes.ascending("status"),
                Indexes.ascending("workerId")
            ),
            new IndexOptions().name("idx_reserved")
                .partialFilterExpression(new Document("status", "LOCKED"))
        );

        // 8. Comptage métier par (type, status) — couvre countByStatus().
        //    Sans cet index, l'optimizer retombe sur idx_zombies (préfixe
        //    status:1) puis FETCH chaque doc pour filtrer 'type' → scan
        //    O(N_status) docs au lieu d'O(N_status_AND_type).
        //    Ordre {status, type} : status passe en premier car c'est la
        //    clé de partitionnement métier (4-5 valeurs) ; type est le
        //    discriminant par file logique (price_recompute, …).
        //    N'introduit aucune collision avec idx_polling / idx_zombies /
        //    idx_reserved (clés suivantes différentes) : l'optimizer n'a
        //    aucune raison de le préférer pour lockNext / reapZombies /
        //    claimReservedNext qui ont besoin de priority/runAt/lockedAt/
        //    workerId — clés absentes ici.
        collection.createIndex(
            Indexes.compoundIndex(
                Indexes.ascending("status"),
                Indexes.ascending("type")
            ),
            new IndexOptions().name("idx_status_type")
        );
    }

    // ─── Inserts ────────────────────────────────────────────────────────────

    public ObjectId insert(Job job) {
        Document doc = toDocument(job);
        collection.insertOne(doc);
        return doc.getObjectId("_id");
    }

    /** Insertion dans une session — utilisée par le {@code JobProducer} en transaction. */
    public ObjectId insert(ClientSession session, Job job) {
        Document doc = toDocument(job);
        collection.insertOne(session, doc);
        return doc.getObjectId("_id");
    }

    // ─── Polling atomique (le cœur du POC) ─────────────────────────────────

    /**
     * Lock atomique d'un job prêt à être traité : un seul {@code findOneAndUpdate}
     * qui change le statut et renvoie le document. Deux workers ne peuvent JAMAIS
     * obtenir le même document — c'est le point central du talk.
     *
     * @param workerId identifiant unique du worker appelant (UUID, hostname+pid…)
     * @param now      horloge injectée (facilite les tests)
     */
    public Optional<Job> lockNext(String workerId, Instant now) {
        Bson filter = and(
            eq("status", JobStatus.PENDING.name()),
            lte("runAt", Date.from(now))
        );
        Bson update = combine(
            set("status", JobStatus.LOCKED.name()),
            set("lockedAt", Date.from(now)),
            set("workerId", workerId)
        );
        FindOneAndUpdateOptions options = new FindOneAndUpdateOptions()
            .sort(Sorts.orderBy(Sorts.descending("priority"), Sorts.ascending("runAt")))
            .returnDocument(ReturnDocument.AFTER);
        Document doc = collection.findOneAndUpdate(filter, update, options);
        return Optional.ofNullable(doc).map(JobRepository::fromDocument);
    }

    /**
     * Variante <b>sans sort</b> du polling — utilisée par le Bench 7 pour
     * mesurer le « coût de l'ordre ». Mongo prend le premier doc match sans
     * garantie d'ordre (en pratique, ordre du plan d'index). La priorité et
     * la fenêtre runAt restent respectées par le filtre, mais l'oldest n'est
     * plus garanti d'être pris en premier.
     */
    public Optional<Job> lockNextUnsorted(String workerId, Instant now) {
        Bson filter = and(
            eq("status", JobStatus.PENDING.name()),
            lte("runAt", Date.from(now))
        );
        Bson update = combine(
            set("status", JobStatus.LOCKED.name()),
            set("lockedAt", Date.from(now)),
            set("workerId", workerId)
        );
        FindOneAndUpdateOptions options = new FindOneAndUpdateOptions()
            .returnDocument(ReturnDocument.AFTER);
        Document doc = collection.findOneAndUpdate(filter, update, options);
        return Optional.ofNullable(doc).map(JobRepository::fromDocument);
    }

    // ─── Polling alternatif (benchs de comparaison — Bench 9) ─────────────

    /**
     * Mode <b>BATCH</b> : lock {@code batchSize} jobs en un seul aller-retour atomique.
     *
     * <p>3 RTT au total :
     * <ol>
     *   <li>{@code find().sort().limit(N).projection(_id)} → liste de candidats,</li>
     *   <li>{@code updateMany({_id ∈ ids, status: PENDING})} → lock atomique race-safe
     *       (le filtre {@code status:PENDING} ignore les _ids qu'un autre worker aurait
     *       déjà lockés entre les deux appels),</li>
     *   <li>{@code find({_id ∈ ids, workerId: me, status: LOCKED})} → re-fetch des docs réellement lockés.</li>
     * </ol>
     *
     * <p>Le coût Mongo par job est donc <b>3/N RTT</b> au lieu de 1 RTT en mode unitaire :
     * amortit le RTT cross-AZ dès que N ≥ 4.
     *
     * <p>Trade-off : si le worker meurt entre étapes, jusqu'à N jobs deviennent zombies
     * (au lieu de 1 en mode unitaire) — le reaper les ressuscite après visibility timeout.
     */
    public List<Job> lockNextBatch(String workerId, Instant now, int batchSize) {
        Bson filter = and(
            eq("status", JobStatus.PENDING.name()),
            lte("runAt", Date.from(now))
        );
        List<ObjectId> ids = new ArrayList<>(batchSize);
        collection.find(filter)
            .sort(Sorts.orderBy(Sorts.descending("priority"), Sorts.ascending("runAt")))
            .limit(batchSize)
            .projection(new Document("_id", 1))
            .forEach(doc -> ids.add(doc.getObjectId("_id")));
        if (ids.isEmpty()) return List.of();

        UpdateResult res = collection.updateMany(
            and(in("_id", ids), eq("status", JobStatus.PENDING.name())),
            combine(
                set("status", JobStatus.LOCKED.name()),
                set("lockedAt", Date.from(now)),
                set("workerId", workerId)
            )
        );
        if (res.getModifiedCount() == 0) return List.of();

        List<Job> locked = new ArrayList<>(ids.size());
        collection.find(and(
                in("_id", ids),
                eq("workerId", workerId),
                eq("status", JobStatus.LOCKED.name())))
            .forEach(doc -> locked.add(fromDocument(doc)));
        return locked;
    }

    /**
     * Mode <b>QUEUE INTERNE — phase lock</b> : lock en groupé jusqu'à
     * {@code batchSize} jobs en les estampillant avec un {@code batchId} unique.
     *
     * <p>2 RTT internes :
     * <ol>
     *   <li>{@code find().sort().limit(N)} → liste d'IDs candidats (lecture),</li>
     *   <li>{@code updateMany({_id ∈ ids, status: PENDING}, {status: LOCKED,
     *       workerId: batchId})} → lock atomique race-safe — les IDs déjà lockés
     *       par un autre fetcher entre les deux appels sont ignorés.</li>
     * </ol>
     *
     * <p>Le {@code batchId} (UUID) sert ensuite de clé de re-fetch dans
     * {@link #findLockedByBatchId(String)} : l'appelant récupère exactement et
     * seulement les jobs qu'il a lockés, sans filtrer par {@code _id}.
     *
     * @param batchId identifiant unique du lot — typiquement {@code UUID.randomUUID()}.
     * @return nombre de jobs réellement lockés (≤ {@code batchSize}).
     */
    public int lockBatchWithId(String batchId, Instant now, int batchSize) {
        Bson filter = and(
            eq("status", JobStatus.PENDING.name()),
            lte("runAt", Date.from(now))
        );
        List<ObjectId> ids = new ArrayList<>(batchSize);
        collection.find(filter)
            .sort(Sorts.orderBy(Sorts.descending("priority"), Sorts.ascending("runAt")))
            .limit(batchSize)
            .projection(new Document("_id", 1))
            .forEach(doc -> ids.add(doc.getObjectId("_id")));
        if (ids.isEmpty()) return 0;

        UpdateResult res = collection.updateMany(
            and(in("_id", ids), eq("status", JobStatus.PENDING.name())),
            combine(
                set("status", JobStatus.LOCKED.name()),
                set("lockedAt", Date.from(now)),
                set("workerId", batchId)
            )
        );
        return (int) res.getModifiedCount();
    }

    /**
     * Mode QUEUE INTERNE — phase re-fetch : récupère les jobs lockés par
     * {@link #lockBatchWithId} en filtrant sur {@code workerId = batchId}.
     *
     * <p>L'index {@code idx_reserved} ({@code status, workerId} partiel sur LOCKED)
     * couvre cette requête en O(1) sur le lot — pas de scan de la collection.
     */
    public List<Job> findLockedByBatchId(String batchId) {
        List<Job> jobs = new ArrayList<>();
        collection.find(and(
                eq("status", JobStatus.LOCKED.name()),
                eq("workerId", batchId)))
            .forEach(doc -> jobs.add(fromDocument(doc)));
        return jobs;
    }

    /**
     * Mode <b>PRÉ-RÉSERVATION</b> — phase 1 : marque jusqu'à {@code batchSize} jobs
     * comme appartenant à ce {@code workerId} en un seul updateMany.
     *
     * <p>Le worker reviendra les chercher individuellement via
     * {@link #claimReservedNext(String)} — étape qui ne fait <b>aucune</b> contention
     * write puisqu'elle filtre par {@code workerId} (chaque worker travaille sur son
     * propre stock réservé).
     *
     * <p>Conceptuellement c'est la même opération Mongo que {@link #lockNextBatch} ;
     * la différence est <b>comportementale côté worker</b> : le worker batch processe N en
     * rafale, le worker réservation égraine N un par un. À mesurer pour voir si
     * l'amortissement du RTT batch suffit ou s'il faut découpler réservation et claim.
     *
     * @return nombre réel de jobs réservés (≤ batchSize)
     */
    public int reserveBatch(String workerId, Instant now, int batchSize) {
        Bson filter = and(
            eq("status", JobStatus.PENDING.name()),
            lte("runAt", Date.from(now))
        );
        List<ObjectId> ids = new ArrayList<>(batchSize);
        collection.find(filter)
            .sort(Sorts.orderBy(Sorts.descending("priority"), Sorts.ascending("runAt")))
            .limit(batchSize)
            .projection(new Document("_id", 1))
            .forEach(doc -> ids.add(doc.getObjectId("_id")));
        if (ids.isEmpty()) return 0;

        UpdateResult res = collection.updateMany(
            and(in("_id", ids), eq("status", JobStatus.PENDING.name())),
            combine(
                set("status", JobStatus.LOCKED.name()),
                set("lockedAt", Date.from(now)),
                set("workerId", workerId)
            )
        );
        return (int) res.getModifiedCount();
    }

    /**
     * Mode PRÉ-RÉSERVATION — phase 2 : claim sans contention d'un des jobs
     * déjà réservés par {@code workerId}. Pas de findOneAndUpdate ici, juste un find :
     * le job a déjà le statut LOCKED + workerId, on n'a rien à modifier en base.
     */
    public Optional<Job> claimReservedNext(String workerId) {
        Document doc = collection.find(and(
                eq("status", JobStatus.LOCKED.name()),
                eq("workerId", workerId)))
            .limit(1)
            .first();
        return Optional.ofNullable(doc).map(JobRepository::fromDocument);
    }

    /**
     * Mode <b>BUCKETED</b> : polling restreint à un bucket aléatoire, pour spread la
     * contention WiredTiger du top-doc unique vers K top-docs (un par bucket).
     *
     * <p>Pré-requis : les jobs doivent avoir été préchargés avec un champ {@code bucket}
     * (cf {@code BenchSupport.preloadWithBuckets}). Le worker choisit son bucket
     * aléatoirement à chaque poll → distribution uniforme statistiquement.
     *
     * <p>Sur K = 16, on devrait observer ÷16 sur les writeConflicts à concurrence
     * fixe (sauf si certains buckets se remplissent moins que d'autres).
     */
    public Optional<Job> lockNextBucketed(String workerId, Instant now, int bucket) {
        Bson filter = and(
            eq("status", JobStatus.PENDING.name()),
            eq("bucket", bucket),
            lte("runAt", Date.from(now))
        );
        Bson update = combine(
            set("status", JobStatus.LOCKED.name()),
            set("lockedAt", Date.from(now)),
            set("workerId", workerId)
        );
        FindOneAndUpdateOptions options = new FindOneAndUpdateOptions()
            .sort(Sorts.orderBy(Sorts.descending("priority"), Sorts.ascending("runAt")))
            .returnDocument(ReturnDocument.AFTER);
        Document doc = collection.findOneAndUpdate(filter, update, options);
        return Optional.ofNullable(doc).map(JobRepository::fromDocument);
    }

    // ─── Transitions de fin ────────────────────────────────────────────────

    public void markDone(ObjectId id, Instant completedAt) {
        collection.updateOne(
            eq("_id", id),
            combine(
                set("status", JobStatus.DONE.name()),
                set("completedAt", Date.from(completedAt)),
                unset("lockedAt"),
                unset("workerId"),
                unset("lastError"),
                unset("errorStack")
            )
        );
    }

    /**
     * Mark N jobs DONE en un seul updateMany. Complète le cycle batch en 1 RTT
     * côté completion — sans ça, le gain de {@link #lockNextBatch} serait annulé
     * par N markDone individuels.
     */
    public void markDoneBatch(List<ObjectId> ids, Instant completedAt) {
        if (ids == null || ids.isEmpty()) return;
        collection.updateMany(
            in("_id", ids),
            combine(
                set("status", JobStatus.DONE.name()),
                set("completedAt", Date.from(completedAt)),
                unset("lockedAt"),
                unset("workerId"),
                unset("lastError"),
                unset("errorStack")
            )
        );
    }

    /** Échec récupérable : on relâche le lock, on incrémente {@code attempts}, on replanifie. */
    public void markForRetry(ObjectId id, Instant nextRunAt, String lastError) {
        collection.updateOne(
            eq("_id", id),
            combine(
                set("status", JobStatus.PENDING.name()),
                set("runAt", Date.from(nextRunAt)),
                set("lastError", lastError),
                inc("attempts", 1),
                unset("lockedAt"),
                unset("workerId")
            )
        );
    }

    /** Échec définitif après MAX_RETRIES : on stocke la stacktrace pour le rejeu. */
    public void markFailed(ObjectId id, Instant completedAt, String lastError, String errorStack) {
        collection.updateOne(
            eq("_id", id),
            combine(
                set("status", JobStatus.FAILED.name()),
                set("completedAt", Date.from(completedAt)),
                set("lastError", lastError),
                set("errorStack", errorStack),
                inc("attempts", 1),
                unset("lockedAt"),
                unset("workerId")
            )
        );
    }

    // ─── Reaper ────────────────────────────────────────────────────────────

    /**
     * Une seule requête : remet en PENDING tous les jobs LOCKED dont le lock a
     * expiré. Volontairement isolé du chemin chaud : c'est un cron à part.
     *
     * @return nombre de jobs ressuscités
     */
    public long reapZombies(Duration visibilityTimeout, Instant now) {
        Instant threshold = now.minus(visibilityTimeout);
        UpdateResult result = collection.updateMany(
            and(
                eq("status", JobStatus.LOCKED.name()),
                lt("lockedAt", Date.from(threshold))
            ),
            combine(
                set("status", JobStatus.PENDING.name()),
                unset("lockedAt"),
                unset("workerId")
            )
        );
        return result.getModifiedCount();
    }

    // ─── Lectures utilitaires ──────────────────────────────────────────────

    public long countByStatus(String type, JobStatus status) {
        return collection.countDocuments(and(eq("type", type), eq("status", status.name())));
    }

    public Optional<Job> findById(ObjectId id) {
        Document doc = collection.find(eq("_id", id)).first();
        return Optional.ofNullable(doc).map(JobRepository::fromDocument);
    }

    // ─── Mapping Job ↔ Document ────────────────────────────────────────────

    public static Document toDocument(Job job) {
        Document doc = new Document()
            .append("type", job.type())
            .append("status", job.status().name())
            .append("payload", job.payload())
            .append("priority", job.priority())
            .append("runAt", job.runAt() != null ? Date.from(job.runAt()) : null)
            .append("createdAt", job.createdAt() != null ? Date.from(job.createdAt()) : null)
            .append("attempts", job.attempts());
        if (job.id() != null) doc.append("_id", job.id());
        if (job.lockedAt() != null) doc.append("lockedAt", Date.from(job.lockedAt()));
        if (job.workerId() != null) doc.append("workerId", job.workerId());
        if (job.completedAt() != null) doc.append("completedAt", Date.from(job.completedAt()));
        if (job.lastError() != null) doc.append("lastError", job.lastError());
        if (job.errorStack() != null) doc.append("errorStack", job.errorStack());
        return doc;
    }

    @SuppressWarnings("unchecked")
    public static Job fromDocument(Document doc) {
        return new Job(
            doc.getObjectId("_id"),
            doc.getString("type"),
            JobStatus.valueOf(doc.getString("status")),
            (Map<String, Object>) doc.get("payload"),
            doc.getInteger("priority", 0),
            toInstant(doc.get("runAt")),
            toInstant(doc.get("createdAt")),
            toInstant(doc.get("lockedAt")),
            doc.getString("workerId"),
            doc.getInteger("attempts", 0),
            toInstant(doc.get("completedAt")),
            doc.getString("lastError"),
            doc.getString("errorStack")
        );
    }

    private static Instant toInstant(Object value) {
        if (value == null) return null;
        if (value instanceof Date d) return d.toInstant();
        if (value instanceof Instant i) return i;
        throw new IllegalArgumentException("Unexpected date type: " + value.getClass());
    }
}
