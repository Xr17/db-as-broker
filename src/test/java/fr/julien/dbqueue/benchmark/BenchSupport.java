package fr.julien.dbqueue.benchmark;

import com.mongodb.client.MongoDatabase;
import fr.julien.dbqueue.core.Job;
import fr.julien.dbqueue.core.JobRepository;
import org.bson.Document;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Utilitaires partagés par les benchs « robustes » (warm-up + N répétitions + médiane).
 *
 * <p>Pourquoi cette classe : sur Atlas (M10/M30), un palier unique est dominé par
 * le bruit (cache JIT froid, plan d'exécution non choisi, étape de provisionning
 * du primaire, etc.). On veut donc :
 * <ol>
 *   <li>un <b>warm-up</b> jeté avant chaque palier pour stabiliser JIT + caches Mongo,</li>
 *   <li><b>N exécutions identiques</b> (default 3) dont on prend la <b>médiane</b> par métrique,</li>
 *   <li>une <b>pause inter-paliers</b> + <b>reset complet</b> de la collection
 *       pour éviter la pollution séquentielle (V-shape de Bench 2 sur Atlas M10).</li>
 * </ol>
 *
 * <p>Les paramètres sont configurables via system properties — utile pour relancer
 * vite en mode quick & dirty pendant le dev :
 * <pre>{@code
 *   -Dbench.repeats=3
 *   -Dbench.warmupSeconds=5
 *   -Dbench.pauseSeconds=10
 * }</pre>
 */
public final class BenchSupport {

    private BenchSupport() {}

    public static int repeats() {
        return Integer.parseInt(System.getProperty("bench.repeats", "3"));
    }

    public static int warmupSeconds() {
        return Integer.parseInt(System.getProperty("bench.warmupSeconds", "5"));
    }

    public static int pauseSeconds() {
        return Integer.parseInt(System.getProperty("bench.pauseSeconds", "10"));
    }

    /** Drop + recrée les indexes — vraie réinitialisation de l'état de la collection. */
    public static void resetCollection(MongoDatabase db, JobRepository repo) {
        db.getCollection(JobRepository.COLLECTION).drop();
        repo.ensureIndexes();
    }

    /** Sleep configurable. Utile entre paliers pour laisser le cluster se calmer. */
    public static void pauseBetweenSteps(String reason) {
        int s = pauseSeconds();
        if (s <= 0) return;
        System.out.printf("    [pause %ds : %s]%n", s, reason);
        try { Thread.sleep(s * 1000L); }
        catch (InterruptedException e) { Thread.currentThread().interrupt(); }
    }

    /**
     * Précharge {@code count} jobs PENDING. Centralisé pour que les 4 benchs warmés
     * partagent exactement le même format de payload.
     */
    public static void preload(JobRepository repo, int count) {
        List<Document> batch = new ArrayList<>(2000);
        for (int i = 0; i < count; i++) {
            batch.add(JobRepository.toDocument(Job.newPending(
                "price_recompute",
                Map.of("productId", "P-" + UUID.randomUUID()),
                0,
                Instant.now())));
            if (batch.size() == 2000) {
                repo.collection().insertMany(batch);
                batch.clear();
            }
        }
        if (!batch.isEmpty()) repo.collection().insertMany(batch);
    }

    /**
     * Variante de {@link #preload(JobRepository, int)} qui assigne un bucket
     * aléatoire (0..K-1) à chaque document. Utilisé par le mode BUCKETED du
     * Bench 9 — exploite {@code idx_bucketed}.
     *
     * <p>La distribution est uniforme statistiquement ; on accepte une certaine
     * inégalité bucket-à-bucket (~√K en écart-type) qui reproduit ce qu'on aurait
     * en production.
     */
    public static void preloadWithBuckets(JobRepository repo, int count, int bucketsCount) {
        List<Document> batch = new ArrayList<>(2000);
        for (int i = 0; i < count; i++) {
            Document doc = JobRepository.toDocument(Job.newPending(
                "price_recompute",
                Map.of("productId", "P-" + UUID.randomUUID()),
                0,
                Instant.now()));
            doc.append("bucket", ThreadLocalRandom.current().nextInt(bucketsCount));
            batch.add(doc);
            if (batch.size() == 2000) {
                repo.collection().insertMany(batch);
                batch.clear();
            }
        }
        if (!batch.isEmpty()) repo.collection().insertMany(batch);
    }

    /** Médiane d'un tableau de doubles. {@code 0} si vide. */
    public static double median(double[] values) {
        if (values == null || values.length == 0) return 0;
        double[] sorted = values.clone();
        Arrays.sort(sorted);
        int n = sorted.length;
        return n % 2 == 1
            ? sorted[n / 2]
            : (sorted[n / 2 - 1] + sorted[n / 2]) / 2.0;
    }

    /** Médiane d'un tableau de long. {@code 0} si vide. */
    public static long medianLong(long[] values) {
        if (values == null || values.length == 0) return 0;
        long[] sorted = values.clone();
        Arrays.sort(sorted);
        int n = sorted.length;
        return n % 2 == 1
            ? sorted[n / 2]
            : (sorted[n / 2 - 1] + sorted[n / 2]) / 2;
    }

    /** Log de progression : palier i/N, optionnel run j/M. */
    public static void logStep(String benchName, int stepIdx, int stepCount, int workers) {
        System.out.printf("  [%s] palier %d/%d : %d workers%n",
            benchName, stepIdx + 1, stepCount, workers);
    }

    public static void logRun(int runIdx, int repeats, String role) {
        System.out.printf("    [%s %d/%d]%n", role, runIdx + 1, repeats);
    }
}
