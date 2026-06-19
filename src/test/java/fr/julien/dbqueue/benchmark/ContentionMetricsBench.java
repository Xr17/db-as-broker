package fr.julien.dbqueue.benchmark;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoDatabase;
import fr.julien.dbqueue.core.JobRepository;
import org.bson.Document;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Bench 6 — Contention réelle sur Mongo.
 *
 * <p>On isole l'overhead Mongo en supprimant le sleep simulé : chaque worker fait
 * {@code lockNext → markDone} en boucle pendant {@value #DURATION_SECONDS}s.
 *
 * <p>On capture deux signaux complémentaires :
 * <ul>
 *   <li><b>côté application</b> : combien de fois {@code findOneAndUpdate}
 *       retourne {@code Optional.empty()} alors que la queue n'est pas vide —
 *       c'est notre proxy pour les races perdues ;</li>
 *   <li><b>côté Mongo</b> :
 *       {@code db.serverStatus().metrics.operation.writeConflicts} avant et après,
 *       qui mesure les retries internes WiredTiger lorsqu'un document est
 *       muté en pleine opération.</li>
 * </ul>
 * Le ratio writeConflicts / ops réussies donne le facteur d'amplification de
 * contention côté moteur de stockage.
 *
 * <p>Méthodo robuste : warm-up jeté + N runs / palier, médiane.
 */
public final class ContentionMetricsBench {

    private static final int JOBS_PER_RUN = 50_000;
    private static final int[] WORKER_COUNTS = {1, 10, 25, 50, 100, 200};
    private static final int DURATION_SECONDS = 5;

    public static BenchResult run(MongoClient client, MongoDatabase db) throws Exception {
        JobRepository repo = new JobRepository(db);
        int repeats = BenchSupport.repeats();

        double[] throughputs = new double[WORKER_COUNTS.length];
        double[] confPerOp = new double[WORKER_COUNTS.length];
        long[] emptiesMed = new long[WORKER_COUNTS.length];
        long[] confDeltaMed = new long[WORKER_COUNTS.length];
        List<Map<String, Object>> series = new ArrayList<>(WORKER_COUNTS.length);

        StringBuilder md = new StringBuilder();
        md.append(JOBS_PER_RUN).append(" jobs préchargés par palier, sleep nul entre `lockNext` et `markDone`. ")
          .append("Durée = ").append(DURATION_SECONDS).append("s par palier. ")
          .append("Warm-up ").append(BenchSupport.warmupSeconds()).append("s puis ")
          .append(repeats).append(" runs, **médiane**.\n\n");
        md.append("| Workers | Throughput (msg/s) | Empty returns (app) | WT writeConflicts Δ | Conflicts/op |\n");
        md.append("|--------:|-------------------:|--------------------:|--------------------:|-------------:|\n");

        for (int i = 0; i < WORKER_COUNTS.length; i++) {
            int workers = WORKER_COUNTS[i];
            BenchSupport.logStep("Bench6", i, WORKER_COUNTS.length, workers);

            // Warm-up.
            BenchSupport.resetCollection(db, repo);
            BenchSupport.preload(repo, JOBS_PER_RUN);
            BenchSupport.logRun(0, 1, "warm-up");
            runOne(db, repo, workers, BenchSupport.warmupSeconds());

            // N runs.
            double[] tps = new double[repeats];
            double[] cpo = new double[repeats];
            long[] empties = new long[repeats];
            long[] confDelta = new long[repeats];
            for (int r = 0; r < repeats; r++) {
                BenchSupport.resetCollection(db, repo);
                BenchSupport.preload(repo, JOBS_PER_RUN);
                BenchSupport.logRun(r, repeats, "run");
                Result res = runOne(db, repo, workers, DURATION_SECONDS);
                tps[r] = res.throughput;
                cpo[r] = res.confPerOp();
                empties[r] = res.empties;
                confDelta[r] = res.writeConflictsDelta;
            }

            throughputs[i] = BenchSupport.median(tps);
            confPerOp[i] = BenchSupport.median(cpo);
            emptiesMed[i] = BenchSupport.medianLong(empties);
            confDeltaMed[i] = BenchSupport.medianLong(confDelta);

            md.append(String.format("| %d | %.0f | %,d | %,d | %.2f |%n",
                workers, throughputs[i], emptiesMed[i], confDeltaMed[i], confPerOp[i]));

            Map<String, Object> point = new LinkedHashMap<>();
            point.put("workers", workers);
            point.put("throughput_msg_s", throughputs[i]);
            point.put("empty_returns", emptiesMed[i]);
            point.put("wt_conflicts_delta", confDeltaMed[i]);
            point.put("conflicts_per_op", confPerOp[i]);
            series.add(point);

            if (i < WORKER_COUNTS.length - 1) {
                BenchSupport.pauseBetweenSteps("avant palier suivant");
            }
        }
        md.append("\n");
        md.append("**Lecture :**\n");
        md.append("- _Empty returns_ : pour 1 lock réussi, combien de `findOneAndUpdate` ont vu la queue temporairement « vide » (race perdue côté app). ");
        md.append("Reste à 0 tant qu'il y a vraiment des PENDING et 1 seul worker.\n");
        md.append("- _Conflicts/op_ : retries WiredTiger par lock réussi. Mesure directe du serrage de la queue write-intent sur le top-doc.\n\n");
        md.append(MermaidChart.singleLine(
            "Bench 6 — Throughput (msg/s), sleep nul",
            "Workers", WORKER_COUNTS, "msg/s",
            max(throughputs) * 1.1, throughputs));
        md.append("\n");
        md.append(MermaidChart.singleLine(
            "Bench 6 — Retries WiredTiger par op réussie",
            "Workers", WORKER_COUNTS, "conflicts/op",
            max(confPerOp) * 1.1, confPerOp));

        Map<String, Object> params = new LinkedHashMap<>();
        params.put("jobs_per_run", JOBS_PER_RUN);
        params.put("duration_sec", DURATION_SECONDS);
        params.put("sleep", "none");
        params.put("warmup_sec", BenchSupport.warmupSeconds());
        params.put("repeats", repeats);
        return BenchResult.of(md.toString(),
            "name", "Contention metrics (writeConflicts WT + empty races)",
            "params", params,
            "series", series);
    }

    private static double max(double[] arr) {
        double m = 0;
        for (double v : arr) if (v > m) m = v;
        return m;
    }

    private static Result runOne(MongoDatabase db, JobRepository repo, int workerCount,
                                  int durationSeconds) throws Exception {
        long writeConflictsBefore = readWriteConflicts(db);

        AtomicInteger processed = new AtomicInteger();
        AtomicInteger empties = new AtomicInteger();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(durationSeconds);

        ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor();
        long start = System.nanoTime();

        for (int i = 0; i < workerCount; i++) {
            String workerId = "cm-" + i;
            pool.submit(() -> {
                int emptyStreak = 0;
                while (System.nanoTime() < deadline) {
                    var locked = repo.lockNext(workerId, Instant.now());
                    if (locked.isEmpty()) {
                        empties.incrementAndGet();
                        if (++emptyStreak >= 200) return;
                        continue;
                    }
                    emptyStreak = 0;
                    repo.markDone(locked.get().id(), Instant.now());
                    processed.incrementAndGet();
                }
            });
        }

        pool.shutdown();
        pool.awaitTermination(durationSeconds + 10L, TimeUnit.SECONDS);
        long elapsedNs = System.nanoTime() - start;

        long writeConflictsAfter = readWriteConflicts(db);
        long delta = writeConflictsAfter - writeConflictsBefore;
        double throughput = processed.get() / (elapsedNs / 1e9);
        return new Result(throughput, empties.get(), delta, processed.get());
    }

    private static long readWriteConflicts(MongoDatabase db) {
        Document status = db.runCommand(new Document("serverStatus", 1));
        Document metrics = status.get("metrics", Document.class);
        if (metrics == null) return 0;
        Document operation = metrics.get("operation", Document.class);
        if (operation == null) return 0;
        Number n = (Number) operation.get("writeConflicts");
        return n == null ? 0 : n.longValue();
    }

    private record Result(double throughput, int empties, long writeConflictsDelta, int processed) {
        double confPerOp() {
            return processed == 0 ? 0 : (double) writeConflictsDelta / processed;
        }
    }
}
