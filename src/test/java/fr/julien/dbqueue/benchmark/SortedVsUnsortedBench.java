package fr.julien.dbqueue.benchmark;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoDatabase;
import fr.julien.dbqueue.core.Job;
import fr.julien.dbqueue.core.JobRepository;
import org.bson.Document;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Bench 7 — Coût du tri sur la contention.
 *
 * <p>Compare deux modes de polling, à charge égale :
 * <ul>
 *   <li><b>SORTED</b> : {@code findOneAndUpdate} avec
 *       {@code sort: priority DESC, runAt ASC} — c'est le comportement
 *       officiel du POC.</li>
 *   <li><b>UNSORTED</b> : même filtre, sans {@code sort} — Mongo prend
 *       le premier doc selon le plan d'index, sans garantie d'ordre métier.</li>
 * </ul>
 * Pour chaque palier de workers, on mesure throughput + écart WT
 * {@code writeConflicts} et on calcule le ratio. Sleep nul entre lock et done.
 *
 * <p>Méthodo robuste : warm-up jeté + N runs / palier × mode, médiane.
 * C'est <i>le</i> bench le plus sensible à reproduire — c'est le « money slide »
 * du talk, il doit être ferme.
 */
public final class SortedVsUnsortedBench {

    private static final int JOBS_PER_RUN = 50_000;
    private static final int[] WORKER_COUNTS = {1, 10, 25, 50, 100, 200};
    private static final int DURATION_SECONDS = 5;

    public static BenchResult run(MongoClient client, MongoDatabase db) throws Exception {
        JobRepository repo = new JobRepository(db);
        int repeats = BenchSupport.repeats();

        double[] tpSorted = new double[WORKER_COUNTS.length];
        double[] tpUnsorted = new double[WORKER_COUNTS.length];
        double[] confSorted = new double[WORKER_COUNTS.length];
        double[] confUnsorted = new double[WORKER_COUNTS.length];
        List<Map<String, Object>> series = new ArrayList<>(WORKER_COUNTS.length);

        for (int i = 0; i < WORKER_COUNTS.length; i++) {
            int workers = WORKER_COUNTS[i];
            BenchSupport.logStep("Bench7", i, WORKER_COUNTS.length, workers);

            // ─── Warm-up SORTED ───
            BenchSupport.resetCollection(db, repo);
            BenchSupport.preload(repo, JOBS_PER_RUN);
            BenchSupport.logRun(0, 1, "warm-up SORTED");
            runOne(db, repo, workers, LockMode.SORTED, BenchSupport.warmupSeconds());

            // ─── N runs SORTED ───
            double[] tpsS = new double[repeats];
            double[] cpoS = new double[repeats];
            for (int r = 0; r < repeats; r++) {
                BenchSupport.resetCollection(db, repo);
                BenchSupport.preload(repo, JOBS_PER_RUN);
                BenchSupport.logRun(r, repeats, "run SORTED");
                Result res = runOne(db, repo, workers, LockMode.SORTED, DURATION_SECONDS);
                tpsS[r] = res.throughput;
                cpoS[r] = res.confPerOp();
            }
            tpSorted[i] = BenchSupport.median(tpsS);
            confSorted[i] = BenchSupport.median(cpoS);

            // Petite pause entre modes pour éviter qu'un mode pollue l'autre.
            BenchSupport.pauseBetweenSteps("avant mode UNSORTED");

            // ─── Warm-up UNSORTED ───
            BenchSupport.resetCollection(db, repo);
            BenchSupport.preload(repo, JOBS_PER_RUN);
            BenchSupport.logRun(0, 1, "warm-up UNSORTED");
            runOne(db, repo, workers, LockMode.UNSORTED, BenchSupport.warmupSeconds());

            // ─── N runs UNSORTED ───
            double[] tpsU = new double[repeats];
            double[] cpoU = new double[repeats];
            for (int r = 0; r < repeats; r++) {
                BenchSupport.resetCollection(db, repo);
                BenchSupport.preload(repo, JOBS_PER_RUN);
                BenchSupport.logRun(r, repeats, "run UNSORTED");
                Result res = runOne(db, repo, workers, LockMode.UNSORTED, DURATION_SECONDS);
                tpsU[r] = res.throughput;
                cpoU[r] = res.confPerOp();
            }
            tpUnsorted[i] = BenchSupport.median(tpsU);
            confUnsorted[i] = BenchSupport.median(cpoU);

            if (i < WORKER_COUNTS.length - 1) {
                BenchSupport.pauseBetweenSteps("avant palier suivant");
            }
        }

        StringBuilder md = new StringBuilder();
        md.append(JOBS_PER_RUN).append(" jobs préchargés par mode et par palier. ")
          .append("Durée = ").append(DURATION_SECONDS).append("s, sleep nul. ")
          .append("Warm-up ").append(BenchSupport.warmupSeconds()).append("s puis ")
          .append(repeats).append(" runs / palier × mode, **médiane**.\n\n");

        md.append("| Workers | Throughput sorted (msg/s) | Throughput unsorted | Δ% | Conflicts/op sorted | Conflicts/op unsorted |\n");
        md.append("|--------:|--------------------------:|--------------------:|---:|--------------------:|----------------------:|\n");
        for (int i = 0; i < WORKER_COUNTS.length; i++) {
            double deltaPct = tpSorted[i] == 0 ? 0 : (tpUnsorted[i] - tpSorted[i]) / tpSorted[i] * 100;
            md.append(String.format("| %d | %.0f | %.0f | %+.1f%% | %.2f | %.2f |%n",
                WORKER_COUNTS[i], tpSorted[i], tpUnsorted[i], deltaPct, confSorted[i], confUnsorted[i]));

            Map<String, Object> point = new LinkedHashMap<>();
            point.put("workers", WORKER_COUNTS[i]);
            point.put("throughput_sorted_msg_s", tpSorted[i]);
            point.put("throughput_unsorted_msg_s", tpUnsorted[i]);
            point.put("delta_pct", deltaPct);
            point.put("conflicts_per_op_sorted", confSorted[i]);
            point.put("conflicts_per_op_unsorted", confUnsorted[i]);
            series.add(point);
        }
        md.append("\n");

        double tpMax = Math.max(max(tpSorted), max(tpUnsorted)) * 1.1;
        double cMax = Math.max(max(confSorted), max(confUnsorted)) * 1.1;

        md.append("### Throughput : sorted vs unsorted\n\n");
        md.append(MermaidChart.compareLines(
            "Bench 7 — Throughput (msg/s) par mode",
            "Workers", WORKER_COUNTS, "msg/s", tpMax,
            "SORTED (priority desc, runAt asc)", tpSorted,
            "UNSORTED (no sort)", tpUnsorted));
        md.append("\n");

        md.append("### Retries WiredTiger par opération\n\n");
        md.append(MermaidChart.compareLines(
            "Bench 7 — writeConflicts par op réussie",
            "Workers", WORKER_COUNTS, "conflicts/op", cMax,
            "SORTED", confSorted,
            "UNSORTED", confUnsorted));
        md.append("\n");

        md.append("**Lecture :**\n");
        md.append("- Si les courbes se collent, c'est que la contention est dans le serrage du doc, pas dans le tri.\n");
        md.append("- Si UNSORTED scale au-delà du plateau SORTED, le tri est responsable d'une partie de la perte.\n");

        Map<String, Object> params = new LinkedHashMap<>();
        params.put("jobs_per_run", JOBS_PER_RUN);
        params.put("duration_sec", DURATION_SECONDS);
        params.put("sleep", "none");
        params.put("warmup_sec", BenchSupport.warmupSeconds());
        params.put("repeats", repeats);
        return BenchResult.of(md.toString(),
            "name", "Sort cost: sorted vs unsorted polling",
            "params", params,
            "series", series);
    }

    private static Result runOne(MongoDatabase db, JobRepository repo, int workerCount,
                                  LockMode mode, int durationSeconds) throws Exception {
        long writeConflictsBefore = readWriteConflicts(db);

        AtomicInteger processed = new AtomicInteger();
        AtomicInteger empties = new AtomicInteger();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(durationSeconds);

        ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor();
        long start = System.nanoTime();

        for (int i = 0; i < workerCount; i++) {
            String workerId = "svu-" + mode.name() + "-" + i;
            pool.submit(() -> {
                int emptyStreak = 0;
                while (System.nanoTime() < deadline) {
                    Optional<Job> locked = mode == LockMode.SORTED
                        ? repo.lockNext(workerId, Instant.now())
                        : repo.lockNextUnsorted(workerId, Instant.now());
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

    private enum LockMode { SORTED, UNSORTED }

    // Même logique que Bench 6 — kept local pour pouvoir tourner les benchs indépendamment.
    private static long readWriteConflicts(MongoDatabase db) {
        Document status = db.runCommand(new Document("serverStatus", 1));
        Document metrics = status.get("metrics", Document.class);
        if (metrics == null) return 0;
        Document operation = metrics.get("operation", Document.class);
        if (operation == null) return 0;
        Number n = (Number) operation.get("writeConflicts");
        return n == null ? 0 : n.longValue();
    }

    private static double max(double[] arr) {
        double m = 0;
        for (double v : arr) if (v > m) m = v;
        return m;
    }

    private record Result(double throughput, int empties, long writeConflictsDelta, int processed) {
        double confPerOp() {
            return processed == 0 ? 0 : (double) writeConflictsDelta / processed;
        }
    }
}
