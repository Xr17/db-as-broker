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
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Bench 8 — Sweep de la durée de job.
 *
 * <p>Croise plusieurs durées de traitement simulé avec plusieurs nombres de
 * workers, et mesure :
 * <ul>
 *   <li>Le débit absolu (msg/s)</li>
 *   <li>L'efficacité = débit réel / débit théorique (workers / job_duration)</li>
 * </ul>
 *
 * <p>L'efficacité chute à mesure que la durée du job descend sous l'overhead
 * Mongo (lockNext + markDone). Au-dessus de ~50 ms, l'overhead est invisible.
 * En dessous, c'est la queue qui devient le bottleneck — quel que soit le
 * nombre de workers.
 */
public final class JobDurationSweepBench {

    private static final int[] DURATIONS_MS = {1, 10, 25, 50, 100, 250};
    private static final int[] WORKER_COUNTS = {10, 25, 50, 100};
    private static final int RUN_DURATION_SECONDS = 5;
    private static final int PRELOAD_PER_CELL = 50_000;

    public static BenchResult run(MongoClient client, MongoDatabase db) throws Exception {
        JobRepository repo = new JobRepository(db);

        double[][] throughputs = new double[WORKER_COUNTS.length][DURATIONS_MS.length];
        double[][] efficiencies = new double[WORKER_COUNTS.length][DURATIONS_MS.length];
        boolean[][] drained = new boolean[WORKER_COUNTS.length][DURATIONS_MS.length];

        for (int wi = 0; wi < WORKER_COUNTS.length; wi++) {
            for (int di = 0; di < DURATIONS_MS.length; di++) {
                int workers = WORKER_COUNTS[wi];
                int duration = DURATIONS_MS[di];
                preload(repo, PRELOAD_PER_CELL);
                Result r = runOne(repo, workers, duration);
                throughputs[wi][di] = r.throughput;
                double theoretical = workers * 1000.0 / duration;
                efficiencies[wi][di] = theoretical == 0 ? 0 : r.throughput / theoretical * 100;
                drained[wi][di] = r.processed >= PRELOAD_PER_CELL;
            }
        }

        StringBuilder md = new StringBuilder();
        md.append("Croise N workers × durée job. ").append(PRELOAD_PER_CELL).append(" jobs préchargés par cellule, ")
          .append(RUN_DURATION_SECONDS).append("s de mesure.\n");
        md.append("L'_efficacité_ = throughput réel / throughput théorique (workers ÷ durée). ")
          .append("100% = la queue Mongo n'ajoute rien, le job métier est le seul facteur limitant.\n\n");

        // Tableau throughput par worker count en colonnes, durée en lignes.
        md.append("### Débit (msg/s)\n\n");
        md.append("| Job duration |");
        for (int w : WORKER_COUNTS) md.append(" ").append(w).append("w |");
        md.append("\n|---|");
        for (int w : WORKER_COUNTS) md.append("---:|");
        md.append("\n");
        for (int di = 0; di < DURATIONS_MS.length; di++) {
            md.append("| ").append(DURATIONS_MS[di]).append(" ms |");
            for (int wi = 0; wi < WORKER_COUNTS.length; wi++) {
                String marker = drained[wi][di] ? " ⚠️" : "";
                md.append(String.format(" %.0f%s |", throughputs[wi][di], marker));
            }
            md.append("\n");
        }
        md.append("\n⚠️ = queue épuisée pendant le run, mesure tronquée (le réel peut être plus haut).\n\n");

        // Tableau efficacité.
        md.append("### Efficacité (% du théorique)\n\n");
        md.append("| Job duration |");
        for (int w : WORKER_COUNTS) md.append(" ").append(w).append("w |");
        md.append("\n|---|");
        for (int w : WORKER_COUNTS) md.append("---:|");
        md.append("\n");
        for (int di = 0; di < DURATIONS_MS.length; di++) {
            md.append("| ").append(DURATIONS_MS[di]).append(" ms |");
            for (int wi = 0; wi < WORKER_COUNTS.length; wi++) {
                md.append(String.format(" %.0f%% |", efficiencies[wi][di]));
            }
            md.append("\n");
        }
        md.append("\n");

        // Charts mermaid : un par axe (throughput, efficacité), avec une ligne par worker count.
        double tpMax = 0, effMax = 100;
        for (int wi = 0; wi < WORKER_COUNTS.length; wi++) {
            for (int di = 0; di < DURATIONS_MS.length; di++) {
                if (throughputs[wi][di] > tpMax) tpMax = throughputs[wi][di];
                if (efficiencies[wi][di] > effMax) effMax = efficiencies[wi][di];
            }
        }

        Map<String, double[]> tpSeries = new LinkedHashMap<>();
        Map<String, double[]> effSeries = new LinkedHashMap<>();
        for (int wi = 0; wi < WORKER_COUNTS.length; wi++) {
            tpSeries.put(WORKER_COUNTS[wi] + " workers", throughputs[wi]);
            effSeries.put(WORKER_COUNTS[wi] + " workers", efficiencies[wi]);
        }

        md.append("### Throughput par durée de job\n\n");
        md.append(MermaidChart.multiLine(
            "Bench 8 — Throughput vs durée du job",
            "Job duration (ms)", DURATIONS_MS, "msg/s", tpMax * 1.1, tpSeries));
        md.append("\n");

        md.append("### Efficacité par durée de job\n\n");
        md.append(MermaidChart.multiLine(
            "Bench 8 — Efficacité (%) vs durée du job",
            "Job duration (ms)", DURATIONS_MS, "%", effMax * 1.1, effSeries));
        md.append("\n");

        md.append("**Lecture :**\n");
        md.append("- À forte durée de job (≥100 ms), l'efficacité tend vers 100% : le coût Mongo devient négligeable. C'est *le* sweet spot du pattern.\n");
        md.append("- À très courte durée (≤10 ms), l'efficacité plonge : le travail métier est trop court pour amortir l'overhead du polling. Au-delà d'un certain seuil, ajouter des workers ne sert plus à rien.\n");
        md.append("- Le seuil de rentabilité (50% d'efficacité) marque la durée en dessous de laquelle on devrait envisager un autre pattern (in-memory queue, partitioning, etc.).\n");

        // ─── JSON data : matrice par durée, sous-maps par worker count ───
        List<Map<String, Object>> matrix = new ArrayList<>(DURATIONS_MS.length);
        for (int di = 0; di < DURATIONS_MS.length; di++) {
            Map<String, Object> tpMap = new LinkedHashMap<>();
            Map<String, Object> effMap = new LinkedHashMap<>();
            Map<String, Object> drainedMap = new LinkedHashMap<>();
            for (int wi = 0; wi < WORKER_COUNTS.length; wi++) {
                String key = "w" + WORKER_COUNTS[wi];
                tpMap.put(key, throughputs[wi][di]);
                effMap.put(key, efficiencies[wi][di]);
                drainedMap.put(key, drained[wi][di]);
            }
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("job_duration_ms", DURATIONS_MS[di]);
            row.put("throughput_msg_s", tpMap);
            row.put("efficiency_pct", effMap);
            row.put("drained", drainedMap);
            matrix.add(row);
        }

        Map<String, Object> params = new LinkedHashMap<>();
        params.put("jobs_per_cell", PRELOAD_PER_CELL);
        params.put("duration_sec_per_cell", RUN_DURATION_SECONDS);
        List<Integer> wc = new ArrayList<>();
        for (int w : WORKER_COUNTS) wc.add(w);
        params.put("worker_counts", wc);
        List<Integer> durations = new ArrayList<>();
        for (int d : DURATIONS_MS) durations.add(d);
        params.put("job_durations_ms", durations);
        return BenchResult.of(md.toString(),
            "name", "Job duration sweep (workers × duration matrix)",
            "params", params,
            "matrix", matrix);
    }

    private static Result runOne(JobRepository repo, int workerCount, int jobDurationMs) throws Exception {
        AtomicInteger processed = new AtomicInteger();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(RUN_DURATION_SECONDS);

        ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor();
        long start = System.nanoTime();

        for (int i = 0; i < workerCount; i++) {
            String workerId = "ds-" + jobDurationMs + "-" + i;
            pool.submit(() -> {
                int emptyStreak = 0;
                while (System.nanoTime() < deadline) {
                    var locked = repo.lockNext(workerId, Instant.now());
                    if (locked.isEmpty()) {
                        if (++emptyStreak >= 50) return;
                        try { Thread.sleep(2); }
                        catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
                        continue;
                    }
                    emptyStreak = 0;
                    if (jobDurationMs > 0) {
                        try { Thread.sleep(jobDurationMs); }
                        catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
                    }
                    repo.markDone(locked.get().id(), Instant.now());
                    processed.incrementAndGet();
                }
            });
        }
        pool.shutdown();
        pool.awaitTermination(RUN_DURATION_SECONDS + 10L, TimeUnit.SECONDS);

        long elapsedNs = System.nanoTime() - start;
        double throughput = processed.get() / (elapsedNs / 1e9);
        return new Result(throughput, processed.get());
    }

    private static void preload(JobRepository repo, int n) {
        repo.collection().deleteMany(new Document());
        List<Document> batch = new ArrayList<>(2000);
        for (int i = 0; i < n; i++) {
            batch.add(JobRepository.toDocument(Job.newPending(
                "price_recompute", Map.of("productId", "P-" + UUID.randomUUID()), 0, Instant.now())));
            if (batch.size() == 2000) {
                repo.collection().insertMany(batch);
                batch.clear();
            }
        }
        if (!batch.isEmpty()) repo.collection().insertMany(batch);
    }

    private record Result(double throughput, int processed) {}
}
