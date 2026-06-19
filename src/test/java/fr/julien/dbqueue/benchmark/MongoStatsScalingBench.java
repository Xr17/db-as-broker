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
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Bench diagnostic — instrumente <b>ce qui se passe côté Mongo</b> pendant un
 * run à très haute concurrence, pour identifier le goulot réel.
 *
 * <p>Pour chaque mode (NO_BUCKET, BUCKETED_32, BUCKETED_ADAPTIVE) :
 * <ol>
 *   <li>Préchargement.</li>
 *   <li>Spawn de N=2000 workers (50ms/job, comme le scaling normal).</li>
 *   <li><b>Thread de sampling parallèle</b> qui hit {@code db.serverStatus()}
 *       toutes les {@value #SAMPLE_INTERVAL_MS}ms pendant {@value #RUN_DURATION_SEC}s.</li>
 *   <li>Capture par sample : tickets WT (read/write out & available), queue
 *       d'attente du global lock, connexions actives, cache WT, opcounters,
 *       writeConflicts delta.</li>
 * </ol>
 *
 * <p>Sortie : une série temporelle par mode, exploitable côté UI pour rendre
 * un line chart « qui sature quand » comparable entre les 3 modes.
 */
public final class MongoStatsScalingBench {

    private static final int WORKERS = Integer.parseInt(
        System.getProperty("bench.stats.workers", "2000"));
    private static final long PROCESSING_MS = Long.parseLong(
        System.getProperty("bench.stats.processingMs", "50"));
    private static final int RUN_DURATION_SEC = Integer.parseInt(
        System.getProperty("bench.stats.durationSec", "30"));
    private static final int SAMPLE_INTERVAL_MS = 1000;
    private static final int BUCKETS_K_FIXED = 32;
    private static final int BUCKETS_K_ADAPTIVE = Math.max(BUCKETS_K_FIXED, WORKERS / 5);
    private static final int PRELOAD = Math.max(120_000,
        (int) (WORKERS * (1000.0 / Math.max(1, PROCESSING_MS)) * RUN_DURATION_SEC * 1.5));

    public enum Mode {
        NO_BUCKET("sans bucket", 0),
        BUCKETED_32("K=32 fixe", BUCKETS_K_FIXED),
        BUCKETED_ADAPTIVE("K adaptatif (=" + BUCKETS_K_ADAPTIVE + ")", BUCKETS_K_ADAPTIVE);

        final String label;
        final int k;
        Mode(String label, int k) { this.label = label; this.k = k; }
    }

    public static BenchResult run(MongoClient client, MongoDatabase db) throws Exception {
        JobRepository repo = new JobRepository(db);

        StringBuilder md = new StringBuilder();
        md.append("Diagnostic des stats Mongo pendant un run à ").append(WORKERS).append(" workers, ")
          .append(PROCESSING_MS).append(" ms/job, ").append(RUN_DURATION_SEC).append("s. ")
          .append("Sampling `db.serverStatus()` toutes les ").append(SAMPLE_INTERVAL_MS).append(" ms.\n\n")
          .append("Préload : ").append(PRELOAD).append(" jobs. K adaptatif : ").append(BUCKETS_K_ADAPTIVE).append(".\n\n");

        Map<String, Object> resultByMode = new LinkedHashMap<>();
        Map<String, Object> summaryByMode = new LinkedHashMap<>();

        for (Mode mode : Mode.values()) {
            System.out.printf("  [MongoStats] === MODE %s (K=%d) ===%n", mode.name(), mode.k);

            // Reset + preload
            BenchSupport.resetCollection(db, repo);
            preload(repo, PRELOAD, mode);

            // Run
            CellResult res = runOneWithSampling(db, repo, mode);
            resultByMode.put(mode.name(), Map.of(
                "label", mode.label,
                "k", mode.k,
                "samples", res.samples,
                "throughput_total_msg_s", res.throughput,
                "processed", res.processed,
                "duration_sec", RUN_DURATION_SEC
            ));
            summaryByMode.put(mode.name(), res.summary());

            md.append("### Mode `").append(mode.name()).append("` — K=").append(mode.k).append("\n\n");
            md.append("- **throughput** : ").append(String.format("%.0f msg/s", res.throughput)).append("\n");
            md.append("- **processed** : ").append(res.processed).append(" jobs en ").append(RUN_DURATION_SEC).append("s\n");
            res.summary().forEach((k, v) ->
                md.append("- `").append(k).append("` : ").append(v).append("\n"));
            md.append("\n");

            BenchSupport.pauseBetweenSteps("entre modes");
        }

        Map<String, Object> params = new LinkedHashMap<>();
        params.put("workers", WORKERS);
        params.put("processing_ms", PROCESSING_MS);
        params.put("run_duration_sec", RUN_DURATION_SEC);
        params.put("sample_interval_ms", SAMPLE_INTERVAL_MS);
        params.put("preload", PRELOAD);
        params.put("buckets_k_fixed", BUCKETS_K_FIXED);
        params.put("buckets_k_adaptive", BUCKETS_K_ADAPTIVE);

        return BenchResult.of(md.toString(),
            "name", "Mongo stats during high-concurrency bench (workers=" + WORKERS + ")",
            "params", params,
            "modes", resultByMode,
            "summary_by_mode", summaryByMode);
    }

    private static void preload(JobRepository repo, int count, Mode mode) {
        if (mode == Mode.NO_BUCKET) {
            BenchSupport.preload(repo, count);
        } else {
            BenchSupport.preloadWithBuckets(repo, count, mode.k);
        }
    }

    private static CellResult runOneWithSampling(MongoDatabase db, JobRepository repo, Mode mode) throws Exception {
        // ─── Baseline (pre-run) ───────────────────────────────────────────
        Document baseStatus = db.runCommand(new Document("serverStatus", 1));
        long baseWriteConflicts = readWriteConflicts(baseStatus);
        long baseOpInsert = readOpcounter(baseStatus, "insert");
        long baseOpQuery = readOpcounter(baseStatus, "query");
        long baseOpUpdate = readOpcounter(baseStatus, "update");
        long baseOpCommand = readOpcounter(baseStatus, "command");

        AtomicInteger processed = new AtomicInteger();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(RUN_DURATION_SEC);
        AtomicBoolean running = new AtomicBoolean(true);
        List<Document> rawSamples = new ArrayList<>(RUN_DURATION_SEC + 2);
        long startNano = System.nanoTime();

        // ─── Sampler thread ──────────────────────────────────────────────
        Thread sampler = new Thread(() -> {
            while (running.get()) {
                try {
                    long t = (System.nanoTime() - startNano) / 1_000_000;
                    Document status = db.runCommand(new Document("serverStatus", 1));
                    Document sample = new Document("t_ms", t);
                    sample.put("wt_write_out", readNested(status, "wiredTiger.concurrentTransactions.write.out"));
                    sample.put("wt_write_available", readNested(status, "wiredTiger.concurrentTransactions.write.available"));
                    sample.put("wt_read_out", readNested(status, "wiredTiger.concurrentTransactions.read.out"));
                    sample.put("wt_read_available", readNested(status, "wiredTiger.concurrentTransactions.read.available"));
                    sample.put("conns_current", readNested(status, "connections.current"));
                    sample.put("conns_active", readNested(status, "connections.active"));
                    sample.put("queue_writers", readNested(status, "globalLock.currentQueue.writers"));
                    sample.put("queue_readers", readNested(status, "globalLock.currentQueue.readers"));
                    sample.put("active_writers", readNested(status, "globalLock.activeClients.writers"));
                    sample.put("active_readers", readNested(status, "globalLock.activeClients.readers"));
                    sample.put("wt_cache_bytes_in", readNested(status, "wiredTiger.cache.bytes currently in the cache"));
                    sample.put("wt_cache_bytes_max", readNested(status, "wiredTiger.cache.maximum bytes configured"));
                    sample.put("wt_cache_dirty_bytes", readNested(status, "wiredTiger.cache.tracked dirty bytes in the cache"));
                    sample.put("write_conflicts_cum", readWriteConflicts(status));
                    sample.put("op_insert_cum", readOpcounter(status, "insert"));
                    sample.put("op_query_cum", readOpcounter(status, "query"));
                    sample.put("op_update_cum", readOpcounter(status, "update"));
                    sample.put("op_command_cum", readOpcounter(status, "command"));
                    synchronized (rawSamples) { rawSamples.add(sample); }
                } catch (Exception e) {
                    System.err.println("    [sampler error] " + e.getMessage());
                }
                try { Thread.sleep(SAMPLE_INTERVAL_MS); }
                catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
            }
        }, "mongo-stats-sampler");
        sampler.setDaemon(true);
        sampler.start();

        // ─── Workers ──────────────────────────────────────────────────────
        ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor();
        for (int i = 0; i < WORKERS; i++) {
            String workerId = "stat-w-" + i;
            pool.submit(() -> {
                if (mode == Mode.NO_BUCKET) {
                    noBucketLoop(repo, workerId, deadline, processed);
                } else {
                    bucketedLoop(repo, workerId, deadline, processed, mode.k);
                }
            });
        }
        pool.shutdown();
        pool.awaitTermination(RUN_DURATION_SEC + 30L, TimeUnit.SECONDS);
        long elapsedNs = System.nanoTime() - startNano;
        running.set(false);
        sampler.join(2000);

        double throughput = processed.get() / (elapsedNs / 1e9);

        // Normalize : convert cumulatives to deltas vs baseline + deltas-per-second
        List<Map<String, Object>> samples = new ArrayList<>(rawSamples.size());
        long lastT = 0;
        long lastInsert = baseOpInsert, lastQuery = baseOpQuery, lastUpdate = baseOpUpdate, lastCommand = baseOpCommand;
        long lastConflicts = baseWriteConflicts;
        for (Document s : rawSamples) {
            long t = s.getLong("t_ms");
            double dt = (t - lastT) / 1000.0;
            if (dt <= 0) dt = 1.0;
            Map<String, Object> normalized = new LinkedHashMap<>();
            normalized.put("t_ms", t);
            // Snapshot values (instantaneous gauges)
            for (String k : List.of("wt_write_out", "wt_write_available", "wt_read_out", "wt_read_available",
                                      "conns_current", "conns_active",
                                      "queue_writers", "queue_readers", "active_writers", "active_readers",
                                      "wt_cache_bytes_in", "wt_cache_bytes_max", "wt_cache_dirty_bytes")) {
                normalized.put(k, s.get(k));
            }
            // Rate values (deltas / dt)
            long ins = s.getLong("op_insert_cum"), q = s.getLong("op_query_cum"),
                 u = s.getLong("op_update_cum"), c = s.getLong("op_command_cum"),
                 wc = s.getLong("write_conflicts_cum");
            normalized.put("op_insert_per_s", (ins - lastInsert) / dt);
            normalized.put("op_query_per_s", (q - lastQuery) / dt);
            normalized.put("op_update_per_s", (u - lastUpdate) / dt);
            normalized.put("op_command_per_s", (c - lastCommand) / dt);
            normalized.put("write_conflicts_per_s", (wc - lastConflicts) / dt);
            samples.add(normalized);
            lastT = t; lastInsert = ins; lastQuery = q; lastUpdate = u; lastCommand = c; lastConflicts = wc;
        }
        return new CellResult(throughput, processed.get(), samples);
    }

    private static void noBucketLoop(JobRepository repo, String workerId, long deadline, AtomicInteger processed) {
        int emptyStreak = 0;
        while (System.nanoTime() < deadline) {
            Optional<Job> locked = repo.lockNext(workerId, Instant.now());
            if (locked.isEmpty()) {
                if (++emptyStreak >= 50) return;
                try { Thread.sleep(2); } catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
                continue;
            }
            emptyStreak = 0;
            try { Thread.sleep(PROCESSING_MS); } catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
            repo.markDone(locked.get().id(), Instant.now());
            processed.incrementAndGet();
        }
    }

    private static void bucketedLoop(JobRepository repo, String workerId, long deadline, AtomicInteger processed, int k) {
        int bucketMisses = 0, emptyStreak = 0;
        while (System.nanoTime() < deadline) {
            int bucket = ThreadLocalRandom.current().nextInt(k);
            Optional<Job> locked = repo.lockNextBucketed(workerId, Instant.now(), bucket);
            if (locked.isEmpty()) {
                bucketMisses++;
                if (bucketMisses >= 2) {
                    locked = repo.lockNext(workerId, Instant.now());
                    bucketMisses = 0;
                }
            } else bucketMisses = 0;
            if (locked.isEmpty()) {
                if (++emptyStreak >= Math.max(k, 50) * 50) return;
                try { Thread.sleep(2); } catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
                continue;
            }
            emptyStreak = 0;
            try { Thread.sleep(PROCESSING_MS); } catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
            repo.markDone(locked.get().id(), Instant.now());
            processed.incrementAndGet();
        }
    }

    private static long readWriteConflicts(Document status) {
        Document metrics = status.get("metrics", Document.class);
        if (metrics == null) return 0;
        Document op = metrics.get("operation", Document.class);
        if (op == null) return 0;
        Number n = (Number) op.get("writeConflicts");
        return n == null ? 0 : n.longValue();
    }

    private static long readOpcounter(Document status, String name) {
        Document op = status.get("opcounters", Document.class);
        if (op == null) return 0;
        Number n = (Number) op.get(name);
        return n == null ? 0 : n.longValue();
    }

    /** Lit une valeur via un chemin {@code "a.b.c"}. */
    @SuppressWarnings("unchecked")
    private static Number readNested(Document root, String path) {
        Object cur = root;
        for (String part : path.split("\\.")) {
            if (!(cur instanceof Map)) return null;
            cur = ((Map<String, Object>) cur).get(part);
            if (cur == null) return null;
        }
        if (cur instanceof Number n) return n;
        return null;
    }

    private record CellResult(double throughput, int processed, List<Map<String, Object>> samples) {
        Map<String, Object> summary() {
            Map<String, Object> out = new LinkedHashMap<>();
            if (samples.isEmpty()) return out;
            // Compute max / median / final on key gauges
            out.put("max_wt_write_out", maxLong(samples, "wt_write_out"));
            out.put("max_wt_read_out", maxLong(samples, "wt_read_out"));
            out.put("max_queue_writers", maxLong(samples, "queue_writers"));
            out.put("max_queue_readers", maxLong(samples, "queue_readers"));
            out.put("max_conns_active", maxLong(samples, "conns_active"));
            out.put("max_conns_current", maxLong(samples, "conns_current"));
            out.put("median_wt_write_out", medianLong(samples, "wt_write_out"));
            out.put("median_queue_writers", medianLong(samples, "queue_writers"));
            out.put("max_wt_cache_pct", maxCachePct(samples));
            out.put("median_op_update_per_s", medianDouble(samples, "op_update_per_s"));
            out.put("median_write_conflicts_per_s", medianDouble(samples, "write_conflicts_per_s"));
            out.put("total_write_conflicts", samples.get(samples.size() - 1).get("write_conflicts_per_s"));
            return out;
        }

        private static long maxLong(List<Map<String, Object>> samples, String key) {
            long m = 0;
            for (Map<String, Object> s : samples) {
                Number n = (Number) s.get(key);
                if (n != null && n.longValue() > m) m = n.longValue();
            }
            return m;
        }
        private static long medianLong(List<Map<String, Object>> samples, String key) {
            long[] vals = samples.stream().map(s -> (Number) s.get(key)).filter(java.util.Objects::nonNull).mapToLong(Number::longValue).sorted().toArray();
            return vals.length == 0 ? 0 : vals[vals.length / 2];
        }
        private static double medianDouble(List<Map<String, Object>> samples, String key) {
            double[] vals = samples.stream().map(s -> (Number) s.get(key)).filter(java.util.Objects::nonNull).mapToDouble(Number::doubleValue).sorted().toArray();
            return vals.length == 0 ? 0 : vals[vals.length / 2];
        }
        private static double maxCachePct(List<Map<String, Object>> samples) {
            double m = 0;
            for (Map<String, Object> s : samples) {
                Number in = (Number) s.get("wt_cache_bytes_in"), max = (Number) s.get("wt_cache_bytes_max");
                if (in == null || max == null || max.doubleValue() == 0) continue;
                double pct = 100.0 * in.doubleValue() / max.doubleValue();
                if (pct > m) m = pct;
            }
            return Math.round(m * 10) / 10.0;
        }
    }
}
