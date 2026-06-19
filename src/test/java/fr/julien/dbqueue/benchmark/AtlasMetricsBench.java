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
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Bench 23 — Atlas metrics : que voit-on côté serveur pendant le plateau ?
 *
 * <p>Lance BUCKETED K=32 à 500 workers · job 50 ms · 30 s, et sample
 * {@code serverStatus} toutes les secondes pour capturer :
 * <ul>
 *   <li>WT cache : bytes used / max (RAM utile)</li>
 *   <li>WT concurrentTransactions : read/write tickets out vs available</li>
 *   <li>WT writeConflicts : delta par seconde</li>
 *   <li>opcounters : insert/query/update/command delta par seconde</li>
 *   <li>connections : current / available</li>
 *   <li>network : bytesIn/Out delta par seconde</li>
 *   <li>mem : resident / virtual MB</li>
 *   <li>globalLock.currentQueue : readers/writers en attente</li>
 *   <li>opLatencies (si présent) : reads/writes/commands moyenne (ms)</li>
 * </ul>
 *
 * <p>Pensé pour Atlas M30 mais marche aussi localement. Utile pour distinguer
 * un mur côté server (CPU/tickets/RAM saturés) d'un mur côté client/réseau
 * (tickets libres, opcounters bas → le serveur s'ennuie, on attend RTT/pool).
 */
public final class AtlasMetricsBench {

    private static final int  WORKERS         = 500;
    private static final int  JOB_DURATION_MS = 50;
    private static final int  BUCKETS_K       = 32;
    private static final int  JOBS_PER_RUN    = 300_000;
    private static final int  RUN_SECONDS     = 30;
    private static final int  SAMPLE_INTERVAL = 1;

    public static BenchResult run(MongoClient client, MongoDatabase db) throws Exception {
        JobRepository repo = new JobRepository(db);

        StringBuilder md = new StringBuilder();
        md.append(WORKERS).append(" workers · job ").append(JOB_DURATION_MS)
          .append(" ms · ").append(RUN_SECONDS).append("s · sampling ").append(SAMPLE_INTERVAL)
          .append("s · BUCKETED K=").append(BUCKETS_K).append(".\n\n");
        md.append("Sampling MongoDB `serverStatus` toutes les secondes pour identifier ");
        md.append("où le mur se forme (CPU mongod, tickets WT, connections, RAM cache).\n\n");

        // Warm-up
        BenchSupport.resetCollection(db, repo);
        BenchSupport.preloadWithBuckets(repo, JOBS_PER_RUN, BUCKETS_K);
        System.out.println("[Bench23] warm-up 5s...");
        runTimed(repo, WORKERS, BenchSupport.warmupSeconds(), null, db);

        // Run mesuré avec sampling
        BenchSupport.resetCollection(db, repo);
        BenchSupport.preloadWithBuckets(repo, JOBS_PER_RUN, BUCKETS_K);
        List<Map<String, Object>> samples = new ArrayList<>();
        System.out.println("[Bench23] run " + RUN_SECONDS + "s avec sampling...");
        double throughput = runTimed(repo, WORKERS, RUN_SECONDS, samples, db);

        md.append("### Débit moyen : **")
          .append(String.format("%.0f", throughput)).append(" msg/s**\n\n");

        // Table principale
        md.append("| t (s) | Débit roll | WT write out / avail | WT read out / avail | WT cache MB | Conn current / avail | Net in/out KB/s | Δ writeConflicts | mem MB |\n");
        md.append("|------:|----------:|---------------------:|--------------------:|-----------:|---------------------:|----------------:|----------------:|-------:|\n");
        for (Map<String, Object> s : samples) {
            md.append(String.format("| %d | %.0f | %d / %d | %d / %d | %d | %d / %d | %d / %d | %d | %d |%n",
                s.get("t_s"),
                (double) s.get("throughput_rolling"),
                s.get("wt_write_out"), s.get("wt_write_avail"),
                s.get("wt_read_out"),  s.get("wt_read_avail"),
                s.get("wt_cache_used_mb"),
                s.get("conn_current"), s.get("conn_available"),
                ((Number) s.get("net_in_kbs")).longValue(),
                ((Number) s.get("net_out_kbs")).longValue(),
                s.get("write_conflicts_delta"),
                s.get("mongod_resident_mb")
            ));
        }
        md.append("\n");

        // Résumé
        md.append("### Lecture rapide\n\n");
        md.append("- **WT tickets write `out`** : si ≪ ").append(maxAvail(samples, "wt_write_avail"))
          .append(", le serveur n'est PAS le goulet (tickets dispos = il pourrait absorber plus)\n");
        md.append("- **WT tickets read `out`** : idem pour les `find`\n");
        md.append("- **Connections `current`** : si proche de `available`, pool driver max\n");
        md.append("- **WT cache** : si ≪ max, pas un problème RAM\n");
        md.append("- **writeConflicts Δ** : si bas, contention applicative résolue (BUCKETED OK)\n");
        md.append("- **Net in/out** : taille du trafic — utile pour spot un payload trop gros\n");

        // Stats agrégées (moyennes)
        md.append("\n### Moyennes sur la fenêtre stable (t ∈ [5, ").append(RUN_SECONDS - 2).append("s])\n\n");
        md.append("| Métrique | Moyenne |\n|---|---:|\n");
        for (String key : List.of(
                "throughput_rolling",
                "wt_write_out", "wt_write_avail",
                "wt_read_out",  "wt_read_avail",
                "wt_cache_used_mb",
                "conn_current", "conn_available",
                "net_in_kbs", "net_out_kbs",
                "write_conflicts_delta",
                "mongod_resident_mb")) {
            double v = avgStable(samples, key, 5, RUN_SECONDS - 2);
            md.append(String.format("| %s | %.1f |%n", key, v));
        }

        Map<String, Object> params = new LinkedHashMap<>();
        params.put("workers",            WORKERS);
        params.put("job_duration_ms",    JOB_DURATION_MS);
        params.put("buckets_k",          BUCKETS_K);
        params.put("run_seconds",        RUN_SECONDS);
        params.put("sample_interval_s",  SAMPLE_INTERVAL);

        return BenchResult.of(md.toString(),
            "name",    "Atlas metrics — serverStatus sampling (BUCKETED 500w × 50ms × 30s)",
            "params",  params,
            "samples", samples);
    }

    private static double runTimed(JobRepository repo, int workerCount, int durationSec,
                                   List<Map<String, Object>> out, MongoDatabase db) throws Exception {
        AtomicInteger processed = new AtomicInteger();
        AtomicLong    rollingCount = new AtomicLong();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(durationSec);

        ExecutorService workers = Executors.newVirtualThreadPerTaskExecutor();
        long start = System.nanoTime();

        for (int i = 0; i < workerCount; i++) {
            final String workerId = "am-" + i;
            workers.submit(() -> {
                int emptyStreak = 0;
                while (System.nanoTime() < deadline) {
                    var locked = repo.lockNextBucketed(workerId, Instant.now(),
                        ThreadLocalRandom.current().nextInt(BUCKETS_K));
                    if (locked.isEmpty()) {
                        if (++emptyStreak >= 50) return;
                        try { Thread.sleep(5); }
                        catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
                        continue;
                    }
                    emptyStreak = 0;
                    try { Thread.sleep(JOB_DURATION_MS); }
                    catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
                    repo.markDone(locked.get().id(), Instant.now());
                    processed.incrementAndGet();
                    rollingCount.incrementAndGet();
                }
            });
        }

        if (out != null) {
            ScheduledExecutorService sampler = Executors.newSingleThreadScheduledExecutor();
            // Compteurs persistants pour calculer les deltas
            AtomicLong prevWriteConflicts = new AtomicLong(-1);
            AtomicLong prevNetIn  = new AtomicLong(-1);
            AtomicLong prevNetOut = new AtomicLong(-1);

            sampler.scheduleAtFixedRate(() -> {
                long t = TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - start);
                if (t <= 0 || t > durationSec) return;

                try {
                    Document status = db.runCommand(new Document("serverStatus", 1));

                    // ─── WiredTiger ──────────────────────────────────────────
                    long cacheUsed = 0, cacheMax = 0;
                    int  writeOut = 0, writeAvail = 0, readOut = 0, readAvail = 0;
                    long wcAbsolute = 0;
                    Document wt = status.get("wiredTiger", Document.class);
                    if (wt != null) {
                        Document cache = wt.get("cache", Document.class);
                        if (cache != null) {
                            cacheUsed = ((Number) cache.getOrDefault("bytes currently in the cache", 0L)).longValue();
                            cacheMax  = ((Number) cache.getOrDefault("maximum bytes configured", 1L)).longValue();
                        }
                        Document ct = wt.get("concurrentTransactions", Document.class);
                        if (ct != null) {
                            Document wr = ct.get("write", Document.class);
                            if (wr != null) {
                                writeOut   = ((Number) wr.getOrDefault("out", 0)).intValue();
                                writeAvail = ((Number) wr.getOrDefault("available", 0)).intValue();
                            }
                            Document rd = ct.get("read", Document.class);
                            if (rd != null) {
                                readOut   = ((Number) rd.getOrDefault("out", 0)).intValue();
                                readAvail = ((Number) rd.getOrDefault("available", 0)).intValue();
                            }
                        }
                    }

                    // ─── writeConflicts (cumulé) → delta ─────────────────────
                    Document metrics = status.get("metrics", Document.class);
                    if (metrics != null) {
                        Document op = metrics.get("operation", Document.class);
                        if (op != null) {
                            Object v = op.get("writeConflicts");
                            if (v instanceof Number n) wcAbsolute = n.longValue();
                        }
                    }
                    long prev = prevWriteConflicts.getAndSet(wcAbsolute);
                    long wcDelta = (prev < 0) ? 0 : (wcAbsolute - prev);

                    // ─── mem ────────────────────────────────────────────────
                    Document mem = status.get("mem", Document.class);
                    int residentMb = mem != null ? mem.getInteger("resident", 0) : 0;

                    // ─── connections ────────────────────────────────────────
                    Document connections = status.get("connections", Document.class);
                    int connCurrent = 0, connAvail = 0;
                    if (connections != null) {
                        connCurrent = connections.getInteger("current", 0);
                        connAvail   = connections.getInteger("available", 0);
                    }

                    // ─── network (cumulé) → delta KB/s ──────────────────────
                    Document network = status.get("network", Document.class);
                    long netInAbs = 0, netOutAbs = 0;
                    if (network != null) {
                        netInAbs  = ((Number) network.getOrDefault("bytesIn",  0L)).longValue();
                        netOutAbs = ((Number) network.getOrDefault("bytesOut", 0L)).longValue();
                    }
                    long pIn  = prevNetIn.getAndSet(netInAbs);
                    long pOut = prevNetOut.getAndSet(netOutAbs);
                    long netInKbs  = (pIn  < 0) ? 0 : (netInAbs  - pIn)  / 1024;
                    long netOutKbs = (pOut < 0) ? 0 : (netOutAbs - pOut) / 1024;

                    long rolling = rollingCount.getAndSet(0);

                    Map<String, Object> sample = new LinkedHashMap<>();
                    sample.put("t_s",                  t);
                    sample.put("throughput_rolling",   (double) rolling / SAMPLE_INTERVAL);
                    sample.put("wt_write_out",         writeOut);
                    sample.put("wt_write_avail",       writeAvail);
                    sample.put("wt_read_out",          readOut);
                    sample.put("wt_read_avail",        readAvail);
                    sample.put("wt_cache_used_mb",     cacheUsed / (1024 * 1024));
                    sample.put("wt_cache_max_mb",      cacheMax  / (1024 * 1024));
                    sample.put("write_conflicts_delta", wcDelta);
                    sample.put("conn_current",         connCurrent);
                    sample.put("conn_available",       connAvail);
                    sample.put("net_in_kbs",           netInKbs);
                    sample.put("net_out_kbs",          netOutKbs);
                    sample.put("mongod_resident_mb",   residentMb);
                    out.add(sample);

                    System.out.printf("    t=%2ds  roll=%.0f  wt_w=%d/%d  wt_r=%d/%d  conn=%d/%d  net=%dKB/s in %dKB/s out  wc_Δ=%d%n",
                        t, (double) rolling / SAMPLE_INTERVAL,
                        writeOut, writeAvail, readOut, readAvail,
                        connCurrent, connAvail, netInKbs, netOutKbs, wcDelta);
                } catch (Exception e) {
                    System.out.println("    [sampling error] " + e.getMessage());
                }
            }, SAMPLE_INTERVAL, SAMPLE_INTERVAL, TimeUnit.SECONDS);

            workers.shutdown();
            workers.awaitTermination(durationSec + 60L, TimeUnit.SECONDS);
            sampler.shutdown();
            sampler.awaitTermination(5L, TimeUnit.SECONDS);
        } else {
            workers.shutdown();
            workers.awaitTermination(durationSec + 60L, TimeUnit.SECONDS);
        }

        return processed.get() / ((System.nanoTime() - start) / 1e9);
    }

    private static double avgStable(List<Map<String, Object>> samples, String key,
                                    int fromInclusive, int toInclusive) {
        return samples.stream()
            .filter(s -> {
                long t = ((Number) s.get("t_s")).longValue();
                return t >= fromInclusive && t <= toInclusive;
            })
            .mapToDouble(s -> ((Number) s.getOrDefault(key, 0)).doubleValue())
            .average().orElse(0);
    }

    private static int maxAvail(List<Map<String, Object>> samples, String key) {
        return samples.stream()
            .mapToInt(s -> ((Number) s.getOrDefault(key, 0)).intValue())
            .max().orElse(0);
    }
}
