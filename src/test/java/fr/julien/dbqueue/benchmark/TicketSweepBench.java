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
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Bench 15 — WiredTiger ticket sweep : impact de wiredTigerConcurrentWriteTransactions.
 *
 * <p>Teste SORTED et BUCKETED K=32 à workers fixes (200 et 500) pour chaque
 * valeur de tickets : 64, 128 (défaut), 256, 512.
 *
 * <p>Hypothèse : pour SORTED le bottleneck est le document (pas les tickets),
 * donc augmenter les tickets ne devrait rien changer.
 * Pour BUCKETED, si le plateau 500-1000w est dû aux tickets,
 * on devrait voir le débit monter avec les tickets.
 *
 * <p>Job duration : 50 ms. Warm-up 5s + 3 runs 10s + médiane.
 */
public final class TicketSweepBench {

    private static final int[] TICKET_VALUES = {64, 128, 256, 512};
    private static final int[] WORKER_COUNTS = {100, 200, 500, 1000};
    private static final int   BUCKETS_K      = 32;
    private static final int   JOB_DURATION_MS = 50;
    private static final int   JOBS_PER_RUN   = 200_000;
    private static final int   RUN_SECONDS    = 10;

    public enum Mode { SORTED, BUCKETED }

    public static BenchResult run(MongoClient client, MongoDatabase db) throws Exception {
        JobRepository repo = new JobRepository(db);
        int repeats = BenchSupport.repeats();

        // [tickets][workers][mode] → throughput
        double[][][] throughputs = new double[TICKET_VALUES.length][WORKER_COUNTS.length][Mode.values().length];

        StringBuilder md = new StringBuilder();
        md.append("wiredTigerConcurrentWriteTransactions sweep · job ").append(JOB_DURATION_MS)
          .append(" ms · K=").append(BUCKETS_K)
          .append(" · warm-up ").append(BenchSupport.warmupSeconds())
          .append("s + ").append(repeats).append(" runs ").append(RUN_SECONDS)
          .append("s (médiane).\n\n");

        int origTickets = readCurrentTickets(db);
        System.out.printf("[Bench15] Tickets actuels : %d%n", origTickets);

        try {
            for (int ti = 0; ti < TICKET_VALUES.length; ti++) {
                int tickets = TICKET_VALUES[ti];
                setTickets(db, tickets);
                System.out.printf("[Bench15] === Tickets = %d ===%n", tickets);

                for (int wi = 0; wi < WORKER_COUNTS.length; wi++) {
                    int workers = WORKER_COUNTS[wi];
                    for (Mode mode : Mode.values()) {
                        int mi = mode.ordinal();
                        System.out.printf("[Bench15]   %s · %dw%n", mode, workers);

                        // Warm-up
                        BenchSupport.resetCollection(db, repo);
                        preload(repo, JOBS_PER_RUN, mode);
                        BenchSupport.logRun(0, 1, "warm-up");
                        runOne(repo, workers, mode);

                        // Runs mesurés
                        double[] tps = new double[repeats];
                        for (int r = 0; r < repeats; r++) {
                            BenchSupport.resetCollection(db, repo);
                            preload(repo, JOBS_PER_RUN, mode);
                            BenchSupport.logRun(r, repeats, "run");
                            tps[r] = runOne(repo, workers, mode).throughput();
                        }
                        throughputs[ti][wi][mi] = BenchSupport.median(tps);
                        BenchSupport.pauseBetweenSteps("tickets=" + tickets + " " + mode + " " + workers + "w");
                    }
                }
            }
        } finally {
            // Rétablir les tickets d'origine
            setTickets(db, origTickets > 0 ? origTickets : 128);
            System.out.printf("[Bench15] Tickets restaurés : %d%n", origTickets);
        }

        // ─── Markdown ────────────────────────────────────────────────────────
        for (Mode mode : Mode.values()) {
            int mi = mode.ordinal();
            md.append("### Mode `").append(mode.name()).append("` — Débit (msg/s)\n\n");
            md.append("| Tickets\\Workers |");
            for (int w : WORKER_COUNTS) md.append(" ").append(w).append("w |");
            md.append("\n|---|");
            for (int ignored : WORKER_COUNTS) md.append("---:|");
            md.append("\n");
            for (int ti = 0; ti < TICKET_VALUES.length; ti++) {
                md.append("| ").append(TICKET_VALUES[ti]);
                if (TICKET_VALUES[ti] == 128) md.append(" *(défaut)*");
                md.append(" |");
                for (int wi = 0; wi < WORKER_COUNTS.length; wi++) {
                    md.append(String.format(" %.0f |", throughputs[ti][wi][mi]));
                }
                md.append("\n");
            }
            md.append("\n");
        }

        // ─── JSON ─────────────────────────────────────────────────────────────
        List<Map<String, Object>> series = new ArrayList<>();
        for (int ti = 0; ti < TICKET_VALUES.length; ti++) {
            for (int wi = 0; wi < WORKER_COUNTS.length; wi++) {
                Map<String, Object> row = new LinkedHashMap<>();
                row.put("tickets",        TICKET_VALUES[ti]);
                row.put("workers",        WORKER_COUNTS[wi]);
                row.put("job_duration_ms", JOB_DURATION_MS);
                Map<String, Object> th = new LinkedHashMap<>();
                for (Mode mode : Mode.values()) {
                    th.put(mode.name(), throughputs[ti][wi][mode.ordinal()]);
                }
                row.put("throughput_msg_s", th);
                series.add(row);
            }
        }

        Map<String, Object> params = new LinkedHashMap<>();
        params.put("ticket_values",    intList(TICKET_VALUES));
        params.put("worker_counts",    intList(WORKER_COUNTS));
        params.put("buckets_k",        BUCKETS_K);
        params.put("job_duration_ms",  JOB_DURATION_MS);
        params.put("jobs_per_run",     JOBS_PER_RUN);
        params.put("run_seconds",      RUN_SECONDS);

        return BenchResult.of(md.toString(),
            "name",   "WT ticket sweep (wiredTigerConcurrentWriteTransactions × workers × mode)",
            "params", params,
            "series", series);
    }

    // ─── Helpers ──────────────────────────────────────────────────────────────

    private static void setTickets(MongoDatabase db, int tickets) {
        try {
            MongoDatabase admin = db.withCodecRegistry(db.getCodecRegistry());
            // setParameter doit être lancé sur admin
            Document result = db.runCommand(
                new Document("setParameter", 1)
                    .append("wiredTigerConcurrentWriteTransactions", tickets));
            System.out.printf("    → wiredTigerConcurrentWriteTransactions = %d (ok=%s)%n",
                tickets, result.get("ok"));
        } catch (Exception e) {
            System.err.println("    ⚠️  setTickets failed: " + e.getMessage());
        }
    }

    private static int readCurrentTickets(MongoDatabase db) {
        try {
            Document status = db.runCommand(new Document("serverStatus", 1));
            Document wt = status.get("wiredTiger", Document.class);
            if (wt == null) return 128;
            Document concurrent = wt.get("concurrentTransactions", Document.class);
            if (concurrent == null) return 128;
            Document write = concurrent.get("write", Document.class);
            if (write == null) return 128;
            Number out = (Number) write.get("out");
            Number totalTickets = (Number) write.get("totalTickets");
            return totalTickets != null ? totalTickets.intValue() : 128;
        } catch (Exception e) { return 128; }
    }

    private static RunResult runOne(JobRepository repo, int workerCount, Mode mode) throws Exception {
        AtomicInteger processed = new AtomicInteger();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(RUN_SECONDS);
        ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor();
        long start = System.nanoTime();

        for (int i = 0; i < workerCount; i++) {
            final String workerId = "ts-" + i;
            pool.submit(() -> {
                int emptyStreak = 0;
                while (System.nanoTime() < deadline) {
                    var locked = (mode == Mode.BUCKETED)
                        ? repo.lockNextBucketed(workerId, Instant.now(),
                            ThreadLocalRandom.current().nextInt(BUCKETS_K))
                        : repo.lockNext(workerId, Instant.now());
                    if (locked.isEmpty()) {
                        if (++emptyStreak >= 100) return;
                        try { Thread.sleep(2); } catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
                        continue;
                    }
                    emptyStreak = 0;
                    try { Thread.sleep(JOB_DURATION_MS); } catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
                    repo.markDone(locked.get().id(), Instant.now());
                    processed.incrementAndGet();
                }
            });
        }
        pool.shutdown();
        pool.awaitTermination(RUN_SECONDS + 30L, TimeUnit.SECONDS);
        double throughput = processed.get() / ((System.nanoTime() - start) / 1e9);
        return new RunResult(throughput, processed.get());
    }

    private static void preload(JobRepository repo, int n, Mode mode) {
        repo.collection().deleteMany(new Document());
        if (mode == Mode.BUCKETED) BenchSupport.preloadWithBuckets(repo, n, BUCKETS_K);
        else BenchSupport.preload(repo, n);
    }

    private static List<Integer> intList(int[] arr) {
        List<Integer> l = new ArrayList<>();
        for (int v : arr) l.add(v);
        return l;
    }

    private record RunResult(double throughput, int processed) {}
}
