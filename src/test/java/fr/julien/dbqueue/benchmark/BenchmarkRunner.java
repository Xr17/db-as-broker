package fr.julien.dbqueue.benchmark;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import fr.julien.dbqueue.core.JobRepository;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.utility.DockerImageName;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.LocalDateTime;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Lance les benchmarks dans un Testcontainer Mongo unique, et produit deux
 * rapports dans {@code talk-assets/benchmarks/} :
 * <ul>
 *   <li>{@code results-<suffix>.md} : rapport markdown lisible humain (avec
 *       les charts Mermaid embarqués).</li>
 *   <li>{@code results-<suffix>.json} : données structurées pour réutilisation
 *       (Jupyter, Observable, Chart.js, etc.).</li>
 * </ul>
 *
 * <p>Exécution :
 * <pre>{@code
 *   mvn test-compile
 *   mvn exec:java -Dexec.mainClass=fr.julien.dbqueue.benchmark.BenchmarkRunner \
 *                 -Dexec.classpathScope=test
 * }</pre>
 *
 * <p>Args (positionnels) pour cibler un sous-ensemble : throughput, contention,
 * dualwrite, unique, large, contention-metrics, sort-cost, duration-sweep,
 * polling-modes, bucket-sweep.
 */
public final class BenchmarkRunner {

    public static void main(String[] args) throws Exception {
        Map<String, String> selected = parseArgs(args);

        String externalUri = System.getenv("DBQUEUE_TEST_MONGO_URI");
        MongoDBContainer mongo = null;
        String uri;
        if (externalUri != null && !externalUri.isBlank()) {
            uri = externalUri;
            System.out.println("=== Using external Mongo: " + redact(uri) + " ===");
        } else {
            mongo = new MongoDBContainer(DockerImageName.parse("mongo:7"));
            mongo.start();
            uri = mongo.getReplicaSetUrl();
            System.out.println("=== Started Testcontainer Mongo: " + redact(uri) + " ===");
        }
        try (MongoClient client = MongoClients.create(uri)) {
            MongoDatabase db = client.getDatabase("dbqueue-bench");
            JobRepository repo = new JobRepository(db);
            repo.ensureIndexes();

            // Ordonnée par bench identifier (slug) → BenchResult
            Map<String, BenchEntry> reports = new LinkedHashMap<>();

            if (selected.isEmpty() || selected.containsKey("throughput")) {
                reports.put("bench-1-throughput",
                    new BenchEntry("Bench 1 — Throughput by workers", ThroughputBench.run(client, db)));
                cleanup(db);
            }
            if (selected.containsKey("throughput-scaling")) {
                reports.put("bench-1b-throughput-scaling",
                    new BenchEntry("Bench 1b — Throughput scaling (no-bucket vs bucketed K=32, up to 300w)",
                        ThroughputScalingBench.run(client, db)));
                cleanup(db);
            }
            if (selected.containsKey("contention-bucket")) {
                reports.put("bench-6b-contention-bucket",
                    new BenchEntry("Bench 6b — Contention WT : sans bucket vs avec bucket",
                        ContentionMetricsBucketBench.run(client, db)));
                cleanup(db);
            }
            if (selected.containsKey("duration-scaling")) {
                reports.put("bench-13-duration-scaling",
                    new BenchEntry("Bench 13 — Duration × Workers scaling (SORTED, sans bucket)",
                        DurationScalingBench.run(client, db)));
                cleanup(db);
            }
            if (selected.containsKey("horizontal-scaling")) {
                reports.put("bench-21-horizontal-scaling",
                    new BenchEntry("Bench 21 — Horizontal scaling 1 vs 2 mongods",
                        HorizontalScalingBench.run(client, db)));
                cleanup(db);
            }
            if (selected.containsKey("atlas-high-load")) {
                reports.put("bench-22-atlas-high-load",
                    new BenchEntry("Bench 22 — Atlas high-load BUCKETED K=32 (job 50ms, 100/200/500/1000w)",
                        AtlasHighLoadBench.run(client, db)));
                cleanup(db);
            }
            if (selected.containsKey("atlas-metrics")) {
                reports.put("bench-23-atlas-metrics",
                    new BenchEntry("Bench 23 — Atlas metrics serverStatus sampling (BUCKETED 500w × 50ms × 30s)",
                        AtlasMetricsBench.run(client, db)));
                cleanup(db);
            }
            if (selected.containsKey("cpu-limit")) {
                reports.put("bench-20-cpu-limit",
                    new BenchEntry("Bench 20 — CPU limit sweep mongod container",
                        CpuLimitBench.run(client, db)));
                cleanup(db);
            }
            if (selected.containsKey("process-split")) {
                reports.put("bench-19-process-split",
                    new BenchEntry("Bench 19 — Process CPU split mongod vs JVM",
                        ProcessSplitBench.run(client, db)));
                cleanup(db);
            }
            if (selected.containsKey("write-concern")) {
                reports.put("bench-18-write-concern",
                    new BenchEntry("Bench 18 — Write concern + journal sweep",
                        WriteConcernBench.run(client, db)));
                cleanup(db);
            }
            if (selected.containsKey("pool-size")) {
                reports.put("bench-17-pool-size",
                    new BenchEntry("Bench 17 — MongoDB connection pool sweep",
                        PoolSizeBench.run(client, db)));
                cleanup(db);
            }
            if (selected.containsKey("resource-monitor")) {
                reports.put("bench-16-resource-monitor",
                    new BenchEntry("Bench 16 — Resource monitor (CPU + RAM SORTED vs BUCKETED)",
                        ResourceMonitorBench.run(client, db)));
                cleanup(db);
            }
            if (selected.containsKey("ticket-sweep")) {
                reports.put("bench-15-ticket-sweep",
                    new BenchEntry("Bench 15 — WT ticket sweep (wiredTigerConcurrentWriteTransactions)",
                        TicketSweepBench.run(client, db)));
                cleanup(db);
            }
            if (selected.containsKey("worker-scaling")) {
                reports.put("bench-14-worker-scaling",
                    new BenchEntry("Bench 14 — Worker scaling SORTED vs BUCKETED K=32 (job 50ms)",
                        WorkerScalingBench.run(client, db)));
                cleanup(db);
            }
            if (selected.containsKey("mongo-stats")) {
                reports.put("bench-12-mongo-stats-extreme",
                    new BenchEntry("Bench 12 — Mongo stats sous le capot à workers extrêmes",
                        MongoStatsScalingBench.run(client, db)));
                cleanup(db);
            }
            if (selected.isEmpty() || selected.containsKey("contention")) {
                reports.put("bench-2-contention-knee",
                    new BenchEntry("Bench 2 — Contention knee", ContentionBench.run(client, db)));
                cleanup(db);
            }
            if (selected.isEmpty() || selected.containsKey("dualwrite")) {
                reports.put("bench-3-dualwrite-cost",
                    new BenchEntry("Bench 3 — Dual-write cost", DualWriteCostBench.run(client, db)));
                cleanup(db);
            }
            if (selected.isEmpty() || selected.containsKey("unique")) {
                reports.put("bench-4-unique-index",
                    new BenchEntry("Bench 4 — Unique index under contention", UniqueIndexBench.run(client, db)));
                cleanup(db);
            }
            if (selected.isEmpty() || selected.containsKey("large")) {
                reports.put("bench-5-large-table",
                    new BenchEntry("Bench 5 — Large-table polling", LargeTableBench.run(client, db)));
                cleanup(db);
            }
            if (selected.isEmpty() || selected.containsKey("contention-metrics")) {
                reports.put("bench-6-contention-wt",
                    new BenchEntry("Bench 6 — Contention metrics (writeConflicts WT + empty races)",
                        ContentionMetricsBench.run(client, db)));
                cleanup(db);
            }
            if (selected.isEmpty() || selected.containsKey("sort-cost")) {
                reports.put("bench-7-sort-cost",
                    new BenchEntry("Bench 7 — Sort cost : sorted vs unsorted polling",
                        SortedVsUnsortedBench.run(client, db)));
                cleanup(db);
            }
            if (selected.isEmpty() || selected.containsKey("duration-sweep")) {
                reports.put("bench-8-duration-sweep",
                    new BenchEntry("Bench 8 — Job duration sweep (workers × duration matrix)",
                        JobDurationSweepBench.run(client, db)));
                cleanup(db);
            }
            if (selected.isEmpty() || selected.containsKey("polling-modes")) {
                reports.put("bench-9-polling-modes",
                    new BenchEntry("Bench 9 — Polling modes (SORTED / BATCH / RESERVED / BUCKETED)",
                        PollingModesBench.run(client, db)));
                cleanup(db);
            }
            if (selected.isEmpty() || selected.containsKey("bucket-sweep")) {
                reports.put("bench-10-bucket-sweep",
                    new BenchEntry("Bench 10 — Bucket sweep (K ∈ {4, 16, 32, 64, 128})",
                        BucketSweepBench.run(client, db)));
                cleanup(db);
            }
            if (selected.isEmpty() || selected.containsKey("bucketed-efficiency")) {
                reports.put("bench-11-bucketed-efficiency",
                    new BenchEntry("Bench 11 — Bucketed efficiency (SORTED vs BUCKETED+fallback × workers × duration)",
                        BucketedEfficiencyBench.run(client, db)));
                cleanup(db);
            }
            if (selected.containsKey("internal-queue")) {
                reports.put("bench-24-internal-queue",
                    new BenchEntry("Bench 24 — Queue interne (1 fetcher centralise Mongo, W workers consomment en mémoire)",
                        InternalQueueBench.run(client, db)));
                cleanup(db);
            }

            writeReports(reports);
        } finally {
            if (mongo != null) mongo.stop();
        }
    }

    private record BenchEntry(String mdTitle, BenchResult result) {}

    private static Map<String, String> parseArgs(String[] args) {
        Map<String, String> map = new LinkedHashMap<>();
        for (String arg : args) map.put(arg, "1");
        return map;
    }

    private static void cleanup(MongoDatabase db) {
        db.getCollection(JobRepository.COLLECTION).deleteMany(new org.bson.Document());
        db.getCollection("orders").deleteMany(new org.bson.Document());
    }

    private static void writeReports(Map<String, BenchEntry> reports) throws IOException {
        Path outDir = Paths.get("talk-assets", "benchmarks");
        Files.createDirectories(outDir);
        String suffix = System.getProperty("bench.suffix", System.getenv("BENCH_SUFFIX"));
        if (suffix == null || suffix.isBlank()) suffix = "latest";
        LocalDateTime now = LocalDateTime.now();
        String timestamp = now.toString().replace(":", "-");

        // ─── Markdown (lisible humain) ────────────────────────────────────────
        Path mdTimestamped = outDir.resolve("results-" + timestamp + ".md");
        Path mdNamed = outDir.resolve("results-" + suffix + ".md");
        StringBuilder sb = new StringBuilder();
        sb.append("# Benchmarks — db-queue-poc (").append(suffix).append(")\n\n");
        sb.append("_Généré le ").append(now).append("_\n\n");
        sb.append("Machine : ").append(System.getProperty("os.name")).append(" / ")
            .append(Runtime.getRuntime().availableProcessors()).append(" CPU / ")
            .append(Runtime.getRuntime().maxMemory() / (1024 * 1024)).append(" MB heap\n\n");
        for (var entry : reports.entrySet()) {
            sb.append("## ").append(entry.getValue().mdTitle()).append("\n\n");
            sb.append(entry.getValue().result().markdown()).append("\n\n");
        }
        Files.writeString(mdTimestamped, sb.toString());
        Files.writeString(mdNamed, sb.toString());
        System.out.println("=== Markdown report written: " + mdNamed.toAbsolutePath() + " ===");

        // ─── JSON (data structurée) ──────────────────────────────────────────
        Path jsonNamed = outDir.resolve("results-" + suffix + ".json");
        Map<String, Object> jsonRoot = new LinkedHashMap<>();
        jsonRoot.put("schema_version", "1.0");
        Map<String, Object> metadata = new LinkedHashMap<>();
        metadata.put("generated_at", now.toString());
        metadata.put("suffix", suffix);
        metadata.put("machine", System.getProperty("os.name") + " / "
            + Runtime.getRuntime().availableProcessors() + " CPU / "
            + (Runtime.getRuntime().maxMemory() / (1024 * 1024)) + " MB heap");
        metadata.put("bench_config", Map.of(
            "repeats", BenchSupport.repeats(),
            "warmup_seconds", BenchSupport.warmupSeconds(),
            "pause_seconds", BenchSupport.pauseSeconds()
        ));
        jsonRoot.put("metadata", metadata);

        Map<String, Object> benchmarks = new LinkedHashMap<>();
        for (var entry : reports.entrySet()) {
            Map<String, Object> data = entry.getValue().result().data();
            if (data != null && !data.isEmpty()) {
                benchmarks.put(entry.getKey(), data);
            }
        }
        jsonRoot.put("benchmarks", benchmarks);

        ObjectMapper mapper = new ObjectMapper();
        mapper.enable(SerializationFeature.INDENT_OUTPUT);
        Files.writeString(jsonNamed, mapper.writeValueAsString(jsonRoot) + "\n");
        System.out.println("=== JSON data written: " + jsonNamed.toAbsolutePath() + " ===");

        System.out.println(sb);
    }

    /** Masque user:password dans une URI mongodb(+srv) pour les logs. */
    private static String redact(String uri) {
        if (uri == null) return null;
        return uri.replaceAll("(mongodb(?:\\+srv)?://)[^@/]+@", "$1***@");
    }
}
