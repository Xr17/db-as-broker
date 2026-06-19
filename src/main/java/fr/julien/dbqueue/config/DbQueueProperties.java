package fr.julien.dbqueue.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "dbqueue")
public record DbQueueProperties(
    Mongo mongo,
    Workers workers,
    Job job,
    Reaper reaper,
    Simulation simulation
) {
    public record Mongo(String uri, String database) {}

    public record Workers(int count, long pollIntervalMs, long pollBackoffMaxMs) {}

    public record Job(int visibilityTimeoutSeconds, int maxRetries, long retryBaseDelayMs) {}

    public record Reaper(int intervalSeconds) {}

    public record Simulation(long processingTimeMinMs, long processingTimeMaxMs, double failureRate) {}
}
