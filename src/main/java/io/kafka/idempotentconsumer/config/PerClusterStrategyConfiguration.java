package io.kafka.idempotentconsumer.config;
import java.time.Duration;
public record PerClusterStrategyConfiguration(String clusterAlias, String bootstrapServers, String idempotencyKeyStrategyName,
        Duration claimRetentionDuration, String claimTableName, TableSharingMode tableSharingMode) {}
