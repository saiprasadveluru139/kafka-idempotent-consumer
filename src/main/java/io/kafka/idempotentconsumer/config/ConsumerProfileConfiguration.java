package io.kafka.idempotentconsumer.config;
import java.time.Duration;
public record ConsumerProfileConfiguration(String profileName, String localClusterAlias, String remoteClusterAlias,
        String bootstrapServers, String consumerGroupIdentifier, String consumerIdentifier,
        String databaseJdbcUrl, String databaseUsername, String databasePassword,
        String claimTableName, TableSharingMode tableSharingMode, String idempotencyKeyStrategyName, Duration claimRetentionDuration,
        boolean reconciliationOutcomeRecordingEnabled, String reconciliationOutcomeTableName) {
    public static ConsumerProfileConfiguration profileA() {
        return new ConsumerProfileConfiguration("profile-a","cluster-a","cluster-b","localhost:9092","orders-consumer-group","orders-handler",
            "jdbc:h2:mem:profile-a","sa","","processed_events_cluster_a",TableSharingMode.SEPARATE_TABLES,"producer-event-id-header",Duration.ofDays(30),
            true,"reconciliation_event_outcomes");
    }
    public static ConsumerProfileConfiguration profileB() {
        return new ConsumerProfileConfiguration("profile-b","cluster-b","cluster-a","localhost:9093","orders-consumer-group","orders-handler",
            "jdbc:h2:mem:profile-b","sa","","processed_events_cluster_b",TableSharingMode.SEPARATE_TABLES,"producer-event-id-header",Duration.ofDays(30),
            true,"reconciliation_event_outcomes");
    }
    public static ConsumerProfileConfiguration fromEnvironment(String prefix) {
        return new ConsumerProfileConfiguration(
            System.getenv().getOrDefault(prefix+"_PROFILE_NAME","profile-a"),
            System.getenv().getOrDefault(prefix+"_LOCAL_CLUSTER_ALIAS","cluster-a"),
            System.getenv().getOrDefault(prefix+"_REMOTE_CLUSTER_ALIAS","cluster-b"),
            System.getenv().getOrDefault(prefix+"_BOOTSTRAP_SERVERS","localhost:9092"),
            System.getenv().getOrDefault(prefix+"_GROUP_ID","orders-consumer-group"),
            System.getenv().getOrDefault(prefix+"_CONSUMER_ID","orders-handler"),
            System.getenv().getOrDefault(prefix+"_JDBC_URL","jdbc:h2:mem:default"),
            System.getenv().getOrDefault(prefix+"_JDBC_USERNAME","sa"),
            System.getenv().getOrDefault(prefix+"_JDBC_PASSWORD",""),
            System.getenv().getOrDefault(prefix+"_CLAIM_TABLE","processed_events"),
            TableSharingMode.valueOf(System.getenv().getOrDefault(prefix+"_TABLE_MODE","SEPARATE_TABLES")),
            System.getenv().getOrDefault(prefix+"_KEY_STRATEGY","producer-event-id-header"),
            Duration.ofDays(Long.parseLong(System.getenv().getOrDefault(prefix+"_RETENTION_DAYS","30"))),
            Boolean.parseBoolean(System.getenv().getOrDefault(prefix+"_RECONCILIATION_OUTCOME_ENABLED","true")),
            System.getenv().getOrDefault(prefix+"_RECONCILIATION_OUTCOME_TABLE","reconciliation_event_outcomes"));
    }
}
