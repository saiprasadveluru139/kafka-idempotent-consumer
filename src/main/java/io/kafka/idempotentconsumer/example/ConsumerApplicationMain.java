package io.kafka.idempotentconsumer.example;
import io.kafka.idempotentconsumer.config.*;
import io.kafka.idempotentconsumer.consumer.KafkaConsumerRunner;
import io.kafka.idempotentconsumer.processing.*;
import io.kafka.idempotentconsumer.store.*;
import java.util.List;
/** Runnable consumer service, configured entirely by environment variables (prefix KIC_). Run one instance per profile; an umbrella demo can run profile A and profile B as two services.
 * Required env: KIC_BOOTSTRAP_SERVERS, KIC_JDBC_URL, KIC_JDBC_USERNAME, KIC_JDBC_PASSWORD. Optional: KIC_PROFILE_NAME, KIC_LOCAL_CLUSTER_ALIAS, KIC_REMOTE_CLUSTER_ALIAS, KIC_GROUP_ID, KIC_CONSUMER_ID, KIC_CLAIM_TABLE, KIC_TABLE_MODE, KIC_KEY_STRATEGY, KIC_RETENTION_DAYS, KIC_STREAMS (comma-separated, default orders), KIC_RECONCILIATION_OUTCOME_ENABLED (default true: each applied effect also records its row in the reconciliation inbox table, in the claim transaction), KIC_RECONCILIATION_OUTCOME_TABLE (default reconciliation_event_outcomes). */
public class ConsumerApplicationMain {
    public static void main(String[] args) throws Exception {
        ConsumerProfileConfiguration profile = ConsumerProfileConfiguration.fromEnvironment("KIC");
        SimpleDriverManagerDataSource dataSource = new SimpleDriverManagerDataSource(profile.databaseJdbcUrl(), profile.databaseUsername(), profile.databasePassword());
        JdbcProcessedEventClaimStore claimStore = new JdbcProcessedEventClaimStore(dataSource, profile.claimTableName());
        claimStore.createClaimTableIfMissing();
        new StrategyMatrixSelfCheck().buildReport(List.of(new PerClusterStrategyConfiguration(profile.localClusterAlias(), profile.bootstrapServers(), profile.idempotencyKeyStrategyName(), profile.claimRetentionDuration(), profile.claimTableName(), profile.tableSharingMode())));
        RecordEffectHandler loggingHandler = (record, connection) -> System.out.println("Applied effect for record key=" + record.recordKey() + " topic=" + record.topicName());
        ProducerEventIdHeaderKeyStrategy keyStrategy = new ProducerEventIdHeaderKeyStrategy();
        RecordEffectHandler effectHandler = loggingHandler;
        if (profile.reconciliationOutcomeRecordingEnabled()) {
            // Record every applied effect in the reconciliation inbox table, in the same transaction as the claim,
            // so the reconciliation engine can see what this consumer applied. Duplicates never reach the handler.
            ReconciliationOutcomeEffectHandler outcomeHandler = new ReconciliationOutcomeEffectHandler(loggingHandler, keyStrategy, profile.reconciliationOutcomeTableName());
            outcomeHandler.createOutcomeTableIfMissing(dataSource);
            effectHandler = outcomeHandler;
        }
        // The Kafka offset committer is wired inside the runner; for startup we use a placeholder that the runner replaces in a full deployment.
        // In this demo main the processor is constructed with the runner's committer via a delegating committer:
        DelegatingOffsetCommitter delegating = new DelegatingOffsetCommitter();
        IdempotentRecordProcessor processor = new IdempotentRecordProcessor(dataSource, claimStore, profile.consumerIdentifier(), keyStrategy, effectHandler, delegating);
        List<String> streams = List.of(System.getenv().getOrDefault("KIC_STREAMS","orders").split(","));
        KafkaConsumerRunner runner = new KafkaConsumerRunner(profile, processor, streams);
        delegating.setDelegate(runner.buildKafkaOffsetCommitter());
        Runtime.getRuntime().addShutdownHook(new Thread(runner::stop));
        System.out.println("Starting profile " + profile.profileName() + " on " + profile.bootstrapServers() + " streams=" + streams);
        runner.run();
    }
    static class DelegatingOffsetCommitter implements OffsetCommitter {
        private volatile OffsetCommitter delegate;
        void setDelegate(OffsetCommitter d){ this.delegate=d; }
        @Override public void commitOffsetAfterProcessing(io.kafka.idempotentconsumer.ConsumedRecord r){ OffsetCommitter d=delegate; if(d!=null) d.commitOffsetAfterProcessing(r); }
    }
}
