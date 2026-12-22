package io.kafka.idempotentconsumer.config;
import io.kafka.idempotentconsumer.*; import io.kafka.idempotentconsumer.processing.*; import io.kafka.idempotentconsumer.store.*;
import org.h2.jdbcx.JdbcDataSource; import org.junit.jupiter.api.Test;
import java.time.Duration; import java.util.*; import java.util.concurrent.atomic.*;
import static org.junit.jupiter.api.Assertions.*;
class MultiClusterStrategyTest {
    @Test void separateTablesAllowSameEventToApplyOncePerCluster() throws Exception {
        JdbcDataSource ds=TestDatabaseSupport.createFreshDataSource();
        var storeA=TestDatabaseSupport.createClaimStore(ds,"processed_events_cluster_a");
        var storeB=TestDatabaseSupport.createClaimStore(ds,"processed_events_cluster_b");
        AtomicInteger effects=new AtomicInteger(); InMemoryOffsetCommitter committer=new InMemoryOffsetCommitter();
        RecordEffectHandler h=(r,c)->effects.incrementAndGet();
        var procA=new IdempotentRecordProcessor(ds,storeA,"orders-handler",new ProducerEventIdHeaderKeyStrategy(),h,committer);
        var procB=new IdempotentRecordProcessor(ds,storeB,"orders-handler",new ProducerEventIdHeaderKeyStrategy(),h,committer);
        var record=ConsumedRecord.of("orders","k","{}",Map.of("event-id","event-shared"));
        assertEquals(RecordProcessingOutcome.APPLIED, procA.processRecord(record));
        assertEquals(RecordProcessingOutcome.APPLIED, procB.processRecord(record));
        assertEquals(2, effects.get());
    }
    @Test void sharedTableBlocksSecondClustersApply() throws Exception {
        JdbcDataSource ds=TestDatabaseSupport.createFreshDataSource();
        var shared=TestDatabaseSupport.createClaimStore(ds,"processed_events_shared");
        AtomicInteger effects=new AtomicInteger(); InMemoryOffsetCommitter committer=new InMemoryOffsetCommitter();
        RecordEffectHandler h=(r,c)->effects.incrementAndGet();
        var procA=new IdempotentRecordProcessor(ds,shared,"orders-handler",new ProducerEventIdHeaderKeyStrategy(),h,committer);
        var procB=new IdempotentRecordProcessor(ds,shared,"orders-handler",new ProducerEventIdHeaderKeyStrategy(),h,committer);
        var record=ConsumedRecord.of("orders","k","{}",Map.of("event-id","event-shared"));
        assertEquals(RecordProcessingOutcome.APPLIED, procA.processRecord(record));
        assertEquals(RecordProcessingOutcome.SKIPPED_AS_DUPLICATE, procB.processRecord(record));
        assertEquals(1, effects.get());
    }
    @Test void strategyMatrixSelfCheckReportsEffectiveConfiguration() {
        var report=new StrategyMatrixSelfCheck().buildReport(List.of(
            new PerClusterStrategyConfiguration("cluster-a","localhost:9092","producer-event-id-header",Duration.ofDays(30),"processed_events_cluster_a",TableSharingMode.SEPARATE_TABLES),
            new PerClusterStrategyConfiguration("cluster-b","localhost:9093","producer-event-id-header",Duration.ofDays(30),"processed_events_cluster_b",TableSharingMode.SEPARATE_TABLES)));
        assertEquals(2, report.perClusterStrategies().size()); assertTrue(report.warnings().isEmpty());
        assertTrue(report.toLogLine().contains("cluster-a")); assertTrue(report.toLogLine().contains("cluster-b"));
    }
    @Test void strategyMatrixSelfCheckWarnsOnAsymmetricKeyStrategies() {
        var report=new StrategyMatrixSelfCheck().buildReport(List.of(
            new PerClusterStrategyConfiguration("cluster-a","localhost:9092","producer-event-id-header",Duration.ofDays(30),"t_a",TableSharingMode.SEPARATE_TABLES),
            new PerClusterStrategyConfiguration("cluster-b","localhost:9093","aggregate-id-and-version",Duration.ofDays(7),"t_b",TableSharingMode.SEPARATE_TABLES)));
        assertFalse(report.warnings().isEmpty()); assertTrue(report.warnings().get(0).contains("key strategies"));
    }
    @Test void warmStandbyProfileClaimsButDoesNotApplyNonIdempotentEffect() throws Exception {
        JdbcDataSource ds=TestDatabaseSupport.createFreshDataSource();
        var store=TestDatabaseSupport.createClaimStore(ds,"processed_events");
        AtomicInteger effects=new AtomicInteger(); InMemoryOffsetCommitter committer=new InMemoryOffsetCommitter();
        var standby=new IdempotentRecordProcessor(ds,store,"orders-handler",new ProducerEventIdHeaderKeyStrategy(),(r,c)->effects.incrementAndGet(),committer,StreamApplyMode.APPLY_IN_ONE_REGION,false);
        var outcome=standby.processRecord(ConsumedRecord.of("orders","k","{}",Map.of("event-id","event-standby")));
        assertEquals(RecordProcessingOutcome.SKIPPED_AS_WARM_STANDBY, outcome); assertEquals(0, effects.get()); assertEquals(1, committer.committedCount());
    }
}
