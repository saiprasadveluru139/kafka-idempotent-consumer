package io.kafka.idempotentconsumer.processing;
import io.kafka.idempotentconsumer.*;
import io.kafka.idempotentconsumer.store.*;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.*;
import java.sql.*;
import java.util.*; import java.util.concurrent.*; import java.util.concurrent.atomic.*;
import static org.junit.jupiter.api.Assertions.*;
class IdempotentRecordProcessorTest {
    JdbcDataSource dataSource; JdbcProcessedEventClaimStore claimStore; AtomicInteger effectCount; InMemoryOffsetCommitter offsetCommitter; IdempotentRecordProcessor processor;
    @BeforeEach void setUp() throws Exception {
        dataSource = TestDatabaseSupport.createFreshDataSource();
        claimStore = TestDatabaseSupport.createClaimStore(dataSource, "processed_events");
        // business effects table in same database, written via same connection -> proves same-transaction behaviour
        try(Connection c=dataSource.getConnection(); Statement s=c.createStatement()){ s.execute("CREATE TABLE order_effects (order_id VARCHAR(255), amount INT)"); }
        effectCount = new AtomicInteger(); offsetCommitter = new InMemoryOffsetCommitter();
        RecordEffectHandler handler = (record, connection) -> { effectCount.incrementAndGet(); try(PreparedStatement ps=connection.prepareStatement("INSERT INTO order_effects VALUES (?,?)")){ ps.setString(1, record.recordKey()); ps.setInt(2,42); ps.executeUpdate(); } };
        processor = new IdempotentRecordProcessor(dataSource, claimStore, "orders-handler", new ProducerEventIdHeaderKeyStrategy(), handler, offsetCommitter);
    }
    ConsumedRecord record(String eventId){ return ConsumedRecord.of("orders","order-1","{}", Map.of("event-id",eventId)); }
    @Test void firstPollAppliesEffectOnce() throws Exception {
        assertEquals(RecordProcessingOutcome.APPLIED, processor.processRecord(record("event-1")));
        assertEquals(1, effectCount.get()); assertEquals(1, offsetCommitter.committedCount()); assertTrue(claimStore.hasClaim("orders-handler","event-1"));
    }
    @Test void secondPollDuplicateIsSkippedButOffsetStillCommits() throws Exception {
        processor.processRecord(record("event-1"));
        assertEquals(RecordProcessingOutcome.SKIPPED_AS_DUPLICATE, processor.processRecord(record("event-1")));
        assertEquals(1, effectCount.get()); assertEquals(2, offsetCommitter.committedCount());
    }
    @Test void concurrentConsumersRacingSameEventApplyExactlyOnce() throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(2); CountDownLatch start=new CountDownLatch(1);
        var futures = new ArrayList<Future<RecordProcessingOutcome>>();
        for(int i=0;i<2;i++) futures.add(executor.submit(() -> { start.await(); return processor.processRecord(record("event-race")); }));
        start.countDown(); List<RecordProcessingOutcome> outcomes=new ArrayList<>(); for(var f:futures) outcomes.add(f.get(10,TimeUnit.SECONDS)); executor.shutdown();
        assertEquals(1, effectCount.get());
        assertEquals(1, outcomes.stream().filter(o->o==RecordProcessingOutcome.APPLIED).count());
        assertEquals(1, outcomes.stream().filter(o->o==RecordProcessingOutcome.SKIPPED_AS_DUPLICATE).count());
    }
    @Test void effectFailureRollsBackClaimSoRedeliveryApplies() throws Exception {
        AtomicBoolean shouldFail=new AtomicBoolean(true);
        RecordEffectHandler flaky=(r,c)->{ if(shouldFail.get()) throw new RuntimeException("business rule failed"); effectCount.incrementAndGet(); };
        var flakyProcessor=new IdempotentRecordProcessor(dataSource, claimStore, "orders-handler", new ProducerEventIdHeaderKeyStrategy(), flaky, offsetCommitter);
        assertThrows(RuntimeException.class, ()->flakyProcessor.processRecord(record("event-flaky")));
        assertFalse(claimStore.hasClaim("orders-handler","event-flaky")); assertEquals(0, offsetCommitter.committedCount());
        shouldFail.set(false);
        assertEquals(RecordProcessingOutcome.APPLIED, flakyProcessor.processRecord(record("event-flaky")));
        assertEquals(1, effectCount.get());
    }
    @Test void crashBeforeCommitLeavesNoClaimAndNoEffect() throws Exception {
        // Simulates crash before commit: handler writes then throws, transaction rolls back both claim and effect row.
        RecordEffectHandler crashing=(r,c)->{ try(PreparedStatement ps=c.prepareStatement("INSERT INTO order_effects VALUES (?,?)")){ ps.setString(1,"order-1"); ps.setInt(2,99); ps.executeUpdate(); } throw new RuntimeException("simulated crash before commit"); };
        var crashingProcessor=new IdempotentRecordProcessor(dataSource, claimStore, "orders-handler", new ProducerEventIdHeaderKeyStrategy(), crashing, offsetCommitter);
        assertThrows(RuntimeException.class, ()->crashingProcessor.processRecord(record("event-crash")));
        assertFalse(claimStore.hasClaim("orders-handler","event-crash"));
        try(Connection c=dataSource.getConnection(); Statement s=c.createStatement(); ResultSet rs=s.executeQuery("SELECT COUNT(*) FROM order_effects")){ rs.next(); assertEquals(0, rs.getLong(1)); }
        // Redelivery reprocesses cleanly
        assertEquals(RecordProcessingOutcome.APPLIED, processor.processRecord(record("event-crash")));
    }
    @Test void differentConsumerIdentifiersHaveSeparateClaims() throws Exception {
        var other=new IdempotentRecordProcessor(dataSource, claimStore, "payments-handler", new ProducerEventIdHeaderKeyStrategy(), (r,c)->effectCount.incrementAndGet(), offsetCommitter);
        processor.processRecord(record("event-1")); other.processRecord(record("event-1"));
        assertEquals(2, effectCount.get());
    }
    @Test void otherSqlErrorsAreNotTreatedAsDuplicates() throws Exception {
        // Claim against a missing table must propagate, not be swallowed as "already processed"
        var brokenStore=new JdbcProcessedEventClaimStore(dataSource, "missing_table");
        var broken=new IdempotentRecordProcessor(dataSource, brokenStore, "orders-handler", new ProducerEventIdHeaderKeyStrategy(), (r,c)->effectCount.incrementAndGet(), offsetCommitter);
        assertThrows(Exception.class, ()->broken.processRecord(record("event-x")));
        assertEquals(0, effectCount.get());
    }
}
