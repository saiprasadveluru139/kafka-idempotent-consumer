package io.kafka.idempotentconsumer.processing;
import io.kafka.idempotentconsumer.*;
import io.kafka.idempotentconsumer.store.*;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.*;
import java.sql.*;
import java.util.Map;
import java.util.concurrent.atomic.*;
import static org.junit.jupiter.api.Assertions.*;
/**
 * The reconciliation outcome handler: every applied effect must leave exactly
 * one APPLIED row in reconciliation_event_outcomes (the inbox table the
 * reconciliation engine reads), a duplicate-skipped delivery must leave none,
 * and the row must live and die with the claim transaction.
 */
class ReconciliationOutcomeEffectHandlerTest {
    JdbcDataSource dataSource; JdbcProcessedEventClaimStore claimStore; AtomicInteger effectCount; InMemoryOffsetCommitter offsetCommitter;
    ReconciliationOutcomeEffectHandler outcomeHandler; IdempotentRecordProcessor processor;
    @BeforeEach void setUp() throws Exception {
        dataSource = TestDatabaseSupport.createFreshDataSource();
        claimStore = TestDatabaseSupport.createClaimStore(dataSource, "processed_events");
        effectCount = new AtomicInteger(); offsetCommitter = new InMemoryOffsetCommitter();
        RecordEffectHandler countingDelegate = (record, connection) -> effectCount.incrementAndGet();
        outcomeHandler = new ReconciliationOutcomeEffectHandler(countingDelegate, new ProducerEventIdHeaderKeyStrategy());
        outcomeHandler.createOutcomeTableIfMissing(dataSource);
        processor = new IdempotentRecordProcessor(dataSource, claimStore, "orders-handler", new ProducerEventIdHeaderKeyStrategy(), outcomeHandler, offsetCommitter);
    }
    ConsumedRecord record(String eventId, String groupKey){ return ConsumedRecord.of("transactions", groupKey, "{}", Map.of("event-id", eventId)); }
    int outcomeRowCount() throws Exception {
        try(Connection c=dataSource.getConnection(); Statement s=c.createStatement(); ResultSet rs=s.executeQuery("SELECT COUNT(*) FROM reconciliation_event_outcomes")){ rs.next(); return rs.getInt(1); }
    }
    int processingCountFor(String eventId) throws Exception {
        try(Connection c=dataSource.getConnection(); PreparedStatement s=c.prepareStatement("SELECT processing_count FROM reconciliation_event_outcomes WHERE event_id=?")){ s.setString(1,eventId); try(ResultSet rs=s.executeQuery()){ return rs.next() ? rs.getInt(1) : -1; } }
    }
    @Test void appliedEffectWritesExactlyOneOutcomeRow() throws Exception {
        assertEquals(RecordProcessingOutcome.APPLIED, processor.processRecord(record("event-1","account-1")));
        assertEquals(1, outcomeRowCount());
        try(Connection c=dataSource.getConnection(); PreparedStatement s=c.prepareStatement("SELECT group_key, processing_verdict, processing_count, processed_at FROM reconciliation_event_outcomes WHERE event_id=?")){
            s.setString(1,"event-1");
            try(ResultSet rs=s.executeQuery()){
                assertTrue(rs.next());
                assertEquals("account-1", rs.getString(1));
                assertEquals("APPLIED", rs.getString(2));
                assertEquals(1, rs.getInt(3));
                assertNotNull(rs.getTimestamp(4));
            }
        }
    }
    @Test void duplicateDeliveryWritesNoFurtherOutcomeRow() throws Exception {
        processor.processRecord(record("event-1","account-1"));
        assertEquals(RecordProcessingOutcome.SKIPPED_AS_DUPLICATE, processor.processRecord(record("event-1","account-1")));
        assertEquals(1, effectCount.get());
        assertEquals(1, outcomeRowCount());
        assertEquals(1, processingCountFor("event-1"));
    }
    @Test void failedEffectWritesNoOutcomeRowAndRedeliveryRecordsIt() throws Exception {
        AtomicBoolean shouldFail = new AtomicBoolean(true);
        RecordEffectHandler flakyDelegate = (r, c) -> { if (shouldFail.get()) throw new RuntimeException("business rule failed"); effectCount.incrementAndGet(); };
        var flakyHandler = new ReconciliationOutcomeEffectHandler(flakyDelegate, new ProducerEventIdHeaderKeyStrategy());
        var flakyProcessor = new IdempotentRecordProcessor(dataSource, claimStore, "orders-handler", new ProducerEventIdHeaderKeyStrategy(), flakyHandler, offsetCommitter);
        assertThrows(RuntimeException.class, () -> flakyProcessor.processRecord(record("event-flaky","account-9")));
        assertEquals(0, outcomeRowCount());
        assertFalse(claimStore.hasClaim("orders-handler","event-flaky"));
        shouldFail.set(false);
        assertEquals(RecordProcessingOutcome.APPLIED, flakyProcessor.processRecord(record("event-flaky","account-9")));
        assertEquals(1, outcomeRowCount());
        assertEquals(1, processingCountFor("event-flaky"));
    }
    @Test void outcomeInsertFailureRollsBackTheClaim() throws Exception {
        // No outcome table in this database: the outcome insert fails inside the claim transaction,
        // so the claim must roll back too — otherwise the event would be marked processed with no outcome recorded.
        JdbcDataSource bareDataSource = TestDatabaseSupport.createFreshDataSource();
        JdbcProcessedEventClaimStore bareClaimStore = TestDatabaseSupport.createClaimStore(bareDataSource, "processed_events");
        var bareProcessor = new IdempotentRecordProcessor(bareDataSource, bareClaimStore, "orders-handler", new ProducerEventIdHeaderKeyStrategy(), outcomeHandler, offsetCommitter);
        assertThrows(Exception.class, () -> bareProcessor.processRecord(record("event-x","account-1")));
        assertFalse(bareClaimStore.hasClaim("orders-handler","event-x"));
    }
    @Test void distinctEventsWriteDistinctOutcomeRows() throws Exception {
        processor.processRecord(record("event-1","account-1"));
        processor.processRecord(record("event-2","account-2"));
        assertEquals(2, outcomeRowCount());
        assertEquals(1, processingCountFor("event-1"));
        assertEquals(1, processingCountFor("event-2"));
    }
    @Test void reapplicationAfterClaimReapedIncrementsProcessingCount() throws Exception {
        processor.processRecord(record("event-1","account-1"));
        // Simulate the retention reaper removing the claim after its horizon: a redelivery is then a genuine re-application.
        try(Connection c=dataSource.getConnection(); PreparedStatement s=c.prepareStatement("DELETE FROM processed_events WHERE event_id=?")){ s.setString(1,"event-1"); s.executeUpdate(); }
        assertEquals(RecordProcessingOutcome.APPLIED, processor.processRecord(record("event-1","account-1")));
        assertEquals(2, effectCount.get());
        assertEquals(1, outcomeRowCount());
        assertEquals(2, processingCountFor("event-1"));
    }
}
