package io.kafka.idempotentconsumer.processing;
import io.kafka.idempotentconsumer.ConsumedRecord;
import io.kafka.idempotentconsumer.store.DuplicateKeyViolationDetector;
import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
/**
 * Effect handler that records the consumer-side outcome of every applied
 * effect in the reconciliation inbox table ({@code reconciliation_event_outcomes}),
 * the table the kafka-event-reconciliation engine reads as proof of what the
 * consumer did with each event. The row is written on the same connection —
 * so in the same transaction — as the idempotency claim and the delegate
 * handler's effect: claim, effect, and outcome commit or roll back together,
 * so the inbox can never claim an application the claim transaction lost.
 *
 * The row's shape is the reconciliation engine's contract: one row per event
 * ID, {@code processing_verdict} {@value #APPLIED_VERDICT} for a successfully
 * applied effect (the value the engine counts as a downstream application),
 * and {@code processing_count} 1. If the event is ever applied again after
 * its claim row has been reaped (so the claim no longer blocks reprocessing),
 * the insert collides with the existing row and the count is incremented
 * instead — the engine reads a count above one as duplicated-in-effect, which
 * is the truth for such a re-application. A delivery the claim rejects as a
 * duplicate never reaches this handler, so duplicates write nothing.
 *
 * The event ID recorded is the idempotency key extracted by the supplied key
 * strategy (the same key the claim was taken under); the group key is the
 * record's Kafka key, which the producer sets to the event's group key.
 */
public class ReconciliationOutcomeEffectHandler implements RecordEffectHandler {
    public static final String DEFAULT_OUTCOME_TABLE_NAME = "reconciliation_event_outcomes";
    /** The processing_verdict value the reconciliation engine counts as a successful downstream application. */
    public static final String APPLIED_VERDICT = "APPLIED";
    private final RecordEffectHandler delegateEffectHandler;
    private final IdempotencyKeyStrategy idempotencyKeyStrategy;
    private final String outcomeTableName;
    public ReconciliationOutcomeEffectHandler(RecordEffectHandler delegateEffectHandler, IdempotencyKeyStrategy idempotencyKeyStrategy) {
        this(delegateEffectHandler, idempotencyKeyStrategy, DEFAULT_OUTCOME_TABLE_NAME);
    }
    public ReconciliationOutcomeEffectHandler(RecordEffectHandler delegateEffectHandler, IdempotencyKeyStrategy idempotencyKeyStrategy, String outcomeTableName) {
        if (!outcomeTableName.matches("[A-Za-z_][A-Za-z0-9_]*")) throw new IllegalArgumentException("Invalid outcome table name: " + outcomeTableName);
        this.delegateEffectHandler = delegateEffectHandler; this.idempotencyKeyStrategy = idempotencyKeyStrategy; this.outcomeTableName = outcomeTableName;
    }
    public String outcomeTableName() { return outcomeTableName; }
    /** Creates the outcome table with the reconciliation engine's reference DDL, if it does not exist yet. */
    public void createOutcomeTableIfMissing(DataSource dataSource) throws SQLException {
        String sql = "CREATE TABLE IF NOT EXISTS " + outcomeTableName + " ("
                + "event_id VARCHAR(200) PRIMARY KEY, "
                + "group_key VARCHAR(200) NOT NULL, "
                + "processed_at TIMESTAMP WITH TIME ZONE, "
                + "processing_verdict VARCHAR(30) NOT NULL, "
                + "processing_count INT NOT NULL DEFAULT 1)";
        try (Connection connection = dataSource.getConnection(); Statement statement = connection.createStatement()) { statement.execute(sql); }
    }
    @Override public void applyEffect(ConsumedRecord consumedRecord, Connection transactionConnection) throws Exception {
        delegateEffectHandler.applyEffect(consumedRecord, transactionConnection);
        String eventIdentifier = idempotencyKeyStrategy.extractIdempotencyKey(consumedRecord);
        // The producer keys records by group key; a keyless record groups under the empty key so its outcome is still recorded and visible to reconciliation rather than lost.
        String groupKey = consumedRecord.recordKey() == null ? "" : consumedRecord.recordKey();
        String insertSql = "INSERT INTO " + outcomeTableName + " (event_id, group_key, processed_at, processing_verdict, processing_count) VALUES (?, ?, CURRENT_TIMESTAMP, ?, 1)";
        try (PreparedStatement statement = transactionConnection.prepareStatement(insertSql)) {
            statement.setString(1, eventIdentifier); statement.setString(2, groupKey); statement.setString(3, APPLIED_VERDICT);
            statement.executeUpdate();
        } catch (SQLException exception) {
            if (!DuplicateKeyViolationDetector.isDuplicateKeyViolation(exception)) throw exception;
            // The event was applied before and its claim has since been reaped: this is a genuine re-application, so count it.
            String updateSql = "UPDATE " + outcomeTableName + " SET processing_count = processing_count + 1, processed_at = CURRENT_TIMESTAMP WHERE event_id = ?";
            try (PreparedStatement statement = transactionConnection.prepareStatement(updateSql)) {
                statement.setString(1, eventIdentifier); statement.executeUpdate();
            }
        }
    }
}
