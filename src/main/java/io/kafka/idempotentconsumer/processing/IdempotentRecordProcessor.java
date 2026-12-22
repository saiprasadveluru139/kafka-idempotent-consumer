package io.kafka.idempotentconsumer.processing;
import io.kafka.idempotentconsumer.ConsumedRecord;
import io.kafka.idempotentconsumer.config.StreamApplyMode;
import io.kafka.idempotentconsumer.store.*;
import javax.sql.DataSource;
import java.sql.Connection;
public class IdempotentRecordProcessor {
    private final DataSource dataSource;
    private final ProcessedEventClaimStore claimStore;
    private final String consumerIdentifier;
    private final IdempotencyKeyStrategy idempotencyKeyStrategy;
    private final RecordEffectHandler recordEffectHandler;
    private final OffsetCommitter offsetCommitter;
    private final StreamApplyMode streamApplyMode;
    private final boolean thisProfileIsTheApplyingProfile;
    public IdempotentRecordProcessor(DataSource dataSource, ProcessedEventClaimStore claimStore, String consumerIdentifier,
            IdempotencyKeyStrategy idempotencyKeyStrategy, RecordEffectHandler recordEffectHandler, OffsetCommitter offsetCommitter) {
        this(dataSource, claimStore, consumerIdentifier, idempotencyKeyStrategy, recordEffectHandler, offsetCommitter, StreamApplyMode.APPLY_IN_BOTH_REGIONS, true);
    }
    public IdempotentRecordProcessor(DataSource dataSource, ProcessedEventClaimStore claimStore, String consumerIdentifier,
            IdempotencyKeyStrategy idempotencyKeyStrategy, RecordEffectHandler recordEffectHandler, OffsetCommitter offsetCommitter,
            StreamApplyMode streamApplyMode, boolean thisProfileIsTheApplyingProfile) {
        this.dataSource=dataSource; this.claimStore=claimStore; this.consumerIdentifier=consumerIdentifier;
        this.idempotencyKeyStrategy=idempotencyKeyStrategy; this.recordEffectHandler=recordEffectHandler; this.offsetCommitter=offsetCommitter;
        this.streamApplyMode=streamApplyMode; this.thisProfileIsTheApplyingProfile=thisProfileIsTheApplyingProfile;
    }
    public RecordProcessingOutcome processRecord(ConsumedRecord consumedRecord) throws Exception {
        String eventIdentifier = idempotencyKeyStrategy.extractIdempotencyKey(consumedRecord);
        boolean shouldApplyEffect = streamApplyMode == StreamApplyMode.APPLY_IN_BOTH_REGIONS || thisProfileIsTheApplyingProfile;
        try (Connection transactionConnection = dataSource.getConnection()) {
            transactionConnection.setAutoCommit(false);
            try {
                ClaimAttemptResult claimResult = claimStore.tryToClaimEvent(transactionConnection, consumerIdentifier, eventIdentifier);
                if (claimResult == ClaimAttemptResult.ALREADY_CLAIMED) {
                    transactionConnection.rollback();
                    offsetCommitter.commitOffsetAfterProcessing(consumedRecord);
                    return RecordProcessingOutcome.SKIPPED_AS_DUPLICATE;
                }
                if (shouldApplyEffect) {
                    recordEffectHandler.applyEffect(consumedRecord, transactionConnection);
                }
                transactionConnection.commit();
            } catch (Exception exception) {
                transactionConnection.rollback();
                throw exception;
            }
        }
        offsetCommitter.commitOffsetAfterProcessing(consumedRecord);
        return shouldApplyEffect ? RecordProcessingOutcome.APPLIED : RecordProcessingOutcome.SKIPPED_AS_WARM_STANDBY;
    }
}
