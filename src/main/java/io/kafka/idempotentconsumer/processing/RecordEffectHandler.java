package io.kafka.idempotentconsumer.processing;
import io.kafka.idempotentconsumer.ConsumedRecord;
import java.sql.Connection;
@FunctionalInterface
public interface RecordEffectHandler {
    /** Runs inside the same transaction as the claim. Use the supplied connection for database effects so claim and effect commit or roll back together. */
    void applyEffect(ConsumedRecord consumedRecord, Connection transactionConnection) throws Exception;
}
