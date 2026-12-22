package io.kafka.idempotentconsumer.processing;
import io.kafka.idempotentconsumer.ConsumedRecord;
public interface IdempotencyKeyStrategy {
    String extractIdempotencyKey(ConsumedRecord consumedRecord);
    String strategyName();
}
