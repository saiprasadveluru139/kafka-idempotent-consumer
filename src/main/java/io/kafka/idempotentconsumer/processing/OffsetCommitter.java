package io.kafka.idempotentconsumer.processing;
import io.kafka.idempotentconsumer.ConsumedRecord;
@FunctionalInterface
public interface OffsetCommitter { void commitOffsetAfterProcessing(ConsumedRecord consumedRecord); }
