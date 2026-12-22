package io.kafka.idempotentconsumer.processing;
public enum RecordProcessingOutcome { APPLIED, SKIPPED_AS_DUPLICATE, SKIPPED_AS_WARM_STANDBY }
