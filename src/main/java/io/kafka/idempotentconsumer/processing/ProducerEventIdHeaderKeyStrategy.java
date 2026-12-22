package io.kafka.idempotentconsumer.processing;
import io.kafka.idempotentconsumer.ConsumedRecord;
public class ProducerEventIdHeaderKeyStrategy implements IdempotencyKeyStrategy {
    public static final String DEFAULT_HEADER_NAME = "event-id";
    private final String headerName;
    public ProducerEventIdHeaderKeyStrategy() { this(DEFAULT_HEADER_NAME); }
    public ProducerEventIdHeaderKeyStrategy(String headerName) { this.headerName = headerName; }
    @Override public String extractIdempotencyKey(ConsumedRecord consumedRecord) {
        String value = consumedRecord.recordHeaders().get(headerName);
        if (value == null || value.isBlank()) throw new IllegalArgumentException("Missing idempotency header '" + headerName + "' on record from topic " + consumedRecord.topicName());
        return value;
    }
    @Override public String strategyName() { return "producer-event-id-header"; }
    public String headerName() { return headerName; }
}
