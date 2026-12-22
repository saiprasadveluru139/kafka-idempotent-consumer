package io.kafka.idempotentconsumer.processing;
import io.kafka.idempotentconsumer.ConsumedRecord;
public class AggregateIdAndVersionKeyStrategy implements IdempotencyKeyStrategy {
    private final PayloadFieldKeyStrategy aggregateIdExtractor;
    private final PayloadFieldKeyStrategy versionExtractor;
    public AggregateIdAndVersionKeyStrategy(String aggregateIdFieldName, String versionFieldName) {
        this.aggregateIdExtractor = new PayloadFieldKeyStrategy(aggregateIdFieldName);
        this.versionExtractor = new PayloadFieldKeyStrategy(versionFieldName);
    }
    @Override public String extractIdempotencyKey(ConsumedRecord consumedRecord) {
        return aggregateIdExtractor.extractIdempotencyKey(consumedRecord) + ":" + versionExtractor.extractIdempotencyKey(consumedRecord);
    }
    @Override public String strategyName() { return "aggregate-id-and-version"; }
}
