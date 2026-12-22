package io.kafka.idempotentconsumer;
import java.util.Map;
public record ConsumedRecord(String topicName, int partitionNumber, long offsetPosition,
        String recordKey, String recordValue, Map<String, String> recordHeaders) {
    public ConsumedRecord { recordHeaders = recordHeaders == null ? Map.of() : Map.copyOf(recordHeaders); }
    public static ConsumedRecord of(String topicName, String recordKey, String recordValue, Map<String,String> headers) {
        return new ConsumedRecord(topicName, 0, 0L, recordKey, recordValue, headers);
    }
}
