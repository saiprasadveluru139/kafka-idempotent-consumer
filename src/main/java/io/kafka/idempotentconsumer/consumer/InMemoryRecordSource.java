package io.kafka.idempotentconsumer.consumer;
import io.kafka.idempotentconsumer.ConsumedRecord;
import io.kafka.idempotentconsumer.processing.*;
import java.util.*;
/** In-memory record source with identical processing semantics to the Kafka runner, for tests and no-Kafka examples. */
public class InMemoryRecordSource {
    private final List<ConsumedRecord> recordsToDeliver;
    private final IdempotentRecordProcessor recordProcessor;
    public InMemoryRecordSource(List<ConsumedRecord> recordsToDeliver, IdempotentRecordProcessor recordProcessor) { this.recordsToDeliver=recordsToDeliver; this.recordProcessor=recordProcessor; }
    public List<RecordProcessingOutcome> processAllRecords() throws Exception {
        List<RecordProcessingOutcome> outcomes = new ArrayList<>();
        for (ConsumedRecord r : recordsToDeliver) outcomes.add(recordProcessor.processRecord(r));
        return outcomes;
    }
}
