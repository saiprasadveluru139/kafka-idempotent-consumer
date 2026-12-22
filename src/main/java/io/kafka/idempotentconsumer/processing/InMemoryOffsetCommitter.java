package io.kafka.idempotentconsumer.processing;
import io.kafka.idempotentconsumer.ConsumedRecord;
import java.util.*;
import java.util.concurrent.*;
public class InMemoryOffsetCommitter implements OffsetCommitter {
    private final List<ConsumedRecord> committedRecords = new CopyOnWriteArrayList<>();
    @Override public void commitOffsetAfterProcessing(ConsumedRecord r) { committedRecords.add(r); }
    public List<ConsumedRecord> committedRecords() { return List.copyOf(committedRecords); }
    public int committedCount() { return committedRecords.size(); }
}
