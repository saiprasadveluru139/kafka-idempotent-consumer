package io.kafka.idempotentconsumer.example;
import io.kafka.idempotentconsumer.ConsumedRecord;
import io.kafka.idempotentconsumer.processing.*;
import io.kafka.idempotentconsumer.store.*;
import org.h2.jdbcx.JdbcDataSource;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
/** No-Kafka example: first poll applies once, duplicate second poll is skipped, and two concurrent consumers racing the same event produce exactly one effect. Uses H2, which is a test-scoped dependency in the library build, so this example is also exercised by the test suite (see NoKafkaExampleTest). For a standalone run without H2 on the classpath, use ConsumerApplicationMain with a real database. */
public class NoKafkaExampleApplication {
    public static void main(String[] args) throws Exception {
        JdbcDataSource dataSource = new JdbcDataSource();
        dataSource.setURL("jdbc:h2:mem:example;DB_CLOSE_DELAY=-1"); dataSource.setUser("sa"); dataSource.setPassword("");
        JdbcProcessedEventClaimStore claimStore = new JdbcProcessedEventClaimStore(dataSource, "processed_events");
        claimStore.createClaimTableIfMissing();
        AtomicInteger effectCount = new AtomicInteger();
        RecordEffectHandler handler = (record, connection) -> effectCount.incrementAndGet();
        InMemoryOffsetCommitter offsetCommitter = new InMemoryOffsetCommitter();
        IdempotentRecordProcessor processor = new IdempotentRecordProcessor(dataSource, claimStore, "orders-handler", new ProducerEventIdHeaderKeyStrategy(), handler, offsetCommitter);
        ConsumedRecord firstDelivery = ConsumedRecord.of("orders","order-1001","{\"orderId\":\"order-1001\",\"amount\":42}", Map.of("event-id","event-9001"));
        ConsumedRecord duplicateDelivery = ConsumedRecord.of("orders","order-1001","{\"orderId\":\"order-1001\",\"amount\":42}", Map.of("event-id","event-9001"));
        System.out.println("First poll: " + processor.processRecord(firstDelivery) + " (effects=" + effectCount.get() + ")");
        System.out.println("Second poll (duplicate): " + processor.processRecord(duplicateDelivery) + " (effects=" + effectCount.get() + ", offsets committed=" + offsetCommitter.committedCount() + ")");
        // Concurrent race on a fresh event
        ConsumedRecord raced = ConsumedRecord.of("orders","order-1002","{\"orderId\":\"order-1002\",\"amount\":7}", Map.of("event-id","event-9002"));
        ExecutorService executor = Executors.newFixedThreadPool(2);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<RecordProcessingOutcome>> futures = new ArrayList<>();
        for (int i=0;i<2;i++) futures.add(executor.submit(() -> { start.await(); return processor.processRecord(raced); }));
        start.countDown();
        List<RecordProcessingOutcome> outcomes = new ArrayList<>(); for (var f: futures) outcomes.add(f.get());
        executor.shutdown();
        System.out.println("Concurrent consumers on event-9002: " + outcomes + " (total effects=" + effectCount.get() + ", expected 2: one per distinct event)");
        if (effectCount.get()!=2) throw new IllegalStateException("Example failed: expected exactly 2 effects");
        System.out.println("Example completed: duplicates were skipped and offsets still committed.");
    }
}
