package io.kafka.idempotentconsumer.consumer;
import io.kafka.idempotentconsumer.ConsumedRecord;
import io.kafka.idempotentconsumer.config.ConsumerProfileConfiguration;
import io.kafka.idempotentconsumer.processing.IdempotentRecordProcessor;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import java.time.Duration;
import java.util.*;
/** Manual-commit Kafka consumer. enable.auto.commit is always false; offsets are committed only through the processor's offset committer, after the claim+effect transaction commits. */
public class KafkaConsumerRunner implements Runnable, AutoCloseable {
    private final ConsumerProfileConfiguration profileConfiguration;
    private final IdempotentRecordProcessor recordProcessor;
    private final List<String> streamNames;
    private volatile boolean running = true;
    private KafkaConsumer<String,String> kafkaConsumer;
    public KafkaConsumerRunner(ConsumerProfileConfiguration profileConfiguration, IdempotentRecordProcessor recordProcessor, List<String> streamNames) { this.profileConfiguration=profileConfiguration; this.recordProcessor=recordProcessor; this.streamNames=streamNames; }
    public Properties buildConsumerProperties() {
        Properties properties = new Properties();
        properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, profileConfiguration.bootstrapServers());
        properties.put(ConsumerConfig.GROUP_ID_CONFIG, profileConfiguration.consumerGroupIdentifier());
        properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringDeserializer");
        properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringDeserializer");
        properties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        return properties;
    }
    public OffsetCommitterForKafka buildKafkaOffsetCommitter() { return new OffsetCommitterForKafka(); }
    public class OffsetCommitterForKafka implements io.kafka.idempotentconsumer.processing.OffsetCommitter {
        @Override public void commitOffsetAfterProcessing(ConsumedRecord consumedRecord) {
            if (kafkaConsumer == null) return;
            TopicPartition partition = new TopicPartition(consumedRecord.topicName(), consumedRecord.partitionNumber());
            kafkaConsumer.commitSync(Map.of(partition, new OffsetAndMetadata(consumedRecord.offsetPosition() + 1)));
        }
    }
    @Override public void run() {
        kafkaConsumer = new KafkaConsumer<>(buildConsumerProperties());
        TopicPatternSubscriptionBuilder builder = new TopicPatternSubscriptionBuilder(profileConfiguration.localClusterAlias(), profileConfiguration.remoteClusterAlias());
        kafkaConsumer.subscribe(builder.buildSubscriptionPattern(streamNames));
        try {
            while (running) {
                ConsumerRecords<String,String> polledRecords = kafkaConsumer.poll(Duration.ofMillis(500));
                for (ConsumerRecord<String,String> kafkaRecord : polledRecords) {
                    Map<String,String> headers = new HashMap<>();
                    for (Header h : kafkaRecord.headers()) headers.put(h.key(), h.value()==null?null:new String(h.value(), java.nio.charset.StandardCharsets.UTF_8));
                    ConsumedRecord consumed = new ConsumedRecord(kafkaRecord.topic(), kafkaRecord.partition(), kafkaRecord.offset(), kafkaRecord.key(), kafkaRecord.value(), headers);
                    try { recordProcessor.processRecord(consumed); } catch (Exception e) { throw new RuntimeException("Processing failed for " + kafkaRecord.topic() + "-" + kafkaRecord.partition() + "@" + kafkaRecord.offset() + "; offset was not committed and the record will be redelivered", e); }
                }
            }
        } finally { kafkaConsumer.close(); }
    }
    public void stop() { running=false; if (kafkaConsumer!=null) kafkaConsumer.wakeup(); }
    @Override public void close() { stop(); }
}
