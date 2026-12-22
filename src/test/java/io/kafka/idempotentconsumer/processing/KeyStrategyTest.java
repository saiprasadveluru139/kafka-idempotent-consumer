package io.kafka.idempotentconsumer.processing;
import io.kafka.idempotentconsumer.ConsumedRecord;
import org.junit.jupiter.api.Test; import java.util.Map; import static org.junit.jupiter.api.Assertions.*;
class KeyStrategyTest {
    @Test void producerEventIdHeaderStrategyExtractsHeader() {
        var s=new ProducerEventIdHeaderKeyStrategy();
        assertEquals("evt-123", s.extractIdempotencyKey(ConsumedRecord.of("orders","k","v",Map.of("event-id","evt-123"))));
    }
    @Test void producerEventIdHeaderStrategyRejectsMissingHeader() {
        var s=new ProducerEventIdHeaderKeyStrategy();
        assertThrows(IllegalArgumentException.class, ()->s.extractIdempotencyKey(ConsumedRecord.of("orders","k","v",Map.of())));
    }
    @Test void payloadFieldStrategyExtractsStringAndNumberFields() {
        assertEquals("order-77", new PayloadFieldKeyStrategy("orderId").extractIdempotencyKey(ConsumedRecord.of("orders","k","{\"orderId\":\"order-77\",\"amount\":10}",Map.of())));
        assertEquals("12345", new PayloadFieldKeyStrategy("orderId").extractIdempotencyKey(ConsumedRecord.of("orders","k","{\"orderId\":12345}",Map.of())));
    }
    @Test void aggregateIdAndVersionStrategyCombinesBothFields() {
        var s=new AggregateIdAndVersionKeyStrategy("aggregateId","version");
        assertEquals("invoice-4127:6", s.extractIdempotencyKey(ConsumedRecord.of("orders","k","{\"aggregateId\":\"invoice-4127\",\"version\":6}",Map.of())));
        // Same logical change re-emitted under a fresh event id is still caught by aggregate+version
        assertEquals("invoice-4127:6", s.extractIdempotencyKey(ConsumedRecord.of("orders","k","{\"aggregateId\":\"invoice-4127\",\"version\":6,\"eventId\":\"fresh-uuid\"}",Map.of())));
    }
}
