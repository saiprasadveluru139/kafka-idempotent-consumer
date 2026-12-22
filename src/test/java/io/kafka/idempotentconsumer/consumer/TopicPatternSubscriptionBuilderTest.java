package io.kafka.idempotentconsumer.consumer;
import org.junit.jupiter.api.Test; import java.util.List; import static org.junit.jupiter.api.Assertions.*;
class TopicPatternSubscriptionBuilderTest {
    @Test void subscribedTopicNamesIncludeLocalAndRemoteNames() {
        var builder=new TopicPatternSubscriptionBuilder("cluster-a","cluster-b");
        assertEquals(List.of("orders","cluster-b.orders","payments","cluster-b.payments"), builder.buildSubscribedTopicNames(List.of("orders","payments")));
    }
    @Test void patternMatchesLocalAndRemoteTopicsButNotUnrelatedTopics() {
        var builder=new TopicPatternSubscriptionBuilder("cluster-a","cluster-b");
        var pattern=builder.buildSubscriptionPattern(List.of("orders"));
        assertTrue(pattern.matcher("orders").matches()); assertTrue(pattern.matcher("cluster-b.orders").matches());
        assertFalse(pattern.matcher("cluster-a.orders").matches()); assertFalse(pattern.matcher("orders-extra").matches()); assertFalse(pattern.matcher("unrelated").matches());
    }
    @Test void patternHandlesMultipleStreams() {
        var builder=new TopicPatternSubscriptionBuilder("cluster-b","cluster-a");
        var pattern=builder.buildSubscriptionPattern(List.of("orders","payments"));
        assertTrue(pattern.matcher("payments").matches()); assertTrue(pattern.matcher("cluster-a.payments").matches()); assertTrue(pattern.matcher("cluster-a.orders").matches());
    }
}
