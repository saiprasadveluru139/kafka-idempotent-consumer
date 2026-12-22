package io.kafka.idempotentconsumer.consumer;
import java.util.*;
import java.util.regex.Pattern;
public class TopicPatternSubscriptionBuilder {
    private final String localClusterAlias;
    private final String remoteClusterAlias;
    public TopicPatternSubscriptionBuilder(String localClusterAlias, String remoteClusterAlias) { this.localClusterAlias=localClusterAlias; this.remoteClusterAlias=remoteClusterAlias; }
    /** MirrorMaker 2 remote naming is <source-cluster>.<topic>. Local topics carry no prefix; remote copies carry the remote cluster alias as prefix. */
    public List<String> buildSubscribedTopicNames(List<String> streamNames) {
        List<String> names = new ArrayList<>();
        for (String stream : streamNames) { names.add(stream); names.add(remoteClusterAlias + "." + stream); }
        return names;
    }
    public Pattern buildSubscriptionPattern(List<String> streamNames) {
        List<String> alternatives = new ArrayList<>();
        for (String stream : streamNames) { alternatives.add(Pattern.quote(stream)); alternatives.add(Pattern.quote(remoteClusterAlias + "." + stream)); }
        return Pattern.compile(String.join("|", alternatives));
    }
    public String localClusterAlias() { return localClusterAlias; }
    public String remoteClusterAlias() { return remoteClusterAlias; }
}
