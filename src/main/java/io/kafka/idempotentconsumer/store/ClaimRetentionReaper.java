package io.kafka.idempotentconsumer.store;
import java.time.*;
public class ClaimRetentionReaper {
    private final ProcessedEventClaimStore claimStore;
    private final Duration claimRetentionDuration;
    private final int maximumBatchSize;
    private final Clock clock;
    public ClaimRetentionReaper(ProcessedEventClaimStore claimStore, Duration claimRetentionDuration, int maximumBatchSize) { this(claimStore, claimRetentionDuration, maximumBatchSize, Clock.systemUTC()); }
    public ClaimRetentionReaper(ProcessedEventClaimStore claimStore, Duration claimRetentionDuration, int maximumBatchSize, Clock clock) { this.claimStore=claimStore; this.claimRetentionDuration=claimRetentionDuration; this.maximumBatchSize=maximumBatchSize; this.clock=clock; }
    /** Deletes only claims older than the retention horizon, in bounded batches. The horizon must exceed the slowest replay reach. */
    public int deleteExpiredClaims() throws Exception {
        Instant cutoff = clock.instant().minus(claimRetentionDuration);
        int total = 0; int batch;
        do { batch = claimStore.deleteClaimsProcessedBefore(cutoff, maximumBatchSize); total += batch; } while (batch == maximumBatchSize);
        return total;
    }
    public Instant retentionCutoff() { return clock.instant().minus(claimRetentionDuration); }
}
