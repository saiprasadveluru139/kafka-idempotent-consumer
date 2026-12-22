package io.kafka.idempotentconsumer.store;
import java.sql.Connection;
import java.sql.SQLException;
public interface ProcessedEventClaimStore {
    void createClaimTableIfMissing() throws SQLException;
    /** Single INSERT that IS the claim. Must be called inside the caller's transaction. Returns CLAIMED or ALREADY_CLAIMED; other SQL errors propagate. */
    ClaimAttemptResult tryToClaimEvent(Connection transactionConnection, String consumerIdentifier, String eventIdentifier) throws SQLException;
    boolean hasClaim(String consumerIdentifier, String eventIdentifier) throws SQLException;
    long countClaims() throws SQLException;
    int deleteClaimsProcessedBefore(java.time.Instant cutoffTime, int maximumBatchSize) throws SQLException;
    String claimTableName();
}
