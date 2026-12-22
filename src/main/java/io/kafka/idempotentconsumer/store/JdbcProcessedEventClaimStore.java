package io.kafka.idempotentconsumer.store;
import javax.sql.DataSource;
import java.sql.*;
import java.time.Instant;
public class JdbcProcessedEventClaimStore implements ProcessedEventClaimStore {
    private final DataSource dataSource;
    private final String claimTableName;
    public JdbcProcessedEventClaimStore(DataSource dataSource, String claimTableName) {
        if (!claimTableName.matches("[A-Za-z_][A-Za-z0-9_]*")) throw new IllegalArgumentException("Invalid claim table name: " + claimTableName);
        this.dataSource = dataSource; this.claimTableName = claimTableName;
    }
    public DataSource dataSource() { return dataSource; }
    @Override public String claimTableName() { return claimTableName; }
    @Override public void createClaimTableIfMissing() throws SQLException {
        String sql = "CREATE TABLE IF NOT EXISTS " + claimTableName + " (consumer_id VARCHAR(255) NOT NULL, event_id VARCHAR(255) NOT NULL, processed_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP, PRIMARY KEY (consumer_id, event_id))";
        try (Connection c = dataSource.getConnection(); Statement s = c.createStatement()) { s.execute(sql); }
    }
    @Override public ClaimAttemptResult tryToClaimEvent(Connection transactionConnection, String consumerIdentifier, String eventIdentifier) throws SQLException {
        String sql = "INSERT INTO " + claimTableName + " (consumer_id, event_id, processed_at) VALUES (?, ?, CURRENT_TIMESTAMP)";
        try (PreparedStatement statement = transactionConnection.prepareStatement(sql)) {
            statement.setString(1, consumerIdentifier); statement.setString(2, eventIdentifier); statement.executeUpdate();
            return ClaimAttemptResult.CLAIMED;
        } catch (SQLException exception) {
            if (DuplicateKeyViolationDetector.isDuplicateKeyViolation(exception)) return ClaimAttemptResult.ALREADY_CLAIMED;
            throw exception;
        }
    }
    @Override public boolean hasClaim(String consumerIdentifier, String eventIdentifier) throws SQLException {
        try (Connection c = dataSource.getConnection(); PreparedStatement s = c.prepareStatement("SELECT 1 FROM " + claimTableName + " WHERE consumer_id=? AND event_id=?")) {
            s.setString(1, consumerIdentifier); s.setString(2, eventIdentifier);
            try (ResultSet r = s.executeQuery()) { return r.next(); }
        }
    }
    @Override public long countClaims() throws SQLException {
        try (Connection c = dataSource.getConnection(); Statement s = c.createStatement(); ResultSet r = s.executeQuery("SELECT COUNT(*) FROM " + claimTableName)) { r.next(); return r.getLong(1); }
    }
    @Override public int deleteClaimsProcessedBefore(Instant cutoffTime, int maximumBatchSize) throws SQLException {
        // Portable bounded batch: select keys in a batch, then delete by key. Works on H2/PostgreSQL/MySQL without vendor LIMIT-in-DELETE differences.
        java.util.List<String[]> keys = new java.util.ArrayList<>();
        try (Connection c = dataSource.getConnection(); PreparedStatement s = c.prepareStatement("SELECT consumer_id, event_id FROM " + claimTableName + " WHERE processed_at < ?")) {
            s.setTimestamp(1, Timestamp.from(cutoffTime)); s.setMaxRows(maximumBatchSize);
            try (ResultSet r = s.executeQuery()) { while (r.next()) keys.add(new String[]{r.getString(1), r.getString(2)}); }
        }
        if (keys.isEmpty()) return 0;
        try (Connection c = dataSource.getConnection(); PreparedStatement s = c.prepareStatement("DELETE FROM " + claimTableName + " WHERE consumer_id=? AND event_id=?")) {
            for (String[] k : keys) { s.setString(1, k[0]); s.setString(2, k[1]); s.addBatch(); }
            int[] results = s.executeBatch(); int total=0; for(int v: results) if(v>0) total+=v; return total;
        }
    }
}
