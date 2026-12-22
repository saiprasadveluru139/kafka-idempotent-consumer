package io.kafka.idempotentconsumer.store;
import io.kafka.idempotentconsumer.TestDatabaseSupport;
import org.h2.jdbcx.JdbcDataSource; import org.junit.jupiter.api.Test;
import java.sql.*; import java.time.*;
import static org.junit.jupiter.api.Assertions.*;
class ClaimRetentionReaperTest {
    @Test void reaperDeletesOnlyClaimsOlderThanRetentionHorizon() throws Exception {
        JdbcDataSource ds=TestDatabaseSupport.createFreshDataSource();
        var store=TestDatabaseSupport.createClaimStore(ds,"processed_events");
        try(Connection c=ds.getConnection()){
            c.setAutoCommit(false);
            store.tryToClaimEvent(c,"handler","old-event"); store.tryToClaimEvent(c,"handler","recent-event"); c.commit();
            try(PreparedStatement ps=c.prepareStatement("UPDATE processed_events SET processed_at=? WHERE event_id='old-event'")){ ps.setTimestamp(1, Timestamp.from(Instant.now().minus(Duration.ofDays(40)))); ps.executeUpdate(); } c.commit();
        }
        var reaper=new ClaimRetentionReaper(store, Duration.ofDays(30), 10);
        assertEquals(1, reaper.deleteExpiredClaims());
        assertFalse(store.hasClaim("handler","old-event")); assertTrue(store.hasClaim("handler","recent-event"));
    }
    @Test void reaperDeletesInBoundedBatchesUntilExhausted() throws Exception {
        JdbcDataSource ds=TestDatabaseSupport.createFreshDataSource();
        var store=TestDatabaseSupport.createClaimStore(ds,"processed_events");
        try(Connection c=ds.getConnection()){ c.setAutoCommit(false); for(int i=0;i<5;i++) store.tryToClaimEvent(c,"handler","old-"+i); c.commit();
            try(Statement s=c.createStatement()){ s.execute("UPDATE processed_events SET processed_at = TIMESTAMP '2020-01-01 00:00:00'"); } c.commit(); }
        var reaper=new ClaimRetentionReaper(store, Duration.ofDays(30), 2);
        assertEquals(5, reaper.deleteExpiredClaims()); assertEquals(0, store.countClaims());
    }
}
