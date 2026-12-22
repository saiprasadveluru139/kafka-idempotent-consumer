package io.kafka.idempotentconsumer;
import io.kafka.idempotentconsumer.store.JdbcProcessedEventClaimStore;
import org.h2.jdbcx.JdbcDataSource;
import java.util.concurrent.atomic.AtomicInteger;
public final class TestDatabaseSupport {
    private static final AtomicInteger counter = new AtomicInteger();
    public static JdbcDataSource createFreshDataSource() {
        JdbcDataSource ds = new JdbcDataSource();
        ds.setURL("jdbc:h2:mem:test-" + counter.incrementAndGet() + ";DB_CLOSE_DELAY=-1"); ds.setUser("sa"); ds.setPassword("");
        return ds;
    }
    public static JdbcProcessedEventClaimStore createClaimStore(JdbcDataSource ds, String table) throws Exception {
        var store = new JdbcProcessedEventClaimStore(ds, table); store.createClaimTableIfMissing(); return store;
    }
    private TestDatabaseSupport(){}
}
