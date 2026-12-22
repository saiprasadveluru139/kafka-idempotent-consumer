package io.kafka.idempotentconsumer.store;
import java.sql.SQLException;
public final class DuplicateKeyViolationDetector {
    private DuplicateKeyViolationDetector() {}
    public static boolean isDuplicateKeyViolation(SQLException exception) {
        SQLException current = exception;
        while (current != null) {
            String state = current.getSQLState();
            int code = current.getErrorCode();
            // 23505 = unique_violation (PostgreSQL, H2); MySQL duplicate entry is 1062 with state 23000
            if ("23505".equals(state)) return true;
            if (code == 1062) return true;
            if ("23000".equals(state) && current.getMessage() != null && current.getMessage().toLowerCase().contains("duplicate")) return true;
            if (current.getMessage() != null && current.getMessage().toLowerCase().contains("unique index or primary key violation")) return true;
            current = current.getNextException();
        }
        return false;
    }
}
