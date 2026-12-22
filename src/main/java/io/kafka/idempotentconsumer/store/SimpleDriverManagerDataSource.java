package io.kafka.idempotentconsumer.store;
import javax.sql.DataSource; import java.io.PrintWriter; import java.sql.*; import java.util.logging.Logger;
public class SimpleDriverManagerDataSource implements DataSource {
    private final String jdbcUrl; private final String username; private final String password;
    public SimpleDriverManagerDataSource(String jdbcUrl, String username, String password){ this.jdbcUrl=jdbcUrl; this.username=username; this.password=password; }
    @Override public Connection getConnection() throws SQLException { return DriverManager.getConnection(jdbcUrl, username, password); }
    @Override public Connection getConnection(String u, String p) throws SQLException { return DriverManager.getConnection(jdbcUrl, u, p); }
    @Override public PrintWriter getLogWriter(){ return null; } @Override public void setLogWriter(PrintWriter o){}
    @Override public void setLoginTimeout(int s){} @Override public int getLoginTimeout(){ return 0; }
    @Override public Logger getParentLogger(){ return Logger.getGlobal(); }
    @Override public <T> T unwrap(Class<T> c) throws SQLException { throw new SQLException("Not a wrapper"); }
    @Override public boolean isWrapperFor(Class<?> c){ return false; }
}
