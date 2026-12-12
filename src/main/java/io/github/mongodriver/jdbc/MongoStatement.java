package io.github.mongodriver.jdbc;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.SQLWarning;
import java.sql.Statement;
import java.util.List;

/**
 * JDBC Statement implementation delegating SQL execution to SqlTranslator.
 */
public class MongoStatement implements Statement {

    protected final MongoConnection connection;
    protected final SqlTranslator translator;
    protected ResultSet currentResultSet;
    protected int updateCount = -1;
    protected int maxRows = 0;
    protected int queryTimeout = 0;
    protected volatile boolean closed = false;

    public MongoStatement(MongoConnection connection) {
        this.connection = connection;
        this.translator = connection.getTranslator();
    }

    protected void checkOpen() throws SQLException {
        if (closed) {
            throw new SQLException("Statement is closed");
        }
        if (connection.isClosed()) {
            throw new SQLException("Connection is closed");
        }
    }

    protected boolean executeInternal(String sql, List<Object> params, SqlTranslator.ExecutionMode mode) throws SQLException {
        checkOpen();
        closeCurrentResultSet();
        SqlTranslator.ExecutionResult result = translator.execute(sql, params, maxRows, queryTimeout, this, mode);
        if (result.isResultSet()) {
            this.currentResultSet = result.resultSet();
            this.updateCount = -1;
            return true;
        } else {
            this.currentResultSet = null;
            this.updateCount = result.updateCount();
            return false;
        }
    }

    private void closeCurrentResultSet() throws SQLException {
        if (currentResultSet != null && !currentResultSet.isClosed()) {
            currentResultSet.close();
        }
        currentResultSet = null;
    }

    @Override
    public ResultSet executeQuery(String sql) throws SQLException {
        executeInternal(sql, List.of(), SqlTranslator.ExecutionMode.QUERY_ONLY);
        return currentResultSet;
    }

    @Override
    public int executeUpdate(String sql) throws SQLException {
        executeInternal(sql, List.of(), SqlTranslator.ExecutionMode.UPDATE_ONLY);
        return updateCount;
    }

    @Override
    public boolean execute(String sql) throws SQLException {
        return executeInternal(sql, List.of(), SqlTranslator.ExecutionMode.ANY);
    }

    @Override
    public void close() throws SQLException {
        if (!closed) {
            closeCurrentResultSet();
            closed = true;
        }
    }

    @Override
    public boolean isClosed() {
        return closed;
    }

    @Override
    public ResultSet getResultSet() {
        return currentResultSet;
    }

    @Override
    public int getUpdateCount() {
        return updateCount;
    }

    @Override
    public boolean getMoreResults() throws SQLException {
        closeCurrentResultSet();
        updateCount = -1;
        return false;
    }

    @Override
    public int getMaxRows() {
        return maxRows;
    }

    @Override
    public void setMaxRows(int max) throws SQLException {
        checkOpen();
        if (max < 0) {
            throw new SQLException("maxRows must be >= 0");
        }
        this.maxRows = max;
    }

    @Override public Connection getConnection() { return connection; }
    @Override public int getMaxFieldSize() { return 0; }
    @Override public void setMaxFieldSize(int max) {}
    @Override public void setEscapeProcessing(boolean enable) {}
    @Override public int getQueryTimeout() { return queryTimeout; }
    @Override public void setQueryTimeout(int seconds) throws SQLException {
        checkOpen();
        if (seconds < 0) {
            throw new SQLException("queryTimeout must be >= 0");
        }
        this.queryTimeout = seconds;
    }
    @Override public void cancel() {}
    @Override public SQLWarning getWarnings() { return null; }
    @Override public void clearWarnings() {}
    @Override public void setCursorName(String name) {}
    @Override public void setFetchDirection(int direction) {}
    @Override public int getFetchDirection() { return ResultSet.FETCH_FORWARD; }
    @Override public void setFetchSize(int rows) {}
    @Override public int getFetchSize() { return 0; }
    @Override public int getResultSetConcurrency() { return ResultSet.CONCUR_READ_ONLY; }
    @Override public int getResultSetType() { return ResultSet.TYPE_FORWARD_ONLY; }
    @Override public void addBatch(String sql) throws SQLException { throw new SQLFeatureNotSupportedException(); }
    @Override public void clearBatch() throws SQLException { throw new SQLFeatureNotSupportedException(); }
    @Override public int[] executeBatch() throws SQLException { throw new SQLFeatureNotSupportedException(); }
    @Override public boolean getMoreResults(int current) throws SQLException { return getMoreResults(); }
    @Override public ResultSet getGeneratedKeys() throws SQLException { throw new SQLFeatureNotSupportedException(); }
    @Override public int executeUpdate(String sql, int autoGeneratedKeys) throws SQLException { return executeUpdate(sql); }
    @Override public int executeUpdate(String sql, int[] columnIndexes) throws SQLException { return executeUpdate(sql); }
    @Override public int executeUpdate(String sql, String[] columnNames) throws SQLException { return executeUpdate(sql); }
    @Override public boolean execute(String sql, int autoGeneratedKeys) throws SQLException { return execute(sql); }
    @Override public boolean execute(String sql, int[] columnIndexes) throws SQLException { return execute(sql); }
    @Override public boolean execute(String sql, String[] columnNames) throws SQLException { return execute(sql); }
    @Override public int getResultSetHoldability() { return ResultSet.HOLD_CURSORS_OVER_COMMIT; }
    @Override public void setPoolable(boolean poolable) {}
    @Override public boolean isPoolable() { return false; }
    @Override public void closeOnCompletion() {}
    @Override public boolean isCloseOnCompletion() { return false; }
    @Override public <T> T unwrap(Class<T> iface) throws SQLException {
        if (iface.isInstance(this)) return iface.cast(this);
        throw new SQLException("Cannot unwrap to " + iface.getName());
    }
    @Override public boolean isWrapperFor(Class<?> iface) { return iface.isInstance(this); }
}
