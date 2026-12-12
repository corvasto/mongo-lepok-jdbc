package io.github.mongodriver.jdbc;

import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoCursor;
import com.mongodb.client.MongoDatabase;
import org.bson.Document;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.RowIdLifetime;
import java.sql.SQLException;
import java.sql.Types;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

/**
 * JDBC DatabaseMetaData implementation for database/collection/field discovery and SQL autocomplete.
 */
public class MongoDatabaseMetaData implements DatabaseMetaData {

    private static final int SAMPLE_DOCS_LIMIT = 25;
    private final MongoConnection connection;

    public MongoDatabaseMetaData(MongoConnection connection) {
        this.connection = connection;
    }

    private static MongoResultSetMetaData.ColumnMeta col(String name) {
        return col(name, Types.VARCHAR);
    }

    private static MongoResultSetMetaData.ColumnMeta col(String name, int sqlType) {
        return new MongoResultSetMetaData.ColumnMeta(name, name, "", sqlType, BsonValueConverter.inferSqlTypeName(sqlType));
    }

    private MongoResultSet emptyResult(String... columns) {
        List<MongoResultSetMetaData.ColumnMeta> metas = new ArrayList<>();
        for (String col : columns) {
            metas.add(col(col));
        }
        return new MongoResultSet(List.of(), metas);
    }

    private Pattern patternFromSqlLike(String sqlPattern) {
        if (sqlPattern == null || sqlPattern.isEmpty() || "%".equals(sqlPattern)) {
            return null;
        }
        return Pattern.compile(BsonValueConverter.sqlLikeToRegex(sqlPattern), Pattern.CASE_INSENSITIVE);
    }

    @Override
    public ResultSet getCatalogs() throws SQLException {
        List<Document> rows = new ArrayList<>();
        try (MongoCursor<String> cursor = connection.getMongoClient().listDatabaseNames().iterator()) {
            while (cursor.hasNext()) {
                rows.add(new Document("TABLE_CAT", cursor.next()));
            }
        } catch (Exception e) {
            // Restricted Atlas users may lack listDatabases privilege; fall back to active DB.
            rows.add(new Document("TABLE_CAT", connection.getCatalog()));
        }
        return new MongoResultSet(rows, List.of(col("TABLE_CAT")));
    }

    @Override
    public ResultSet getSchemas() {
        return emptyResult("TABLE_SCHEM", "TABLE_CATALOG");
    }

    @Override
    public ResultSet getSchemas(String catalog, String schemaPattern) {
        return getSchemas();
    }

    @Override
    public ResultSet getTableTypes() {
        List<Document> rows = List.of(new Document("TABLE_TYPE", "TABLE"));
        return new MongoResultSet(rows, List.of(col("TABLE_TYPE")));
    }

    @Override
    public ResultSet getTables(String catalog, String schemaPattern, String tableNamePattern, String[] types) throws SQLException {
        if (types != null) {
            boolean wantsTable = false;
            for (String t : types) {
                if ("TABLE".equalsIgnoreCase(t)) {
                    wantsTable = true;
                    break;
                }
            }
            if (!wantsTable) {
                return emptyResult("TABLE_CAT", "TABLE_SCHEM", "TABLE_NAME", "TABLE_TYPE", "REMARKS");
            }
        }

        String dbName = (catalog == null || catalog.isBlank()) ? connection.getCatalog() : catalog;
        Pattern tableFilter = patternFromSqlLike(tableNamePattern);

        List<Document> rows = new ArrayList<>();
        try {
            MongoDatabase db = connection.getMongoClient().getDatabase(dbName);
            try (MongoCursor<String> cursor = db.listCollectionNames().iterator()) {
                while (cursor.hasNext()) {
                    String collName = cursor.next();
                    if (tableFilter != null && !tableFilter.matcher(collName).matches()) {
                        continue;
                    }
                    rows.add(new Document("TABLE_CAT", dbName)
                            .append("TABLE_SCHEM", null)
                            .append("TABLE_NAME", collName)
                            .append("TABLE_TYPE", "TABLE")
                            .append("REMARKS", ""));
                }
            }
        } catch (Exception e) {
            throw new SQLException("Failed to list collections: " + e.getMessage(), e);
        }

        return new MongoResultSet(rows, List.of(
                col("TABLE_CAT"), col("TABLE_SCHEM"), col("TABLE_NAME"), col("TABLE_TYPE"), col("REMARKS")
        ));
    }

    @Override
    public ResultSet getColumns(String catalog, String schemaPattern, String tableNamePattern, String columnNamePattern) throws SQLException {
        String dbName = (catalog == null || catalog.isBlank()) ? connection.getCatalog() : catalog;
        Pattern tableFilter = patternFromSqlLike(tableNamePattern);
        Pattern colFilter = patternFromSqlLike(columnNamePattern);

        List<Document> rows = new ArrayList<>();
        try {
            MongoDatabase db = connection.getMongoClient().getDatabase(dbName);
            List<String> collNames = new ArrayList<>();
            try (MongoCursor<String> cursor = db.listCollectionNames().iterator()) {
                while (cursor.hasNext()) {
                    String collName = cursor.next();
                    if (tableFilter == null || tableFilter.matcher(collName).matches()) {
                        collNames.add(collName);
                    }
                }
            }
            for (String collName : collNames) {
                MongoCollection<Document> coll = db.getCollection(collName);
                List<Document> sample = new ArrayList<>();
                try (MongoCursor<Document> docCursor = coll.find().limit(SAMPLE_DOCS_LIMIT).iterator()) {
                    while (docCursor.hasNext()) {
                        sample.add(docCursor.next());
                    }
                }
                Map<String, Integer> fieldTypes = BsonValueConverter.inferColumnTypes(sample);

                int ordinal = 1;
                for (Map.Entry<String, Integer> entry : fieldTypes.entrySet()) {
                    String colName = entry.getKey();
                    if (colFilter != null && !colFilter.matcher(colName).matches()) {
                        ordinal++;
                        continue;
                    }
                    int sqlType = entry.getValue();
                    String typeName = BsonValueConverter.inferSqlTypeName(sqlType);
                    rows.add(new Document("TABLE_CAT", dbName)
                            .append("TABLE_SCHEM", null)
                            .append("TABLE_NAME", collName)
                            .append("COLUMN_NAME", colName)
                            .append("DATA_TYPE", sqlType)
                            .append("TYPE_NAME", typeName)
                            .append("COLUMN_SIZE", 65535)
                            .append("BUFFER_LENGTH", 0)
                            .append("DECIMAL_DIGITS", 0)
                            .append("NUM_PREC_RADIX", 10)
                            .append("NULLABLE", columnNullable)
                            .append("REMARKS", "")
                            .append("COLUMN_DEF", null)
                            .append("SQL_DATA_TYPE", sqlType)
                            .append("SQL_DATETIME_SUB", 0)
                            .append("CHAR_OCTET_LENGTH", 65535)
                            .append("ORDINAL_POSITION", ordinal++)
                            .append("IS_NULLABLE", "YES")
                            .append("SCOPE_CATALOG", null)
                            .append("SCOPE_SCHEMA", null)
                            .append("SCOPE_TABLE", null)
                            .append("SOURCE_DATA_TYPE", null)
                            .append("IS_AUTOINCREMENT", "_id".equals(colName) ? "YES" : "NO")
                            .append("IS_GENERATEDCOLUMN", "NO"));
                }
            }
        } catch (Exception e) {
            throw new SQLException("Failed to inspect columns: " + e.getMessage(), e);
        }

        List<MongoResultSetMetaData.ColumnMeta> metas = List.of(
                col("TABLE_CAT"), col("TABLE_SCHEM"), col("TABLE_NAME"), col("COLUMN_NAME"),
                col("DATA_TYPE", Types.INTEGER), col("TYPE_NAME"),
                col("COLUMN_SIZE", Types.INTEGER), col("BUFFER_LENGTH", Types.INTEGER),
                col("DECIMAL_DIGITS", Types.INTEGER), col("NUM_PREC_RADIX", Types.INTEGER),
                col("NULLABLE", Types.INTEGER), col("REMARKS"), col("COLUMN_DEF"),
                col("SQL_DATA_TYPE", Types.INTEGER), col("SQL_DATETIME_SUB", Types.INTEGER),
                col("CHAR_OCTET_LENGTH", Types.INTEGER), col("ORDINAL_POSITION", Types.INTEGER),
                col("IS_NULLABLE"), col("SCOPE_CATALOG"), col("SCOPE_SCHEMA"), col("SCOPE_TABLE"),
                col("SOURCE_DATA_TYPE", Types.SMALLINT), col("IS_AUTOINCREMENT"), col("IS_GENERATEDCOLUMN")
        );
        return new MongoResultSet(rows, metas);
    }

    @Override
    public ResultSet getPrimaryKeys(String catalog, String schema, String table) throws SQLException {
        String dbName = (catalog == null || catalog.isBlank()) ? connection.getCatalog() : catalog;
        List<Document> rows = new ArrayList<>();
        if (table != null && !table.isBlank()) {
            rows.add(new Document("TABLE_CAT", dbName)
                    .append("TABLE_SCHEM", null)
                    .append("TABLE_NAME", table)
                    .append("COLUMN_NAME", "_id")
                    .append("KEY_SEQ", 1)
                    .append("PK_NAME", "PRIMARY"));
        }
        return new MongoResultSet(rows, List.of(
                col("TABLE_CAT"), col("TABLE_SCHEM"), col("TABLE_NAME"),
                col("COLUMN_NAME"), col("KEY_SEQ", Types.SMALLINT), col("PK_NAME")
        ));
    }

    @Override
    public ResultSet getIndexInfo(String catalog, String schema, String table, boolean unique, boolean approximate) throws SQLException {
        List<MongoResultSetMetaData.ColumnMeta> metas = List.of(
                col("TABLE_CAT"), col("TABLE_SCHEM"), col("TABLE_NAME"),
                col("NON_UNIQUE", Types.BOOLEAN), col("INDEX_QUALIFIER"), col("INDEX_NAME"),
                col("TYPE", Types.SMALLINT), col("ORDINAL_POSITION", Types.SMALLINT),
                col("COLUMN_NAME"), col("ASC_OR_DESC"),
                col("CARDINALITY", Types.BIGINT), col("PAGES", Types.BIGINT), col("FILTER_CONDITION")
        );
        if (table == null || table.isBlank()) {
            return new MongoResultSet(List.of(), metas);
        }
        String dbName = (catalog == null || catalog.isBlank()) ? connection.getCatalog() : catalog;
        List<Document> rows = new ArrayList<>();
        try {
            MongoCollection<Document> coll = connection.getMongoClient().getDatabase(dbName).getCollection(table);
            try (MongoCursor<Document> cursor = coll.listIndexes().iterator()) {
                while (cursor.hasNext()) {
                    Document idx = cursor.next();
                    String indexName = idx.getString("name");
                    boolean isUnique = "_id_".equals(indexName) || Boolean.TRUE.equals(idx.getBoolean("unique"));
                    if (unique && !isUnique) {
                        continue;
                    }
                    Document keys = idx.get("key") instanceof Document d ? d : null;
                    if (keys == null) {
                        continue;
                    }
                    int ordinal = 1;
                    for (Map.Entry<String, Object> keyEntry : keys.entrySet()) {
                        String ascOrDesc = null;
                        if (keyEntry.getValue() instanceof Number n) {
                            ascOrDesc = n.intValue() < 0 ? "D" : "A";
                        }
                        rows.add(new Document("TABLE_CAT", dbName)
                                .append("TABLE_SCHEM", null)
                                .append("TABLE_NAME", table)
                                .append("NON_UNIQUE", !isUnique)
                                .append("INDEX_QUALIFIER", "")
                                .append("INDEX_NAME", indexName)
                                .append("TYPE", (short) tableIndexOther)
                                .append("ORDINAL_POSITION", (short) ordinal++)
                                .append("COLUMN_NAME", keyEntry.getKey())
                                .append("ASC_OR_DESC", ascOrDesc)
                                .append("CARDINALITY", 0L)
                                .append("PAGES", 0L)
                                .append("FILTER_CONDITION", null));
                    }
                }
            }
        } catch (Exception e) {
            throw new SQLException("Failed to list indexes: " + e.getMessage(), e);
        }
        return new MongoResultSet(rows, metas);
    }

    @Override
    public ResultSet getTypeInfo() {
        return emptyResult("TYPE_NAME", "DATA_TYPE", "PRECISION", "LITERAL_PREFIX", "LITERAL_SUFFIX", "CREATE_PARAMS", "NULLABLE", "CASE_SENSITIVE", "SEARCHABLE", "UNSIGNED_ATTRIBUTE", "FIXED_PREC_SCALE", "AUTO_INCREMENT", "LOCAL_TYPE_NAME", "MINIMUM_SCALE", "MAXIMUM_SCALE", "SQL_DATA_TYPE", "SQL_DATETIME_SUB", "NUM_PREC_RADIX");
    }

    @Override
    public ResultSet getImportedKeys(String catalog, String schema, String table) {
        return emptyResult("PKTABLE_CAT", "PKTABLE_SCHEM", "PKTABLE_NAME", "PKCOLUMN_NAME", "FKTABLE_CAT", "FKTABLE_SCHEM", "FKTABLE_NAME", "FKCOLUMN_NAME", "KEY_SEQ", "UPDATE_RULE", "DELETE_RULE", "FK_NAME", "PK_NAME", "DEFERRABILITY");
    }

    @Override
    public ResultSet getExportedKeys(String catalog, String schema, String table) {
        return getImportedKeys(catalog, schema, table);
    }

    @Override
    public ResultSet getCrossReference(String parentCatalog, String parentSchema, String parentTable, String foreignCatalog, String foreignSchema, String foreignTable) {
        return getImportedKeys(parentCatalog, parentSchema, parentTable);
    }

    @Override
    public ResultSet getProcedures(String catalog, String schemaPattern, String procedureNamePattern) {
        return emptyResult("PROCEDURE_CAT", "PROCEDURE_SCHEM", "PROCEDURE_NAME", "REMARKS", "PROCEDURE_TYPE", "SPECIFIC_NAME");
    }

    @Override
    public ResultSet getProcedureColumns(String catalog, String schemaPattern, String procedureNamePattern, String columnNamePattern) {
        return emptyResult("PROCEDURE_CAT", "PROCEDURE_SCHEM", "PROCEDURE_NAME", "COLUMN_NAME", "COLUMN_TYPE", "DATA_TYPE", "TYPE_NAME");
    }

    @Override
    public ResultSet getFunctions(String catalog, String schemaPattern, String functionNamePattern) {
        return emptyResult("FUNCTION_CAT", "FUNCTION_SCHEM", "FUNCTION_NAME", "REMARKS", "FUNCTION_TYPE", "SPECIFIC_NAME");
    }

    @Override
    public ResultSet getFunctionColumns(String catalog, String schemaPattern, String functionNamePattern, String columnNamePattern) {
        return emptyResult("FUNCTION_CAT", "FUNCTION_SCHEM", "FUNCTION_NAME", "COLUMN_NAME", "COLUMN_TYPE", "DATA_TYPE", "TYPE_NAME");
    }

    @Override
    public ResultSet getBestRowIdentifier(String catalog, String schema, String table, int scope, boolean nullable) {
        return emptyResult("SCOPE", "COLUMN_NAME", "DATA_TYPE", "TYPE_NAME", "COLUMN_SIZE", "BUFFER_LENGTH", "DECIMAL_DIGITS", "PSEUDO_COLUMN");
    }

    @Override
    public ResultSet getVersionColumns(String catalog, String schema, String table) {
        return emptyResult("SCOPE", "COLUMN_NAME", "DATA_TYPE", "TYPE_NAME", "COLUMN_SIZE", "BUFFER_LENGTH", "DECIMAL_DIGITS", "PSEUDO_COLUMN");
    }

    @Override
    public ResultSet getColumnPrivileges(String catalog, String schema, String table, String columnNamePattern) {
        return emptyResult("TABLE_CAT", "TABLE_SCHEM", "TABLE_NAME", "COLUMN_NAME", "GRANTOR", "GRANTEE", "PRIVILEGE", "IS_GRANTABLE");
    }

    @Override
    public ResultSet getTablePrivileges(String catalog, String schemaPattern, String tableNamePattern) {
        return emptyResult("TABLE_CAT", "TABLE_SCHEM", "TABLE_NAME", "GRANTOR", "GRANTEE", "PRIVILEGE", "IS_GRANTABLE");
    }

    @Override
    public ResultSet getUDTs(String catalog, String schemaPattern, String typeNamePattern, int[] types) {
        return emptyResult("TYPE_CAT", "TYPE_SCHEM", "TYPE_NAME", "CLASS_NAME", "DATA_TYPE", "REMARKS", "BASE_TYPE");
    }

    @Override
    public ResultSet getSuperTypes(String catalog, String schemaPattern, String typeNamePattern) {
        return emptyResult("TYPE_CAT", "TYPE_SCHEM", "TYPE_NAME", "SUPERTYPE_CAT", "SUPERTYPE_SCHEM", "SUPERTYPE_NAME");
    }

    @Override
    public ResultSet getSuperTables(String catalog, String schemaPattern, String tableNamePattern) {
        return emptyResult("TABLE_CAT", "TABLE_SCHEM", "TABLE_NAME", "SUPERTABLE_NAME");
    }

    @Override
    public ResultSet getAttributes(String catalog, String schemaPattern, String typeNamePattern, String attributeNamePattern) {
        return emptyResult("TYPE_CAT", "TYPE_SCHEM", "TYPE_NAME", "ATTR_NAME", "DATA_TYPE", "ATTR_TYPE_NAME");
    }

    @Override
    public ResultSet getClientInfoProperties() {
        return emptyResult("NAME", "MAX_LEN", "DEFAULT_VALUE", "DESCRIPTION");
    }

    @Override
    public ResultSet getPseudoColumns(String catalog, String schemaPattern, String tableNamePattern, String columnNamePattern) {
        return emptyResult("TABLE_CAT", "TABLE_SCHEM", "TABLE_NAME", "COLUMN_NAME", "DATA_TYPE", "COLUMN_SIZE", "DECIMAL_DIGITS", "NUM_PREC_RADIX", "COLUMN_USAGE", "REMARKS", "CHAR_OCTET_LENGTH", "IS_NULLABLE");
    }

    @Override public Connection getConnection() { return connection; }
    @Override public String getDatabaseProductName() { return "MongoDB"; }
    @Override public String getDatabaseProductVersion() { return "7.0"; }
    @Override public String getDriverName() { return "mongo-lepok-jdbc"; }
    @Override public String getDriverVersion() { return MongoJdbcDriver.DRIVER_VERSION; }
    @Override public int getDriverMajorVersion() { return MongoJdbcDriver.MAJOR_VERSION; }
    @Override public int getDriverMinorVersion() { return MongoJdbcDriver.MINOR_VERSION; }
    @Override public int getDatabaseMajorVersion() { return 7; }
    @Override public int getDatabaseMinorVersion() { return 0; }
    @Override public int getJDBCMajorVersion() { return 4; }
    @Override public int getJDBCMinorVersion() { return 2; }
    @Override public String getURL() { return connection.getUrl(); }
    @Override public String getUserName() { return ""; }
    @Override public boolean isReadOnly() { return connection.isReadOnly(); }
    @Override public String getIdentifierQuoteString() { return "\""; }
    @Override public String getSQLKeywords() { return ""; }
    @Override public String getNumericFunctions() { return ""; }
    @Override public String getStringFunctions() { return ""; }
    @Override public String getSystemFunctions() { return ""; }
    @Override public String getTimeDateFunctions() { return ""; }
    @Override public String getSearchStringEscape() { return "\\"; }
    @Override public String getExtraNameCharacters() { return "$"; }
    @Override public String getSchemaTerm() { return "schema"; }
    @Override public String getProcedureTerm() { return "procedure"; }
    @Override public String getCatalogTerm() { return "database"; }
    @Override public boolean isCatalogAtStart() { return true; }
    @Override public String getCatalogSeparator() { return "."; }
    @Override public boolean supportsCatalogsInDataManipulation() { return true; }
    @Override public boolean supportsCatalogsInProcedureCalls() { return false; }
    @Override public boolean supportsCatalogsInTableDefinitions() { return true; }
    @Override public boolean supportsCatalogsInIndexDefinitions() { return false; }
    @Override public boolean supportsCatalogsInPrivilegeDefinitions() { return false; }
    @Override public boolean supportsSchemasInDataManipulation() { return false; }
    @Override public boolean supportsSchemasInProcedureCalls() { return false; }
    @Override public boolean supportsSchemasInTableDefinitions() { return false; }
    @Override public boolean supportsSchemasInIndexDefinitions() { return false; }
    @Override public boolean supportsSchemasInPrivilegeDefinitions() { return false; }
    @Override public boolean allProceduresAreCallable() { return false; }
    @Override public boolean allTablesAreSelectable() { return true; }
    @Override public boolean nullsAreSortedHigh() { return false; }
    @Override public boolean nullsAreSortedLow() { return true; }
    @Override public boolean nullsAreSortedAtStart() { return false; }
    @Override public boolean nullsAreSortedAtEnd() { return false; }
    @Override public boolean usesLocalFiles() { return false; }
    @Override public boolean usesLocalFilePerTable() { return false; }
    @Override public boolean supportsMixedCaseIdentifiers() { return true; }
    @Override public boolean storesUpperCaseIdentifiers() { return false; }
    @Override public boolean storesLowerCaseIdentifiers() { return false; }
    @Override public boolean storesMixedCaseIdentifiers() { return true; }
    @Override public boolean supportsMixedCaseQuotedIdentifiers() { return true; }
    @Override public boolean storesUpperCaseQuotedIdentifiers() { return false; }
    @Override public boolean storesLowerCaseQuotedIdentifiers() { return false; }
    @Override public boolean storesMixedCaseQuotedIdentifiers() { return true; }
    @Override public boolean supportsAlterTableWithAddColumn() { return false; }
    @Override public boolean supportsAlterTableWithDropColumn() { return false; }
    @Override public boolean supportsColumnAliasing() { return true; }
    @Override public boolean nullPlusNonNullIsNull() { return true; }
    @Override public boolean supportsConvert() { return false; }
    @Override public boolean supportsConvert(int fromType, int toType) { return false; }
    @Override public boolean supportsTableCorrelationNames() { return true; }
    @Override public boolean supportsDifferentTableCorrelationNames() { return false; }
    @Override public boolean supportsExpressionsInOrderBy() { return false; }
    @Override public boolean supportsOrderByUnrelated() { return true; }
    @Override public boolean supportsGroupBy() { return true; }
    @Override public boolean supportsGroupByUnrelated() { return false; }
    @Override public boolean supportsGroupByBeyondSelect() { return false; }
    @Override public boolean supportsLikeEscapeClause() { return false; }
    @Override public boolean supportsMultipleResultSets() { return false; }
    @Override public boolean supportsMultipleTransactions() { return false; }
    @Override public boolean supportsNonNullableColumns() { return false; }
    @Override public boolean supportsMinimumSQLGrammar() { return true; }
    @Override public boolean supportsCoreSQLGrammar() { return false; }
    @Override public boolean supportsExtendedSQLGrammar() { return false; }
    @Override public boolean supportsANSI92EntryLevelSQL() { return false; }
    @Override public boolean supportsANSI92IntermediateSQL() { return false; }
    @Override public boolean supportsANSI92FullSQL() { return false; }
    @Override public boolean supportsIntegrityEnhancementFacility() { return false; }
    @Override public boolean supportsOuterJoins() { return false; }
    @Override public boolean supportsFullOuterJoins() { return false; }
    @Override public boolean supportsLimitedOuterJoins() { return false; }
    @Override public boolean supportsPositionedDelete() { return false; }
    @Override public boolean supportsPositionedUpdate() { return false; }
    @Override public boolean supportsSelectForUpdate() { return false; }
    @Override public boolean supportsStoredProcedures() { return false; }
    @Override public boolean supportsSubqueriesInComparisons() { return false; }
    @Override public boolean supportsSubqueriesInExists() { return false; }
    @Override public boolean supportsSubqueriesInIns() { return false; }
    @Override public boolean supportsSubqueriesInQuantifieds() { return false; }
    @Override public boolean supportsCorrelatedSubqueries() { return false; }
    @Override public boolean supportsUnion() { return false; }
    @Override public boolean supportsUnionAll() { return false; }
    @Override public boolean supportsOpenCursorsAcrossCommit() { return false; }
    @Override public boolean supportsOpenCursorsAcrossRollback() { return false; }
    @Override public boolean supportsOpenStatementsAcrossCommit() { return false; }
    @Override public boolean supportsOpenStatementsAcrossRollback() { return false; }
    @Override public int getMaxBinaryLiteralLength() { return 0; }
    @Override public int getMaxCharLiteralLength() { return 0; }
    @Override public int getMaxColumnNameLength() { return 0; }
    @Override public int getMaxColumnsInGroupBy() { return 0; }
    @Override public int getMaxColumnsInIndex() { return 0; }
    @Override public int getMaxColumnsInOrderBy() { return 0; }
    @Override public int getMaxColumnsInSelect() { return 0; }
    @Override public int getMaxColumnsInTable() { return 0; }
    @Override public int getMaxConnections() { return 0; }
    @Override public int getMaxCursorNameLength() { return 0; }
    @Override public int getMaxIndexLength() { return 0; }
    @Override public int getMaxSchemaNameLength() { return 0; }
    @Override public int getMaxProcedureNameLength() { return 0; }
    @Override public int getMaxCatalogNameLength() { return 0; }
    @Override public int getMaxRowSize() { return 0; }
    @Override public boolean doesMaxRowSizeIncludeBlobs() { return false; }
    @Override public int getMaxStatementLength() { return 0; }
    @Override public int getMaxStatements() { return 0; }
    @Override public int getMaxTableNameLength() { return 0; }
    @Override public int getMaxTablesInSelect() { return 1; }
    @Override public int getMaxUserNameLength() { return 0; }
    @Override public int getDefaultTransactionIsolation() { return Connection.TRANSACTION_NONE; }
    @Override public boolean supportsTransactions() { return false; }
    @Override public boolean supportsTransactionIsolationLevel(int level) { return level == Connection.TRANSACTION_NONE; }
    @Override public boolean supportsDataDefinitionAndDataManipulationTransactions() { return false; }
    @Override public boolean supportsDataManipulationTransactionsOnly() { return false; }
    @Override public boolean dataDefinitionCausesTransactionCommit() { return false; }
    @Override public boolean dataDefinitionIgnoredInTransactions() { return false; }
    @Override public boolean supportsResultSetType(int type) { return type == ResultSet.TYPE_FORWARD_ONLY; }
    @Override public boolean supportsResultSetConcurrency(int type, int concurrency) { return type == ResultSet.TYPE_FORWARD_ONLY && concurrency == ResultSet.CONCUR_READ_ONLY; }
    @Override public boolean ownUpdatesAreVisible(int type) { return false; }
    @Override public boolean ownDeletesAreVisible(int type) { return false; }
    @Override public boolean ownInsertsAreVisible(int type) { return false; }
    @Override public boolean othersUpdatesAreVisible(int type) { return false; }
    @Override public boolean othersDeletesAreVisible(int type) { return false; }
    @Override public boolean othersInsertsAreVisible(int type) { return false; }
    @Override public boolean updatesAreDetected(int type) { return false; }
    @Override public boolean deletesAreDetected(int type) { return false; }
    @Override public boolean insertsAreDetected(int type) { return false; }
    @Override public boolean supportsBatchUpdates() { return false; }
    @Override public boolean supportsSavepoints() { return false; }
    @Override public boolean supportsNamedParameters() { return false; }
    @Override public boolean supportsMultipleOpenResults() { return false; }
    @Override public boolean supportsGetGeneratedKeys() { return false; }
    @Override public boolean supportsResultSetHoldability(int holdability) { return holdability == ResultSet.HOLD_CURSORS_OVER_COMMIT; }
    @Override public int getResultSetHoldability() { return ResultSet.HOLD_CURSORS_OVER_COMMIT; }
    @Override public int getSQLStateType() { return sqlStateSQL; }
    @Override public boolean locatorsUpdateCopy() { return false; }
    @Override public boolean supportsStatementPooling() { return false; }
    @Override public RowIdLifetime getRowIdLifetime() { return RowIdLifetime.ROWID_UNSUPPORTED; }
    @Override public boolean supportsStoredFunctionsUsingCallSyntax() { return false; }
    @Override public boolean autoCommitFailureClosesAllResultSets() { return false; }
    @Override public boolean generatedKeyAlwaysReturned() { return false; }
    @Override public <T> T unwrap(Class<T> iface) throws SQLException {
        if (iface.isInstance(this)) return iface.cast(this);
        throw new SQLException("Cannot unwrap to " + iface.getName());
    }
    @Override public boolean isWrapperFor(Class<?> iface) { return iface.isInstance(this); }
}
