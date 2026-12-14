package io.github.mongodriver.jdbc;

import com.mongodb.MongoException;
import com.mongodb.client.AggregateIterable;
import com.mongodb.client.FindIterable;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoCursor;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.Aggregates;
import com.mongodb.client.model.CountOptions;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.Projections;
import com.mongodb.client.model.Sorts;
import com.mongodb.client.model.Updates;
import com.mongodb.client.result.DeleteResult;
import com.mongodb.client.result.UpdateResult;
import net.sf.jsqlparser.expression.BooleanValue;
import net.sf.jsqlparser.expression.DoubleValue;
import net.sf.jsqlparser.expression.Expression;
import net.sf.jsqlparser.expression.Function;
import net.sf.jsqlparser.expression.JdbcParameter;
import net.sf.jsqlparser.expression.LongValue;
import net.sf.jsqlparser.expression.NotExpression;
import net.sf.jsqlparser.expression.NullValue;
import net.sf.jsqlparser.expression.Parenthesis;
import net.sf.jsqlparser.expression.SignedExpression;
import net.sf.jsqlparser.expression.StringValue;
import net.sf.jsqlparser.expression.operators.conditional.AndExpression;
import net.sf.jsqlparser.expression.operators.conditional.OrExpression;
import net.sf.jsqlparser.expression.operators.relational.Between;
import net.sf.jsqlparser.expression.operators.relational.ComparisonOperator;
import net.sf.jsqlparser.expression.operators.relational.EqualsTo;
import net.sf.jsqlparser.expression.operators.relational.ExpressionList;
import net.sf.jsqlparser.expression.operators.relational.GreaterThan;
import net.sf.jsqlparser.expression.operators.relational.GreaterThanEquals;
import net.sf.jsqlparser.expression.operators.relational.InExpression;
import net.sf.jsqlparser.expression.operators.relational.IsNullExpression;
import net.sf.jsqlparser.expression.operators.relational.LikeExpression;
import net.sf.jsqlparser.expression.operators.relational.MinorThan;
import net.sf.jsqlparser.expression.operators.relational.MinorThanEquals;
import net.sf.jsqlparser.expression.operators.relational.NotEqualsTo;
import net.sf.jsqlparser.expression.operators.relational.ParenthesedExpressionList;
import net.sf.jsqlparser.parser.CCJSqlParserUtil;
import net.sf.jsqlparser.schema.Column;
import net.sf.jsqlparser.schema.Table;
import net.sf.jsqlparser.statement.Statement;
import net.sf.jsqlparser.statement.delete.Delete;
import net.sf.jsqlparser.statement.insert.Insert;
import net.sf.jsqlparser.statement.select.AllColumns;
import net.sf.jsqlparser.statement.select.AllTableColumns;
import net.sf.jsqlparser.statement.select.Fetch;
import net.sf.jsqlparser.statement.select.GroupByElement;
import net.sf.jsqlparser.statement.select.Limit;
import net.sf.jsqlparser.statement.select.Offset;
import net.sf.jsqlparser.statement.select.OrderByElement;
import net.sf.jsqlparser.statement.select.PlainSelect;
import net.sf.jsqlparser.statement.select.Select;
import net.sf.jsqlparser.statement.select.SelectItem;
import net.sf.jsqlparser.statement.select.Top;
import net.sf.jsqlparser.statement.select.Values;
import net.sf.jsqlparser.statement.update.Update;
import net.sf.jsqlparser.statement.update.UpdateSet;
import org.bson.Document;
import org.bson.conversions.Bson;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;

/**
 * Translates SQL SELECT (including DISTINCT, GROUP BY, aggregates), INSERT, UPDATE, and DELETE
 * statements into MongoDB operations.
 */
public class SqlTranslator {

    private static final Set<String> SUPPORTED_AGGREGATES = Set.of("COUNT", "SUM", "AVG", "MIN", "MAX");

    public enum ExecutionMode {
        ANY,
        QUERY_ONLY,
        UPDATE_ONLY
    }

    public record ExecutionResult(boolean isResultSet, ResultSet resultSet, int updateCount) {
    }

    private final MongoConnection connection;

    public SqlTranslator(MongoConnection connection) {
        this.connection = connection;
    }

    public ExecutionResult execute(String sql, List<Object> params, int maxRows, int queryTimeoutSeconds,
                                   java.sql.Statement jdbcStatement, ExecutionMode mode) throws SQLException {
        if (sql == null || sql.isBlank()) {
            throw new SQLException("SQL statement cannot be empty");
        }
        Statement parsed;
        try {
            parsed = CCJSqlParserUtil.parse(normalizeArrayBracketPaths(sql));
        } catch (Exception e) {
            throw new SQLException("Failed to parse SQL: " + e.getMessage(), e);
        }

        AtomicInteger paramCursor = new AtomicInteger(0);

        try {
            if (parsed instanceof Select select) {
                if (mode == ExecutionMode.UPDATE_ONLY) {
                    throw new SQLException("Statement produced a ResultSet instead of an update count");
                }
                PlainSelect ps = select.getPlainSelect();
                if (ps == null) {
                    throw new SQLException("Only simple SELECT queries are supported");
                }
                ResultSet rs = executeSelect(ps, params, paramCursor, maxRows, queryTimeoutSeconds, jdbcStatement);
                return new ExecutionResult(true, rs, -1);
            }

            if (mode == ExecutionMode.QUERY_ONLY) {
                throw new SQLException("executeQuery() only supports SELECT statements, got: "
                        + parsed.getClass().getSimpleName());
            }

            if (parsed instanceof Insert insert) {
                ensureWritable();
                int count = executeInsert(insert, params, paramCursor);
                return new ExecutionResult(false, null, count);
            }

            if (parsed instanceof Update update) {
                ensureWritable();
                int count = executeUpdate(update, params, paramCursor);
                return new ExecutionResult(false, null, count);
            }

            if (parsed instanceof Delete delete) {
                ensureWritable();
                int count = executeDelete(delete, params, paramCursor);
                return new ExecutionResult(false, null, count);
            }
        } catch (SQLException e) {
            throw e;
        } catch (MongoException e) {
            throw new SQLException("MongoDB error: " + e.getMessage(), e);
        }

        throw new SQLException("Unsupported SQL statement type: " + parsed.getClass().getSimpleName()
                + ". Only SELECT, INSERT, UPDATE, and DELETE are supported.");
    }

    private void ensureWritable() throws SQLException {
        if (connection.isReadOnly()) {
            throw new SQLException("Connection is read-only");
        }
    }

    private ResultSet executeSelect(PlainSelect ps, List<Object> params, AtomicInteger paramCursor,
                                    int maxRows, int queryTimeoutSeconds, java.sql.Statement jdbcStatement) throws SQLException {
        if (ps.getIntoTables() != null && !ps.getIntoTables().isEmpty()) {
            throw new SQLException("SELECT INTO is not supported");
        }
        if (ps.getJoins() != null && !ps.getJoins().isEmpty()) {
            throw new SQLException("JOIN queries are not supported");
        }
        if (!(ps.getFromItem() instanceof Table table)) {
            throw new SQLException("SELECT must specify a collection in FROM");
        }

        MongoCollection<Document> coll = resolveCollection(table);
        String tableName = stripQuotes(table.getName());
        String aliasName = table.getAlias() != null ? stripQuotes(table.getAlias().getName()) : null;

        Bson filter = ps.getWhere() != null
                ? translateWhere(ps.getWhere(), tableName, aliasName, params, paramCursor)
                : new Document();

        // Single COUNT(*) / COUNT(col) / COUNT(DISTINCT col) without GROUP BY, HAVING, or DISTINCT
        if (ps.getGroupBy() == null && ps.getHaving() == null && ps.getDistinct() == null && isSingleCountFunction(ps.getSelectItems())) {
            Function countFn = (Function) ps.getSelectItems().get(0).getExpression();
            long count;
            if (countFn.isDistinct()) {
                if (countFn.isAllColumns() || countFn.getParameters() == null || countFn.getParameters().isEmpty()
                        || countFn.getParameters().get(0) instanceof AllColumns) {
                    throw new SQLException("COUNT(DISTINCT ...) requires a column argument");
                }
                String colField = extractFieldName(countFn.getParameters().get(0), tableName, aliasName);
                rejectNumericArrayIndex(colField, "COUNT(DISTINCT)");
                Bson distinctFilter = (filter instanceof Document d && d.isEmpty())
                        ? Filters.ne(colField, null)
                        : Filters.and(filter, Filters.ne(colField, null));
                List<Bson> pipeline = List.of(
                        Aggregates.match(distinctFilter),
                        new Document("$group", new Document("_id", "$" + colField))
                );
                AggregateIterable<Document> agg = coll.aggregate(pipeline);
                if (queryTimeoutSeconds > 0) {
                    agg = agg.maxTime(queryTimeoutSeconds, TimeUnit.SECONDS);
                }
                count = 0;
                try (MongoCursor<Document> cursor = agg.iterator()) {
                    while (cursor.hasNext()) {
                        cursor.next();
                        count++;
                    }
                }
            } else {
                Bson countFilter = filter;
                if (!countFn.isAllColumns() && countFn.getParameters() != null && !countFn.getParameters().isEmpty()) {
                    Expression arg = countFn.getParameters().get(0);
                    if (!(arg instanceof AllColumns)) {
                        String colField = extractFieldName(arg, tableName, aliasName);
                        countFilter = Filters.and(filter, Filters.ne(colField, null));
                    }
                }
                count = queryTimeoutSeconds > 0
                        ? coll.countDocuments(countFilter, new CountOptions().maxTime(queryTimeoutSeconds, TimeUnit.SECONDS))
                        : coll.countDocuments(countFilter);
            }
            String label = ps.getSelectItems().get(0).getAlias() != null
                    ? stripQuotes(ps.getSelectItems().get(0).getAlias().getName())
                    : "count";
            List<Document> rows = List.of(new Document(label, count));
            List<MongoResultSetMetaData.ColumnMeta> metas = List.of(
                    new MongoResultSetMetaData.ColumnMeta(label, label, tableName, Types.BIGINT, "BIGINT")
            );
            return new MongoResultSet(rows, metas, jdbcStatement);
        }

        // GROUP BY, HAVING, aggregate functions (SUM, AVG, MIN, MAX, COUNT), or DISTINCT
        if (ps.getGroupBy() != null || ps.getHaving() != null || hasAggregateFunctions(ps.getSelectItems()) || ps.getDistinct() != null) {
            return executeGroupSelect(ps, coll, filter, tableName, aliasName, params, paramCursor, maxRows, queryTimeoutSeconds, jdbcStatement);
        }

        // Standard Find
        LimitOffset limitOffset = resolveLimitOffset(ps, maxRows, params, paramCursor);
        List<Document> docs = new ArrayList<>();
        if (!limitOffset.isZeroLimit()) {
            FindIterable<Document> find = coll.find(filter);

            Bson projection = buildSafeProjection(ps.getSelectItems(), tableName, aliasName);
            if (projection != null) {
                find = find.projection(projection);
            }

            if (ps.getOrderByElements() != null && !ps.getOrderByElements().isEmpty()) {
                List<Bson> sorts = new ArrayList<>();
                for (OrderByElement ob : ps.getOrderByElements()) {
                    String field = extractFieldName(ob.getExpression(), tableName, aliasName);
                    sorts.add(ob.isAsc() ? Sorts.ascending(field) : Sorts.descending(field));
                }
                find = find.sort(Sorts.orderBy(sorts));
            }
            if (limitOffset.offset() > 0) {
                find = find.skip(limitOffset.offset());
            }
            if (limitOffset.hasLimit()) {
                find = find.limit(limitOffset.limit());
            }
            if (queryTimeoutSeconds > 0) {
                find = find.maxTime(queryTimeoutSeconds, TimeUnit.SECONDS);
            }

            try (MongoCursor<Document> cursor = find.iterator()) {
                while (cursor.hasNext()) {
                    docs.add(cursor.next());
                }
            }
        }

        List<MongoResultSetMetaData.ColumnMeta> metas = buildSelectMeta(ps.getSelectItems(), docs, tableName, aliasName);
        return new MongoResultSet(docs, metas, jdbcStatement);
    }

    private ResultSet executeGroupSelect(PlainSelect ps, MongoCollection<Document> coll, Bson filter,
                                         String tableName, String aliasName, List<Object> params,
                                         AtomicInteger paramCursor, int maxRows, int queryTimeoutSeconds,
                                         java.sql.Statement jdbcStatement) throws SQLException {
        List<SelectItem<?>> items = ps.getSelectItems();
        boolean isDistinctOnly = ps.getDistinct() != null
                && ps.getGroupBy() == null
                && ps.getHaving() == null
                && !hasAggregateFunctions(items);

        Map<String, String> groupKeyMap = new LinkedHashMap<>();
        Object groupId;

        if (isDistinctOnly) {
            if (items == null || items.isEmpty() || containsWildcard(items)) {
                throw new SQLException("SELECT DISTINCT requires explicit column name(s)");
            }
            Document idDoc = new Document();
            int gIdx = 0;
            for (SelectItem<?> item : items) {
                String field = extractFieldName(item.getExpression(), tableName, aliasName);
                rejectNumericArrayIndex(field, "SELECT DISTINCT");
                if (!groupKeyMap.containsKey(field)) {
                    String gKey = "g" + gIdx++;
                    idDoc.append(gKey, "$" + field);
                    groupKeyMap.put(field, gKey);
                }
            }
            groupId = idDoc;
        } else {
            GroupByElement groupBy = ps.getGroupBy();
            if (groupBy != null && groupBy.getGroupByExpressions() != null && !groupBy.getGroupByExpressions().isEmpty()) {
                Document idDoc = new Document();
                int gIdx = 0;
                for (Expression expr : groupBy.getGroupByExpressions()) {
                    String field = extractFieldName(expr, tableName, aliasName);
                    rejectNumericArrayIndex(field, "GROUP BY");
                    if (!groupKeyMap.containsKey(field)) {
                        String gKey = "g" + gIdx++;
                        idDoc.append(gKey, "$" + field);
                        groupKeyMap.put(field, gKey);
                    }
                }
                groupId = idDoc;
            } else {
                groupId = null;
            }
        }

        Document groupSpec = new Document("_id", groupId);
        record OutCol(String outKey, String label, boolean fromGroupId, String groupKey, boolean countDistinct) {}
        List<OutCol> outCols = new ArrayList<>();
        Map<String, String> sortFieldMap = new LinkedHashMap<>();
        Set<String> countDistinctKeys = new HashSet<>();
        for (Map.Entry<String, String> entry : groupKeyMap.entrySet()) {
            sortFieldMap.put(entry.getKey(), "_id." + entry.getValue());
        }

        AtomicInteger aggIdx = new AtomicInteger(0);
        for (SelectItem<?> item : items) {
            Expression expr = item.getExpression();
            if (expr instanceof Function fn) {
                String fnName = fn.getName().toUpperCase();
                if (!SUPPORTED_AGGREGATES.contains(fnName)) {
                    throw new SQLException("Unsupported aggregate function: " + fn.getName());
                }
                boolean isCountDistinct = "COUNT".equals(fnName) && fn.isDistinct();
                String outKey = "agg_" + aggIdx.getAndIncrement();
                String label = item.getAlias() != null ? stripQuotes(item.getAlias().getName()) : fnName.toLowerCase();

                groupSpec.append(outKey, buildAccumulator(fn, fnName, tableName, aliasName));
                outCols.add(new OutCol(outKey, label, false, null, isCountDistinct));
                sortFieldMap.put(label, outKey);
                sortFieldMap.put(fnKey(fn), outKey);
                if (isCountDistinct) {
                    countDistinctKeys.add(outKey);
                }
            } else if (expr instanceof Column col) {
                String field = normalizeField(col.getFullyQualifiedName(), tableName, aliasName);
                String gKey = groupKeyMap.get(field);
                if (gKey == null) {
                    throw new SQLException("Column '" + field + "' must appear in GROUP BY or be wrapped in an aggregate function");
                }
                String label = item.getAlias() != null ? stripQuotes(item.getAlias().getName()) : field;
                outCols.add(new OutCol(label, label, true, gKey, false));
                sortFieldMap.put(label, "_id." + gKey);
            } else {
                throw new SQLException("Unsupported SELECT expression in aggregate query: " + expr);
            }
        }

        Bson havingFilter = ps.getHaving() != null
                ? translateFilter(
                        ps.getHaving(),
                        expr -> resolveHavingField(expr, tableName, aliasName, groupSpec, sortFieldMap, countDistinctKeys, aggIdx),
                        true, params, paramCursor)
                : null;

        LimitOffset limitOffset = resolveLimitOffset(ps, maxRows, params, paramCursor);
        List<Document> rows = new ArrayList<>();

        if (!limitOffset.isZeroLimit()) {
            List<Bson> pipeline = new ArrayList<>();
            if (!(filter instanceof Document d && d.isEmpty())) {
                pipeline.add(Aggregates.match(filter));
            }
            pipeline.add(new Document("$group", groupSpec));
            if (havingFilter != null && !(havingFilter instanceof Document d && d.isEmpty())) {
                pipeline.add(Aggregates.match(havingFilter));
            }

            if (ps.getOrderByElements() != null && !ps.getOrderByElements().isEmpty()) {
                List<Bson> sorts = new ArrayList<>();
                for (OrderByElement ob : ps.getOrderByElements()) {
                    String name;
                    if (ob.getExpression() instanceof Column c) {
                        name = normalizeField(c.getFullyQualifiedName(), tableName, aliasName);
                    } else if (ob.getExpression() instanceof Function fn) {
                        name = fnKey(fn);
                    } else {
                        name = ob.getExpression().toString();
                    }
                    String sortField = sortFieldMap.getOrDefault(name, name);
                    if (countDistinctKeys.contains(sortField)) {
                        throw new SQLException("ORDER BY on COUNT(DISTINCT ...) is not supported");
                    }
                    sorts.add(ob.isAsc() ? Sorts.ascending(sortField) : Sorts.descending(sortField));
                }
                pipeline.add(Aggregates.sort(Sorts.orderBy(sorts)));
            }

            if (limitOffset.offset() > 0) {
                pipeline.add(Aggregates.skip(limitOffset.offset()));
            }
            if (limitOffset.hasLimit()) {
                pipeline.add(Aggregates.limit(limitOffset.limit()));
            }

            AggregateIterable<Document> agg = coll.aggregate(pipeline);
            if (queryTimeoutSeconds > 0) {
                agg = agg.maxTime(queryTimeoutSeconds, TimeUnit.SECONDS);
            }
            try (MongoCursor<Document> cursor = agg.iterator()) {
                while (cursor.hasNext()) {
                    Document raw = cursor.next();
                    Document idDoc = raw.get("_id") instanceof Document d ? d : null;
                    Document flat = new Document();
                    for (OutCol oc : outCols) {
                        Object val;
                        if (oc.fromGroupId()) {
                            val = idDoc != null ? idDoc.get(oc.groupKey()) : null;
                        } else if (oc.countDistinct()) {
                            Object setVal = raw.get(oc.outKey());
                            val = setVal instanceof Collection<?> c
                                    ? c.stream().filter(Objects::nonNull).count()
                                    : 0L;
                        } else {
                            val = raw.get(oc.outKey());
                        }
                        flat.append(oc.label(), val);
                    }
                    rows.add(flat);
                }
            }
        }

        List<MongoResultSetMetaData.ColumnMeta> metas = new ArrayList<>();
        for (OutCol oc : outCols) {
            int sqlType = inferColumnType(rows, oc.label());
            metas.add(new MongoResultSetMetaData.ColumnMeta(
                    oc.label(), oc.label(), tableName, sqlType, BsonValueConverter.inferSqlTypeName(sqlType)));
        }
        return new MongoResultSet(rows, metas, jdbcStatement);
    }

    private Document buildAccumulator(Function fn, String fnName, String tableName, String aliasName) throws SQLException {
        if ("COUNT".equals(fnName)) {
            if (fn.isDistinct()) {
                if (fn.isAllColumns() || fn.getParameters() == null || fn.getParameters().isEmpty()
                        || fn.getParameters().get(0) instanceof AllColumns) {
                    throw new SQLException("COUNT(DISTINCT ...) requires a column argument");
                }
                String field = extractFieldName(fn.getParameters().get(0), tableName, aliasName);
                rejectNumericArrayIndex(field, "COUNT(DISTINCT)");
                return new Document("$addToSet", "$" + field);
            }
            return new Document("$sum", 1);
        }
        if (fn.isDistinct()) {
            throw new SQLException(fnName + "(DISTINCT ...) is not supported");
        }
        if (fn.getParameters() == null || fn.getParameters().isEmpty()) {
            throw new SQLException(fnName + "() requires a field argument");
        }
        String field = extractFieldName(fn.getParameters().get(0), tableName, aliasName);
        rejectNumericArrayIndex(field, fnName + "()");
        String mongoOp = switch (fnName) {
            case "SUM" -> "$sum";
            case "AVG" -> "$avg";
            case "MIN" -> "$min";
            case "MAX" -> "$max";
            default -> throw new SQLException("Unsupported aggregate function: " + fnName);
        };
        return new Document(mongoOp, "$" + field);
    }

    private String resolveHavingField(Expression expr, String tableName, String aliasName,
                                      Document groupSpec, Map<String, String> fieldMap,
                                      Set<String> countDistinctKeys, AtomicInteger aggIdx) throws SQLException {
        if (expr instanceof Function fn) {
            if (fn.isDistinct()) {
                throw new SQLException("HAVING on " + fn.getName().toUpperCase() + "(DISTINCT ...) is not supported");
            }
            String key = fnKey(fn);
            String existing = fieldMap.get(key);
            if (existing != null) {
                return existing;
            }
            String fnName = fn.getName().toUpperCase();
            if (!SUPPORTED_AGGREGATES.contains(fnName)) {
                throw new SQLException("Unsupported aggregate function in HAVING: " + fn.getName());
            }
            String outKey = "agg_" + aggIdx.getAndIncrement();
            groupSpec.append(outKey, buildAccumulator(fn, fnName, tableName, aliasName));
            fieldMap.put(key, outKey);
            return outKey;
        }
        if (expr instanceof Column col) {
            String name = normalizeField(col.getFullyQualifiedName(), tableName, aliasName);
            String mapped = fieldMap.get(name);
            if (mapped == null) {
                throw new SQLException("Column or alias '" + name + "' is not available in HAVING");
            }
            if (countDistinctKeys.contains(mapped)) {
                throw new SQLException("HAVING on COUNT(DISTINCT ...) is not supported");
            }
            return mapped;
        }
        throw new SQLException("Unsupported HAVING expression: " + expr);
    }

    private static String fnKey(Function fn) {
        return fn.toString().replaceAll("\\s+", "").toUpperCase();
    }

    private record LimitOffset(boolean hasLimit, int limit, int offset) {
        boolean isZeroLimit() {
            return hasLimit && limit == 0;
        }
    }

    private LimitOffset resolveLimitOffset(PlainSelect ps, int maxRows, List<Object> params,
                                           AtomicInteger paramCursor) throws SQLException {
        boolean hasLimit = maxRows > 0;
        int limitVal = maxRows > 0 ? maxRows : 0;
        int offsetVal = 0;

        Top top = ps.getTop();
        Limit limit = ps.getLimit();
        Fetch fetch = ps.getFetch();

        int limitClauseCount = (top != null ? 1 : 0) + (limit != null ? 1 : 0) + (fetch != null ? 1 : 0);
        if (limitClauseCount > 1) {
            throw new SQLException("Cannot combine TOP, LIMIT, and FETCH in the same SELECT query");
        }

        if (top != null && top.getExpression() != null) {
            if (top.isPercentage()) {
                throw new SQLException("TOP PERCENT is not supported");
            }
            int parsed = evaluateNonNegativeInt(top.getExpression(), "TOP", params, paramCursor);
            limitVal = hasLimit ? Math.min(limitVal, parsed) : parsed;
            hasLimit = true;
        }

        if (limit != null && !limit.isLimitAll() && !limit.isLimitNull()) {
            if (limit.getRowCount() != null) {
                int parsed = evaluateNonNegativeInt(limit.getRowCount(), "LIMIT", params, paramCursor);
                limitVal = hasLimit ? Math.min(limitVal, parsed) : parsed;
                hasLimit = true;
            }
            if (limit.getOffset() != null) {
                offsetVal = evaluateNonNegativeInt(limit.getOffset(), "OFFSET", params, paramCursor);
            }
        }

        Offset offset = ps.getOffset();
        if (offset != null && offset.getOffset() != null) {
            offsetVal = evaluateNonNegativeInt(offset.getOffset(), "OFFSET", params, paramCursor);
        }

        if (fetch != null && fetch.getExpression() != null) {
            int parsed = evaluateNonNegativeInt(fetch.getExpression(), "FETCH", params, paramCursor);
            limitVal = hasLimit ? Math.min(limitVal, parsed) : parsed;
            hasLimit = true;
        }

        return new LimitOffset(hasLimit, limitVal, offsetVal);
    }

    private int evaluateNonNegativeInt(Expression expr, String clause, List<Object> params,
                                       AtomicInteger paramCursor) throws SQLException {
        Object val = evaluateLiteral(expr, params, paramCursor);
        if (!(val instanceof Number n)) {
            throw new SQLException(clause + " must be a numeric value, got: " + val);
        }
        int result = n.intValue();
        if (result < 0) {
            throw new SQLException(clause + " must be non-negative, got: " + result);
        }
        return result;
    }

    private int executeInsert(Insert insert, List<Object> params, AtomicInteger paramCursor) throws SQLException {
        Table table = insert.getTable();
        MongoCollection<Document> coll = resolveCollection(table);
        String tableName = stripQuotes(table.getName());

        Values values = insert.getValues();
        if (values == null || values.getExpressions() == null || values.getExpressions().isEmpty()) {
            throw new SQLException("INSERT must specify VALUES");
        }

        List<Column> columns = insert.getColumns();
        List<List<Expression>> rowsExprs = extractInsertRows(values.getExpressions());
        List<Document> docsToInsert = new ArrayList<>();

        for (List<Expression> rowExpr : rowsExprs) {
            if (columns == null || columns.isEmpty()) {
                if (rowExpr.size() != 1) {
                    throw new SQLException("INSERT without column list expects a single JSON document string");
                }
                Object raw = evaluateLiteral(rowExpr.get(0), params, paramCursor);
                if (!(raw instanceof String jsonStr)) {
                    throw new SQLException("INSERT without column list expects a JSON object string");
                }
                Object parsed = BsonValueConverter.parseJsonOrFallback(jsonStr);
                if (!(parsed instanceof Document doc)) {
                    throw new SQLException("Invalid JSON object in INSERT: " + jsonStr);
                }
                if (doc.get("_id") instanceof String s) {
                    doc.put("_id", BsonValueConverter.toMongoQueryValue("_id", s));
                }
                docsToInsert.add(doc);
            } else {
                if (rowExpr.size() != columns.size()) {
                    throw new SQLException("INSERT column count (" + columns.size()
                            + ") does not match value count (" + rowExpr.size() + ")");
                }
                Document doc = new Document();
                for (int i = 0; i < columns.size(); i++) {
                    String field = normalizeField(columns.get(i).getFullyQualifiedName(), tableName, null);
                    Object rawVal = evaluateLiteral(rowExpr.get(i), params, paramCursor);
                    if ("_id".equals(field) && (rawVal == null || (rawVal instanceof String s && s.isBlank()))) {
                        // Omit null/blank _id so MongoDB auto-generates a unique ObjectId (e.g. DBeaver Add Row).
                        continue;
                    }
                    Object mongoVal = BsonValueConverter.toMongoQueryValue(field, rawVal);
                    if (mongoVal instanceof String s) {
                        mongoVal = BsonValueConverter.parseJsonOrFallback(s);
                    }
                    putByPath(doc, field, mongoVal);
                }
                docsToInsert.add(doc);
            }
        }

        if (docsToInsert.size() == 1) {
            coll.insertOne(docsToInsert.get(0));
        } else {
            coll.insertMany(docsToInsert);
        }
        return docsToInsert.size();
    }

    private List<List<Expression>> extractInsertRows(ExpressionList<?> exprs) {
        List<List<Expression>> rows = new ArrayList<>();
        boolean allParenthesed = exprs.stream().allMatch(e -> e instanceof ParenthesedExpressionList<?>);
        if (allParenthesed) {
            for (Expression e : exprs) {
                ParenthesedExpressionList<?> pel = (ParenthesedExpressionList<?>) e;
                rows.add(new ArrayList<>(pel));
            }
        } else {
            rows.add(new ArrayList<>(exprs));
        }
        return rows;
    }

    private static void putByPath(Document root, String path, Object value) {
        if (!path.contains(".")) {
            root.put(path, value);
            return;
        }
        String[] parts = path.split("\\.");
        Document current = root;
        for (int i = 0; i < parts.length - 1; i++) {
            Object next = current.get(parts[i]);
            if (next instanceof Document existingDoc) {
                current = existingDoc;
            } else {
                Document nextDoc = new Document();
                current.put(parts[i], nextDoc);
                current = nextDoc;
            }
        }
        current.put(parts[parts.length - 1], value);
    }

    private int executeUpdate(Update update, List<Object> params, AtomicInteger paramCursor) throws SQLException {
        if (update.getLimit() != null) {
            throw new SQLException("LIMIT is not supported in UPDATE");
        }
        if ((update.getJoins() != null && !update.getJoins().isEmpty())
                || (update.getStartJoins() != null && !update.getStartJoins().isEmpty())
                || update.getFromItem() != null) {
            throw new SQLException("JOIN/FROM is not supported in UPDATE");
        }
        if (connection.isRequireWhere() && update.getWhere() == null) {
            throw new SQLException("UPDATE without a WHERE clause is blocked (requireWhere=true)");
        }
        Table table = update.getTable();
        MongoCollection<Document> coll = resolveCollection(table);
        String tableName = stripQuotes(table.getName());
        String aliasName = table.getAlias() != null ? stripQuotes(table.getAlias().getName()) : null;

        // Evaluate SET expressions first (parameters in SET precede parameters in WHERE).
        record SetAssignment(String field, Object rawVal) {}
        List<SetAssignment> assignments = new ArrayList<>();
        for (UpdateSet set : update.getUpdateSets()) {
            List<Column> cols = set.getColumns();
            ExpressionList<?> vals = set.getValues();
            if (cols.size() != vals.size()) {
                throw new SQLException("Mismatched columns and values in UPDATE SET");
            }
            for (int i = 0; i < cols.size(); i++) {
                String field = normalizeField(cols.get(i).getFullyQualifiedName(), tableName, aliasName);
                Object rawVal = evaluateLiteral(vals.get(i), params, paramCursor);
                assignments.add(new SetAssignment(field, rawVal));
            }
        }
        if (assignments.isEmpty()) {
            throw new SQLException("UPDATE must specify at least one SET assignment");
        }

        Bson filter = update.getWhere() != null
                ? translateWhere(update.getWhere(), tableName, aliasName, params, paramCursor)
                : new Document();

        // Sample one matching document only when a String value needs existing BSON type preservation.
        boolean needsSample = assignments.stream().anyMatch(a -> a.rawVal() instanceof String);
        Document sampleDoc = needsSample ? coll.find(filter).first() : null;

        List<Bson> updateOps = new ArrayList<>();
        for (SetAssignment a : assignments) {
            Object coerced = BsonValueConverter.coerceForUpdate(a.field(), a.rawVal(), sampleDoc);
            updateOps.add(Updates.set(a.field(), coerced));
        }

        UpdateResult result = coll.updateMany(filter, Updates.combine(updateOps));
        return (int) result.getMatchedCount();
    }

    private int executeDelete(Delete delete, List<Object> params, AtomicInteger paramCursor) throws SQLException {
        if (delete.getLimit() != null) {
            throw new SQLException("LIMIT is not supported in DELETE");
        }
        if (delete.getJoins() != null && !delete.getJoins().isEmpty()) {
            throw new SQLException("JOIN is not supported in DELETE");
        }
        if (connection.isRequireWhere() && delete.getWhere() == null) {
            throw new SQLException("DELETE without a WHERE clause is blocked (requireWhere=true)");
        }
        Table table = delete.getTable();
        MongoCollection<Document> coll = resolveCollection(table);
        String tableName = stripQuotes(table.getName());
        String aliasName = table.getAlias() != null ? stripQuotes(table.getAlias().getName()) : null;

        Bson filter = delete.getWhere() != null
                ? translateWhere(delete.getWhere(), tableName, aliasName, params, paramCursor)
                : new Document();

        DeleteResult result = coll.deleteMany(filter);
        return (int) result.getDeletedCount();
    }

    private MongoCollection<Document> resolveCollection(Table table) throws SQLException {
        String collName = stripQuotes(table.getName());
        String dbName = null;
        if (table.getSchemaName() != null && !table.getSchemaName().isBlank()) {
            dbName = stripQuotes(table.getSchemaName());
        } else if (table.getDatabase() != null && table.getDatabase().getDatabaseName() != null) {
            dbName = stripQuotes(table.getDatabase().getDatabaseName());
        }
        MongoDatabase db = (dbName != null && !dbName.isBlank())
                ? connection.getMongoClient().getDatabase(dbName)
                : connection.getActiveDatabase();
        return db.getCollection(collName);
    }

    private boolean isSingleCountFunction(List<SelectItem<?>> items) {
        if (items == null || items.size() != 1) {
            return false;
        }
        Expression expr = items.get(0).getExpression();
        return expr instanceof Function fn && "COUNT".equalsIgnoreCase(fn.getName());
    }

    private boolean hasAggregateFunctions(List<SelectItem<?>> items) {
        if (items == null) {
            return false;
        }
        for (SelectItem<?> item : items) {
            if (item.getExpression() instanceof Function fn
                    && SUPPORTED_AGGREGATES.contains(fn.getName().toUpperCase())) {
                return true;
            }
        }
        return false;
    }

    private boolean containsWildcard(List<SelectItem<?>> items) {
        return items.stream().anyMatch(si -> si.getExpression() instanceof AllColumns
                || si.getExpression() instanceof AllTableColumns);
    }

    private int inferColumnType(List<Document> docs, String path) {
        for (Document doc : docs) {
            Object val = BsonValueConverter.getByPath(doc, path);
            if (val != null) {
                return BsonValueConverter.inferSqlType(val);
            }
        }
        return Types.VARCHAR;
    }

    private Bson buildSafeProjection(List<SelectItem<?>> items, String tableName, String aliasName) throws SQLException {
        if (items == null || items.isEmpty() || containsWildcard(items)) {
            return null;
        }
        List<String> fields = new ArrayList<>();
        for (SelectItem<?> item : items) {
            String field = extractFieldName(item.getExpression(), tableName, aliasName);
            // Skip server-side projection when numeric array segments are present (e.g. MyProp.0.MyId).
            if (hasNumericSegment(field)) {
                return null;
            }
            fields.add(field);
        }
        // Skip server-side projection if any selected path is a prefix of another (avoids MongoDB path collision).
        for (int i = 0; i < fields.size(); i++) {
            String a = fields.get(i);
            for (int j = 0; j < fields.size(); j++) {
                if (i != j && fields.get(j).startsWith(a + ".")) {
                    return null;
                }
            }
        }
        return Projections.include(fields);
    }

    private List<MongoResultSetMetaData.ColumnMeta> buildSelectMeta(List<SelectItem<?>> items, List<Document> docs,
                                                                  String tableName, String aliasName) throws SQLException {
        if (items == null || items.isEmpty()) {
            return buildWildcardMeta(docs, tableName, Set.of());
        }

        // Track explicitly selected top-level fields so "SELECT name, *" pins "name" first without duplicating it.
        Set<String> explicitLabels = new HashSet<>();
        for (SelectItem<?> item : items) {
            Expression expr = item.getExpression();
            if (!(expr instanceof AllColumns) && !(expr instanceof AllTableColumns)) {
                String field = extractFieldName(expr, tableName, aliasName);
                String label = item.getAlias() != null ? stripQuotes(item.getAlias().getName()) : field;
                explicitLabels.add(label);
            }
        }

        List<MongoResultSetMetaData.ColumnMeta> metas = new ArrayList<>();
        for (SelectItem<?> item : items) {
            Expression expr = item.getExpression();
            if (expr instanceof AllColumns || expr instanceof AllTableColumns) {
                metas.addAll(buildWildcardMeta(docs, tableName, explicitLabels));
            } else {
                String field = extractFieldName(expr, tableName, aliasName);
                String label = item.getAlias() != null ? stripQuotes(item.getAlias().getName()) : field;
                int sqlType = inferColumnType(docs, field);
                metas.add(new MongoResultSetMetaData.ColumnMeta(
                        field, label, tableName, sqlType, BsonValueConverter.inferSqlTypeName(sqlType)));
            }
        }
        return metas;
    }

    private List<MongoResultSetMetaData.ColumnMeta> buildWildcardMeta(List<Document> docs, String tableName, Set<String> skipNames) {
        Map<String, Integer> colTypes = BsonValueConverter.inferColumnTypes(docs);
        List<MongoResultSetMetaData.ColumnMeta> metas = new ArrayList<>();
        for (Map.Entry<String, Integer> entry : colTypes.entrySet()) {
            if (skipNames.contains(entry.getKey())) {
                continue;
            }
            int sqlType = entry.getValue();
            metas.add(new MongoResultSetMetaData.ColumnMeta(
                    entry.getKey(), entry.getKey(), tableName, sqlType, BsonValueConverter.inferSqlTypeName(sqlType)));
        }
        return metas;
    }

    private interface FieldResolver {
        String resolve(Expression expr) throws SQLException;
    }

    private Bson translateWhere(Expression expr, String tableName, String aliasName,
                                List<Object> params, AtomicInteger paramCursor) throws SQLException {
        return translateFilter(expr, e -> extractFieldName(e, tableName, aliasName), false, params, paramCursor);
    }

    @SuppressWarnings("deprecation")
    private Bson translateFilter(Expression expr, FieldResolver fieldResolver, boolean allowFunctions,
                                 List<Object> params, AtomicInteger paramCursor) throws SQLException {
        if (expr instanceof Parenthesis p) {
            return translateFilter(p.getExpression(), fieldResolver, allowFunctions, params, paramCursor);
        }
        if (expr instanceof ParenthesedExpressionList<?> pel && pel.size() == 1) {
            return translateFilter(pel.get(0), fieldResolver, allowFunctions, params, paramCursor);
        }
        if (expr instanceof AndExpression and) {
            return Filters.and(
                    translateFilter(and.getLeftExpression(), fieldResolver, allowFunctions, params, paramCursor),
                    translateFilter(and.getRightExpression(), fieldResolver, allowFunctions, params, paramCursor)
            );
        }
        if (expr instanceof OrExpression or) {
            return Filters.or(
                    translateFilter(or.getLeftExpression(), fieldResolver, allowFunctions, params, paramCursor),
                    translateFilter(or.getRightExpression(), fieldResolver, allowFunctions, params, paramCursor)
            );
        }
        if (expr instanceof NotExpression not) {
            return Filters.nor(translateFilter(not.getExpression(), fieldResolver, allowFunctions, params, paramCursor));
        }
        if (expr instanceof ComparisonOperator cmp) {
            return translateComparison(cmp, fieldResolver, allowFunctions, params, paramCursor);
        }
        if (expr instanceof IsNullExpression isNull) {
            String field = fieldResolver.resolve(isNull.getLeftExpression());
            return isNull.isNot() ? Filters.ne(field, null) : Filters.eq(field, null);
        }
        if (expr instanceof LikeExpression like) {
            String field = fieldResolver.resolve(like.getLeftExpression());
            Object raw = evaluateLiteral(like.getRightExpression(), params, paramCursor);
            String regex = BsonValueConverter.sqlLikeToRegex(raw != null ? raw.toString() : "");
            Bson regexFilter = Filters.regex(field, Pattern.compile(regex, Pattern.CASE_INSENSITIVE | Pattern.DOTALL));
            return like.isNot() ? Filters.not(regexFilter) : regexFilter;
        }
        if (expr instanceof Between between) {
            String field = fieldResolver.resolve(between.getLeftExpression());
            Object start = BsonValueConverter.toMongoQueryValue(field, evaluateLiteral(between.getBetweenExpressionStart(), params, paramCursor));
            Object end = BsonValueConverter.toMongoQueryValue(field, evaluateLiteral(between.getBetweenExpressionEnd(), params, paramCursor));
            if (between.isNot()) {
                return Filters.or(Filters.lt(field, start), Filters.gt(field, end));
            }
            return Filters.and(Filters.gte(field, start), Filters.lte(field, end));
        }
        if (expr instanceof InExpression inExpr) {
            String field = fieldResolver.resolve(inExpr.getLeftExpression());
            Expression right = inExpr.getRightExpression();
            if (!(right instanceof ExpressionList<?> list)) {
                throw new SQLException("IN clause must contain a literal list");
            }
            List<Object> values = new ArrayList<>();
            for (Expression item : list) {
                Object val = BsonValueConverter.toMongoQueryValue(field, evaluateLiteral(item, params, paramCursor));
                if (BsonValueConverter.isUuidString(val)) {
                    values.addAll(BsonValueConverter.uuidQueryCandidates((String) val));
                } else {
                    values.add(val);
                }
            }
            return inExpr.isNot() ? Filters.nin(field, values) : Filters.in(field, values);
        }

        if (expr instanceof BooleanValue bv) {
            return bv.getValue() ? new Document() : Filters.in("_id", List.of());
        }
        if (expr instanceof Column col) {
            String rawName = col.getColumnName();
            if ("true".equalsIgnoreCase(rawName)) {
                return new Document();
            }
            if ("false".equalsIgnoreCase(rawName)) {
                return Filters.in("_id", List.of());
            }
            return Filters.eq(fieldResolver.resolve(col), Boolean.TRUE);
        }

        throw new SQLException("Unsupported filter expression: " + expr);
    }

    private boolean isFieldExpression(Expression expr, boolean allowFunctions) {
        return expr instanceof Column || (allowFunctions && expr instanceof Function);
    }

    private Bson translateComparison(ComparisonOperator cmp, FieldResolver fieldResolver, boolean allowFunctions,
                                     List<Object> params, AtomicInteger paramCursor) throws SQLException {
        Expression left = cmp.getLeftExpression();
        Expression right = cmp.getRightExpression();
        boolean flipped = false;

        if (!isFieldExpression(left, allowFunctions) && isFieldExpression(right, allowFunctions)) {
            Expression tmp = left;
            left = right;
            right = tmp;
            flipped = true;
        } else if (!isFieldExpression(left, allowFunctions)) {
            Object lv = evaluateLiteral(left, params, paramCursor);
            Object rv = evaluateLiteral(right, params, paramCursor);
            if (cmp instanceof EqualsTo) {
                return Objects.equals(lv, rv) ? new Document() : Filters.in("_id", List.of());
            }
            if (cmp instanceof NotEqualsTo) {
                return !Objects.equals(lv, rv) ? new Document() : Filters.in("_id", List.of());
            }
            throw new SQLException("Unsupported constant comparison: " + cmp);
        }

        String field = fieldResolver.resolve(left);
        Object val = BsonValueConverter.toMongoQueryValue(field, evaluateLiteral(right, params, paramCursor));

        if (cmp instanceof EqualsTo) {
            if ("[]".equals(val)) {
                return Filters.or(Filters.eq(field, List.of()), Filters.eq(field, "[]"));
            }
            if ("{}".equals(val)) {
                return Filters.or(Filters.eq(field, new Document()), Filters.eq(field, "{}"));
            }
            if (BsonValueConverter.isUuidString(val)) {
                return Filters.in(field, BsonValueConverter.uuidQueryCandidates((String) val));
            }
            return Filters.eq(field, val);
        }
        if (cmp instanceof NotEqualsTo) {
            if ("[]".equals(val)) {
                return Filters.and(Filters.ne(field, null), Filters.ne(field, List.of()), Filters.ne(field, "[]"));
            }
            if ("{}".equals(val)) {
                return Filters.and(Filters.ne(field, null), Filters.ne(field, new Document()), Filters.ne(field, "{}"));
            }
            if (BsonValueConverter.isUuidString(val)) {
                return Filters.nin(field, BsonValueConverter.uuidQueryCandidates((String) val));
            }
            return Filters.ne(field, val);
        }
        if (cmp instanceof GreaterThan) return flipped ? Filters.lt(field, val) : Filters.gt(field, val);
        if (cmp instanceof GreaterThanEquals) return flipped ? Filters.lte(field, val) : Filters.gte(field, val);
        if (cmp instanceof MinorThan) return flipped ? Filters.gt(field, val) : Filters.lt(field, val);
        if (cmp instanceof MinorThanEquals) return flipped ? Filters.gte(field, val) : Filters.lte(field, val);
        throw new SQLException("Unsupported comparison operator: " + cmp);
    }

    private Object evaluateLiteral(Expression expr, List<Object> params, AtomicInteger paramCursor) throws SQLException {
        if (expr instanceof Parenthesis p) {
            return evaluateLiteral(p.getExpression(), params, paramCursor);
        }
        if (expr instanceof ParenthesedExpressionList<?> pel && pel.size() == 1) {
            return evaluateLiteral(pel.get(0), params, paramCursor);
        }
        if (expr instanceof StringValue sv) {
            return sv.getValue();
        }
        if (expr instanceof LongValue lv) {
            return lv.getValue();
        }
        if (expr instanceof DoubleValue dv) {
            return dv.getValue();
        }
        if (expr instanceof BooleanValue bv) {
            return bv.getValue();
        }
        if (expr instanceof NullValue) {
            return null;
        }
        if (expr instanceof SignedExpression se) {
            Object inner = evaluateLiteral(se.getExpression(), params, paramCursor);
            if ('-' == se.getSign()) {
                if (inner instanceof Long l) return -l;
                if (inner instanceof Integer i) return -i;
                if (inner instanceof Double d) return -d;
            }
            return inner;
        }
        if (expr instanceof Column col) {
            String name = col.getColumnName();
            if ("true".equalsIgnoreCase(name)) {
                return Boolean.TRUE;
            }
            if ("false".equalsIgnoreCase(name)) {
                return Boolean.FALSE;
            }
            if ("null".equalsIgnoreCase(name)) {
                return null;
            }
        }
        if (expr instanceof JdbcParameter jp) {
            int idx = jp.getIndex() != null ? jp.getIndex() - 1 : paramCursor.getAndIncrement();
            if (params == null || idx < 0 || idx >= params.size()) {
                throw new SQLException("Missing JDBC parameter at index " + (idx + 1));
            }
            return params.get(idx);
        }
        throw new SQLException("Unsupported literal/parameter expression: " + expr);
    }

    private String extractFieldName(Expression expr, String tableName, String aliasName) throws SQLException {
        if (expr instanceof Column col) {
            return normalizeField(col.getFullyQualifiedName(), tableName, aliasName);
        }
        throw new SQLException("Expected column name, got: " + expr);
    }

    private String normalizeField(String rawField, String tableName, String aliasName) {
        String cleaned = stripQuotes(rawField);
        if (aliasName != null && cleaned.startsWith(aliasName + ".")) {
            return cleaned.substring(aliasName.length() + 1);
        }
        if (tableName != null && cleaned.startsWith(tableName + ".")) {
            return cleaned.substring(tableName.length() + 1);
        }
        return cleaned;
    }

    /**
     * Rewrites unquoted array bracket paths such as MyProp[0].MyId -> "MyProp.0.MyId"
     * and MyProp[$].MyId / MyProp[*].MyId -> "MyProp.MyId" so JSQLParser accepts them
     * and MongoDB executes them natively.
     */
    static String normalizeArrayBracketPaths(String sql) {
        if (sql == null || sql.indexOf('[') < 0) {
            return sql;
        }
        StringBuilder out = new StringBuilder(sql.length() + 16);
        int n = sql.length();
        int i = 0;
        while (i < n) {
            char c = sql.charAt(i);
            // Skip line comments (-- ...)
            if (c == '-' && i + 1 < n && sql.charAt(i + 1) == '-') {
                while (i < n && sql.charAt(i) != '\n') {
                    out.append(sql.charAt(i++));
                }
                continue;
            }
            // Skip block comments (/* ... */)
            if (c == '/' && i + 1 < n && sql.charAt(i + 1) == '*') {
                out.append("/*");
                i += 2;
                while (i < n) {
                    if (sql.charAt(i) == '*' && i + 1 < n && sql.charAt(i + 1) == '/') {
                        out.append("*/");
                        i += 2;
                        break;
                    }
                    out.append(sql.charAt(i++));
                }
                continue;
            }
            // Copy quoted literals and identifiers untouched
            if (c == '\'' || c == '"' || c == '`') {
                char quote = c;
                out.append(c);
                i++;
                while (i < n) {
                    char q = sql.charAt(i);
                    out.append(q);
                    i++;
                    if (q == quote) {
                        if (quote == '\'' && i < n && sql.charAt(i) == '\'') {
                            out.append('\'');
                            i++;
                            continue;
                        }
                        break;
                    }
                }
                continue;
            }
            if (isIdentStart(c)) {
                int start = i;
                StringBuilder path = new StringBuilder();
                boolean hadBracket = false;
                int cursor = i;
                while (cursor < n) {
                    int segStart = cursor;
                    while (cursor < n && isIdentPart(sql.charAt(cursor))) {
                        cursor++;
                    }
                    if (cursor == segStart) {
                        break;
                    }
                    if (!path.isEmpty()) {
                        path.append('.');
                    }
                    path.append(sql, segStart, cursor);

                    while (cursor < n && sql.charAt(cursor) == '[') {
                        int close = sql.indexOf(']', cursor + 1);
                        if (close < 0) {
                            break;
                        }
                        String inside = sql.substring(cursor + 1, close).trim();
                        if (inside.isEmpty() || "$".equals(inside) || "*".equals(inside)) {
                            hadBracket = true;
                            cursor = close + 1;
                        } else if (isAllDigits(inside)) {
                            hadBracket = true;
                            path.append('.').append(inside);
                            cursor = close + 1;
                        } else {
                            break;
                        }
                    }

                    if (cursor + 1 < n && sql.charAt(cursor) == '.' && isIdentStart(sql.charAt(cursor + 1))) {
                        cursor++;
                    } else {
                        break;
                    }
                }
                if (hadBracket) {
                    out.append('"').append(path).append('"');
                } else {
                    out.append(sql, start, cursor);
                }
                i = cursor;
                continue;
            }
            out.append(c);
            i++;
        }
        return out.toString();
    }

    private static boolean isIdentStart(char c) {
        return Character.isLetter(c) || c == '_';
    }

    private static boolean isIdentPart(char c) {
        return Character.isLetterOrDigit(c) || c == '_';
    }

    private static boolean hasNumericSegment(String field) {
        for (String segment : field.split("\\.")) {
            if (isAllDigits(segment)) {
                return true;
            }
        }
        return false;
    }

    private static void rejectNumericArrayIndex(String field, String context) throws SQLException {
        if (hasNumericSegment(field)) {
            throw new SQLException("Numeric array index path '" + field + "' is not supported in " + context);
        }
    }

    private static boolean isAllDigits(String s) {
        if (s.isEmpty()) {
            return false;
        }
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c < '0' || c > '9') {
                return false;
            }
        }
        return true;
    }

    private static String stripQuotes(String s) {
        if (s == null) {
            return null;
        }
        StringBuilder sb = new StringBuilder(s.length());
        char quote = 0;
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (quote == 0) {
                if (c == '"' || c == '`') {
                    quote = c;
                } else if (!Character.isWhitespace(c)) {
                    sb.append(c);
                }
            } else if (c == quote) {
                quote = 0;
            } else {
                sb.append(c);
            }
        }
        return sb.toString();
    }
}
