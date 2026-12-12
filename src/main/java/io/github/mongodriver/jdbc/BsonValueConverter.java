package io.github.mongodriver.jdbc;

import org.bson.Document;
import org.bson.json.JsonMode;
import org.bson.json.JsonWriterSettings;
import org.bson.types.Decimal128;
import org.bson.types.ObjectId;

import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

/**
 * Utility for converting between BSON/MongoDB types and JDBC/Java types,
 * extracting nested dot-notation paths, and preserving original BSON types on updates.
 */
public final class BsonValueConverter {

    private static final Pattern OBJECT_ID_HEX = Pattern.compile("^[0-9a-fA-F]{24}$");
    private static final JsonWriterSettings RELAXED_JSON = JsonWriterSettings.builder()
            .outputMode(JsonMode.RELAXED)
            .build();

    private BsonValueConverter() {
    }

    /**
     * Extracts a value from a Document by literal key first, falling back to dot notation (e.g. "address.city").
     */
    public static Object getByPath(Document doc, String path) {
        if (doc == null || path == null) {
            return null;
        }
        if (doc.containsKey(path) || !path.contains(".")) {
            return doc.get(path);
        }
        String[] parts = path.split("\\.");
        Object current = doc;
        for (String part : parts) {
            if (current instanceof Document d) {
                current = d.get(part);
            } else {
                return null;
            }
        }
        return current;
    }

    /**
     * Converts a BSON value into a JDBC-friendly Java value.
     */
    public static Object toJdbcValue(Object value) {
        if (value == null) {
            return null;
        }
        if (value instanceof ObjectId oid) {
            return oid.toHexString();
        }
        if (value instanceof Decimal128 dec) {
            return dec.bigDecimalValue();
        }
        if (value instanceof Date date && !(value instanceof Timestamp)) {
            return new Timestamp(date.getTime());
        }
        if (value instanceof Document doc) {
            return doc.toJson(RELAXED_JSON);
        }
        if (value instanceof List<?> list) {
            String json = new Document("v", list).toJson(RELAXED_JSON);
            int start = json.indexOf('[');
            int end = json.lastIndexOf(']');
            return (start >= 0 && end >= start) ? json.substring(start, end + 1) : "[]";
        }
        return value;
    }

    /**
     * Converts a SQL literal or JDBC parameter value for MongoDB filtering/inserting.
     * - Converts 24-char hex strings for "_id" into ObjectId.
     * - Converts java.sql.Date/Time/Timestamp into java.util.Date so MongoDB's DateCodec accepts them.
     */
    public static Object toMongoQueryValue(String fieldName, Object rawValue) {
        if (rawValue == null) {
            return null;
        }
        if ("_id".equals(fieldName) && rawValue instanceof String s && OBJECT_ID_HEX.matcher(s).matches()) {
            return new ObjectId(s);
        }
        if (rawValue instanceof java.sql.Date || rawValue instanceof java.sql.Time || rawValue instanceof Timestamp) {
            return new Date(((Date) rawValue).getTime());
        }
        return rawValue;
    }

    /**
     * Coerces an UPDATE value to preserve the target field's existing BSON type when a client
     * sends a String (e.g. from a table grid editor), and strictly validates JSON objects/arrays
     * when updating an existing Document or List field.
     */
    public static Object coerceForUpdate(String fieldName, Object rawValue, Document sampleDoc) throws SQLException {
        Object base = toMongoQueryValue(fieldName, rawValue);
        if (!(base instanceof String s)) {
            return base;
        }

        Object existing = sampleDoc != null ? getByPath(sampleDoc, fieldName) : null;
        String trimmed = s.trim();

        if (existing instanceof Document) {
            Object parsed = parseJsonOrFallback(s);
            if (!(parsed instanceof Document)) {
                throw new SQLException("Invalid JSON object for field '" + fieldName + "'");
            }
            return parsed;
        }
        if (existing instanceof List<?>) {
            Object parsed = parseJsonOrFallback(s);
            if (!(parsed instanceof List<?>)) {
                throw new SQLException("Invalid JSON array for field '" + fieldName + "'");
            }
            return parsed;
        }

        if (existing != null) {
            try {
                if (existing instanceof Integer) {
                    return Integer.valueOf(trimmed);
                }
                if (existing instanceof Long) {
                    return Long.valueOf(trimmed);
                }
                if (existing instanceof Double || existing instanceof Float) {
                    return Double.valueOf(trimmed);
                }
                if (existing instanceof Decimal128) {
                    return Decimal128.parse(trimmed);
                }
                if (existing instanceof Boolean) {
                    if ("true".equalsIgnoreCase(trimmed)) return Boolean.TRUE;
                    if ("false".equalsIgnoreCase(trimmed)) return Boolean.FALSE;
                }
                if (existing instanceof ObjectId && OBJECT_ID_HEX.matcher(trimmed).matches()) {
                    return new ObjectId(trimmed);
                }
                if (existing instanceof Date) {
                    Date parsed = parseDateOrNull(trimmed);
                    return parsed != null ? parsed : s;
                }
                if (existing instanceof String) {
                    return s;
                }
            } catch (Exception ignored) {
                return s;
            }
        }

        return parseJsonOrFallback(s);
    }

    /**
     * Parses a JSON object ("{...}") or JSON array ("[...]") string into BSON Document / List.
     * Returns the original string if it is not a JSON object/array or cannot be parsed.
     */
    public static Object parseJsonOrFallback(String raw) {
        if (raw == null) {
            return null;
        }
        String trimmed = raw.trim();
        try {
            if (trimmed.startsWith("{") && trimmed.endsWith("}")) {
                return Document.parse(trimmed);
            }
            if (trimmed.startsWith("[") && trimmed.endsWith("]")) {
                Document wrapper = Document.parse("{\"v\":" + trimmed + "}");
                return wrapper.get("v");
            }
        } catch (Exception ignored) {
            // Not valid JSON; keep as plain string.
        }
        return raw;
    }

    public static Date parseDateOrNull(String raw) {
        if (raw == null) {
            return null;
        }
        String trimmed = raw.trim();
        try {
            return Date.from(Instant.parse(trimmed));
        } catch (Exception ignored) {
        }
        try {
            return new Date(Timestamp.valueOf(trimmed).getTime());
        } catch (Exception ignored) {
        }
        return null;
    }

    /**
     * Infers JDBC SQL types for all top-level fields observed across the sampled documents,
     * preserving field order with "_id" first.
     */
    public static Map<String, Integer> inferColumnTypes(Iterable<Document> docs) {
        Map<String, Integer> colTypes = new LinkedHashMap<>();
        colTypes.put("_id", Types.VARCHAR);
        for (Document doc : docs) {
            for (Map.Entry<String, Object> entry : doc.entrySet()) {
                String key = entry.getKey();
                Object val = entry.getValue();
                if (val == null) {
                    colTypes.putIfAbsent(key, null);
                } else {
                    colTypes.putIfAbsent(key, inferSqlType(val));
                }
            }
        }
        colTypes.replaceAll((k, v) -> v != null ? v : Types.VARCHAR);
        return colTypes;
    }

    public static int inferSqlType(Object value) {
        if (value == null) {
            return Types.VARCHAR;
        }
        if (value instanceof Integer) {
            return Types.INTEGER;
        }
        if (value instanceof Long) {
            return Types.BIGINT;
        }
        if (value instanceof Double || value instanceof Float) {
            return Types.DOUBLE;
        }
        if (value instanceof Decimal128 || value instanceof java.math.BigDecimal) {
            return Types.DECIMAL;
        }
        if (value instanceof Boolean) {
            return Types.BOOLEAN;
        }
        if (value instanceof Date) {
            return Types.TIMESTAMP;
        }
        return Types.VARCHAR;
    }

    public static String inferSqlTypeName(int sqlType) {
        return switch (sqlType) {
            case Types.SMALLINT -> "SMALLINT";
            case Types.INTEGER -> "INT";
            case Types.BIGINT -> "BIGINT";
            case Types.DOUBLE -> "DOUBLE";
            case Types.DECIMAL -> "DECIMAL";
            case Types.BOOLEAN -> "BOOLEAN";
            case Types.TIMESTAMP -> "TIMESTAMP";
            default -> "VARCHAR";
        };
    }

    public static String sqlLikeToRegex(String likePattern) {
        if (likePattern == null) {
            return ".*";
        }
        StringBuilder sb = new StringBuilder("^");
        boolean lastWasWildcard = false;
        for (int i = 0; i < likePattern.length(); i++) {
            char c = likePattern.charAt(i);
            if (c == '%') {
                if (!lastWasWildcard) {
                    sb.append(".*");
                    lastWasWildcard = true;
                }
                continue;
            }
            lastWasWildcard = false;
            switch (c) {
                case '_' -> sb.append(".");
                case '\\', '^', '$', '.', '|', '?', '*', '+', '(', ')', '[', ']', '{', '}' -> sb.append('\\').append(c);
                default -> sb.append(c);
            }
        }
        sb.append("$");
        return sb.toString();
    }
}
