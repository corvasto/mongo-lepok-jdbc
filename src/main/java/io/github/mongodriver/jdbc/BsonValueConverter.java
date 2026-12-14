package io.github.mongodriver.jdbc;

import org.bson.BsonBinarySubType;
import org.bson.Document;
import org.bson.json.JsonMode;
import org.bson.json.JsonWriterSettings;
import org.bson.types.Binary;
import org.bson.types.Decimal128;
import org.bson.types.ObjectId;

import java.nio.ByteBuffer;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Pattern;

/**
 * Utility for converting between BSON/MongoDB types and JDBC/Java types,
 * extracting nested dot-notation paths, and preserving original BSON types on updates.
 */
public final class BsonValueConverter {

    private static final Pattern OBJECT_ID_HEX = Pattern.compile("^[0-9a-fA-F]{24}$");
    private static final Pattern UUID_PATTERN = Pattern.compile(
            "^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$");
    private static final Pattern ISO_INSTANT_PATTERN = Pattern.compile(
            "^\\d{4}-\\d{2}-\\d{2}T\\d{2}:\\d{2}:\\d{2}(?:\\.\\d+)?(?:Z|[+-]\\d{2}:\\d{2})$");
    private static final JsonWriterSettings DISPLAY_JSON = JsonWriterSettings.builder()
            .outputMode(JsonMode.RELAXED)
            .objectIdConverter((oid, writer) -> writer.writeString(oid.toHexString()))
            .dateTimeConverter((millis, writer) -> writer.writeString(Instant.ofEpochMilli(millis).toString()))
            .decimal128Converter((dec, writer) -> writer.writeNumber(dec.toString()))
            .binaryConverter((bin, writer) -> {
                UUID uuid = binaryToUuid(bin.getType(), bin.getData());
                if (uuid != null) {
                    writer.writeString(uuid.toString());
                } else {
                    writer.writeString(Base64.getEncoder().encodeToString(bin.getData()));
                }
            })
            .build();

    private BsonValueConverter() {
    }

    /**
     * Extracts a value from a Document by literal key first, falling back to dot notation
     * (including array indices like "MyProp.0.MyId" and array projections like "MyProp.MyId").
     */
    public static Object getByPath(Document doc, String path) {
        if (doc == null || path == null) {
            return null;
        }
        if (doc.containsKey(path) || !path.contains(".")) {
            return doc.get(path);
        }
        String[] parts = path.split("\\.");
        return getByPathParts(doc, parts, 0);
    }

    private static Object getByPathParts(Object current, String[] parts, int idx) {
        if (current == null) {
            return null;
        }
        if (idx >= parts.length) {
            return current;
        }
        String part = parts[idx];
        if (current instanceof Document d) {
            return getByPathParts(d.get(part), parts, idx + 1);
        }
        if (current instanceof List<?> list) {
            Integer arrayIdx = parseNonNegativeIntOrNull(part);
            if (arrayIdx != null) {
                return arrayIdx < list.size() ? getByPathParts(list.get(arrayIdx), parts, idx + 1) : null;
            }
            List<Object> projected = new ArrayList<>();
            for (Object elem : list) {
                Object val = getByPathParts(elem, parts, idx);
                if (val != null) {
                    projected.add(val);
                }
            }
            return projected.isEmpty() ? null : projected;
        }
        return null;
    }

    private static Integer parseNonNegativeIntOrNull(String s) {
        if (s == null || s.isEmpty()) {
            return null;
        }
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c < '0' || c > '9') {
                return null;
            }
        }
        try {
            return Integer.parseInt(s);
        } catch (NumberFormatException e) {
            return null;
        }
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
        if (value instanceof UUID uuid) {
            return uuid.toString();
        }
        if (value instanceof Binary bin) {
            UUID uuid = binaryToUuid(bin.getType(), bin.getData());
            return uuid != null ? uuid.toString() : Base64.getEncoder().encodeToString(bin.getData());
        }
        if (value instanceof Decimal128 dec) {
            return dec.bigDecimalValue();
        }
        if (value instanceof Date date && !(value instanceof Timestamp)) {
            return new Timestamp(date.getTime());
        }
        if (value instanceof Document doc) {
            return doc.toJson(DISPLAY_JSON);
        }
        if (value instanceof List<?> list) {
            String json = new Document("v", list).toJson(DISPLAY_JSON);
            int start = json.indexOf('[');
            int end = json.lastIndexOf(']');
            return (start >= 0 && end >= start) ? json.substring(start, end + 1) : "[]";
        }
        return value;
    }

    public static boolean isUuidString(Object value) {
        return value instanceof String s && UUID_PATTERN.matcher(s.trim()).matches();
    }

    public static UUID binaryToUuid(byte subType, byte[] data) {
        if (data == null || data.length != 16) {
            return null;
        }
        if (subType == BsonBinarySubType.UUID_STANDARD.getValue()
                || subType == BsonBinarySubType.UUID_LEGACY.getValue()) {
            ByteBuffer bb = ByteBuffer.wrap(data);
            return new UUID(bb.getLong(), bb.getLong());
        }
        return null;
    }

    public static Binary uuidToBinary(String uuidStr, BsonBinarySubType subType) {
        UUID uuid = UUID.fromString(uuidStr.trim());
        ByteBuffer bb = ByteBuffer.allocate(16);
        bb.putLong(uuid.getMostSignificantBits());
        bb.putLong(uuid.getLeastSignificantBits());
        return new Binary(subType, bb.array());
    }

    public static List<Object> uuidQueryCandidates(String uuidStr) {
        return List.of(
                uuidStr,
                uuidToBinary(uuidStr, BsonBinarySubType.UUID_STANDARD),
                uuidToBinary(uuidStr, BsonBinarySubType.UUID_LEGACY)
        );
    }

    /**
     * Converts a SQL literal or JDBC parameter value for MongoDB filtering/inserting.
     * - Converts 24-char hex strings for "_id" into ObjectId.
     * - Converts java.sql.Date/Time/Timestamp and strict ISO-8601 instant strings into java.util.Date.
     */
    public static Object toMongoQueryValue(String fieldName, Object rawValue) {
        if (rawValue == null) {
            return null;
        }
        if ("_id".equals(fieldName) && rawValue instanceof String s && OBJECT_ID_HEX.matcher(s).matches()) {
            return new ObjectId(s);
        }
        if (rawValue instanceof UUID uuid) {
            return uuidToBinary(uuid.toString(), BsonBinarySubType.UUID_STANDARD);
        }
        if (rawValue instanceof java.sql.Date || rawValue instanceof java.sql.Time || rawValue instanceof Timestamp) {
            return new Date(((Date) rawValue).getTime());
        }
        if (rawValue instanceof String s && ISO_INSTANT_PATTERN.matcher(s.trim()).matches()) {
            try {
                return Date.from(OffsetDateTime.parse(s.trim()).toInstant());
            } catch (Exception ignored) {
            }
        }
        return rawValue;
    }

    /**
     * Coerces an UPDATE value to preserve the target field's existing BSON type when a client
     * sends a String (e.g. from a table grid editor), and strictly validates JSON objects/arrays
     * when updating an existing Document or List field.
     */
    public static Object coerceForUpdate(String fieldName, Object rawValue, Document sampleDoc) throws SQLException {
        Object existing = sampleDoc != null ? getByPath(sampleDoc, fieldName) : null;
        if (existing instanceof String && rawValue instanceof String s) {
            return s;
        }

        Object base = toMongoQueryValue(fieldName, rawValue);
        if (!(base instanceof String s)) {
            return base;
        }

        String trimmed = s.trim();

        if (existing instanceof Document existingDoc) {
            Object parsed = parseJsonOrFallback(s);
            if (!(parsed instanceof Document parsedDoc)) {
                throw new SQLException("Invalid JSON object for field '" + fieldName + "'");
            }
            return preserveNestedTypes(parsedDoc, existingDoc);
        }
        if (existing instanceof List<?> existingList) {
            Object parsed = parseJsonOrFallback(s);
            if (!(parsed instanceof List<?> parsedList)) {
                throw new SQLException("Invalid JSON array for field '" + fieldName + "'");
            }
            return preserveNestedListTypes(parsedList, existingList);
        }

        if (existing instanceof Binary existingBin) {
            return coerceBinaryString(fieldName, trimmed, existingBin);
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
                if (existing instanceof UUID && UUID_PATTERN.matcher(trimmed).matches()) {
                    return uuidToBinary(trimmed, BsonBinarySubType.UUID_STANDARD);
                }
                if (existing instanceof Date) {
                    Date parsed = parseDateOrNull(trimmed);
                    return parsed != null ? parsed : s;
                }
            } catch (Exception ignored) {
                return s;
            }
        }

        return parseJsonOrFallback(s);
    }

    private static Object coerceBinaryString(String fieldName, String trimmed, Binary existingBin) throws SQLException {
        byte subType = existingBin.getType();
        if (subType == BsonBinarySubType.UUID_STANDARD.getValue()
                || subType == BsonBinarySubType.UUID_LEGACY.getValue()) {
            if (!UUID_PATTERN.matcher(trimmed).matches()) {
                throw new SQLException("Invalid UUID for field '" + fieldName + "': " + trimmed);
            }
            BsonBinarySubType target = subType == BsonBinarySubType.UUID_STANDARD.getValue()
                    ? BsonBinarySubType.UUID_STANDARD
                    : BsonBinarySubType.UUID_LEGACY;
            return uuidToBinary(trimmed, target);
        }
        try {
            return new Binary(subType, Base64.getDecoder().decode(trimmed));
        } catch (IllegalArgumentException e) {
            throw new SQLException("Invalid Base64 binary value for field '" + fieldName + "'", e);
        }
    }

    private static Document preserveNestedTypes(Document parsed, Document existing) throws SQLException {
        for (Map.Entry<String, Object> entry : parsed.entrySet()) {
            String key = entry.getKey();
            Object newVal = entry.getValue();
            Object oldVal = existing.get(key);
            if (newVal == null || oldVal == null) {
                continue;
            }
            entry.setValue(preserveNestedValue(key, newVal, oldVal));
        }
        return parsed;
    }

    private static List<Object> preserveNestedListTypes(List<?> parsedList, List<?> existingList) throws SQLException {
        List<Object> result = new ArrayList<>(parsedList.size());
        Object fallbackTemplate = existingList.isEmpty() ? null : existingList.get(0);
        for (int i = 0; i < parsedList.size(); i++) {
            Object newVal = parsedList.get(i);
            Object oldVal = i < existingList.size() ? existingList.get(i) : fallbackTemplate;
            result.add(newVal != null && oldVal != null ? preserveNestedValue("[" + i + "]", newVal, oldVal) : newVal);
        }
        return result;
    }

    private static Object preserveNestedValue(String fieldName, Object newVal, Object oldVal) throws SQLException {
        if (newVal instanceof Document newDoc && oldVal instanceof Document oldDoc) {
            return preserveNestedTypes(newDoc, oldDoc);
        }
        if (newVal instanceof List<?> newList && oldVal instanceof List<?> oldList) {
            return preserveNestedListTypes(newList, oldList);
        }
        if (newVal instanceof String s) {
            String trimmed = s.trim();
            if (oldVal instanceof Binary oldBin) {
                return coerceBinaryString(fieldName, trimmed, oldBin);
            }
            try {
                if (oldVal instanceof UUID && UUID_PATTERN.matcher(trimmed).matches()) {
                    return uuidToBinary(trimmed, BsonBinarySubType.UUID_STANDARD);
                }
                if (oldVal instanceof Date) {
                    Date parsed = parseDateOrNull(trimmed);
                    if (parsed != null) return parsed;
                }
                if (oldVal instanceof ObjectId && OBJECT_ID_HEX.matcher(trimmed).matches()) {
                    return new ObjectId(trimmed);
                }
                if (oldVal instanceof Decimal128) {
                    return Decimal128.parse(trimmed);
                }
            } catch (Exception ignored) {
                return s;
            }
        }
        if (newVal instanceof Number n && oldVal instanceof Decimal128) {
            try {
                return Decimal128.parse(n.toString());
            } catch (Exception ignored) {
                return newVal;
            }
        }
        if (newVal instanceof Integer i && oldVal instanceof Long) {
            return i.longValue();
        }
        return newVal;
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
            return Date.from(OffsetDateTime.parse(trimmed).toInstant());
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
