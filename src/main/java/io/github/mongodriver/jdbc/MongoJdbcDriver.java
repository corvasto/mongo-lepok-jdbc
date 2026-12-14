package io.github.mongodriver.jdbc;

import com.mongodb.ConnectionString;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCursor;
import org.bson.Document;

import java.io.InputStream;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.Driver;
import java.sql.DriverManager;
import java.sql.DriverPropertyInfo;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.logging.Logger;
import java.util.regex.Pattern;

/**
 * JDBC Driver for MongoDB (supports mongodb:// and Atlas mongodb+srv:// URLs).
 */
public class MongoJdbcDriver implements Driver {

    public static final String JDBC_PREFIX = "jdbc:";
    private static final Pattern URI_PASSWORD_PATTERN = Pattern.compile("(mongodb(?:\\+srv)?://[^:/@\\s]+:)[^@\\s]+(@)");
    public static final String DRIVER_VERSION = loadDriverVersion();
    public static final int MAJOR_VERSION = parseVersionPart(DRIVER_VERSION, 0);
    public static final int MINOR_VERSION = parseVersionPart(DRIVER_VERSION, 1);

    private static String loadDriverVersion() {
        try (InputStream in = MongoJdbcDriver.class.getResourceAsStream(
                "/META-INF/maven/io.github.mongodriver/mongo-lepok-jdbc/pom.properties")) {
            if (in != null) {
                Properties props = new Properties();
                props.load(in);
                String v = props.getProperty("version");
                if (v != null && !v.isBlank()) {
                    return v.trim();
                }
            }
        } catch (Exception ignored) {
        }
        return "1.0.3";
    }

    private static int parseVersionPart(String version, int index) {
        try {
            String[] parts = version.split("[.-]");
            return index < parts.length ? Integer.parseInt(parts[index]) : 0;
        } catch (NumberFormatException e) {
            return 0;
        }
    }

    static {
        try {
            DriverManager.registerDriver(new MongoJdbcDriver());
        } catch (SQLException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    @Override
    public boolean acceptsURL(String url) {
        return url != null && (url.startsWith("jdbc:mongodb://") || url.startsWith("jdbc:mongodb+srv://"));
    }

    @Override
    public Connection connect(String url, Properties info) throws SQLException {
        if (!acceptsURL(url)) {
            return null;
        }
        String mongoUri = url.substring(JDBC_PREFIX.length());
        ParsedUriOption requireWhereOpt = extractBooleanQueryParam(mongoUri, "requireWhere");
        mongoUri = injectCredentialsIfNeeded(requireWhereOpt.cleanedUri(), info);
        boolean requireWhere = requireWhereOpt.value() != null
                ? requireWhereOpt.value()
                : (info != null && Boolean.parseBoolean(info.getProperty("requireWhere")));

        MongoClient client = null;
        try {
            ConnectionString connStr = new ConnectionString(mongoUri);
            client = MongoClients.create(connStr);

            String defaultDb = connStr.getDatabase();
            if ((defaultDb == null || defaultDb.isBlank()) && info != null) {
                defaultDb = info.getProperty("database");
            }

            // Verify connection & credentials immediately on connect.
            String pingDb = (defaultDb == null || defaultDb.isBlank()) ? "admin" : defaultDb;
            client.getDatabase(pingDb).runCommand(new Document("ping", 1));

            if (defaultDb == null || defaultDb.isBlank()) {
                defaultDb = detectFirstUserDatabase(client);
            }

            return new MongoConnection(client, redactCredentials(url), defaultDb, requireWhere);
        } catch (Exception e) {
            if (client != null) {
                try {
                    client.close();
                } catch (Exception closeEx) {
                    e.addSuppressed(closeEx);
                }
            }
            throw new SQLException("Failed to connect to MongoDB: " + redactCredentials(e.getMessage()), e);
        }
    }

    static String redactCredentials(String text) {
        if (text == null) {
            return null;
        }
        return URI_PASSWORD_PATTERN.matcher(text).replaceAll("$1***$2");
    }

    private static String detectFirstUserDatabase(MongoClient client) {
        try (MongoCursor<String> cursor = client.listDatabaseNames().iterator()) {
            while (cursor.hasNext()) {
                String db = cursor.next();
                if (!"admin".equals(db) && !"local".equals(db) && !"config".equals(db)) {
                    return db;
                }
            }
        } catch (Exception ignored) {
            // Restricted user without listDatabases privilege
        }
        return "test";
    }

    static String injectCredentialsIfNeeded(String mongoUri, Properties info) {
        if (info == null) {
            return mongoUri;
        }
        String user = info.getProperty("user");
        String password = info.getProperty("password");
        if (user == null || user.isBlank()) {
            return mongoUri;
        }
        int schemeIdx = mongoUri.indexOf("://");
        if (schemeIdx < 0) {
            return mongoUri;
        }
        String afterScheme = mongoUri.substring(schemeIdx + 3);
        int slashIdx = afterScheme.indexOf('/');
        int queryIdx = afterScheme.indexOf('?');
        int endIdx = (slashIdx >= 0 && queryIdx >= 0) ? Math.min(slashIdx, queryIdx)
                : (slashIdx >= 0 ? slashIdx : queryIdx);
        String authority = endIdx >= 0 ? afterScheme.substring(0, endIdx) : afterScheme;
        if (authority.contains("@")) {
            return mongoUri;
        }
        String encodedUser = encodeUserInfo(user);
        String encodedPass = password != null ? encodeUserInfo(password) : "";
        String creds = password != null ? (encodedUser + ":" + encodedPass) : encodedUser;
        return mongoUri.substring(0, schemeIdx + 3) + creds + "@" + afterScheme;
    }

    record ParsedUriOption(String cleanedUri, Boolean value) {}

    static ParsedUriOption extractBooleanQueryParam(String uri, String paramName) {
        int qIdx = uri.indexOf('?');
        if (qIdx < 0) {
            return new ParsedUriOption(uri, null);
        }
        String base = uri.substring(0, qIdx);
        String query = uri.substring(qIdx + 1);
        String[] pairs = query.split("&");
        List<String> kept = new ArrayList<>();
        Boolean found = null;
        for (String pair : pairs) {
            if (pair.isEmpty()) {
                continue;
            }
            int eqIdx = pair.indexOf('=');
            String key = eqIdx >= 0 ? pair.substring(0, eqIdx) : pair;
            String val = eqIdx >= 0 ? pair.substring(eqIdx + 1) : "";
            if (paramName.equalsIgnoreCase(key)) {
                found = Boolean.parseBoolean(val);
            } else {
                kept.add(pair);
            }
        }
        String cleaned = kept.isEmpty() ? base : base + "?" + String.join("&", kept);
        return new ParsedUriOption(cleaned, found);
    }

    private static String encodeUserInfo(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8).replace("+", "%20");
    }

    @Override
    public DriverPropertyInfo[] getPropertyInfo(String url, Properties info) {
        return new DriverPropertyInfo[]{
                new DriverPropertyInfo("user", info != null ? info.getProperty("user") : null),
                new DriverPropertyInfo("password", info != null ? info.getProperty("password") : null),
                new DriverPropertyInfo("database", info != null ? info.getProperty("database") : null),
                new DriverPropertyInfo("requireWhere", info != null ? info.getProperty("requireWhere", "false") : "false")
        };
    }

    @Override
    public int getMajorVersion() {
        return MAJOR_VERSION;
    }

    @Override
    public int getMinorVersion() {
        return MINOR_VERSION;
    }

    @Override
    public boolean jdbcCompliant() {
        return false;
    }

    @Override
    public Logger getParentLogger() throws SQLFeatureNotSupportedException {
        throw new SQLFeatureNotSupportedException("getParentLogger is not supported");
    }
}
