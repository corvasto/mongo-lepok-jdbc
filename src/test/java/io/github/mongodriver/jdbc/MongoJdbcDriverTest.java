package io.github.mongodriver.jdbc;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import de.bwaldvogel.mongo.MongoServer;
import de.bwaldvogel.mongo.backend.memory.MemoryBackend;
import org.bson.BsonBinarySubType;
import org.bson.Document;
import org.bson.types.Binary;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Date;
import java.util.List;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.*;

class MongoJdbcDriverTest {

    private static MongoServer server;
    private static String jdbcUrl;
    private static MongoClient rawClient;

    @BeforeAll
    static void startMongo() {
        server = new MongoServer(new MemoryBackend());
        InetSocketAddress addr = server.bind();
        String mongoUri = "mongodb://localhost:" + addr.getPort() + "/testdb";
        jdbcUrl = "jdbc:" + mongoUri;
        rawClient = MongoClients.create(mongoUri);
    }

    @AfterAll
    static void stopMongo() {
        if (rawClient != null) rawClient.close();
        if (server != null) server.shutdownNow();
    }

    @BeforeEach
    void seedData() {
        MongoCollection<Document> users = rawClient.getDatabase("testdb").getCollection("users");
        users.drop();
        users.insertMany(List.of(
                new Document("_id", new ObjectId("65f1a2b3c4d5e6f7a8b9c001"))
                        .append("name", "Alice")
                        .append("age", 30)
                        .append("active", true)
                        .append("address", new Document("city", "Jakarta").append("zip", "10110")),
                new Document("_id", new ObjectId("65f1a2b3c4d5e6f7a8b9c002"))
                        .append("name", "Bob")
                        .append("age", 22)
                        .append("active", false)
                        .append("address", new Document("city", "Surabaya").append("zip", "60111")),
                new Document("_id", new ObjectId("65f1a2b3c4d5e6f7a8b9c003"))
                        .append("name", "Charlie")
                        .append("age", 28)
                        .append("active", true)
                        .append("address", new Document("city", "Jakarta").append("zip", "12950"))
        ));
    }

    @Test
    void acceptsStandardAndAtlasUrls() {
        MongoJdbcDriver driver = new MongoJdbcDriver();
        assertTrue(driver.acceptsURL("jdbc:mongodb://localhost:27017/mydb"));
        assertTrue(driver.acceptsURL("jdbc:mongodb+srv://user:pass@cluster0.abcde.mongodb.net/mydb"));
        assertFalse(driver.acceptsURL("jdbc:postgresql://localhost:5432/mydb"));
    }

    @Test
    void metadataListsTablesColumnsAndPrimaryKey() throws Exception {
        try (Connection conn = DriverManager.getConnection(jdbcUrl)) {
            DatabaseMetaData meta = conn.getMetaData();

            List<String> tables = new ArrayList<>();
            try (ResultSet rs = meta.getTables("testdb", null, "%", new String[]{"TABLE"})) {
                while (rs.next()) {
                    tables.add(rs.getString("TABLE_NAME"));
                }
            }
            assertTrue(tables.contains("users"));

            List<String> cols = new ArrayList<>();
            try (ResultSet rs = meta.getColumns("testdb", null, "users", "%")) {
                while (rs.next()) {
                    cols.add(rs.getString("COLUMN_NAME"));
                }
            }
            assertTrue(cols.containsAll(List.of("_id", "name", "age", "active", "address")));

            try (ResultSet rs = meta.getPrimaryKeys("testdb", null, "users")) {
                assertTrue(rs.next());
                assertEquals("_id", rs.getString("COLUMN_NAME"));
            }

            List<String> indexes = new ArrayList<>();
            try (ResultSet rs = meta.getIndexInfo("testdb", null, "users", false, true)) {
                while (rs.next()) {
                    indexes.add(rs.getString("INDEX_NAME"));
                }
            }
            assertTrue(indexes.contains("_id_"));
        }
    }

    @Test
    void selectWithNestedWhereOrderAndLimit() throws Exception {
        try (Connection conn = DriverManager.getConnection(jdbcUrl);
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(
                     "SELECT u.name, u.age, u.address.city AS city " +
                             "FROM users u " +
                             "WHERE u.address.city = 'Jakarta' AND u.age >= 25 " +
                             "ORDER BY u.age DESC LIMIT 1")) {

            assertTrue(rs.next());
            assertEquals("Alice", rs.getString("name"));
            assertEquals(30, rs.getInt("age"));
            assertEquals("Jakarta", rs.getString("city"));
            assertFalse(rs.next());
        }
    }

    @Test
    void selectAllWithTableAliasAndCountColumn() throws Exception {
        try (Connection conn = DriverManager.getConnection(jdbcUrl);
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT u.* FROM users u ORDER BY u.age ASC")) {
            assertTrue(rs.next());
            assertEquals("Bob", rs.getString("name"));
        }

        try (Connection conn = DriverManager.getConnection(jdbcUrl);
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT COUNT(*) AS total FROM users WHERE active = true")) {
            assertTrue(rs.next());
            assertEquals(2L, rs.getLong("total"));
        }
    }

    @Test
    void updateAndDeleteWithPreparedStatement() throws Exception {
        try (Connection conn = DriverManager.getConnection(jdbcUrl)) {
            try (PreparedStatement ps = conn.prepareStatement(
                    "UPDATE users SET \"address.city\" = ? WHERE \"_id\" = ?")) {
                ps.setString(1, "Bandung");
                ps.setString(2, "65f1a2b3c4d5e6f7a8b9c002");
                int updated = ps.executeUpdate();
                assertEquals(1, updated);
            }

            try (Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery("SELECT name, address.zip AS zip FROM users WHERE \"address.city\" = 'Bandung'")) {
                assertTrue(rs.next());
                assertEquals("Bob", rs.getString("name"));
                assertEquals("60111", rs.getString("zip"));
            }

            try (PreparedStatement ps = conn.prepareStatement("DELETE FROM users WHERE _id = ?")) {
                ps.setString(1, "65f1a2b3c4d5e6f7a8b9c002");
                int deleted = ps.executeUpdate();
                assertEquals(1, deleted);
            }

            try (Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM users")) {
                assertTrue(rs.next());
                assertEquals(2L, rs.getLong(1));
            }
        }
    }

    @Test
    void updatePreservesOriginalTypesAndParsesJsonAndArrays() throws Exception {
        try (Connection conn = DriverManager.getConnection(jdbcUrl)) {
            // Simulate a grid client binding String values for int, boolean, JSON object, and JSON array
            try (PreparedStatement ps = conn.prepareStatement(
                    "UPDATE users SET age = ?, active = ?, address = ?, tags = ? WHERE _id = ?")) {
                ps.setString(1, "41");
                ps.setString(2, "false");
                ps.setString(3, "{\"city\":\"Medan\",\"zip\":\"20111\"}");
                ps.setString(4, "[\"vip\",\"beta\"]");
                ps.setString(5, "65f1a2b3c4d5e6f7a8b9c001");
                assertEquals(1, ps.executeUpdate());
            }
        }

        Document alice = rawClient.getDatabase("testdb").getCollection("users")
                .find(new Document("_id", new ObjectId("65f1a2b3c4d5e6f7a8b9c001"))).first();
        assertNotNull(alice);
        assertInstanceOf(Integer.class, alice.get("age"));
        assertEquals(41, alice.getInteger("age"));
        assertInstanceOf(Boolean.class, alice.get("active"));
        assertFalse(alice.getBoolean("active"));
        assertInstanceOf(Document.class, alice.get("address"));
        assertEquals("Medan", alice.get("address", Document.class).getString("city"));
        assertInstanceOf(List.class, alice.get("tags"));
        assertEquals(List.of("vip", "beta"), alice.getList("tags", String.class));

        // Strict JSON validation rejects malformed JSON when updating an existing Document or List field
        try (Connection conn = DriverManager.getConnection(jdbcUrl)) {
            try (PreparedStatement ps = conn.prepareStatement("UPDATE users SET address = ? WHERE _id = ?")) {
                ps.setString(1, "{\"city\":\"Broken\"");
                ps.setString(2, "65f1a2b3c4d5e6f7a8b9c001");
                assertThrows(SQLException.class, ps::executeUpdate);
            }
            try (PreparedStatement ps = conn.prepareStatement("UPDATE users SET tags = ? WHERE _id = ?")) {
                ps.setString(1, "[\"broken\"");
                ps.setString(2, "65f1a2b3c4d5e6f7a8b9c001");
                assertThrows(SQLException.class, ps::executeUpdate);
            }
        }
    }

    @Test
    void insertDistinctAndGroupByAggregates() throws Exception {
        try (Connection conn = DriverManager.getConnection(jdbcUrl);
             Statement st = conn.createStatement()) {

            // Columnar INSERT with nested field and JSON array
            int inserted1 = st.executeUpdate(
                    "INSERT INTO users (name, age, active, address.city, tags) " +
                            "VALUES ('Diana', 35, true, 'Bandung', '[\"new\"]')");
            assertEquals(1, inserted1);

            // Raw JSON document INSERT
            int inserted2 = st.executeUpdate(
                    "INSERT INTO users VALUES ('{\"name\":\"Eve\",\"age\":29,\"active\":true,\"address\":{\"city\":\"Jakarta\"}}')");
            assertEquals(1, inserted2);

            // DISTINCT
            List<String> cities = new ArrayList<>();
            try (ResultSet rs = st.executeQuery("SELECT DISTINCT address.city FROM users ORDER BY address.city ASC")) {
                while (rs.next()) {
                    cities.add(rs.getString(1));
                }
            }
            assertEquals(List.of("Bandung", "Jakarta", "Surabaya"), cities);

            // Standalone COUNT(DISTINCT col)
            try (ResultSet rs = st.executeQuery("SELECT COUNT(DISTINCT address.city) AS unique_cities FROM users")) {
                assertTrue(rs.next());
                assertEquals(3L, rs.getLong("unique_cities"));
            }

            // GROUP BY + COUNT(DISTINCT col)
            try (ResultSet rs = st.executeQuery(
                    "SELECT address.city AS city, COUNT(DISTINCT age) AS unique_ages " +
                            "FROM users GROUP BY address.city ORDER BY city ASC")) {
                assertTrue(rs.next());
                assertEquals("Bandung", rs.getString("city"));
                assertEquals(1L, rs.getLong("unique_ages"));
                assertTrue(rs.next());
                assertEquals("Jakarta", rs.getString("city"));
                assertEquals(3L, rs.getLong("unique_ages"));
            }

            // GROUP BY + HAVING (with aggregate expression and alias)
            try (ResultSet rs = st.executeQuery(
                    "SELECT address.city AS city, COUNT(*) AS cnt, MAX(age) AS max_age " +
                            "FROM users GROUP BY address.city HAVING COUNT(*) > 1 AND max_age >= 30 ORDER BY cnt DESC")) {
                assertTrue(rs.next());
                assertEquals("Jakarta", rs.getString("city"));
                assertEquals(3, rs.getInt("cnt"));
                assertEquals(30, rs.getInt("max_age"));
                assertFalse(rs.next());
            }

            // GROUP BY + HAVING using an aggregate not in SELECT list
            try (ResultSet rs = st.executeQuery(
                    "SELECT address.city FROM users GROUP BY address.city HAVING AVG(age) >= 30 ORDER BY address.city ASC")) {
                assertTrue(rs.next());
                assertEquals("Bandung", rs.getString("address.city"));
                assertFalse(rs.next());
            }

            // GROUP BY without alias on nested path
            try (ResultSet rs = st.executeQuery(
                    "SELECT address.city, COUNT(*) AS cnt " +
                            "FROM users GROUP BY address.city ORDER BY address.city ASC")) {
                assertTrue(rs.next());
                assertEquals("Bandung", rs.getString("address.city"));
                assertEquals(1, rs.getInt("cnt"));
            }

            // DBeaver "Add Row" style INSERT with NULL _id auto-generates unique ObjectIds
            assertEquals(1, st.executeUpdate("INSERT INTO users (\"_id\", name, age, active) VALUES (NULL, 'Frank', 40, true)"));
            assertEquals(1, st.executeUpdate("INSERT INTO users (\"_id\", name, age, active) VALUES (NULL, 'Grace', 42, false)"));

            // Accurate Java column class names for JDBC grid clients
            try (ResultSet rs = st.executeQuery("SELECT name, age, active FROM users WHERE name = 'Alice'")) {
                assertEquals(String.class.getName(), rs.getMetaData().getColumnClassName(1));
                assertEquals(Integer.class.getName(), rs.getMetaData().getColumnClassName(2));
                assertEquals(Boolean.class.getName(), rs.getMetaData().getColumnClassName(3));
            }
        }
    }

    @Test
    void offsetLimitZeroNotBetweenAndFlippedComparisons() throws Exception {
        try (Connection conn = DriverManager.getConnection(jdbcUrl);
             Statement st = conn.createStatement()) {

            // LIMIT + OFFSET (ages sorted ASC: Bob=22, Charlie=28, Alice=30)
            try (ResultSet rs = st.executeQuery("SELECT name FROM users ORDER BY age ASC LIMIT 1 OFFSET 1")) {
                assertTrue(rs.next());
                assertEquals("Charlie", rs.getString("name"));
                assertFalse(rs.next());
                assertTrue(rs.isAfterLast());
                assertEquals(0, rs.getRow());
                assertThrows(SQLException.class, () -> rs.getString("name"));
            }

            // LIMIT 0 returns no rows
            try (ResultSet rs = st.executeQuery("SELECT name FROM users LIMIT 0")) {
                assertFalse(rs.next());
                assertFalse(rs.isAfterLast());
            }

            // SQL Server-style SELECT TOP N and TOP (N)
            try (ResultSet rs = st.executeQuery("SELECT TOP 2 name FROM users ORDER BY age ASC")) {
                assertTrue(rs.next());
                assertEquals("Bob", rs.getString("name"));
                assertTrue(rs.next());
                assertEquals("Charlie", rs.getString("name"));
                assertFalse(rs.next());
            }
            try (ResultSet rs = st.executeQuery("SELECT TOP (1) name FROM users ORDER BY age DESC")) {
                assertTrue(rs.next());
                assertEquals("Alice", rs.getString("name"));
                assertFalse(rs.next());
            }
            assertThrows(SQLException.class, () -> st.executeQuery("SELECT TOP 50 PERCENT * FROM users"));
            assertThrows(SQLException.class, () -> st.executeQuery("SELECT TOP 2 * FROM users LIMIT 1"));

            // ANSI SQL / SQL Server OFFSET ... FETCH NEXT ... ROWS ONLY
            try (ResultSet rs = st.executeQuery("SELECT name FROM users ORDER BY age ASC OFFSET 1 ROWS FETCH NEXT 1 ROWS ONLY")) {
                assertTrue(rs.next());
                assertEquals("Charlie", rs.getString("name"));
                assertFalse(rs.next());
            }

            // NOT BETWEEN (only Bob=22 is outside 25..30)
            try (ResultSet rs = st.executeQuery("SELECT name FROM users WHERE age NOT BETWEEN 25 AND 30")) {
                assertTrue(rs.next());
                assertEquals("Bob", rs.getString("name"));
                assertFalse(rs.next());
            }

            // Flipped comparison and constant predicate
            st.setQueryTimeout(5);
            assertEquals(5, st.getQueryTimeout());
            assertThrows(SQLException.class, () -> st.setQueryTimeout(-1));
            try (ResultSet rs = st.executeQuery("SELECT name FROM users WHERE 1 = 1 AND 29 < age")) {
                assertTrue(rs.next());
                assertEquals("Alice", rs.getString("name"));
                assertFalse(rs.next());
            }
        }
    }

    @Test
    void enforcesReadOnlyAndRejectsUnsupportedClauses() throws Exception {
        try (Connection conn = DriverManager.getConnection(jdbcUrl);
             Statement st = conn.createStatement()) {

            assertThrows(SQLException.class, () -> st.executeQuery("SELECT * INTO backup FROM users"));
            assertThrows(SQLException.class, () -> st.executeQuery("SELECT * FROM users JOIN orders ON users._id = orders.uid"));
            assertThrows(SQLException.class, () -> st.executeUpdate("DELETE FROM users WHERE active = false LIMIT 1"));
            assertThrows(SQLException.class, () -> st.executeUpdate("UPDATE users SET active = false LIMIT 1"));

            // executeQuery must reject write statements BEFORE executing them
            assertThrows(SQLException.class, () -> st.executeQuery("DELETE FROM users"));
            assertThrows(SQLException.class, () -> st.executeQuery("UPDATE users SET age = 99"));
            assertThrows(SQLException.class, () -> st.executeQuery("INSERT INTO users (name) VALUES ('Sneaky')"));
            assertThrows(SQLException.class, () -> st.executeUpdate("SELECT * FROM users"));
            assertEquals(3L, rawClient.getDatabase("testdb").getCollection("users").countDocuments());

            conn.setReadOnly(true);
            assertThrows(SQLException.class, () -> st.executeUpdate("DELETE FROM users WHERE name = 'Bob'"));
            assertThrows(SQLException.class, () -> st.executeUpdate("UPDATE users SET age = 99 WHERE name = 'Bob'"));
            assertThrows(SQLException.class, () -> st.executeUpdate("INSERT INTO users (name) VALUES ('Blocked')"));
            assertEquals(3L, rawClient.getDatabase("testdb").getCollection("users").countDocuments());
        }

        // requireWhere=true via URL query parameter blocks UPDATE/DELETE without WHERE
        try (Connection conn = DriverManager.getConnection(jdbcUrl + "?requireWhere=true");
             Statement st = conn.createStatement()) {
            assertThrows(SQLException.class, () -> st.executeUpdate("DELETE FROM users"));
            assertThrows(SQLException.class, () -> st.executeUpdate("UPDATE users SET age = 99"));
            assertEquals(3L, rawClient.getDatabase("testdb").getCollection("users").countDocuments());

            // UPDATE/DELETE with WHERE still succeeds
            assertEquals(1, st.executeUpdate("DELETE FROM users WHERE name = 'Bob'"));
            assertEquals(2L, rawClient.getDatabase("testdb").getCollection("users").countDocuments());
        }

        // requireWhere=true via Driver Properties
        Properties props = new Properties();
        props.setProperty("requireWhere", "true");
        try (Connection conn = DriverManager.getConnection(jdbcUrl, props);
             Statement st = conn.createStatement()) {
            assertThrows(SQLException.class, () -> st.executeUpdate("DELETE FROM users"));
            assertEquals(2L, rawClient.getDatabase("testdb").getCollection("users").countDocuments());
        }
    }

    @Test
    void credentialInjectionEncodesSpacesAndHandlesQueryOnlyUri() {
        Properties props = new Properties();
        props.setProperty("user", "my user");
        props.setProperty("password", "p@ss word");

        String result = MongoJdbcDriver.injectCredentialsIfNeeded("mongodb://localhost:27017?authSource=admin", props);
        assertEquals("mongodb://my%20user:p%40ss%20word@localhost:27017?authSource=admin", result);

        assertEquals(
                "jdbc:mongodb+srv://admin:***@cluster0.example.net/db",
                MongoJdbcDriver.redactCredentials("jdbc:mongodb+srv://admin:s3cr3t@cluster0.example.net/db"));
        assertEquals(
                "Error connecting to mongodb+srv://admin:***@cluster0.example.net/db",
                MongoJdbcDriver.redactCredentials("Error connecting to mongodb+srv://admin:s3cr3t@cluster0.example.net/db"));
        assertEquals("^a.*b$", BsonValueConverter.sqlLikeToRegex("a%%%%b"));
    }

    @Test
    void uuidBinaryAndNestedExtendedJsonDisplayFilterAndInlineUpdate() throws Exception {
        String expectedUuid = "379a0f6a-b9b7-4aee-a817-111d8036ca4e";
        byte[] uuidBytes = Base64.getDecoder().decode("N5oParm3Su6oFxEdgDbKTg==");
        Binary uuidBin = new Binary(BsonBinarySubType.UUID_STANDARD, uuidBytes);
        Date requestedAt = Date.from(Instant.parse("2024-10-02T01:16:47.725Z"));

        MongoCollection<Document> orders = rawClient.getDatabase("testdb").getCollection("orders");
        orders.drop();
        orders.insertOne(new Document("_id", uuidBin)
                .append("status", "pending")
                .append("payload", new Document("MyId", uuidBin)
                        .append("RequestedAt", requestedAt)
                        .append("note", "initial")));

        try (Connection conn = DriverManager.getConnection(jdbcUrl)) {
            // 1. Display: _id shows as readable UUID (not Binary@...) and nested JSON is human-readable
            try (Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery("SELECT _id, payload FROM orders WHERE _id = '" + expectedUuid + "'")) {
                assertTrue(rs.next());
                assertEquals(expectedUuid, rs.getString("_id"));
                String json = rs.getString("payload");
                assertTrue(json.contains(expectedUuid));
                assertTrue(json.contains("2024-10-02T01:16:47.725Z"));
                assertFalse(json.contains("$binary"));
                assertFalse(json.contains("$date"));
            }

            // 2. Filter by nested UUID and ISO date string
            try (Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery(
                         "SELECT status FROM orders WHERE payload.MyId = '" + expectedUuid + "' " +
                                 "AND payload.RequestedAt >= '2024-10-02T00:00:00Z'")) {
                assertTrue(rs.next());
                assertEquals("pending", rs.getString("status"));
            }

            // 3. Inline DBeaver-style UPDATE on UUID _id editing nested JSON preserves Binary UUID & Date types
            try (PreparedStatement ps = conn.prepareStatement(
                    "UPDATE orders SET \"payload\" = ? WHERE \"_id\" = ?")) {
                ps.setString(1, "{\"MyId\": \"" + expectedUuid + "\", \"RequestedAt\": \"2024-10-02T01:16:47.725Z\", \"note\": \"updated\"}");
                ps.setString(2, expectedUuid);
                assertEquals(1, ps.executeUpdate());
            }
        }

        Document updated = orders.find(new Document("_id", uuidBin)).first();
        assertNotNull(updated);
        Document payload = updated.get("payload", Document.class);
        assertEquals("updated", payload.getString("note"));
        assertInstanceOf(Binary.class, payload.get("MyId"));
        assertEquals(BsonBinarySubType.UUID_STANDARD.getValue(), payload.get("MyId", Binary.class).getType());
        assertArrayEquals(uuidBytes, payload.get("MyId", Binary.class).getData());
        assertInstanceOf(Date.class, payload.get("RequestedAt"));
        assertEquals(requestedAt, payload.getDate("RequestedAt"));

        // 4. UUID_LEGACY (subtype 03) display, filter, and subtype preservation on update
        String legacyUuid = "11223344-5566-7788-99aa-bbccddeeff00";
        Binary legacyBin = BsonValueConverter.uuidToBinary(legacyUuid, BsonBinarySubType.UUID_LEGACY);
        orders.insertOne(new Document("_id", legacyBin).append("status", "legacy"));

        try (Connection conn = DriverManager.getConnection(jdbcUrl)) {
            try (Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery("SELECT _id, status FROM orders WHERE _id = '" + legacyUuid + "'")) {
                assertTrue(rs.next());
                assertEquals(legacyUuid, rs.getString("_id"));
                assertEquals("legacy", rs.getString("status"));
            }
            try (PreparedStatement ps = conn.prepareStatement("UPDATE orders SET status = ? WHERE _id = ?")) {
                ps.setString(1, "legacy-updated");
                ps.setString(2, legacyUuid);
                assertEquals(1, ps.executeUpdate());
            }
        }
        Document updatedLegacy = orders.find(new Document("_id", legacyBin)).first();
        assertNotNull(updatedLegacy);
        assertEquals("legacy-updated", updatedLegacy.getString("status"));
    }

    @Test
    void queryAndProjectArrayOfObjectsWithBracketAndDotNotation() throws Exception {
        MongoCollection<Document> items = rawClient.getDatabase("testdb").getCollection("items");
        items.drop();
        items.insertMany(List.of(
                new Document("_id", new ObjectId("65f1a2b3c4d5e6f7a8b9c010"))
                        .append("label", "order-1")
                        .append("MyProp", List.of(
                                new Document("MyId", "1abc").append("qty", 2),
                                new Document("MyId", "2xyz").append("qty", 5)
                        )),
                new Document("_id", new ObjectId("65f1a2b3c4d5e6f7a8b9c011"))
                        .append("label", "order-2")
                        .append("MyProp", List.of(
                                new Document("MyId", "9zzz").append("qty", 1)
                        )),
                new Document("_id", new ObjectId("65f1a2b3c4d5e6f7a8b9c012"))
                        .append("label", "order-empty")
                        .append("MyProp", List.of()),
                new Document("_id", new ObjectId("65f1a2b3c4d5e6f7a8b9c013"))
                        .append("label", "order-null")
                        .append("MyProp", null)
        ));

        try (Connection conn = DriverManager.getConnection(jdbcUrl);
             Statement st = conn.createStatement()) {

            // Any element in array: MyProp[$].MyId and MyProp.MyId
            try (ResultSet rs = st.executeQuery(
                    "-- don't break comment\n" +
                            "SELECT label, MyProp, MyProp[0].MyId AS first_id, MyProp[$].MyId AS all_ids " +
                            "FROM items WHERE MyProp[$].MyId = '2xyz'")) {
                assertTrue(rs.next());
                assertEquals("order-1", rs.getString("label"));
                assertEquals("1abc", rs.getString("first_id"));
                assertEquals("[\"1abc\",\"2xyz\"]", rs.getString("all_ids").replace(" ", ""));
                assertTrue(rs.getString("MyProp").contains("2xyz"));
                assertFalse(rs.next());
            }

            // Specific index in array: MyProp[0].MyId
            try (ResultSet rs = st.executeQuery("SELECT label FROM items WHERE MyProp[0].MyId = '1abc'")) {
                assertTrue(rs.next());
                assertEquals("order-1", rs.getString("label"));
                assertFalse(rs.next());
            }

            // Index mismatch returns no rows
            try (ResultSet rs = st.executeQuery("SELECT label FROM items WHERE MyProp[0].MyId = '2xyz'")) {
                assertFalse(rs.next());
            }

            // Mixed explicit column + wildcard ("SELECT MyField, * FROM ...")
            try (ResultSet rs = st.executeQuery("SELECT MyProp[0].MyId AS first_id, * FROM items WHERE label = 'order-1'")) {
                assertTrue(rs.next());
                assertEquals("first_id", rs.getMetaData().getColumnLabel(1));
                assertEquals("1abc", rs.getString(1));
                assertEquals("order-1", rs.getString("label"));
                assertTrue(rs.getString("MyProp").contains("2xyz"));
            }

            // Bare boolean column predicate ("WHERE active" and "WHERE NOT active")
            try (ResultSet rs = st.executeQuery("SELECT name FROM users WHERE active ORDER BY name ASC")) {
                assertTrue(rs.next());
                assertEquals("Alice", rs.getString("name"));
                assertTrue(rs.next());
                assertEquals("Charlie", rs.getString("name"));
                assertFalse(rs.next());
            }
            try (ResultSet rs = st.executeQuery("SELECT name FROM users WHERE NOT active")) {
                assertTrue(rs.next());
                assertEquals("Bob", rs.getString("name"));
                assertFalse(rs.next());
            }

            // Empty array filtering: = '[]', <> '[]', and MyProp[0] IS NOT NULL
            try (ResultSet rs = st.executeQuery("SELECT label FROM items WHERE MyProp = '[]'")) {
                assertTrue(rs.next());
                assertEquals("order-empty", rs.getString("label"));
                assertFalse(rs.next());
            }
            List<String> nonEmptyLabels = new ArrayList<>();
            try (ResultSet rs = st.executeQuery("SELECT label FROM items WHERE MyProp <> '[]' ORDER BY label ASC")) {
                while (rs.next()) {
                    nonEmptyLabels.add(rs.getString("label"));
                }
            }
            assertEquals(List.of("order-1", "order-2"), nonEmptyLabels);

            List<String> hasFirstElem = new ArrayList<>();
            try (ResultSet rs = st.executeQuery("SELECT label FROM items WHERE MyProp[0] IS NOT NULL ORDER BY label ASC")) {
                while (rs.next()) {
                    hasFirstElem.add(rs.getString("label"));
                }
            }
            assertEquals(List.of("order-1", "order-2"), hasFirstElem);

            // Numeric array index paths are rejected in GROUP BY / DISTINCT
            assertThrows(SQLException.class, () -> st.executeQuery("SELECT DISTINCT MyProp[0].MyId FROM items"));
            assertThrows(SQLException.class, () -> st.executeQuery("SELECT MyProp[0].MyId, COUNT(*) FROM items GROUP BY MyProp[0].MyId"));

            // Update a specific element inside array of objects
            assertEquals(1, st.executeUpdate("UPDATE items SET MyProp[1].MyId = '2updated' WHERE MyProp[0].MyId = '1abc'"));
            try (ResultSet rs = st.executeQuery("SELECT MyProp[1].MyId AS second_id FROM items WHERE label = 'order-1'")) {
                assertTrue(rs.next());
                assertEquals("2updated", rs.getString("second_id"));
            }
        }
    }
}
