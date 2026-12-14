# mongo-lepok-jdbc

A lightweight, open-source JDBC driver for MongoDB (including MongoDB Atlas `mongodb+srv://`) designed for **DBeaver Community Edition** and any standard Java / JDBC client.

## Motivation
Built-in MongoDB support in DBeaver is only available in the paid PRO/Enterprise editions. **mongo-lepok-jdbc** was created for the **DBeaver Community Edition** community so developers can browse MongoDB databases, collections, fields, and indexes, run SQL queries (including nested JSON dot-notation and aggregations), and edit documents inline right inside DBeaver CE—for free and open source.

*(Note: This project was vibe-coded with AI and is maintained as a lightweight, community-friendly driver—please test against non-production data first and report any issues you encounter.)*

## Features
- Works with standard MongoDB and **MongoDB Atlas** (`jdbc:mongodb+srv://...` or `jdbc:mongodb://...`).
- **Schema & Metadata Discovery:** Exposes databases (as catalogs), collections (as tables), sampled document fields (as columns), indexes, and `_id` as the primary key.
- **Safety Guards:**
  - Enforces JDBC read-only mode (`Connection.setReadOnly(true)` / DBeaver's **Read-only** connection toggle) by rejecting `INSERT`, `UPDATE`, and `DELETE`.
  - Optional `requireWhere=true` (via URL `?requireWhere=true` or DBeaver's **Driver Properties** tab) to block `UPDATE` and `DELETE` statements without a `WHERE` clause.
  - Rejects write statements passed to `executeQuery()` before touching MongoDB.
  - Redacts embedded passwords in connection errors and metadata URLs.
  - Strictly validates JSON syntax when editing existing nested object/array cells in place.

## SQL Support

| Feature / Clause | Status | Notes |
| --- | :---: | --- |
| `SELECT` & projections | ✅ | Supports `*`, mixed `MyField, *`, table/column aliases, nested dot-notation (`address.city`), and array paths (`MyProp[0].MyId`, `MyProp[$].MyId`, `MyProp.MyId`) |
| `WHERE` filters | ✅ | `=`, `!=`, `<>`, `>`, `>=`, `<`, `<=`, `AND`, `OR`, `NOT`, bare booleans (`WHERE active`), `IN`, `NOT IN`, `LIKE`, `NOT LIKE`, `IS NULL`, `IS NOT NULL`, `BETWEEN`, `NOT BETWEEN` |
| `ORDER BY` | ✅ | Ascending (`ASC`) and descending (`DESC`), including nested fields and aggregate aliases |
| `TOP`, `LIMIT`, `OFFSET`, `FETCH` | ✅ | Supports `TOP N`, `TOP (N)`, `LIMIT ... OFFSET ...`, and `OFFSET ... ROWS FETCH FIRST/NEXT ... ROWS ONLY` (cannot mix `TOP`/`LIMIT`/`FETCH` in one query) |
| `DISTINCT` | ✅ | Explicit columns including nested paths (`SELECT DISTINCT address.city ...`) |
| `GROUP BY` & `HAVING` | ✅ | Supports grouped fields, aliases, and aggregate filters |
| Aggregates | ✅ | `COUNT(*)`, `COUNT(col)`, `COUNT(DISTINCT col)`, `SUM`, `AVG`, `MIN`, `MAX` |
| `INSERT INTO` | ✅ | Column/value lists, multi-row inserts, nested paths, raw JSON document strings, and auto-`_id` on `NULL` |
| `UPDATE ... SET ... WHERE ...` | ✅ | Preserves existing BSON types, supports nested dot-paths, and validates JSON objects/arrays |
| `DELETE FROM ... WHERE ...` | ✅ | Supports `WHERE` filters and `ObjectId` matching on `_id` |
| `PreparedStatement` (`?`) | ✅ | Positional JDBC parameters across `SELECT`, `INSERT`, `UPDATE`, and `DELETE` |
| `JOIN` | ❌ | Rejected with `SQLException` |
| Subqueries & `UNION` | ❌ | Rejected with `SQLException` |
| `SELECT ... INTO` | ❌ | Rejected with `SQLException` |
| `UPDATE` / `DELETE` with `LIMIT` or `JOIN` | ❌ | Rejected with `SQLException` |
| `TOP ... PERCENT` | ❌ | Rejected with `SQLException` |
| `HAVING` / `ORDER BY` on `COUNT(DISTINCT ...)` | ❌ | Rejected with `SQLException` |
| Numeric array index (`MyProp[0].MyId`) in `GROUP BY` / `DISTINCT` | ❌ | MongoDB `$group` does not support numeric array index expressions (works in `SELECT`, `WHERE`, `ORDER BY`, and `UPDATE SET`) |
| DDL (`CREATE`, `ALTER`, `DROP`) & Transactions | ❌ | Auto-commit only; DDL statements are not supported |

## Building / Downloading
1. Download `mongo-lepok-jdbc-<version>.jar` from **Releases** (or the **Actions** build artifacts).
2. *(Optional)* Verify integrity using the `.sha256` file attached to each release (`sha256sum -c mongo-lepok-jdbc-<version>.jar.sha256` on Linux/macOS or `Get-FileHash mongo-lepok-jdbc-<version>.jar` on Windows PowerShell). Releases also include GitHub Build Provenance Attestations.

## DBeaver Community Edition Setup (Step-by-Step)
1. Download `mongo-lepok-jdbc-<version>.jar` from the [Releases](https://github.com/corvasto/mongo-lepok-jdbc/releases) page.
2. In DBeaver, open **Database → Driver Manager** and click **New**.
3. On the **Settings** tab, fill in:
   - **Driver Name:** `MongoDB (Lepok JDBC)`
   - **Class Name:** `io.github.mongodriver.jdbc.MongoJdbcDriver`
   - **URL Template:** `jdbc:mongodb://{host}[:{port}][/{database}]` *(or `jdbc:mongodb+srv://{host}[/{database}]` for MongoDB Atlas)*
   - **Default Port:** `27017`
4. Open the **Libraries** tab → click **Add File** → select `mongo-lepok-jdbc-<version>.jar` → click **OK**.
5. Create a new connection (**Database → New Database Connection**), search for **MongoDB (Lepok JDBC)**, and enter either:
   - **Host / Port / Database** + **Username / Password**, or
   - Switch to **Connect by URL** and paste your full JDBC URL, e.g.:
     `jdbc:mongodb+srv://username:password@cluster0.xxxxx.mongodb.net/sample_mflix?retryWrites=true&w=majority`
6. Click **Test Connection**, then **Finish**.

### Tips for DBeaver
- **Read-only & safe-update guards:**
  - Check **Read-only connection** in DBeaver's connection settings to block all writes at the driver level.
  - Set `requireWhere=true` in the **Driver Properties** tab (or append `?requireWhere=true` to the JDBC URL) to reject any `UPDATE` or `DELETE` without a `WHERE` clause.
- **Inline grid editing:**
  - Opening a collection's **Data** tab lets you edit scalar fields, full JSON object cells (`{"city":"Medan","zip":"20111"}`), and JSON array cells (`["vip","beta"]`) directly—valid JSON is saved back as BSON documents/arrays while preserving existing field types.
  - You can also edit an individual nested field directly from a query result grid as long as `_id` is included in your `SELECT` (e.g. `SELECT _id, name, address.city FROM users`).

## Example Queries
```sql
-- Basic SELECT with nested fields, sorting, and pagination
SELECT _id, title, year, imdb.rating
FROM movies
WHERE year >= 2010 AND imdb.rating > 8.0
ORDER BY imdb.rating DESC
LIMIT 25 OFFSET 25;

-- Filtering with LIKE, IN, BETWEEN, and NULL checks
SELECT _id, name, age, address.city
FROM users
WHERE name LIKE 'A%'
  AND address.city IN ('Jakarta', 'Bandung')
  AND age BETWEEN 20 AND 40
  AND deleted_at IS NULL;

-- Querying arrays of objects (any element or specific index, plus mixing columns with *)
SELECT MyProp[0].MyId AS first_id, MyProp[$].MyId AS all_ids, *
FROM orders
WHERE MyProp[$].MyId = '2xyz';
-- Or match a specific element index:
-- WHERE MyProp[0].MyId = '1abc'

-- DISTINCT on nested fields
SELECT DISTINCT address.city
FROM users
ORDER BY address.city ASC;

-- GROUP BY, HAVING, and aggregates (including COUNT(DISTINCT ...))
SELECT address.city AS city, COUNT(*) AS total, COUNT(DISTINCT age) AS unique_ages, MAX(age) AS max_age
FROM users
GROUP BY address.city
HAVING COUNT(*) > 1 AND MAX(age) >= 30
ORDER BY total DESC;

-- Insert using columns (supports nested paths and JSON arrays/objects)
INSERT INTO users (name, age, address.city, tags)
VALUES ('Diana', 35, 'Bandung', '["new","vip"]');

-- Or insert a raw JSON document
INSERT INTO users VALUES ('{"name":"Eve","age":29,"address":{"city":"Jakarta"}}');

-- Update a single nested property, or replace a whole JSON object / array
UPDATE users
SET address.city = 'Medan', tags = '["vip","beta"]'
WHERE _id = '573a1390f29313caabcd4135';

-- Delete matching documents
DELETE FROM users
WHERE status = 'draft';
```
