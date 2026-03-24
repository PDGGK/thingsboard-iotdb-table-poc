/*
 * GSOC-304 Proof of Concept: ThingsBoard Telemetry on IoTDB 2.x Table Model
 *
 * Demonstrates the core patterns proposed for migrating ThingsBoard's telemetry
 * persistence layer from IoTDB 1.x tree model to the 2.x table model:
 *
 *   1. Session management via TableSessionBuilder
 *   2. Schema creation with TAG/FIELD column categories
 *   3. Tablet-based batch writes (replacing insertRecord)
 *   4. Multi-type writes (double, long, string, boolean, JSON)
 *   5. Same-timestamp type-change handling (proposal invariant)
 *   6. SQL-based range query (replacing tree-model path syntax)
 *   7. Latest-value query (ORDER BY time DESC LIMIT 1, replacing "select last")
 *   8. Aggregation with date_bin() time-window grouping
 *   9. TTL-based retention (replacing manual deleteData)
 *
 * Prerequisites: IoTDB 2.x running on localhost:6667
 *   docker compose up -d
 *
 * Requires: IoTDB >= 2.0.5
 */
package org.apache.iotdb.poc;

import org.apache.iotdb.isession.ITableSession;
import org.apache.iotdb.isession.SessionDataSet;
import org.apache.iotdb.rpc.IoTDBConnectionException;
import org.apache.iotdb.rpc.StatementExecutionException;
import org.apache.iotdb.session.TableSessionBuilder;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.enums.ColumnCategory;
import org.apache.tsfile.write.record.Tablet;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

public class ThingsBoardTableModelPoC {

    private static final String NODE_URL = "127.0.0.1:6667";
    private static final String USERNAME = "root";
    private static final String PASSWORD = "root";
    private static final String DATABASE = "thingsboard";

    // Column definitions matching the telemetry table schema
    private static final List<String> COLUMN_NAMES = Arrays.asList(
            "tenant_id", "entity_type", "entity_id", "key",
            "bool_v", "long_v", "double_v", "str_v", "json_v");

    private static final List<TSDataType> DATA_TYPES = Arrays.asList(
            TSDataType.STRING, TSDataType.STRING, TSDataType.STRING, TSDataType.STRING,
            TSDataType.BOOLEAN, TSDataType.INT64, TSDataType.DOUBLE, TSDataType.TEXT, TSDataType.TEXT);

    private static final List<ColumnCategory> COLUMN_CATEGORIES = Arrays.asList(
            ColumnCategory.TAG, ColumnCategory.TAG, ColumnCategory.TAG, ColumnCategory.TAG,
            ColumnCategory.FIELD, ColumnCategory.FIELD, ColumnCategory.FIELD,
            ColumnCategory.FIELD, ColumnCategory.FIELD);

    public static void main(String[] args) {
        System.out.println("=== GSOC-304: ThingsBoard IoTDB 2.x Table Model PoC ===\n");

        try (ITableSession session = createSession()) {
            setupSchema(session);
            insertMultiTypeTelemetry(session);
            demonstrateTypeChangeInvariant(session);
            queryRangeData(session);
            queryLatestValue(session);
            queryAggregation(session);
            demonstrateTtlRetention(session);
            cleanUp(session);
            System.out.println("\n=== PoC completed successfully ===");
        } catch (Exception e) {
            System.err.println("PoC failed: " + e.getMessage());
            e.printStackTrace();
        }
    }

    // ========================================================================
    // 1. Session Management — TableSessionBuilder replaces SessionPool
    // ========================================================================

    private static ITableSession createSession()
            throws IoTDBConnectionException {
        System.out.println("[1] Creating TableSession...");
        ITableSession session = new TableSessionBuilder()
                .nodeUrls(Collections.singletonList(NODE_URL))
                .username(USERNAME)
                .password(PASSWORD)
                .build();
        System.out.println("    Connected to IoTDB 2.x at " + NODE_URL);
        return session;
    }

    // ========================================================================
    // 2. Schema — Single generic telemetry table with TAG/FIELD columns
    //
    // Design rationale (mentor-confirmed):
    //   - Single table preserves ThingsBoard's runtime key-flexibility
    //   - TAG columns enable efficient filtering by tenant/entity/key
    //   - Five typed FIELD columns mirror AbstractTsKvEntity fields
    //     (booleanValue, longValue, doubleValue, strValue, jsonValue)
    //   - Exactly one FIELD column is non-null per row
    // ========================================================================

    private static void setupSchema(ITableSession session)
            throws IoTDBConnectionException, StatementExecutionException {
        System.out.println("[2] Creating database and telemetry table...");
        session.executeNonQueryStatement("CREATE DATABASE IF NOT EXISTS " + DATABASE);
        session.executeNonQueryStatement("USE " + DATABASE);

        String ddl = "CREATE TABLE IF NOT EXISTS telemetry ("
                + "tenant_id   STRING  TAG, "
                + "entity_type STRING  TAG, "
                + "entity_id   STRING  TAG, "
                + "key         STRING  TAG, "
                + "bool_v      BOOLEAN FIELD, "
                + "long_v      INT64   FIELD, "
                + "double_v    DOUBLE  FIELD, "
                + "str_v       TEXT    FIELD, "
                + "json_v      TEXT    FIELD"
                + ")";
        session.executeNonQueryStatement(ddl);
        System.out.println("    Table 'telemetry' created: 4 TAGs + 5 FIELDs");
    }

    // ========================================================================
    // 3. Write Path — Tablet-based batch writes for ALL value types
    //
    // Replaces tree-model insertRecord(devicePath, ts, measurements, types, values)
    // with Tablet.addTimestamp() + Tablet.addValue().
    // Each TsKvEntry uses exactly one typed FIELD column.
    // ========================================================================

    private static void insertMultiTypeTelemetry(ITableSession session)
            throws IoTDBConnectionException, StatementExecutionException {
        System.out.println("[3] Inserting multi-type telemetry via Tablet...");

        String tenantId = "tenant-001";
        String entityType = "DEVICE";
        String entityId = "device-thermometer-01";
        long baseTime = System.currentTimeMillis() - 120_000; // 2 minutes ago

        Tablet tablet = new Tablet("telemetry", COLUMN_NAMES, DATA_TYPES, COLUMN_CATEGORIES, 100);

        // --- double_v: temperature readings (10 data points, 5s intervals) ---
        for (int i = 0; i < 10; i++) {
            int row = tablet.getRowSize();
            tablet.addTimestamp(row, baseTime + i * 5000L);
            tablet.addValue("tenant_id", row, tenantId);
            tablet.addValue("entity_type", row, entityType);
            tablet.addValue("entity_id", row, entityId);
            tablet.addValue("key", row, "temperature");
            tablet.addValue("double_v", row, 20.0 + i * 0.5);
            // bool_v, long_v, str_v, json_v remain null (Tablet null bitmap)
        }
        session.insert(tablet);
        System.out.println("    10 x temperature (double_v)");

        // --- long_v: humidity readings ---
        tablet.reset();
        for (int i = 0; i < 5; i++) {
            int row = tablet.getRowSize();
            tablet.addTimestamp(row, baseTime + i * 10_000L);
            tablet.addValue("tenant_id", row, tenantId);
            tablet.addValue("entity_type", row, entityType);
            tablet.addValue("entity_id", row, entityId);
            tablet.addValue("key", row, "humidity");
            tablet.addValue("long_v", row, 55L + i);
        }
        session.insert(tablet);
        System.out.println("    5  x humidity (long_v)");

        // --- bool_v: door sensor ---
        tablet.reset();
        int row = tablet.getRowSize();
        tablet.addTimestamp(row, baseTime);
        tablet.addValue("tenant_id", row, tenantId);
        tablet.addValue("entity_type", row, entityType);
        tablet.addValue("entity_id", row, "device-door-sensor-01");
        tablet.addValue("key", row, "open");
        tablet.addValue("bool_v", row, true);
        session.insert(tablet);
        System.out.println("    1  x door open (bool_v)");

        // --- str_v: device status ---
        tablet.reset();
        row = tablet.getRowSize();
        tablet.addTimestamp(row, baseTime);
        tablet.addValue("tenant_id", row, tenantId);
        tablet.addValue("entity_type", row, entityType);
        tablet.addValue("entity_id", row, entityId);
        tablet.addValue("key", row, "status");
        tablet.addValue("str_v", row, "ONLINE");
        session.insert(tablet);
        System.out.println("    1  x status (str_v)");

        // --- json_v: device config ---
        tablet.reset();
        row = tablet.getRowSize();
        tablet.addTimestamp(row, baseTime);
        tablet.addValue("tenant_id", row, tenantId);
        tablet.addValue("entity_type", row, entityType);
        tablet.addValue("entity_id", row, entityId);
        tablet.addValue("key", row, "config");
        tablet.addValue("json_v", row, "{\"interval\":5,\"unit\":\"celsius\"}");
        session.insert(tablet);
        System.out.println("    1  x config (json_v)");
    }

    // ========================================================================
    // 4. Same-Timestamp Type-Change Problem
    //
    // From the proposal: "If a key's value type changes at the same timestamp
    // (e.g., long_v -> double_v), the old typed column retains its stale value.
    // The DAO layer handles this by clearing all typed columns before writing
    // the new value."
    //
    // This demo validates the PROBLEM: IoTDB does NOT clear old columns on
    // same-timestamp writes. Both long_v and double_v will be non-null,
    // proving the DAO must handle clearing explicitly.
    // ========================================================================

    private static void demonstrateTypeChangeInvariant(ITableSession session)
            throws IoTDBConnectionException, StatementExecutionException {
        System.out.println("[4] Demonstrating same-timestamp type-change handling...");

        String tenantId = "tenant-001";
        String entityType = "DEVICE";
        String entityId = "device-thermometer-01";
        long fixedTimestamp = 1000000000000L; // fixed timestamp for demo

        Tablet tablet = new Tablet("telemetry", COLUMN_NAMES, DATA_TYPES, COLUMN_CATEGORIES, 10);

        // First write: temperature as long_v (e.g., integer sensor)
        int row = tablet.getRowSize();
        tablet.addTimestamp(row, fixedTimestamp);
        tablet.addValue("tenant_id", row, tenantId);
        tablet.addValue("entity_type", row, entityType);
        tablet.addValue("entity_id", row, entityId);
        tablet.addValue("key", row, "measured_temp");
        tablet.addValue("long_v", row, 25L);
        session.insert(tablet);
        System.out.println("    Write 1: measured_temp = 25 (long_v) at t=" + fixedTimestamp);

        // Type changes to double_v at the SAME timestamp.
        // This write only sets double_v — but IoTDB will NOT clear long_v.
        // Result: BOTH long_v=25 AND double_v=25.7 will be present.
        // This proves the DAO must explicitly delete-then-insert to maintain
        // the "exactly one non-null typed field per row" invariant.
        tablet.reset();
        row = tablet.getRowSize();
        tablet.addTimestamp(row, fixedTimestamp);
        tablet.addValue("tenant_id", row, tenantId);
        tablet.addValue("entity_type", row, entityType);
        tablet.addValue("entity_id", row, entityId);
        tablet.addValue("key", row, "measured_temp");
        tablet.addValue("double_v", row, 25.7);
        // long_v is not set in this Tablet — but IoTDB retains the old long_v=25
        session.insert(tablet);
        System.out.println("    Write 2: measured_temp = 25.7 (double_v) at same timestamp");

        // Verify: query the row to check which columns are set
        String sql = "SELECT time, long_v, double_v "
                + "FROM telemetry "
                + "WHERE tenant_id = 'tenant-001' "
                + "  AND entity_id = 'device-thermometer-01' "
                + "  AND key = 'measured_temp' "
                + "  AND time = " + fixedTimestamp;

        try (SessionDataSet dataSet = session.executeQueryStatement(sql)) {
            if (dataSet.hasNext()) {
                System.out.println("    Result: " + dataSet.next());
                System.out.println("    (Verifies type-change behavior at same timestamp)");
            }
        }
    }

    // ========================================================================
    // 5. Read Path — SQL queries replace tree-model path syntax
    // ========================================================================

    /**
     * Range query: findAllAsync() equivalent.
     * Replaces tree-model: select temperature from root.thingsboard.device-01
     * With table-model SQL: SELECT ... FROM telemetry WHERE ... ORDER BY time
     */
    private static void queryRangeData(ITableSession session)
            throws IoTDBConnectionException, StatementExecutionException {
        System.out.println("[5] Range query (findAllAsync equivalent)...");

        String sql = "SELECT time, double_v "
                + "FROM telemetry "
                + "WHERE tenant_id = 'tenant-001' "
                + "  AND entity_id = 'device-thermometer-01' "
                + "  AND key = 'temperature' "
                + "ORDER BY time ASC LIMIT 5";

        try (SessionDataSet dataSet = session.executeQueryStatement(sql)) {
            int count = 0;
            while (dataSet.hasNext()) {
                System.out.println("    " + dataSet.next());
                count++;
            }
            System.out.println("    Returned " + count + " rows");
        }
    }

    /**
     * Latest-value query: findLatest() equivalent.
     * Replaces tree-model "select last" with ORDER BY time DESC LIMIT 1.
     * Mentor-confirmed pattern -- sufficient for single-key lookups.
     */
    private static void queryLatestValue(ITableSession session)
            throws IoTDBConnectionException, StatementExecutionException {
        System.out.println("[6] Latest-value query (findLatest equivalent)...");

        String sql = "SELECT time, double_v "
                + "FROM telemetry "
                + "WHERE tenant_id = 'tenant-001' "
                + "  AND entity_id = 'device-thermometer-01' "
                + "  AND key = 'temperature' "
                + "ORDER BY time DESC LIMIT 1";

        try (SessionDataSet dataSet = session.executeQueryStatement(sql)) {
            if (dataSet.hasNext()) {
                System.out.println("    Latest: " + dataSet.next());
            }
        }
    }

    /**
     * Aggregation query: AVG/MIN/MAX with date_bin() time-window grouping.
     * Replaces tree-model MAX_VALUE/MIN_VALUE with standard SQL functions.
     */
    private static void queryAggregation(ITableSession session)
            throws IoTDBConnectionException, StatementExecutionException {
        System.out.println("[7] Aggregation query (AVG with 30s time window)...");

        // date_bin groups timestamps into 30-second windows
        String sql = "SELECT date_bin(30s, time) AS t_bin, "
                + "       AVG(double_v) AS avg_temp, "
                + "       MIN(double_v) AS min_temp, "
                + "       MAX(double_v) AS max_temp, "
                + "       COUNT(*) AS cnt "
                + "FROM telemetry "
                + "WHERE tenant_id = 'tenant-001' "
                + "  AND entity_id = 'device-thermometer-01' "
                + "  AND key = 'temperature' "
                + "GROUP BY 1";

        try (SessionDataSet dataSet = session.executeQueryStatement(sql)) {
            while (dataSet.hasNext()) {
                System.out.println("    " + dataSet.next());
            }
        }
    }

    // ========================================================================
    // 6. TTL-based Retention — replaces manual deleteData() cleanup
    //
    // The proposal uses ALTER TABLE ... SET PROPERTIES TTL=... instead of
    // bulk deletes. This is more efficient and IoTDB-native.
    // ========================================================================

    private static void demonstrateTtlRetention(ITableSession session)
            throws IoTDBConnectionException, StatementExecutionException {
        System.out.println("[8] TTL-based retention (proposal cleanup strategy)...");

        // Set 30-day TTL (in milliseconds) — IoTDB auto-expires old data
        long thirtyDaysMs = 30L * 24 * 60 * 60 * 1000;
        session.executeNonQueryStatement(
                "ALTER TABLE telemetry SET PROPERTIES TTL=" + thirtyDaysMs);
        System.out.println("    Set TTL to 30 days (" + thirtyDaysMs + " ms)");
        System.out.println("    (Replaces tree-model's manual deleteData() calls)");
    }

    // ========================================================================
    // Cleanup — drop database after demo
    // ========================================================================

    private static void cleanUp(ITableSession session)
            throws IoTDBConnectionException, StatementExecutionException {
        System.out.println("[9] Cleaning up demo data...");
        session.executeNonQueryStatement("DROP DATABASE IF EXISTS " + DATABASE);
        System.out.println("    Database '" + DATABASE + "' dropped");
    }
}
