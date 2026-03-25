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
 *   8. findAllLatest — N parallel queries for latest value of ALL keys
 *   9. Aggregation with date_bin() time-window grouping
 *  10. TTL-based retention (replacing manual deleteData)
 *  11. Mixed-type aggregation via COALESCE type promotion
 *  12. Attribute storage — entity_attributes table (devices, assets, labels)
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
import org.apache.tsfile.enums.ColumnCategory;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.Field;
import org.apache.tsfile.read.common.RowRecord;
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
            demonstrateDeleteThenInsert(session);
            queryRangeData(session);
            queryLatestValue(session);
            demonstrateFindAllLatest(session);
            queryAggregation(session);
            demonstrateTtlRetention(session);
            demonstrateMixedTypeAggregation(session);
            demonstrateAttributeStorage(session);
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
            if (!dataSet.hasNext()) {
                throw new AssertionError("Type-change query returned no rows");
            }
            RowRecord record = dataSet.next();
            // SELECT columns: time(0), long_v(1), double_v(2)
            Field longField = record.getFields().get(1);
            Field doubleField = record.getFields().get(2);
            boolean longPresent = longField.getDataType() != null;
            boolean doublePresent = doubleField.getDataType() != null;
            System.out.println("    Result: " + record);
            if (!longPresent || !doublePresent) {
                throw new AssertionError("Expected both long_v and double_v non-null, got long_v="
                        + longPresent + ", double_v=" + doublePresent);
            }
            System.out.println("    VERIFIED: both columns non-null -- stale column retained");
        }
    }

    // ========================================================================
    // 4b. Delete-Then-Insert Fix for Type-Change Invariant
    //
    // The DAO layer solution: before writing a new typed value at an existing
    // timestamp, DELETE the old row first. This ensures the "exactly one
    // non-null typed field per row" invariant is maintained.
    // ========================================================================

    private static void demonstrateDeleteThenInsert(ITableSession session)
            throws IoTDBConnectionException, StatementExecutionException {
        System.out.println("[4b] Delete-then-insert fix for type-change invariant...");

        String tenantId = "tenant-001";
        String entityType = "DEVICE";
        String entityId = "device-test-01";
        String key = "test_value";
        long fixedTimestamp = 2000000000000L; // distinct fixed timestamp for this demo

        Tablet tablet = new Tablet("telemetry", COLUMN_NAMES, DATA_TYPES, COLUMN_CATEGORIES, 10);

        // Step 1: Insert initial value as long_v
        int row = tablet.getRowSize();
        tablet.addTimestamp(row, fixedTimestamp);
        tablet.addValue("tenant_id", row, tenantId);
        tablet.addValue("entity_type", row, entityType);
        tablet.addValue("entity_id", row, entityId);
        tablet.addValue("key", row, key);
        tablet.addValue("long_v", row, 100L);
        session.insert(tablet);
        System.out.println("    Write: test_value = 100 (long_v) at t=" + fixedTimestamp);

        // Step 2: DELETE the old row before re-inserting with a different type
        String deleteSql = "DELETE FROM telemetry "
                + "WHERE tenant_id = '" + tenantId + "' "
                + "  AND entity_id = '" + entityId + "' "
                + "  AND key = '" + key + "' "
                + "  AND time = " + fixedTimestamp;
        session.executeNonQueryStatement(deleteSql);
        System.out.println("    Delete: removed row at t=" + fixedTimestamp);

        // Step 3: Insert new value as double_v at the SAME timestamp
        tablet.reset();
        row = tablet.getRowSize();
        tablet.addTimestamp(row, fixedTimestamp);
        tablet.addValue("tenant_id", row, tenantId);
        tablet.addValue("entity_type", row, entityType);
        tablet.addValue("entity_id", row, entityId);
        tablet.addValue("key", row, key);
        tablet.addValue("double_v", row, 100.5);
        session.insert(tablet);
        System.out.println("    Write: test_value = 100.5 (double_v) at same timestamp");

        // Step 4: Query and verify only double_v is non-null
        String verifySql = "SELECT time, long_v, double_v "
                + "FROM telemetry "
                + "WHERE tenant_id = '" + tenantId + "' "
                + "  AND entity_id = '" + entityId + "' "
                + "  AND key = '" + key + "' "
                + "  AND time = " + fixedTimestamp;

        try (SessionDataSet dataSet = session.executeQueryStatement(verifySql)) {
            if (!dataSet.hasNext()) {
                throw new AssertionError("No row found after delete-then-insert");
            }
            RowRecord record = dataSet.next();
            // long_v is column index 1, double_v is column index 2
            boolean longIsNull = record.getFields().get(1).getDataType() == null;
            boolean doubleIsNonNull = record.getFields().get(2).getDataType() != null;
            double doubleVal = doubleIsNonNull ? record.getFields().get(2).getDoubleV() : 0.0;

            System.out.println("    Result: " + record);
            System.out.println("    long_v is null: " + longIsNull);
            System.out.println("    double_v is non-null: " + doubleIsNonNull + " (value=" + doubleVal + ")");

            // Step 5: Assert the invariant
            if (!longIsNull || !doubleIsNonNull) {
                throw new AssertionError("Delete-then-insert invariant violated: long_v="
                        + (!longIsNull) + ", double_v=" + doubleIsNonNull);
            }
            System.out.println("    VERIFIED: invariant maintained -- exactly one typed column is non-null");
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
            if (count != 5) {
                throw new AssertionError("Range query expected 5 rows, got " + count);
            }
            System.out.println("    VERIFIED: returned " + count + " rows");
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
            if (!dataSet.hasNext()) {
                throw new AssertionError("Latest-value query returned no rows");
            }
            System.out.println("    Latest: " + dataSet.next());
            System.out.println("    VERIFIED: latest-value row returned");
        }
    }

    // ========================================================================
    // 7. findAllLatest — Latest value for ALL keys of a device
    //
    // ThingsBoard dashboards need the current value of every telemetry key.
    // This uses N parallel ORDER BY time DESC LIMIT 1 queries, one per key.
    // If latency exceeds 100ms for 10-50 keys, ROW_NUMBER() optimization
    // will be implemented.
    // ========================================================================

    private static void demonstrateFindAllLatest(ITableSession session)
            throws IoTDBConnectionException, StatementExecutionException {
        System.out.println("[7] findAllLatest — latest value for ALL keys of a device...");

        String[] keys = {"temperature", "humidity", "status", "config"};
        int found = 0;
        for (String key : keys) {
            String sql = "SELECT time, bool_v, long_v, double_v, str_v, json_v "
                + "FROM telemetry "
                + "WHERE tenant_id = 'tenant-001' "
                + "  AND entity_id = 'device-thermometer-01' "
                + "  AND key = '" + key + "' "
                + "ORDER BY time DESC LIMIT 1";
            try (SessionDataSet ds = session.executeQueryStatement(sql)) {
                if (ds.hasNext()) {
                    System.out.println("    " + key + ": " + ds.next());
                    found++;
                } else {
                    System.out.println("    " + key + ": (no data)");
                }
            }
        }

        // Assert that at least 3 out of 4 keys return data
        if (found < 3) {
            throw new AssertionError("findAllLatest: only " + found + "/4 keys returned data (>= 3 required)");
        }
        System.out.println("    VERIFIED: " + found + "/4 keys returned data");
    }

    /**
     * Aggregation query: AVG/MIN/MAX with date_bin() time-window grouping.
     * Replaces tree-model MAX_VALUE/MIN_VALUE with standard SQL functions.
     */
    private static void queryAggregation(ITableSession session)
            throws IoTDBConnectionException, StatementExecutionException {
        System.out.println("[8] Aggregation query (AVG with 30s time window)...");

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
                + "GROUP BY date_bin(30s, time)";

        try (SessionDataSet dataSet = session.executeQueryStatement(sql)) {
            int count = 0;
            while (dataSet.hasNext()) {
                System.out.println("    " + dataSet.next());
                count++;
            }
            if (count == 0) {
                throw new AssertionError("Aggregation query returned no rows -- check date_bin() support");
            }
            System.out.println("    VERIFIED: returned " + count + " time bins");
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
        System.out.println("[9] TTL-based retention (proposal cleanup strategy)...");

        // Set 30-day TTL (in milliseconds) — IoTDB auto-expires old data
        long thirtyDaysMs = 30L * 24 * 60 * 60 * 1000;
        // Assertion: the ALTER TABLE execution itself is the verification.
        // If IoTDB rejects the syntax, executeNonQueryStatement throws
        // StatementExecutionException and the PoC fails loudly.
        session.executeNonQueryStatement(
                "ALTER TABLE telemetry SET PROPERTIES TTL=" + thirtyDaysMs);
        System.out.println("    Set TTL to 30 days (" + thirtyDaysMs + " ms)");
        System.out.println("    VERIFIED: ALTER TABLE accepted -- TTL syntax supported");
    }

    // ========================================================================
    // 10. Mixed-Type Aggregation — COALESCE type promotion
    //
    // ThingsBoard allows a key's value type to change over time (e.g., integer
    // sensor firmware upgrade to floating-point). The COALESCE pattern combines
    // long_v and double_v into a single numeric series for aggregation.
    // ========================================================================

    private static void demonstrateMixedTypeAggregation(ITableSession session)
            throws IoTDBConnectionException, StatementExecutionException {
        System.out.println("[10] Mixed-type aggregation (COALESCE type promotion)...");

        String tenantId = "tenant-001";
        String entityType = "DEVICE";
        String entityId = "device-thermometer-01";
        long baseTime = System.currentTimeMillis() - 60_000; // 1 minute ago

        Tablet tablet = new Tablet("telemetry", COLUMN_NAMES, DATA_TYPES, COLUMN_CATEGORIES, 10);

        // Row 0: long_v = 20 at t=baseTime
        int row = tablet.getRowSize();
        tablet.addTimestamp(row, baseTime);
        tablet.addValue("tenant_id", row, tenantId);
        tablet.addValue("entity_type", row, entityType);
        tablet.addValue("entity_id", row, entityId);
        tablet.addValue("key", row, "mixed_temp");
        tablet.addValue("long_v", row, 20L);

        // Row 1: double_v = 20.5 at t=baseTime+5s
        row = tablet.getRowSize();
        tablet.addTimestamp(row, baseTime + 5000L);
        tablet.addValue("tenant_id", row, tenantId);
        tablet.addValue("entity_type", row, entityType);
        tablet.addValue("entity_id", row, entityId);
        tablet.addValue("key", row, "mixed_temp");
        tablet.addValue("double_v", row, 20.5);

        // Row 2: long_v = 21 at t=baseTime+10s
        row = tablet.getRowSize();
        tablet.addTimestamp(row, baseTime + 10_000L);
        tablet.addValue("tenant_id", row, tenantId);
        tablet.addValue("entity_type", row, entityType);
        tablet.addValue("entity_id", row, entityId);
        tablet.addValue("key", row, "mixed_temp");
        tablet.addValue("long_v", row, 21L);

        // Row 3: double_v = 21.5 at t=baseTime+15s
        row = tablet.getRowSize();
        tablet.addTimestamp(row, baseTime + 15_000L);
        tablet.addValue("tenant_id", row, tenantId);
        tablet.addValue("entity_type", row, entityType);
        tablet.addValue("entity_id", row, entityId);
        tablet.addValue("key", row, "mixed_temp");
        tablet.addValue("double_v", row, 21.5);

        session.insert(tablet);
        System.out.println("    Inserted 4 mixed-type rows (2 long_v + 2 double_v)");

        // COALESCE aggregation: merge long_v and double_v into one numeric series
        String sql = "SELECT AVG(COALESCE(double_v, CAST(long_v AS DOUBLE))) AS avg_temp, "
                + "       COUNT(*) AS cnt "
                + "FROM telemetry "
                + "WHERE tenant_id = 'tenant-001' "
                + "  AND entity_id = 'device-thermometer-01' "
                + "  AND key = 'mixed_temp'";

        try (SessionDataSet dataSet = session.executeQueryStatement(sql)) {
            if (!dataSet.hasNext()) {
                throw new AssertionError("Mixed-type aggregation returned no rows");
            }
            RowRecord record = dataSet.next();
            double avg = record.getFields().get(0).getDoubleV();
            System.out.println("    Result: " + record);
            System.out.println("    AVG(COALESCE(double_v, CAST(long_v AS DOUBLE))) = " + avg);

            // Expected: (20 + 20.5 + 21 + 21.5) / 4 = 20.75
            if (Math.abs(avg - 20.75) >= 0.01) {
                throw new AssertionError("Expected avg ~20.75, got " + avg);
            }
            System.out.println("    VERIFIED: avg is ~20.75");
        }
    }

    // ========================================================================
    // 11. Attribute Storage — entity_attributes table
    //
    // ThingsBoard stores device attributes (client/shared/server) separately
    // from telemetry. The scope TAG enables efficient filtering by attribute
    // type. Unlike telemetry, attributes store only the current value.
    // ========================================================================

    // Column definitions for the entity_attributes table
    private static final List<String> ATTR_COLUMN_NAMES = Arrays.asList(
            "tenant_id", "entity_type", "entity_id", "scope", "attr_key",
            "bool_v", "long_v", "double_v", "str_v", "json_v");

    private static final List<TSDataType> ATTR_DATA_TYPES = Arrays.asList(
            TSDataType.STRING, TSDataType.STRING, TSDataType.STRING,
            TSDataType.STRING, TSDataType.STRING,
            TSDataType.BOOLEAN, TSDataType.INT64, TSDataType.DOUBLE,
            TSDataType.TEXT, TSDataType.TEXT);

    private static final List<ColumnCategory> ATTR_COLUMN_CATEGORIES = Arrays.asList(
            ColumnCategory.TAG, ColumnCategory.TAG, ColumnCategory.TAG,
            ColumnCategory.TAG, ColumnCategory.TAG,
            ColumnCategory.FIELD, ColumnCategory.FIELD, ColumnCategory.FIELD,
            ColumnCategory.FIELD, ColumnCategory.FIELD);

    private static void demonstrateAttributeStorage(ITableSession session)
            throws IoTDBConnectionException, StatementExecutionException {
        System.out.println("[11] Attribute storage (entity_attributes table)...");

        // --- Create the entity_attributes table ---
        String ddl = "CREATE TABLE IF NOT EXISTS entity_attributes ("
                + "tenant_id    STRING  TAG, "
                + "entity_type  STRING  TAG, "
                + "entity_id    STRING  TAG, "
                + "scope        STRING  TAG, "
                + "attr_key     STRING  TAG, "
                + "bool_v       BOOLEAN FIELD, "
                + "long_v       INT64   FIELD, "
                + "double_v     DOUBLE  FIELD, "
                + "str_v        TEXT    FIELD, "
                + "json_v       TEXT    FIELD"
                + ")";
        session.executeNonQueryStatement(ddl);
        System.out.println("    Table 'entity_attributes' created: 5 TAGs + 5 FIELDs");

        String tenantId = "tenant-001";
        String entityType = "DEVICE";
        String entityId = "device-thermometer-01";
        long now = System.currentTimeMillis();

        Tablet tablet = new Tablet(
                "entity_attributes", ATTR_COLUMN_NAMES, ATTR_DATA_TYPES,
                ATTR_COLUMN_CATEGORIES, 10);

        // --- Server-side attribute: location (str_v) ---
        int row = tablet.getRowSize();
        tablet.addTimestamp(row, now);
        tablet.addValue("tenant_id", row, tenantId);
        tablet.addValue("entity_type", row, entityType);
        tablet.addValue("entity_id", row, entityId);
        tablet.addValue("scope", row, "SERVER_SCOPE");
        tablet.addValue("attr_key", row, "location");
        tablet.addValue("str_v", row, "Building A, Floor 3");
        session.insert(tablet);
        System.out.println("    SERVER_SCOPE: location = 'Building A, Floor 3' (str_v)");

        // --- Server-side attribute: device_type (str_v) ---
        tablet.reset();
        row = tablet.getRowSize();
        tablet.addTimestamp(row, now);
        tablet.addValue("tenant_id", row, tenantId);
        tablet.addValue("entity_type", row, entityType);
        tablet.addValue("entity_id", row, entityId);
        tablet.addValue("scope", row, "SERVER_SCOPE");
        tablet.addValue("attr_key", row, "device_type");
        tablet.addValue("str_v", row, "thermometer");
        session.insert(tablet);
        System.out.println("    SERVER_SCOPE: device_type = 'thermometer' (str_v)");

        // --- Client-side attribute: firmware_version (str_v) ---
        tablet.reset();
        row = tablet.getRowSize();
        tablet.addTimestamp(row, now);
        tablet.addValue("tenant_id", row, tenantId);
        tablet.addValue("entity_type", row, entityType);
        tablet.addValue("entity_id", row, entityId);
        tablet.addValue("scope", row, "CLIENT_SCOPE");
        tablet.addValue("attr_key", row, "firmware_version");
        tablet.addValue("str_v", row, "2.1.0");
        session.insert(tablet);
        System.out.println("    CLIENT_SCOPE: firmware_version = '2.1.0' (str_v)");

        // --- Shared attribute: report_interval (long_v) ---
        tablet.reset();
        row = tablet.getRowSize();
        tablet.addTimestamp(row, now);
        tablet.addValue("tenant_id", row, tenantId);
        tablet.addValue("entity_type", row, entityType);
        tablet.addValue("entity_id", row, entityId);
        tablet.addValue("scope", row, "SHARED_SCOPE");
        tablet.addValue("attr_key", row, "report_interval");
        tablet.addValue("long_v", row, 5L);
        session.insert(tablet);
        System.out.println("    SHARED_SCOPE: report_interval = 5 (long_v)");

        // --- Query: server-scope attributes for this device ---
        System.out.println("    Querying SERVER_SCOPE attributes...");
        String sql = "SELECT time, attr_key, str_v, long_v, double_v, bool_v "
                + "FROM entity_attributes "
                + "WHERE scope = 'SERVER_SCOPE' "
                + "  AND entity_id = 'device-thermometer-01'";

        try (SessionDataSet dataSet = session.executeQueryStatement(sql)) {
            int count = 0;
            while (dataSet.hasNext()) {
                System.out.println("    " + dataSet.next());
                count++;
            }
            if (count == 0) {
                throw new AssertionError("Expected SERVER_SCOPE attributes but got none");
            }
            System.out.println("    VERIFIED: returned " + count + " server-scope attribute(s)");
        }
    }

    // ========================================================================
    // Cleanup — drop database after demo
    // ========================================================================

    private static void cleanUp(ITableSession session)
            throws IoTDBConnectionException, StatementExecutionException {
        System.out.println("[12] Cleaning up demo data...");
        session.executeNonQueryStatement("DROP DATABASE IF EXISTS " + DATABASE);
        System.out.println("    Database '" + DATABASE + "' dropped");
    }
}
