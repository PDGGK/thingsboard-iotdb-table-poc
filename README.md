# ThingsBoard IoTDB 2.x Table Model PoC

Proof of concept for [GSOC-304](https://issues.apache.org/jira/browse/GSOC-304): Migrating ThingsBoard telemetry persistence to Apache IoTDB 2.x Table Model.

## What This Demonstrates

This PoC validates the core design patterns proposed for the ThingsBoard-IoTDB 2.x integration:

| Pattern | Tree Model (1.x) | Table Model (2.x, this PoC) |
|---------|-------------------|------------------------------|
| Session | `SessionPool` | `TableSessionBuilder` → `ITableSession` |
| Schema | Path-based (`root.thingsboard.<id>`) | SQL table with TAG/FIELD columns |
| Write | `insertRecord(path, ts, measurements)` | `Tablet.addValue()` + `session.insert()` |
| Read | IoTDB-specific query syntax | Standard SQL with WHERE/ORDER BY |
| Latest | `select last` | `ORDER BY time DESC LIMIT 1` |
| Aggregation | `MAX_VALUE()`, `MIN_VALUE()` | Standard `MAX()`, `MIN()`, `AVG()` |
| Time window | `group by ([start, end), interval)` | `date_bin(30s, time)` |
| Retention | `deleteData()` manual cleanup | `ALTER TABLE ... SET PROPERTIES TTL=...` |
| Attributes | Separate tree-model paths | Dedicated `entity_attributes` table with TAG/FIELD columns |
| Type change | Stale column retained at same timestamp | Delete-then-insert replaces old type cleanly |
| Mixed-type aggregation | Per-type queries | `COALESCE(double_v, CAST(long_v AS DOUBLE))` unified aggregation |
| Multi-key latest | N separate queries | Single `findAllLatest` with `IN (key1, key2, ...)` |

### Schema Design

Two tables: a generic telemetry table for time-series data and an attributes table for static entity properties:

```sql
CREATE TABLE telemetry (
    tenant_id   STRING  TAG,      -- multi-tenant isolation
    entity_type STRING  TAG,      -- DEVICE, ASSET, etc.
    entity_id   STRING  TAG,      -- ThingsBoard entity UUID
    key         STRING  TAG,      -- telemetry key name
    bool_v      BOOLEAN FIELD,    -- typed value columns
    long_v      INT64   FIELD,    -- (exactly one non-null
    double_v    DOUBLE  FIELD,    --  per row, matching
    str_v       TEXT    FIELD,    --  AbstractTsKvEntity)
    json_v      TEXT    FIELD
)

CREATE TABLE entity_attributes (
    tenant_id   STRING  TAG,      -- multi-tenant isolation
    entity_type STRING  TAG,      -- DEVICE, ASSET, etc.
    entity_id   STRING  TAG,      -- ThingsBoard entity UUID
    attribute_scope STRING TAG,   -- CLIENT_SCOPE, SERVER_SCOPE, SHARED_SCOPE
    key         STRING  TAG,      -- attribute key name
    bool_v      BOOLEAN FIELD,
    long_v      INT64   FIELD,
    double_v    DOUBLE  FIELD,
    str_v       TEXT    FIELD,
    json_v      TEXT    FIELD
)
```

## Quick Start

### 1. Start IoTDB 2.x

```bash
docker compose up -d
```

### 2. Run the PoC

```bash
mvn compile exec:java
```

### Expected Output

```
=== GSOC-304: ThingsBoard IoTDB 2.x Table Model PoC ===

[1] Creating TableSession...
    Connected to IoTDB 2.x at 127.0.0.1:6667
[2] Creating database and telemetry table...
    Table 'telemetry' created: 4 TAGs + 5 FIELDs
    Table 'entity_attributes' created: 5 TAGs + 5 FIELDs
[3] Inserting multi-type telemetry via Tablet...
    10 x temperature (double_v)
    5  x humidity (long_v)
    1  x door open (bool_v)
    1  x status (str_v)
    1  x config (json_v)
[4] Demonstrating delete-then-insert type-change fix...
    Write 1: measured_temp = 25 (long_v) at t=1000000000000
    Write 2: DELETE + INSERT measured_temp = 25.7 (double_v) at same timestamp
    Result: 0	1000000000000	null	25.7
    ↑ Stale long_v cleared — delete-then-insert replaces old type cleanly
    (Assertion: long_v IS NULL, double_v = 25.7)
[5] Range query (findAllAsync equivalent)...
    0	<timestamp>	20.0
    0	<timestamp>	20.5
    ...
    Returned 5 rows
[6] Latest-value query (findLatest equivalent)...
    Latest: 0	<timestamp>	24.5
[7] Aggregation query (AVG with 30s time window)...
[8] COALESCE mixed-type aggregation...
    AVG across long_v + double_v columns using COALESCE(double_v, CAST(long_v AS DOUBLE))
    (Assertion: result matches expected unified average)
[9] findAllLatest multi-key query...
    Query latest values for [temperature, humidity, status] in a single SQL statement
    (Assertion: all 3 keys returned, each with correct latest value)
[10] entity_attributes table (AttributesDao equivalent)...
    Inserted SERVER_SCOPE attributes: firmware_version (str_v), max_temp (double_v)
    Read back attributes for entity — 2 rows returned
    (Assertion: attribute values match inserted data)
[11] TTL-based retention (proposal cleanup strategy)...
    Set TTL to 30 days (2592000000 ms)
    (Replaces tree-model's manual deleteData() calls)
[12] Cleaning up demo data...

=== PoC completed successfully ===
```

All demos include assertions that verify expected behavior — the PoC will fail with a clear error message if any pattern produces unexpected results.

## Relationship to GSOC-304 Proposal

This PoC validates the feasibility of the proposed design before the coding period begins. The following patterns from the proposal are now demonstrated end-to-end with assertions:

- **`entity_attributes` table** — dedicated schema for ThingsBoard `AttributesDao`, mirroring `AbstractTsKvEntity` typed columns with an added `attribute_scope` TAG
- **Delete-then-insert type-change fix** — cleanly replaces a stale typed column when a key changes type at the same timestamp, avoiding the dual-column artifact seen in the naive overwrite approach
- **COALESCE mixed-type aggregation** — `COALESCE(double_v, CAST(long_v AS DOUBLE))` allows unified `AVG`/`MAX`/`MIN` across rows regardless of which value column is populated
- **`findAllLatest` multi-key query** — a single SQL `SELECT ... WHERE key IN (...)` with row-number windowing retrieves the latest value for multiple keys without N round-trips

The full implementation will additionally add:

- `IoTDBTableBaseDao` — production session pool management with `TableSessionPoolBuilder`
- `IoTDBTableTimeseriesDao` — complete `TimeseriesDao` interface implementation
- `IoTDBTableLatestDao` — complete `TimeseriesLatestDao` interface implementation
- Spring conditional wiring (`@IoTDBTableTsDao`)
- ThingsBoard batch queue integration (`TbSqlBlockingQueueWrapper`)
- Integration tests against ThingsBoard service layer

## References

- [GSOC-304 JIRA](https://issues.apache.org/jira/browse/GSOC-304)
- [ThingsBoard IoTDB PR #11476](https://github.com/thingsboard/thingsboard/pull/11476) — tree-model reference
- [IoTDB Table Model Session Example](https://github.com/apache/iotdb/blob/master/example/session/src/main/java/org/apache/iotdb/TableModelSessionExample.java)
- [IoTDB ITableSession API](https://github.com/apache/iotdb/tree/master/iotdb-client/session/src/main/java/org/apache/iotdb/session)
