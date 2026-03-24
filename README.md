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

### Schema Design

Single generic telemetry table preserving ThingsBoard's runtime key-flexibility:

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
[3] Inserting multi-type telemetry via Tablet...
    10 x temperature (double_v)
    5  x humidity (long_v)
    1  x door open (bool_v)
    1  x status (str_v)
    1  x config (json_v)
[4] Demonstrating same-timestamp type-change handling...
    Write 1: measured_temp = 25 (long_v) at t=1000000000000
    Write 2: measured_temp = 25.7 (double_v) at same timestamp
    Result: 0	1000000000000	25	25.7
    ↑ Both long_v=25 AND double_v=25.7 are present — stale column retained
    (Verifies type-change behavior at same timestamp)
[5] Range query (findAllAsync equivalent)...
    0	<timestamp>	20.0
    0	<timestamp>	20.5
    ...
    Returned 5 rows
[6] Latest-value query (findLatest equivalent)...
    Latest: 0	<timestamp>	24.5
[7] Aggregation query (AVG with 30s time window)...
[8] TTL-based retention (proposal cleanup strategy)...
    Set TTL to 30 days (2592000000 ms)
    (Replaces tree-model's manual deleteData() calls)
[9] Cleaning up demo data...

=== PoC completed successfully ===
```

## Relationship to GSOC-304 Proposal

This PoC validates the feasibility of the proposed design before the coding period begins. The full implementation will add:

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
