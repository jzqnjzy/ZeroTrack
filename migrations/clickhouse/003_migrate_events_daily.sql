-- ZeroTrack ClickHouse Online Daily-Partition Migration SOP (OPT-3, v1.2)
-- Matches the exact 14-column schema & Materialized View derivation chain in `002_replicated.sql`:
--   zt-ingest -> zerotrack.zt_ingest_batches (6h TTL)
--                  ├── mv_ingest_to_events       -> zerotrack.zt_events (legacy toYYYYMM)
--                  ├── mv_ingest_to_events_daily -> zerotrack.zt_events_daily (new toYYYYMMDD)
--                  └── mv_ingest_to_status       -> zerotrack.zt_user_upload_status
--
-- IMPORTANT:
--   Run Step 0, Step 1, and Step 2 on BOTH replicas (JP and US2) using each node's {shard}/{replica} macros.
--   Run Step 3 (historical backfill) on ONE replica per shard only (e.g. JP); ReplicatedReplacingMergeTree
--   automatically replicates backfilled parts to US2.

-- ============================================================================
-- Step 0: Pre-flight inspection (run on BOTH JP and US2)
-- ============================================================================
-- SELECT version();
-- SHOW CREATE DATABASE zerotrack;
-- SHOW CREATE TABLE zerotrack.zt_ingest_batches;
-- SHOW CREATE TABLE zerotrack.zt_events;
-- SHOW CREATE TABLE zerotrack.mv_ingest_to_events;
-- SELECT database, name, engine, uuid FROM system.tables WHERE database = 'zerotrack';
-- SELECT table, queue_size, absolute_delay FROM system.replicas WHERE database = 'zerotrack';

-- ============================================================================
-- Step 1: Create 14-column daily-partitioned target table (run on BOTH JP & US2)
-- ============================================================================
CREATE TABLE IF NOT EXISTS zerotrack.zt_events_daily (
    app_id          LowCardinality(String),
    install_id      UUID,
    boot_id         UUID,
    event_seq       UInt64,
    table_id        UInt32,
    table_name      LowCardinality(String),
    priority        UInt8,
    user_id         String,
    received_date   Date,
    event_time      DateTime64(3, 'UTC'),
    client_ts       DateTime64(3, 'UTC'),
    server_recv_ts  DateTime64(3, 'UTC'),
    payload         String,
    client_ip       IPv6
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/tables/{shard}/zerotrack/zt_events_daily_v2', '{replica}', server_recv_ts)
PARTITION BY toYYYYMMDD(received_date)
ORDER BY (app_id, install_id, boot_id, event_seq)
TTL received_date + INTERVAL 30 DAY DELETE
SETTINGS
    index_granularity = 8192,
    ttl_only_drop_parts = 1,
    merge_with_ttl_timeout = 3600,
    old_parts_lifetime = 60;

-- ============================================================================
-- Step 2: Attach independent incremental MV for dual-write (run on BOTH JP & US2)
-- ============================================================================
CREATE MATERIALIZED VIEW IF NOT EXISTS zerotrack.mv_ingest_to_events_daily TO zerotrack.zt_events_daily AS
SELECT
    app_id, install_id, boot_id,
    ev_seq AS event_seq, ev_table_id AS table_id, ev_table_name AS table_name,
    ev_priority AS priority, ev_user_id AS user_id, received_date,
    ev_event_time AS event_time, ev_client_ts AS client_ts,
    received_at AS server_recv_ts, ev_payload AS payload, client_ip
FROM zerotrack.zt_ingest_batches
ARRAY JOIN
    ev_seq, ev_table_id, ev_table_name, ev_priority,
    ev_user_id, ev_event_time, ev_client_ts, ev_payload;

-- Verify dual-write on BOTH JP and US2 before backfill:
-- Record the dual-write high watermark `T_dual_start = now64(3)` after confirming new batches
-- appear in BOTH `zerotrack.zt_events` and `zerotrack.zt_events_daily` on BOTH replicas.

-- ============================================================================
-- Step 3: Explicit 14-column daily historical backfill (run ONCE per shard, e.g. on JP)
-- Note: Do NOT backfill from `zt_ingest_batches` (it only retains 6 hours).
-- ============================================================================
-- Repeat for each historical `received_date` <= toDate(T_dual_start) (overlap T_dual_start date is
-- safe because ReplacingMergeTree(server_recv_ts) deduplicates idempotently):
--
-- INSERT INTO zerotrack.zt_events_daily (
--     app_id, install_id, boot_id, event_seq,
--     table_id, table_name, priority, user_id,
--     received_date, event_time, client_ts, server_recv_ts,
--     payload, client_ip
-- )
-- SELECT
--     app_id, install_id, boot_id, event_seq,
--     table_id, table_name, priority, user_id,
--     received_date, event_time, client_ts, server_recv_ts,
--     payload, client_ip
-- FROM zerotrack.zt_events FINAL
-- WHERE received_date = '2026-11-27';

-- ============================================================================
-- Step 4: Reconciliation & cross-midnight deduplicated read view (run on BOTH JP & US2)
-- Note: Cross-UTC-midnight retries land in two daily partitions; readers querying exact
-- latest version per event key use `argMax(..., server_recv_ts)` grouped by event key.
-- ============================================================================
-- Parity check per day (after `system.replicas.queue_size = 0` on both JP and US2):
-- SELECT
--     (SELECT uniqExact((app_id, install_id, boot_id, event_seq)) FROM zerotrack.zt_events WHERE received_date = '2026-11-27') AS old_cnt,
--     (SELECT uniqExact((app_id, install_id, boot_id, event_seq)) FROM zerotrack.zt_events_daily WHERE received_date = '2026-11-27') AS new_cnt;

CREATE OR REPLACE VIEW zerotrack.v_events_latest AS
SELECT
    app_id,
    install_id,
    boot_id,
    event_seq,
    argMax(t.table_id, t.server_recv_ts)       AS table_id,
    argMax(t.table_name, t.server_recv_ts)     AS table_name,
    argMax(t.priority, t.server_recv_ts)       AS priority,
    argMax(t.user_id, t.server_recv_ts)        AS user_id,
    argMax(t.received_date, t.server_recv_ts)  AS received_date,
    argMax(t.event_time, t.server_recv_ts)     AS event_time,
    argMax(t.client_ts, t.server_recv_ts)      AS client_ts,
    max(t.server_recv_ts)                      AS latest_server_recv_ts,
    argMax(t.payload, t.server_recv_ts)        AS payload,
    argMax(t.client_ip, t.server_recv_ts)      AS client_ip
FROM zerotrack.zt_events AS t
GROUP BY app_id, install_id, boot_id, event_seq;

-- ============================================================================
-- Step 5: Atomic Cutover & Safe Decommission (ONLY after JP & US2 parity verified)
-- ============================================================================
-- Atomic zero-downtime swap on BOTH JP & US2 (Atomic database):
--   EXCHANGE TABLES zerotrack.zt_events AND zerotrack.zt_events_daily;
--   DROP VIEW IF EXISTS zerotrack.mv_ingest_to_events_daily;
--   -- After verifying new batches land in daily-partitioned `zerotrack.zt_events` on BOTH JP & US2:
--   -- DROP TABLE IF EXISTS zerotrack.zt_events_daily SYNC;  -- (now holds legacy monthly data)
