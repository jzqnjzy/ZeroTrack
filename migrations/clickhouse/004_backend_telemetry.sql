-- ZeroTrack Backend Telemetry & Service Logs Migration (ClickHouse HA v1.0)
-- Designed for 10~50+ Rust backend servers (20k~100k eps) sharing the same ClickHouse cluster
-- as ZeroTrack client SDKs (`zerotrack.zt_events`).
--
-- NOTE: Default DDL uses Replicated engines with `{shard}`/`{replica}` macros matching
-- `002_replicated.sql`. For single-node ClickHouse, replace:
--   ReplicatedReplacingMergeTree(..., server_recv_ts) -> ReplacingMergeTree(server_recv_ts)
--   ReplicatedMergeTree(...)                          -> MergeTree()

CREATE DATABASE IF NOT EXISTS zerotrack;

-- =============================================================================
-- 1. Backend Structured Telemetry Events (`srv_events`)
--    Idempotent dedup by (service, event, toStartOfHour(ts), user_id, event_id).
-- =============================================================================
CREATE TABLE IF NOT EXISTS zerotrack.srv_events
(
    ts              DateTime64(3, 'UTC')      CODEC(Delta(8), ZSTD(1)),
    event_date      Date                      MATERIALIZED toDate(ts),
    server_recv_ts  DateTime64(3, 'UTC')      DEFAULT now64(3) CODEC(Delta(8), ZSTD(1)),
    event_id        String                    CODEC(ZSTD(1)),
    host            LowCardinality(String),
    service         LowCardinality(String),
    env             LowCardinality(String)    DEFAULT 'prod',
    event           LowCardinality(String),
    user_id         String                    DEFAULT '' CODEC(ZSTD(1)),
    trace_id        String                    DEFAULT '' CODEC(ZSTD(1)),
    payload         String                    CODEC(ZSTD(3)),

    INDEX idx_user_id  user_id  TYPE bloom_filter(0.01) GRANULARITY 4,
    INDEX idx_trace_id trace_id TYPE bloom_filter(0.01) GRANULARITY 4,
    INDEX idx_event_id event_id TYPE bloom_filter(0.01) GRANULARITY 4
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/tables/{shard}/zerotrack/srv_events', '{replica}', server_recv_ts)
PARTITION BY toYYYYMMDD(event_date)
ORDER BY (service, event, toStartOfHour(ts), user_id, event_id)
TTL event_date + INTERVAL 30 DAY DELETE
SETTINGS ttl_only_drop_parts = 1, merge_with_ttl_timeout = 3600, old_parts_lifetime = 60, index_granularity = 8192;

-- =============================================================================
-- 2. Backend Service Operational Logs (`srv_logs`)
--    Shorter TTL (14d) + tokenbf_v1 skip index for fast keyword troubleshooting.
-- =============================================================================
CREATE TABLE IF NOT EXISTS zerotrack.srv_logs
(
    ts              DateTime64(3, 'UTC')      CODEC(Delta(8), ZSTD(1)),
    log_date        Date                      MATERIALIZED toDate(ts),
    server_recv_ts  DateTime64(3, 'UTC')      DEFAULT now64(3) CODEC(Delta(8), ZSTD(1)),
    host            LowCardinality(String),
    service         LowCardinality(String),
    env             LowCardinality(String)    DEFAULT 'prod',
    level           LowCardinality(String),
    target          LowCardinality(String)    DEFAULT '',
    trace_id        String                    DEFAULT '' CODEC(ZSTD(1)),
    user_id         String                    DEFAULT '' CODEC(ZSTD(1)),
    message         String                    CODEC(ZSTD(3)),
    fields          String                    DEFAULT '{}' CODEC(ZSTD(3)),

    INDEX idx_log_trace   trace_id TYPE bloom_filter(0.01) GRANULARITY 4,
    INDEX idx_log_user    user_id  TYPE bloom_filter(0.01) GRANULARITY 4,
    INDEX idx_log_message message  TYPE tokenbf_v1(32768, 3, 0) GRANULARITY 4
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/zerotrack/srv_logs', '{replica}')
PARTITION BY toYYYYMMDD(log_date)
ORDER BY (service, level, host, toStartOfHour(ts), ts)
TTL log_date + INTERVAL 14 DAY DELETE
SETTINGS ttl_only_drop_parts = 1, merge_with_ttl_timeout = 3600, old_parts_lifetime = 60, index_granularity = 8192;

-- =============================================================================
-- 3. Dead-Letter Queue for Malformed JSON Lines (`srv_events_dlq`)
--    Prevents single corrupt lines from blocking Vector batch ingestion.
-- =============================================================================
CREATE TABLE IF NOT EXISTS zerotrack.srv_events_dlq
(
    ts              DateTime64(3, 'UTC')      DEFAULT now64(3),
    dlq_date        Date                      MATERIALIZED toDate(ts),
    host            LowCardinality(String),
    service         LowCardinality(String),
    error_reason    String,
    raw_line        String                    CODEC(ZSTD(3))
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/zerotrack/srv_events_dlq', '{replica}')
PARTITION BY toYYYYMMDD(dlq_date)
ORDER BY (service, host, ts)
TTL dlq_date + INTERVAL 7 DAY DELETE
SETTINGS ttl_only_drop_parts = 1;

-- =============================================================================
-- 4. Unified Client + Server Timeline View (`v_unified_events`)
--    Correlates mobile/desktop `zt_events` with backend `srv_events` in one query.
-- =============================================================================
CREATE OR REPLACE VIEW zerotrack.v_unified_events AS
SELECT
    received_date                            AS event_date,
    event_time                               AS event_time,
    server_recv_ts                           AS server_recv_ts,
    'client'                                 AS source,
    toString(app_id)                         AS app_or_service,
    toString(table_name)                     AS event_name,
    replaceAll(toString(install_id), '-', '') AS host_or_install,
    user_id                                  AS user_id,
    ''                                       AS trace_id,
    payload                                  AS payload
FROM zerotrack.zt_events
UNION ALL
SELECT
    event_date                               AS event_date,
    ts                                       AS event_time,
    server_recv_ts                           AS server_recv_ts,
    'server'                                 AS source,
    toString(service)                        AS app_or_service,
    toString(event)                          AS event_name,
    toString(host)                           AS host_or_install,
    user_id                                  AS user_id,
    trace_id                                 AS trace_id,
    payload                                  AS payload
FROM zerotrack.srv_events;

-- =============================================================================
-- 5. Backend Ingestion Health View (`v_srv_ingest_health`)
--    Detects silent/stalled hosts and end-to-end ingestion lag in real time.
-- =============================================================================
CREATE OR REPLACE VIEW zerotrack.v_srv_ingest_health AS
SELECT
    service,
    host,
    count()                                                          AS events_last_5m,
    round(count() / 300.0, 1)                                        AS avg_eps_5m,
    max(ts)                                                          AS last_event_ts,
    max(server_recv_ts)                                              AS last_recv_ts,
    dateDiff('second', max(server_recv_ts), now())                   AS silent_secs,
    round(avg(dateDiff('millisecond', ts, server_recv_ts)), 1)       AS avg_lag_ms,
    round(quantile(0.99)(dateDiff('millisecond', ts, server_recv_ts)), 1) AS p99_lag_ms
FROM zerotrack.srv_events
WHERE event_date >= today() - 1
  AND server_recv_ts >= now() - INTERVAL 5 MINUTE
GROUP BY service, host
ORDER BY silent_secs DESC, service, host;
