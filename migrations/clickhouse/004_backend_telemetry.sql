-- ZeroTrack Backend / RTC Telemetry & Service Quality Migration (ClickHouse HA v1.1)
-- Covers three observability goals:
--   1. Measure Service Quality (SLI/SLO): `rtc_qos_snapshots` -> MV `rtc_qos_1m` (180d)
--   2. Detect Incidents Early: `v_srv_ingest_health` + minute-level anomaly ratios
--   3. Diagnose & Localize Root Cause: per-room QoS curve + `srv_events` (lifecycle & Flight Recorder)
--      + `v_unified_events` (cross-correlating mobile `zt_events` and backend `srv_events`)
--
-- NOTE: Default DDL uses Replicated engines with `{shard}`/`{replica}` macros matching
-- `002_replicated.sql`. For single-node ClickHouse, replace:
--   ReplicatedReplacingMergeTree(..., server_recv_ts) -> ReplacingMergeTree(server_recv_ts)
--   ReplicatedAggregatingMergeTree(...)               -> AggregatingMergeTree()
--   ReplicatedMergeTree(...)                          -> MergeTree()

CREATE DATABASE IF NOT EXISTS zerotrack;

-- =============================================================================
-- 1. RTC / Backend Periodic QoS Wide Table (`rtc_qos_snapshots`)
--    One merged row per (user, window): 5s when healthy, 1~2s when anomalous.
--    Ordered by (room_id, user_id, ts) for millisecond single-call root-cause curves.
-- =============================================================================
CREATE TABLE IF NOT EXISTS zerotrack.rtc_qos_snapshots
(
    ts                  DateTime64(3, 'UTC')      CODEC(Delta(8), ZSTD(1)),
    event_date          Date                      MATERIALIZED toDate(ts),
    server_recv_ts      DateTime64(3, 'UTC')      DEFAULT now64(3) CODEC(Delta(8), ZSTD(1)),
    host                LowCardinality(String),
    region              LowCardinality(String)    DEFAULT 'default',
    service             LowCardinality(String),
    env                 LowCardinality(String)    DEFAULT 'prod',
    room_id             String                    CODEC(ZSTD(1)),
    session_id          String                    DEFAULT '' CODEC(ZSTD(1)),
    user_id             String                    CODEC(ZSTD(1)),
    role                LowCardinality(String)    DEFAULT 'both',
    isp                 LowCardinality(String)    DEFAULT '',

    -- Uplink quality (Client -> Edge)
    up_audio_kbps       UInt16                    DEFAULT 0 CODEC(T64, ZSTD(1)),
    up_video_kbps       UInt32                    DEFAULT 0 CODEC(T64, ZSTD(1)),
    up_video_fps        UInt8                     DEFAULT 0 CODEC(T64, ZSTD(1)),
    up_loss_permille    UInt16                    DEFAULT 0 CODEC(T64, ZSTD(1)), -- 0..1000 (10 = 1.0%)
    up_jitter_ms        UInt16                    DEFAULT 0 CODEC(T64, ZSTD(1)),

    -- Downlink quality (Edge -> Client)
    down_audio_kbps     UInt16                    DEFAULT 0 CODEC(T64, ZSTD(1)),
    down_video_kbps     UInt32                    DEFAULT 0 CODEC(T64, ZSTD(1)),
    down_video_fps      UInt8                     DEFAULT 0 CODEC(T64, ZSTD(1)),
    down_loss_permille  UInt16                    DEFAULT 0 CODEC(T64, ZSTD(1)),
    down_jitter_ms      UInt16                    DEFAULT 0 CODEC(T64, ZSTD(1)),

    -- Network, Freeze & Relay diagnostics
    rtt_ms              UInt16                    DEFAULT 0 CODEC(T64, ZSTD(1)),
    bwe_kbps            UInt32                    DEFAULT 0 CODEC(T64, ZSTD(1)),
    audio_freeze_ms     UInt16                    DEFAULT 0 CODEC(T64, ZSTD(1)),
    video_freeze_ms     UInt16                    DEFAULT 0 CODEC(T64, ZSTD(1)),
    nack_cnt            UInt32                    DEFAULT 0 CODEC(T64, ZSTD(1)),
    pli_cnt             UInt16                    DEFAULT 0 CODEC(T64, ZSTD(1)),
    relay_drop_cnt      UInt32                    DEFAULT 0 CODEC(T64, ZSTD(1)),

    -- Bitmask: 1=high_loss, 2=high_rtt, 4=video_freeze, 8=audio_freeze, 16=bwe_limited, 32=route_switch, 64=reconnecting
    quality_flags       UInt32                    DEFAULT 0 CODEC(T64, ZSTD(1)),
    is_anomaly          UInt8                     DEFAULT 0,

    INDEX idx_qos_user    user_id    TYPE bloom_filter(0.01) GRANULARITY 4,
    INDEX idx_qos_session session_id TYPE bloom_filter(0.01) GRANULARITY 4,
    INDEX idx_qos_host    host       TYPE set(64)            GRANULARITY 4,
    INDEX idx_qos_anom    is_anomaly TYPE minmax             GRANULARITY 4
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/zerotrack/rtc_qos_snapshots', '{replica}')
PARTITION BY toYYYYMMDD(event_date)
ORDER BY (room_id, user_id, ts)
TTL event_date + INTERVAL 30 DAY DELETE
SETTINGS ttl_only_drop_parts = 1, merge_with_ttl_timeout = 3600, old_parts_lifetime = 60, index_granularity = 8192;

-- =============================================================================
-- 2. Minute-Level Service Quality Rollup (`rtc_qos_1m` + Materialized View)
--    180-day retention for fast Grafana SLI/SLO dashboards & anomaly alerting
--    without scanning billions of raw rows.
-- =============================================================================
CREATE TABLE IF NOT EXISTS zerotrack.rtc_qos_1m
(
    minute          DateTime('UTC'),
    region          LowCardinality(String),
    host            LowCardinality(String),
    service         LowCardinality(String),
    isp             LowCardinality(String),
    active_rooms    AggregateFunction(uniq, String),
    active_users    AggregateFunction(uniq, String),
    sample_cnt      SimpleAggregateFunction(sum, UInt64),
    anomaly_cnt     SimpleAggregateFunction(sum, UInt64),
    high_loss_cnt   SimpleAggregateFunction(sum, UInt64),
    high_rtt_cnt    SimpleAggregateFunction(sum, UInt64),
    freeze_cnt      SimpleAggregateFunction(sum, UInt64),
    relay_drop_sum  SimpleAggregateFunction(sum, UInt64),
    rtt_p95_state   AggregateFunction(quantileTDigest(0.95), UInt16),
    up_loss_avg     AggregateFunction(avg, UInt16),
    down_loss_avg   AggregateFunction(avg, UInt16)
)
ENGINE = ReplicatedAggregatingMergeTree('/clickhouse/tables/{shard}/zerotrack/rtc_qos_1m', '{replica}')
PARTITION BY toYYYYMM(minute)
ORDER BY (region, service, host, isp, minute)
TTL minute + INTERVAL 180 DAY DELETE
SETTINGS ttl_only_drop_parts = 1, merge_with_ttl_timeout = 3600, old_parts_lifetime = 60;

CREATE MATERIALIZED VIEW IF NOT EXISTS zerotrack.mv_rtc_qos_to_1m TO zerotrack.rtc_qos_1m AS
SELECT
    toStartOfMinute(ts)                                                        AS minute,
    region,
    host,
    service,
    isp,
    uniqState(room_id)                                                         AS active_rooms,
    uniqState(user_id)                                                         AS active_users,
    count()                                                                    AS sample_cnt,
    countIf(is_anomaly > 0)                                                    AS anomaly_cnt,
    countIf(up_loss_permille >= 50 OR down_loss_permille >= 50)                AS high_loss_cnt,
    countIf(rtt_ms >= 200)                                                     AS high_rtt_cnt,
    countIf(video_freeze_ms >= 200 OR audio_freeze_ms >= 150)                  AS freeze_cnt,
    sum(toUInt64(relay_drop_cnt))                                              AS relay_drop_sum,
    quantileTDigestState(0.95)(rtt_ms)                                         AS rtt_p95_state,
    avgState(up_loss_permille)                                                 AS up_loss_avg,
    avgState(down_loss_permille)                                               AS down_loss_avg
FROM zerotrack.rtc_qos_snapshots
GROUP BY minute, region, host, service, isp;

-- =============================================================================
-- 3. Backend Structured Lifecycle & Flight Recorder Events (`srv_events`)
--    Captures room_join/ice_connected/first_frame/route_switch/disconnect &
--    10s anomaly flight_recorder_dump payloads. Deduped by event_id.
-- =============================================================================
CREATE TABLE IF NOT EXISTS zerotrack.srv_events
(
    ts              DateTime64(3, 'UTC')      CODEC(Delta(8), ZSTD(1)),
    event_date      Date                      MATERIALIZED toDate(ts),
    server_recv_ts  DateTime64(3, 'UTC')      DEFAULT now64(3) CODEC(Delta(8), ZSTD(1)),
    event_id        String                    CODEC(ZSTD(1)),
    host            LowCardinality(String),
    region          LowCardinality(String)    DEFAULT 'default',
    service         LowCardinality(String),
    env             LowCardinality(String)    DEFAULT 'prod',
    room_id         String                    DEFAULT '' CODEC(ZSTD(1)),
    session_id      String                    DEFAULT '' CODEC(ZSTD(1)),
    event           LowCardinality(String),
    user_id         String                    DEFAULT '' CODEC(ZSTD(1)),
    trace_id        String                    DEFAULT '' CODEC(ZSTD(1)),
    result_code     Int32                     DEFAULT 0 CODEC(T64, ZSTD(1)),
    latency_ms      UInt32                    DEFAULT 0 CODEC(T64, ZSTD(1)),
    payload         String                    CODEC(ZSTD(3)),

    INDEX idx_srv_room     room_id  TYPE bloom_filter(0.01) GRANULARITY 4,
    INDEX idx_srv_user     user_id  TYPE bloom_filter(0.01) GRANULARITY 4,
    INDEX idx_srv_trace    trace_id TYPE bloom_filter(0.01) GRANULARITY 4,
    INDEX idx_srv_event_id event_id TYPE bloom_filter(0.01) GRANULARITY 4
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/tables/{shard}/zerotrack/srv_events', '{replica}', server_recv_ts)
PARTITION BY toYYYYMMDD(event_date)
ORDER BY (service, event, toStartOfHour(ts), user_id, event_id)
TTL event_date + INTERVAL 30 DAY DELETE
SETTINGS ttl_only_drop_parts = 1, merge_with_ttl_timeout = 3600, old_parts_lifetime = 60, index_granularity = 8192;

-- =============================================================================
-- 4. Backend Operational & Error Logs (`srv_logs`)
--    Shorter TTL (14d) + tokenbf_v1 skip index for fast keyword troubleshooting.
-- =============================================================================
CREATE TABLE IF NOT EXISTS zerotrack.srv_logs
(
    ts              DateTime64(3, 'UTC')      CODEC(Delta(8), ZSTD(1)),
    log_date        Date                      MATERIALIZED toDate(ts),
    server_recv_ts  DateTime64(3, 'UTC')      DEFAULT now64(3) CODEC(Delta(8), ZSTD(1)),
    host            LowCardinality(String),
    region          LowCardinality(String)    DEFAULT 'default',
    service         LowCardinality(String),
    env             LowCardinality(String)    DEFAULT 'prod',
    level           LowCardinality(String),
    target          LowCardinality(String)    DEFAULT '',
    room_id         String                    DEFAULT '' CODEC(ZSTD(1)),
    trace_id        String                    DEFAULT '' CODEC(ZSTD(1)),
    user_id         String                    DEFAULT '' CODEC(ZSTD(1)),
    message         String                    CODEC(ZSTD(3)),
    fields          String                    DEFAULT '{}' CODEC(ZSTD(3)),

    INDEX idx_log_room    room_id  TYPE bloom_filter(0.01) GRANULARITY 4,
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
-- 5. Dead-Letter Queue for Malformed JSON Lines (`srv_events_dlq`)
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
-- 6. Unified Client + Server Timeline View (`v_unified_events`)
--    Correlates mobile/desktop `zt_events` with backend `srv_events` in one SQL.
--    Uses `FINAL` to preserve `received_date` partition pruning over 100M+ rows
--    (same-day retries dedup via ReplacingMergeTree; cross-UTC-midnight exact
--    latest view remains available on `zerotrack.v_events_latest`).
-- =============================================================================
CREATE OR REPLACE VIEW zerotrack.v_unified_events AS
SELECT
    received_date                             AS event_date,
    event_time                                AS event_time,
    server_recv_ts                            AS server_recv_ts,
    'client'                                  AS source,
    toString(app_id)                          AS app_or_service,
    replaceAll(toString(install_id), '-', '') AS host_or_install,
    ''                                        AS room_id,
    toString(table_name)                      AS event_name,
    toInt32(0)                                AS result_code,
    toUInt32(0)                               AS latency_ms,
    user_id                                   AS user_id,
    ''                                        AS trace_id,
    payload                                   AS payload
FROM zerotrack.zt_events FINAL
UNION ALL
SELECT
    event_date                                AS event_date,
    ts                                        AS event_time,
    server_recv_ts                            AS server_recv_ts,
    'server'                                  AS source,
    toString(service)                         AS app_or_service,
    toString(host)                            AS host_or_install,
    room_id                                   AS room_id,
    toString(event)                           AS event_name,
    result_code                               AS result_code,
    latency_ms                                AS latency_ms,
    user_id                                   AS user_id,
    trace_id                                  AS trace_id,
    payload                                   AS payload
FROM zerotrack.srv_events;

-- =============================================================================
-- 7. Backend Host Ingestion Health View (`v_srv_ingest_health`)
--    Detects silent/stalled hosts and end-to-end ingestion lag across both streams.
-- =============================================================================
CREATE OR REPLACE VIEW zerotrack.v_srv_ingest_health AS
SELECT
    stream,
    region,
    service,
    host,
    count()                                                                AS rows_last_5m,
    round(count() / 300.0, 1)                                              AS avg_eps_5m,
    max(ts)                                                                AS last_event_ts,
    max(server_recv_ts)                                                    AS last_recv_ts,
    dateDiff('second', max(server_recv_ts), now())                         AS silent_secs,
    round(avg(dateDiff('millisecond', ts, server_recv_ts)), 1)             AS avg_lag_ms,
    round(quantile(0.99)(dateDiff('millisecond', ts, server_recv_ts)), 1)  AS p99_lag_ms
FROM (
    SELECT 'srv_events' AS stream, region, service, host, ts, server_recv_ts
    FROM zerotrack.srv_events
    WHERE event_date >= today() - 1 AND server_recv_ts >= now() - INTERVAL 5 MINUTE
    UNION ALL
    SELECT 'rtc_qos' AS stream, region, service, host, ts, server_recv_ts
    FROM zerotrack.rtc_qos_snapshots
    WHERE event_date >= today() - 1 AND server_recv_ts >= now() - INTERVAL 5 MINUTE
)
GROUP BY stream, region, service, host
ORDER BY silent_secs DESC, stream, service, host;
