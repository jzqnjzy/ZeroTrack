-- ZeroTrack ClickHouse Replicated Cluster Migration (v0.3.1 HA)
-- Runs identically on both JP (replica=jp) and US2 (replica=us2) using {shard}/{replica} macros.
-- Single Source of Truth (`zt_ingest_batches`) + Idempotent MV Derivation (`zt_events` & `zt_user_upload_status`)

CREATE DATABASE IF NOT EXISTS zerotrack;

CREATE TABLE IF NOT EXISTS zerotrack.zt_ingest_batches (
    app_id              LowCardinality(String),
    install_id          UUID,
    boot_id             UUID,
    batch_digest        FixedString(64),
    received_at         DateTime64(3, 'UTC'),
    received_date       Date DEFAULT toDate(received_at),
    snapshot_rev        UInt64,
    snapshot_at         DateTime64(3, 'UTC'),
    client_max_seq      UInt64,
    pending_critical    UInt32,
    pending_urgent      UInt32,
    pending_normal      UInt32,
    pending_bytes       UInt64,
    dropped_quota       UInt32,
    dropped_oversize    UInt32,
    dropped_corrupted   UInt32,
    dropped_saturated   UInt32,
    ev_seq              Array(UInt64),
    ev_table_id         Array(UInt32),
    ev_table_name       Array(String),
    ev_priority         Array(UInt8),
    ev_user_id          Array(String),
    ev_event_time       Array(DateTime64(3, 'UTC')),
    ev_client_ts        Array(DateTime64(3, 'UTC')),
    ev_payload          Array(String),
    client_ip           IPv6 DEFAULT toIPv6('::')
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/zerotrack/zt_ingest_batches', '{replica}')
PARTITION BY toYYYYMMDD(received_date)
ORDER BY (app_id, install_id, boot_id, received_at, batch_digest)
TTL received_at + INTERVAL 6 HOUR DELETE
SETTINGS ttl_only_drop_parts = 1, merge_with_ttl_timeout = 1800, old_parts_lifetime = 60;

CREATE TABLE IF NOT EXISTS zerotrack.zt_events (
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
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/tables/{shard}/zerotrack/zt_events', '{replica}', server_recv_ts)
PARTITION BY toYYYYMMDD(received_date)
ORDER BY (app_id, install_id, boot_id, event_seq)
TTL received_date + INTERVAL 30 DAY DELETE
SETTINGS ttl_only_drop_parts = 1, merge_with_ttl_timeout = 3600, old_parts_lifetime = 60;

CREATE MATERIALIZED VIEW IF NOT EXISTS zerotrack.mv_ingest_to_events TO zerotrack.zt_events AS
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

CREATE TABLE IF NOT EXISTS zerotrack.zt_user_upload_status (
    app_id                  LowCardinality(String),
    install_id              UUID,
    boot_id                 UUID,
    received_seq_bitmap     AggregateFunction(groupBitmap, UInt64),
    unique_batches          AggregateFunction(uniqExact, FixedString(64)),
    server_max_seq          SimpleAggregateFunction(max, UInt64),
    first_upload_at         SimpleAggregateFunction(min, DateTime64(3, 'UTC')),
    last_upload_at          SimpleAggregateFunction(max, DateTime64(3, 'UTC')),
    latest_snapshot_rev     SimpleAggregateFunction(max, UInt64),
    latest_snapshot         AggregateFunction(argMax, Tuple(
                                String, DateTime64(3, 'UTC'), UInt64,
                                UInt32, UInt32, UInt32, UInt64,
                                UInt32, UInt32, UInt32, UInt32
                            ), UInt64)
)
ENGINE = ReplicatedAggregatingMergeTree('/clickhouse/tables/{shard}/zerotrack/zt_user_upload_status', '{replica}')
ORDER BY (app_id, install_id, boot_id)
TTL toDate(last_upload_at) + INTERVAL 30 DAY DELETE
SETTINGS merge_with_ttl_timeout = 3600, old_parts_lifetime = 60, prefer_fetch_merged_part_time_threshold = 5, prefer_fetch_merged_part_size_threshold = 0;

CREATE MATERIALIZED VIEW IF NOT EXISTS zerotrack.mv_ingest_to_status TO zerotrack.zt_user_upload_status AS
SELECT
    app_id, install_id, boot_id,
    groupBitmapArrayState(ev_seq) AS received_seq_bitmap,
    uniqExactState(batch_digest)  AS unique_batches,
    arrayMax(ev_seq)              AS server_max_seq,
    received_at                   AS first_upload_at,
    received_at                   AS last_upload_at,
    snapshot_rev                  AS latest_snapshot_rev,
    argMaxState(
        tuple(
            arrayFirst(x -> x != '', ev_user_id),
            snapshot_at, client_max_seq,
            pending_critical, pending_urgent, pending_normal, pending_bytes,
            dropped_quota, dropped_oversize, dropped_corrupted, dropped_saturated
        ),
        snapshot_rev
    ) AS latest_snapshot
FROM zerotrack.zt_ingest_batches
GROUP BY
    app_id, install_id, boot_id,
    received_at, snapshot_rev, snapshot_at, client_max_seq,
    pending_critical, pending_urgent, pending_normal, pending_bytes,
    dropped_quota, dropped_oversize, dropped_corrupted, dropped_saturated,
    batch_digest, ev_seq, ev_user_id;

CREATE OR REPLACE VIEW zerotrack.v_user_upload_health AS
WITH agg AS (
    SELECT
        app_id,
        replaceAll(toString(install_id), '-', '')               AS install_id_hex,
        replaceAll(toString(boot_id), '-', '')                  AS boot_id_hex,
        toInt64(toUnixTimestamp64Milli(min(first_upload_at)))   AS first_upload_at_ms,
        toInt64(toUnixTimestamp64Milli(max(last_upload_at)))    AS last_upload_at_ms,
        max(latest_snapshot_rev)                                AS latest_snapshot_rev,
        uniqExactMerge(unique_batches)                          AS unique_batches,
        toUInt64(groupBitmapMerge(received_seq_bitmap))         AS server_received_events,
        max(server_max_seq)                                     AS server_max_seq,
        argMaxMerge(latest_snapshot)                            AS snap
    FROM zerotrack.zt_user_upload_status
    GROUP BY app_id, install_id, boot_id
),
calc AS (
    SELECT
        app_id,
        tupleElement(snap, 1)                                   AS user_id,
        install_id_hex,
        boot_id_hex,
        latest_snapshot_rev,
        unique_batches,
        tupleElement(snap, 3)                                   AS client_max_seq,
        server_received_events,
        server_max_seq,
        tupleElement(snap, 4)                                   AS pending_critical,
        tupleElement(snap, 5)                                   AS pending_urgent,
        tupleElement(snap, 6)                                   AS pending_normal,
        toUInt64(tupleElement(snap, 4)) + toUInt64(tupleElement(snap, 5)) + toUInt64(tupleElement(snap, 6))
                                                                AS client_pending_total,
        tupleElement(snap, 7)                                   AS client_pending_bytes,
        toUInt64(tupleElement(snap, 8)) + toUInt64(tupleElement(snap, 9)) + toUInt64(tupleElement(snap, 10)) + toUInt64(tupleElement(snap, 11))
                                                                AS client_explicit_dropped,
        first_upload_at_ms,
        last_upload_at_ms
    FROM agg
)
SELECT
    app_id,
    user_id,
    install_id_hex,
    boot_id_hex,
    latest_snapshot_rev,
    unique_batches,
    client_max_seq,
    server_received_events,
    server_max_seq,
    pending_critical,
    pending_urgent,
    pending_normal,
    client_pending_total,
    client_pending_bytes,
    client_explicit_dropped,
    greatest(0, toInt64(client_max_seq) - toInt64(server_received_events) - toInt64(client_pending_total) - toInt64(client_explicit_dropped))
        AS unexplained_delta,
    multiIf(
        (toInt64(client_max_seq) - toInt64(server_received_events) - toInt64(client_pending_total) - toInt64(client_explicit_dropped)) > 0 AND client_pending_total = 0, 'CONFIRMED_GAP_LOSS',
        (toInt64(client_max_seq) - toInt64(server_received_events) - toInt64(client_pending_total) - toInt64(client_explicit_dropped)) > 0, 'INVESTIGATE_GAP',
        client_explicit_dropped > 0, 'EXPLICIT_DROP',
        client_pending_total > 0, 'BACKLOG',
        'HEALTHY'
    ) AS health_status,
    first_upload_at_ms,
    last_upload_at_ms
FROM calc;
