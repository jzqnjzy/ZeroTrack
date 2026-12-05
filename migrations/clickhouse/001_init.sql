-- ZeroTrack ClickHouse Schema Migration (v0.3)
-- Single Source of Truth (`zt_ingest_batches`) + Idempotent MV Derivation (`zt_events` & `zt_user_upload_status`)

CREATE TABLE IF NOT EXISTS zt_ingest_batches (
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
ENGINE = MergeTree()
PARTITION BY toYYYYMM(received_date)
ORDER BY (app_id, install_id, boot_id, received_at, batch_digest)
TTL received_date + INTERVAL 7 DAY DELETE;

CREATE TABLE IF NOT EXISTS zt_events (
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
ENGINE = ReplacingMergeTree(server_recv_ts)
PARTITION BY toYYYYMM(received_date)
ORDER BY (app_id, install_id, boot_id, event_seq)
TTL received_date + INTERVAL 90 DAY DELETE;

CREATE MATERIALIZED VIEW IF NOT EXISTS mv_ingest_to_events TO zt_events AS
SELECT
    app_id, install_id, boot_id,
    ev_seq AS event_seq, ev_table_id AS table_id, ev_table_name AS table_name,
    ev_priority AS priority, ev_user_id AS user_id, received_date,
    ev_event_time AS event_time, ev_client_ts AS client_ts,
    received_at AS server_recv_ts, ev_payload AS payload, client_ip
FROM zt_ingest_batches
ARRAY JOIN
    ev_seq, ev_table_id, ev_table_name, ev_priority,
    ev_user_id, ev_event_time, ev_client_ts, ev_payload;

CREATE TABLE IF NOT EXISTS zt_user_upload_status (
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
ENGINE = AggregatingMergeTree()
ORDER BY (app_id, install_id, boot_id)
TTL toDate(last_upload_at) + INTERVAL 90 DAY DELETE;

CREATE MATERIALIZED VIEW IF NOT EXISTS mv_ingest_to_status TO zt_user_upload_status AS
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
            if(empty(ev_user_id), '', arrayElement(ev_user_id, -1)),
            snapshot_at, client_max_seq,
            pending_critical, pending_urgent, pending_normal, pending_bytes,
            dropped_quota, dropped_oversize, dropped_corrupted, dropped_saturated
        ),
        snapshot_rev
    ) AS latest_snapshot
FROM zt_ingest_batches
GROUP BY
    app_id, install_id, boot_id, received_at, snapshot_rev, snapshot_at,
    client_max_seq, pending_critical, pending_urgent, pending_normal,
    pending_bytes, dropped_quota, dropped_oversize, dropped_corrupted,
    dropped_saturated, ev_seq, ev_user_id, batch_digest;

CREATE OR REPLACE VIEW v_user_upload_health AS
SELECT
    app_id, user_id, install_id, boot_id,
    first_upload_at, last_upload_at, snapshot_at, latest_snapshot_rev,
    unique_batches, client_max_seq, server_received_events, server_max_seq,
    pending_critical, pending_urgent, pending_normal,
    (pending_critical + pending_urgent + pending_normal) AS client_pending_total,
    client_pending_bytes,
    dropped_quota, dropped_oversize, dropped_corrupted, dropped_saturated,
    (dropped_quota + dropped_oversize + dropped_corrupted + dropped_saturated) AS client_explicit_dropped,
    greatest(
        toInt64(0),
        toInt64(client_max_seq) - toInt64(server_received_events)
        - toInt64(pending_critical + pending_urgent + pending_normal)
        - toInt64(dropped_quota + dropped_oversize + dropped_corrupted + dropped_saturated)
    ) AS unexplained_delta,
    multiIf(
        last_upload_at < now() - INTERVAL 7 DAY AND (pending_critical + pending_urgent + pending_normal) > 0, 'STALE_BACKLOG',
        unexplained_delta > 0 AND (pending_critical + pending_urgent + pending_normal) = 0, 'CONFIRMED_GAP_LOSS',
        unexplained_delta > 0, 'INVESTIGATE_GAP',
        (dropped_quota + dropped_oversize + dropped_corrupted + dropped_saturated) > 0, 'EXPLICIT_DROP',
        (pending_critical + pending_urgent + pending_normal) > 0, 'BACKLOG',
        'HEALTHY'
    ) AS health_status
FROM (
    SELECT
        app_id, install_id, boot_id,
        min(first_upload_at)                  AS first_upload_at,
        max(last_upload_at)                   AS last_upload_at,
        max(latest_snapshot_rev)              AS latest_snapshot_rev,
        uniqExactMerge(unique_batches)        AS unique_batches,
        groupBitmapMerge(received_seq_bitmap) AS server_received_events,
        max(server_max_seq)                   AS server_max_seq,
        argMaxMerge(latest_snapshot)          AS snap,
        tupleElement(snap, 1)                 AS user_id,
        tupleElement(snap, 2)                 AS snapshot_at,
        tupleElement(snap, 3)                 AS client_max_seq,
        tupleElement(snap, 4)                 AS pending_critical,
        tupleElement(snap, 5)                 AS pending_urgent,
        tupleElement(snap, 6)                 AS pending_normal,
        tupleElement(snap, 7)                 AS client_pending_bytes,
        tupleElement(snap, 8)                 AS dropped_quota,
        tupleElement(snap, 9)                 AS dropped_oversize,
        tupleElement(snap, 10)                AS dropped_corrupted,
        tupleElement(snap, 11)                AS dropped_saturated
    FROM zt_user_upload_status
    GROUP BY app_id, install_id, boot_id
);
