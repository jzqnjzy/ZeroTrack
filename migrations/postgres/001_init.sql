-- ZeroTrack PostgreSQL Schema Migration (v0.3)
-- Directly executable DDL: unified PK (app_id, install_id, boot_id, event_seq) + table_id BIGINT

CREATE TABLE IF NOT EXISTS zt_events (
    app_id          TEXT        NOT NULL,
    install_id      UUID        NOT NULL,
    boot_id         UUID        NOT NULL,
    event_seq       BIGINT      NOT NULL CHECK (event_seq > 0),
    table_id        BIGINT      NOT NULL CHECK (table_id BETWEEN 0 AND 4294967295),
    table_name      TEXT        NOT NULL,
    priority        SMALLINT    NOT NULL CHECK (priority BETWEEN 0 AND 2),
    user_id         TEXT        NOT NULL DEFAULT '',
    event_time      TIMESTAMPTZ NOT NULL,
    client_ts       TIMESTAMPTZ NOT NULL,
    server_recv_ts  TIMESTAMPTZ NOT NULL,
    payload         BYTEA       NOT NULL,
    PRIMARY KEY (app_id, install_id, boot_id, event_seq)
);

CREATE INDEX IF NOT EXISTS idx_zt_events_time ON zt_events (app_id, table_name, event_time DESC);
CREATE INDEX IF NOT EXISTS idx_zt_events_user ON zt_events (app_id, user_id, event_time DESC) WHERE user_id <> '';

CREATE TABLE IF NOT EXISTS zt_committed_batches (
    app_id          TEXT        NOT NULL,
    install_id      UUID        NOT NULL,
    boot_id         UUID        NOT NULL,
    batch_digest    BYTEA       NOT NULL CHECK (octet_length(batch_digest) = 32),
    committed_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (app_id, install_id, boot_id, batch_digest)
);

CREATE TABLE IF NOT EXISTS zt_user_upload_status (
    app_id                  TEXT        NOT NULL,
    install_id              UUID        NOT NULL,
    boot_id                 UUID        NOT NULL,
    user_id                 TEXT        NOT NULL DEFAULT '',
    server_received_events  BIGINT      NOT NULL DEFAULT 0,
    server_max_seq          BIGINT      NOT NULL DEFAULT 0,
    unique_batches          BIGINT      NOT NULL DEFAULT 0,
    latest_snapshot_rev     BIGINT      NOT NULL DEFAULT 0,
    snapshot_at             TIMESTAMPTZ NOT NULL DEFAULT now(),
    client_max_seq          BIGINT      NOT NULL DEFAULT 0,
    pending_critical        BIGINT      NOT NULL DEFAULT 0,
    pending_urgent          BIGINT      NOT NULL DEFAULT 0,
    pending_normal          BIGINT      NOT NULL DEFAULT 0,
    client_pending_bytes    BIGINT      NOT NULL DEFAULT 0,
    dropped_quota           BIGINT      NOT NULL DEFAULT 0,
    dropped_oversize        BIGINT      NOT NULL DEFAULT 0,
    dropped_corrupted       BIGINT      NOT NULL DEFAULT 0,
    dropped_saturated       BIGINT      NOT NULL DEFAULT 0,
    first_upload_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_upload_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    gap_first_seen_at       TIMESTAMPTZ NULL,
    PRIMARY KEY (app_id, install_id, boot_id)
);

CREATE INDEX IF NOT EXISTS idx_zt_status_user ON zt_user_upload_status (app_id, user_id, last_upload_at DESC);

CREATE OR REPLACE VIEW v_user_upload_health AS
WITH calc AS (
    SELECT
        app_id, user_id, install_id, boot_id,
        first_upload_at, last_upload_at, snapshot_at, gap_first_seen_at,
        latest_snapshot_rev, unique_batches,
        client_max_seq, server_received_events, server_max_seq,
        pending_critical, pending_urgent, pending_normal,
        (pending_critical + pending_urgent + pending_normal) AS client_pending_total,
        client_pending_bytes,
        dropped_quota, dropped_oversize, dropped_corrupted, dropped_saturated,
        (dropped_quota + dropped_oversize + dropped_corrupted + dropped_saturated) AS client_explicit_dropped
    FROM zt_user_upload_status
)
SELECT
    *,
    GREATEST(0::BIGINT, client_max_seq - server_received_events - client_pending_total - client_explicit_dropped)
        AS unexplained_delta,
    CASE
        WHEN last_upload_at < now() - INTERVAL '7 days' AND client_pending_total > 0 THEN 'STALE_BACKLOG'
        WHEN (client_max_seq - server_received_events - client_pending_total - client_explicit_dropped) > 0
             AND client_pending_total = 0 THEN 'CONFIRMED_GAP_LOSS'
        WHEN (client_max_seq - server_received_events - client_pending_total - client_explicit_dropped) > 0
             THEN 'INVESTIGATE_GAP'
        WHEN client_explicit_dropped > 0 THEN 'EXPLICIT_DROP'
        WHEN client_pending_total > 0 THEN 'BACKLOG'
        ELSE 'HEALTHY'
    END AS health_status
FROM calc;
