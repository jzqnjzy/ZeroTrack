-- ARCH-13 v1.7 Online Audio Health Analytics & Dynamic Device Policy Observability (ClickHouse HA)
-- Authoritative source tables: `zerotrack.zt_events_daily` (TTL = 30 DAY > 97h catch-up SLA)
--
-- Design invariants (ARCH-13 §3.4):
--   1. NO incremental Materialized Views on `ReplicatedReplacingMergeTree` (eliminates retry / UTC-midnight double counting).
--   2. All three finalized tables use `ReplicatedMergeTree` + staging table + atomic `REPLACE PARTITION`.
--   3. Strict environment & QA filtering BEFORE aggregation (`dim_app_env.env = 'prod'`, `dim_internal_qa_accounts`, QA `install_id`).
--   4. Exact deduplication via `uniqExactState` (`install_id_state`, `room_id_state`) so multi-hour/multi-route queries
--      never inflate counts; acoustic gating uses `uniqExactMerge(room_id_state) >= 10` & `uniqExactMerge(install_id_state) >= 20`.
--   5. Policy apply table (`zt_audio_policy_apply_hourly`) does NOT require `room_id`, preserving pre-room init failures in ITT denominator.
--   6. Separate sealing watermarks: 73h for acoustic segments (`zt_audio_health_device_hourly`), 97h for policy applies
--      (`zt_audio_policy_apply_hourly`, covers 24h long live + 72h offline retry + 1h alignment).
--
-- NOTE: For single-node ClickHouse deployments, replace `ReplicatedMergeTree('/clickhouse/tables/{shard}/...', '{replica}')`
--       with `MergeTree()`, and `ReplicatedReplacingMergeTree(...)` with `ReplacingMergeTree(...)`.

CREATE DATABASE IF NOT EXISTS zerotrack;

-- =============================================================================
-- 0. Authoritative Environment & Internal QA Filtering Dimensions
--    Missing `app_id` defaults to non-prod (INNER JOIN env = 'prod' fail-closed).
-- =============================================================================
CREATE TABLE IF NOT EXISTS zerotrack.dim_app_env
(
    app_id          LowCardinality(String),
    env             LowCardinality(String), -- 'prod' | 'staging' | 'dev' | 'qa'
    updated_at      DateTime('UTC') DEFAULT now('UTC')
)
ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/tables/{shard}/zerotrack/dim_app_env_v1', '{replica}', updated_at
)
ORDER BY (app_id);

CREATE TABLE IF NOT EXISTS zerotrack.dim_internal_qa_accounts
(
    zt_user_id      String,                 -- matches `zt_events_daily.user_id` ("{tenant}:{uid}")
    effective_from  DateTime('UTC'),
    effective_to    DateTime('UTC'),
    tag             LowCardinality(String) DEFAULT 'qa',
    updated_at      DateTime('UTC') DEFAULT now('UTC')
)
ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/tables/{shard}/zerotrack/dim_internal_qa_accounts_v1', '{replica}', updated_at
)
ORDER BY (zt_user_id, effective_from);

CREATE TABLE IF NOT EXISTS zerotrack.dim_internal_qa_installs
(
    install_id      UUID,
    effective_from  DateTime('UTC'),
    effective_to    DateTime('UTC'),
    tag             LowCardinality(String) DEFAULT 'qa_device',
    updated_at      DateTime('UTC') DEFAULT now('UTC')
)
ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/tables/{shard}/zerotrack/dim_internal_qa_installs_v1', '{replica}', updated_at
)
ORDER BY (install_id, effective_from);

-- Dual-watermark job checkpoint table (supports catch-up after scheduler downtime)
CREATE TABLE IF NOT EXISTS zerotrack.zt_audio_health_job_watermarks
(
    job_name                    LowCardinality(String), -- 'device_hourly' | 'policy_apply_hourly' | 'install_daily'
    last_scanned_server_recv_ts DateTime64(3, 'UTC'),
    last_sealed_hour_ts         DateTime('UTC'),
    updated_at                  DateTime('UTC') DEFAULT now('UTC')
)
ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/tables/{shard}/zerotrack/zt_audio_health_job_watermarks_v1', '{replica}', updated_at
)
ORDER BY (job_name);

-- =============================================================================
-- 1. Acoustic Health Hourly Finalized Table (`zt_audio_health_device_hourly`)
--    Sole source: filtered `rtc_audio_segment`, partitioned by `toYYYYMMDDHH(hour_ts)`
-- =============================================================================
CREATE TABLE IF NOT EXISTS zerotrack.zt_audio_health_device_hourly
(
    hour_ts                 DateTime('UTC'),
    app_id                  LowCardinality(String),
    tenant_scope            LowCardinality(String),
    platform                LowCardinality(String),
    manufacturer            LowCardinality(String),
    model                   LowCardinality(String),
    soc                     LowCardinality(String),
    sdk_int                 UInt16,
    aec_uuid                LowCardinality(String),
    aec_effective           LowCardinality(String),
    ns_effective            LowCardinality(String),
    ns_level                UInt8,
    audio_source            LowCardinality(String),
    route                   LowCardinality(String),
    measurement_stage       LowCardinality(String),
    clean_mic_flag          UInt8,
    policy_version          UInt64,
    experiment_id           LowCardinality(String),
    assigned_group          LowCardinality(String), -- 'control' | 'treatment' | 'none'
    effective_rule_id       LowCardinality(String),
    buzz_algo_ver           UInt16,
    metrics_schema_version  UInt16,

    segment_cnt             UInt64,
    call_cnt                UInt64,
    install_id_state        AggregateFunction(uniqExact, UUID),
    room_id_state           AggregateFunction(uniqExact, String),
    physical_mic_frames     UInt64,
    quiet_mic_frames        UInt64,
    speech_mic_frames       UInt64,
    farend_active_polls     UInt64,
    echo_valid_polls        UInt64,
    echo_det_polls          UInt64,
    erl_valid_polls         UInt64,
    erl_sum_x10             Int64,
    erle_valid_polls        UInt64,
    erle_sum_x10            Int64,
    buzz_valid_frames       UInt64,
    buzz_hit_frames         UInt64,

    mic_raw_hist            Array(UInt64),          -- 24 bins (hist_ver=1)
    mic_apm_out_hist        Array(UInt64),          -- 24 bins (hist_ver=1)
    quiet_mic_hist          Array(UInt64),          -- 24 bins (hist_ver=1)
    speech_mic_hist         Array(UInt64),          -- 24 bins (hist_ver=1)
    erle_hist               Array(UInt64),          -- 10 bins (erle_hist_ver=1)
    buzz_ratio_hist         Array(UInt64),          -- 8 bins  (buzz_algo_ver=1)

    bad_hiss_segments       UInt64,
    bad_buzz_segments       Nullable(UInt64),       -- NULL in Phase 1-3; enabled after Phase 4 calibration
    bad_echo_segments       UInt64,
    bad_erle_segments       UInt64,
    pre_clip_frames         UInt64,
    post_clip_frames        UInt64,
    physical_zero_frames    UInt64,
    post_gate_zero_frames   UInt64,
    apm_failed_frames       UInt64,
    recomputed_at           DateTime('UTC')
)
ENGINE = ReplicatedMergeTree(
    '/clickhouse/tables/{shard}/zerotrack/zt_audio_health_device_hourly_v1', '{replica}'
)
PARTITION BY toYYYYMMDD(hour_ts) * 100 + toHour(hour_ts)
ORDER BY (
    app_id, tenant_scope, platform, hour_ts,
    manufacturer, model, soc, sdk_int,
    aec_uuid, aec_effective, ns_effective, ns_level,
    audio_source, route, measurement_stage, clean_mic_flag,
    policy_version, experiment_id, assigned_group, effective_rule_id,
    buzz_algo_ver, metrics_schema_version
)
TTL hour_ts + INTERVAL 90 DAY DELETE
SETTINGS ttl_only_drop_parts = 1, merge_with_ttl_timeout = 3600, old_parts_lifetime = 60;

CREATE TABLE IF NOT EXISTS zerotrack.zt_audio_health_device_hourly_staging
AS zerotrack.zt_audio_health_device_hourly
ENGINE = ReplicatedMergeTree(
    '/clickhouse/tables/{shard}/zerotrack/zt_audio_health_device_hourly_staging_v1', '{replica}'
)
PARTITION BY toYYYYMMDD(hour_ts) * 100 + toHour(hour_ts)
ORDER BY (
    app_id, tenant_scope, platform, hour_ts,
    manufacturer, model, soc, sdk_int,
    aec_uuid, aec_effective, ns_effective, ns_level,
    audio_source, route, measurement_stage, clean_mic_flag,
    policy_version, experiment_id, assigned_group, effective_rule_id,
    buzz_algo_ver, metrics_schema_version
);

-- =============================================================================
-- 2. Policy Exposure & Terminal Outcome Hourly Table (`zt_audio_policy_apply_hourly`)
--    Sole source: filtered `rtc_audio_policy_apply`, partitioned by `toYYYYMMDDHH(hour_ts)`
--    Converges each `apply_attempt_id` to its unique terminal outcome via
--    `argMax(..., (outcome_seq, server_recv_ts))`. No `room_id` requirement!
-- =============================================================================
CREATE TABLE IF NOT EXISTS zerotrack.zt_audio_policy_apply_hourly
(
    hour_ts                    DateTime('UTC'),
    app_id                     LowCardinality(String),
    tenant_scope               LowCardinality(String),
    platform                   LowCardinality(String),
    manufacturer               LowCardinality(String),
    model                      LowCardinality(String),
    soc                        LowCardinality(String),
    sdk_int                    UInt16,
    aec_uuid                   LowCardinality(String),
    policy_version             UInt64,
    experiment_id              LowCardinality(String),
    assigned_group             LowCardinality(String),
    assigned_rule_id           LowCardinality(String),
    effective_rule_id          LowCardinality(String),

    install_id_state           AggregateFunction(uniqExact, UUID),
    apply_attempts             UInt64,
    applied_ok_cnt             UInt64,
    rejected_invalid_cnt       UInt64,
    init_failed_fallback_cnt   UInt64,
    runtime_circuit_broken_cnt UInt64,
    kill_switched_cnt          UInt64,
    builtin_only_cnt           UInt64,
    recomputed_at              DateTime('UTC')
)
ENGINE = ReplicatedMergeTree(
    '/clickhouse/tables/{shard}/zerotrack/zt_audio_policy_apply_hourly_v1', '{replica}'
)
PARTITION BY toYYYYMMDD(hour_ts) * 100 + toHour(hour_ts)
ORDER BY (
    app_id, tenant_scope, platform, hour_ts,
    manufacturer, model, soc, sdk_int, aec_uuid,
    policy_version, experiment_id, assigned_group,
    assigned_rule_id, effective_rule_id
)
TTL hour_ts + INTERVAL 90 DAY DELETE
SETTINGS ttl_only_drop_parts = 1, merge_with_ttl_timeout = 3600, old_parts_lifetime = 60;

CREATE TABLE IF NOT EXISTS zerotrack.zt_audio_policy_apply_hourly_staging
AS zerotrack.zt_audio_policy_apply_hourly
ENGINE = ReplicatedMergeTree(
    '/clickhouse/tables/{shard}/zerotrack/zt_audio_policy_apply_hourly_staging_v1', '{replica}'
)
PARTITION BY toYYYYMMDD(hour_ts) * 100 + toHour(hour_ts)
ORDER BY (
    app_id, tenant_scope, platform, hour_ts,
    manufacturer, model, soc, sdk_int, aec_uuid,
    policy_version, experiment_id, assigned_group,
    assigned_rule_id, effective_rule_id
);

-- =============================================================================
-- 3. Install-Equal-Weighted Daily Table (`zt_audio_health_install_daily`)
--    Strict "one install, one vote" source table for device ranking & A/B tests.
-- =============================================================================
CREATE TABLE IF NOT EXISTS zerotrack.zt_audio_health_install_daily
(
    day_date                Date,
    app_id                  LowCardinality(String),
    tenant_scope            LowCardinality(String),
    platform                LowCardinality(String),
    install_id              UUID,
    manufacturer            LowCardinality(String),
    model                   LowCardinality(String),
    soc                     LowCardinality(String),
    sdk_int                 UInt16,
    aec_uuid                LowCardinality(String),
    aec_effective           LowCardinality(String),
    clean_mic_flag          UInt8,
    policy_version          UInt64,
    experiment_id           LowCardinality(String),
    assigned_group          LowCardinality(String),
    effective_rule_id       LowCardinality(String),
    buzz_algo_ver           UInt16,

    segment_cnt             UInt64,
    room_id_state           AggregateFunction(uniqExact, String),
    physical_mic_frames     UInt64,
    quiet_mic_frames        UInt64,
    speech_mic_frames       UInt64,
    farend_active_polls     UInt64,
    echo_valid_polls        UInt64,
    echo_det_polls          UInt64,
    erl_valid_polls         UInt64,
    erl_sum_x10             Int64,
    erle_valid_polls        UInt64,
    erle_sum_x10            Int64,
    buzz_valid_frames       UInt64,
    buzz_hit_frames         UInt64,

    mic_apm_out_hist        Array(UInt64),
    quiet_mic_hist          Array(UInt64),
    speech_mic_hist         Array(UInt64),
    erle_hist               Array(UInt64),
    buzz_ratio_hist         Array(UInt64),
    recomputed_at           DateTime('UTC')
)
ENGINE = ReplicatedMergeTree(
    '/clickhouse/tables/{shard}/zerotrack/zt_audio_health_install_daily_v1', '{replica}'
)
PARTITION BY toYYYYMMDD(day_date)
ORDER BY (
    app_id, tenant_scope, platform, day_date,
    manufacturer, model, soc, sdk_int, aec_uuid,
    aec_effective, clean_mic_flag, policy_version,
    experiment_id, assigned_group, effective_rule_id,
    buzz_algo_ver, install_id
)
TTL day_date + INTERVAL 90 DAY DELETE
SETTINGS ttl_only_drop_parts = 1, merge_with_ttl_timeout = 3600, old_parts_lifetime = 60;

CREATE TABLE IF NOT EXISTS zerotrack.zt_audio_health_install_daily_staging
AS zerotrack.zt_audio_health_install_daily
ENGINE = ReplicatedMergeTree(
    '/clickhouse/tables/{shard}/zerotrack/zt_audio_health_install_daily_staging_v1', '{replica}'
)
PARTITION BY toYYYYMMDD(day_date)
ORDER BY (
    app_id, tenant_scope, platform, day_date,
    manufacturer, model, soc, sdk_int, aec_uuid,
    aec_effective, clean_mic_flag, policy_version,
    experiment_id, assigned_group, effective_rule_id,
    buzz_algo_ver, install_id
);

-- =============================================================================
-- 4. Reference Parameterized Recompute Queries (for scheduler / cron runner)
--
-- [A] Recompute `zt_audio_health_device_hourly` for `:target_hour` (UTC):
--   1. ALTER TABLE zerotrack.zt_audio_health_device_hourly_staging DROP PARTITION :p;
--   2. INSERT INTO zerotrack.zt_audio_health_device_hourly_staging
--      WITH ev_dedup AS (
--          SELECT app_id, install_id, boot_id, event_seq,
--                 argMax(tuple(user_id, payload), (server_recv_ts, cityHash64(payload))) AS latest
--          FROM zerotrack.zt_events_daily
--          WHERE table_name = 'rtc_audio_segment'
--            AND received_date BETWEEN toDate(:target_hour) AND toDate(:target_hour + INTERVAL 73 HOUR)
--          GROUP BY app_id, install_id, boot_id, event_seq
--      ),
--      seg_dedup AS (
--          SELECT
--              ev_dedup.app_id                                                        AS app_id,
--              JSONExtractString(latest.2, 'segment_id')                              AS segment_id,
--              any(ev_dedup.install_id)                                               AS install_id,
--              any(if(startsWith(latest.1, 'anon:') OR position(latest.1, ':') = 0,
--                     'global', splitByChar(':', latest.1)[1]))                       AS tenant_scope,
--              any(JSONExtractString(latest.2, 'platform'))                           AS platform,
--              any(JSONExtractString(latest.2, 'manufacturer'))                       AS manufacturer,
--              any(JSONExtractString(latest.2, 'model'))                              AS model,
--              any(JSONExtractString(latest.2, 'soc'))                                AS soc,
--              any(JSONExtractUInt(latest.2, 'sdk_int'))                              AS sdk_int,
--              any(JSONExtractString(latest.2, 'aec_uuid'))                           AS aec_uuid,
--              any(JSONExtractString(latest.2, 'aec_effective'))                      AS aec_effective,
--              any(JSONExtractString(latest.2, 'ns_effective'))                       AS ns_effective,
--              any(JSONExtractUInt(latest.2, 'ns_level'))                             AS ns_level,
--              any(JSONExtractString(latest.2, 'audio_source'))                       AS audio_source,
--              any(JSONExtractString(latest.2, 'route'))                              AS route,
--              any(JSONExtractString(latest.2, 'measurement_stage'))                  AS measurement_stage,
--              any(JSONExtractUInt(latest.2, 'clean_mic_flag'))                       AS clean_mic_flag,
--              any(JSONExtractUInt(latest.2, 'policy_version'))                       AS policy_version,
--              any(JSONExtractString(latest.2, 'experiment_id'))                      AS experiment_id,
--              any(JSONExtractString(latest.2, 'assigned_group'))                     AS assigned_group,
--              any(JSONExtractString(latest.2, 'effective_rule_id'))                  AS effective_rule_id,
--              any(JSONExtractUInt(latest.2, 'buzz_algo_ver'))                        AS buzz_algo_ver,
--              any(JSONExtractUInt(latest.2, 'metrics_schema_version'))               AS metrics_schema_version,
--              any(latest.2)                                                          AS p
--          FROM ev_dedup
--          INNER JOIN zerotrack.dim_app_env env FINAL ON env.app_id = ev_dedup.app_id AND env.env = 'prod'
--          LEFT ANTI JOIN zerotrack.dim_internal_qa_accounts qa FINAL
--              ON qa.zt_user_id = latest.1
--             AND parseDateTime64BestEffort(JSONExtractString(latest.2, 'segment_end_ts')) BETWEEN qa.effective_from AND qa.effective_to
--          LEFT ANTI JOIN zerotrack.dim_internal_qa_installs qai FINAL
--              ON qai.install_id = ev_dedup.install_id
--             AND parseDateTime64BestEffort(JSONExtractString(latest.2, 'segment_end_ts')) BETWEEN qai.effective_from AND qai.effective_to
--          WHERE toStartOfHour(parseDateTime64BestEffort(JSONExtractString(latest.2, 'segment_end_ts'))) = :target_hour
--            AND length(JSONExtract(latest.2, 'mic_raw_hist', 'Array(UInt64)')) = 24
--            AND length(JSONExtract(latest.2, 'mic_apm_out_hist', 'Array(UInt64)')) = 24
--            AND length(JSONExtract(latest.2, 'quiet_mic_hist', 'Array(UInt64)')) = 24
--            AND length(JSONExtract(latest.2, 'speech_mic_hist', 'Array(UInt64)')) = 24
--            AND length(JSONExtract(latest.2, 'erle_hist', 'Array(UInt64)')) = 10
--            AND length(JSONExtract(latest.2, 'buzz_ratio_hist', 'Array(UInt64)')) = 8
--          GROUP BY ev_dedup.app_id, segment_id
--      )
--      SELECT
--          :target_hour AS hour_ts, app_id, tenant_scope, platform, manufacturer, model, soc, sdk_int,
--          aec_uuid, aec_effective, ns_effective, ns_level, audio_source, route, measurement_stage,
--          clean_mic_flag, policy_version, experiment_id, assigned_group, effective_rule_id,
--          buzz_algo_ver, metrics_schema_version,
--          count() AS segment_cnt,
--          uniqExact(JSONExtractString(p, 'call_id')) AS call_cnt,
--          uniqExactState(install_id) AS install_id_state,
--          uniqExactStateIf(JSONExtractString(p, 'room_id'), JSONExtractString(p, 'room_id') != '') AS room_id_state,
--          sum(JSONExtractUInt(p, 'physical_mic_frames')) AS physical_mic_frames,
--          sum(JSONExtractUInt(p, 'quiet_mic_frames')) AS quiet_mic_frames,
--          sum(JSONExtractUInt(p, 'speech_mic_frames')) AS speech_mic_frames,
--          sum(JSONExtractUInt(p, 'farend_active_polls')) AS farend_active_polls,
--          sum(JSONExtractUInt(p, 'echo_valid_polls')) AS echo_valid_polls,
--          sum(JSONExtractUInt(p, 'echo_det_polls')) AS echo_det_polls,
--          sum(JSONExtractUInt(p, 'erl_valid_polls')) AS erl_valid_polls,
--          sum(JSONExtractInt(p, 'erl_sum_x10')) AS erl_sum_x10,
--          sum(JSONExtractUInt(p, 'erle_valid_polls')) AS erle_valid_polls,
--          sum(JSONExtractInt(p, 'erle_sum_x10')) AS erle_sum_x10,
--          sum(JSONExtractUInt(p, 'buzz_valid_frames')) AS buzz_valid_frames,
--          sum(JSONExtractUInt(p, 'buzz_hit_frames')) AS buzz_hit_frames,
--          sumForEach(JSONExtract(p, 'mic_raw_hist', 'Array(UInt64)')) AS mic_raw_hist,
--          sumForEach(JSONExtract(p, 'mic_apm_out_hist', 'Array(UInt64)')) AS mic_apm_out_hist,
--          sumForEach(JSONExtract(p, 'quiet_mic_hist', 'Array(UInt64)')) AS quiet_mic_hist,
--          sumForEach(JSONExtract(p, 'speech_mic_hist', 'Array(UInt64)')) AS speech_mic_hist,
--          sumForEach(JSONExtract(p, 'erle_hist', 'Array(UInt64)')) AS erle_hist,
--          sumForEach(JSONExtract(p, 'buzz_ratio_hist', 'Array(UInt64)')) AS buzz_ratio_hist,
--          countIf(
--              arraySum(JSONExtract(p, 'quiet_mic_hist', 'Array(UInt64)')) >= 100
--              AND arraySum(arraySlice(JSONExtract(p, 'quiet_mic_hist', 'Array(UInt64)'), 15, 10)) * 10
--                  >= arraySum(JSONExtract(p, 'quiet_mic_hist', 'Array(UInt64)')) * 9
--          ) AS bad_hiss_segments,
--          CAST(NULL, 'Nullable(UInt64)') AS bad_buzz_segments,
--          countIf(
--              JSONExtractUInt(p, 'echo_valid_polls') >= 10
--              AND JSONExtractUInt(p, 'echo_det_polls') * 1000 >= JSONExtractUInt(p, 'echo_valid_polls') * 200
--          ) AS bad_echo_segments,
--          countIf(
--              arraySum(JSONExtract(p, 'erle_hist', 'Array(UInt64)')) >= 10
--              AND arraySum(arraySlice(JSONExtract(p, 'erle_hist', 'Array(UInt64)'), 1, 3)) * 2
--                  >= arraySum(JSONExtract(p, 'erle_hist', 'Array(UInt64)'))
--          ) AS bad_erle_segments,
--          sum(JSONExtractUInt(p, 'pre_clip_frames')) AS pre_clip_frames,
--          sum(JSONExtractUInt(p, 'post_clip_frames')) AS post_clip_frames,
--          sum(JSONExtractUInt(p, 'physical_zero_frames')) AS physical_zero_frames,
--          sum(JSONExtractUInt(p, 'post_gate_zero_frames')) AS post_gate_zero_frames,
--          sum(JSONExtractUInt(p, 'apm_failed_frames')) AS apm_failed_frames,
--          now('UTC') AS recomputed_at
--      FROM seg_dedup
--      GROUP BY
--          app_id, tenant_scope, platform, manufacturer, model, soc, sdk_int,
--          aec_uuid, aec_effective, ns_effective, ns_level, audio_source, route, measurement_stage,
--          clean_mic_flag, policy_version, experiment_id, assigned_group, effective_rule_id,
--          buzz_algo_ver, metrics_schema_version;
--   3. ALTER TABLE zerotrack.zt_audio_health_device_hourly REPLACE PARTITION :p FROM zerotrack.zt_audio_health_device_hourly_staging;
--
-- [B] Recompute `zt_audio_policy_apply_hourly` for `:target_hour` (97h lookback):
--   1. ALTER TABLE zerotrack.zt_audio_policy_apply_hourly_staging DROP PARTITION :p;
--   2. INSERT INTO zerotrack.zt_audio_policy_apply_hourly_staging
--      WITH ev_dedup AS (
--          SELECT app_id, install_id, boot_id, event_seq,
--                 argMax(tuple(user_id, payload, server_recv_ts), (server_recv_ts, cityHash64(payload))) AS latest
--          FROM zerotrack.zt_events_daily
--          WHERE table_name = 'rtc_audio_policy_apply'
--            AND received_date BETWEEN toDate(:target_hour) AND toDate(:target_hour + INTERVAL 97 HOUR)
--          GROUP BY app_id, install_id, boot_id, event_seq
--      ),
--      attempt_terminal AS (
--          SELECT
--              ev_dedup.app_id AS app_id,
--              JSONExtractString(latest.2, 'apply_attempt_id') AS apply_attempt_id,
--              any(ev_dedup.install_id) AS install_id,
--              any(if(startsWith(latest.1, 'anon:') OR position(latest.1, ':') = 0,
--                     'global', splitByChar(':', latest.1)[1])) AS tenant_scope,
--              any(JSONExtractString(latest.2, 'platform')) AS platform,
--              any(JSONExtractString(latest.2, 'manufacturer')) AS manufacturer,
--              any(JSONExtractString(latest.2, 'model')) AS model,
--              any(JSONExtractString(latest.2, 'soc')) AS soc,
--              any(JSONExtractUInt(latest.2, 'sdk_int')) AS sdk_int,
--              any(JSONExtractString(latest.2, 'aec_uuid')) AS aec_uuid,
--              any(JSONExtractUInt(latest.2, 'policy_version')) AS policy_version,
--              any(JSONExtractString(latest.2, 'experiment_id')) AS experiment_id,
--              any(JSONExtractString(latest.2, 'assigned_group')) AS assigned_group,
--              any(JSONExtractString(latest.2, 'assigned_rule_id')) AS assigned_rule_id,
--              argMax(
--                  tuple(
--                      JSONExtractString(latest.2, 'apply_outcome'),
--                      JSONExtractString(latest.2, 'effective_rule_id'),
--                      JSONExtractString(latest.2, 'fallback_reason')
--                  ),
--                  (JSONExtractUInt(latest.2, 'outcome_seq'), latest.3)
--              ) AS term
--          FROM ev_dedup
--          INNER JOIN zerotrack.dim_app_env env FINAL ON env.app_id = ev_dedup.app_id AND env.env = 'prod'
--          LEFT ANTI JOIN zerotrack.dim_internal_qa_accounts qa FINAL
--              ON qa.zt_user_id = latest.1
--             AND parseDateTime64BestEffort(JSONExtractString(latest.2, 'attempt_ts')) BETWEEN qa.effective_from AND qa.effective_to
--          LEFT ANTI JOIN zerotrack.dim_internal_qa_installs qai FINAL
--              ON qai.install_id = ev_dedup.install_id
--             AND parseDateTime64BestEffort(JSONExtractString(latest.2, 'attempt_ts')) BETWEEN qai.effective_from AND qai.effective_to
--          WHERE toStartOfHour(parseDateTime64BestEffort(JSONExtractString(latest.2, 'attempt_ts'))) = :target_hour
--          GROUP BY ev_dedup.app_id, apply_attempt_id
--      )
--      SELECT
--          :target_hour AS hour_ts, app_id, tenant_scope, platform, manufacturer, model, soc, sdk_int, aec_uuid,
--          policy_version, experiment_id, assigned_group, assigned_rule_id,
--          term.2 AS effective_rule_id,
--          uniqExactState(install_id) AS install_id_state,
--          count() AS apply_attempts,
--          countIf(term.1 = 'applied_ok') AS applied_ok_cnt,
--          countIf(term.1 = 'rejected_invalid') AS rejected_invalid_cnt,
--          countIf(term.1 = 'init_failed_fallback') AS init_failed_fallback_cnt,
--          countIf(term.1 = 'runtime_circuit_broken') AS runtime_circuit_broken_cnt,
--          countIf(term.1 = 'kill_switched') AS kill_switched_cnt,
--          countIf(term.1 = 'builtin_only') AS builtin_only_cnt,
--          now('UTC') AS recomputed_at
--      FROM attempt_terminal
--      GROUP BY
--          app_id, tenant_scope, platform, manufacturer, model, soc, sdk_int, aec_uuid,
--          policy_version, experiment_id, assigned_group, assigned_rule_id, effective_rule_id;
--   3. ALTER TABLE zerotrack.zt_audio_policy_apply_hourly REPLACE PARTITION :p FROM zerotrack.zt_audio_policy_apply_hourly_staging;
