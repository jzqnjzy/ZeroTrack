# ZeroTrack 服务端极简部署、自动去重与用户上传健康监控架构

> 版本：v0.3（可冻结开工版 — 修复 ClickHouse 单一提交事实源、PostgreSQL 可直接执行 DDL、双库一致对账与 Singleflight 并发控制）  
> 关联文档：[总架构设计](./ARCHITECTURE.md) | [存储引擎与唯一字节规范](./STORAGE_FORMAT.md) | [智能上报与传输协议](./SMART_UPLOAD_PROTOCOL.md)

本文档定义 ZeroTrack 服务端的极简生产落地方案，核心满足：
1. **双组件一键部署**：默认仅需 **1 个 Rust 网关二进制（`zerotrack-ingest`）+ 1 个数据库（ClickHouse 或 PostgreSQL）**，零 Kafka、零 Redis 起步；
2. **高性能 + 端到端严格自动去重**：统一事件主键 **`(app_id, install_id, boot_id, event_seq)`**，仅在持久提交完成后回显 `acked_batch_digest`；
3. **专属用户上传状态表（`zt_user_upload_status`）与双库一致视图（`v_user_upload_health`）**：基于单调递增 `snapshot_rev`，精准呈现每个用户/设备当前**本地还剩多少条未上传**、**端侧显式丢弃明细**及**待调查未知差额**，并明确运行时监控与终态精确对账的边界。

---

## 1. 极简高性能架构（双组件起步，按需扩展）

```mermaid
flowchart LR
    subgraph Clients["全终端 ZeroTrack SDK"]
        C["BatchEnvelope (单一归属域 + 64B 版本化快照 + 32B HMAC)"]
    end

    subgraph Ingest["zerotrack-ingest (单个 Rust axum 二进制)"]
        Guard["限流 (429) / 体积门禁 (413) / 鉴权 (401)"]
        Proto["zerotrack-proto 同源解码\n验 HMAC -> HKDF -> Chunk AEAD -> LZ4(防炸弹)"]
        SF["Singleflight + 有界 Moka LRU\n按 (app_id, install_id, batch_digest) 防并发穿透"]
        MicroBatch["多维有界微批聚合器\n(200ms / 5000行 / 8MiB明文 / 256请求)"]
        Ctrl["RFC 8785 + Ed25519 配置签名反馈"]
    end

    subgraph DB["单一数据库 (ClickHouse 或 PostgreSQL)"]
        Fact["单一提交事实源 (CH: zt_ingest_batches / PG: 同事务原子写)"]
        Raw["zt_events (自动去重明细表)"]
        Status["zt_user_upload_status (按 snapshot_rev 单调更新)"]
        View["v_user_upload_health (CH / PG 双库同口径视图)"]
    end

    C -->|"POST /v1/ingest"| Guard --> Proto --> SF --> MicroBatch
    MicroBatch -->|"确认提交成功后再回 200 + acked_batch_digest"| Fact
    Fact --> Raw
    Fact --> Status
    Status --> View
    Ctrl -.->|"200 OK + acked_batch_digest + signed_config"| C
```

### 关键并发与内存防线（修复微批内存放大与穿透）
1. **Singleflight + Moka L1 缓存（零 Redis）**：
   - 先完成身份授权，再以 **`(app_id, install_id, batch_digest)`** 进入进程内 Singleflight：
     - 同一逻辑批的并发重传共享同一个提交 Future，失败统一释放；
     - 仅在数据库**明确提交成功**后才将 `(app_id, install_id, batch_digest)` 写入有界 Moka LRU（如 64 MiB，TTL 10 分钟）；
     - 若缓存中出现相同身份但内容摘要不符，直接拒绝确认。
2. **多维有界微批聚合（彻底防 OOM）**：
   - 200 ms 计时从微批首条入队起算；达到以下**任意一个阈值即立即刷库**：
     - `max_rows = 5_000`
     - **`max_raw_bytes = 8 MiB`**（彻底防止 5000 × 64 KiB = 312.5 MiB OOM！）
     - `max_compressed_bytes = 4 MiB`
     - `max_requests = 256`
   - 通道满立即返回 `429 + Retry-After` 自然反压；
   - **单请求隔离**：解码/校验错误在入微批前即单独拦截返回；入微批后每个 HTTP 请求持 `oneshot` 等待其全部关联微批提交成功才回 `200 + acked_batch_digest`，单个异常请求绝不连累同微批其他好请求。

### 生产最小部署示例（固定镜像版本 + 密钥挂载 + 迁移）
```yaml
services:
  zerotrack-ingest:
    image: zerotrack/ingest:0.3.0
    ports: ["8080:8080"]
    volumes:
      - ./config/keys.toml:/etc/zerotrack/keys.toml:ro
    environment:
      ZT_DB_DRIVER: "clickhouse" # 或 "postgres"
      ZT_DB_DSN: "http://clickhouse:8123/zerotrack"
      ZT_KEYS_FILE: "/etc/zerotrack/keys.toml"
      ZT_BATCH_FLUSH_MS: "200"
      ZT_BATCH_MAX_ROWS: "5000"
      ZT_BATCH_MAX_RAW_BYTES: "8388608"
      ZT_ADMIN_TOKEN_FILE: "/run/secrets/zt_admin_token" # 管理接口强制独立鉴权，生产默认关闭故障注入
    depends_on:
      clickhouse:
        condition: service_healthy

  clickhouse:
    image: clickhouse/clickhouse-server:24.8.6-alpine
    volumes:
      - ./ch_data:/var/lib/clickhouse
      - ./migrations/clickhouse:/docker-entrypoint-initdb.d:ro
    healthcheck:
      test: ["CMD", "clickhouse-client", "--query", "SELECT 1"]
      interval: 5s
      retries: 10
```

---

## 2. 服务端处理与去重流水线（6 步闭环）

1. **接入门禁**：Body > `1 MiB` 回 `413 PAYLOAD_TOO_LARGE`；通道满回 `429 + Retry-After`；提取 HTTP `Authorization` 或 `BatchEnvelope.auth_token` 鉴权（401 回 `AUTH_EXPIRED`），严格禁止将令牌写入日志/APM/WAL。
2. **解包与整批归属认证**：校验 `"ZTBE"`、单一归属域、64B 版本化 `StatusSnapshot`、校验 `envelope_mac (HMAC-SHA256)` 与 `batch_digest` 一致性。
3. **Singleflight + L1 查询**：命中 `DONE` 直接返回 `200 OK` + 回显 `acked_batch_digest` + 可选顺风车配置。
4. **同源解密与防炸弹解压**：按 `(app_id, key_id)` 查密钥（未知回 `401 KEY_UNKNOWN`）；`HKDF-SHA256` 派生 `enc_key` → 逐 Chunk 校验 75B `AAD_chunk` 与 Poly1305 Tag → **LZ4 Block** 解压（硬上限：单 Chunk `raw_len ≤ 128 KiB`、单批总明文 `≤ 4 MiB`，强制消费至末尾无尾随字节）；核对解码条数、`min_seq/max_seq` 与外层声明完全一致。
5. **时间漂移校准**：保留 `client_ts` 与 `server_recv_ts`；分区归属日期采用**不可变事件采集日期（对明显错误系统时间钳位至 `[server_recv_date - 30d, server_recv_date + 1d]`）**，避免同一事件重发跨月落入不同分区。
6. **单一提交事实落库 + 严格收据返回**：等待数据库提交完成并完整校验执行结果后，标记 L1 `DONE`，返回 **`200 OK`** + **`acked_batch_digest`** + 可选 RFC 8785 Ed25519 签名顺风车配置。

---

## 3. 方案一：ClickHouse（单一提交事实源 + 精确 Bitmap 状态）

> **解决双写无跨表事务（P0-9）**：网关只向 **1 张核心批接收表 `zt_ingest_batches`**（或单事务批次流）提交，使用原生协议或 HTTP 完整读取响应体 + `wait_end_of_query=1` + `async_insert=0` 确认执行零错误后再回 `200 + acked_batch_digest`！明细表 `zt_events` 与状态表 `zt_user_upload_status` 均由该单一提交表经 **Materialized View 幂等派生**，彻底消除“明细成功、状态失败”的双写撕裂与 `upload_batches` 重复累加问题！

```sql
-- 0. 单一提交事实源表（网关唯一写入目标，支持随时幂等重放与完整排障）
--    按批次粒写入，每批仅 1 行，写入极快且具备单表原子 block 语义
CREATE TABLE zt_ingest_batches (
    app_id              LowCardinality(String),
    install_id          UUID,
    boot_id             UUID,
    batch_digest        FixedString(32),
    received_at         DateTime64(3, 'UTC'),
    received_date       Date,
    -- 整张端侧原子快照（来自 BatchEnvelope 64B Snapshot）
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
    -- 本批展开后的列式数组（供 MV 分别派生明细与精确状态）
    ev_seq              Array(UInt64),
    ev_table_id         Array(UInt32),
    ev_table_name       Array(String),
    ev_priority         Array(UInt8),
    ev_user_id          Array(String),
    ev_event_time       Array(DateTime64(3, 'UTC')),
    ev_client_ts        Array(DateTime64(3, 'UTC')),
    ev_payload          Array(String),
    client_ip           IPv6
)
ENGINE = MergeTree()
PARTITION BY toYYYYMM(received_date)
ORDER BY (app_id, install_id, boot_id, received_at, batch_digest)
TTL received_date + INTERVAL 7 DAY DELETE; -- 短期保留批事实用于排障与重放

-- 1. 事件明细表（统一去重主键：(app_id, install_id, boot_id, event_seq)）
CREATE TABLE zt_events (
    app_id          LowCardinality(String),
    install_id      UUID,
    boot_id         UUID,
    event_seq       UInt64,
    table_id        UInt32,
    table_name      LowCardinality(String),
    priority        UInt8,
    user_id         String,
    received_date   Date,                 -- 与状态表统一保留 90 天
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

-- MV-1：从单一事实表展开写入 zt_events（自动去重）
CREATE MATERIALIZED VIEW mv_ingest_to_events TO zt_events AS
SELECT
    app_id,
    install_id,
    boot_id,
    ev_seq          AS event_seq,
    ev_table_id     AS table_id,
    ev_table_name   AS table_name,
    ev_priority     AS priority,
    ev_user_id      AS user_id,
    received_date,
    ev_event_time   AS event_time,
    ev_client_ts    AS client_ts,
    received_at     AS server_recv_ts,
    ev_payload      AS payload,
    client_ip
FROM zt_ingest_batches
ARRAY JOIN
    ev_seq, ev_table_id, ev_table_name, ev_priority,
    ev_user_id, ev_event_time, ev_client_ts, ev_payload;

-- 2. 用户上传健康与本地积压专表（TTL 与明细表统一为 90 天！杜绝 31 天静默误报洞）
CREATE TABLE zt_user_upload_status (
    app_id                  LowCardinality(String),
    install_id              UUID,
    boot_id                 UUID,
    -- 精确去重统计：RoaringBitmap 记 seq、uniqExact 记唯一批数（重放 100% 幂等！）
    received_seq_bitmap     AggregateFunction(groupBitmap, UInt64),
    unique_batches          AggregateFunction(uniqExact, FixedString(32)),
    server_max_seq          SimpleAggregateFunction(max, UInt64),
    first_upload_at         SimpleAggregateFunction(min, DateTime64(3, 'UTC')),
    last_upload_at          SimpleAggregateFunction(max, DateTime64(3, 'UTC')),
    -- 整张端侧快照用单个 tuple 按 snapshot_rev 原子替换！（解决同 H 排空倒退与列间撕裂）
    latest_snapshot_rev     SimpleAggregateFunction(max, UInt64),
    latest_snapshot         AggregateFunction(argMax, Tuple(
                                String,             -- 1: user_id (最后一条非空或当前会话用户)
                                DateTime64(3, 'UTC'), -- 2: snapshot_at
                                UInt64,             -- 3: client_max_seq (H)
                                UInt32,             -- 4: pending_critical
                                UInt32,             -- 5: pending_urgent
                                UInt32,             -- 6: pending_normal
                                UInt64,             -- 7: pending_bytes
                                UInt32,             -- 8: dropped_quota
                                UInt32,             -- 9: dropped_oversize
                                UInt32,             -- 10: dropped_corrupted
                                UInt32              -- 11: dropped_saturated
                            ), UInt64)
)
ENGINE = AggregatingMergeTree()
ORDER BY (app_id, install_id, boot_id)
TTL toDate(last_upload_at) + INTERVAL 90 DAY DELETE;

-- MV-2：从单一事实表幂等派生用户上传状态（单批聚合，零双写不一致）
CREATE MATERIALIZED VIEW mv_ingest_to_status TO zt_user_upload_status AS
SELECT
    app_id,
    install_id,
    boot_id,
    groupBitmapArrayState(ev_seq)   AS received_seq_bitmap,
    uniqExactState(batch_digest)    AS unique_batches,
    arrayMax(ev_seq)                AS server_max_seq,
    received_at                     AS first_upload_at,
    received_at                     AS last_upload_at,
    snapshot_rev                    AS latest_snapshot_rev,
    argMaxState(
        tuple(
            if(empty(ev_user_id), '', arrayElement(ev_user_id, -1)),
            snapshot_at,
            client_max_seq,
            pending_critical,
            pending_urgent,
            pending_normal,
            pending_bytes,
            dropped_quota,
            dropped_oversize,
            dropped_corrupted,
            dropped_saturated
        ),
        snapshot_rev
    )                               AS latest_snapshot
FROM zt_ingest_batches
GROUP BY
    app_id, install_id, boot_id, received_at, snapshot_rev, snapshot_at,
    client_max_seq, pending_critical, pending_urgent, pending_normal,
    pending_bytes, dropped_quota, dropped_oversize, dropped_corrupted,
    dropped_saturated, ev_seq, ev_user_id, batch_digest;

-- 3. 实时诊断视图（内外层分离，规避 ClickHouse 同名列别名解析歧义）
CREATE VIEW v_user_upload_health AS
SELECT
    app_id,
    user_id,
    install_id,
    boot_id,
    first_upload_at,
    last_upload_at,
    snapshot_at,
    latest_snapshot_rev,
    unique_batches,
    client_max_seq,
    server_received_events,
    server_max_seq,
    pending_critical,
    pending_urgent,
    pending_normal,
    (pending_critical + pending_urgent + pending_normal) AS client_pending_total,
    client_pending_bytes,
    dropped_quota,
    dropped_oversize,
    dropped_corrupted,
    dropped_saturated,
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
        app_id,
        install_id,
        boot_id,
        min(first_upload_at)                        AS first_upload_at,
        max(last_upload_at)                         AS last_upload_at,
        max(latest_snapshot_rev)                    AS latest_snapshot_rev,
        uniqExactMerge(unique_batches)              AS unique_batches,
        groupBitmapMerge(received_seq_bitmap)       AS server_received_events,
        max(server_max_seq)                         AS server_max_seq,
        argMaxMerge(latest_snapshot)                AS snap,
        tupleElement(snap, 1)                       AS user_id,
        tupleElement(snap, 2)                       AS snapshot_at,
        tupleElement(snap, 3)                       AS client_max_seq,
        tupleElement(snap, 4)                       AS pending_critical,
        tupleElement(snap, 5)                       AS pending_urgent,
        tupleElement(snap, 6)                       AS pending_normal,
        tupleElement(snap, 7)                       AS client_pending_bytes,
        tupleElement(snap, 8)                       AS dropped_quota,
        tupleElement(snap, 9)                       AS dropped_oversize,
        tupleElement(snap, 10)                      AS dropped_corrupted,
        tupleElement(snap, 11)                      AS dropped_saturated
    FROM zt_user_upload_status
    GROUP BY app_id, install_id, boot_id
);
```

*(注：ClickHouse 侧上述 DDL 将在 M1 阶段使用固定 `clickhouse-server:24.8.6` 容器从空库实跑验收，校验 `groupBitmapArrayState` / `tupleElement` 与重复批次幂等。)*

---

## 4. 方案二：PostgreSQL（100% 可直接建表、强一致单事务自动去重）

> **修复 P0-8**：M0/M1 默认采用普通表（或按包含在主键内的 `install_id` 做 HASH 分区，避免无分区键的 RANGE 主键建表失败）；**`table_id` 使用 `BIGINT CHECK (table_id BETWEEN 0 AND 4294967295)`** 完整承载全部 `u32`（彻底修复 `"login" = 3380555570` 溢出 `INTEGER` 问题！）；全部无符号 64 位字段约定上界 `i64::MAX`。

```sql
-- 1. 事件明细表（统一去重主键：(app_id, install_id, boot_id, event_seq)）
CREATE TABLE zt_events (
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

CREATE INDEX idx_zt_events_time ON zt_events (app_id, table_name, event_time DESC);
CREATE INDEX idx_zt_events_user ON zt_events (app_id, user_id, event_time DESC) WHERE user_id <> '';

-- 2. 批级已提交去重表（保证 unique_batches 计数幂等，并支持未来扩展按时间分区的全局收据）
CREATE TABLE zt_committed_batches (
    app_id          TEXT        NOT NULL,
    install_id      UUID        NOT NULL,
    boot_id         UUID        NOT NULL,
    batch_digest    BYTEA       NOT NULL CHECK (octet_length(batch_digest) = 32),
    committed_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (app_id, install_id, boot_id, batch_digest)
);

-- 3. 用户上传健康专表（与 ClickHouse 完全一致的字段与口径）
CREATE TABLE zt_user_upload_status (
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

CREATE INDEX idx_zt_status_user ON zt_user_upload_status (app_id, user_id, last_upload_at DESC);

-- 4. PostgreSQL 同口径实时诊断视图（与 ClickHouse 完全相同的列名与状态机！）
CREATE VIEW v_user_upload_health AS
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
```

### PostgreSQL 微批单事务写入规范（防死锁 + 全重复批照常更新快照）
同一连接、同一事务内执行（遇 `40P01` 死锁或 `40001` 序列化失败自动有界重试整事务最多 3 次）：
1. 创建 `TEMP TABLE pg_temp.zt_staging_events (...) ON COMMIT DROP`，按 `(app_id, install_id, boot_id, event_seq)` **全局升序排序**后通过 `COPY ... FROM STDIN BINARY`（显式列名 + PG 网络字节序）批量写入；
2. 原子写入 `zt_events`（`ON CONFLICT (app_id, install_id, boot_id, event_seq) DO NOTHING RETURNING app_id, install_id, boot_id, event_seq`）得到每个 boot 的精确净新增行数 `newly_inserted`；
3. 原子写入 `zt_committed_batches`（`ON CONFLICT DO NOTHING RETURNING ...`）得到精确净新增唯一批数 `newly_batches`；
4. **以本微批涉及的全部 boot 清单为左表**（按 `(app_id, install_id, boot_id)` **升序排序**防死锁！），`LEFT JOIN` `newly_inserted` 与 `newly_batches` 后对 `zt_user_upload_status` 执行单次 UPSERT（即使全重复批 `newly_inserted = 0`，只要 `EXCLUDED.latest_snapshot_rev > existing.latest_snapshot_rev` 仍完整替换整张快照、允许 `user_id` 切换或解绑，且 `last_upload_at = GREATEST(existing.last_upload_at, now())`）。

---

## 5. 运行时监控 vs 终态精确对账边界

| 诊断级别 | 语义与适用条件 | 关键指标与告警动作 |
| :--- | :--- | :--- |
| **运行时监控（实时）** | 任意时刻通过 `v_user_upload_health` 查看 `client_pending_total`、`client_explicit_dropped`、`unexplained_delta`、`snapshot_at`、`gap_first_seen_at` | `INVESTIGATE_GAP`（且 `gap_first_seen_at < now() - 5min`）触发调查告警；注意若恰好发生 ACK 丢失与真实缺口重叠，运行时差额可能暂时被遮蔽 |
| **终态精确对账（零误差）** | 当 `client_pending_total == 0`（队列排空或 boot 正常关闭终态快照），此时 $P = \emptyset$，$R$ 与 $D$ 互斥 | `CONFIRMED_GAP_LOSS`：数学上 100% 实锤存在未解释序列空洞 `[1..H] \ (R ∪ D)`，直接触发 P0 丢失告警 |

### 常用查询示例（ClickHouse / PostgreSQL 双库通用）
```sql
-- 1. 查询指定用户当前是否存在丢失，以及本地还剩多少条没传上来
SELECT
    user_id, install_id, boot_id, health_status,
    client_max_seq, server_received_events,
    client_pending_total, pending_critical, pending_urgent, pending_normal,
    client_pending_bytes, client_explicit_dropped, unexplained_delta,
    snapshot_at, last_upload_at
FROM v_user_upload_health
WHERE app_id = 'luluchat-android' AND user_id = 'u_10086'
ORDER BY last_upload_at DESC
LIMIT 20;

-- 2. 近 1 小时巡检：找出实锤丢数或持续存在未知差额的活跃会话（含显式 1 小时下界）
SELECT
    user_id, install_id, boot_id, health_status,
    client_max_seq, server_received_events,
    client_pending_total, unexplained_delta, snapshot_at, last_upload_at
FROM v_user_upload_health
WHERE app_id = 'luluchat-android'
  AND last_upload_at >= now() - INTERVAL '1 hour'
  AND unexplained_delta > 0
ORDER BY unexplained_delta DESC
LIMIT 100;
```
*(ClickHouse 将 `INTERVAL '1 hour'` 写为 `INTERVAL 1 HOUR` 即可。)*
