# ZeroTrack 服务端（Backend）埋点与日志集中上报架构设计方案

> 版本：v1.0（面向多节点 Rust 后端服务群 + ClickHouse 统一汇总）  
> 适用规模：10～50 台 Rust 业务服务器、总吞吐 20,000～100,000 events/s（单机 2,000～5,000 events/s）  
> 关联文档：[总架构设计](./ARCHITECTURE.md) | [服务端接入与对账架构](./SERVER_INGEST_ARCHITECTURE.md) | [ClickHouse 迁移脚本](../migrations/clickhouse/004_backend_telemetry.sql)

---

## 1. 背景与核心设计目标

ZeroTrack 现有架构已完整解决 **移动端 / 桌面端（Android、iOS、macOS、Linux）** 在弱网、断网、`SIGKILL` 强杀场景下的高可靠埋点采集，并汇总落入 ClickHouse（单机或双副本 HA 集群，核心表 `zerotrack.zt_events`）。

在多台 Rust 业务服务器部署后，服务端同样会产生两类高频数据：
1. **服务端业务埋点（Backend Events）**：订单状态流转、风控命中、计费扣减、RPC/网关核心指标、需要与客户端 App 埋点做全链路漏斗或对账的结构化事件；
2. **服务端运行日志（Service Logs）**：接口访问日志（Access Log）、错误堆栈（Warn/Error）、业务诊断日志。

若仅输出到各台机器本地磁盘，排查问题需逐台 SSH `grep`，无法按 `user_id` / `trace_id` 聚合统计，也无法与客户端 `zt_events` 联动分析。本方案旨在**复用现有 ClickHouse 底座**，建立一套**低延迟、零阻塞、低运维、可平滑演进**的服务端集中上报架构。

### 1.1 五项核心架构不变量
1. **业务运行时零阻塞（Zero-Jank for Tokio）**：Rust 业务进程**严禁同步直连远程 ClickHouse 或阻塞等待网络 I/O**；所有埋点与日志必须写入本机内存/磁盘缓冲后立即返回。
2. **故障域完全隔离 + 断点续传**：即使 ClickHouse 集群重启、升级或网络闪断数十分钟，业务服务照常运行；采集端依赖本地持久化缓冲与文件位点（inode + offset）在恢复后自动补发。
3. **ClickHouse 写入友好（严控 Part 数量）**：全集群通过客户端攒批将写入频率控制在 **≤ 10～15 `INSERT`/秒**，避免触发 `Too many parts` 与后台 Merge 风暴。
4. **分流双通道（按可靠性和网络边界选型）**：
   - **主通道（Path A）**：同 VPC/内网高频服务端埋点与日志，走 `Local JSONL + 本机 Vector Agent → ClickHouse`（零 Kafka、极简高效）；
   - **强对账 / 跨公网通道（Path B）**：跨公网机房节点或要求与移动端共享端云 `event_seq` 严密对账的核心业务事件，直接复用 `zerotrack-core` Rust SDK → `zt-ingest` → `zerotrack.zt_events`。
5. **端云统一查询视角**：服务端数据与客户端数据同落 `zerotrack` 数据库，通过 `user_id`、`trace_id` 与联合视图 `v_unified_events` 实现「一次 SQL 贯穿客户端点击到后端全链路」。

---

## 2. 总体架构与双通道设计

```mermaid
flowchart LR
    subgraph Nodes["十几台 Rust 业务服务器 (每台 2k~5k eps)"]
        direction TB
        subgraph PathA["Path A: 内网主力通道 (高频埋点 + 运行日志)"]
            AppA["Rust Service (Tokio)\ntracing-appender (non-blocking)"]
            F1["/var/log/svc/track.log.* (JSONL)"]
            F2["/var/log/svc/app.log.* (JSONL)"]
            Vec["本机 Vector Agent (Rust 单二进制)\nVRL 归一化 + Disk Buffer (2GiB)\nGZIP/ZSTD 攒批 (2s / 5MiB / 20k行)"]
            AppA --> F1 --> Vec
            AppA --> F2 --> Vec
        end

        subgraph PathB["Path B: 跨公网 / 强对账通道 (可选)"]
            AppB["Rust Service\nzerotrack-core SDK (mmap + .zts + AEAD)"]
        end
    end

    subgraph Ingest["现有 ZeroTrack 网关 (可选复用)"]
        GW["zt-ingest (Singleflight + 微批 + 解密)"]
    end

    subgraph CH["统一 ClickHouse 集群 (单机 / 双副本 Replicated)"]
        direction TB
        SrvEv["zerotrack.srv_events\n(服务端埋点明细 · 30d TTL)"]
        SrvLog["zerotrack.srv_logs\n(服务端运行日志 · 14d TTL)"]
        DLQ["zerotrack.srv_events_dlq\n(脏数据死信表 · 7d TTL)"]
        ClientEv["zerotrack.zt_events\n(现有客户端/强对账埋点 · 30d TTL)"]
        Unified["VIEW: zerotrack.v_unified_events\n(端云统一时间线联查)"]
        Health["VIEW: zerotrack.v_srv_ingest_health\n(各主机实时上报健康监控)"]

        SrvEv --> Unified
        ClientEv --> Unified
        SrvEv --> Health
    end

    subgraph Query["统一检索与告警"]
        UI["Grafana (ClickHouse Plugin) / HyperDX / SQL"]
    end

    Vec -->|"HTTP/HTTPS Batch INSERT\n(指向 LB 或 CH 节点列表)"| SrvEv
    Vec -->|"Batch INSERT"| SrvLog
    Vec -.->|"格式异常行"| DLQ
    AppB -->|"POST /v1/ingest\n(ChaCha20-Poly1305 + Failover)"| GW
    GW -->|"zt_ingest_batches -> MV"| ClientEv
    Unified --> UI
    SrvLog --> UI
    Health --> UI
```

### 2.1 Path A vs Path B 选型对比

| 维度 | Path A：`JSONL + Vector → ClickHouse`（主力） | Path B：`zerotrack-core → zt-ingest → ClickHouse` |
| :--- | :--- | :--- |
| **适用场景** | 内网十几台 Rust 服务的全部业务埋点 & 运行日志 | 跨公网边缘节点、需与 App 共表做 `v_user_upload_health` 严格对账的关键事件 |
| **业务侵入度** | 极低（标准 `tracing::info!(target: "zt_track", ...)`） | 中（接入 `ZeroTrackCore` 并在进程内运行 Pull 上传任务） |
| **吞吐与 CPU 开销** | 极低（业务仅写顺序文件，压缩/网络由独立 Vector 进程承担） | 低（单进程内完成 mmap、LZ4、AEAD 与并发 HTTP 上报） |
| **传输安全** | 内网直连或前端套 Nginx TLS + 最小权限写入账号 | 内置端到端 `HKDF + ChaCha20-Poly1305 + HMAC` 与多域名 Failover |
| **语义与去重** | At-Least-Once；配合 `event_id` (UUIDv7) + `ReplacingMergeTree` 可去重 | 进程崩溃零丢失 + `(app_id, install_id, boot_id, event_seq)` 严格对账 |

### 2.2 为什么当前规模不引入 Kafka？（及未来演进拐点）

| 规模阶段 | 节点数 & 总写入量 | 推荐架构 | 说明 |
| :--- | :--- | :--- | :--- |
| **当前阶段（M0～M1）** | **10～30 台，2～10 万 eps** | `Vector Agent → ClickHouse` | 每台 2s 一批，全集群仅 5～15 `INSERT`/s，ClickHouse 毫无压力，零中间件运维 |
| **扩展阶段（M2）** | 30～100 台，10～30 万 eps | 加 2 台 **Vector Aggregator**（或开启 CH `async_insert = 1`） | 聚合降低 `INSERT` 频次，业务机器配置零改动，只需把 Agent 的 sink 指向 Aggregator |
| **大型集群（M3）** | 100+ 台，30 万+ eps 或多下游消费 | `Vector Agent → Kafka/Redpanda → ClickHouse + Flink/S3` | 应对极端流量洪峰，并支持同一份数据同时供风控、数仓、冷归档消费 |

---

## 3. 容量与性能定量测算（按 15 台机器、3 万～5 万 eps）

假设单条埋点平均 JSON 原始大小为 **350 B**，ClickHouse `ZSTD(1..3)` + `LowCardinality` 综合压缩比保守取 **5:1**（实测通常 6:1～10:1）：

| 指标 | 30,000 events/s | 50,000 events/s | 备注 |
| :--- | :---: | :---: | :--- |
| **单机写入速率**（15 台均摊） | 2,000 eps (~0.7 MiB/s) | 3,333 eps (~1.1 MiB/s) | 顺序追加文件对 NVMe/SSD 几乎零压力 |
| **单机网络带宽（GZIP 后）** | ~0.18 MiB/s | ~0.30 MiB/s | 每 2s 发送 1 批（4,000～6,600 行） |
| **全集群 ClickHouse `INSERT` QPS** | ~7.5 req/s | ~7.5 req/s | 远低于 CH 安全线（~50～100 parts/s） |
| **每日总行数** | 25.9 亿行/天 | 43.2 亿行/天 | 按天分区 `toYYYYMMDD(ts)` |
| **单日原始数据量** | ~845 GiB/天 | ~1.41 TiB/天 | 未压缩明文体积 |
| **ClickHouse 单日落盘体积（压缩后）** | **~140～170 GiB/天** | **~230～280 GiB/天** | 单副本估算；双副本 × 2 |
| **30 天保留总存储（单副本）** | **~4.2～5.1 TiB** | **~6.9～8.4 TiB** | 强烈建议按业务价值分级 TTL（见 §6.3） |

> **容量提示**：如果 3 万～5 万 eps 中包含大量高频诊断日志，建议将**核心业务埋点（`srv_events`）保留 30 天**，而将**全量运行/访问日志（`srv_logs`）保留 7～14 天**，可将磁盘成本直接压低 60% 以上。

---

## 4. Rust 服务端接入规范（Path A）

### 4.1 统一事件字段契约

所有 Rust 服务写出的埋点 JSONL（`track.log`）遵循以下稳定顶层契约，业务自定义字段统一放入 `payload`（JSON 字符串），防止业务随意新增顶层列造成 Schema 膨胀：

| 字段 | 类型 | 必填 | 说明 |
| :--- | :--- | :---: | :--- |
| `ts` | RFC3339 / 毫秒时间戳 | 是 | 事件产生 UTC 时间 |
| `event_id` | UUIDv7 字符串 | 建议 | 服务端幂等去重键（带时间有序性，利于索引压缩） |
| `service` | String | 是 | 微服务名（如 `order-svc`、`chat-gateway`） |
| `env` | String | 是 | 环境标识（`prod` / `staging`） |
| `event` | String | 是 | 埋点事件名 / 逻辑表名（如 `order_paid`、`msg_sent`） |
| `user_id` | String | 建议 | 与客户端 `zt_events.user_id` 严格一致的业务用户 ID |
| `trace_id` | String | 建议 | 端云全链路追踪 ID（客户端请求 Header 透传） |
| `payload` | JSON String | 是 | 业务扩展属性（建议 ≤ 16 KiB） |

### 4.2 Rust `tracing` + `tracing-appender` 生产级分流实现

```rust
use tracing_appender::rolling::{RollingFileAppender, Rotation};
use tracing_subscriber::{fmt, layer::SubscriberExt, util::SubscriberInitExt, EnvFilter, Layer};

pub struct TelemetryGuards {
    _app: tracing_appender::non_blocking::WorkerGuard,
    _track: tracing_appender::non_blocking::WorkerGuard,
}

pub fn init_backend_telemetry(log_dir: &str) -> Result<TelemetryGuards, Box<dyn std::error::Error>> {
    // 1. 普通服务日志：按小时轮转，最多保留 24 个文件（防止磁盘被撑爆）
    let app_appender = RollingFileAppender::builder()
        .rotation(Rotation::HOURLY)
        .filename_prefix("app.log")
        .max_log_files(24)
        .build(log_dir)?;
    let (app_writer, app_guard) = tracing_appender::non_blocking::NonBlockingBuilder::default()
        .buffered_lines_limit(65_536)
        .lossy(true) // 极端磁盘阻塞时宁丢普通日志，绝不阻塞 Tokio Worker
        .finish(app_appender);

    // 2. 业务埋点日志：独立文件，大缓冲 + 不主动丢弃
    let track_appender = RollingFileAppender::builder()
        .rotation(Rotation::HOURLY)
        .filename_prefix("track.log")
        .max_log_files(24)
        .build(log_dir)?;
    let (track_writer, track_guard) = tracing_appender::non_blocking::NonBlockingBuilder::default()
        .buffered_lines_limit(131_072)
        .lossy(false)
        .finish(track_appender);

    let app_layer = fmt::layer()
        .json()
        .flatten_event(true)
        .with_writer(app_writer)
        .with_filter(EnvFilter::new("info,zt_track=off"));

    let track_layer = fmt::layer()
        .json()
        .flatten_event(true)
        .with_current_span(false)
        .with_target(false)
        .with_writer(track_writer)
        .with_filter(EnvFilter::new("zt_track=info"));

    tracing_subscriber::registry()
        .with(app_layer)
        .with(track_layer)
        .init();

    Ok(TelemetryGuards {
        _app: app_guard,
        _track: track_guard,
    })
}

/// 统一埋点入口：所有字段由编译期宏零分配格式化写入后台通道
#[inline]
pub fn track_srv_event(
    event: &str,
    event_id: &str,
    user_id: &str,
    trace_id: &str,
    payload_json: &str,
) {
    tracing::info!(
        target: "zt_track",
        event_id = event_id,
        event = event,
        user_id = user_id,
        trace_id = trace_id,
        payload = payload_json,
    );
}
```

### 4.3 优雅关机（Graceful Shutdown）契约
- 务必将 `TelemetryGuards` 保存在 `main()` 顶层作用域，收到 `SIGTERM` 后先停止接新流量、等在途请求结束，再正常返回触发 `WorkerGuard::drop()`，确保内存队列中最后一批埋点完整落盘。
- 若进程遭遇 `SIGKILL` / Panic：已刷入 OS Page Cache 的完整 JSONL 行不会丢失，本机 Vector 进程独立于业务进程，仍会继续将其采集上传。

---

## 5. 采集层设计：每台服务器部署 Vector Agent

每台业务服务器通过 `systemd` 运行 1 个轻量级 **Vector**（Rust 单二进制，常驻内存约 40～80 MiB），负责文件监听、VRL 字段清洗、死信隔离、本地磁盘持久化队列与压缩批量写入 ClickHouse。

### 5.1 生产级 `/etc/vector/vector.toml`

```toml
data_dir = "/var/lib/vector"

[api]
enabled = true
address = "127.0.0.1:8686"

# ============ 1. Sources（文件尾随 + inode 防轮转重采）============
[sources.rust_track]
type = "file"
include = ["/var/log/mysvc/track.log.*"]
read_from = "beginning"
ignore_older_secs = 86400
fingerprint.strategy = "device_and_inode"
max_line_bytes = 131072

[sources.rust_app_logs]
type = "file"
include = ["/var/log/mysvc/app.log.*"]
read_from = "beginning"
ignore_older_secs = 86400
fingerprint.strategy = "device_and_inode"
max_line_bytes = 131072

# 暴露 Vector 自身健康指标供 Prometheus 采集
[sources.vector_metrics]
type = "internal_metrics"
scrape_interval_secs = 15

# ============ 2. Transforms（VRL 规范化 + 脏数据隔离）============
[transforms.parse_track]
type = "remap"
inputs = ["rust_track"]
drop_on_error = false
reroute_dropped = false
source = '''
raw = string!(.message)
parsed, err = parse_json(raw)
if err != null {
  ._dlq = true
  .ts = now()
  .host = get_hostname!()
  .service = get_env_var("ZT_SERVICE_NAME") ?? "unknown"
  .error_reason = string(err)
  .raw_line = slice!(raw, 0, 4096)
} else {
  ._dlq = false
  . = {
    "ts":       parsed.timestamp ?? now(),
    "event_id": string(parsed.event_id) ?? uuid_v7(),
    "host":     get_hostname!(),
    "service":  get_env_var("ZT_SERVICE_NAME") ?? "unknown",
    "env":      get_env_var("ZT_ENV") ?? "prod",
    "event":    string(parsed.event) ?? "unknown",
    "user_id":  string(parsed.user_id) ?? "",
    "trace_id": string(parsed.trace_id) ?? "",
    "payload":  string(parsed.payload) ?? encode_json(parsed),
  }
}
'''

[transforms.route_track]
type = "route"
inputs = ["parse_track"]
[transforms.route_track.route]
valid = '._dlq == false'
dlq   = '._dlq == true'

[transforms.clean_valid_track]
type = "remap"
inputs = ["route_track.valid"]
source = 'del(._dlq)'

[transforms.clean_dlq]
type = "remap"
inputs = ["route_track.dlq"]
source = '''
. = {
  "ts":           .ts,
  "host":         .host,
  "service":      .service,
  "error_reason": .error_reason,
  "raw_line":     .raw_line,
}
'''

[transforms.parse_app_logs]
type = "remap"
inputs = ["rust_app_logs"]
source = '''
parsed, err = parse_json(.message)
if err != null {
  . = {
    "ts":       now(),
    "host":     get_hostname!(),
    "service":  get_env_var("ZT_SERVICE_NAME") ?? "unknown",
    "env":      get_env_var("ZT_ENV") ?? "prod",
    "level":    "RAW",
    "target":   "",
    "trace_id": "",
    "user_id":  "",
    "message":  string!(.message),
    "fields":   "{}",
  }
} else {
  msg = string(parsed.message) ?? ""
  lvl = upcase(string(parsed.level) ?? "INFO")
  tgt = string(parsed.target) ?? ""
  tid = string(parsed.trace_id) ?? ""
  uid = string(parsed.user_id) ?? ""
  . = {
    "ts":       parsed.timestamp ?? now(),
    "host":     get_hostname!(),
    "service":  get_env_var("ZT_SERVICE_NAME") ?? "unknown",
    "env":      get_env_var("ZT_ENV") ?? "prod",
    "level":    lvl,
    "target":   tgt,
    "trace_id": tid,
    "user_id":  uid,
    "message":  msg,
    "fields":   encode_json(parsed),
  }
}
'''

# ============ 3. Sinks（批量压缩 + 磁盘防丢缓冲直写 ClickHouse）============
[sinks.ch_srv_events]
type = "clickhouse"
inputs = ["clean_valid_track"]
# 推荐指向前置 HAProxy/Nginx (带健康检查自动切双副本 CH)，跨公网务必使用 https://
endpoint = "${ZT_CH_ENDPOINT}"
database = "zerotrack"
table = "srv_events"
format = "json_each_row"
compression = "gzip"
skip_unknown_fields = true
date_time_best_effort = true

auth.strategy = "basic"
auth.user = "${ZT_CH_USER}"
auth.password = "${ZT_CH_PASS}"

# 攒批：15 台机 * 每 2s 一批 ≈ 7.5 INSERT/s，ClickHouse 极度舒适
batch.max_bytes = 5242880            # 5 MiB
batch.max_events = 20000             # 2 万行
batch.timeout_secs = 2               # 最多延迟 2 秒可见

# 持久化磁盘缓冲：CH 维护/断网时写入本机盘，恢复后自动按序补传
buffer.type = "disk"
buffer.max_size = 2147483648         # 2 GiB
buffer.when_full = "block"           # 满时暂停尾随文件（数据安全保留在轮转日志中）

request.concurrency = 2
request.timeout_secs = 30
request.retry_initial_backoff_secs = 1
request.retry_max_duration_secs = 60

[sinks.ch_srv_logs]
type = "clickhouse"
inputs = ["parse_app_logs"]
endpoint = "${ZT_CH_ENDPOINT}"
database = "zerotrack"
table = "srv_logs"
format = "json_each_row"
compression = "gzip"
skip_unknown_fields = true
date_time_best_effort = true

auth.strategy = "basic"
auth.user = "${ZT_CH_USER}"
auth.password = "${ZT_CH_PASS}"

batch.max_bytes = 8388608
batch.max_events = 30000
batch.timeout_secs = 3

buffer.type = "disk"
buffer.max_size = 1073741824         # 1 GiB
buffer.when_full = "drop_newest"     # 普通日志极端断网时允许丢弃，绝不影响埋点磁盘空间

[sinks.ch_srv_dlq]
type = "clickhouse"
inputs = ["clean_dlq"]
endpoint = "${ZT_CH_ENDPOINT}"
database = "zerotrack"
table = "srv_events_dlq"
format = "json_each_row"
compression = "gzip"
skip_unknown_fields = true
date_time_best_effort = true

auth.strategy = "basic"
auth.user = "${ZT_CH_USER}"
auth.password = "${ZT_CH_PASS}"

batch.timeout_secs = 5

[sinks.prom_exporter]
type = "prometheus_exporter"
inputs = ["vector_metrics"]
address = "127.0.0.1:9598"
```

### 5.2 ClickHouse 双副本高可用写入接入（零单点）
- **推荐方式**：在每台机本机或内网放一层极轻量的 **HAProxy / Nginx HTTP Upstream**（对双副本 ClickHouse `/ping` 做 2s 健康检查，主节点宕机 4 秒内自动切流至备副本，待恢复后 ClickHouse Keeper 自动追平复制）。
- **免 LB 备选**：若服务端节点分散在跨公网机房且无内网 LB，直接启用 **Path B（`zerotrack-core` Rust SDK）** 指向主/备两台 `zt-ingest` 网关，天然享受客户端多域名自动 Failover 与加密传输。

---

## 6. ClickHouse 统一存储 Schema 与端云联查设计

完整可执行 DDL 沉淀在 [migrations/clickhouse/004_backend_telemetry.sql](../migrations/clickhouse/004_backend_telemetry.sql)（默认采用与 [002_replicated.sql](../migrations/clickhouse/002_replicated.sql) 一致的双副本 `Replicated*` 引擎与 `{shard}/{replica}` 宏；单机环境仅需将引擎替换为 `ReplacingMergeTree` / `MergeTree`）。

### 6.1 核心表设计要点
1. **`zerotrack.srv_events`（服务端业务埋点表）**：
   - 引擎：`ReplicatedReplacingMergeTree('/clickhouse/tables/{shard}/zerotrack/srv_events', '{replica}', server_recv_ts)`
   - 分区：`PARTITION BY toYYYYMMDD(event_date)`（与 `zt_events` 保持一致的按日分区 + `ttl_only_drop_parts = 1`，TTL 淘汰零 Merge IO 开销）
   - 排序键：`ORDER BY (service, event, toStartOfHour(ts), user_id, event_id)`
   - 跳数索引：`bloom_filter(0.01)` 覆盖 `user_id`、`trace_id`、`event_id`，单用户或单次请求点查毫秒级命中
   - TTL：`event_date + INTERVAL 30 DAY DELETE`
2. **`zerotrack.srv_logs`（服务端运行日志表）**：
   - 引擎：`ReplicatedMergeTree`
   - 排序键：`ORDER BY (service, level, host, toStartOfHour(ts), ts)`
   - 跳数索引：`bloom_filter(0.01)` 覆盖 `trace_id`、`user_id`；`tokenbf_v1(32768, 3, 0)` 覆盖 `message` 支持报错关键词快速过滤
   - TTL：`log_date + INTERVAL 14 DAY DELETE`
3. **`zerotrack.srv_events_dlq`（格式异常死信表）**：
   - 隔离 JSON 格式损坏或非法字段的行，防止单行脏数据阻塞整批入库，保留 7 天供开发回查修复。

### 6.2 端云统一查询视图（`v_unified_events`）
将客户端 `zerotrack.zt_events` 与服务端 `zerotrack.srv_events` 通过统一视图映射，实现**单条 SQL 拉出某用户的完整端云交互时间线**：

```sql
-- 查询某用户最近 1 小时在「App 客户端 + 所有后端 Rust 服务」上的完整事件时间线
SELECT
    event_time,
    source,          -- 'client' 或 'server'
    app_or_service,  -- 客户端为 app_id，服务端为 service 名
    event_name,      -- 客户端为 table_name，服务端为 event
    host_or_install, -- 客户端为 install_id，服务端为 hostname
    trace_id,
    payload
FROM zerotrack.v_unified_events
WHERE event_date = today()
  AND user_id = 'user_12345'
  AND event_time >= now() - INTERVAL 1 HOUR
ORDER BY event_time ASC
LIMIT 200;
```

### 6.3 服务端各节点上报健康监控视图（`v_srv_ingest_health`）
实时按 `(service, host)` 统计近 5 分钟写入行数、平均/最大端到端延迟（`server_recv_ts - ts`）及最后活跃时间，一眼定位哪台服务器 Vector 异常、磁盘满或网络中断。

---

## 7. 安全、故障预案与监控告警

### 7.1 安全隔离
- **最小权限 ClickHouse 账号**：为后端采集创建独立用户 `zt_srv_writer`，**仅授予** `INSERT ON zerotrack.srv_events, zerotrack.srv_logs, zerotrack.srv_events_dlq`，禁止 `SELECT / DROP / ALTER` 权限，避免单台业务机沦陷导致拖库或删表。
- **跨公网加密**：若服务器与 ClickHouse 跨越公网，强制启用 HTTPS TLS（Nginx 反向代理 + IP 白名单），或改走 Path B（ZeroTrack `zt-ingest` 自带 AEAD 加密）。
- **敏感信息脱敏**：在 Vector VRL 阶段对 `Authorization`、手机号、Token 等字段做正则掩码或剔除。

### 7.2 典型故障处置矩阵

| 故障场景 | 预期系统行为 | 恢复与数据完整性 |
| :--- | :--- | :--- |
| **ClickHouse 单副本宕机** | HAProxy/Nginx 4s 内摘除故障节点，流量全切健康副本 | **零丢失**，恢复后 ClickHouse Keeper 自动追平全量数据 |
| **ClickHouse 集群全不可用** | Vector 写入重试失败后自动落入本机 2 GiB Disk Buffer；满则暂停尾随轮转文件 | 只要停机时间 < 本地磁盘可存时长（单机约 15～40 分钟缓冲 + 24h 轮转日志），恢复后 **零丢失自动补传** |
| **某台 Rust 服务被 `SIGKILL` 强杀** | OS Page Cache 中已写入的完整行仍保留在磁盘文件 | 本机 Vector 独立存活，继续采集并上传至 ClickHouse |
| **某台机产生非法 JSON 脏行** | VRL 捕获解析错误并分流至 `srv_events_dlq` | **绝不阻塞正常批次**，告警通知对应服务负责人 |
| **ClickHouse `Too many parts`** | 检查单机 `batch.timeout_secs` 是否过小或机器数突破 50 台 | 调大 `batch.timeout_secs` 至 3～5s，或上线 2 台 Vector Aggregator |

### 7.3 必配告警指标（Prometheus / Grafana）
1. **节点失联告警**：`v_srv_ingest_health` 中任意已知 `(service, host)` 超过 **2 分钟** 无新数据写入；
2. **采集积压告警**：Vector `vector_buffer_byte_size` 持续超过配额的 **50%**（1 GiB）达 3 分钟；
3. **死信突增告警**：`srv_events_dlq` 5 分钟内新增行数 > 100；
4. **ClickHouse 写入健康**：`system.parts` 单分区活跃 part 数 > 150 或 `system.replication_queue` 副本复制队列积压 > 100。

---

## 8. 分阶段落地路线图

| 阶段 | 周期 | 交付内容与验收标准 |
| :--- | :---: | :--- |
| **M0：单机灰度闭环** | 1 天 | 1. 在 ClickHouse 执行 `004_backend_telemetry.sql`；<br>2. 选 1 台 Rust 业务机接入 `tracing-appender` + Vector；<br>3. 验证 5,000 eps 下业务 P99 无劣化、ClickHouse 端到端可见延迟 ≤ 3s、`v_unified_events` 联查成功 |
| **M1：全集群铺开 + 看板** | 2～3 天 | 1. Ansible/脚本将 Vector 配置与 `zt_srv_writer` 铺开至全部十几台服务器；<br>2. 接入 Grafana / HyperDX 统一检索面板；<br>3. 配置节点断流、Buffer 积压与 DLQ 告警；<br>4. 演练 1 次模拟 ClickHouse 重启（停 3 分钟后验证 0 丢数自动追平） |
| **M2：端云全链路贯通** | 按需 | 1. 客户端 HTTP 请求头注入 `X-Trace-Id`，后端透传至 `srv_events.trace_id`；<br>2. 跨公网节点或核心计费事件按需启用 Path B（`zerotrack-core` → `zt-ingest`） |
