# ZeroTrack 服务端（Backend / RTC）埋点与质量监控架构设计方案

> 版本：v1.1（面向多节点 Rust 后端 & RTC 服务群 + ClickHouse 统一汇总，覆盖「发现问题 → 定界定位 → 服务质量度量」全闭环）  
> 适用规模：10～50 台 Rust 服务器（含 RTC 媒体节点 SFU/Relay、信令/房间调度节点、业务微服务），日均 5k～20k eps，晚高峰 20k～60k eps  
> 关联文档：[总架构设计](./ARCHITECTURE.md) | [服务端接入与对账架构](./SERVER_INGEST_ARCHITECTURE.md) | [ClickHouse 迁移脚本](../migrations/clickhouse/004_backend_telemetry.sql)

---

## 1. 背景与核心目标：一切服务于「发现问题、定位问题、反映服务质量」

ZeroTrack 现有架构已完整解决 **移动端 / 桌面端（Android、iOS、macOS、Linux）** 在弱网、断网、`SIGKILL` 强杀场景下的高可靠埋点采集，并汇总落入 ClickHouse（`zerotrack.zt_events`）。

在十几台 Rust 后端服务器（特别是 RTC 边缘媒体节点 SFU/Relay、信令/调度节点）上线后，服务端数据汇总必须围绕 **三个终极业务价值** 设计，而不是盲目堆砌原始日志：

1. **反映服务质量（SLI / SLO 大盘）**：秒级回答「全网 / 某机房 / 某节点 / 某运营商当前的进房成功率、首帧耗时、音视频卡顿率、丢包率、异常断线率是多少？比昨天是变好了还是劣化了？」
2. **第一时间发现问题（自动告警）**：某台节点网卡抖动、某地域丢包突增、某版本信令错误率飙升、某台机器采集断流时，在用户大面积投诉前 **1～2 分钟内精准告警**。
3. **快速定界与定位问题（单场通话 / 单用户秒级下钻）**：输入一个 `room_id`、`user_id` 或 `trace_id`，在 **1 条 SQL 内联动客户端（`zt_events`）+ 服务端生命周期（`srv_events`）+ 周期 QoS 宽表（`rtc_qos_snapshots`）+ 异常黑匣子现场**，直接定界到底是「**主播上行弱网**」、「**边缘/中继节点抖动**」还是「**观众下行弱网**」。

### 1.1 五项核心架构不变量
1. **业务运行时零阻塞（Zero-Jank for Tokio / RTC 媒体线程）**：业务进程严禁同步直连远程 ClickHouse 或阻塞等待网络 I/O；媒体热路径绝不逐包/逐帧打日志，全部内存聚合后异步落盘。
2. **故障域完全隔离 + 断点续传**：ClickHouse 重启或机房网络闪断期间，业务照常运行；采集端依赖本地磁盘缓冲（Disk Buffer）与文件 inode/offset 位点恢复后自动补传。
3. **ClickHouse 写入友好（严控 Part 数量）**：全集群通过客户端攒批将写入频率控制在 **≤ 10～15 `INSERT`/秒**，绝不触发 `Too many parts`。
4. **智能降量不降质（自适应频率 + 异常黑匣子）**：正常通话 5s 一条宽表快照（省 60%～75% 磁盘），一旦触发弱网/卡顿/重连自动提频至 1～2s 并 dump 内存黑匣子（Flight Recorder）。
5. **双通道可选（内网高吞吐 vs 跨公网强对账）**：内网主力走 `Local JSONL + Vector → ClickHouse`（Path A）；跨公网边缘节点或需与客户端共享 `event_seq` 严密对账的关键事件，直接复用 `zerotrack-core` Rust SDK → `zt-ingest` → `zt_events`（Path B）。

---

## 2. 总体架构与三流分治设计

按数据特征与查询模式，将服务端输出拆为 **三条独立数据流**（共享同一套 ClickHouse 集群，分级存储与 TTL）：

- **流 ① 周期服务质量宽表（`rtc_qos_snapshots` → 分钟级物化聚合 `rtc_qos_1m`）**：按「单用户 + 单周期」合并音视频上下行指标，支撑服务质量大盘与三段定界曲线；
- **流 ② 关键生命周期 & 异常黑匣子事件（`srv_events`）**：进退房、推拉流、ICE 建连、路由切换、异常断线、黑匣子 dump，支撑全链路时间线与端云联合视图 `v_unified_events`；
- **流 ③ 运行诊断日志（`srv_logs`）**：Warn/Error 堆栈与聚合后的异常摘要，短周期保留（14 天），支撑代码级排障。

```mermaid
flowchart LR
    subgraph Nodes["十几台 Rust 业务 / RTC 服务器"]
        direction TB
        subgraph PathA["Path A: 内网主力通道 (三流分治 · 零阻塞)"]
            AppA["Rust Service (Tokio / SFU)\n内存聚合 + 自适应黑匣子 + tracing-appender"]
            FQ["/var/log/svc/qos.log.* (2s~5s QoS 宽表)"]
            FT["/var/log/svc/track.log.* (生命周期 + 黑匣子)"]
            FL["/var/log/svc/app.log.* (运行/错误日志)"]
            Vec["本机 Vector Agent (Rust 单二进制)\nVRL 规范化 + Disk Buffer (2GiB)\nGZIP 攒批 (2s / 5MiB / 20k行)"]
            AppA --> FQ --> Vec
            AppA --> FT --> Vec
            AppA --> FL --> Vec
        end

        subgraph PathB["Path B: 跨公网边缘 / 强对账通道 (可选)"]
            AppB["Rust Service\nzerotrack-core SDK (mmap + .zts + AEAD)"]
        end
    end

    subgraph Ingest["现有 ZeroTrack 网关 (可选复用)"]
        GW["zt-ingest (Singleflight + 微批 + 解密)"]
    end

    subgraph CH["统一 ClickHouse 集群 (单机 / 双副本 Replicated)"]
        direction TB
        QosRaw["zerotrack.rtc_qos_snapshots\n(单用户周期宽表 · 30d TTL)"]
        Qos1m["zerotrack.rtc_qos_1m (MV 聚合)\n(分钟级 SLI 质量大盘 · 180d TTL)"]
        SrvEv["zerotrack.srv_events\n(生命周期/黑匣子 · 30d TTL)"]
        SrvLog["zerotrack.srv_logs\n(运行日志 · 14d TTL)"]
        DLQ["zerotrack.srv_events_dlq\n(脏数据死信 · 7d TTL)"]
        ClientEv["zerotrack.zt_events\n(现有客户端/强对账埋点 · 30d TTL)"]
        Unified["VIEW: zerotrack.v_unified_events\n(端云统一时间线联查)"]
        Health["VIEW: zerotrack.v_srv_ingest_health\n(各主机实时上报健康监控)"]

        QosRaw -->|"MV 自动实时预聚合"| Qos1m
        SrvEv --> Unified
        ClientEv --> Unified
        SrvEv --> Health
        QosRaw --> Health
    end

    subgraph Query["质量大盘 · 告警 · 排障"]
        Grafana["Grafana / HyperDX\n(SLI 大盘 + 异常告警 + 单场通话下钻)"]
    end

    Vec -->|"Batch INSERT"| QosRaw
    Vec -->|"Batch INSERT"| SrvEv
    Vec -->|"Batch INSERT"| SrvLog
    Vec -.->|"脏行隔离"| DLQ
    AppB -->|"POST /v1/ingest (AEAD + Failover)"| GW
    GW -->|"zt_ingest_batches -> MV"| ClientEv
    Qos1m --> Grafana
    Unified --> Grafana
    SrvLog --> Grafana
    Health --> Grafana
```

### 2.1 Path A vs Path B 选型对比

| 维度 | Path A：`JSONL + Vector → ClickHouse`（主力） | Path B：`zerotrack-core → zt-ingest → ClickHouse` |
| :--- | :--- | :--- |
| **适用场景** | 内网十几台 Rust 服务的全部 QoS 宽表、生命周期埋点与运行日志 | 跨公网边缘节点、需与客户端共表做 `v_user_upload_health` 严格对账的核心事件 |
| **业务侵入度** | 极低（内存结构化聚合 + `tracing::info!` 分 target 输出） | 中（嵌入 `ZeroTrackCore` 并在进程内运行 Pull 上传任务） |
| **吞吐与 CPU 开销** | 极低（业务仅写顺序文件，压缩/网络由独立 Vector 进程承担） | 低（单进程内完成 mmap、LZ4、AEAD 与并发 HTTP 上报） |
| **传输安全** | 内网直连或前端套 Nginx HTTPS + 最小权限写入账号 | 内置端到端 `HKDF + ChaCha20-Poly1305 + HMAC` 与多域名 Failover |
| **去重语义** | At-Least-Once；`srv_events` 通过 `event_id` (UUIDv7) + `ReplacingMergeTree` 去重 | 进程崩溃零丢失 + `(app_id, install_id, boot_id, event_seq)` 严格对账 |

### 2.2 为什么当前规模不引入 Kafka？（及平滑演进拐点）

| 规模阶段 | 节点数 & 总写入量 | 推荐架构 | 说明 |
| :--- | :--- | :--- | :--- |
| **当前阶段（M0～M1）** | **10～30 台，日均 0.5～2 万 / 峰值 2～6 万 eps** | `Vector Agent → ClickHouse` | 每台 2s 一批，全集群仅 5～15 `INSERT`/s，ClickHouse 毫无压力，零中间件运维 |
| **扩展阶段（M2）** | 30～100 台，峰值 10～30 万 eps | 加 2 台 **Vector Aggregator**（或开启 CH `async_insert = 1`） | 聚合降低 `INSERT` 频次，业务机器零代码改动 |
| **大型集群（M3）** | 100+ 台，30 万+ eps 或多下游消费 | `Vector Agent → Kafka/Redpanda → ClickHouse + Flink/S3` | 应对极端洪峰，并供风控、计费、冷归档多方消费 |

---

## 3. 对标声网 / 腾讯 TRTC：RTC 真实量级与存储测算

### 3.1 按 RTC 服务器角色拆解单机真实量级（行业经验值）

| 服务器角色 | 单机典型并发 | 主要埋点与日志构成 | 单机平时均值 | 单机晚高峰峰值 |
| :--- | :--- | :--- | :---: | :---: |
| **边缘媒体节点（SFU / Relay / TURN）** | 3,000～8,000 并发音视频流（纯语聊 1～3 万） | ① 单用户合并 QoS 宽表（正常 5s / 异常 2s）<br>② 建连/推拉流/路由切换（20～100 eps）<br>③ 弱网/NACK 聚合告警 | **400～1,200 eps/台** | **2,000～5,000 eps/台** |
| **信令 / 房间调度 / 接入网关** | 5 万～20 万长连接 | 进退房、上下麦、路由分配、鉴权失败（**心跳不落明细表**） | **300～1,000 eps/台** | **3,000～8,000 eps/台** |
| **录制 / 混流 / 旁路转码（MCU）** | 几十～几百路 | 任务启停、转码告警、切片状态 | **20～100 eps/台** | **100～300 eps/台** |

### 3.2 十几台服务器综合容量测算（按日均 1.5 万 eps / 晚高峰 4～5 万 eps）

假设单条 JSON 原始约 320～400 B，ClickHouse `ZSTD(1..3)` + `LowCardinality` + `Delta` 压缩比保守按 **5.5:1** 估算：

| 指标 | 日均估算（1.5 万 eps） | 晚高峰满载（5 万 eps 峰值） | 说明 |
| :--- | :---: | :---: | :--- |
| **全集群 ClickHouse `INSERT` QPS** | ~7.5 req/s | ~7.5～12 req/s | 远低于 CH 安全线（50～100 parts/s） |
| **每日总行数** | ~13 亿行/天 | 峰值按 4h 计约 18～20 亿行/天 | 按天分区 + `ttl_only_drop_parts = 1` |
| **ClickHouse 单日落盘体积（单副本）** | **~65～90 GiB/天** | **~100～130 GiB/天** | 双副本 × 2；启用 5s 自适应降量后可再降 40% |
| **30 天明细 + 180 天分钟聚合总存储** | **~1.8～2.5 TiB/副本** | **~2.5～3.5 TiB/副本** | `rtc_qos_1m` 保留 180 天仅占数 GB |

---

## 4. 四项核心降量与高质量观测机制（对标声网水晶球 / TRTC 仪表盘）

### 4.1 严禁逐包/逐帧打日志，统一按「单用户 + 单周期」合并宽表
- 一台 SFU 承载 5,000 路流时，每秒约 50 万个 RTP 包，绝不能包级落盘。
- 在媒体转发热路径仅做无锁原子/本地结构体计数（字节数、包数、丢包、Jitter、NACK、PLI、Freeze），由独立定时器汇总为 **1 条宽表记录 `rtc_qos_snapshots`**（包含上行音频、上行视频、下行音频、下行视频、链路 RTT/BWE 与质量标签位图），相比拆成 4 条流日志直接减少 **75% 行数**。

### 4.2 自适应采样 + 内存黑匣子（Adaptive Sampling & Flight Recorder）
- **正常态（健康链路）**：丢包率 `< 1%`、RTT `< 120ms`、无视频卡顿、无重连 → 每 **5 秒**输出 1 条 `rtc_qos_snapshots`；
- **异常态（质量劣化）**：一旦任意一项越过阈值（丢包 `≥ 3%`、RTT `≥ 200ms`、单周期视频卡顿 `≥ 200ms`、音频卡顿 `≥ 150ms`、NACK/PLI 突发、ICE 重连、路由切流）：
  1. 自动将该用户的 QoS 输出频率提升至 **1～2 秒**（持续至恢复健康后 10 秒）；
  2. 将该连接内存环形缓冲（如固定 64 槽、仅占数 KiB）中最近 **10 秒的细粒度状态机事件**（BWE 骤降轨迹、拥塞控制切换、转发队列丢弃、关键帧请求时间点）打包成 1 条 `event = "flight_recorder_dump"` 写入 `srv_events`。
- **收益**：整体日志与存储成本直降 **60%～70%**，但每一次用户投诉卡顿/黑屏/无声时，现场证据比全量 2s 日志更细腻。

### 4.3 异常错误内存聚合（彻底免疫故障日志风暴）
- 运营商机房抖动或客户端异常重连时，严禁在热路径里每错一次就 `tracing::error!()`（可能瞬间放大 50 倍压垮节点）。
- 统一通过轻型聚合器按 `(error_code, room_id/peer_region)` 做 `AtomicU64` 计数，每 **2～5 秒** 输出 1 条带 `count` 和首尾样本的聚合告警日志。

### 4.4 心跳与纯系统指标走 Prometheus，不污染明细表
- 心跳包、普通 200 健康检查、CPU/内存/网卡带宽曲线走 **Prometheus / OpenTelemetry Metrics**；ClickHouse 明细表只存「可归因到 `room_id` / `user_id` / `trace_id` 的质量快照与事件」。

---

## 5. Rust 服务端接入规范（Path A）

### 5.1 三类数据统一契约

1. **周期 QoS 宽表（`qos.log` → `rtc_qos_snapshots`）核心字段**：
   - 维度键：`ts`, `room_id`, `session_id`, `user_id`, `role` (`pub`/`sub`/`both`), `host`, `region`, `isp`, `service`, `client_sdk_ver`
   - 上行质量：`up_audio_kbps`, `up_video_kbps`, `up_video_fps`, `up_loss_permille`（千分比，避免浮点误差）, `up_jitter_ms`
   - 下行质量：`down_audio_kbps`, `down_video_kbps`, `down_video_fps`, `down_loss_permille`, `down_jitter_ms`
   - 链路与体验：`rtt_ms`, `bwe_kbps`, `audio_freeze_ms`, `video_freeze_ms`, `nack_cnt`, `pli_cnt`, `relay_drop_cnt`
   - 诊断标志：`quality_flags`（UInt32 位掩码：`1=高丢包`, `2=高RTT`, `4=视频卡顿`, `8=音频卡顿`, `16=码率受限`, `32=路由切换`, `64=重连中`）、`is_anomaly`（0/1，便于快速过滤异常样本）

2. **关键生命周期 & 黑匣子事件（`track.log` → `srv_events`）核心字段**：
   - `ts`, `event_id` (UUIDv7), `host`, `region`, `service`, `env`, `room_id`, `session_id`, `user_id`, `trace_id`, `event`（如 `room_join`, `ice_connected`, `first_frame_relayed`, `route_switched`, `room_leave`, `abnormal_disconnect`, `flight_recorder_dump`）, `result_code` (`0`=成功, 非0=错误码), `latency_ms`（如建连/首帧耗时）, `payload` (JSON)

3. **运行诊断日志（`app.log` → `srv_logs`）**：标准 JSON 结构化日志（`level`, `target`, `room_id`, `user_id`, `trace_id`, `message`, `fields`）。

### 5.2 Rust `tracing-appender` 三流非阻塞初始化示例

```rust
use tracing_appender::rolling::{RollingFileAppender, Rotation};
use tracing_subscriber::{fmt, layer::SubscriberExt, util::SubscriberInitExt, EnvFilter, Layer};

pub struct TelemetryGuards {
    _app: tracing_appender::non_blocking::WorkerGuard,
    _track: tracing_appender::non_blocking::WorkerGuard,
    _qos: tracing_appender::non_blocking::WorkerGuard,
}

pub fn init_backend_telemetry(log_dir: &str) -> Result<TelemetryGuards, Box<dyn std::error::Error>> {
    let make_writer = |prefix: &str, max_files: usize, buf_lines: usize, lossy: bool| -> Result<_, Box<dyn std::error::Error>> {
        let appender = RollingFileAppender::builder()
            .rotation(Rotation::HOURLY)
            .filename_prefix(prefix)
            .max_log_files(max_files)
            .build(log_dir)?;
        Ok(tracing_appender::non_blocking::NonBlockingBuilder::default()
            .buffered_lines_limit(buf_lines)
            .lossy(lossy)
            .finish(appender))
    };

    // 1. 普通运行日志：磁盘极端卡顿时允许丢弃，绝不阻塞 Tokio/媒体线程
    let (app_w, app_g) = make_writer("app.log", 24, 65_536, true)?;
    // 2. 生命周期与黑匣子事件：大缓冲 + 不主动丢弃
    let (track_w, track_g) = make_writer("track.log", 24, 131_072, false)?;
    // 3. 周期 QoS 宽表：高吞吐大缓冲，极端背压时宁丢个别周期点绝不卡顿音视频转发
    let (qos_w, qos_g) = make_writer("qos.log", 12, 131_072, true)?;

    let app_layer = fmt::layer()
        .json().flatten_event(true).with_writer(app_w)
        .with_filter(EnvFilter::new("info,zt_track=off,zt_qos=off"));

    let track_layer = fmt::layer()
        .json().flatten_event(true).with_current_span(false).with_target(false).with_writer(track_w)
        .with_filter(EnvFilter::new("zt_track=info"));

    let qos_layer = fmt::layer()
        .json().flatten_event(true).with_current_span(false).with_target(false).with_writer(qos_w)
        .with_filter(EnvFilter::new("zt_qos=info"));

    tracing_subscriber::registry()
        .with(app_layer)
        .with(track_layer)
        .with(qos_layer)
        .init();

    Ok(TelemetryGuards { _app: app_g, _track: track_g, _qos: qos_g })
}
```

> **优雅关机**：务必将 `TelemetryGuards` 持有至 `main()` 返回，收到 `SIGTERM` 停止接流后由 `Drop` 自动刷出尾部事件；若遇 `SIGKILL`，已落入 OS Page Cache 的完整行仍会由本机独立 Vector 进程继续采集上传。

---

## 6. 采集层设计：每台服务器部署 Vector Agent

每台服务器通过 `systemd` 运行 1 个轻量级 **Vector**（常驻内存约 50～90 MiB），监听 `qos.log.*`、`track.log.*`、`app.log.*` 三条管道并分别直写 ClickHouse。

### 6.1 生产级 `/etc/vector/vector.toml`

```toml
data_dir = "/var/lib/vector"

[api]
enabled = true
address = "127.0.0.1:8686"

# ============ 1. Sources（三流文件尾随 + inode 防轮转重采）============
[sources.rust_qos]
type = "file"
include = ["/var/log/mysvc/qos.log.*"]
read_from = "beginning"
ignore_older_secs = 43200
fingerprint.strategy = "device_and_inode"
max_line_bytes = 65536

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

[sources.vector_metrics]
type = "internal_metrics"
scrape_interval_secs = 15

# ============ 2. Transforms（VRL 类型归一化 + 脏行分流 DLQ）============
[transforms.parse_qos]
type = "remap"
inputs = ["rust_qos"]
source = '''
raw = string!(.message)
p, err = parse_json(raw)
if err != null {
  ._dlq = true
  .ts = now()
  .host = get_hostname!()
  .service = get_env_var("ZT_SERVICE_NAME") ?? "rtc-sfu"
  .error_reason = "qos_json_err: " + string(err)
  .raw_line = slice!(raw, 0, 4096)
} else {
  ._dlq = false
  . = {
    "ts":                 p.timestamp ?? now(),
    "host":               get_hostname!(),
    "region":             get_env_var("ZT_REGION") ?? "default",
    "service":            get_env_var("ZT_SERVICE_NAME") ?? "rtc-sfu",
    "env":                get_env_var("ZT_ENV") ?? "prod",
    "room_id":            string(p.room_id) ?? "",
    "session_id":         string(p.session_id) ?? "",
    "user_id":            string(p.user_id) ?? "",
    "role":               string(p.role) ?? "both",
    "isp":                string(p.isp) ?? "",
    "up_audio_kbps":      int(p.up_audio_kbps) ?? 0,
    "up_video_kbps":      int(p.up_video_kbps) ?? 0,
    "up_video_fps":       int(p.up_video_fps) ?? 0,
    "up_loss_permille":   int(p.up_loss_permille) ?? 0,
    "up_jitter_ms":       int(p.up_jitter_ms) ?? 0,
    "down_audio_kbps":    int(p.down_audio_kbps) ?? 0,
    "down_video_kbps":    int(p.down_video_kbps) ?? 0,
    "down_video_fps":     int(p.down_video_fps) ?? 0,
    "down_loss_permille": int(p.down_loss_permille) ?? 0,
    "down_jitter_ms":     int(p.down_jitter_ms) ?? 0,
    "rtt_ms":             int(p.rtt_ms) ?? 0,
    "bwe_kbps":           int(p.bwe_kbps) ?? 0,
    "audio_freeze_ms":    int(p.audio_freeze_ms) ?? 0,
    "video_freeze_ms":    int(p.video_freeze_ms) ?? 0,
    "nack_cnt":           int(p.nack_cnt) ?? 0,
    "pli_cnt":            int(p.pli_cnt) ?? 0,
    "relay_drop_cnt":     int(p.relay_drop_cnt) ?? 0,
    "quality_flags":      int(p.quality_flags) ?? 0,
    "is_anomaly":         int(p.is_anomaly) ?? 0,
  }
}
'''

[transforms.route_qos]
type = "route"
inputs = ["parse_qos"]
[transforms.route_qos.route]
valid = '._dlq == false'
dlq   = '._dlq == true'

[transforms.clean_qos]
type = "remap"
inputs = ["route_qos.valid"]
source = 'del(._dlq)'

[transforms.parse_track]
type = "remap"
inputs = ["rust_track"]
source = '''
raw = string!(.message)
p, err = parse_json(raw)
if err != null {
  ._dlq = true
  .ts = now()
  .host = get_hostname!()
  .service = get_env_var("ZT_SERVICE_NAME") ?? "unknown"
  .error_reason = "track_json_err: " + string(err)
  .raw_line = slice!(raw, 0, 4096)
} else {
  ._dlq = false
  . = {
    "ts":          p.timestamp ?? now(),
    "event_id":    string(p.event_id) ?? uuid_v7(),
    "host":        get_hostname!(),
    "region":      get_env_var("ZT_REGION") ?? "default",
    "service":     get_env_var("ZT_SERVICE_NAME") ?? "unknown",
    "env":         get_env_var("ZT_ENV") ?? "prod",
    "room_id":     string(p.room_id) ?? "",
    "session_id":  string(p.session_id) ?? "",
    "event":       string(p.event) ?? "unknown",
    "user_id":     string(p.user_id) ?? "",
    "trace_id":    string(p.trace_id) ?? "",
    "result_code": int(p.result_code) ?? 0,
    "latency_ms":  int(p.latency_ms) ?? 0,
    "payload":     string(p.payload) ?? encode_json(p),
  }
}
'''

[transforms.route_track]
type = "route"
inputs = ["parse_track"]
[transforms.route_track.route]
valid = '._dlq == false'
dlq   = '._dlq == true'

[transforms.clean_track]
type = "remap"
inputs = ["route_track.valid"]
source = 'del(._dlq)'

[transforms.clean_dlq]
type = "remap"
inputs = ["route_qos.dlq", "route_track.dlq"]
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
p, err = parse_json(.message)
if err != null {
  . = {
    "ts":       now(),
    "host":     get_hostname!(),
    "region":   get_env_var("ZT_REGION") ?? "default",
    "service":  get_env_var("ZT_SERVICE_NAME") ?? "unknown",
    "env":      get_env_var("ZT_ENV") ?? "prod",
    "level":    "RAW",
    "target":   "",
    "room_id":  "",
    "trace_id": "",
    "user_id":  "",
    "message":  string!(.message),
    "fields":   "{}",
  }
} else {
  . = {
    "ts":       p.timestamp ?? now(),
    "host":     get_hostname!(),
    "region":   get_env_var("ZT_REGION") ?? "default",
    "service":  get_env_var("ZT_SERVICE_NAME") ?? "unknown",
    "env":      get_env_var("ZT_ENV") ?? "prod",
    "level":    upcase(string(p.level) ?? "INFO"),
    "target":   string(p.target) ?? "",
    "room_id":  string(p.room_id) ?? "",
    "trace_id": string(p.trace_id) ?? "",
    "user_id":  string(p.user_id) ?? "",
    "message":  string(p.message) ?? "",
    "fields":   encode_json(p),
  }
}
'''

# ============ 3. Sinks（GZIP 攒批 + 本机持久化磁盘队列直写 ClickHouse）============
[sinks.ch_rtc_qos]
type = "clickhouse"
inputs = ["clean_qos"]
endpoint = "${ZT_CH_ENDPOINT}"
database = "zerotrack"
table = "rtc_qos_snapshots"
format = "json_each_row"
compression = "gzip"
skip_unknown_fields = true
date_time_best_effort = true
auth.strategy = "basic"
auth.user = "${ZT_CH_USER}"
auth.password = "${ZT_CH_PASS}"
batch.max_bytes = 5242880            # 5 MiB
batch.max_events = 20000
batch.timeout_secs = 2               # 2 秒可见，兼顾实时告警与 CH Part 合并
buffer.type = "disk"
buffer.max_size = 2147483648         # 2 GiB
buffer.when_full = "drop_newest"     # 极端长期断网保核心事件与磁盘安全
request.concurrency = 2
request.retry_initial_backoff_secs = 1
request.retry_max_duration_secs = 60

[sinks.ch_srv_events]
type = "clickhouse"
inputs = ["clean_track"]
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
batch.max_bytes = 5242880
batch.max_events = 20000
batch.timeout_secs = 2
buffer.type = "disk"
buffer.max_size = 2147483648         # 2 GiB
buffer.when_full = "block"           # 生命周期与黑匣子优先反压，不主动丢弃
request.concurrency = 2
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
buffer.max_size = 1073741824
buffer.when_full = "drop_newest"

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

---

## 7. ClickHouse 统一表结构与「发现 → 定位 → 度量」实战 SQL

完整可执行 DDL 见 [migrations/clickhouse/004_backend_telemetry.sql](../migrations/clickhouse/004_backend_telemetry.sql)，包含：
- `zerotrack.rtc_qos_snapshots`（30 天 TTL，按 `(room_id, user_id, ts)` 排序，查任意一场通话质量曲线极快）
- `zerotrack.rtc_qos_1m` + `mv_rtc_qos_to_1m`（**180 天 TTL，分钟级实时预聚合服务质量大盘表**，毫秒查全网/分机房/分节点/分运营商卡顿率、高丢包率、P95 RTT、活跃房间数与活跃用户数）
- `zerotrack.srv_events`（30 天 TTL，按 `event_id` 去重，存生命周期、建连耗时、异常断线与黑匣子 dump）
- `zerotrack.srv_logs`（14 天 TTL，`tokenbf_v1` 支持报错关键词快速检索）
- `zerotrack.srv_events_dlq`（7 天 TTL，脏行隔离）
- `zerotrack.v_unified_events`（**端云联合视图**：串联移动端 `zt_events` 与后端 `srv_events`）
- `zerotrack.v_srv_ingest_health`（各主机采集健康与延迟视图）

### 7.1 场景一：反映服务质量（毫秒级 SLI 质量大盘，查 `rtc_qos_1m`）
```sql
-- 最近 24 小时按机房 & 节点查看每分钟服务质量（高丢包率、卡顿率、P95 RTT、活跃用户数）
SELECT
    minute,
    region,
    host,
    uniqMerge(active_rooms)                                            AS active_rooms,
    uniqMerge(active_users)                                            AS active_users,
    sum(sample_cnt)                                                    AS samples,
    round(100.0 * sum(high_loss_cnt) / greatest(1, sum(sample_cnt)), 2) AS high_loss_pct,
    round(100.0 * sum(freeze_cnt)    / greatest(1, sum(sample_cnt)), 2) AS freeze_pct,
    round(100.0 * sum(high_rtt_cnt)  / greatest(1, sum(sample_cnt)), 2) AS high_rtt_pct,
    round(quantileTDigestMerge(0.95)(rtt_p95_state), 1)                AS rtt_p95_ms
FROM zerotrack.rtc_qos_1m
WHERE minute >= now() - INTERVAL 24 HOUR
GROUP BY minute, region, host
ORDER BY minute DESC, high_loss_pct DESC
LIMIT 200;
```

### 7.2 场景二：定界单场通话卡顿（区分「主播上行 / 中继节点 / 观众下行」）
```sql
-- 输入投诉房间号 room_id，秒级拉出房间内所有成员的上下行丢包、卡顿、RTT、节点转发丢包曲线
SELECT
    ts,
    host,
    user_id,
    role,
    up_video_kbps,   up_loss_permille / 10.0   AS up_loss_pct,
    down_video_kbps, down_loss_permille / 10.0 AS down_loss_pct,
    rtt_ms,
    video_freeze_ms,
    audio_freeze_ms,
    nack_cnt,
    pli_cnt,
    relay_drop_cnt,
    quality_flags
FROM zerotrack.rtc_qos_snapshots
WHERE event_date = today()
  AND room_id = 'room_889900'
ORDER BY ts ASC, user_id ASC;
```
- **定界判定逻辑**：
  - 主播 `up_loss_pct` 飙升且所有观众同步 `video_freeze_ms > 0` → **主播端上行弱网**；
  - 主播 `up_loss_pct == 0` 但 `relay_drop_cnt > 0` 或同 `host` 下多房间同时 `high_loss_pct` 飙升 → **边缘/中继服务器过载或机房出口抖动**；
  - 仅单个观众 `down_loss_pct` / `rtt_ms` 飙升，其他观众正常 → **该观众自身下行弱网**。

### 7.3 场景三：端云全链路时间线 + 黑匣子回放（`v_unified_events`）
```sql
-- 一次 SQL 串联「客户端 App 埋点 (zt_events) + 所有后端 Rust 服务事件与黑匣子 (srv_events)」
SELECT
    event_time,
    source,          -- 'client' 或 'server'
    app_or_service,
    host_or_install,
    room_id,
    event_name,
    result_code,
    latency_ms,
    trace_id,
    payload
FROM zerotrack.v_unified_events
WHERE event_date = today()
  AND user_id = 'user_12345'
  AND event_time >= now() - INTERVAL 1 HOUR
ORDER BY event_time ASC
LIMIT 300;
```

### 7.4 场景四：发现信令建连劣化与错误码 TopN
```sql
-- 近 15 分钟各服务失败率与建连/首帧 P95 耗时
SELECT
    service,
    region,
    event,
    count()                                                    AS total,
    countIf(result_code != 0)                                  AS failed,
    round(100.0 * failed / greatest(1, total), 2)              AS fail_pct,
    round(quantile(0.95)(latency_ms), 1)                       AS p95_ms,
    round(quantile(0.99)(latency_ms), 1)                       AS p99_ms
FROM zerotrack.srv_events
WHERE event_date = today()
  AND ts >= now() - INTERVAL 15 MINUTE
  AND event IN ('room_join', 'ice_connected', 'first_frame_relayed', 'abnormal_disconnect')
GROUP BY service, region, event
ORDER BY fail_pct DESC, p99_ms DESC;
```

---

## 8. 安全、高可用、告警与故障预案

### 8.1 安全与高可用写入
- **最小权限写入账号**：在 ClickHouse 创建专用账号 `zt_srv_writer`，**仅授予** `INSERT ON zerotrack.{rtc_qos_snapshots, srv_events, srv_logs, srv_events_dlq}`，禁止任何 `SELECT / DROP / ALTER`。
- **双副本零单点写入**：内网在双副本 ClickHouse 前配置轻量级 HAProxy/Nginx（对 `/ping` 每 2s 探活，故障 4s 自动切流）；跨公网节点强制走 HTTPS TLS，或直接使用 Path B（`zerotrack-core` → `zt-ingest`）。

### 8.2 面向「主动发现问题」的 6 条核心告警规则
1. **服务质量告警（SLI）**：任意 `region` 或 `host` 连续 3 分钟 `high_loss_pct > 5%` 或 `freeze_pct > 3%` 或 `rtt_p95_ms > 250ms`；
2. **建连成功率告警**：`room_join` / `ice_connected` 连续 2 分钟失败率 `> 1%` 或 `p95_ms > 1500ms`；
3. **异常断线率突增**：`abnormal_disconnect` 较前 1 小时基线突增 > 3 倍；
4. **节点采集失联**：`v_srv_ingest_health` 中任意在线 `(service, host)` 超过 **2 分钟** 无新数据写入；
5. **本机缓冲积压**：Vector `vector_buffer_byte_size` 持续超过 50%（1 GiB）达 3 分钟；
6. **ClickHouse 健康**：`srv_events_dlq` 5 分钟新增 > 100 行，或 `system.parts` 单分区活跃 part > 150。

### 8.3 典型故障处置矩阵

| 故障场景 | 系统行为 | 恢复与数据完整性 |
| :--- | :--- | :--- |
| **ClickHouse 单副本宕机** | 前置 LB 4s 内摘除故障副本，全量切流健康副本 | **零丢失**，恢复后 ClickHouse Keeper 自动同步追平 |
| **ClickHouse 全集群短暂不可用** | Vector 落本机 2 GiB Disk Buffer；满后核心事件反压暂停读文件（保留在轮转日志中） | 恢复后自动断点续传补发 |
| **某台 Rust 服务 `SIGKILL` 强杀** | 已刷入 Page Cache 的完整 JSONL 行保留在本地磁盘 | 本机独立 Vector 继续采集上传 |
| **机房抖动引发弱网日志风暴** | 内存异常聚合器按 2～5s 合并计数 + 黑匣子定长 64 槽环形缓冲 | **绝不打爆磁盘与 Tokio 线程** |
| **单行脏 JSON 格式损坏** | VRL 拦截路由至 `srv_events_dlq` | **绝不阻塞正常批次**，告警定位对应服务 |

---

## 9. 分阶段落地路线图

| 阶段 | 周期 | 交付内容与验收标准 |
| :--- | :---: | :--- |
| **M0：单机灰度闭环** | 1～2 天 | 1. 在 ClickHouse 执行 `004_backend_telemetry.sql`；<br>2. 选 1 台 RTC/Rust 节点接入三流 `tracing-appender` + Vector；<br>3. 验证 5,000 eps 下业务延迟无劣化、ClickHouse 端到端可见延迟 ≤ 3s、`rtc_qos_1m` 自动预聚合正常 |
| **M1：全集群铺开 + 质量大盘** | 2～3 天 | 1. 批量铺开十几台服务器；<br>2. Grafana 接入 `rtc_qos_1m`（全网/分机房/分节点质量大盘）与 `rtc_qos_snapshots`（单房间定界看板）；<br>3. 上线 6 条核心告警并演练 1 次模拟 ClickHouse 停机 3 分钟自动补传 |
| **M2：端云全链路 & 黑匣子深化** | 1 周 | 1. 打通客户端 `zt_events` 与服务端 `srv_events` 的 `room_id / user_id / trace_id` 联动；<br>2. 上线异常触发 1～2s 自适应提频与 10s 内存黑匣子 dump；<br>3. 跨公网节点按需启用 Path B（`zerotrack-core` → `zt-ingest`） |
