# ZeroTrack 服务端终极工业架构：`zt-spool-sdk` + `zt-daemon` 设计方案

> 版本：v1.0（生产级定稿基线 — 兼得「SDK 统一接入免管文件」与「进程级彻底故障隔离、热升级免发版」）  
> 适用场景：十几台至数百台 Rust / Go / C++ 后端与 RTC 服务器集群，统一汇总至 ZeroTrack 现有 ClickHouse 集群（支持 `zt-ingest` 强对账通道 + 内网直写双出口）  
> 关联文档：[总架构设计](./ARCHITECTURE.md) | [存储格式规范](./STORAGE_FORMAT.md) | [服务端接入架构](./SERVER_INGEST_ARCHITECTURE.md) | [ClickHouse 后端表结构](../migrations/clickhouse/004_backend_telemetry.sql)

---

## 1. 设计哲学：为什么「极薄写盘 SDK + 本机统一 Daemon」是服务端终极形态？

在服务端集中采集埋点与日志时，传统两种单一模式各有明显短板：
- **纯本地文本日志 + 外置采集（如 Filebeat/Vector）**：虽然故障隔离好，但每个业务要自己管日志轮转（容易踩 `copytruncate` 丢数据坑）、自己维护文本格式与采集正则，且缺乏与移动端一致的强 Schema、跨公网加密与 `event_seq` 严密对账。
- **全功能重型内嵌 SDK（把压缩、加密、HTTP 池全塞进业务进程）**：虽然免管文件，但在服务端会带来 **RTC 媒体核 CPU/Cache 抢占、依赖冲突、Crash 传染**，以及「修一个上报 Bug 要十几套微服务全员重新编译发版」的运维噩梦。

**ZeroTrack 服务端终极方案将「数据写入面」与「传输治理面」做物理进程级彻底解耦：**

1. **`zt-spool-sdk`（嵌入业务进程，极薄、零重依赖、< 600 行核心代码）**
   - **只做一件事**：以亚微秒级开销将事件/日志规范写入本机定额 Spool 目录（`/var/spool/zerotrack/<service>/<tag>__<boot_id>/`）；
   - **进程内 0 网络线程、0 HTTP/TLS、0 LZ4 压缩、0 AEAD 加密、0 `tokio`/`openssl` 依赖**；
   - 协议极度稳定（`ZTSP` v1 帧格式），**业务接入后数年无需为上报策略改动而升级发版**；
   - 内置 `ZeroTrackTracingLayer`（自动收编第三方库 `WARN`/`ERROR`）与 `Panic Hook`（进程崩溃瞬间把堆栈以 `Critical` 帧落入 OS Page Cache，重启零丢失上报）。
2. **`zt-daemon`（每台服务器部署 1 个常驻 Rust 守护进程，复用 `zerotrack-proto` + `zerotrack-core`）**
   - **零业务配置自动发现**：通过 `inotify` 自动监听 `/var/spool/zerotrack/` 下所有服务目录，新服务上线即插即用；
   - **全权负责重活与变化点**：帧校验、按服务/表名路由、LZ4 压缩、ChaCha20-Poly1305 加密、并发 HTTP Keep-Alive 上报、多机房 Failover、Ed25519 远程配置热生效、宿主机磁盘配额治理、孤儿进程目录自动回收；
   - **systemd cgroup 硬隔离**：独立限制 `CPUQuota`、`MemoryMax`、`CPUAffinity`（绑非媒体核），**物理上绝不可能拖垮 RTC 转发进程**；升级上报协议只需滚动重启 `zt-daemon`，业务进程 **0 感知、0 发版、0 丢数**。

---

## 2. 总体架构与端到端数据流

```mermaid
flowchart LR
    subgraph Host["单台服务器 (Linux · cgroup 物理隔离)"]
        direction TB
        subgraph Biz["业务进程群 (zero-rtc-server / order-svc / ...)"]
            S1["RTC 转发线程\nzt-spool-sdk Wait-Free RingBuffer\n(0 锁 · 100~300ns)"]
            S2["业务/信令线程 + TracingLayer + PanicHook\nzt-spool-sdk Core 追加写入\n(0.5~1.5us · Zero-Alloc)"]
            Flusher["极薄本地刷盘线程 (nice +10)\n仅做 writev 顺序追加 .ztsp"]
            S1 --> Flusher
        end

        subgraph Spool["本机定额 Spool 目录 (/var/spool/zerotrack/)"]
            Dir["<service>/<tag>__<boot_id>/\n├── meta.json (原子写入)\n├── writer.lock (flock 存活探针)\n├── 0000000001.ztsp (4 MiB/段)\n├── 0000000002.ztsp\n└── .daemon.ack (消费位点)"]
        end

        subgraph Daemon["每机唯一守护进程: zt-daemon (systemd cgroup 绑控制核)"]
            Watch["inotify 实时监听 + flock 孤儿回收"]
            Reader["只读帧校验 (4B对齐 + CRC32)\n绝不读半截帧"]
            Router["规则路由 & 远程配置 (Ed25519)"]
            PackA["ZeroTrack 协议打包\nChunked LZ4 + AEAD + BatchEnvelope"]
            PackB["内网高速批量编码\nJSONEachRow + GZIP (可选直写)"]
            Quota["双层配额守护\n(单服务上限 + 整机总上限)"]
            Watch --> Reader --> Router
            Router --> PackA
            Router --> PackB
        end

        S2 -->|"顺序追加 (零跨进程锁)"| Dir
        Flusher -->|"批量 writev"| Dir
        Dir -->|"纯只读消费"| Watch
        PackA -.->|"收到 200+digest 后\n更新 .daemon.ack & unlink 旧段"| Dir
        PackB -.->|"收到 CH 200 OK 后\n更新 .daemon.ack & unlink 旧段"| Dir
    end

    subgraph Center["数据中心 (复用现有 ZeroTrack 基础设施)"]
        GW["zt-ingest 无状态网关集群\n(Singleflight + 微批聚合 + 解密)"]
        CH["ClickHouse 集群 (单机 / 双副本 Replicated)\n• zt_events & v_user_upload_health\n• rtc_qos_snapshots & rtc_qos_1m\n• srv_events / srv_logs / v_unified_events"]
    end

    PackA -->|"出口 A (主力/跨公网/强对账)\nPOST /v1/ingest + 自动 Failover"| GW --> CH
    PackB -->|"出口 B (可选内网高速直写)\nHTTP Batch INSERT"| CH
```

### 2.1 与「纯文件 + Vector」及「重型内嵌 SDK」全面对比

| 能力维度 | 传统日志 + Vector | 重型内嵌 SDK | **本方案：`zt-spool-sdk` + `zt-daemon`** |
| :--- | :---: | :---: | :---: |
| 业务免管日志轮转/清理/正则 | ✗ | ✓ | **✓（全自动托管）** |
| 业务进程 0 网络/0 压缩加密/0 依赖冲突 | ✓ | ✗ | **✓（彻底物理隔离）** |
| RTC 媒体转发线程无锁亚微秒写入 | ✗ | ✓ | **✓（0.1～0.3 µs）** |
| 升级上报逻辑/路由/协议业务免发版 | ✓ | ✗ | **✓（只重启 `zt-daemon`）** |
| 崩溃/SIGKILL 零丢失 + Panic 现场捕获 | △（易踩轮转坑） | ✓ | **✓（`flock` + `.ztsp` 无损收尾）** |
| 跨公网加密、多域名 Failover、端云精确对账 | ✗（需外挂组件） | ✓ | **✓（原生复用 ZeroTrack 引擎）** |
| 捕获第三方库 `WARN`/`ERROR` 日志 | ✓ | △ | **✓（内置 `ZeroTrackTracingLayer`）** |

---

## 3. 核心机制：零跨进程锁的 `ZTSP` 本地 Spool 交接协议

> **架构红线**：严禁使用跨进程共享内存互斥锁（`PTHREAD_PROCESS_SHARED`）或复杂 IPC 管道作为主数据通道。业务进程随时可能被 `SIGKILL` 强杀在持锁状态，共享锁极易引发死锁或状态损坏。本方案采用 **「`boot_id` 独立目录 + `flock` 内核存活探针 + 单写单读 Append-Only 段文件」**，数学上消除一切跨进程锁争用。

### 3.1 目录布局与生命周期状态机

```text
/var/spool/zerotrack/                              # 目录权限 2770 (root:zerotrack, setgid)
├── .daemon.pid                                    # zt-daemon 单实例锁
├── .notify.sock                                   # 可选非阻塞 Unix Datagram 唤醒句柄 (仅加速，非数据通道)
└── <service_name>/                                # 例: zero-rtc-server
    └── <process_tag>__<boot_id_32hex>/            # 每次进程启动生成唯一 UUIDv4 boot_id，彻底零写冲突
        ├── meta.json                              # 启动时 tmp+rename 原子落盘：app_id/service/host/boot_id/pid/key_id
        ├── writer.lock                            # 业务进程全程持有 flock(LOCK_EX | LOCK_NB)
        ├── 0000000001.ztsp                        # 段文件（默认上限 4 MiB，写满自动切 0000000002.ztsp）
        ├── 0000000002.ztsp
        └── .daemon.ack                            # 仅由 zt-daemon 原子写入：已确认提交的 (seg_id, offset, max_seq)
```

**生命周期闭环（无僵尸目录泄漏）**：
1. **启动**：业务进程调用 `ZtSpool::init(...)`，生成新 `boot_id`，创建 `<tag>__<boot_id>/`，立即对 `writer.lock` 加 `flock(LOCK_EX | LOCK_NB)`，原子写入 `meta.json`，开始追加 `0000000001.ztsp`。
2. **运行期交接**：
   - 业务进程对 `.ztsp` **只追加写**；写满 `4 MiB`（或距上次切段超过 `30s` 且非空）自动切下一段 `N+1.ztsp`；
   - `zt-daemon` 对 `.ztsp` **只读**；从 `.daemon.ack` 记录的 `(seg_id, offset)` 顺序扫描合法帧，打包上传；
   - 收到服务端 `200 OK + acked_batch_digest`（或 ClickHouse `200 OK`）后，`zt-daemon` 原子更新 `.daemon.ack`；凡是编号严格小于当前已确认段（且已读到 EOF）的旧 `.ztsp` 文件，**立即 `unlink` 释放磁盘空间**。
3. **进程退出或 `SIGKILL` 崩溃后的自动收尾**：
   - 无论业务进程是正常退出还是被内核 `SIGKILL` / OOM 强杀，**Linux 内核会瞬间自动释放 `writer.lock` 上的 `flock`**；
   - `zt-daemon` 定期探测（每秒 1 次）`flock(LOCK_EX | LOCK_NB)`：一旦探测成功，标记该目录进入 **`ORPHAN_DRAINING`** 状态，将残留 `.ztsp` 读至最后一个合法完整帧、强制打包上传拿到 `200 OK` 后，**自动 `rm -rf` 清理整个 `boot_id` 目录**！

### 3.2 `ZTSP` v1 二进制帧字节规范（4B 对齐 + 抗半截写 + CRC32）

每条记录在 `.ztsp` 文件中按 **4 字节对齐**连续排列（所有整数字段均为 Little-Endian）：

```text
Offset  Size  Field           Description
------  ----  --------------  ----------------------------------------------------
0       4     total_len       本帧总字节数（含本字段与尾部 CRC，4B 对齐；0 = EOF/未提交哨兵）
4       2     magic_ver       固定 0x5A54 ('ZT' v1)
6       1     priority        0=Critical, 1=Urgent, 2=Normal, 3=BestEffort (Realtime)
7       1     flags           bit0=panic_frame, bit1=payload_truncated, bit2=realtime_origin
8       8     event_seq       本 boot_id 内从 1 单调递增（Core 与 Realtime 共享或分段明确标识）
16      8     event_time_ms   采集时刻 UTC 毫秒时间戳 (i64)
24      2     table_len       table_name UTF-8 长度 (1..=128)
26      2     user_id_len     user_id UTF-8 长度 (0..=128)
28      4     payload_len     payload 字节长度 (0..=65536)
32      ...   table_utf8      table_name 原始字节
...     ...   user_id_utf8    user_id 原始字节
...     ...   payload         payload 原始字节
...     0..3  padding         补 0 至 4B 对齐
end-4   4     crc32_ieee      IEEE CRC32，覆盖 [4 .. end-4] 全部字节
```

**防半截帧与崩溃恢复不变量**：
- 业务进程在内存中组装完整单帧（或 `writev` 批量完整帧），**单次系统调用 `write()` 顺序追加到 O_APPEND 文件描述符**（POSIX 保证单次原子追加）；
- `zt-daemon` 读取位置 `offset` 处：
  1. 若文件当前长度 `< offset + 36` → 写入尚未可见，挂起等待下一次 `inotify` 或 200ms 轮询；
  2. 读 `total_len`（校验 `36 <= total_len <= 66560` 且 `total_len % 4 == 0`）；若文件长度 `< offset + total_len` → 正在写入半截，挂起等待；
  3. 校验 `magic_ver == 0x5A54` 与 `crc32_ieee`：
     - **校验通过**：推进内存读取游标 `offset += total_len`；
     - **校验失败**：若目录仍在活跃写入则短暂重试 1 次（最多 50ms）；若为已终止的孤儿目录（进程崩溃瞬间截断了最后半帧），记录 `dropped_corrupted += 1`、立即停止读该截断尾部并标记该段读完，绝不卡死整条管道！

### 3.3 实时唤醒机制（低延迟 + 零空转 CPU）
- **常规事件（Normal / Urgent / BestEffort）**：`zt-daemon` 使用 Linux `inotify`（`IN_CREATE | IN_CLOSE_WRITE | IN_MODIFY`）配合 200ms 合并节流；队列空闲时 CPU 严格 **0%**；端到端入库延迟 **0.5～2 秒**。
- **高优/崩溃事件（`Priority::Critical` / `Panic Hook`）**：业务写完 `.ztsp` 后顺手往 `/var/spool/zerotrack/.notify.sock` 发 1 个 **8 字节非阻塞 `sendto(MSG_DONTWAIT)`**，若 socket 满或 `zt-daemon` 正在重启直接静默忽略（**数据已在 `.ztsp` 盘上，通知只是加速唤醒**），可实现 **< 50ms** 极速触发上报。

---

## 4. `zt-spool-sdk` 设计（业务侧极简接入，零性能顾虑）

### 4.1 依赖与体积约束（严格守住“极薄”）
- **Rust Crate (`crates/zt-spool`)**：仅依赖 `libc`（`flock`）、`crc32fast`、`parking_lot`（可选）与 `std`——**零 `tokio`、零 `reqwest`、零 `ring/rustls`、零 `serde` 强制依赖**，编译增量极快，永不与宿主冲突。
- **C ABI 静态库 (`libzt_spool.a` < 150 KiB)**：导出仅 10 个稳定 C 函数，供 C++ / Go（cgo 约 100 行即可封装完备 Go SDK，直接支持 Go 版 `zero-rtc-server`）。

### 4.2 双通道写入模型（完美适配 RTC 服务器）
1. **Core 通道 `spool.track(table, user_id, payload, priority)`**：
   - 适合信令、进退房、业务状态变更、错误摘要、Panic 现场；
   - 内部持有轻型 `BufWriter`（或直接 `write()`），对 `Critical` / `Panic` 立即刷出至 OS Page Cache（无 `fsync` 阻塞，耗时 **0.5～1.5 µs**）。
   - 提供零堆分配格式化宏 **`zt_track_fmt!`**（基于 `thread_local! RefCell<Vec<u8>>` 复用线程局部缓冲，业务热路径 **0 malloc**）。
2. **Realtime Wait-Free 通道 `rt_handle.track_id(table_id, user_id, payload)`**：
   - 复用 ZeroTrack 已验证的 **多 Lane 无锁 RingBuffer（`lane_count = 1..4`）**，供 RTC 音视频转发核心线程调用；
   - **0 锁、0 系统调用、0 堆分配，耗时 100～300 ns**；
   - 进程内仅起 **1 个极轻本地刷盘线程**（`nice(+10)`），每 10ms 批量从 RingBuffer 捞出最多 256 条帧，一次 `writev` 写入 `.ztsp` 文件即休眠。

### 4.3 接管第三方库日志 + 捕获进程 Panic 现场（零死角）
```rust
use zt_spool::{SpoolConfig, ZtSpool, Priority};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // 1. 一行初始化（零网络线程、自动管理 /var/spool/zerotrack/zero-rtc-server/）
    let spool = ZtSpool::init(SpoolConfig {
        service: "zero-rtc-server".into(),
        app_id: "zerotrack-rtc-srv".into(),
        process_tag: "sfu-main".into(),
        spool_root: "/var/spool/zerotrack".into(),
        max_service_disk_bytes: 2 * 1024 * 1024 * 1024, // 单服务最多占 2 GiB，绝不爆盘
        segment_max_bytes: 4 * 1024 * 1024,             // 4 MiB 自动切段
        enable_realtime_ring: true,                     // 给音视频线程开启无锁 RingBuffer
        ..Default::default()
    })?;

    // 2. 自动捕获全进程（含第三方 crate）WARN/ERROR 日志进入 Spool
    tracing_subscriber::registry()
        .with(spool.tracing_layer(tracing::Level::WARN))
        .init();

    // 3. 自动挂载 Panic Hook：崩溃瞬间以 Critical 帧写入 .ztsp（进入 Page Cache，重启零丢失）
    spool.install_panic_hook();

    // 4. 业务普通埋点（零堆分配宏）
    zt_spool::zt_track_fmt!(
        spool, "room_join", "u_1001", Priority::Normal,
        r#"{{"room_id":"{}","latency_ms":{}}}"#, "r_889", 18
    );

    // 5. RTC 音视频热路径（无锁 100~300ns）
    let qos_tid = spool.register_table("rtc_qos_snapshots")?;
    let rt = spool.realtime_handle().unwrap();
    rt.track_id(qos_tid, "u_1001", br#"{"room_id":"r_889","rtt_ms":28,"up_loss_permille":0}"#);

    // 6. 优雅退出：把内存尾部刷入 .ztsp 并释放（无需等网络！1ms 内即可安全退出，剩余由 zt-daemon 异步发完！）
    spool.flush_and_close();
    Ok(())
}
```
> **重大额外收益（秒级无损重启）**：传统内嵌 SDK 发版重启必须阻塞等 `5～10 秒` 把尾部数据发给远程服务器；而本方案里业务服务 `flush_and_close()` 只需要 **< 1 毫秒** 把内存尾部刷进 `.ztsp` 即可立刻退出重启！剩下的上传工作完全由常驻的 `zt-daemon` 异步发完并清理孤儿目录，**服务滚动发版速度零拖累且 100% 不丢最后一条日志！**

---

## 5. `zt-daemon` 架构设计与双出口路由

`zt-daemon` 是单二进制 Rust 守护进程（`tools/zt-daemon`），每台宿主机仅运行 1 个实例，直接复用 Workspace 内的 `zerotrack-proto` 与 `zerotrack-core` 调度/重试/验签状态机。

### 5.1 内部模块组成
1. **Spool Watcher & Reaper**：`inotify` 发现新 `<service>/<tag>__<boot_id>/` 目录与新写入；每 1s 检测 `writer.lock` 识别已退出进程并完成 `ORPHAN_DRAINING` 回收。
2. **Per-Boot Reader & Checkpoint**：为每个活跃 `boot_id` 维护轻量状态 `(seg_id, offset, last_acked_seq, dropped_corrupted)`；`.daemon.ack` 采用 `write .tmp + fsync + rename` 原子持久化。
3. **双层磁盘配额守护（Host Quota Guard）**：
   - **L1 服务级配额**：单个 `service` 在 Spool 目录积压超过 `service_max_bytes`（如 2 GiB）时，优先回收最旧的 `BestEffort / Normal` 段并记录 `dropped_quota`；
   - **L2 宿主机总配额**：整机 `/var/spool/zerotrack` 超过 `host_max_bytes`（如 8 GiB）或宿主机剩余磁盘 `< 10%` 时触发紧急保护，绝不拖垮宿主机操作系统。
4. **双出口 Sink 路由器（`/etc/zerotrack/daemon.toml`，支持 `SIGHUP` 热重载）**：
   - **出口 A：`zt_ingest`（默认主力 — 跨公网加密 + 端云统一对账）**
     - 将读取的帧直接按 `(app_id, host_install_id, boot_id)` 打包成 ZeroTrack 标准 **Chunked LZ4 + ChaCha20-Poly1305 + 64B `StatusSnapshot` + HMAC `BatchEnvelope`**；
     - 复用 `SmartScheduler`（4 并发窗口 + 主备多域名 Failover + 429/413/400 自适应 + Ed25519 远程配置热生效）；
     - 写入现有 `zt-ingest` 网关 → ClickHouse `zt_events` & **`v_user_upload_health`**（连每台服务器、每次进程重启是否零丢失都可数学对账！）。
   - **出口 B：`clickhouse_direct`（可选内网直写高速通道）**
     - 针对同 VPC 内网的高频宽表（如 `rtc_qos_snapshots`、`srv_logs`），可按表名路由直接走 `JSONEachRow + GZIP` 攒批（2s / 5 MiB / 2 万行）直写 ClickHouse（通过内网 LB 指向双副本），省掉网关二次编解码开销；
     - **业务进程完全不知道走的是出口 A 还是出口 B**，运维随时热改 `daemon.toml` 即可切换！

### 5.2 `/etc/zerotrack/daemon.toml` 配置示例

```toml
spool_root = "/var/spool/zerotrack"
host_install_id_file = "/var/lib/zerotrack/host_install_id" # 宿主机唯一 16B UUID，首次自动生成持久化
host_max_disk_bytes = 8589934592                            # 整机 Spool 硬顶 8 GiB
min_free_disk_percent = 10                                  # 宿主机剩余盘 < 10% 触发配额保护
metrics_bind = "127.0.0.1:9599"                             # Prometheus /metrics 暴露端口

# 出口 A：复用现有 ZeroTrack Ingest 网关（加密 + 多机房 Failover + 严密对账）
[sinks.zt_ingest]
type = "zerotrack_ingest"
primary_endpoint = "https://ingest-primary.example.com/v1/ingest"
fallback_endpoints = ["https://ingest-backup.example.com/v1/ingest"]
key_id = 1
key_file = "/etc/zerotrack/host_device.key"                 # 32B 密钥文件，权限 0600
config_verify_pub_key_hex = ""                              # 可选 Ed25519 公钥，开启远程配置热下发
max_concurrency = 4
max_envelope_bytes = 524288                                 # 512 KiB/批

# 出口 B（可选）：内网受信任机房的高频宽表直写 ClickHouse
[sinks.ch_direct]
type = "clickhouse_http"
endpoints = ["http://10.0.0.10:8123", "http://10.0.0.11:8123"]
database = "zerotrack"
user = "zt_srv_writer"
password_file = "/etc/zerotrack/ch_writer.pass"
compression = "gzip"
batch_max_rows = 20000
batch_max_bytes = 5242880
batch_timeout_ms = 2000

# 按表名路由（修改后 kill -HUP zt-daemon 立即生效，业务进程零改动）
[[routes]]
tables = ["rtc_qos_snapshots"]
sink = "ch_direct"
target_table = "rtc_qos_snapshots"

[[routes]]
tables = ["_zt_tracing_log"]
sink = "ch_direct"
target_table = "srv_logs"

[[routes]]
tables = ["*"] # 其余所有核心业务埋点、生命周期与 Panic 崩溃现场均走强对账 zt-ingest 通道
sink = "zt_ingest"
```

### 5.3 `systemd` 物理隔离部署清单（`/etc/systemd/system/zt-daemon.service`）

```ini
[Unit]
Description=ZeroTrack Host Telemetry Spool Daemon
After=network-online.target

[Service]
Type=simple
User=zerotrack
Group=zerotrack
ExecStart=/usr/local/bin/zt-daemon --config /etc/zerotrack/daemon.toml
ExecReload=/bin/kill -HUP $MAINPID
Restart=always
RestartSec=1

# 物理级资源隔离：绝不抢占 RTC 媒体转发核与内存
Nice=10
IOSchedulingClass=best-effort
IOSchedulingPriority=6
CPUQuota=200%
MemoryMax=512M
# 若 0~11 核绑定给 RTC 媒体转发，可将 Daemon 固定在控制核 12~15：
# CPUAffinity=12-15

NoNewPrivileges=true
ProtectSystem=strict
ReadWritePaths=/var/spool/zerotrack /var/lib/zerotrack

[Install]
WantedBy=multi-user.target
```

---

## 6. 端到端「不重不漏（Exactly-Once）」闭环证明

| 故障场景 | 系统行为 | 数据完整性结论 |
| :--- | :--- | :--- |
| **业务进程正常重启 / 灰度发版** | `flush_and_close()` < 1ms 刷出尾部帧并释放 `flock`；新进程开新 `boot_id` 目录；`zt-daemon` 自动排干旧目录并 `rm -rf` | **0 丢失、0 重发、发版 0 阻塞** |
| **业务进程遭遇 Panic** | `Panic Hook` 捕获 Backtrace，几微秒同步写 `Priority::Critical` 帧进 `.ztsp` + 轻拍 `.notify.sock` | **崩溃现场 100% 落库 ClickHouse** |
| **业务进程被 `SIGKILL` / OOM 强杀** | 已返回 `Ok(event_seq)` 的完整帧在 OS Page Cache 的 `.ztsp` 中完好无损；内核秒级释放 `flock`，`zt-daemon` 检出孤儿目录并补传全部合法帧 | **已提交帧 0 丢失**（半截未提交尾帧被 CRC 过滤不污染下游） |
| **`zt-daemon` 被杀 / 升级重启** | 业务进程完全无感，照常顺序追加 `.ztsp`；`zt-daemon` 拉起后从 `.daemon.ack` 断点续读续传 | **0 丢失、业务 0 感知** |
| **网络超时：网关已落盘但 `200 OK` 丢了** | `zt-daemon` 未更新 `.daemon.ack`，退避重发同批；主键 `(app_id, host_install_id, boot_id, event_seq)` 与 `batch_digest` 完全不变，由 `zt-ingest` L1/Singleflight 与 ClickHouse `ReplacingMergeTree` 幂等去重 | **0 重复** |
| **ClickHouse / 数据中心断网数小时** | 积压在 `/var/spool/zerotrack`（上限 8 GiB）；若恢复前未满则全量无损补传；若极端断网超配额，按优先级淘汰最旧 `BestEffort/Normal` 段并上报 `dropped_quota` | **宿主机磁盘永不爆、淘汰数精准可审计** |

---

## 7. 安全、权限与可观测性

1. **宿主机权限隔离**：
   - 建立专用系统组 `zerotrack`，Spool 根目录 `/var/spool/zerotrack` 设 `chmod 2770` + `chown zerotrack:zerotrack`；
   - 各业务服务进程加入 `zerotrack` 附加组即可写入各自子目录；密钥文件 `/etc/zerotrack/host_device.key` 仅 `0600 zerotrack:zerotrack`，**业务进程根本接触不到上报密钥与数据库密码**（比内嵌重型 SDK 更安全！）。
2. **`zt-daemon` 自身监控指标（Prometheus `:9599/metrics`）**：
   - `zt_daemon_spool_backlog_bytes{service}`：各服务当前未上传积压字节（告警阈值：持续 > 50% 配额达 3 分钟）；
   - `zt_daemon_events_acked_total{service,sink}`：各服务已确认落库事件速率（任意在线主机 2 分钟归零即告警）；
   - `zt_daemon_orphan_dirs_active`：待排干的孤儿 `boot_id` 目录数；
   - `zt_daemon_dropped_quota_total{service}` / `zt_daemon_dropped_corrupted_total{service}`：配额淘汰与截断尾帧计数；
   - `zt_daemon_upload_rtt_ms{sink}` / `zt_daemon_failovers_total`：上报延迟与主备切流次数。
3. **本地紧急排障 CLI（`zt-cli spool-inspect`）**：
   - 运维连上机器可直接执行 `zt-cli spool-inspect /var/spool/zerotrack/zero-rtc-server/ --tail 100`，零密钥实时可读本机最近写入或积压中的 `.ztsp` 明文帧，彻底保留传统 `tail -f` 的排障便利性。

---

## 8. Workspace 代码规划与分阶段落地路线

在现有 ZeroTrack 仓库中平滑扩展，**100% 复用 `zerotrack-proto`、`zerotrack-core`、`zt-ingest` 与 ClickHouse Schema**：

```text
ZeroTrack/
├── crates/
│   ├── zerotrack-proto/        # 复用：Chunked LZ4 + AEAD + BatchEnvelope
│   ├── zerotrack-core/         # 复用：SmartScheduler + Failover + Ed25519 配置
│   └── zt-spool/               # [新增] 极薄业务写盘 SDK（ZTSP 帧编解码 + flock + Realtime Ring + TracingLayer + PanicHook + C ABI）
├── tools/
│   ├── zt-ingest/              # 复用：无状态微批入库网关
│   ├── zt-daemon/              # [新增] 每机统一守护进程（inotify + 孤儿回收 + 双出口路由 + Prometheus 指标）
│   └── zt-cli/                 # 扩展：新增 `zt-cli spool-inspect` 本地排障命令
└── migrations/clickhouse/
    ├── 002_replicated.sql      # 复用：zt_events & v_user_upload_health
    └── 004_backend_telemetry.sql # 复用：rtc_qos_snapshots / rtc_qos_1m / srv_logs / v_unified_events
```

### 分阶段实施计划（总计约 2 周可生产上线）

| 阶段 | 周期 | 核心交付与验收标准 |
| :--- | :---: | :--- |
| **M0：协议与 `zt-spool` 极薄 SDK** | 3～4 天 | 实现 `crates/zt-spool`（`ZTSP` v1 帧格式、4 MiB 切段、`flock`、Core + Realtime Wait-Free 通道、`zt_track_fmt!` 零分配宏、`ZeroTrackTracingLayer`、`Panic Hook`）；单测覆盖半截帧截断、配额淘汰与 `SIGKILL` 恢复；验证单机 50,000 eps 写入延迟 < 2 µs |
| **M1：`zt-daemon` 守护进程 + 出口 A** | 4～5 天 | 实现 `tools/zt-daemon`（`inotify` 监听、`.daemon.ack` 原子位点、孤儿目录排干回收、复用 `zerotrack-proto`/`SmartScheduler` 对接 `zt-ingest`、Prometheus 指标与 `zt-cli spool-inspect`）；破坏性验收：100 万条写入中途反复 `kill -9` 业务与 `zt-daemon` + 停 `zt-ingest` 60s，ClickHouse `v_user_upload_health` 精确 `unexplained_delta == 0` |
| **M2：出口 B（内网 CH 直写）+ C/Go 绑定** | 2～3 天 | 补齐 `ch_direct` 可选出口（支持 `SIGHUP` 热路由切流）与 `libzt_spool.a` + Go cgo 薄壳（兼容 Go 版 `zero-rtc-server`） |
| **M3：十几台服务器灰度与全量铺开** | 2 天 | 单机灰度 24h 观察 RTC 尾延迟、CPU/内存占用与 `v_user_upload_health`；通过后 Ansible 批量部署 `zt-daemon` 至全部十几台服务器，统一接入 Grafana 大盘与告警 |
