---
name: zerotrack-server-sdk
description: >-
  ZeroTrack 服务端埋点 SDK（zerotrack-spool + zerotrack-launcher + zerotrack-daemon）接入、
  编译与生产部署指南。涵盖 Rust 后端服务集成（Core 零 syscall mmap 落盘、zerotrack_fmt! 零堆分配、
  Realtime Wait-Free 无锁热路径、无锁 Panic Hook、优雅停机 flush_and_close）、Auto-Spawn 自动拉起与
  systemd 独立托管两种部署模式、cgroup/UID/目录权限/密钥/容灾等生产部署避坑清单，以及实测性能/CPU/内存容量参考与排障监控。
  当用户询问如何在服务端（Rust/RTC/网关/计费等后端）接入 ZeroTrack、如何部署 zerotrack-daemon、
  排查服务端埋点延迟/内存/权限/进程生命周期问题时使用本技能。
---

# ZeroTrack 服务端 SDK 使用与生产部署指南（Skill）

ZeroTrack 服务端采用 **进程隔离的极薄本地 Spool + 独立后台 Daemon** 工业架构：
- **业务进程内（`zerotrack-spool`）**：只做零系统调用顺序 `mmap` 落盘（或 Wait-Free 无锁环形队列），**不引入 Tokio、HTTP、TLS、LZ4 或加解密重依赖**，绝不拖慢业务主线程。
- **宿主机后台（`zerotrack-daemon`）**：独立常驻进程（`PPID=1, NI=+10`），单实例统一收割本机所有业务进程的分段文件，完成 LZ4 压缩、AEAD 加密、多端点高可用重试上传、孤儿目录收割与磁盘配额治理。

---

## 1. 组件命名与二进制产物

| 组件 | 形态 | 职责 |
| :--- | :--- | :--- |
| **`zerotrack-spool`** | Rust Crate（`crates/zerotrack-spool`） | 嵌入业务服务进程内的极薄埋点 SDK |
| **`zerotrack-launcher`** | 独立轻型二进制（~330 KB） | Auto-Spawn 模式下执行 `setsid()` + 双 fork + `nice(+10)` 干净拉起守护进程 |
| **`zerotrack-daemon`** | 独立后台二进制（~2.6 MB） | 宿主机级统一加密、上报、重试、孤儿收割与配额守护进程 |
| **`zt-cli`** | 运维 CLI（含 `spool-inspect` 子命令） | 本地 Spool 目录诊断、积压排查与排障工具 |

### 编译命令
```bash
# 本机 Release 编译
cargo build --release -p zerotrack-launcher -p zerotrack-daemon -p zt-cli

# macOS 交叉编译 Linux x86_64 (glibc >= 2.35)
cargo zigbuild --release --target x86_64-unknown-linux-gnu.2.35 \
  -p zerotrack-launcher -p zerotrack-daemon -p zt-cli
```

---

## 2. Rust 服务端接入指南（`zerotrack-spool`）

### 2.1 添加依赖（`Cargo.toml`）
```toml
[dependencies]
zerotrack-spool = { path = "../ZeroTrack/crates/zerotrack-spool" }
```

### 2.2 初始化与核心写入示例
```rust
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use zerotrack_spool::{
    now_utc_ms, zerotrack_fmt, DurabilityMode, Priority, RealtimeConfig,
    RealtimePushStatus, SpoolConfig, ZeroTrackSpool,
};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // 1. 初始化 Spool（建议进程启动时全局初始化一次并放入 Arc）
    let spool = Arc::new(ZeroTrackSpool::init(SpoolConfig {
        root_dir: PathBuf::from("/var/spool/zerotrack"),
        service: "zero-rtc-server".into(),      // 服务名（用于目录隔离与监控）
        app_id: "zerotrack-ha".into(),          // 必须存在于 zt-ingest 的 ZT_APP_IDS 中
        process_tag: "sfu-0".into(),            // 同机多实例区分标签（如 worker-0 / pod 名）
        key_id: 1,
        default_endpoints: vec![
            "http://127.0.0.1:18900/v1/ingest".into(),       // 主节点
            "http://backup-ingest:18900/v1/ingest".into(),   // 异地灾备节点
        ],
        // Standard: 页缓存 mmap 顺序写，进程 SIGKILL/崩溃零丢失（默认推荐）
        // Durable:  关键金融/计费场景，封段与 Critical 触发 fdatasync 抗宿主机掉电
        durability: DurabilityMode::Standard,
        segment_max_bytes: 512 * 1024,          // 默认 512 KiB（严禁超过 900 KiB）
        seal_interval_ms: 500,                  // 推荐生产保持 500ms（过小会放大轮转 CPU）
        max_service_disk_bytes: 2 * 1024 * 1024 * 1024, // 2 GiB 服务软配额
        // 可选：RTC/高频线程开启无锁 Realtime 通道；普通服务保持 enabled: false（零额外内存）
        realtime: RealtimeConfig {
            enabled: true,
            lane_count: 4,
            ring_slots_per_lane: 2048,
            max_payload_bytes: 2048,
            drain_batch_size: 256,
            drain_interval_ms: 5,
            drop_summary_interval_ms: 5000,
            ..Default::default()
        },
        // 部署模式开关：systemd 独立托管建议 false；容器/零运维裸机可设为 true
        auto_spawn_daemon: true,
        launcher_bin_path: PathBuf::from("/usr/local/libexec/zerotrack-launcher"),
        daemon_bin_path: PathBuf::from("/usr/local/bin/zerotrack-daemon"),
        auto_exit_idle_secs: 600,
        ..Default::default()
    })?);

    // 2. 安装无锁 Panic Hook（业务发生 panic 时直接写 _zt_panic_emergency 紧急帧）
    spool.install_panic_hook();

    // 3. Core 通道写入：推荐 zerotrack_fmt!（复用线程局部缓冲，热路径零堆分配）
    zerotrack_fmt!(
        spool,
        "room_lifecycle",
        "user_10086",
        Priority::Critical, // Critical(<=10ms封段) / Urgent / Normal / BestEffort
        r#"{{"room_id":"r_99","event":"join","cost_ms":{}}}"#,
        12
    )?;

    // 也支持直接传预编码 UTF-8 字节片
    spool.track("billing_order", "user_10086", br#"{"order":"o_1","amt":99}"#, Priority::Urgent)?;

    // 4. Realtime Wait-Free 通道（仅 RTC/超低延迟高频线程使用，~200 ns，永不阻塞）
    let qos_tid = spool.register_table("rtc_qos_snapshots")?;
    if let Some(rt) = spool.realtime_handle() {
        let status = rt.track_id(
            qos_tid,
            "user_10086",
            br#"{"rtt_ms":18,"fps":60}"#,
            now_utc_ms(),
            0, // lane_hint，推荐传当前 worker 线程编号以零竞争
        );
        if status != RealtimePushStatus::Enqueued {
            // 队列满时 SDK 自动累计并在后台周期上报 _zt_realtime_drop_summary
        }
    }

    // 5. 进程优雅退出前调用（将活跃段封存并通知 Daemon 立即收割）
    let report = spool.flush_and_close(Duration::from_secs(3));
    eprintln!("ZeroTrack closed: last_seq={} within_timeout={}",
        report.last_event_seq, report.completed_within_timeout);
    Ok(())
}
```

### 2.3 通道与耐久性选型速查

| 业务场景 | 推荐通道与配置 | 延迟 / 吞吐参考（20 核 Linux 实测） |
| :--- | :--- | :--- |
| 普通业务埋点、网关/信令日志 | `Core` + `DurabilityMode::Standard` + `realtime.enabled = false` | 单线程 P50 **`1.53 µs`**（45.4 万 eps）；8 线程 P50 **`2.87 µs`**（39.2 万 eps）；纯堆内存 **`0.25–0.45 MiB`** |
| 音视频 RTC / 渲染高频指标 | `Realtime` Wait-Free（`track_id`） | P50 **`190–295 ns`**，P99 **`~1 µs`**，严格无锁；内存按 `lane_count × ring_slots × max_payload_bytes` 预分配 |
| 金融支付 / 强审计计费 | `Core` + `DurabilityMode::Durable` | P50 **`29.5 µs`**，P99 **`~920 µs`**（每次封段/Critical 执行 `fdatasync`） |

---

## 3. 两种部署模式与关键避坑清单（必读）

### 3.1 模式选择：Auto-Spawn vs systemd 独立托管

| 维度 | 模式 A：Auto-Spawn（SDK 自动拉起） | 模式 B：systemd 独立托管（生产 Linux 首选） |
| :--- | :--- | :--- |
| **适用环境** | K8s Pod（共享卷）、Docker 容器、开发机、无 systemd 裸机 | 标准 Linux 物理机 / 云主机（多服务共享宿主机） |
| **SDK 配置** | `auto_spawn_daemon: true`，配好 `launcher_bin_path` / `daemon_bin_path` | `auto_spawn_daemon: false` |
| **启动方式** | 业务首次 `init()` 及后台每 15s 探活，经 `.spawn.lock` 互斥唯一拉起 | 独立 `zerotrack-daemon.service` 常驻（`--auto-exit-idle-secs 0`） |
| **空闲退出** | 所有业务退出且积压全清空满 `auto_exit_idle_secs` 后自退出 | 永不退出，随时待命 |

### 3.2 生产部署 7 大核心注意事项（避坑清单）

1. **⚠️ systemd `KillMode=control-group` 连坐坑（最常见）**
   - `zerotrack-daemon` 虽通过双 fork + `setsid()` 由 `PID 1` 收养（`PPID=1`），但 Linux `systemd` 默认 `KillMode=control-group` 会在 `systemctl stop/restart your-biz.service` 时清扫**整个 cgroup 内所有进程**，从而误杀由该业务 Auto-Spawn 出来的 `zerotrack-daemon`！
   - **解法（二选一）**：
     - **推荐**：直接为 `zerotrack-daemon` 建立独立的 `zerotrack-daemon.service`（独立 cgroup），业务侧 `auto_spawn_daemon = false`。
     - 若坚持在 systemd 业务下用 Auto-Spawn，必须在业务 unit 的 `[Service]` 中显式配置 **`KillMode=process`**。
2. **⚠️ 业务停止不会影响 `zerotrack-daemon`，且会触发孤儿无损收割**
   - 在非 cgroup 连坐场景下，业务正常退出、Panic 或被 `kill -9` 强杀后，`zerotrack-daemon` 完全不受影响；它检测到 `.producer.lock` 释放后会自动收割该业务残留的活跃 mmap `.zsp` 段、加密上传拿 ACK 并自动删除孤儿目录（实测 2.5–3.5 秒完成，零丢数）。
3. **⚠️ 单 UID 与共享目录权限一致性**
   - 同一台宿主机上使用同一个 `root_dir`（如 `/var/spool/zerotrack`）的所有业务进程与 `zerotrack-daemon`，**必须以相同 UID/GID 运行**（推荐专用账号 `zerotrack:zerotrack`，目录权限 `0750`）。
   - 控制面 Unix Socket（`control/.daemon.sock`）通过 `SO_PEERCRED` 校验同 UID，跨用户访问会被拒绝；多用户混跑时请为每个用户指定独立 `root_dir`。
4. **⚠️ 密钥配置与服务端 `(app_id, key_id)` 强匹配**
   - `zerotrack-daemon` 启动时通过环境变量 **`ZEROTRACK_DEVICE_KEY_FILE`**（推荐，指向 `0600` 权限的 64 位 HEX 密钥文件）或 `ZEROTRACK_DEVICE_KEY_HEX` 加载 32 字节设备密钥，**切勿在命令行参数中明文传密钥**（防止 `ps` 泄露）。
   - 业务配置的 `app_id` 必须在 `zt-ingest` 的 `ZT_APP_IDS` 白名单中，且 `(app_id, key_id, device_key)` 与 `zt-ingest` 完全一致，否则服务端返回 `401 / AeadAuthFailed`。
5. **⚠️ 禁止把 `seal_interval_ms` 设得过小**
   - 生产务必保持默认 **`seal_interval_ms = 500`**（或低流量服务设 `1000`）。实测若设为 `100ms`，低 QPS 服务每秒高频切段会导致业务 `Sys%` CPU 放大 3–4 倍、低 QPS P50 频繁撞上新开 mmap 段冷路径。
6. **⚠️ `root_dir` 必须落在本地高速盘（严禁 NFS / 共享网络文件系统）**
   - SDK 与 Daemon 依赖本地 `flock`、`posix_fallocate`、`mmap` 及原子 `rename` 语义，严禁挂载 NFS/CIFS/FUSE。建议放在本地 NVMe/SSD（如 `/var/spool/zerotrack`），并在 K8s 中使用 `emptyDir`（配 `medium: ""` 落本地盘，勿用纯内存 `Memory` 否则节点重启丢未传数据）或 `hostPath`。
7. **⚠️ 已知版本限制与上线前核对项（2.5 小时线上混沌压测实测记录）**
   在 `v0.3.0`（commit `c0d09fc`）的连续混沌压测中已验证数据 100% 零丢失（262 万+ 事件 JP↔US2 对账 `delta=0`），但需关注以下 3 项已知待修点（修复前若长周期上线请结合定期滚动重启缓解）：
   - `DaemonEngine.nonce_audit` 当前未做开关隔离，长周期运行约每 15 分钟缓慢增长 `~0.77 MiB`；
   - 长生命周期单 boot 的 `manifest.processed_zsp` 未按磁盘现存文件裁剪，持续运行数小时以上会放大 `manifest.json` 体积与 Daemon CPU；
   - 主节点 `zt-ingest` 短暂断服切流至备节点后，当前缺少 60s 周期主节点自动回切（Primary Failback）机制。

---

## 4. systemd 独立托管参考配置（生产推荐）

`/etc/systemd/system/zerotrack-daemon.service`：
```ini
[Unit]
Description=ZeroTrack Host Spool Upload Daemon
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=zerotrack
Group=zerotrack
Nice=10
Environment=ZEROTRACK_METRICS_BIND=127.0.0.1:9199
Environment=ZEROTRACK_DEVICE_KEY_FILE=/etc/zerotrack/device.key.hex
ExecStart=/usr/local/bin/zerotrack-daemon \
  --root /var/spool/zerotrack \
  --auto-exit-idle-secs 0 \
  --endpoint http://127.0.0.1:18900/v1/ingest \
  --fallbacks http://backup-ingest:18900/v1/ingest
Restart=always
RestartSec=2
LimitNOFILE=65536
MemoryMax=256M

[Install]
WantedBy=multi-user.target
```

---

## 5. 运维监控、排障与无损升级

### 5.1 Prometheus 实时指标
启动时设置 `ZEROTRACK_METRICS_BIND=127.0.0.1:9199`（或 `--metrics-bind`）：
```bash
curl -fsS http://127.0.0.1:9199/metrics | grep '^zerotrack_daemon_'
```
核心告警阈值建议：
- `zerotrack_daemon_quarantined_segments_total > 0`：出现损坏段被隔离（需立即排查磁盘/协议）
- `zerotrack_daemon_dropped_quota_total` 持续增长：本地磁盘配额触顶淘汰（检查网络或调大配额）
- `zerotrack_daemon_spool_backlog_bytes` 持续攀升不回落：上游 `zt-ingest` 异常或密钥鉴权失败

### 5.2 本地 Spool 诊断（`zt-cli`）
```bash
# 查看各服务 boot 目录、未上传分段、隔离文件与配额使用情况
zt-cli spool-inspect --root /var/spool/zerotrack
```

### 5.3 平滑停机 / 升级 Daemon（不影响在跑业务）
```bash
# 方式 1：systemd 托管直接重启（业务继续无感写本地 mmap，重启后自动续传）
sudo systemctl restart zerotrack-daemon.service

# 方式 2：Auto-Spawn 模式下通过控制面 Socket 通知旧 Daemon 优雅退出（仅同 UID 鉴权通过）
python3 -c '
import socket
s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
s.connect("/var/spool/zerotrack/control/.daemon.sock")
s.sendall(b"SHUTDOWN_UPGRADE 0.4.0\n")
print(s.recv(128).decode())
'
```
旧 Daemon 优雅退出后，正在运行的业务进程会在 15 秒探活窗口内自动拉起新版 `zerotrack-daemon` 并从 `manifest.json` 断点无缝续传。

### 5.4 端云零丢失对账（ClickHouse）
```sql
SELECT
  count() AS boots,
  sum(client_max_seq) AS client_total,
  sum(server_received_events) AS server_total,
  sum(unexplained_delta) AS delta,
  countIf(health_status != 'HEALTHY') AS unhealthy
FROM zerotrack.v_user_upload_health
WHERE app_id = 'zerotrack-ha' AND user_id = '<USER_ID>';
```
健康标准：`delta = 0` 且 `unhealthy = 0`。

---

## 6. 关联文档
- 服务端架构详细设计：`docs/ZEROTRACK_DAEMON_ARCHITECTURE.md`
- 跨平台客户端 SDK 与 `zt-ingest` 部署指南：`.agents/skills/zerotrack/SKILL.md`
- 12 小时多场景混沌压测脚本：`scripts/run_12h_linux_daemon_soak.py`、`scripts/sample_12h_resources.py`
