---
name: zerotrack
description: >-
  ZeroTrack 跨平台埋点与高可靠智能上报引擎使用与集成指南。涵盖 Android (Kotlin/JNI)、iOS/macOS (Swift)、
  C/C++、Rust 客户端 SDK 接入（Core 崩溃零丢失通道 + Realtime Wait-Free 热路径）、原生库编译、
  zt-ingest 服务端网关部署、ClickHouse/PostgreSQL 建表与双副本迁移，以及端云零丢失对账与排障。
  当用户询问如何在业务中集成 ZeroTrack、编译移动端动态/静态库、部署 zt-ingest 服务端、
  排查上报异常或进行端云对账时使用本技能。
---

# ZeroTrack 使用与集成指南（Skill）

ZeroTrack 是基于 Rust 构建的跨平台高可靠埋点与自动智能上报底座，提供 **进程崩溃零丢失（配额内）**、**微秒级写入零卡顿**、**端到端压缩+AEAD加密**、**多域名自动故障切换** 与 **端云对账闭环**。

---

## 1. 先选通道：Core 通道 vs Realtime 通道

接入前先确认事件类型，选对通道避免误用：

| 维度 | Core 通道（默认主力） | Realtime Wait-Free 通道（可选开启） |
| :--- | :--- | :--- |
| **适用场景** | 业务关键埋点、交易/支付/登录/崩溃/页面行为 | 音视频 RTC 帧级指标、渲染帧率、高频诊断日志 |
| **优先级** | `CRITICAL`（立即触发）/ `URGENT`（定时聚合）/ `NORMAL`（Wi-Fi 优先或积压触发） | `BestEffort`（仅走无锁 RingBuffer，满/超速时可丢弃） |
| **可靠性保证** | 进程被 `SIGKILL` 强杀不丢（mmap + 异步封段 `.zts` + 事件级去重） | 写入严格无锁/零堆分配，不阻塞音视频线程；发生丢弃时自动定期上报 `_zt_realtime_drop_summary` |
| **核心 API** | `track(table, payload, priority)` | `registerRealtimeTable` + `acquireRealtimeHandle()` + `handle.track(tableId, payload)` |

---

## 2. 编译与验证

### 2.1 Rust Workspace 单元测试与静态检查
```bash
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
```

### 2.2 编译 Android `.so`（含 16 KiB 页对齐）并生成 Kotlin UniFFI 绑定
需要已安装 `cargo-ndk` 及 Android NDK（r26/r27/r28）：
```bash
rustup target add aarch64-linux-android armv7-linux-androideabi
./sdks/android/build_native.sh
```
产物输出至 `sdks/android/src/main/jniLibs/{arm64-v8a,armeabi-v7a}/libzerotrack_uniffi.so` 与 `sdks/android/src/main/kotlin/uniffi/zerotrack_uniffi/`。

> **注意（32 位用户态 Android 机型）**：宿主 App 的 `build.gradle.kts` 中 `ndk.abiFilters` **务必同时保留 `"arm64-v8a"` 和 `"armeabi-v7a"`**，避免仅 32 位用户态的入门机型（如部分 Galaxy A13 等）出现 `UnsatisfiedLinkError`。

### 2.3 编译 Apple（iOS / macOS）静态库
```bash
# iOS 真机 (arm64)
rustup target add aarch64-apple-ios
cargo build -p zerotrack-uniffi --release --target aarch64-apple-ios

# macOS Apple Silicon
cargo build -p zerotrack-uniffi --release --target aarch64-apple-darwin
```
Swift 包入口位于 `sdks/apple/Package.swift`（`sdks/apple/Sources/ZeroTrack/ZeroTrack.swift`）。

---

## 3. 客户端 SDK 接入指南

### 3.1 Android（Kotlin）

1. **在 `Application.onCreate()` 初始化**（支持多进程自动隔离 `processTag`）：
```kotlin
import com.zerotrack.ZeroTrack
import com.zerotrack.ZeroTrackConfig
import com.zerotrack.ZeroTrackRealtimeConfig
import uniffi.zerotrack_uniffi.FfiPriority

class MyApp : Application() {
    override fun onCreate() {
        super.onCreate()

        ZeroTrack.init(
            application = this,
            config = ZeroTrackConfig(
                endpoint = "https://ingest-primary.example.com/v1/ingest",
                fallbackEndpoints = listOf("https://ingest-backup.example.com/v1/ingest"),
                appId = "my-app-android",
                keyId = 1u,
                deviceKey = load32ByteKey(), // 32 字节密钥，需与服务端 (app_id, key_id) 匹配
                maxDiskBytes = 20L * 1024L * 1024L, // 默认 20 MiB，范围 2~100 MiB
                maxUploadConcurrency = 3,           // Wi-Fi 并发窗口 1..4
                enableWorkManagerFallback = true,
                // 若不需要高频无锁通道，保持 realtime = null（零额外线程与内存）
                realtime = ZeroTrackRealtimeConfig(
                    enabled = true,
                    ringSlots = 1024,
                    maxPayloadBytes = 4096,
                    laneCount = 1,
                ),
            ),
        )
        ZeroTrack.setUserId("user_12345")
    }
}
```

2. **写入 Core 埋点（推荐直接传 `String`，走 Direct JNI 零 `ByteArray` 分配快路径）**：
```kotlin
// 推荐：直接传 JSON String，底层通过 JNI GetStringUTFRegion 直写 Rust 栈缓冲，减少 JVM 临时数组分配与 GC
ZeroTrack.track(
    table = "app_event",
    jsonPayload = """{"action":"click_pay","amount":99}""",
    priority = FfiPriority.CRITICAL, // CRITICAL / URGENT / NORMAL
)

// 也兼容直接传预编码的 UTF-8 ByteArray
ZeroTrack.track("app_event", payloadBytes, FfiPriority.NORMAL)
```

3. **写入 Realtime Wait-Free 高频日志（可选）**：
```kotlin
val rtcTableId = ZeroTrack.registerRealtimeTable("rtc_audio_stats")
val rtHandle = ZeroTrack.acquireRealtimeHandle()

// 在高频业务线程调用（同样提供零 ByteArray 的 String 重载）
rtHandle?.track(rtcTableId, """{"rtt_ms":24,"jitter":2}""")

// 若 C++ NDK 音视频线程需要直调，可将 rtHandle.nativeHandlePtr() 传给原生符号 zt_uniffi_track_realtime_id_c
// 退出时释放：
rtHandle?.close()
```

4. **常用控制接口**：
- `ZeroTrack.setUserId(uid)`：登录/切换账号时更新归属用户。
- `ZeroTrack.flush()`：主动触发一次封段与调度唤醒（如退出登录前）。
- `ZeroTrack.setConsent(false)`：用户撤回隐私授权时暂停采集与上报。
- `ZeroTrack.purgeAll(resetInstallId = true)`：彻底清空本地加密数据（如注销账号）。
- `ZeroTrack.stats()` / `ZeroTrack.realtimeStats()`：获取运行时发送统计与丢弃计数。

---

### 3.2 iOS / macOS（Swift）

1. **在 `AppDelegate` / `@main App` 启动时初始化**：
```swift
import Foundation
import ZeroTrack

let config = ZeroTrackConfig(
    endpoint: "https://ingest-primary.example.com/v1/ingest",
    fallbackEndpoints: ["https://ingest-backup.example.com/v1/ingest"],
    appId: "my-app-ios",
    keyId: 1,
    deviceKey: load32ByteKey(),
    maxDiskBytes: 20 * 1024 * 1024,
    maxUploadConcurrency: 3,
    realtime: ZeroTrackRealtimeConfig(enabled: true, ringSlots: 1024, maxPayloadBytes: 4096)
)
try ZeroTrack.shared.start(config: config)
ZeroTrack.shared.setUserId("user_12345")

#if os(iOS)
// 可选：iOS 13+ 注册 BGProcessingTask 机会式后台补传（需在 didFinishLaunching 返回前调用）
// Info.plist 需配置 UIBackgroundModes = ["processing"] 与 BGTaskSchedulerPermittedIdentifiers = ["com.zerotrack.drain"]
ZeroTrack.shared.registerBackgroundDrainTask(identifier: "com.zerotrack.drain")
#endif
```
> SDK 会自动在 `Library/Application Support/zerotrack` 设置 `isExcludedFromBackup = true`（防止 iCloud 备份克隆 `install_id`）及 `completeUntilFirstUserAuthentication`。

2. **写入 Core 埋点与 Realtime 高频日志**：
```swift
// Core 通道（走 zt_fast_track_c 直调快路径）
let payload = Data(#"{"action":"open_home"}"#.utf8)
ZeroTrack.shared.track(table: "app_event", payload: payload, priority: .normal)

// Realtime Wait-Free 通道
let tableId = try ZeroTrack.shared.registerRealtimeTable("rtc_video_stats")
if let rtHandle = ZeroTrack.shared.acquireRealtimeHandle() {
    rtHandle.track(tableId: tableId, payload: Data(#"{"fps":60}"#.utf8))
    // C/C++ RTC 线程可直接持有 rtHandle.rawPointer 并调用 zt_uniffi_track_realtime_id_c(...)
}

// 主动刷盘 / 隐私清空
ZeroTrack.shared.flush()
ZeroTrack.shared.purgeAll(resetInstallId: false)
```

---

### 3.3 C / C++（Desktop / 嵌入式 Linux / RTC 原生线程）

头文件位于 `bindings/zerotrack-c/include/zerotrack.h`：
- 打开实例：`zt_open(...)` 或 `zt_open_with_realtime(...)`
- 设置身份/环境：`zt_set_user_id`、`zt_update_env`、`zt_set_endpoints`
- 写入事件：`zt_track(handle, "app_event", ZT_PRIORITY_NORMAL, ptr, len, &out_seq)`
- Realtime 线程无锁写入：`zt_register_realtime_table` → `zt_handle_acquire_realtime` → `zt_track_realtime_handle_id` → 退出时 `zt_realtime_handle_release`
- Pull 式上报循环：`zt_next_directive` 获取指令（`ZT_DIR_IDLE` / `ZT_DIR_WAIT` / `ZT_DIR_SEND_BATCH` / `ZT_DIR_REFRESH_AUTH`），使用宿主 HTTP 客户端发送 `body_ptr[0..body_len]` 后回调 `zt_report_committed` / `zt_report_retryable` / `zt_report_payload_too_large` / `zt_report_schema_invalid`，最后务必调用 `zt_free_directive(&dir)`。

---

### 3.4 Rust 原生集成

直接依赖 `zerotrack-core`、`zerotrack-store-mmap`、`zerotrack-proto`：
```rust
use zerotrack_core::{CoreConfig, RuntimeConfig, ZeroTrackCore};
use zerotrack_proto::Priority;
use zerotrack_store_mmap::StoreConfig;

let store_cfg = StoreConfig::new("/var/lib/myapp/zt".into(), "my-app", vec![0x42u8; 32]);
let core = ZeroTrackCore::open(CoreConfig {
    store: store_cfg,
    endpoint_url: "https://ingest-primary.example.com/v1/ingest".into(),
    fallback_endpoints: vec!["https://ingest-backup.example.com/v1/ingest".into()],
    config_verify_pub_key: None,
    initial_runtime_config: RuntimeConfig::default(),
})?;
core.set_user_id("user_12345");
core.track("app_event", br#"{"ok":true}"#, Priority::Normal)?;
```
完整 Pull 调度循环可参考 `tools/zt-cli/src/bin/zt_soak_worker.rs`。

---

## 4. 服务端网关（`zt-ingest`）与数据库部署

ZeroTrack 服务端核心只需 **1 个无状态 Rust 二进制（`zt-ingest`）+ 1 个数据库（ClickHouse 或 PostgreSQL）**。

### 4.1 初始化数据库 Schema
- **ClickHouse 单机**：执行 `migrations/clickhouse/001_init.sql`
- **ClickHouse 双副本高可用（推荐生产）**：执行 `migrations/clickhouse/002_replicated.sql`（依赖 ClickHouse Keeper，表引擎为 `ReplicatedReplacingMergeTree`）
- **ClickHouse 按日分区迁移（大数据量升级）**：参考 `migrations/clickhouse/003_migrate_events_daily.sql`
- **PostgreSQL**：执行 `migrations/postgres/001_init.sql`

### 4.2 编译与启动 `zt-ingest`
```bash
cargo build -p zt-ingest --release
```

支持的环境变量（定义见 `tools/zt-ingest/src/main.rs`）：

| 环境变量 | 默认值 | 说明 |
| :--- | :--- | :--- |
| `ZT_BIND` | `0.0.0.0:8080` | 监听地址与端口 |
| `ZT_APP_IDS` | `luluchat-android,zerotrack-smoke` | 允许接入的 `app_id` 列表（逗号分隔） |
| `ZT_ADMIN_TOKEN` | `zt-dev-admin` | 管理查询接口鉴权令牌（**生产务必修改**） |
| `ZT_DB_DSNS` | 空（回退 `MemorySink`） | ClickHouse HTTP DSN 列表，逗号分隔支持自动主备故障切换（如 `http://ch1:8123,http://ch2:8123`） |
| `ZT_DB_NAME` | `zerotrack` | 数据库名 |
| `ZT_DB_USER` / `ZT_DB_PASSWORD` | 空 | ClickHouse 认证账号与密码 |
| `ZT_WORKER_THREADS` | `4`（范围 1..16） | Tokio 工作线程数 |
| `ZT_BATCH_FLUSH_MS` | `200`（范围 10..2000） | 微批合并落库窗口（毫秒） |

启动示例：
```bash
ZT_BIND="0.0.0.0:18900" \
ZT_APP_IDS="my-app-android,my-app-ios" \
ZT_ADMIN_TOKEN="replace-with-strong-secret" \
ZT_DB_DSNS="http://127.0.0.1:8123,http://backup-ch:8123" \
ZT_DB_NAME="zerotrack" \
ZT_DB_USER="zerotrack" \
ZT_DB_PASSWORD="replace-with-db-password" \
./target/release/zt-ingest
```

> **生产安全提示**：当前 `tools/zt-ingest/src/main.rs` 演示入口为 `ZT_APP_IDS` 中的每个 `(app_id, key_id=1)` 注册了示例占位密钥（`[0x42; 32]`）。正式上线前请在 `IngestServerConfig.app_keys` 中接入 KMS / 密钥配置中心加载真实 32 字节设备/应用密钥。

### 4.3 服务端 HTTP 接口
- `POST /v1/ingest`：接收 `Content-Type: application/vnd.zerotrack.envelope+octet-stream` 二进制 `BatchEnvelope`（单请求上限 1 MiB），验签解密落库后返回 `200` + `acked_batch_digest`（HEX）+ `server_ts`。
- `GET /v1/admin/user-health?app_id=<APP_ID>&user_id=<USER_ID>`：需携带 Header `X-ZT-Admin-Token: <ZT_ADMIN_TOKEN>`，查询端云健康视图 `v_user_upload_health`。
- `GET /healthz`：探活接口，返回 `200 ok`。

---

## 5. 端云零丢失对账与排障清单

### 5.1 快速端云健康检查
```bash
# 1. 查单用户端云健康状态
curl -fsS -H "X-ZT-Admin-Token: $ZT_ADMIN_TOKEN" \
  "http://127.0.0.1:18900/v1/admin/user-health?app_id=my-app-android&user_id=user_12345"
```
健康判定标准（每个 `boot_id`）：
- `health_status == "HEALTHY"`
- `unexplained_delta == 0`
- `client_max_seq == server_received_events + client_pending_total + client_evicted_total`

### 5.2 ClickHouse 精准核对去重后事件量
```sql
-- 1. 按优先级统计去重后事件数
SELECT priority, count()
FROM zerotrack.zt_events FINAL
WHERE app_id = 'my-app-android' AND user_id = 'user_12345'
GROUP BY priority
ORDER BY priority;

-- 2. 查看 Realtime 通道降级/丢弃汇总（如存在）
SELECT user_id, boot_id, payload
FROM zerotrack.zt_events FINAL
WHERE app_id = 'my-app-android'
  AND user_id = 'user_12345'
  AND table_name = '_zt_realtime_drop_summary'
ORDER BY received_at DESC
LIMIT 20;
```

### 5.3 常见问题速查
1. **服务端返回 `401` / `AeadAuthFailed`**：检查客户端与服务端的 `(app_id, key_id, device_key)` 三元组是否完全一致。
2. **Android 低端机型启动崩溃 `UnsatisfiedLinkError`**：确认 APK 同时打包了 `arm64-v8a` 和 `armeabi-v7a`，且原生库启用了 16 KiB 页对齐（`-Wl,-z,max-page-size=16384`）。
3. **跨账号/重装后出现重复 `install_id`**：确认 Android 已引入 `zerotrack_backup_rules.xml` / `zerotrack_data_extraction_rules.xml` 排除云备份，iOS 使用默认 `ZeroTrackStoragePaths`（已禁用 iCloud 备份）。
4. **运行压测/演练脚本（`scripts/` 与 `zt_ha_stress`）**：所有脚本均通过环境变量读取目标集群与密钥（`ZT_PRIMARY_HOST`、`ZT_SECONDARY_HOST`、`ZT_PRIMARY_SSH_PORT`、`ZT_ADMIN_TOKEN`、`ZT_CH_USER`、`ZT_CH_PASS`、`ZT_AWS_DF_PROJECT_ARN`），切勿在代码仓库中硬编码线上密码。

---

## 6. 深入参考文档

- 总架构与耐久性模型：`docs/ARCHITECTURE.md`
- 磁盘存储与线协议字节规范：`docs/STORAGE_FORMAT.md`
- 自动智能上报与并发窗口状态机：`docs/SMART_UPLOAD_PROTOCOL.md`、`docs/CONCURRENT_UPLOAD_AND_OPTIMIZATION_PLAN.md`
- Realtime Wait-Free 通道设计：`docs/REALTIME_WAITFREE_CHANNEL_DESIGN.md`
- 服务端微批、去重与健康视图设计：`docs/SERVER_INGEST_ARCHITECTURE.md`
- 多节点 Rust 后端埋点与日志集中上报架构：`docs/BACKEND_TELEMETRY_ARCHITECTURE.md`（配套 DDL：`migrations/clickhouse/004_backend_telemetry.sql`）
- 服务端终极工业架构（极薄 `zerotrack-spool` + 自动拉起 `zerotrack-daemon`）：`docs/ZEROTRACK_DAEMON_ARCHITECTURE.md`
- 服务端 SDK 使用与生产部署专项 Skill：`.agents/skills/zerotrack-server-sdk/SKILL.md`
