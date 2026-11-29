# ZeroTrack

**Process-Crash Zero-Loss · Zero-Jank · Zero-Effort Cross-Platform Event Tracking & Smart Upload Engine**

ZeroTrack 是一个基于 **Rust** 构建的跨终端高可靠埋点记录与自动智能上报底座，主力覆盖 **Android、iOS、HarmonyOS NEXT、Flutter、Desktop / 嵌入式 Linux 及网页浏览器（WASM）**，并将纯协议与加密内核（`zerotrack-proto`）以 `#![no_std]` 解耦，为资源受限 MCU 保留扩展可能。

业务接入方只需在初始化时配置上报地址与密钥，后续仅调用 `track(...)` 写入事件，即可由 SDK 全自动完成：**微秒级进程崩溃无损落盘、按优先级分流封存、先压缩后分块 AEAD 加密、弱网/断网缓存、前后台与 `WorkManager`/关页补发、自适应分批、防雪崩退避、服务端验签动态调控与端云健康对账闭环**。

---

## 核心特性（v0.3 可冻结开工版）

- **进程崩溃零丢失（配额内）**：原生端采用 **动态页对齐活跃 `mmap` 缓冲 + 不可变分片文件（`.zts`）**，通过 `(buffer_generation, frame_no)` 4B 对齐帧与 `boot_id + event_seq` 身份解耦，恢复时重封全部可验证活跃帧交由事件级幂等去重，绝不误删已返回 `Ok` 的合法事件。
- **Zero-Jank（零卡顿、绝不拉垮宿主）**：写入路径微秒级顺序拷贝（测量目标 P99 < 50μs，payload ≤ 1 KiB），解耦 `fsync` 与缓冲释放；队列空闲 **0 唤醒、0 耗电**；SDK 全线 `panic = "unwind"` + 全 FFI 入口 `catch_unwind` 防护。
- **Zero-Effort（全自动智能上报）**：Rust Core 实现 Pull 式完备状态机（含到期 `seal → lease`、独立 deadline 租约回收、`lease_generation` 所有权校验、429 `Retry-After` 遵循、413 零解密分块拆包、400 精准隔离与熔断），各端官方发行包内置原生 HTTP 执行器与系统环境感知。
- **端到端认证安全**：按设备配发密钥 + `HKDF-SHA256` 派生 `boot_id` 级 `epoch_key` + 无回退计数 Nonce；75B 规范化 `AAD_chunk` + 外层 `HMAC-SHA256` 整批归属认证；顺风车配置强制 **RFC 8785 + Ed25519 验签 + 绝对过期时间 + 硬 clamp**。
- **极简高性能服务端闭环**：默认仅需 **1 个 Rust 网关二进制（`zerotrack-ingest`）+ 1 个数据库（ClickHouse 或 PostgreSQL）** 即可一键部署，支持自动去重与专属用户上传健康监控表（`zt_user_upload_status`），精准监控本地剩余积压条数与异常丢失线索。

---

## 架构设计文档导航（v0.3 冻结基线）

| 文档 | 版本 | 内容说明 |
| :--- | :--- | :--- |
| [ARCHITECTURE.md](./docs/ARCHITECTURE.md) | v0.3 | **总架构设计文档**：目标与显式耐久性模型、核心 ADR、Workspace 分层、全链路数据流、全端适配与云备份防护、安全模型、SLA 测量目标、M0～M4 路线图 |
| [STORAGE_FORMAT.md](./docs/STORAGE_FORMAT.md) | v0.3 | **唯一磁盘与线协议字节规范**：完整 `StorageBackend` trait、4B 对齐活跃 `mmap` 帧（`buffer_generation + frame_no + event_seq`）、40B `chunk_hdr` 与 75B 规范 `AAD_chunk`、64B 版本化 `StatusSnapshot`、`BatchEnvelope` + `HMAC`、恢复不变量 |
| [SMART_UPLOAD_PROTOCOL.md](./docs/SMART_UPLOAD_PROTOCOL.md) | v0.3 | **自动智能上报与传输协议规范**：完备状态机、到期 `seal→lease`、`lease_generation` 租约所有权、413/400/429 精细策略、严格 `200` 批摘要回显 ACK、RFC 8785 Ed25519 配置、Web `sendBeacon` 契约 |
| [SERVER_INGEST_ARCHITECTURE.md](./docs/SERVER_INGEST_ARCHITECTURE.md) | v0.3 | **服务端极简部署、自动去重与用户上传监控架构**：单二进制微批 + Singleflight、ClickHouse 单一提交事实源与 PostgreSQL 可直接执行 DDL、基于 `snapshot_rev` 的 `zt_user_upload_status` 与双库 `v_user_upload_health` |
| [BACKEND_TELEMETRY_ARCHITECTURE.md](./docs/BACKEND_TELEMETRY_ARCHITECTURE.md) | v1.1 | **多节点 Rust / RTC 后端埋点与服务质量监控架构**：面向「发现问题 → 定界定位 → SLI 质量度量」的三流分治设计（QoS 宽表 + 分钟级聚合 `rtc_qos_1m` + 自适应黑匣子 + 端云联合视图 `v_unified_events`），直写现有 ClickHouse 集群 |
| [ZEROTRACK_DAEMON_ARCHITECTURE.md](./docs/ZEROTRACK_DAEMON_ARCHITECTURE.md) | v1.2 | **服务端终极工业架构（`zerotrack-spool` + `zerotrack-daemon`）**：已逐项关闭 Codex 评审全部 10 项 P0 / 6 项 P1 / 3 项 P2（Staging 原子发布、nonce 上界预留防重用、不可变密文清单、连续前缀 ACK、`posix_spawn` 安全自拉起、无锁 PanicHook 与集合对账不变量） |
| [ZEROTRACK_DAEMON_ARCHITECTURE_CODEX_REVIEW.md](./docs/ZEROTRACK_DAEMON_ARCHITECTURE_CODEX_REVIEW.md) | archive | `zerotrack-daemon` v1.1 形式化反例评审归档（`codex-p`），v1.2 已逐项闭环修订 |
| [ARCHITECTURE_REVIEW_V0.1.md](./docs/ARCHITECTURE_REVIEW_V0.1.md) | archive | 第一轮深度评审归档（`claude-glm-p`） |
| [ARCHITECTURE_REVIEW_V0.2_CODEX.md](./docs/ARCHITECTURE_REVIEW_V0.2_CODEX.md) | archive | 第二轮形式化反例评审归档（`codex-p`），v0.3 已逐项验证并修复全部 P0/P1/P2 |
| [ZeroTrack Usage SKILL](./.agents/skills/zerotrack/SKILL.md) | skill | **AI Agent / 开发者快速上手技能**：Android / iOS / C / Rust 客户端接入示例、原生库编译、`zt-ingest` 服务端部署与端云对账排障 |
| [ZeroTrack Server SDK SKILL](./.agents/skills/zerotrack-server-sdk/SKILL.md) | skill | **服务端埋点 SDK 使用与生产部署技能**：`zerotrack-spool` 接入、`zerotrack-daemon` Auto-Spawn/systemd 部署避坑、实测性能容量参考与运维排障 |

---

## 目标平台支持矩阵

| 终端类型 | 交付形式 | 存储后端 | 耐久性契约 | 网络与生命周期壳 |
| :--- | :--- | :--- | :--- | :--- |
| **Android** | AAR (`uniffi-rs` Kotlin + 16 KiB 对齐 `.so`) | 动态页对齐 `mmap` + `.zts` 分片 | 进程崩溃零丢失（配额内） | `HttpURLConnection`（默认）/ `OkHttp`（可选）+ `ConnectivityManager` + `ProcessLifecycleOwner` + `WorkManager` 兜底 |
| **iOS / macOS** | XCFramework (`uniffi-rs` Swift) | 动态页对齐 `mmap` + `.zts` 分片 | 进程崩溃零丢失（配额内） | `URLSession` + `NWPathMonitor` + `beginBackgroundTask` + 排除 iCloud 备份 |
| **HarmonyOS NEXT** | HAR (`ohos-rs` NAPI + ArkTS) | 动态页对齐 `mmap` + `.zts` 分片 | 进程崩溃零丢失（配额内） | `@kit.NetworkKit` + `AbilityLifecycleCallback` |
| **Flutter** | Plugin (`dart:ffi` 同步绑定原生库) | 复用原生端后端 | 进程崩溃零丢失（配额内） | 复用原生壳（避免异步 platform channel） |
| **Desktop / 嵌入式 Linux** | 静态库/动态库 + C 头文件 (`cbindgen`) | `mmap` + `.zts`（可选 `Durable` 模式） | 进程崩溃零丢失 / 可选掉电耐久 | 轻型原生 HTTP 驱动循环 |
| **网页浏览器 / WebView** | NPM 包（同步 WASM + TypeScript 壳） | 独立异步存储适配（IndexedDB / OPFS 渐进增强） | **尽力而为**（同源优先 `sendBeacon` + 已提交 IDB 下次补发） | `fetch(keepalive)` + `sendBeacon` + `pagehide` & `visibilitychange` |
| **MCU / RTOS**（实验性） | `#![no_std]` 协议库 `zerotrack-proto` | 独立实验性 Flash 适配（按需立项） | 依硬件配置 | 宿主通信栈（AT / Wi-Fi / MQTT） |
