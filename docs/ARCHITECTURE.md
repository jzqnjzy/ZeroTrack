# ZeroTrack 总架构设计文档

> 版本：v0.3（可冻结开工版 — 已逐项验证并修复 [v0.1 GLM 评审](./ARCHITECTURE_REVIEW_V0.1.md) 与 [v0.2 Codex 形式化评审](./ARCHITECTURE_REVIEW_V0.2_CODEX.md) 全部 P0/P1/P2 问题）  
> 状态：可冻结契约并进入 M0 编码  
> 唯一二进制格式权威规范：[STORAGE_FORMAT.md](./STORAGE_FORMAT.md)

---

## 1. 核心目标、事件提交语义与耐久性模型

### 1.1 事件身份与提交点不变量（最高优先级契约）
1. **全局唯一事件身份**：每条被接纳的事件以 **`(app_id, install_id, boot_id, event_seq)`** 作为端云唯一主键（ClickHouse 与 PostgreSQL 严格一致）。
2. **`event_seq` 分配与占号规则**：
   - `setConsent(false)`、远程禁用表、分桶采样淘汰、以及超过 `64 KiB` 硬上限的拒收，**全部发生在分配 `event_seq` 之前**，绝不占号（仅计入 `events_rejected_*` 指标）；
   - 仅当事件通过前置校验并进入短锁提交临界区时才分配单调递增的 `event_seq`（从 `1` 起）；
   - **返回 `Ok(event_seq)` 的硬性前提**：
     - 普通事件（`≤ 16 KiB`）：帧完整写入活跃 `mmap`、CRC 计算完毕、下一 4B 哨兵清零，并完成 `Release` 写 `logical_len` 后才返回 `Ok(event_seq)`；
     - 大事件（`16 KiB < payload ≤ 64 KiB`）：独立 `.zts` 分片完成约定耐久写入（Standard 进 Page Cache / Durable 完成 `fsync + rename + dir fsync`）后才返回 `Ok(event_seq)`；
   - **绝对不变量**：对于每次进程崩溃（`SIGKILL` / OOM），所有已返回 `Ok(event_seq)` 且未被显式配额淘汰/隔离的事件，重启恢复后**必须能以原 `(boot_id, event_seq)` 找回**；允许极小概率重复重封交给服务端幂等去重，**绝不允许凭最大序号猜测跳过！**

### 1.2 显式耐久性分级模型
| 故障级别 | Standard 模式（移动端默认） | Durable 模式（嵌入式 Linux 可选） | Web 浏览器（WASM） |
| :--- | :--- | :--- | :--- |
| **进程崩溃 / SIGKILL / OOM** | **进程崩溃零丢失（配额内）**（已提交帧与 `.tmp` 在 Page Cache 中，重启自动恢复） | **进程崩溃零丢失（配额内）** | **尽力而为**（仅对已完成 IndexedDB 事务提交的数据承诺下次启动补发） |
| **整机掉电 / Kernel Panic** | 已完成 `fsync + rename + dir fsync` 的 `.zts` 不丢；活跃缓冲与未 `fsync` 的 `.tmp` 可能丢失 | 活跃写入或封存后同步执行 `msync(MS_SYNC)` / `O_DSYNC write()` + `dir fsync`，且仅在替代分片达标后才复用源缓冲 | 同上 |
| **磁盘满（ENOSPC） / 截短** | 严格持锁预分配并核实文件长度、禁止活映射被截短；空间不足时按优先级淘汰旧分片，仍不足对低优拒绝、`Critical` 返回 `Err(StorageError::DiskFull)` | 同左 | 降级 `localStorage` / 丢弃最旧批 |

### 1.3 明确的非目标（Non-Goals）
- 不做复杂本地 SQL 查询、多维聚合报表或通用 KV 存储；
- 不在 Rust Core 内嵌 `tokio` / `reqwest` / `openssl`；
- 不支持 `fork()` 后父子进程共享同一 ZeroTrack 实例与文件锁并发写；
- 裸机 MCU 因物理硬件约束迥异（无 Page Cache、Flash 擦除 50–100 ms、1460B MTU），仅复用 `#![no_std]` 协议库 `zerotrack-proto`，存储与传输降级为实验性方向按需立项。

---

## 2. 关键架构决策记录（ADR）

### ADR-01：Pull 式 Core-Shell 契约（对业务零感知）
- Rust Core 专注数据面与决策状态机，仅通过同步 Pull 契约（`next_directive()` / `report_outcome()`）驱动官方各端内置薄壳；**不引入 `uniffi` 回调接口或 async 导出**。
- 业务接入方无需手写上传回调，各端官方发行包自带原生 HTTP 客户端与系统生命周期/网络/电量感知。

### ADR-02：解耦 `event_seq` 与 `(buffer_generation, frame_no)` + 4B 对齐活跃帧
- 同一 `seq` 不能同时充当全 boot 事件号和单缓冲连续帧号（大事件直写会造成活跃缓冲 `event_seq` 合法跳跃）。
- 活跃缓冲内每帧强制 **4B 对齐 `stride`**，包含 `(buffer_generation, frame_no)` 用于恢复前缀连续校验，并携带全局唯一 `event_seq` 与采集时固化的 `user_id`；缓冲复用严格遵循 `Invalid → 写头与首 0 哨兵 → Active` 发布序列。
- **解耦 `fsync` 封存（带安全不变量）**：`Sealer` 按 `priority` 拆分为最多 3 个 `.tmp` 分片，**必须等全部子分片完成 `write_all` 进入 Page Cache 后**才释放源活跃缓冲（Durable 模式须等全部 `fsync + rename + dir fsync` 完成）；待同步队列有界，避免单 `Sealer` 被慢 `fsync` 无限堆积。

### ADR-03：Chunked AEAD（40B 块头 + 75B 规范 AAD）+ `BatchEnvelope`（含 `HMAC` 归属认证）
- 所有字节级布局以 [STORAGE_FORMAT.md](./STORAGE_FORMAT.md) 为唯一规范，Magic 一律采用 ASCII 字节串（`b"ZTMB"` / `b"ZTSG"` / `b"ZTBE"`）。
- `.zts` 内每个 Micro-Chunk 自带 40B 头部（含 `origin_segment_id`、`chunk_index`、`chunk_min_seq`、`chunk_max_seq`、`raw_len`、`cipher_len`），采用 **LZ4 Block** 压缩与 **75B 规范化 `AAD_chunk`**；413 拆包移动原始 Chunk 并重算子分片头（含精确 `min_seq/max_seq/event_count`），**零解密、零重加密、Tag 100% 保持有效**。
- 外层 `BatchEnvelope` 严格限定**单一归属域 `(app_id, install_id, boot_id)`**，内置 64B 版本化 `StatusSnapshot`（含单调 `snapshot_rev`）、本批用到的全部 `table_dict`，末尾附 32B **`HMAC-SHA256` 整批归属认证**与 `batch_digest`，彻底防外层篡改/漏块并原生兼容 Web `sendBeacon`。

### ADR-04：设备独立密钥 + `boot_id` 级 `epoch_key` + 计数 Nonce
- 生产推荐每设备独立配发密钥（经鉴权或设备证明换取，按 `key_id` 轮换）；仅内网/过渡模式允许共享主密钥并明确其隔离边界。
- 每次启动基于 `HKDF-SHA256`（绑定 `install_id || boot_id || app_id || suite || key_id`）派生 32B `epoch_key` 与认证子密钥 `auth_subkey`；加密 Nonce 采用 **确定性无回退计数 Nonce**（`nonce_domain(4B) || chunk_counter(8B, LE)`），重启恢复重加密使用独立 `nonce_domain = 1` + 恢复专用 `recovery_salt`，数学上杜绝同一 `(key, nonce)` 复用。

### ADR-05：严格已提交收据 ACK + `panic = "unwind"` + FFI 异常边界
- 客户端**仅在收到 HTTP `200 OK` 且响应体回显匹配 `acked_batch_digest` 与当前 `lease_generation` 时**才 `unlink` 分片；普通 HTTP `202` 永不触发删除。
- SDK 全线使用 **`panic = "unwind"`** + 全 FFI 入口 `std::panic::catch_unwind`，仅能捕获可展开 panic；后台 worker 线程配置独立 panic hook 转入降级/只读保护态；crate 级启用 `#![deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::cast_ptr_alignment)]`。

---

## 3. 系统总体分层架构与 Workspace 规划

```mermaid
flowchart TD
    subgraph App["业务应用层 (Zero-Effort API)"]
        API["ZeroTrack.init(config) / setUserId(uid) / track(table, payload, priority)"]
    end

    subgraph Shell["各端官方内置薄壳 (Platform Shell)"]
        Life["系统环境感知\n(前后台 / 网络 / 低电量 / pagehide)"]
        Driver["Pull 调度循环 + 带世代 WakeSignal + 独立 Deadline 定时器"]
        Net["原生网络执行器\n(HttpURLConnection / URLSession / rcp / fetch+sendBeacon)"]
        BG["后台兜底\n(Android WorkManager / iOS beginBackgroundTask)"]
    end

    subgraph Bindings["跨端 FFI 适配层 (全入口 catch_unwind)"]
        UniFFI["uniffi-rs (Android Kotlin / iOS Swift)"]
        DartFFI["dart:ffi 同步绑定 (Flutter)"]
        OHOS["ohos-rs (HarmonyOS ArkTS)"]
        CAPI["cbindgen (Desktop / 嵌入式 Linux C ABI)"]
        WASM["wasm-bindgen (Web 同步 WASM)"]
    end

    subgraph Core["Rust 核心引擎 (zerotrack-core, std/alloc)"]
        Ingest["写入路由 + 采集时固化 user_id + 表名字典 + ArcSwap 配置"]
        Sealer["后台 Sealer + 有界异步 fsync 队列\n(按 priority 拆分 -> Chunked LZ4+AEAD -> write_all 释放缓冲)"]
        Scheduler["SmartScheduler 状态机\n(到期 seal->lease / 优先级门控 / lease_generation / 413零解密拆包 / 400精准隔离熔断)"]
        Quota["配额治理 + quarantine 隔离区 + 原子 snapshot_rev 快照"]
    end

    subgraph Proto["#![no_std] 纯协议内核 (zerotrack-proto)"]
        Codec["EventFrame / .zts Chunk / BatchEnvelope 编解码 (from_le_bytes + Golden Vectors)"]
        Crypto["HKDF-SHA256 + ChaCha20-Poly1305 / AES-GCM + HMAC-SHA256 + LZ4 Block + CRC32-IEEE + Ed25519"]
        RetryMath["纯无 I/O 退避与分桶采样"]
    end

    subgraph Storage["存储后端"]
        MmapStore["zerotrack-store-mmap (同步 StorageBackend)\n动态页对齐 mmap + .zts 分片"]
        WebStore["zerotrack-store-web (独立异步 IndexedDB/OPFS 驱动)\n不硬套同步 Send+Sync trait"]
    end

    API --> Shell
    Life --> Driver
    BG --> Driver
    Driver <--> Bindings
    Driver --> Net
    Bindings --> Core
    Core --> Proto
    Core --> Storage
```

### 3.1 Workspace 目录结构
```text
/Volumes/data/work/ZeroTrack/
├── README.md
├── Cargo.toml                         # Workspace 配置 (SDK 统一 panic = "unwind")
├── docs/
│   ├── ARCHITECTURE.md                # 总架构设计 (v0.3)
│   ├── STORAGE_FORMAT.md              # 唯一字节级存储与线协议规范 (v0.3)
│   ├── SMART_UPLOAD_PROTOCOL.md       # 自动智能上报与传输协议规范 (v0.3)
│   ├── SERVER_INGEST_ARCHITECTURE.md  # 服务端极简部署、自动去重与用户监控表 (v0.3)
│   ├── ARCHITECTURE_REVIEW_V0.1.md    # GLM 评审归档
│   └── ARCHITECTURE_REVIEW_V0.2_CODEX.md # Codex 评审归档
├── crates/
│   ├── zerotrack-proto/               # #![no_std] 纯协议 + 密码学 + Golden Corpus 测试向量
│   ├── zerotrack-core/                # std 核心状态机、StorageBackend、ArcSwap 配置、虚拟 Clock/Rng
│   ├── zerotrack-store-mmap/          # 原生存储（动态页对齐 mmap + .zts + quarantine）
│   └── zerotrack-store-web/           # Web 异步存储适配（IndexedDB + 可选 OPFS）
├── bindings/
│   ├── zerotrack-uniffi/              # Android / iOS / macOS（仅同步 Pull 接口）
│   ├── zerotrack-c/                   # cbindgen C ABI（Desktop / 嵌入式 Linux / Flutter dart:ffi）
│   ├── zerotrack-ohos/                # HarmonyOS NEXT NAPI
│   └── zerotrack-wasm/                # WebAssembly（无 gzip / 无 serde_json）
├── sdks/                              # 各端官方薄壳（含默认网络 + 生命周期 + 备份排除规则）
└── tools/
    ├── zt-cli/                        # 离线解码/验签/诊断工具
    └── zt-ingest/                     # 生产可用极简 Rust axum 接收网关（ClickHouse / PostgreSQL 双 Sink）
```

---

## 4. 端到端数据全链路时序

```mermaid
sequenceDiagram
    autonumber
    participant Biz as 业务线程
    participant Core as zerotrack-core
    participant Store as 活跃 mmap + .zts 分片
    participant Shell as 官方内置壳 (含世代 WakeSignal)
    participant Server as zerotrack-ingest + DB

    Biz->>Core: track(table, payload, priority)
    Core->>Core: 前置过滤(consent/禁用表/采样/<=64KiB) -> 合格才分配 event_seq
    alt payload <= 16 KiB
        Core->>Store: 4B 对齐写活跃帧(含 buffer_gen/frame_no/event_seq/user_id) + Release 发布 logical_len
        Store-->>Core: 达 112 KiB 软水位或空间不足 -> 切空闲缓冲并唤醒 Sealer
    else 16 KiB < payload <= 64 KiB
        Core->>Store: 大事件直写独立 .zts 分片，提交达标后返回 Ok(event_seq)
    end
    Core-->>Shell: wakeSignal.notify(gen) (需缩短等待时)
    Core-->>Biz: 返回 Ok(event_seq)

    Note over Core,Store: Sealer 线程 (按 priority 拆分封存)
    Core->>Store: 全部子分片 Chunked LZ4+AEAD 完成 write_all(.tmp) -> 释放源活跃缓冲
    Core->>Store: 异步队列执行 fsync(.tmp) -> rename(.zts) -> dir fsync

    Note over Core,Shell: Pull 式智能调度循环 (带独立 deadline 定时)
    Shell->>Core: next_directive(now_ms)
    Core->>Store: expire_leases(now_ms) -> 到期先 seal_active -> lease_next(budget, eligible, lease_gen)
    Core->>Core: 原子采集 (snapshot_rev, H, P, D) -> 封装单一归属域 BatchEnvelope + HMAC
    Core-->>Shell: UploadDirective::SendBatch(batch, lease_gen)

    Shell->>Server: POST /v1/ingest (Body = BatchEnvelope)
    Server->>Server: 验签解密 -> Singleflight -> 微批原子落库 (zt_events + zt_user_upload_status)
    Server-->>Shell: 200 OK (回显 acked_batch_digest + 可选 RFC8785 Ed25519 signed_config)
    Shell->>Core: report_outcome(batch_digest, lease_gen, Success)
    Core->>Store: 校验 lease_gen + digest -> ack_segments(unlink)
    Core->>Core: 验签 + 绝对过期校验 + clamp + 持久化 + ArcSwap 替换配置
```

---

## 5. 全终端专项防护与隐私屏障

### 5.1 Android & iOS & 多进程
- **Android**：`.so` 强制 `-Wl,-z,max-page-size=16384`；默认使用 `HttpURLConnection`（`OkHttp` 可选）；接入 `WorkManager`（联网约束）兜底 `ProcessLifecycleOwner.onStop` 700 ms 延迟与 App Freezer；内置 `data_extraction_rules.xml` 与 `backup_rules.xml` 排除 `files/zerotrack/` 防止云备份复制 `install_id`。
- **iOS / macOS**：运行时动态读取 `vm_kernel_page_size`（16 KiB）；目录置于 `Library/Application Support/zerotrack/` 并强制 `NSURLIsExcludedFromBackupKey = true` 与 `NSFileProtectionCompleteUntilFirstUserAuthentication`；`didEnterBackground` 申请 `beginBackgroundTask` 抢发。
- **多进程完整代传规范**：
  - 同一 App 共享原子初始化的根目录 `install_id`（`temp → fsync → rename → dir fsync`）；各子进程按 `process_tag` 独占子目录写入；
  - 主进程对无活跃进程持锁（非阻塞 `flock` 成功）的子进程目录执行**完整恢复**（包括该子目录残留的 `active_*.mmap`、`.tmp_*` 与 `segments/*.zts`），**按其原始 `(app_id, install_id, old_boot_id, key_id)` 独立封装 `BatchEnvelope` 代为上传**（绝不与主进程 `boot_id` 混包！）。
- **Flutter**：直接通过 `dart:ffi` 同步绑定原生库，不走异步 platform channel。

### 5.2 Web / 浏览器专项
- 使用独立的异步存储驱动 `zerotrack-store-web`（IndexedDB 为默认持久化，OPFS Dedicated Worker 同步句柄为渐进增强），**不强行套用原生同步 `StorageBackend: Send + Sync` trait**；
- 加密与压缩统一在同步 WASM 内完成（LZ4 Block + ChaCha20-Poly1305，不依赖异步 WebCrypto，砍 gzip 与 `serde_json` 控体积）；
- `sendBeacon` 优先使用同源 HTTPS 端点规避 CORS 预检，`pagehide` + `visibilitychange` 合并防重触发，仅对已提交 IndexedDB 事务的数据承诺下次启动补发；短时 `auth_token` 临发前才装入 Body 且排除日志/APM/WAL，禁止跨源重定向携带凭证。

### 5.3 隐私、明文边界与清理屏障
- **诚实明文边界**：Standard 模式下活跃缓冲为明文，若不清零则空闲尾部可能长期保留历史明文（不再宣称“仅驻留数秒”）；对高敏业务在 M3 提供显式清零选项或 Strict 加密模式。
- **`setConsent(false)` 与 `purgeAll(reset_install_id)` 并发屏障**：
  - 入口获取全局维护屏障锁：递增 `purge_epoch` → 中止并等待后台 `Sealer` 与异步 `fsync` 队列清空 → 作废全部在途 `lease_generation`（迟到 HTTP 回调全部忽略）→ 清空活跃缓冲、`.tmp`、`segments/` 与 `quarantine/` → 同步清理可获锁子进程目录；若 `reset_install_id = true` 则原子重签新 `install_id` 与新 `boot_id`。

---

## 6. 性能测量目标与包体积门禁

> 注：以下性能与吞吐指标均作为 **固定硬件/固定数据库版本的 CI 压测测量目标（Targets）**，而非未经实测的硬承诺。

| 指标 | 测量目标与前提 | 门禁手段 |
| :--- | :--- | :--- |
| 单条同步 `track()` 延迟 | payload ≤ 1 KiB、Standard 模式：P50 < 5 μs，P99 < 50 μs（10 线程并发） | Criterion + 真机压测门禁 |
| 冷启动初始化耗时 | 目标 < 5 ms（含动态页预触 ~320 KiB + 恢复扫描） | Android / iOS 真机 Benchmark |
| 内存占用（RSS） | 空闲目标 < 1 MiB；上传 512 KiB 批时瞬时峰值约 2–3 MiB | 真机 Memory Profile |
| 静默期后台唤醒 | **0 次/小时** | 确定性模拟器单测断言 |
| 移动端单架构 `.so` 体积 | 目标 300–550 KiB（`panic="unwind"` + `opt-level="z"` + `lto=true` + `strip="symbols"`） | `cargo-bloat` CI 门禁 |
| Web WASM 传输体积 | 目标 < 50 KiB（Brotli，无 gzip / 无 `serde_json`） | `twiggy` + `wasm-opt -Oz` 门禁 |

---

## 7. 务实研发路线图（M0 ～ M4）

- **M0（协议与存储内核 + 性质恢复测试）**：
  - 落地 `zerotrack-proto`（`#![no_std]`：全字节格式 + Golden Corpus 互操作测试向量 + HKDF/Chunked AEAD/HMAC/RFC 8785 Ed25519）；
  - 落地 `zerotrack-store-mmap`（4B 对齐 `buffer_generation + frame_no` 活跃缓冲、大事件通道、按 `priority` 拆片、解耦 `fsync` + 有界同步队列、`.tmp` 四分类恢复、`quarantine/`）；
  - 同步交付 `zt-cli` + **基于性质的崩溃注入测试**（覆盖 `[小1, 大2, 小3]`、p0/p1/p2 `.tmp` 半写、跨 boot 同长旧帧、拆分退役点）。
- **M1（确定性模拟器 + 智能状态机 + 极简服务端网关与真库验收）**：
  - 构建虚拟 `Clock/Rng/Disk/Net` 模拟器 + `loom` 并发验证；实现完整 `SmartScheduler`（到期 `seal→lease`、`lease_generation`、413 零解密拆包、400 精准隔离熔断、RFC 8785 配置验签）；
  - 交付 `tools/zt-ingest`（Rust `axum` 极简生产网关，支持 ClickHouse / PostgreSQL 双 Sink），**在固定版本真库容器上跑通全部 DDL、去重、双库一致对账与断连重传验收**。
- **M2（Android + iOS 原生首发与多进程压测）**：
  - `uniffi-rs` 交付 Android AAR（16 KiB 对齐、`HttpURLConnection`、`WorkManager`、排除备份）与 iOS XCFramework（16 KiB 页、排除 iCloud、`CompleteUntilFirstUserAuthentication`）；
  - 完成多进程代传压测、10 线程 + 64 KiB payload 压测、`ENOSPC`/写回失败注入与 `cargo-bloat` 门禁。
- **M3（全端扩展）**：
  - HarmonyOS NEXT HAR、Flutter `dart:ffi` 同步插件、Web WASM + TS 壳（IndexedDB + 同源优先 `sendBeacon` + 懒加载）、Desktop / 嵌入式 Linux C 库（含可选 `Durable` 掉电耐久模式与 `zt-cli` 跨语言互操作验证）。
- **M4（按需扩展）**：
  - Strict 逐条加密模式、Kafka/Redpanda 高并发 Sink 扩展、独立实验性 MCU Flash 引擎。
