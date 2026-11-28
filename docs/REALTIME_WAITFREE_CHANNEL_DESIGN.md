# ZeroTrack 实时非阻塞日志通道与 `Priority::BestEffort` 架构设计方案（v1.4 — 已吸收 Codex 全部 P0/P1/P2 评审修订）

> **文档状态**：定稿实施规范（v1.4，已完整吸收 [REALTIME_WAITFREE_CHANNEL_CODEX_REVIEW.md](./REALTIME_WAITFREE_CHANNEL_CODEX_REVIEW.md) 全部 **9 项 P0、11 项 P1 及 3 项 P2** 源码级审查意见）  
> **适用场景**：RTC 音视频引擎（20 ms 音频采集/播放线程、60 fps 编解码线程、弱网传输线程）、高频诊断/QoS/信令调试日志等**极高实时性、允许过载丢弃、严禁阻塞调用线程**的业务场景  
> **适用范围**：`zerotrack-proto`、`zerotrack-store-mmap`、`zerotrack-core`、`zerotrack-uniffi`、`zerotrack-c`、`zt-ingest`、Apple SDK (`ZeroTrack.swift`)、Android SDK (`ZeroTrack.kt`)  
> **前置基线**：v1.3（双端无唤醒风暴 + EWMA RTT 延迟选路 + ClickHouse 按天分区 `toYYYYMMDD`）  
> **已确认默认规格**：单条实时日志上限 **`4 KiB`**、预分配无锁内存 Ring **`4 MiB`**（`1,024` 槽 × `4 KiB`）、一步到位引入 **`Priority::BestEffort`（优先级 3）** 实现两级磁盘配额优先淘汰与上传带宽严格让路

---

## 修订摘要（v1.4 草案 → 定稿，Codex 评审吸收对照表）

| 编号 | 评审发现核心问题 | 定稿修正方案 |
| :---: | :--- | :--- |
| **P0-1** | 现有 `purge_all()` 持 `io_lock` 等待 `seal_done`，与唯一 sealer 收尾写 `persist_meta_unlocked()` 争夺 `io_lock` 形成双线程死锁环 | 先在 `inner` 下关闭新封段准入，**不持 `io_lock`** 等待 `sealing_buf_idx == None && !sealer_post_work_active`，再按 `io_lock → inner` 清理并复核代次 |
| **P0-2** | `ZtRealtimeHandle*` 缺乏覆盖最后一个 RTC 回调的所有权与停机协议；纯 C 侧缺少 `fast_handle_id` 来源；drain 线程不能与 owner 形成强引用环 | 纯 C 从 `ZtHandle*`、UniFFI 从注册锁内直接签发独立拥有型 `ZtRealtimeProducerHandle`（持有与 `ZeroTrackCore` 解耦的 `Arc<RealtimeProducerState>`），关闭后返回 `Closed`，规范停机四步曲（关准入→摘回调→等回调退出→控制线程 release），Swift/Kotlin 提供 RAII 包装 |
| **P0-3** | `purge_epoch`、`consent`、`set_user_id` 与 drain 入盘缺少共同生效边界，可能串户或回灌旧代数据；并发 purge 可提前开放调度 | 用单把 `session_control_lock` 串行化 `purge_all / set_user_id / set_consent`；将 `(open_and_consent: 1 bit, session_epoch: 63 bit)` 打包为单个 `AtomicU64` 原子快照；按 `epoch → user_id` 归属隔离防止 A/B 串户；drain 在 `ActiveOpGuard` 内完成复检+入盘+summary；传播段删除失败 |
| **P0-4** | 32 位 `usize` 在 `armeabi-v7a` 下存在旧观察跨整圈 ABA（2,000 eps 仅 24.86 天回绕） | `head / tail / slot.seq` 统一采用 **`AtomicU64`**（覆盖 `aarch64/x86_64/armv7`，50k eps 需 1,170 万年回绕）；无原生 64 位原子平台显式拒绝或强制独立 SPSC |
| **P0-5** | `UnsafeCell` 别名与所有权证明缺失；禁止对整块 slab 建 `&mut [u8]` 或把 slice 借出槽外 | 封装私有 `RingBufferStorage`，仅按槽位构造不重叠原始指针写区；认领前完成全部可失败校验，认领至 `Release` 间仅执行无 panic 拷贝；类型强制单消费者；先完整复制到私有缓冲再 `Release` 归还槽位；引入 Loom + Miri 验证 |
| **P0-6** | 第 4 优先级在同步封段、异步 prepare、worker 三处存在静默漏封路径；SDK 回滚旧版读到共享 `active.mmap` 中的 `p3` 帧会提前 `break` 导致后续 `Critical` 帧连带丢失 | 全链路统一遍历 `Priority::ALL_VALUES` 并在每次封段硬校验 `input_frames == sum(output_events)`；**物理隔离 `BestEffort` 活跃缓冲与分段目录（`active_be_*.mmap` + `segments_be/`）**，旧版 SDK 回滚永不扫描 `p3` 文件，Core 帧 100% 免疫降级丢数 |
| **P0-7** | 豁免同 Boot 最后一个 `Critical` 的 Tail Barrier 会导致最高 `snapshot_rev` 永久残留 `pending=1`（`BACKLOG`），且被 `greatest(0, ...)` 掩盖 | **v1.4 严格保留 Boot 级 Tail Barrier，不按优先级豁免最终尾段**；64B Snapshot v1 内部先对 4 类完整加总扣减再将 `p2 + p3` 折入 `pending_normal`；验收在真实 ClickHouse 断言**有符号差值 == 0、最终 `pending == 0` 与精确唯一 seq 集合** |
| **P0-8** | 配额淘汰与 ACK 删段在 ledger 持久化与 `unlink` 之间崩溃不幂等，BE 高频淘汰会放大重复记账或高水位回退 | 引入持久化 `evicted_tombstones`（`boot_id, segment_id, count, reason`），启动恢复幂等补删并跳过已退休段；ACK 删除唯一最高 `max_seq` 载体前先持久化 `boot_ledger` |
| **P0-9** | 每个信封编码全库 `table_dict`，动态 RTC 表名累积会撑爆 Core 信封触发 `413` 甚至误隔离健康 Core 段 | 实时表名设硬基数与字节上限（最多 `128` 表 / `8 KiB`）；**信封按所选分段按需携带 `TableDictEntry` 子集**；`413` 区分固定头/token/字典与分段体积 |
| **P1-1..11** | 明确有界 `try_push` 与 `HeadNotReady` 语义（支持音频独立 SPSC）；`append_batch` 逐条前缀提交与 BE 短持锁让出；25% 子配额先判并计入已租/active/tmp；修正单槽冷启动与防饿死契约；域绑定 reservation 并在 commit 重检后台/网络/线字节；非 RTC drain 合并唤醒平台 + 拆分 `has_dispatchable_work` / `core_pending_bytes` 消除空转与永久睡眠；Core C/UniFFI 入口严限 `0..=2`；JCS 向前兼容签名与熔断契约；`zt-ingest` 本批字典优先解决 FNV 跨安装冲突 + C 注册用状态码+out-ID；区分 Tier-1 硬实时 C 接口与 Tier-2 托管接口及时间戳语义；分离同步入队状态与异步丢弃结局、summary 受 consent/epoch 保护 | 全部纳入对应章节规范与验收用例 |
| **P2-1..3** | `checked` 资源预算硬上限（总 slab `<= 16 MiB`、`byte_burst >= max_payload`）、高水位移至消费端采样消除生产者热缓存行、三阶段可观测与 C stats `size/version` ABI、`dropped_quota: u32` 溢出前主动换 Boot、确定性交错与真机多架构统一门槛 | 全部纳入配置校验、观测结构与第八章验收矩阵 |

---

## 一、问题背景与阻塞根因分析

ZeroTrack 现有主通道 `track(table, payload, Critical|Urgent|Normal)` 面向**零丢失（Crash-Safe）**核心埋点，虽在 v1.3 下常规中位延迟已极低（macOS `1.4–1.6 µs`、iOS `8.2 µs`），但在高强度突发压测中仍会出现少量 **`> 16.6 ms`** 尾延迟尖刺。对 RTC 实时音视频/网络线程而言，哪怕偶发一次 `5–50 ms` 阻塞都会导致音频卡顿、帧抖动或弱网拥塞控制失真。

现有 `track()` 热路径存在 **5 个本质阻塞源**：
1. **全局句柄读写锁**：`bindings/zerotrack-uniffi/src/lib.rs:422, 496`（`FAST_HANDLES.read()`）。
2. **互斥锁链与优先级反转**：`tracker.rs:303, 308`（`user_id`, `scheduler`）+ `store.rs:1444`（`StoreShared::inner` 与 `sealer` / `lease` / `ack` 争抢）。
3. **双缓冲满等待刷盘 I/O**：`store.rs:1488-1490`（`seal_done.wait(&mut g)` 等待 LZ4 + ChaCha20 + `fsync`）。
4. **文件 `mmap` 缺页与脏页回写**：`store.rs:1519` + `1445`（`table_dict.bin` 写盘与内核回写抖动）。
5. **调用线程堆分配与跨语言桥接**：`store.rs:1510-1511`（`to_string`/`to_vec`）及 JNI/Swift 临时对象。

---

## 二、总体设计目标与分档 SLA

| 维度 | 规范规格 |
| :--- | :--- |
| **Tier-1 硬实时纯 C 入口** | **有界非阻塞 `try_push`（严格有界常数步，无锁、无 `malloc/free`、无系统调用、无文件 `mmap`）**，目标实测 SLO：ARM64/x86_64 `p50 < 1 µs`、`p99 < 5 µs`、`max < 100 µs`、**`> 1 ms` 为 0**（需由调用方持有效 `ZtRealtimeProducerHandle*`、预注册 `table_id`、驻留原生字节区与预采集时间戳） |
| **Tier-2 托管便捷入口** | Swift / Kotlin Direct JNI 封装，独立验收 SLO（受限于语言运行时字符串/数组访问，不继承 C 线程硬实时承诺；推荐 RTC C/C++ 引擎通过 `nativeRealtimeHandlePtr` 直调 Tier-1） |
| **内存与开启策略** | 默认 **Opt-in 关闭**（关闭时 **0 额外内存、0 额外线程**）；开启后默认 **`4 MiB` 有效负载 Ring**（`1,024` 槽 × `4 KiB` payload + 独立缓存行元数据 ≈ `4.19 MiB`），通过 `checked` 算术强限制总 slab `<= 16 MiB`；启动期 `prefault_pages` 预触元数据与 payload 页 |
| **单条日志上限** | 默认 **`4 KiB` (`4,096 B`)**（可配范围 `256 B..=16 KiB`），超长直接返回 `DroppedOversize` |
| **隔离保障（`Priority::BestEffort = 3`）** | ① **物理隔离 `active_be_*.mmap` 与 `segments_be/`**（旧版 SDK 回滚 100% 不损 Core 帧 + 零 active_buf 挤占）；② **25% 独立磁盘子配额（默认 `5 MiB / 20 MiB`）+ 全局优先淘汰**；③ **上传带宽严格让路 + 单槽硬顶 + `<= 128 KiB` 短包** |
| **对账与兼容性** | ClickHouse **0 DDL 迁移**；保留 64B `ClientStatusSnapshot` v1 与 Boot 级 Tail Barrier；最终有符号差值严格为 `0`、`final pending == 0` |

---

## 三、双通道物理隔离协同架构

```text
┌──────────────────────────────────────────────────────────────────────────────┐
│                                 业务调用线程                                  │
│                                                                              │
│  [主通道: 支付/信令/核心埋点]              [实时通道: RTC 音频/视频/传输线程] │
│  track(0=Critical,1=Urgent,2=Normal)      zt_track_realtime_handle_id_c(...) │
│  (Core 入口严禁传入 3=BestEffort)          (Tier-1: 无锁 / 无分配 / 无syscall)│
└──────────────────┬──────────────────────────────────────┬────────────────────┘
                   │                                      ▼
                   │                       ┌───────────────────────────────────┐
                   │                       │ RealtimeProducerState (独立于Core)│
                   │                       │ • control_word: AtomicU64         │
                   │                       │   [bit0: open&consent | 63b epoch]│
                   │                       │ • RealtimeRing (4 MiB, AtomicU64) │
                   │                       │   1,024 槽 × 4 KiB (或音频独立SPSC)│
                   │                       └──────────────────┬────────────────┘
                   │                                          │ (低优先级 drain 线程
                   │                                          │  10ms/50ms 轮询 + 令牌桶
                   │                                          │  + ActiveOpGuard + 合并唤醒)
                   │                                          ▼
                   │                       ┌───────────────────────────────────┐
                   │                       │ MmapStore::append_batch(BE)       │
                   │                       │ -> 写入独立 active_be_{0,1}.mmap  │
                   │                       │ -> 落盘独立 segments_be/p3_*.zts  │
                   │                       └──────────────────┬────────────────┘
                   ▼                                          │
┌─────────────────────────────────────────┐                   │
│ Core 存储区: active_{0,1}.mmap +        │                   │
│ segments/p{0,1,2}_*.zts (75%+ 盘空间保底)│                   │
└──────────────────┬──────────────────────┘                   │
                   └────────────────────┬─────────────────────┘
                                        ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│ MmapStore (共享 boot_id / event_seq / boot_ledger / evicted_tombstones)      │
│ • 先判 BE 25% 子配额(含已租+active+tmp) -> 再判全局配额(BE->Normal->Urgent)  │
│ • 信封按选中分段按需打包 table_dict 子集（绝不携带无关 RTC 表名）              │
│ • 严格保留 Boot 级 Tail Barrier；单域租约禁止 Core 与 BE 混包                 │
└──────────────────────────────────────┬───────────────────────────────────────┘
                                       ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│ SmartScheduler (1–4 路并发 + EWMA RTT + 域绑定 Reservation)                   │
│ • Core 严格优先；BE 全局 <= 1 槽(含 reserved+in_flight+completing) & <=128KB │
│ • CellularSlow / LowPowerMode / Background 自动暂停 BE，绝不抢占短窗口        │
└──────────────────────────────────────────────────────────────────────────────┘
```

---

## 四、先决基础修复与并发安全模型（P0-1 / P0-2 / P0-3 / P0-4 / P0-5）

### 4.1 修复现有 `purge_all()` ↔ `sealer` 锁等待环（P0-1）

在接入高频 `BestEffort` 之前，必须先消除 `crates/zerotrack-store-mmap/src/store.rs:1409, 2063` 现有的双线程死锁环：
- **原死锁路径**：`purge_all()` 持 `io_lock` 等待第二个封段任务 B 的 `seal_done`，而唯一 sealer 线程在完成任务 A 的 `persist_meta_unlocked()` 时阻塞在 `io_lock`，永远无法去取任务 B。
- **修正协议**：
  1. 在 `StoreInner` 增加 `seal_admission_closed: bool` 与 `sealer_post_work_active: bool`（sealer 退出 `inner` 执行 `persist_meta_unlocked` / `finish_quota_evictions_unlocked` 前置 `true`，完成后在 `inner` 下清 `false` 并 `seal_done.notify_all()`）。
  2. `purge_all()` 严格分两阶段执行：
     - **阶段 A（不持有 `io_lock`）**：获取 `inner` 锁，置 `seal_admission_closed = true`，循环 `while g.sealing_buf_idx.is_some() || g.pending_seal_job.is_some() || g.sealer_post_work_active { seal_done.wait(&mut g); }`，释放 `inner`。
     - **阶段 B（统一锁序 `io_lock → inner`）**：获取 `io_lock`，再获取 `inner`，复核仍处于关闭准入态后执行全量清理、递增代次并清除 `seal_admission_closed = false`。
  3. 同步要求：`purge_all` 传播 `.zts` / `segments_be` 删除失败错误（不再静默 `let _ = fs::remove_file(...)`），并对残留文件记录 tombstone 防止重启回流。

### 4.2 `ZtRealtimeProducerHandle` 独立所有权与停机协议（P0-2）

为彻底消除原始指针 UAF 及 `drain_thread` 与 `ZeroTrackCore` 间的循环引用，**把生产侧共享状态与 `ZeroTrackCore` 物理拆分**：

```rust
pub struct RealtimeProducerState {
    /// 单原子控制字：bit 0 = open_and_consent (1=允许入队, 0=关闭或无授权)，bits 1..63 = session_epoch
    control_word: CachePadded<AtomicU64>,
    /// 独立关闭标记（区别于临时 consent=false，Drop 后永久置 1，使残留 handle 明确返回 Closed）
    closed: AtomicBool,
    ring: RealtimeRing,
    /// 启动/注册期追加的只读 table_id -> index 查找（供预注册校验）
    registered_tables: ArcSwap<RealtimeTableRegistry>,
}
```

- **零循环引用**：`ZeroTrackCore` 持有 `Arc<RealtimeProducerState>` + `Option<JoinHandle<()>>`；`drain_thread` 仅持有 `Weak`/独立 `Arc<RealtimeDrainContext>`（包含 `Arc<RealtimeProducerState>`、`Arc<StoreShared>` 等，**不强持有负责 `join` 它的 `ZeroTrackCore` 外壳**）。
- **句柄签发来源统一**：
  - **纯 C (`bindings/zerotrack-c`)**：从有效 `ZtHandle*` 签发 `zt_handle_acquire_realtime(const ZtHandle* h) -> *mut ZtRealtimeProducerHandle`（内部 `Arc::into_raw(Arc::clone(&producer_state))`）。
  - **UniFFI (`bindings/zerotrack-uniffi`)**：在现有 `FAST_HANDLES` 锁内签发同类 `*mut ZtRealtimeProducerHandle`（控制线程初始化时调用一次，热路径不再触碰 `FAST_HANDLES` 的 `RwLock`！）。
  - **Swift / Kotlin**：用具备 `deinit` / `Closeable` 的 RAII 类 `ZeroTrackRealtimeHandle` 托管原生指针，并在头文件与注释中明确要求：向底层 C++ RTC 引擎透传裸指针时，必须按以下**四步停机契约**执行：
    1. 控制线程调用 `zt_realtime_close_admission`（或 `ZeroTrack.shutdown()`），此后在途/后续回调立即返回 `Closed`；
    2. 从 RTC 引擎摘除日志回调注册；
    3. 等待 RTC 引擎确认最后一个音视频回调线程已退出回调体（引擎侧栅栏）；
    4. 控制线程调用 `zt_realtime_handle_release(ptr)` 释放最后一个 `Arc` 引用。
- **析构安全**：`ZeroTrackCore::drop()` 先将 `closed = true` & 清空 `control_word` bit 0 → `unpark()` 并 `join()` `drain_thread`；任何尚未 release 的外部 handle 调用 `try_push` 时首先读 `closed` 返回 `Closed`（绝不出现“返回 `Enqueued` 却已无消费者”的假成功）。

### 4.3 `session_control_lock` 与单原子控制字（P0-3）

彻底消除 `purge_all`、`set_user_id`、`set_consent` 与 `drain` 之间的串户与回灌窗口：
1. **单一控制锁**：`ZeroTrackCore` 引入 `session_control_lock: Mutex<()>`，严格串行化 `purge_all()`、`set_user_id()`、`set_consent()`（同时消除两个并发 `purge_all()` 由先退出的 `PurgeGuard` 提前重开调度的竞态！）。
2. **单原子控制字 `control_word: AtomicU64`**：
   - `bit 0`：`1` = `open && consent && !purging`；`0` = 禁止入队。
   - `bits 1..63`：单调递增的 `session_epoch: u64`（初始 `1`）。
   - **Producer 一次 `control_word.load(Ordering::Acquire)` 原子拿到 `(allowed, session_epoch)`**——不可能读到旧代 `consent=true` 配新代 `session_epoch`！
3. **`set_user_id(A → B)` 零串户保证**：
   - `set_user_id(new_uid)` 在 `session_control_lock` 下递增 `session_epoch`（`E → E+1`），将 `(E+1 → new_uid)` 写入只增有限历史表 `epoch_user_table`（环形保留最近 16 代映射，配合 `ArcSwap<String>` 供主通道读取），再原子更新 `control_word`。
   - 后台 drain 线程每条记录按其入队时携带的 **`item.session_epoch` 查 `epoch_user_table` 归属给原始用户 `A`**，绝不把 `A` 的日志写到 `B` 名下！
4. **`purge_all()` 严格代次屏障**：
   - 在 `session_control_lock` 下：先清 `control_word` bit 0 暂停实时准入、升高 `min_valid_epoch = current_epoch + 1` → 等待全部已登记 `active_ops`（覆盖普通 `track()`、`drain` 整批提交与 summary、`dispatch`、`outcome`）归零 → 执行 `store.purge_all()`（含 `segments_be/` 与 `active_be_*.mmap`）→ 写入新 `session_epoch` 并重开准入。
   - **禁止控制线程直接清理或重置 Ring 槽位**；由 drain 线程自然弹出并丢弃所有 `item.session_epoch < min_valid_epoch` 的陈旧槽位。

### 4.4 64 位票号防 ABA、Rust `UnsafeCell` 内存安全与 `HeadNotReady` 隔离（P0-4 / P0-5 / P1-1）

1. **全平台 64 位无回绕票号（P0-4）**：
   - `head`、`tail` 与每槽 `seq` 统一使用 **`AtomicU64`**（而非 `usize`）。
   - 在 `aarch64`（iOS / Android arm64 / macOS）、`x86_64`（Linux / macOS）及 `armeabi-v7a`（Android ARMv7，支持 `LDREXD/STREXD`）均提供原生无锁 `AtomicU64`（`#[cfg(target_has_atomic = "64")]`）。按 50,000 eps 计算，64 位票号需 **1,170 万年**才回绕，彻底消灭 32 位跨圈 ABA 风险。
   - 对不支持原生 64 位原子的特殊目标，编译期/启动期直接返回 `CoreError::UnsupportedPlatform`（或仅开放单生产者 SPSC 模式）。
2. **`UnsafeCell` 最小不安全封装与 Stacked Borrows 证明（P0-5）**：
   - 全部 `unsafe` 封装在私有 `struct RingBufferStorage` 中，并严格遵守：
     - **零整块 `&mut [u8]` 借用**：`payload_slab: Box<[UnsafeCell<u8>]>` 永远通过 `UnsafeCell::raw_get` / 基址指针偏移 `base.add(idx * max_payload_bytes)` 仅操作当前已独占的 `[idx * max_payload .. +len]` 切片，绝不构造覆盖整块 slab 的 `&mut [u8]`。
     - **两条完整 Happens-Before 边**：
       - Producer 写完槽元数据与 payload → `slot.seq.store(pos + 1, Ordering::Release)` → Consumer `slot.seq.load(Ordering::Acquire)` 观察到 `pos + 1` 后读取；
       - Consumer 将槽元数据与 payload **完整拷贝至自有缓冲** → `slot.seq.store(pos + capacity, Ordering::Release)` → 下一代 Producer `slot.seq.load(Ordering::Acquire)` 观察到 `pos + capacity` 后覆写。
       - **严禁任何引用/切片逃逸出槽位生命周期**；Consumer 归还槽位前不得持有指向 slab 的借用。
     - **认领后零 panic 保证**：参数长度校验、UTF-8 校验、表名哈希、句柄状态检查**100% 在 `head.CAS` 之前完成**；一旦 `head.CAS` 成功，到 `slot.seq.store(pos + 1, Release)` 之间仅执行不可失败的标量写与 `ptr::copy_nonoverlapping`。
     - **类型级单消费者**：`RealtimeConsumer` 不实现 `Clone` / `Copy`，仅由 `drain_thread` 独占持有。
3. **生产者抢占空洞（`HeadNotReady`）与音频隔离选项（P1-1）**：
   - 消费者区分两种非就绪状态：`Empty`（`head == tail`，休眠 `drain_idle_interval_ms = 50 ms`）与 `HeadNotReady`（`head > tail` 但 `slot[tail & mask].seq != tail + 1`，即某生产者刚赢 CAS 被 OS 抢占，消费者立即结束本批并在 `drain_active_interval_ms = 10 ms` 后重试，**严禁超时抢占或强行重置仍有 owner 的槽**）。
   - **可选按引擎通道隔离（SPSC 子环）**：若业务要求**音频线程绝对不能因视频线程被抢占而连带遇满队列**，配置支持 `lane_count: usize`（默认 `1` 共享 MPSC；可设为 `2..=4` 将音频/视频/网络绑定到各自独立的 SPSC 通道，均分 `4 MiB` 总预算，后台 drain 线程公平 Round-Robin 排空！）。
   - **高水位采样去争抢（P2-1）**：`high_watermark` 仅由单消费者在每次 drain 入口读取 `head.load(Relaxed).saturating_sub(tail)` 更新，彻底消除生产者热路径上的共享原子写争抢。

---

## 五、`Priority::BestEffort`（优先级 3）物理隔离、两级配额与调度设计

### 5.1 协议层、物理隔离与旧版回滚安全（P0-6 / P0-7 / P0-8 / P0-9）

1. **枚举与常量统一（P0-6）**：
   - `crates/zerotrack-proto/src/types.rs` 定义：
     ```rust
     #[repr(u8)]
     pub enum Priority { Critical = 0, Urgent = 1, Normal = 2, BestEffort = 3 }
     impl Priority {
         pub const COUNT: usize = 4;
         pub const ALL_VALUES: [Self; 4] = [Self::Critical, Self::Urgent, Self::Normal, Self::BestEffort];
     }
     ```
   - `PriorityMask`: `ALL = 0b0000_1111`、`CORE_ONLY = 0b0000_0111`、`BEST_EFFORT_ONLY = 0b0000_1000`。
   - **封段守恒强校验**：同步封段（`store.rs:858`）、异步准备（`store.rs:1219`）、异步 worker（`store.rs:1300`）全部改为遍历 `Priority::ALL_VALUES`，并在封段提交前断言 **`input_frame_count == sum(output_segment_event_counts)`**，缺桶或异常一律报错并保留源 mmap，绝不静默丢帧。
2. **物理隔离存储区防 SDK 回滚丢失 Core 帧（P0-6 核心方案）**：
   - `Core`（`Critical / Urgent / Normal`）继续写入原有 `active_{0,1}.mmap` 与 `segments/p{0,1,2}_*.zts`。
   - `BestEffort` 写入**独立的 `active_be_{0,1}.mmap`（默认容量 `256 KiB`，仅在 `RealtimeConfig.enabled` 或存在历史 `active_be_*.mmap` 时打开）与独立的 `segments_be/p3_*.zts`**！
   - **三重收益**：
     1. **SDK 回滚 100% 免疫**：若 App 从 v1.4 回滚到 v1.3，旧版只扫描 `active_{0,1}.mmap` 与 `segments/`，永远不会碰到 `priority = 3` 帧，绝不会在 `scan_valid_frames()` 提前 `break` 导致后续 `Critical` 帧连带丢失！
     2. **Core `active.mmap` 零背压**：RTC 高频写入永远不会打满 Core 的 `active_{0,1}.mmap` 或逼迫 Core 业务线程等 `sealer`。
     3. **子配额与清理彻底解耦**：`segments_be/` 独立统计与管理。
3. **保留 Boot 级 Tail Barrier + 64B Snapshot v1 精确对账（P0-7）**：
   - **保留 Boot 级 Tail Barrier，不按优先级豁免最终尾段**（杜绝高 `snapshot_rev` 永久残留 `pending = 1` 假 `BACKLOG` 的反例）。
   - 64 字节 `ClientStatusSnapshot` v1 内部先对 4 个优先级完整累加 `active + sealing + failed_seal + all_sealed`，扣除本批租用的 4 类条数，再将 **`pending[2] + pending[3]` 折叠写入 `pending_normal`**。
   - **ClickHouse 0 DDL 迁移**：`zt_events.priority` (`UInt8`) 原生落库 `3`，`v_user_upload_health` 公式零改动。
   - **验收口径升级**：测试除检查 `unexplained_delta` 外，必须在真实 ClickHouse / Sink 断言**有符号差值 `client_max_seq - unique_received - final_pending - explicit_dropped == 0`、`final_pending == 0` 与精确唯一 `event_seq` 集合**。
4. **跨崩溃幂等配额淘汰与高水位保护（P0-8）**：
   - 新增持久化 `evicted_tombstones.bin`（走同一 `io_lock` 原子写）：配额淘汰时先将 `(boot_id, segment_id, event_count, reason)` 与更新后的 `boot_ledger.bin` 一并落盘，再 `fs::remove_file`；仅在 `unlink` 成功后清除对应 tombstone。重启扫描 `segments/` 与 `segments_be/` 时，命中 tombstone 的 `.zts` 直接补删且不重新索引、不重复累加 `dropped_quota`！
   - **ACK 高水位不回退**：`ack_segments` 在删除某 Boot 最后一个承载当前最高 `max_seq` 的 `.zts` 前，先持久化 `boot_ledger.bin` 再 `unlink`。
   - **明确 `dropped_quota: u32` 溢出保护（P2-2）**：单 Boot 累计 `dropped_quota` 接近 `u32::MAX / 2`（约 21 亿条）时触发可控软换 Boot（生成新 `boot_id`），彻底消除长期离线 24.86 天后的 `u32` 饱和。
5. **按需信封表字典与 FNV-1a 防冲突（P0-9 / P1-9）**：
   - **实时表基数硬上限**：实时通道最多允许注册/使用 **`128` 个不同表名**（总字节 `<= 8 KiB`），超限拒绝并计入 `dropped_invalid_arg`（动态 roomId/traceId 一律进 `payload`，严禁拼进 `table_name`）。
   - **按段裁剪信封字典**：`SegmentEntry` 在封段/启动索引时记录该段实际引用的 `table_ids: Vec<TableId>`；构造 `BatchEnvelope` 时仅编码本批选中分段涉及的 `TableDictEntry` 子集，确保核心 `Critical` 支付包绝不携带任何无关 RTC 表名！
   - **`413` 精准归因**：拆分固定头 + token + 裁剪后字典长度与分段体长度，不再误将字典/token 体积归咎于单 chunk 超限而隔离健康 Core 段。
   - **修复客户端注册顺序 & 服务端跨安装 FNV 冲突**：客户端 `register_table` 改为**持久化 `table_dict.bin` 成功后才写入内存缓存**；`zt-ingest` 解析事件表名时**优先查本信封自带的已校验字典**，杜绝不同安装间 FNV-1a 碰撞（如 `costarring` vs `liquid`）引发的全局表名互换！

### 5.2 `append_batch` 逐条前缀提交与两级配额（P1-2 / P1-3）

1. **`MmapStore::append_batch_best_effort(...)` 明确契约（P1-2）**：
   - 返回 `BatchAppendReport { committed_count: usize, dropped_quota_or_busy: usize, first_error: Option<StorageError> }`，严格区分**已提交前缀**与**未提交尾部**（绝不整批重试导致前缀重复分配 `event_seq`）。
   - **短持锁与让出保护**：`BestEffort` 写入独立 `active_be_*.mmap`；若 `active_be` 双缓冲正忙于封段（`be_sealing_buf_idx.is_some()`）或 BE 子配额无法继续腾出空间，**在分配 `event_seq` 之前直接丢弃剩余条目并计入 `dropped_store_busy_or_quota`**，绝不反压主通道锁！
   - 同步修复现有 `failed_seal_priority_*` 计数在重封成功后精确清零，杜绝永久 phantom pending。
2. **两级磁盘配额先判子配额（P1-3）**：
   - `max_best_effort_disk_bytes` 默认 `max_disk_bytes / 4`（`5 MiB / 20 MiB`，钳制在 `[512 KiB, max_disk_bytes / 2]`）。
   - **计算口径完整**：BE 占用 = `be_sealed_bytes (含已租) + be_active_bytes + be_tmp_reserve`。
   - **执行顺序修正**：在 `plan_quota_evictions_locked` 中，**先独立检查 `be_total > max_best_effort_disk_bytes` 并淘汰最旧未租用 `BestEffort` 段**（绝不被全局 `total <= max_total_bytes` 提前短路！）；若全为已租用导致无法腾出空间，通知 drain 暂缓 BE 入盘；随后再检查全局 `total > max_total_bytes`，按 **`BestEffort → Normal → Urgent`** 淘汰，Phase 2 保持现有 Critical 硬顶公式 **`max_total_bytes + max(max_total_bytes / 4, 256 KiB)`**。
   - 远程缩容、启动恢复、lease 释放/过期后均触发一次子配额与全局配额复核。

### 5.3 `SmartScheduler` 带宽严格让路、单槽边界与平台唤醒（P1-4 / P1-5 / P1-6）

1. **无歧义的调度契约（P1-4）**：
   - **Core 严格优先**：先评估 `p0 (Critical) / p1 (Urgent) / p2 (Normal)` → `core_eligible_bits`。只要 `core_eligible_bits != 0`，立即仅派发 Core（`eligible = PriorityMask(core_eligible_bits)`）。
   - **冷启动单槽（`cwnd == 1`）不饿死**：当且仅当 **全部 Core 优先级均为空**（`p0/p1/p2` 均无 active 且无 unleased）且环境允许时，即使 `cwnd == 1` 也允许派发 1 槽 `BestEffort`（保证纯 RTC 客户端能正常发送并扩窗）。
   - **多槽留白与单槽硬顶**：`BestEffort` 在途槽位（**合计 `reserved + in_flight + completing` 全部计入**）严格 **`<= 1`**，且单包真实编码上限 **`<= best_effort_max_envelope_bytes`（默认 `128 KiB`）**。
   - **明确模式与防饿死**：
     - 若 `p0` 或 `p1` 有任何待发数据（即使在 debounce 窗口内），**绝对禁止派发 `BestEffort`**；
     - 仅当 `p0/p1` 均为空、仅剩 `p2 (Normal)` 持续占满时，才允许触发 `best_effort_max_starve_ms`（默认 `300,000 ms`，记录**首次满足发送条件的时间戳 `be_first_eligible_at_ms`**，新 BE 事件到达绝不重置计时！），在满足网络/生命周期/预算下给 BE 1 次机会服务。
   - **网络与后台退避**：`CellularSlow`、`low_power_mode == true`、`AppLifecycle::Background / Terminating` 或 `wifi_only_best_effort && !Wifi/Ethernet` 下暂停 `BestEffort` 派发；`background_flush_pending` **仅在全部 Core (`p0..=p2`) 排空后才清除**。
2. **域绑定 Reservation 与 `commit_dispatch` 二次复核（P1-5）**：
   - 在同一 `scheduler.lock()` 内给 `DispatchReservation` / `InFlightBatch` 显式标记 `domain: DispatchDomain (Core | BestEffort)`。
   - `commit_dispatch` 复核：① 当前生命周期/网络是否仍允许该域（防止前台预留期间切后台或开低电模式后仍发送 BE）；② 编码后的**实际 wire 字节**是否超过域预算（BE `<= 128 KiB`）；不满足则通过既有 `ReservationGuard` 干净 NACK 释放租约。
   - `MmapStore::lease_next_batch_with_options` 内部也强制单域隔离：即使外部直接传 `PriorityMask::ALL`，也按先 Core 后 BE 仅租出单一域，绝不混包。
3. **移动端合并唤醒与防空转（P1-6）**：
   - **解决永久睡眠**：在 `ZeroTrackCore` 上提供可选轻量回调 `on_dispatchable_wake: Arc<dyn Fn() + Send + Sync>`，**仅由非 RTC 的后台 `drain_thread` 在可调度工作从无到有或 deadline 提前时合并触发一次**，唤醒休眠在 `NSCondition` / `Condition` 上的 Swift / Kotlin 上传驱动！
   - **解决后台仅剩 BE 时空转**：在 FFI 暴露区分语义的只读状态：
     - `has_dispatchable_work() -> bool`（综合当前 env/network/lifecycle 判定是否有真正可发工作，替换原先盲目用 `pendingBytes() > 0` 判断是否跳过 Idle 等待！）
     - `core_pending_bytes() -> u64`（供 Android WorkManager / iOS 后台任务判定“Core 后台排空已完成”，避免因仅剩被策略暂停的 BE 而空转耗尽后台配额！）

### 5.4 灰度发布、Core 入口护栏与签名配置契约（P1-7 / P1-8 / P1-11）

1. **Core 入口严限 `0..=2`（P1-7）**：
   - `bindings/zerotrack-c` 的 `zt_track` 与 `bindings/zerotrack-uniffi` 的 `zt_fast_track_c` / `nativeTrack` 明确只接受 `0=Critical, 1=Urgent, 2=Normal`，传入 `3` 或其他非法值直接返回错误（不再将 `3` 静默接入 Core 或映射为 `Normal`），确保所有 `BestEffort` 流量 100% 经过实时准入与限流。
2. **全端点验证式服务端先行发布（P1-7）**：
   - 上线前先滚动升级全部主/备/动态配置端点上的 `zt-ingest`（并验证提交一条真实 `priority = 3` 测试批次返回 `200` 且落库 ClickHouse），再开启客户端 `RealtimeConfig.enabled`；回滚窗口内保持 `zt-ingest` 对 `priority = 3` 的解码兼容。
3. **签名配置 JCS 向前兼容与熔断语义（P1-8）**：
   - `SignedConfigPayload` 新增可选字段均加 `#[serde(default, skip_serializing_if = "Option::is_none")]`（如 `realtime_kill_switch: Option<u8>`、`best_effort_interval_ms: Option<u64>`、`wifi_only_best_effort: Option<bool>`）。
   - **新旧兼容规则**：所有被新客户端采纳的新字段在非 `None` 时**必须显式写入 `canonical_jcs_config_payload`** 参与 Ed25519 验签；对老客户端下发时保持新字段为 `None` 以产生完全一致的旧 JCS 签名字节。
   - **熔断分级语义**：`0 = 正常`、`1 = 停止上传 BE（仅本地子配额循环）`、`2 = 停止入盘并丢弃 Ring`、`3 = 关闭实时入队（`try_push` 返回 `Closed/Disabled`）`；同步在 `tools/zt-ingest/src/main.rs` 补齐签名配置加载入口。
4. **同步入队状态 vs 异步排空结局分离与 `drop_summary` 安全门（P1-11）**：
   - 同步 `try_push` 返回枚举严格不含 `DroppedRateLimited`（限流发生在异步 drain）：
     - `0 = Enqueued`, `1 = DroppedRingFull`, `2 = DroppedOversize`, `3 = DroppedContended`, `4 = DroppedConsentDisabled`, `5 = DroppedInvalidArg`, `6 = Closed`, `7 = NotEnabled`。
   - 异步 `RealtimeStats` 独立记录 `dropped_rate_limited`、`dropped_filtered`、`dropped_invalid_table_id`、`dropped_store_err`。
   - `_zt_realtime_drop_summary` 写入严格走同一 `consent + session_epoch + ActiveOpGuard` 内部路径：**`consent=false` 期间绝不写盘**；summary 自身失败绝不写回同一组丢弃计数器（采用指数退避），**仅在落盘成功后才推进汇总游标**，`purge_all` 时重置汇总游标。

---

## 六、全端 API、纯 C ABI 与资源预算校验（P1-9 / P1-10 / P2-1 / P2-2）

### 6.1 配置资源预算 `checked` 校验（P2-1）

`RealtimeConfig::validate()` 启动时强制校验（失败返回 `CoreError::InvalidConfig`）：
- `ring_slots` 必须为 2 的幂次且在 `64..=16_384`（默认 `1,024`）；
- `max_payload_bytes` 在 `256..=16_384`（默认 `4,096 = 4 KiB`）；
- **总 payload slab 硬预算**：`ring_slots.checked_mul(max_payload_bytes) <= 16 MiB`（默认 `4 MiB`），防止误配 `16,384 × 16 KiB = 256 MiB` OOM；
- `max_cas_retries` 在 `1..=32`（默认 `8`）；`drain_batch_size` 在 `1..=ring_slots / 2`（默认 `128`）；`drain_active_interval_ms >= 2`、`drain_idle_interval_ms >= drain_active_interval_ms`；
- 令牌桶若开启字节限流（`max_bytes_per_sec > 0`），其 `byte_burst` 必须 `>= max_payload_bytes`（否则大条合法实时日志永远拿不到令牌！）。

### 6.2 纯 C ABI（Tier-1 硬实时入口）

```c
// 句柄生命周期（控制线程调用）
typedef struct ZtRealtimeProducerHandle ZtRealtimeProducerHandle;
ZtRealtimeProducerHandle* zt_handle_acquire_realtime(const ZtHandle* handle);       // 纯 C
ZtRealtimeProducerHandle* zt_uniffi_acquire_realtime(uint64_t fast_handle_id);      // UniFFI 宿主
void zt_realtime_close_admission(const ZtRealtimeProducerHandle* rt);               // 停机 Step 1
void zt_realtime_handle_release(ZtRealtimeProducerHandle* rt);                      // 停机 Step 4

// 预注册表名（状态码 + out_table_id，避免合法 FNV 哈希值 0 充当错误哨兵！）
// 返回: 0=OK, <0=错误码 (超长/表基数超128/哈希冲突/持久化失败)
int32_t zt_register_realtime_table_c(
    const ZtHandle* handle,
    const uint8_t* table_ptr,
    size_t table_len,
    uint32_t* out_table_id
);

// Tier-1 硬实时热路径（严格有界无锁、零堆分配、零系统调用）
// timestamp_ms: 必须为 Unix epoch 毫秒（严禁传单调 uptime!）；传 0 表示由后台 drain 线程
//               按排空时刻补填 Unix 毫秒时间戳（避免在实时线程触发时钟 syscall）
int32_t zt_track_realtime_handle_id_c(
    const ZtRealtimeProducerHandle* rt,
    uint32_t table_id,
    const uint8_t* payload_ptr,
    size_t payload_len,
    int64_t timestamp_ms
);

// 便捷热路径（直接传表名，仍无锁零分配；表基数检查在 drain 端）
int32_t zt_track_realtime_handle_c(
    const ZtRealtimeProducerHandle* rt,
    const uint8_t* table_ptr,
    size_t table_len,
    const uint8_t* payload_ptr,
    size_t payload_len,
    int64_t timestamp_ms
);

// 版本化可扩充统计结构体（P2-2）
typedef struct ZtRealtimeStatsC {
    uint32_t struct_size;           // 调用方填入 sizeof(ZtRealtimeStatsC)
    uint32_t version;               // 1
    uint64_t enqueued;
    uint64_t drained_committed;
    uint64_t dropped_ring_full;
    uint64_t dropped_oversize;
    uint64_t dropped_contended;
    uint64_t dropped_consent_disabled;
    uint64_t dropped_closed;
    uint64_t dropped_invalid_arg;
    uint64_t dropped_rate_limited;
    uint64_t dropped_filtered;
    uint64_t dropped_store_err;
    uint32_t ring_capacity;
    uint32_t high_watermark;
} ZtRealtimeStatsC;

int32_t zt_realtime_stats_c(const ZtRealtimeProducerHandle* rt, ZtRealtimeStatsC* out_stats);
```

### 6.3 Swift / Kotlin 托管便捷接口（Tier-2）

- **Swift (`ZeroTrack.swift`)**：提供 RAII 类 `ZeroTrackRealtimeHandle`（暴露 `rawPointer` 供 C++ RTC 引擎按停机四步曲使用）及 `trackRealtime(tableId:bytes:timestampMs:)`；不走 `wakeThrottleLock`，由后台 drain 合并唤醒驱动。
- **Android (`ZeroTrack.kt` + `ZeroTrackJni`)**：提供 `Closeable` 的 `ZeroTrackRealtimeHandle`（暴露 `nativePtr(): Long` 供 C++ RTC JNI 层直调 Tier-1）；Kotlin 便捷 `trackRealtime(tableId, byteArray)` 在 Direct JNI 层按配置 `max_payload_bytes`（最高 `16 KiB`）校验长度并仅在 `<= 4 KiB` 走栈缓冲、超 `4 KiB` 受控缓冲，不触碰 `driverInIdle`。

---

## 七、确定性验证与多维度验收矩阵（P2-3）

### 7.1 四组核心正确性用例（全部纳入自动化回归）
1. **Ring 并发与内存模型**：
   - **Loom 交错模型测试**：显式模拟“Producer 读 `seq` 后挂起→跨圈→CAS”窄票号反例、认领后挂起触发 `HeadNotReady`、停机四步曲与 `release` 交错。
   - **Miri UB 检查**：在 `zerotrack-core` Ring 模块运行 Miri，验证 `UnsafeCell` 原始指针切片 0 Stacked Borrows 违规。
2. **存储、死锁、配额与回滚验证**：
   - **双封段任务 + 三时序闸门测试**：验证 `purge_all`、`sealer`、`Drop` 在连续任务 A/B 交错下 0 死锁。
   - **`append_batch` 前缀失败与子配额测试**：批中途模拟冲突/ENOSPC 验证前缀不重分配 seq；验证 25% BE 子配额在全局未满时先触发、含已租字节准入阻断、`Normal/Critical` 0 淘汰。
   - **崩溃幂等与真实旧版二进制回滚测试**：注入 `ledger` 落盘后 `unlink` 前崩溃验证 tombstone 幂等补删；用真实 v1.3 二进制打开 v1.4 写入混合 `Core + BE` 的目录，验证 `active_{0,1}.mmap` 中全部 `Critical` 帧 100% 恢复。
3. **调度器与移动端唤醒验证**：
   - 单槽冷启动、四槽并发下 BE `<= 1` 槽且单包 `<= 128 KiB`、预留中切后台/低电二次复核 NACK、仅 BE 积压时 `has_dispatchable_work` 与后台排空不空转、空库首批 BE 能通过非 RTC drain 合并唤醒休眠 driver。
4. **真实 ClickHouse 端到端对账**：
   - 覆盖两批 ACK 倒序、尾段淘汰、ACK 丢失重租、大量不同 RTC 表名后发单条 `Critical`（0 413 误隔离）、跨安装 FNV 冲突表名不串表；在真实 ClickHouse 上同时断言**有符号差值 == 0、`final pending == 0`、唯一 `event_seq` 集合完整、`priority == 3` 精确落库**。

### 7.2 真机实时延迟专项压测
- **覆盖矩阵**：ARM64（iPhone 13 Pro Max / Mac Studio / Android arm64）+ x86_64（Linux）+ ARMv7（Android 32-bit）；分档测试 `64 B / 4 KiB / 16 KiB`、冷/热页、成功入队/满队列丢弃，同步记录**回调墙钟耗时与线程 CPU 运行时间**，并叠加后台 4 线程 1,600 eps `fsync` 磁盘压力。
- **验收红线（Tier-1 纯 C 入口）**：`p50 < 1 µs`、`p99 < 5 µs`、`max < 100 µs`、**`> 1 ms` 调用次数严格为 `0`**。

---

## 八、分阶段实施顺序（严格按依赖与风险收敛排序）

| 阶段 | 核心内容 | 对应文件 |
| :---: | :--- | :--- |
| **Phase 1** | **基础存储安全加固**：修复 `purge_all` ↔ `sealer` `io_lock` 死锁环（P0-1）；落地 `evicted_tombstones` 崩溃幂等淘汰与 ACK 高水位持久化（P0-8）；修复 `register_table` 持久化顺序与按段裁剪信封字典（P0-9 / P1-9）；修复 `failed_seal_priority_*` 清理 | `crates/zerotrack-store-mmap`, `crates/zerotrack-core/src/tracker.rs`, `tools/zt-ingest/src/server.rs` |
| **Phase 2** | **实时通道核心与无锁内存模型**：实现 `RealtimeConfig` 预算校验、`RealtimeProducerState`（64 位票号 `AtomicU64` + 4 MiB 连续 slab + `RingBufferStorage` + 单原子 `control_word` + `session_control_lock` + 可选 SPSC lanes）与后台低优先级 `drain_thread` + 令牌桶 + 受控 `_zt_realtime_drop_summary`，通过 Loom + Miri | `crates/zerotrack-core/src/{realtime.rs, tracker.rs, config.rs}` |
| **Phase 3** | **`Priority::BestEffort` 全栈隔离与调度**：扩展 `Priority::BestEffort = 3` 与 `ALL_VALUES` 守恒封段；物理隔离 `active_be_*.mmap` 与 `segments_be/`；实现 `append_batch_best_effort` 与两级磁盘配额；接入 `SmartScheduler` 域绑定 Reservation、带宽严格让路、单槽/128KB 硬顶与防饿死契约；补齐 `zt-ingest` 签名配置加载与 `p3` 全端点验证 | `crates/zerotrack-proto`, `crates/zerotrack-store-mmap`, `crates/zerotrack-core/src/scheduler.rs`, `tools/zt-ingest` |
| **Phase 4** | **全端纯 C ABI / 平台唤醒与真机验收**：暴露 `ZtRealtimeProducerHandle*`、预注册表名、Tier-1 C 接口与版本化 stats；Swift/Kotlin 接入 `has_dispatchable_work` / `core_pending_bytes` 与非 RTC 合并唤醒；Core 入口严限 `0..=2`；跑完四组正确性回归 + 真机 RTC 0 阻塞专项压测 | `bindings/{zerotrack-c, zerotrack-uniffi}`, `sdks/{apple, android}` |
