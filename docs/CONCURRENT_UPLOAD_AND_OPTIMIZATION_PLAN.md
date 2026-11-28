# ZeroTrack 并发上传窗口与全栈性能优化方案（v1.2 — 已吸收 codex-p 全部 P0/P1/P2 评审修订）

> **文档状态**：定稿实施规范（v1.2，已完整吸收 [CONCURRENT_UPLOAD_PLAN_CODEX_REVIEW.md](./CONCURRENT_UPLOAD_PLAN_CODEX_REVIEW.md) 全部 6 项 P0、11 项 P1 及 6 项 P2 审查意见）  
> **适用范围**：`zerotrack-proto`、`zerotrack-store-mmap`、`zerotrack-core`、`zerotrack-uniffi`、`zerotrack-c`、`zt-ingest`、Apple SDK (`ZeroTrack.swift`)、Android SDK (`ZeroTrack.kt`)、Rust/Linux 传输壳、ClickHouse 双活存储层  
> **前置基线**：`soak_reports/soak_24h_apk_20261127/FINAL_4PLATFORM_SUMMARY.md`（10.5 小时 4 平台 + 跨洋双活集群高强度混沌压测）

---

## 修订摘要（v1.1 → v1.2 对照表）

| 评审编号 | 核心修订内容 |
| :---: | :--- |
| **P0-1** | 槽位预留升级为带 `reservation_id / purge_epoch / reserved_bytes / deadline_ms` 的 **`Reservation` 守卫**；Store `lease_next_batch` 保证“返回租约或完整撤销”；构造失败（含 `persist_meta`/`read_segment`/`encode_envelope`/预拆重选 `None`）条件 NACK 不留孤儿租约；修复 `Offline (0)` 被 `.max(1)` 误抬回 `1`；登记前复核 consent / pause / auth / 真实剩余 TTL |
| **P0-2** | 建立 `Reserved → Leased → InFlight → Completing → Done/Expired` 单一裁决生命周期；完成与过期互斥；Store 返回 `Applied / Stale` 语义；`purge_all` 先在协调层关闭派发并升 `purge_epoch` 屏障，待旧构造/完成越过后再清 Store，旧 guard 按 `reservation_id` 自删不干扰新一代 |
| **P0-3** | 修复 `zt-ingest` L1 去重与 singleflight 吞掉同摘要新 `snapshot_rev` 的反例：L1 缓存记录 `DedupKey -> committed_snapshot_rev`，仅当 `incoming_rev <= committed_rev` 时快路径返回 `200`，否则将新快照持久化后再确认 |
| **P0-4** | 精确界定 `unexplained_delta` 的前提与边界（区分单副本复制滞后暂态与追平终态、明确 ACK 丢失后淘汰的计数语义、明确含显式淘汰的排空 Boot 正确终态为 `EXPLICIT_DROP` 而非 `HEALTHY`） |
| **P0-5** | 统一 `meta.bin` 与 `boot_ledger.bin` 为单条 `io_lock` 串行提交通道，消除锁内/锁外竞争同一 `.tmp_*` 文件；账本持久化失败绝不删除/隔离分段；修复 `boot_ledger.bin` reader `512` 条截断 Bug；使用 `dirty_generation / persisted_generation` 替代简单 `bool` |
| **P0-6** | 按 `migrations/clickhouse/002_replicated.sql` 真实 14 列 `zt_events` 与 `zt_ingest_batches → mv_ingest_to_events → zt_events` 链路重写 OPT-3 在线迁移与回滚 SOP（独立日表 + 双机房独立增量 MV 双写 + 显式列单 shard 回填 + 视图切换） |
| **P1** | `endpoint_epoch + failure_round` 替代 `1,500 ms` 墙钟去重；解耦 `429 Retry-After` / `PausedAuth` / `Committed`（迟到 200 绝不解除限流或鉴权暂停）；`auth_token_gen` 与 token 原子快照；签名配置锁外验签 + 锁内单提交者重比 `(epoch, version)` 防回滚；413 先装单调 cap 再释放段并区分 I/O 错误与单块超限；400 无 `bad_segment_ids` 启用强制单段隔离；按实际发送优先级更新 `last_send_at_ms`；预留完整编码预算与平台物理在途水位；修复 Swift/Kotlin 100ms 漏唤醒、WorkManager 双拉取、Swift `bgTask` 竞态与 `.lock` 边界、Rust 长连接 `Content-Length`/chunked 读取 |
| **P2** | 修正 OPT-2 `64 KiB` 最大帧+哨兵实占 **`65,716 B`**（软水位 `<= 196,428 B`，取 `188 KiB`）及旧版 `144 KiB` 升级与回滚策略；修正 OPT-5 `1024` 条实占 `49,164 B` 并先修 reader 截断；统一 wire 吞吐与原始明文吞吐验收口径 |

---

## 一、背景与压测实测基线

在连续 ~10.5 小时、63 轮自动巡检、**`1,582+` 次真实强杀**（Android `79` 次 `am force-stop`、iOS `56` 次 `SIGKILL`、macOS `768` 次 `kill -9`、Linux `679` 次 `kill -9`）及 **9 次真实服务端单点故障（SPOF）** 演练中，ZeroTrack 已验证 **29,486,760 条** 去重事件在 JP ↔ US2 双机房复制队列清空后 `FINAL` 逐行 100% 一致、全端零内存泄漏、本地盘占严守硬配额上限。

压测暴露了 **1 项 P1 核心吞吐瓶颈** 与 **4 项 P2 工程优化空间**：

| 优先级 | 编号 | 实测基线现象 | 根因定位 | 优化目标 |
| :---: | :---: | :--- | :--- | :--- |
| **P1** | **OPT-1** | macOS 产生 `~1.05 MiB/s` 原始流量（突发 `4.2 MiB/s`），叠加每 25s 强杀产生大量小 Boot；单路串行跨洋 RTT `500–900 ms` 导致 wire 吞吐仅 `~250–400 KiB/s`，长期顶在 `20 MiB` 配额上限累计淘汰 `794 万` 条 | `SmartScheduler.in_flight` 仅单槽 `Option`；`lease_next_batch` 串行排空；各端传输壳阻塞式发送 | **动态 1–4 路并发上传窗口**（先跨 Boot 并行，稳定后开放同 Boot 尾批屏障 + `endpoint_epoch/failure_round` 故障隔离 + 无阻塞四端传输壳），**v3 线协议 0 破坏**，wire 吞吐提升 **2.5–3.5×** |
| **P2** | **OPT-2** | macOS 50 万条突发期残余 `1–7` 次 `>16.6 ms` 尖刺 | `store.rs:1363-1382` 对 `16–64 KiB` 大事件持 `StoreInner` 锁同步压缩加密写盘 | 提升 `ActiveMmapBuffer` 单帧上限至 `64 KiB`（容量 `256 KiB`、软水位 `<= 196,428 B`），消除默认配置大事件同步直通封段 |
| **P2** | **OPT-3** | 线上历史 `zt_events` 为按月分区 `toYYYYMM`，无法按天 O(1) 回收过期分片 | ClickHouse 不支持原地 `MODIFY PARTITION BY` | 按真实 14 列 `zt_events` 与双机房 MV 链路提供可演练的零停机日分区迁移 SOP |
| **P2** | **OPT-4** | iOS 锁屏退后台 `beginBackgroundTask` 仅 `8–30s` 补传窗口 | 尚未集成 iOS 13+ `BGProcessingTask` 机会式补传 | 提供可选 `BGProcessingTask` 注册钩子、单一完成/取消入口与文件锁安全边界 |
| **P2** | **OPT-5** | 高频崩溃积压态下活跃 Boot 达 `300+`；现有 `boot_ledger.bin` reader 硬截断在 `512` 条且写失败仍删段 | 双 writer 竞争 `.tmp`、忽略写失败、reader `min(count, 512)` 截断 | 统一串行提交通道 + 失败绝不删段（前置到 Stage 1）+ reader 全量校验 + `dirty_generation` 节流 |

---

## 二、OPT-1（P1）：动态 1–4 路并发上传窗口与底座正确性设计

### 2.1 服务端乱序幂等性、L1 快照确认与一致性边界

1. **明细与状态表乱序幂等**：
   - `zt_events`（`ReplicatedReplacingMergeTree(..., server_recv_ts)`，排序键 `(app_id, install_id, boot_id, event_seq)`）与 `zt_user_upload_status`（`groupBitmap(event_seq)` + `uniqExact(batch_digest)` + `argMax(latest_snapshot, snapshot_rev)`）天然对并发乱序到达幂等。
2. **修复 `zt-ingest` L1/singleflight 吞掉更高 `snapshot_rev`（解决 P0-3）**：
   - **问题**：`compute_batch_digest` 仅覆盖身份与 chunk 清单而不含 `snapshot`。若 Normal 段 A 先提交但 ACK 丢失（`rev=1`），Critical 段 B 先送达（`rev=2, P=1`），随后 A 作为尾段重租携带 `rev=3, P=0` 再次上传，其 `batch_digest` 不变，旧版 `zt-ingest` 命中 `l1_done: HashSet<DedupKey>` 直接回 `200` 而不落库 `rev=3`，导致该 Boot 永久停留在 `BACKLOG`。
   - **修复方案（`tools/zt-ingest/src/server.rs`，零线协议变更）**：
     - 将 `l1_done: Mutex<HashSet<DedupKey>>` 升级为 `l1_done: Mutex<HashMap<DedupKey, u64>>`（记录该 `batch_digest` 已耐久提交的最高 `committed_snapshot_rev`）。
     - `in_flight` 升级为 `HashMap<DedupKey, (u64, broadcast::Sender<Result<(), String>>)>`（记录领跑者承诺提交的 `leader_rev`）。
     - 处理逻辑：
       1. 若 `l1_done.get(&dedup_key)` 为 `Some(&committed_rev)` 且 **`decoded.snapshot.snapshot_rev <= committed_rev`**：命中 O(1) 快路径立即返回 `200 ACK`。
       2. 若 `decoded.snapshot.snapshot_rev > committed_rev`（或未命中 L1）：
          - 若 `in_flight` 中已有领跑者且 `leader_rev >= incoming_rev`，订阅并等待其提交结果；
          - 若 `in_flight` 中领跑者 `leader_rev < incoming_rev`，先等待当前领跑者结束，然后重新检查 `l1_done`，若仍 `< incoming_rev` 则作为新领跑者经 `batch_tx` 提交入库（`zt_ingest_batches` 的 MV 派生对 `zt_events`、`received_seq_bitmap`、`unique_batches` 全部幂等，同时推动 `latest_snapshot` 更新到 `incoming_rev`）；
          - 提交成功后将 `l1_done` 更新为 `committed_rev.max(incoming_rev)`，再返回 `200 ACK`。
3. **严格界定 `unexplained_delta` 与终态口径（解决 P0-4）**：
   - 在满足“单副本已完成复制追平（或查询主副本）、本地事件唯一、无未完成的拆段/封段半恢复重复、且最新快照已耐久写入 sink”的前提条件下，`unexplained_delta = max(0, H - |R| - P - D) = 0`。
   - **跨副本瞬时滞后**：双活集群 JP 与 US2 间存在跨洋异步复制延迟；单副本局部观测的瞬时 `unexplained_delta > 0` 必须结合 `system.replication_queue` 追平复核后方可定性为真实丢数。
   - **显式淘汰终态**：`v_user_upload_health` 按 `CONFIRMED_GAP_LOSS → INVESTIGATE_GAP → EXPLICIT_DROP → BACKLOG → HEALTHY` 判定，因此包含合法配额淘汰且已排空（`pending = 0, unexplained_delta = 0`）的 Boot 正确终态为 **`EXPLICIT_DROP`**（无淘汰时为 **`HEALTHY`**）。
   - **计数局限性声明**：当某事件已入库但 ACK 丢失后又被本地配额淘汰时，该序号同时计入 `|R|` 和 `D`，纯计数公式得 `0` 表示“当前计数未发现缺口”；精确逐条审计仍以事件序号集合比对为准。

---

### 2.2 底座正确性前置修复（Stage 1，并发上线前必须完成）

#### 2.2.1 统一 `meta.bin` 与 `boot_ledger.bin` 单通道持久化 + 失败原子性（解决 P0-5）

1. **单一串行提交通道**：
   - 彻底删除 `StoreInner` 锁内直接写 `.tmp_meta.bin` / `.tmp_boot_ledger.bin` 的双路径竞争！所有磁盘持久化统一走 `StoreShared::io_lock` 串行通道，并保证 `io_lock` 内只短持 `inner` 快照拷贝数据、在释放 `inner` 后再做文件写/同步/rename（严格维持 **`io_lock → inner`** 单向锁序，零死锁）。
   - 使用 `dirty_generation: u64` 与 `persisted_generation: u64`（分别覆盖 `meta` 与 `boot_ledger`）：每次修改 `max_seq`、`dropped_*` 或 `prune` 递增 `dirty_generation`；只有写盘（`Durable` 模式含 `sync_all + sync_dir`）**成功**后才将 `persisted_generation` 推进至已快照的 `gen`，彻底替代容易丢更新的 `bool` 脏标记。
2. **账本持久化失败绝不删段 / 绝不移入隔离区**：
   - `finish_quota_evictions_unlocked`、`enforce_quota_inner`、`quarantine_segment` 禁止用 `let _ = ...` 吞掉账本持久化错误！
   - 若 `persist_boot_ledger` 返回 `Err`：保留未删除的 `.zts` 文件与内存索引回滚（或暂缓 unlink 并向上返回 `StorageError::Io`），绝不允许“未落盘丢弃记录就先删除分段”导致重启后出现假 `CONFIRMED_GAP_LOSS`。
   - 为 `boot_ledger.bin` 记录 `evicted_segments` / 幂等恢复语义，保证即使在账本成功提交后、unlink 前发生 `SIGKILL`，重启恢复也优先清理已提交淘汰的分段而不重复记账。
3. **修复 `boot_ledger.bin` reader `512` 条截断 Bug**：
   - 修正 `store.rs:463` 中 `count.min(MAX_BOOT_LEDGER_ENTRIES * 2)` 的硬截断，改为按实际文件长度校验 `12 + 48 * count == raw.len()` 完整加载所有有效条目，防止活跃 Boot 超过 `512` 个时静默丢失尾部淘汰记录。
   - **历史高水位保护**：当某 Boot 发生高序号分段（如 `seq=2 Critical`）先 ACK 删除、低序号分段（如 `seq=1 Normal`）留盘并重启时，`ack_segments` 在删除分段前同步更新 `boot_ledger[boot_id].max_seq = max(max_seq, removed.header.max_seq)`，确保重启后不会因仅剩 `seq=1` 而把历史 `client_max_seq` 倒退回 `1`。

#### 2.2.2 `lease_next_batch` 失败回滚与 `PriorityStats` 扩展（解决 P0-1）

1. **`PriorityStats` 与 `StorageStats` 扩展**（`crates/zerotrack-store-mmap/src/backend.rs`）：
   - `PriorityStats` 新增 `pub unleased_segments: u32` 与 `pub unleased_bytes: u64`（仅计 `seg.leased.is_none()`），保留 `sealed_segments / sealed_bytes` 表示全量在盘积压。
   - `StorageStats` 新增 `pub leased_segments: u32`。
2. **`lease_next_batch` 原子回滚保证**：
   - `store.rs:1530-1567` 若在释放 `inner` 后执行 `persist_meta_unlocked()` 失败，必须立刻重新获取 `inner` 锁把刚标记的 `entry.leased = Some((lease_gen, _))` 全部清除回滚后再返回 `Err`，确保 Store 严格满足 **“要么成功返回 `LeasedBatchPlan`，要么不留下任何孤儿租约”**。
3. **Store 返回显式状态（解决 P0-2）**：
   - 为 `ack_segments` / `nack_segments` 明确区分 `Ok(true)`（`Applied`：确由本 `lease_gen` 持有并已生效）与 `Ok(false)` / `Err(InvalidLease)`（`Stale`：已过期/已被 purge/所有权不匹配），防止过期 NACK 静默返回 `Ok(())` 误导上层状态转移。

#### 2.2.3 租约单一裁决状态机与 `purge_all` 屏障（解决 P0-1 & P0-2）

在 `crates/zerotrack-core` 建立每代租约的严格生命周期：

```
Reserved(res_id, epoch, budget_bytes, token_gen, deadline_ms)
   │  (lease_next_batch 成功 -> 绑定 lease_gen + segment_ids)
   ▼
Leased(res_id, lease_gen, segment_ids)
   │  (read_segment + encode_envelope 全部成功 + 二次复核通过)
   ▼
InFlight(lease_gen, boot_id, endpoint_epoch, failure_round, token_gen, body_len, is_primary_probe, expires_at_ms)
   │  (report_outcome 胜出)                 │  (expire_leases 胜出)
   ▼                                       ▼
Completing(lease_gen) ──► Done          Expired
```

1. **`Reservation` RAII 守卫（`ReservationGuard`）**：
   - 预留槽位时在 `scheduler.lock()` 内插入 `reservations: BTreeMap<u64, DispatchReservation>`（包含 `res_id`, `purge_epoch`, `reserved_bytes`, `expires_at_ms`, `is_primary_probe`, `leased: Option<(LeaseGeneration, Vec<SegmentId>)>`）。
   - `lease_next_batch` 成功后立即把 `(lease_gen, segment_ids)` 写入守卫；若后续读盘、编码、或 413 预拆重选失败（预拆一旦成功即销毁旧父段计划，绝不继续读旧父段！），守卫在 `Drop` 时自动：
     - 若持有已租 `lease_gen`，调用 `store.nack_segments(&seg_ids, lease_gen)` 归还租约；
     - 按 **`res_id`** 从 `reservations` 移除自身（绝不盲目 `pending_dispatches -= 1`，杜绝下溢或误扣新一代槽位！）。
   - 最终 `commit_dispatch`（从 `Reserved/Leased` 转 `InFlight`）前，在 `scheduler.lock()` 内**二次复核**：
     - `purge_epoch` 一致、`consent == true`、网络非 `Offline`、不处于 `PausedAuth` / 服务端 `Retry-After` / 新退避禁发窗、`actual_body_len` 未超剩余总字节预算、且按当前真实时间 `now_ms_after_io` 计算仍未过期；
     - 任一复核不通过则由守卫自动 NACK 归还租约并返回对应 `Wait / Idle / RefreshAuth`。
2. **完成与过期的单一裁决（`Completing` 状态）**：
   - `report_outcome(lease_gen, outcome)` 在 `scheduler.lock()` 内先检查 `in_flight.get_mut(&lease_gen)`：
     - 若不存在或已被标记 `Completing`，立即返回 `Ok(())`（防双回调）；
     - 否则标记为 `InFlightPhase::Completing`（**不立即移除**！保留其槽位占用与所有权，阻止 `expire_leases` 并发抢占该 `lease_gen`！）。
   - 随后在无 `scheduler` 锁状态下调用 Store（`ack / nack / split / quarantine`）；完成后短持 `scheduler.lock()` 将该 `lease_gen` 移除出 `in_flight` 并依据 Store 返回的 `Applied / Stale` 应用状态转移。
3. **`purge_all` 原子屏障**：
   - 步骤 1：持 `scheduler.lock()` 置 `purging = true`、递增 `purge_epoch += 1`、`endpoint_epoch += 1`、清空 `in_flight` 与 `reservations`（保留 `endpoints`、`active_endpoint_idx`、`env`，递增 `wake_gen`），通知新请求暂不派发。
   - 步骤 2：等待当前处于 `Completing` 或活跃构造中的本地临界操作退出（通过轻量子计数/Condvar，无需等待外部 HTTP 超时）。
   - 步骤 3：调用 `store.purge_all(reset_install_id)?`（内部 `next_lease_gen += 1000` 并清理文件）。
   - 步骤 4：持 `scheduler.lock()` 置 `purging = false`、`bump_wake()`。
   - **语义边界**：`purge_all` 返回时保证本地磁盘与内存缓冲 100% 清空、所有未提交网络的在途构造已取消、且任何已提交网络的迟到回包均因 `lease_gen` / `purge_epoch` 失效而被静默丢弃（网络层已发出的字节包由平台侧 task `cancel()` 尽力中止）。

---

### 2.3 跨 Boot 并行优先 + 同 Boot 尾批屏障（`MmapStore::lease_next_batch`）

1. **分阶段开放策略（采纳 codex-p 建议）**：
   - `MmapStore::lease_next_batch` 支持 `allow_same_boot_pipeline: bool` 开关（或在 `SmartScheduler` 配置）：
     - **Stage 2 首批上线**：优先开放 **跨 Boot 1–4 路并发**（同 Boot 暂限 1 笔在途，零同 Boot 乱序交互，即刻解决 macOS 高频崩溃多 Boot 积压问题）；
     - **Stage 4 稳定基线后开放**：开启 **同 Boot 多路流水线 + 尾批屏障（Tail Barrier）**，解决单一长生命周期 Boot 离线积压 10 MiB 的跨洋排空吞吐。
2. **候选排序规则**：
   - 统计 `in_flight_boots: HashMap<[u8; 16], usize>`；
   - 排序键：`(tier, boot_busy, priority, segment_id)`，其中：
     - `tier`: `0 = Critical`，`1 = 历史崩溃 Boot (Urgent/Normal)`，`2 = 当前 Boot (Urgent/Normal)`；
     - `boot_busy`: `0`（当前 Boot 无在途）优先于 `1`（当前 Boot 已有在途）。
3. **同 Boot 尾批屏障（Tail Barrier）精确规则**：
   - 按排序依次枚举候选 `(target_boot, target_key)`：
     - 若 `!allow_same_boot_pipeline && leased_for_boot > 0` → 跳过该 Boot 试下一个；
     - 否则贪心装箱得 `chosen_ids`，检查 `remaining_unleased_after == 0 && active_events_for_boot == 0 && leased_for_boot > 0`：
       - 若 `chosen_ids.len() >= 2`：`chosen_ids.pop()` 留出 1 段作尾批载体，**并在 `pop()` 之后再基于最终 `chosen_ids` 精确累加 `batch_counts`、`batch_bytes` 与构建 `leased_metas`**；
       - 若 `chosen_ids.len() == 1`：触发 Tail Barrier，跳过该 Boot 试下一个候选域。
   - **与配额淘汰交互**：`plan_quota_evictions_locked` 在同优先级未租借候选中优先淘汰无在途分段或剩余未租借分段 `>= 2` 的 Boot，仅在仍超硬顶时淘汰唯一尾段。

---

### 2.4 `SmartScheduler` 并发状态机、拥塞控制与故障隔离（解决全部 P1）

1. **动态窗口 `env_cap` 与 `cwnd`（修复 `Offline` `.max(1)` Bug）**：
   - `env_cap`：
     - `Offline` → **`0`**（严禁 `.max(1)`！）；
     - `CellularSlow` / `is_degraded_network()` / `low_power_mode` / `Background | Terminating` / `background_flush_pending` / `primary_probe_pending_or_active` → **`1`**；
     - `CellularFast` → `cfg.max_upload_concurrency.clamp(1, 4).min(2)`；
     - `Wifi | Ethernet` → `cfg.max_upload_concurrency.clamp(1, 4)`（默认 `3`）。
   - `target_slots = if env_cap == 0 { 0 } else { self.cwnd.min(env_cap).max(1) }`。
   - 慢启动：初值 `1`，每批当前 `endpoint_epoch` 正常 `Committed` 且 `latency_ms <= 3_000` 时 `cwnd = (cwnd + 1).min(env_cap)`；任何可重试错、429、413、401、过期立即 `cwnd = 1`。
2. **总在途字节预算预留（解决 P1 内存超额）**：
   - 维护 `total_reserved_and_in_flight_bytes = sum(reservations.reserved_bytes) + sum(in_flight.body_len)`。
   - 派发新槽前，计算可用字节预算 `remaining_bytes = MAX_TOTAL_IN_FLIGHT_BYTES.saturating_sub(total_reserved_and_in_flight_bytes)`（`MAX_TOTAL_IN_FLIGHT_BYTES = 1 MiB`）。
   - 仅当 `remaining_bytes >= MIN_LEARNED_ENVELOPE_BYTES`（且若 `in_flight + reservations` 为空，始终允许单批不超过 `adaptive_budget`）时才批准新槽，并将该批次的 `effective_budget = adaptive_budget.min(remaining_bytes)` 写入 `Reservation.reserved_bytes`；实际编码完成后以 `actual_body_len` 替换预留值。
3. **基于 `endpoint_epoch + failure_round` 的并发故障去重（替代 1,500 ms 墙钟窗口）**：
   - 为每个 `endpoint_epoch` 维护单调 `failure_round: u64`（初始 0）。每个派发批次快照当前的 `(endpoint_epoch, failure_round)`。
   - 收到 `RetryableError` 时：
     - 若 `fl.endpoint_epoch != self.endpoint_epoch`（已切流后的旧节点残余）：仅归还分段，不计故障、不改退避；
     - 若 `fl.endpoint_epoch == self.endpoint_epoch && fl.failure_round < self.failure_round`（同轮并发伙伴已触发过本轮失败决策）：仅归还分段并保持 `cwnd = 1`，**不重复递增 `endpoint_consecutive_failures` 与 `consecutive_failures`**！
     - 若 `fl.failure_round == self.failure_round`：执行恰好一次故障计数/退避/切流，并立即 **`self.failure_round += 1`**（若触发切流则 `self.endpoint_epoch += 1; self.failure_round = 0`）！下次退避到期后的全新尝试自动携带新的 `failure_round`。
   - 无论 4 路并发超时相隔 `200 ms` 还是 `1,600 ms`，同一波并发风暴严格只计 **1 次** 故障；退避后的真正新重试又绝不会被误吞！
4. **主站恢复探测排空与单发（解决 P1 探测饥饿与并发冲突）**：
   - 当备机运行满 `PRIMARY_PROBE_INTERVAL_MS`（10 分钟）时，置 `primary_probe_pending = true`：
     - 立即停止向备机补充新并发槽（避免满载备机无限推迟探测）；
     - 待所有 `reservations` 与 `in_flight` 排空（`is_empty()`）后，原子预留唯一 `is_primary_probe = true` 的探测槽并向主站（index 0）单发 1 批；
     - 探测批次的成功、失败、过期、取消均严格归还探测所有权，失败立刻回退至 `last_healthy_fallback_idx` 并推进 `endpoint_epoch`。
5. **解耦限流（429/503）、鉴权（401/403）与普通成功（200）（解决 P1 迟到 200 误解除）**：
   - **禁止** `Committed` 清零 `server_retry_not_before_ms` 或清除 `PausedAuth`！
   - 三者正交独立：
     - `server_retry_not_before_ms` 仅随时间自然到期解除（任何携带 `Retry-After` 的 `429` 或 `503` 均取 `max` 推进，上限 `MAX_RETRY_AFTER_MS = 600_000 ms`，Critical 永不可缩短）；
     - `auth_paused_for_gen: Option<u64>` 与 `auth_token_gen: u64`（每次 `set_auth_token` 原子递增）：在 `next_directive` 复制 `auth_token` 时**同步原子读取 `token_gen`** 写入 `Reservation`/`InFlightBatch`；收到 `401/403` 时，仅当 `fl.token_gen == self.auth_token_gen && self.auth_paused_for_gen != Some(fl.token_gen)` 才递增 `consecutive_auth_refreshes` 并进入 `PausedAuth`，同代其余 3 路迟到 401 仅 NACK 归还数据；刷新成功后 `on_auth_refreshed(true)` 仅解除旧代暂停。对于 `KEY_UNKNOWN`（密钥未注册），走受限退避而非无限刷新 token。
6. **签名配置单提交者防回滚（解决 P1 并发 200 覆盖）**：
   - `report_outcome` 在锁外完成 JSON 解析与 Ed25519 验签（若基于旧版本预检通过），随后获取 `config_commit_lock`（专用轻量互斥锁），**在锁内重新读取当前 `(config_epoch, config_version)` 并严格校验新配置单调递增**后才执行 `runtime_cfg.store(...)`、`set_endpoints`、`set_max_disk_bytes` 与 `enforce_quota`，杜绝并发回调 `v11 → v10` 回滚或副作用乱序。
   - 注：`SignedConfigPayload` 新增可选字段 `max_upload_concurrency: Option<u8>`（`skip_serializing_if = "Option::is_none"`）；服务端仅向支持该字段的客户端下发此字段（旧客户端无该字段时 JCS 签名 100% 兼容）。
7. **413 / 400 并发隔离与防饥饿计时修复（解决 P1）**：
   - **413**：收到 `PayloadTooLarge` 时，**先**在 `scheduler.lock()` 内以 `min(existing_cap, next_cap)` 安装单调收缩上限，**再**归还/拆段（防止其他槽在 cap 更新前重租刚归还的大包）；单段拆段时严格区分 `Ok(None)`（真单 chunk 不可再拆 → `OversizeSingleChunk` 隔离）与 `Err(StorageError::Io(_))`（磁盘临时 I/O 错 → 仅 NACK 退避，绝不误隔离健康数据！）。
   - **400 `SchemaInvalid`**：当服务端未返回具体 `bad_segment_ids` 且批次含多段时，记录 `force_single_segment_next = true` 强制下一批单段派发实现逐段二分定位，杜绝多段无限原样重组死循环；熔断计数与是否允许隔离在同一次判定中完成。
   - **按实际发送优先级更新 `last_send_at_ms`**：`InFlightBatch` 记录本批包含的优先级位掩码 `priorities: PriorityMask`，`Committed` 仅刷新实际发送的优先级对应槽位（避免持续 `Critical` ACK 反复重置 `Normal` 计时导致低于阈值的 `Normal` 饥饿）。
8. **`Wait` vs `Idle` 铁律**：
   - 只要 `!in_flight.is_empty() || !reservations.is_empty()`，绝不返回 `Idle`，统一返回 `Wait { delay_ms: min_active_deadline_rem.min(earliest_wait), wake_gen }`（单调时钟驱动租约与退避，墙钟仅用于事件时间戳与签名有效期）。

---

### 2.5 FFI 与四端传输壳改造（解决全部移动端/FFI P1）

1. **FFI 边界（`zerotrack-uniffi` & `zerotrack-c`）**：
   - 保持 `FfiConfig` 现有字段布局不变（零破坏现有 UniFFI 编解码），新增独立方法 `set_max_upload_concurrency(&self, max_conc: u8)` 与观测方法 `in_flight_count(&self) -> u32`、`pending_bytes(&self) -> u64`；C ABI 同步新增 `zt_set_max_concurrency`、`zt_in_flight_count`。
2. **修复两端 `track()` 100ms 漏唤醒（Lost Wakeup）**：
   - 现有 Swift/Kotlin 在 `track()` 非 Critical 路径做 100ms 前沿节流；若上一笔通知后 Coordinator 排空进入 `Idle`，100ms 内新到来的唯一 Normal 事件会被节流吞掉。
   - **修复**：Coordinator 每次收到 `Idle` / `Wait` 入睡前标记 `driverWaiting = true`（或在 `track()` 中增加 `if driverWaiting` 无条件穿透节流立刻 `signalWake()`！），同时保证所有异步 HTTP 完成、异常、取消、租约归还与生命周期变化在状态提交后必调 `signalWake()`。
3. **Apple SDK（`sdks/apple/Sources/ZeroTrack/ZeroTrack.swift`）**：
   - 移除 `DispatchSemaphore` 同步阻塞，复用单一 `URLSessionConfiguration.ephemeral`（`httpMaximumConnectionsPerHost = 4`），**0 新增常驻线程**。
   - 在 `task.resume()` **之前**按 `(clientGen, leaseGen)` 注册任务表，由单一幂等完成入口处理 completion、取消、`debugReplayEveryN` 重放与统计，绝不重复 `reportOutcome`。
   - 修复 `simulatedOffline` 直接 `continue` 导致租约悬挂（竞态拿到 `SendBatch` 时立刻回报 `RetryableError` 归还租约）。
   - 修复 `applicationDidEnterBackground`：先申请 `beginBackgroundTask`，再将 `flush()` 移出主线程，用单一串行队列/状态位裁决 expiration 与超时定时器，确保 `endBackgroundTask` 恰好调用一次。
   - 统一解析 `429`/`503` 的 `Retry-After`（支持纯秒数与 RFC 9110 HTTP-date，校验后饱和换算毫秒）。
   - **关于 `0xdead10cc` 与 `.lock` 文件**：当前默认路径位于 App 私有 `Application Support` 容器；若部署于 App Group 共享容器，需在退后台挂起前先停新访问、排空 sealer/FFI 使用者并显式关闭 Store 释放 `.lock`（禁止保留可写 mmap 时单独解锁）。
4. **Android SDK（`sdks/android/src/main/kotlin/com/zerotrack/ZeroTrack.kt`）**：
   - 有界 4 线程自回收 `ThreadPoolExecutor(4, 4, 30s, allowCoreThreadTimeOut=true)`；不再修改宿主全局 `System.setProperty("http.maxConnections", ...)`；为每笔 `HttpURLConnection` 增加整体总截止时间监控与可取消关闭。
   - **单一 Coordinator（消除 WorkManager 双拉取者）**：`WorkManager` 的 `doWork()` 不再另起循环调 `nextDirective()`，而是向同一个 Coordinator 提交限时 drain 信号并等待完成/积压清空/`isStopped`，按初始化状态与实际剩余积压返回 `Result.success()` / `Result.retry()`。
   - 修复 `pushEnv` 覆盖 `simulatedOffline` 状态；用 `AtomicReference<String>` 原子统计 `statFailovers`；统一解析 `429`/`503` `Retry-After`。
5. **Linux / Rust 传输壳（`tools/zt-cli/src/bin/zt_soak_worker.rs`）**：
   - 升级为 **1 Coordinator + 4 Worker 线程池** + `Condvar` 即时唤醒；
   - 补齐 `401/403`、`429`/`503`（含 `Retry-After`）、`400/422` 完整状态映射，与移动端完全对齐；
   - 若开启 `Connection: keep-alive`，必须严格按 `Content-Length` 或 `Transfer-Encoding: chunked` 读取响应体（禁止沿用 `read_to_end` 等待 EOF）。

---

## 三、OPT-2（P2）：大事件（`16–64 KiB`）异步封段与安全升级/回滚

1. **精确字节推导（修正 v1.1 的 180 B 误差）**：
   - `64 KiB` 最大 payload + `128 B` 最大 `user_id` + `48 B` 固定帧头/CRC + `4 B` 下一帧哨兵：
     $$\text{max\_frame\_with\_sentinel} = \text{align4}(48 + 128 + 65,536) + 4 = 65,716\text{ B}$$
   - `DEFAULT_DATA_CAPACITY` 调整为 **`256 * 1024 = 262,144 B`**；
   - `DEFAULT_SOFT_WATERMARK` 必须满足 `<= 262,144 - 65,716 = 196,428 B`，取 **`188 * 1024 = 192,512 B`**（保留 `69,632 B > 65,716 B` 充裕余量，可无阻塞吸收到达软水位后的任意最大 64 KiB 帧！）。
   - `MAX_ACTIVE_PAYLOAD` 提升至 **`64 * 1024`**（与 `MAX_EVENT_PAYLOAD` 统一）。
   - 小容量自定义缓冲（如单测 `data_capacity = 8 KiB`）通过 `encoded_active_frame_layout(user_id.len(), payload.len())` + `SENTINEL_SIZE` 精确判断是否超过空缓冲容量，仅超限时走同步封段兜底。
2. **修复 `sealer_worker_loop` 失败清计数 Bug**：
   - `store.rs:1306-1329` 在 `execute_seal_job_unlocked` 失败时，原代码仍清空 `sealing_priority_counts/bytes` 与 `sealing_buf_idx`，导致统计丢失待恢复数据；改为仅在 `Ok` 提交成功后重置，失败则保留待恢复状态并标记重试。
3. **旧版 `144 KiB` 升级与降级兼容方案**：
   - **升级**：启动恢复时先按两块旧 `.mmap` 文件头持久化的 `hdr.data_capacity`（`144 KiB`）完整扫描并抢救封存所有有效帧；确认抢救提交后，若 `buf.data_capacity() < cfg.data_capacity`，再逐文件创建新容量 `256 KiB` 临时映射文件原子替换。
   - **降级兼容建议**：生产发布采用两步灰度——Phase A 先发布支持**读取** `64 KiB` 帧的兼容版（保持写阈值或灰度放开），确认稳定后再全量放开 `64 KiB` mmap 写入，避免直接回滚到旧 `16 KiB` decoder 导致扫描中途停扫丢后续小帧。

---

## 四、OPT-3（P2）：ClickHouse 存量表按天分区零停机迁移 SOP（修正为真实 14 列与 MV 链）

线上真实写入链为：`zt-ingest → zerotrack.zt_ingest_batches (6h TTL) → mv_ingest_to_events → zerotrack.zt_events (14 列, ReplacingMergeTree(server_recv_ts))`，同源表另挂 `mv_ingest_to_status → zerotrack.zt_user_upload_status`。

完整可演练迁移 SQL 独立沉淀在 [003_migrate_events_daily.sql](file:///Volumes/data/work/ZeroTrack/migrations/clickhouse/003_migrate_events_daily.sql)，核心步骤如下：

1. **Step 0 — 现场摸底**：在 JP 与 US2 分别执行 `SHOW CREATE TABLE` 核对数据库引擎（Atomic/Ordinary）、现有表与 MV 的 UUID、Keeper 路径、`{shard}/{replica}` 宏及 `system.replication_queue`。
2. **Step 1 — 双机房创建严格 14 列日分区新表**（独立 Keeper 路径 `/clickhouse/tables/{shard}/zerotrack/zt_events_daily_v2`，保留全部 14 列、UTC `DateTime64(3)`、版本列 `server_recv_ts`、`PARTITION BY toYYYYMMDD(received_date)`、`TTL received_date + INTERVAL 30 DAY DELETE`、`ttl_only_drop_parts = 1`）。
3. **Step 2 — 在 JP 与 US2 双机房同时挂接独立增量物化视图 `mv_ingest_to_events_daily`**（与旧 `mv_ingest_to_events` 并存形成双写，分别向 JP/US2 写入探针批验证两表与 `zt_user_upload_status` 均正常入库）。
4. **Step 3 — 建立双写水位并按显式 14 列单 shard 回填历史**：仅需在一个副本（如 JP）按日分批执行 `INSERT INTO zerotrack.zt_events_daily (app_id, ..., client_ip) SELECT app_id, ..., client_ip FROM zerotrack.zt_events WHERE received_date = '...'`（由 Replicated 引擎自动同步至 US2，绝不依赖 6h TTL 的 `zt_ingest_batches`），并留重叠窗口防切换边界漏批。
5. **Step 4 — 双向差集对账与读视图切换**：等待 JP/US2 复制队列归零后，按日比对去重事件键 `(app_id, install_id, boot_id, event_seq)` 与 `server_recv_ts` 一致性（注意跨 UTC 午夜重放会落入两个日分区，查询口径统一按事件键取 `argMax(..., server_recv_ts)`）；优先切业务查询视图 `v_events` 至 `zt_events_daily` 并保留双写观察期（确保随时可秒级回滚旧表）；观察期无异常后再依次 `DROP VIEW mv_ingest_to_events` 并等待旧表 30 天 TTL 自然过期或下线。

---

## 五、OPT-4（P2）与 OPT-5（P2）修订要点

- **OPT-4（iOS `BGProcessingTask`）**：
  - 宿主需同时配置 `Info.plist` `BGTaskSchedulerPermittedIdentifiers` 与 `UIBackgroundModes = processing`，在 `didFinishLaunchingWithOptions` 返回前注册一次；
  - `minPendingBytes` 仅作为**预约阈值**，一旦被系统唤醒则排空至 `Idle`（不能剩余 1 条 `< 256 KiB` 的 `Critical` 就提前报成功！）；
  - `expirationHandler` 必须区分“系统后台超时取消”与“端点网络故障”（绝不因系统取消 4 笔请求而触发 Failover！），并通过一次性状态机与 completion 互斥，保证 `setTaskCompleted` 恰好执行一次。
- **OPT-5（`boot_ledger.bin`）**：
  - 磁盘格式为 `12 + 48 × N` 字节（`1024` 条为 **`49,164 B`**）；
  - 前置修复 reader `512` 条截断与双 writer 竞态；为“无残留分段的历史 Boot”设独立保留上限（`256` 条），为“仍有残留分段的活跃 Boot”保留完整证据；配合 OPT-1 跨 Boot 并行优先清仓自然收敛活跃 Boot 数量。

---

## 六、分阶段实施顺序与验收标准

按 `codex-p` 建议执行 **5 阶段渐进落地**，每阶段独立测试门禁全绿后方可进入下一阶段：

| 阶段 | 交付内容 | 强制验证门禁 |
| :---: | :--- | :--- |
| **Stage 1** | 底座正确性修复：Store 统一 `io_lock` 单通道 + 账本写失败绝不删段 + reader 全量加载 + 历史高水位保护 + `lease_next_batch` 失败回滚 + `PriorityStats.unleased_*` + `Reservation` 生命周期 + `purge_all` 屏障 + `zt-ingest` L1 更高 `snapshot_rev` 落库确认 | 构造失败无孤儿租约；ACK/expiry 双向竞态；`purge_all` 穿越构造与回调；账本写失败不删段；`zt-ingest` 端到端重现并修复 A/B/A 尾批快照反例 |
| **Stage 2** | 跨 Boot 1–4 路并发 + `endpoint_epoch/failure_round` 去重 + 429/401/配置防回滚 + 413/400 并发隔离 + 按优先级更新 `last_send_at_ms` + 单槽主站探测 | 4 个历史 Boot 乱序并发；429→迟到 200；401→刷新→旧 401；超时相隔 1600 ms 不误切流；签名配置 v11→v10 不回滚；缩窗后新增越限派发为 0 |
| **Stage 3** | 四端传输壳改造（Swift 全异步 `URLSession` + Android 4 线程自回收池 + 单一 WorkManager Coordinator + Rust 4 Worker & 完整 HTTP 映射 + 100ms 漏唤醒修复 + FFI 增量扩展） | 漏唤醒边界测试；Android WorkManager 停止与冷启动；Swift 取消/completion 竞争；全平台编译与单测全绿 |
| **Stage 4** | 开放同 Boot 流水线 + 尾批屏障 + OPT-2（`64 KiB` `ActiveMmapBuffer` + `144 KiB → 256 KiB` 恢复扩容）+ OPT-4（iOS `BGProcessingTask` API） | 单 Boot 2 段与多段尾批收敛；尾段配额保护；64 KiB 大事件 crash recovery 与旧 144 KiB 升级测试 |
| **Stage 5** | OPT-3 ClickHouse 真实 14 列日分区在线迁移 SQL 脚本沉淀与验证 | 核对 14 列与 `002_replicated.sql` 逐列一致、跨日重放口径与回滚路径完整 |

### 统一口径的量化验收目标

- **Wire 有效吞吐（3 槽 × 256 KiB，跨洋 500–900 ms RTT）**：`>= 650–850 KiB/s`（4 槽上限 `~1.1 MiB/s`），较单并发 `~250–350 KiB/s` 提升 **2.5–3.5×**；
- **原始明文等效吞吐（按 macOS 11.5× 压缩比折算）**：`>= 7–10 MiB/s`，覆盖 macOS `4.2 MiB/s` 突发写入，常态配额淘汰降至 `0`；
- **热路径延迟**：消除默认配置下 `16–64 KiB` 大事件同步直通封段，记录写入 `p99.9`、最大值与锁等待；
- **资源与一致性**：4 路并发下端侧内存增量 `<= +2.0 MiB`（分别核验逻辑积压、目录真实占用与进程峰值 RSS/footprint）；JP ↔ US2 复制追平后 `FINAL` 逐行 100% 一致，`unexplained_delta = 0`，无淘汰静默 Boot 收敛 `HEALTHY`、含合法淘汰静默 Boot 收敛 `EXPLICIT_DROP`。
