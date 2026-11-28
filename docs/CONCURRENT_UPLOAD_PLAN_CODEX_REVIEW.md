# 一、总体评审结论

**v1.1 需要修订后再开工。跨 Boot 并发上传可以保留 v3 线协议，但当前方案不能同时兑现“服务端零改动、所有静默 Boot 精确收敛、任意时刻无误报漏报”三项承诺。ClickHouse 迁移 SQL 也不能按原文执行。**

最直接的反例只需要同一 Boot 的两条事件：两条都已入库，客户端也已清空，服务端仍可永久显示 `BACKLOG`。另一条独立的失败路径发生在本地：配额账本写入失败，现有实现仍然删除分段，重启后一次有意淘汰就可能变成 `CONFIRMED_GAP_LOSS`。增加上传槽位会扩大触发窗口。[方案 §2.1](/Volumes/data/work/ZeroTrack/docs/CONCURRENT_UPLOAD_AND_OPTIMIZATION_PLAN.md:38) · [服务端 ACK 快路径](/Volumes/data/work/ZeroTrack/tools/zt-ingest/src/server.rs:270) · [配额删除路径](/Volumes/data/work/ZeroTrack/crates/zerotrack-store-mmap/src/store.rs:193)

| 开工前必须定稿的事项 | 阻断范围 |
|---|---|
| 为预留槽、已租段、完成中回调、过期和 purge 指定唯一所有者与线性化点 | OPT-1 核心及全部传输壳 |
| 补齐尾批快照的提交确认，明确副本可见性、显式淘汰和无尾段时的对账语义 | OPT-1 的一致性验收 |
| 定义 429、401、故障轮次、探测及签名配置在乱序回包下的合并规则 | OPT-1 故障切换及远程配置 |
| 使丢弃账本、拆段和恢复能在任一持久化步骤失败后重做 | OPT-5，以及 OPT-1 所依赖的守恒证明 |
| 按真实明细表、物化视图和双副本拓扑重写迁移与回滚步骤 | OPT-3 独立发布 |
| 定义后台任务的唯一驱动者、取消边界和文件锁释放条件 | 移动端并发及 OPT-4 |

本评审核对了指定的 15 个文件，并追到了 `zt-ingest`、Rust 压测壳、生成绑定及已有测试。下文反例是按当前源码推演的最小执行序列，尾批反例另用内存模型核算过。当前工作区只读，本次未运行需写盘的集成测试、实机后台测试或双副本迁移演练。历史压测报告记录了停压、复制队列清空后的 `FINAL` 行数一致，该结果适合作为回归基线。[四端压测报告第 27 行](/Volumes/data/work/ZeroTrack/soak_reports/soak_24h_apk_20261127/FINAL_4PLATFORM_SUMMARY.md:27)

# 二、P0 阻断级缺陷

### P0-1．`DispatchSlotGuard` 只归还计数，已取得的租约仍可能成为孤儿

当前 `next_directive` 在 scheduler 锁内决定派发，锁外封段、租段、读盘、编码，最后重新加锁登记。两个调用者可以同时获批，现有单个 `Option` 后写覆盖先写。方案在 `next_plan` 内原子预留槽位，解决了这一步，但从“有槽”到“可发送”之间还有三条失败路径。[方案 §2.3.4](/Volumes/data/work/ZeroTrack/docs/CONCURRENT_UPLOAD_AND_OPTIMIZATION_PLAN.md:259) · [tracker.rs，规划与租段](/Volumes/data/work/ZeroTrack/crates/zerotrack-core/src/tracker.rs:209) · [tracker.rs，登记派发](/Volumes/data/work/ZeroTrack/crates/zerotrack-core/src/tracker.rs:308)

- **租约可能先于返回值生效。** `lease_next_batch` 先写 `entry.leased`，释放锁后执行 `persist_meta_unlocked()?`。若持久化失败，调用方连 `lease_gen` 都拿不到。即使成功返回，后续 `read_segment_into` 或 `encode_envelope` 失败也会提前退出。此时可能出现 `pending=0、in_flight=0、unleased=0`，磁盘上却有租约。按方案的 `Idle` 规则，最后一个唤醒消耗后便无人负责到期清理。[store.rs，标记及持久化](/Volumes/data/work/ZeroTrack/crates/zerotrack-store-mmap/src/store.rs:1530) · [tracker.rs，读段与编码](/Volumes/data/work/ZeroTrack/crates/zerotrack-core/src/tracker.rs:263)
- **预留后，派发条件可能失效。** A 取得槽后阻塞在封段，B 收到 429、撤回 consent、切离线或完成 auth 轮换。A 只比较 `purge_epoch` 仍可发出。TTL 也使用封段前取得的 `now_ms`，慢 I/O 可让 A 在返回 `SendBatch` 前已经过期。另有一条具体分支：本地预拆成功后，若被另一调用者抢走子段、重选返回 `None`，当前代码继续持旧父段计划读盘。[tracker.rs，时间及预拆重选](/Volumes/data/work/ZeroTrack/crates/zerotrack-core/src/tracker.rs:205) · [tracker.rs，预拆后的分支](/Volumes/data/work/ZeroTrack/crates/zerotrack-core/src/tracker.rs:242)
- **`Wait` 缺少仅有 reservation 时的定义。** `pending_dispatches=1、in_flight=0` 时，`min_in_flight_remaining_ms` 没有最小值。另有两个更早的出口：consent 关闭直接返回 `Idle`，offline 在检查在途之前返回 `Idle`。简单把 `target_slots` 写成 `.max(1)` 又会把 offline 的零上限抬回一。[方案的窗口公式](/Volumes/data/work/ZeroTrack/docs/CONCURRENT_UPLOAD_AND_OPTIMIZATION_PLAN.md:223) · [tracker.rs，consent 出口](/Volumes/data/work/ZeroTrack/crates/zerotrack-core/src/tracker.rs:198) · [scheduler.rs，offline/auth 出口](/Volumes/data/work/ZeroTrack/crates/zerotrack-core/src/scheduler.rs:598)

**修订要求。** 用带 ID、epoch、字节预留和期限的 reservation 表示构造中状态。Store 保证“返回租约或完整撤销”；成功租段后由守卫持有 `lease_gen + segment_ids`，构造失败即条件 NACK，预拆成功即销毁父计划。最终登记时复核 consent、暂停原因、目标端点与凭据版本、预算及实际剩余期限。`Idle` 仅用于无内部到期工作且有可靠外部唤醒的状态。暂停发送仍需维护租约，或在进入暂停时显式取消并回收。窗口从 4 收缩到 1 时允许已有 4 个请求排空，验收断言应检查**收缩后新增派发为零**。[原验收断言](/Volumes/data/work/ZeroTrack/docs/CONCURRENT_UPLOAD_AND_OPTIMIZATION_PLAN.md:523)

### P0-2．先摘除 `in_flight` 再操作 Store，不能使 ACK、TTL 与 purge 原子化

**最小交错。** 回调 A 从 scheduler 删除租约 L；线程 B 在 `next_directive` 或 `lease_next_batch` 内过期 L，并以 L′ 重租同段；A 随后 `ack_segments(L)`。ACK 会返回 `InvalidLease`，而 NACK 对不匹配的 generation 会静默返回 `Ok(())`。这保护了 L′ 的数据，但若把旧回调继续当作成功、故障或探测结果，它仍能污染新状态。反过来，在 A 删除槽与完成 NACK 之间，另一个调用者已经可能获批发送，429 的禁发窗口尚未安装。[方案的摘除顺序](/Volumes/data/work/ZeroTrack/docs/CONCURRENT_UPLOAD_AND_OPTIMIZATION_PLAN.md:277) · [Store 的隐式过期](/Volumes/data/work/ZeroTrack/crates/zerotrack-store-mmap/src/store.rs:1477) · [ACK 全量校验及 NACK 的不同语义](/Volumes/data/work/ZeroTrack/crates/zerotrack-store-mmap/src/store.rs:1599)

**purge 的反例更直接。** A 在 purge 前已编码旧 body；B 按提案先清 Store；B 尚未取得 scheduler 锁递增 epoch；A 校验通过，输出旧 body。另一种交错是旧 guard 在 reset 后执行 `pending_dispatches -= 1`，造成下溢或扣掉新一代 reservation。`next_lease_gen += 1000` 对已交给平台的 body、已摘除的回调和旧 guard 都无效。当前 Store 还忽略段文件删除失败，失败的 `.zts` 可在下次启动时重新被索引。[方案的 purge 顺序](/Volumes/data/work/ZeroTrack/docs/CONCURRENT_UPLOAD_AND_OPTIMIZATION_PLAN.md:282) · [tracker.rs，现有 purge](/Volumes/data/work/ZeroTrack/crates/zerotrack-core/src/tracker.rs:471) · [store.rs，删除与换代](/Volumes/data/work/ZeroTrack/crates/zerotrack-store-mmap/src/store.rs:1802)

**修订要求。** 为每一代建立 `Reserved → Leased → InFlight → Completing → Done/Expired` 的单一裁决路径。完成与过期只能有一方赢；完成中的租约仍有所有者。Store 返回 `Applied / Stale / RetryableIo`，调度器据此决定后续副作用。purge 先在协调层关闭派发、换代，再等旧构造/完成操作越过屏障，处理 Store 和平台任务，最后开放新一代。旧 guard 按 ID 移除自身。明确 purge 返回时对“已提交网络的请求”能保证到哪一层。现有 `scheduler.lock() → store.stats()` 是真实嵌套；新增 Store 回调或 guard 的 `Drop` 时，禁止在持 Store 锁或同一 scheduler 锁时重入。可先采用串行化这些状态转移的协调器，HTTP 和重编码继续并行。[tracker.rs，嵌套取 stats](/Volumes/data/work/ZeroTrack/crates/zerotrack-core/src/tracker.rs:209) · [store.rs，内部 `io_lock → inner` 顺序](/Volumes/data/work/ZeroTrack/crates/zerotrack-store-mmap/src/store.rs:165)

### P0-3．尾批带上 `pending=0`，服务端仍可能永久停在旧快照

这是推翻“服务端零修改且所有静默 Boot 收敛”的最小反例。设同一 Boot、单批预算只装一段，重试打回同一 ingest 实例，L1 条目仍在。

| 顺序 | 客户端与服务端发生的事 | 服务端最新快照 |
|---|---|---|
| 1 | Normal 段 A 已提交，ACK 丢失 | `rev=1, H=1, P=0` |
| 2 | 新增 Critical 段 B。A 过期归还后，B 优先发送并成功。B 的快照把本地 A 算作 pending | `rev=2, H=2, P=1` |
| 3 | A 成为唯一尾段，重租后发送 `rev=3, H=2, P=0`。A 的 chunk 未变，摘要与第一次相同 | L1 直接回 ACK，仍是 `rev=2` |
| 4 | 客户端删除 A，Boot 静默 | `R=2, P=1, delta=0, BACKLOG` |

`compute_batch_digest` 只包含身份和 chunk 清单。快照受 HMAC 保护，但不参与摘要。ingest 的 L1 和 singleflight 都按摘要合并，可以在新快照进入 sink 之前返回成功。`argMax(snapshot_rev)` 只能比较实际写入的快照。现有单测甚至明确要求重租同一内容的摘要相等。[envelope.rs，摘要](/Volumes/data/work/ZeroTrack/crates/zerotrack-proto/src/envelope.rs:54) · [envelope.rs，快照和 HMAC](/Volumes/data/work/ZeroTrack/crates/zerotrack-proto/src/envelope.rs:170) · [server.rs，L1 与 singleflight](/Volumes/data/work/ZeroTrack/tools/zt-ingest/src/server.rs:270) · [deterministic_sim.rs，重试摘要断言](/Volumes/data/work/ZeroTrack/crates/zerotrack-core/tests/deterministic_sim.rs:86)

**修订要求。** 如果保留强收敛目标，区分“事件内容已提交”和“此 Boot 的快照版本已提交”。相同摘要携带更高 revision 时，需要持久化新快照后再确认，等待同一摘要的 singleflight 调用者也必须满足各自的 revision。尾段可能被淘汰或隔离，所以还需可重试、可持久化的终态载体；现有 v3 编码器拒绝零段 envelope。若本期坚持服务端零改动，可先交付跨 Boot 并发，将终态 SLA 明确限定为**最后快照确有载体且已进入 sink**，删除“所有静默 Boot 均 HEALTHY”的验收项。[envelope.rs，零段检查](/Volumes/data/work/ZeroTrack/crates/zerotrack-proto/src/envelope.rs:102) · [方案已承认的尾段淘汰场景](/Volumes/data/work/ZeroTrack/docs/CONCURRENT_UPLOAD_AND_OPTIMIZATION_PLAN.md:157)

### P0-4．`unexplained_delta` 的不等式有前提，不能作为无误报、无漏报证明

`compute_snapshot_locked` 做对了两件事：按 `target_boot` 过滤全部段，只对当前 Boot 加 active 与 sealing，再减本批。在事件唯一、本地守恒、读取的副本已包含所有既往 ACK、最新快照确已入库的前提下，方案的不等式成立。源码还揭示出三种不同的失效方式。[store.rs，计算 pending 和高水位](/Volumes/data/work/ZeroTrack/crates/zerotrack-store-mmap/src/store.rs:954) · [SQL，bitmap 与 argMax](/Volumes/data/work/ZeroTrack/migrations/clickhouse/002_replicated.sql:96)

| 现象 | 最小反例 | 应如何验收 |
|---|---|---|
| **瞬时误报** | JP 已确认 seq 1；US2 尚未复制到该状态，先本地接收 seq 2 及 `H=2,P=0,D=0`。此时 US2 本地 `R=1`，视图给出 `CONFIRMED_GAP_LOSS`，复制追平后归零。sink 请求没有显式设置写 quorum，查询会返回第一个成功副本的结果。 | 区分副本局部观测与复制追平后的终态，告警加入复制健康及复核条件。核查部署 profile 的实际 quorum。 |
| **真实缺口被遮蔽** | seq 1 已入库但 ACK 丢失，后来被配额显式淘汰；seq 2 发生未解释丢失；seq 3 送达。此时 `H=3,R={1,3},P=0,D=1`，公式仍得 0，因为 seq 1 同时占用了 R 和 D。 | 精确审计需要丢弃序号范围或独立事件清单。只保留计数时，把零差额定义为“当前计数未发现缺口”。 |
| **本地物理条数重复** | 413 拆段的左子文件已写、右子文件未写便崩溃；重启同时索引父段和左子段。封段后、重置 mmap 前崩溃也可同时恢复 `.zts` 和原帧。快照加的是 `header.event_count`，服务端 bitmap 加的是唯一 seq。 | 为拆段/封段增加可恢复的提交记录，或恢复时按来源 chunk/逻辑事件去重。测试同时断言物理次数、唯一集合和 pending。 |

另外，`health_status` 会先判断 `EXPLICIT_DROP`，再判断 `BACKLOG`。存在已解释淘汰且计数正确的排空 Boot，正确终态就是 `EXPLICIT_DROP`。方案要求它变成 `HEALTHY`，会迫使实现掩盖真实淘汰。[sink.rs，写入与副本查询](/Volumes/data/work/ZeroTrack/tools/zt-ingest/src/sink.rs:358) · [sink.rs，查询副本选择](/Volumes/data/work/ZeroTrack/tools/zt-ingest/src/sink.rs:406) · [store.rs，拆段发布](/Volumes/data/work/ZeroTrack/crates/zerotrack-store-mmap/src/store.rs:1668) · [store.rs，恢复全部原帧](/Volumes/data/work/ZeroTrack/crates/zerotrack-store-mmap/src/store.rs:726) · [SQL，健康状态优先级](/Volumes/data/work/ZeroTrack/migrations/clickhouse/002_replicated.sql:177)

### P0-5．账本的“先写后删”没有失败原子性，dirty bit 会放大问题

**两个方向都存在反例。** 一是账本写入失败，`finish_quota_evictions_unlocked`、`enforce_quota_inner` 和 `quarantine_segment` 均以 `let _ = ...` 忽略失败并继续删段或移走文件。二是账本成功、unlink 前崩溃，重启重新索引原段，它可能既记一次 drop，又被上传或再次计 drop。三个路径里的“先”只描述调用顺序。另有锁内和锁外两套 writer，只有后者使用 `io_lock`，两者还会打开相同的 `.tmp_boot_ledger.bin` 或 `.tmp_meta.bin`。这也影响 `snapshot_rev` 的单调持久化。[锁外删除](/Volumes/data/work/ZeroTrack/crates/zerotrack-store-mmap/src/store.rs:193) · [锁内删除](/Volumes/data/work/ZeroTrack/crates/zerotrack-store-mmap/src/store.rs:1103) · [隔离](/Volumes/data/work/ZeroTrack/crates/zerotrack-store-mmap/src/store.rs:1738) · [临时文件命名](/Volumes/data/work/ZeroTrack/crates/zerotrack-store-mmap/src/store.rs:249) · [锁内元数据 writer](/Volumes/data/work/ZeroTrack/crates/zerotrack-store-mmap/src/store.rs:521)

**修订要求。** 一个元数据文件使用同一条串行提交通道；记录带 Boot、segment ID、原因及事务序号的淘汰意图，成功提交后再 unlink。恢复时按 ID 幂等完成删除和记账。写失败保留可恢复的待处理状态并上报。节流使用 `dirty_generation / persisted_generation`，只清理已经写成功的代次，同时覆盖 `max_seq`、drop 和 prune 的变更。区分 Standard 的进程崩溃语义与 Durable 的文件和目录同步语义。**这项正确性修复应移到并发上线前，账本体积优化仍可留在 P2。** [耐久性模式](/Volumes/data/work/ZeroTrack/crates/zerotrack-store-mmap/src/backend.rs:7) · [原节流提案](/Volumes/data/work/ZeroTrack/docs/CONCURRENT_UPLOAD_AND_OPTIMIZATION_PLAN.md:493)

### P0-6．OPT-3 的 SQL 与现有写入链不兼容，回滚步骤有不存在的表名

实际写入链是 `zt-ingest → zerotrack.zt_ingest_batches → mv_ingest_to_events → zerotrack.zt_events`，同一源表还有独立的 status MV。实际明细表是 **14 列**，包括 `event_time`、`client_ts`、`server_recv_ts`、`client_ip`，替换版本为 `server_recv_ts`。示例新表是 **12 列**，引入 `event_ts_ms` 和 `received_at`，省掉版本参数。按原文执行，`UNION ALL SELECT *` 首先就会遇到列数不一致。即使绕过该步骤，`INSERT SELECT *` 和线上 MV 也没有经过兼容映射。修改 ingest 所写“目标表”还可能绕开整个派生链。[线上 DDL 与 MV 投影](/Volumes/data/work/ZeroTrack/migrations/clickhouse/002_replicated.sql:41) · [sink.rs，真实 INSERT](/Volumes/data/work/ZeroTrack/tools/zt-ingest/src/sink.rs:359) · [方案新表及切换 SQL](/Volumes/data/work/ZeroTrack/docs/CONCURRENT_UPLOAD_AND_OPTIMIZATION_PLAN.md:407)

**切换反例。** 推荐流程把 `zt_events_daily` 改名为 `zt_events` 后，回滚仍执行 `EXCHANGE ... AND zt_events_daily`，第二个名字已不存在；先创建的查询视图也仍引用该名字。多表 `RENAME` 可能部分成功。单对 `EXCHANGE` 的原子性限于支持它的数据库引擎及本节点操作，JP 和 US2 不会因为同时提交或 `ON CLUSTER` 而获得一个跨机房提交点。回填结束后、切换前进入旧表的最后一批，同样没有被原 SOP 覆盖。[方案 Step 2–4](/Volumes/data/work/ZeroTrack/docs/CONCURRENT_UPLOAD_AND_OPTIMIZATION_PLAN.md:434) · [ClickHouse RENAME](https://clickhouse.com/docs/reference/statements/rename) · [EXCHANGE 的引擎限制](https://clickhouse.com/docs/reference/statements/exchange) · [分布式 DDL 的执行语义](https://clickhouse.com/docs/reference/statements/distributed-ddl)

**建议改成可演练的切换步骤。**

1. 两端分别记录版本、数据库引擎、三张表及两个 MV 的 `SHOW CREATE`、UUID、Keeper 路径、`{shard}/{replica}` 和复制队列。仅凭仓库 DDL 无法判定存量库的引擎、分区或 MV 绑定行为。
2. 从真实明细 DDL 建独立命名的日表，保留全部列、类型、时区、排序键、版本列和 TTL，使用独立 Keeper 路径。同一 shard 双副本共享该路径并使用不同 replica 名。在每个能接受源表 INSERT 的节点部署显式指向日表的新 MV，保留旧链；分别从两端写标记批验证两个目标及 status。增量 MV 由源 INSERT 触发，不能依赖复制过来的历史 part 重放派生。[ClickHouse 增量 MV 语义](https://clickhouse.com/blog/10-best-practice-tips)
3. 建立双写覆盖水位，从旧明细按**显式列**在每个 shard 回填一次。用稳定时间边界加重叠复核，或短暂排空在途 INSERT 后取边界。按日校验事件键双向差集、选定版本和内容摘要，等待两端复制追平。源 `zt_ingest_batches` 只有 6 小时 TTL，不能承担 30 天历史回填。[源表 TTL](/Volumes/data/work/ZeroTrack/migrations/clickhouse/002_replicated.sql:35)
4. 优先切稳定读视图或读路由，观察期保留双写，使回滚有持续更新的旧目标。若必须保留物理表名，单列 `EXCHANGE` 路径，在目标版本验证交换前后 MV 实际落表，逐节点记录完成状态，并验证切换期间的新数据可回读。只有确认消费者已迁移、差集为空、回滚窗口结束，才清理旧表。

# 三、P1 重要设计隐患与边缘竞态

| 风险 | 最小反例与可落地修复 |
|---|---|
| **1500 ms 故障归并与主站探测** | 同轮 A、B 在 `t=0` 和 `t=1600ms` 超时，当前阈值为 2，同一轮便触发切流。反过来，首次失败的本地退避最低约 1 秒，真正的新尝试也可能在 1500 ms 内被吞掉。按派发时的 `endpoint_epoch + failure_round` 归并，发生一次决策就关闭该轮。新尝试才推进轮次。探测到期后停止补充备机槽，等 reservation、在途和完成中操作排空，再原子预留唯一 probe。否则满载备机可无限推迟探测，或遗漏构造中的备机请求。探测的成功、失败、过期、取消均须按 probe ID 归还所有权。[方案去重与探测](/Volumes/data/work/ZeroTrack/docs/CONCURRENT_UPLOAD_AND_OPTIMIZATION_PLAN.md:235) · [现有 probe 选择](/Volumes/data/work/ZeroTrack/crates/zerotrack-core/src/scheduler.rs:240) · [现有故障分类及轮转](/Volumes/data/work/ZeroTrack/crates/zerotrack-core/src/scheduler.rs:493) |
| **迟到 200 可解除 429 或 401** | A 收到 `429 Retry-After=60`，B 的旧 200 晚到；现有 `Committed` 清零服务端和本地 deadline。A 收 401 后，B 的旧 200 同样可清 auth 计数并把 `PausedAuth` 改成 `Waiting`。把限流截止、auth 暂停、网络及完成结果分别存储，再派生可发送状态。429 按明确定义的作用域取最大期限，普通成功不能提前解除；带 `Retry-After` 的 503 也需传递。三端统一解析秒数与 HTTP-date，先校验再做饱和换算。现有 scheduler 对 Retry-After 有 10 分钟上限，文档应明确策略。[scheduler.rs，成功重置](/Volumes/data/work/ZeroTrack/crates/zerotrack-core/src/scheduler.rs:462) · [Swift 429](/Volumes/data/work/ZeroTrack/sdks/apple/Sources/ZeroTrack/ZeroTrack.swift:561) · [Kotlin 429](/Volumes/data/work/ZeroTrack/sdks/android/src/main/kotlin/com/zerotrack/ZeroTrack.kt:451) · [RFC 9110 §10.2.3](https://www.rfc-editor.org/rfc/rfc9110.html#section-10.2.3) |
| **`auth_refresh_generation` 未绑定实际凭据** | A、B 携 token v1。A 的 401 引发刷新得到 v2，B 的旧 401 随后到达。若 generation 在收到 401 时才读取，B 会再次触发刷新。应在复制 token 时原子取得其 generation，写入 reservation；同一代只发出一个 `RefreshAuth`，刷新完成携带请求 ID，迟到 401 仅归还数据。现有回调只有 `ok: bool`，测试应保留“同一代四个 401 只算一次、四次独立有效刷新失败仍能进入退避”两条性质。`KEY_UNKNOWN` 还应交给密钥恢复策略，单换 token 可能无效。[tracker.rs，取 token](/Volumes/data/work/ZeroTrack/crates/zerotrack-core/src/tracker.rs:289) · [scheduler.rs，刷新及阈值](/Volumes/data/work/ZeroTrack/crates/zerotrack-core/src/scheduler.rs:572) · [UniFFI 刷新入口](/Volumes/data/work/ZeroTrack/bindings/zerotrack-uniffi/src/lib.rs:366) · [ingest 的 KEY_UNKNOWN](/Volumes/data/work/ZeroTrack/tools/zt-ingest/src/server.rs:254) |
| **签名配置可在并发回调间回滚** | 当前版本 9，A 带 11、B 带 10，都基于 9 验签通过，A 先 store、B 后 store，最终回到 10；endpoint 和磁盘淘汰副作用还可分别以不同顺序执行。锁外验签，单一提交者在发布前重比 `(epoch,version)`，配额和端点副作用也按获胜版本顺序执行。旧签名缺字段可兼容新客户端；旧客户端重建 JCS 时会省略未知的新字段，无法验证带该字段的新签名，发布须按能力分流。[tracker.rs，load/verify/store 与副作用](/Volumes/data/work/ZeroTrack/crates/zerotrack-core/src/tracker.rs:363) · [config.rs，手工 JCS](/Volumes/data/work/ZeroTrack/crates/zerotrack-core/src/config.rs:111) · [版本校验](/Volumes/data/work/ZeroTrack/crates/zerotrack-core/src/config.rs:201) |
| **413/400 可能隔离健康数据或无限重组坏批** | 413 拆段时，`Ok(None)` 和包括磁盘 I/O 在内的 `Err(_)` 都进入 `OversizeSingleChunk` 隔离。另一个槽可在 learned cap 更新前重租刚归还的大包。先安装按目标作用域的单调 cap，再释放段；依据已登记的实际 body 长度，区分单 chunk、深度上限、过期和可重试 I/O。400 无 `bad_segment_ids` 时只是整批 NACK，两个段下轮仍可原样组包。设置二分或强制单段的隔离计划；把熔断计数和隔离授权放入同一决策。当前 Swift、Kotlin、C 的常规路径都给空 ID。[tracker.rs，413/400](/Volumes/data/work/ZeroTrack/crates/zerotrack-core/src/tracker.rs:394) · [协议拆段边界](/Volumes/data/work/ZeroTrack/crates/zerotrack-proto/src/segment.rs:471) · [Swift](/Volumes/data/work/ZeroTrack/sdks/apple/Sources/ZeroTrack/ZeroTrack.swift:554) · [Kotlin](/Volumes/data/work/ZeroTrack/sdks/android/src/main/kotlin/com/zerotrack/ZeroTrack.kt:443) · [C ABI](/Volumes/data/work/ZeroTrack/bindings/zerotrack-c/src/lib.rs:467) |
| **尾批屏障只在附加条件下有进展** | 同 Boot 恰有两段、一段一批，即使 `cwnd=4`，第二段也必须等第一段完成。若尾载体是 Wi-Fi-only Normal，设备一直蜂窝则无有限收敛时间。每一笔租约有 TTL，也无法证明不断补入新租约后该 Boot 的 `leased` 单调递减。当前每次 ACK 会刷新**所有优先级**的 `last_send_at_ms`，持续的 Critical ACK 可让低于阈值的 Normal 永远不到周期。按实际发送优先级更新计时，或按最老待发事件设绝对截止；给历史 Boot 和待收尾 Boot 定义公平机会。统计可租与屏障阻挡应分开，`pop()` 后重算实际批数和字节。[屏障算法](/Volumes/data/work/ZeroTrack/docs/CONCURRENT_UPLOAD_AND_OPTIMIZATION_PLAN.md:115) · [全部优先级计时重置](/Volumes/data/work/ZeroTrack/crates/zerotrack-core/src/scheduler.rs:479) · [Normal eligibility](/Volumes/data/work/ZeroTrack/crates/zerotrack-core/src/scheduler.rs:668) |
| **1 MiB 既没有预留，也不是 RSS 上界** | 已有 900 KiB，再批一笔 256 KiB，检查旧总量仍通过；多个并发 builder 可都看到零。远配允许单 envelope 达 1 MiB，打包又始终允许首段超过预算。全量字典、token 和每段前缀可超过固定 512 B，编码还同时持有段、解析出的密文副本、`tail_body` 和最终 wire。按剩余额度预留完整编码预算，登记前校验实际值，超限有明确退路。另设平台真实请求数和内存水位，直到网络任务释放 body 才归还其预算。[config.rs，上限](/Volumes/data/work/ZeroTrack/crates/zerotrack-core/src/config.rs:9) · [store.rs，首段预算例外](/Volumes/data/work/ZeroTrack/crates/zerotrack-store-mmap/src/store.rs:1506) · [envelope.rs，编码分配](/Volumes/data/work/ZeroTrack/crates/zerotrack-proto/src/envelope.rs:150) · [segment.rs，解析复制](/Volumes/data/work/ZeroTrack/crates/zerotrack-proto/src/segment.rs:443) |

**移动端与 FFI 还需要四项配套修订。**

1. **唤醒链路。** Swift、Kotlin 已在调用 `nextDirective` **之前**读取壳层序号，并在条件锁下比较后入睡，这一顺序应保留。两端比较的都是本地 `lastWakeGen`，会忽略 directive 中的 Rust `wake_gen`。只调用 Rust `bump_wake()` 无法叫醒平台。可复现的漏唤醒是：上一笔 Normal 刚唤醒过，随后清空并进入 Idle，100 ms 内又来一笔 Normal，前沿节流吞掉唯一通知。应保证空转非空必通知，或节流时补一次尾沿通知。HTTP 完成、异常、拒绝提交、租约归还和生命周期变化统一在状态提交后通知；lease/backoff 用单调钟，签名过期与事件时间继续用墙钟。[Swift 等待](/Volumes/data/work/ZeroTrack/sdks/apple/Sources/ZeroTrack/ZeroTrack.swift:409) · [Swift 节流](/Volumes/data/work/ZeroTrack/sdks/apple/Sources/ZeroTrack/ZeroTrack.swift:274) · [Kotlin 等待](/Volumes/data/work/ZeroTrack/sdks/android/src/main/kotlin/com/zerotrack/ZeroTrack.kt:332) · [Kotlin 节流](/Volumes/data/work/ZeroTrack/sdks/android/src/main/kotlin/com/zerotrack/ZeroTrack.kt:287) · [Rust 时钟](/Volumes/data/work/ZeroTrack/crates/zerotrack-core/src/clock.rs:18)
2. **Swift 和后台文件锁。** 现有实现用独立 `Thread`，没有 Apple 版 `drainOnceBlocking`。信号量等待超时后，底层 task 仍可运行并写回捕获变量。改为异步后，应在 `resume()` 前按 `(clientGeneration, leaseGen)` 注册任务，由一次性完成入口处理 completion、取消、调试重放和统计。退后台现在先同步 `flush()` 再申请后台时间，expiration 与八秒定时器还并发读写同一个 `bgTask`。应提前获后台断言，把封段移离主线程，以单一执行上下文结束任务一次。尤其要处理 Store 整个生命周期持有的 `.lock`：取消 HTTP 或调用 `setTaskCompleted` 都不会释放它。当前默认路径在私有 Application Support，不能据此断言每次挂起都会被杀；应区分私有与共享容器，在需要释放锁的部署中先停止新访问、排空 sealer/FFI 使用者并关闭 Store，恢复时重新加锁打开。禁止保留可写 mmap 时单独解锁。[Swift 后台入口](/Volumes/data/work/ZeroTrack/sdks/apple/Sources/ZeroTrack/ZeroTrack.swift:359) · [信号量超时](/Volumes/data/work/ZeroTrack/sdks/apple/Sources/ZeroTrack/ZeroTrack.swift:507) · [Store 长持文件锁](/Volumes/data/work/ZeroTrack/crates/zerotrack-store-mmap/src/store.rs:310) · [Apple 对 0xdead10cc 的说明](https://developer.apple.com/documentation/xcode/sigkill)
3. **Android 后台与真实并发。** WorkManager 的 `drainOnceBlocking()` 是第二个拉取者；遇 `Wait` 或冷启动时 `client == null` 就退出，`doWork()` 仍返回 success。后台 `cwnd=1` 也不会取消已在前台发出的四笔请求。改为 Worker 向同一 coordinator 提交有期限的 drain 请求，按实际积压、初始化状态和 `isStopped` 决定成功、重试或取消；多进程时校验请求的 `processTag`。`HttpURLConnection` 当前只有 connect/read 超时，没有覆盖排队、写入与整笔请求的总期限；旧连接占住线程超过 lease TTL 后，新工作确实会排队或遭拒。每请求独占连接、计入物理并发，使用可取消的整体截止时间。删除 SDK 修改宿主 `http.maxConnections` 的建议，Android 实现把它用于空闲连接池。`pushEnv` 也需保留 `simulatedOffline`，否则系统回调会覆盖模拟离线状态。[Worker 循环](/Volumes/data/work/ZeroTrack/sdks/android/src/main/kotlin/com/zerotrack/ZeroTrack.kt:311) · [固定成功返回](/Volumes/data/work/ZeroTrack/sdks/android/src/main/kotlin/com/zerotrack/ZeroTrack.kt:542) · [HTTP 设置](/Volumes/data/work/ZeroTrack/sdks/android/src/main/kotlin/com/zerotrack/ZeroTrack.kt:400) · [pushEnv](/Volumes/data/work/ZeroTrack/sdks/android/src/main/kotlin/com/zerotrack/ZeroTrack.kt:486) · [Android 连接池实现](https://android.googlesource.com/platform/libcore/%2B/cff1616/luni/src/main/java/java/net/HttpURLConnection.java) · [WorkManager 停止语义](https://developer.android.com/develop/background-work/background-tasks/persistent/how-to/manage-work)
4. **绑定与 Rust 壳。** UniFFI 已透传 `lease_gen`，但 `FfiConfig` 是按字段顺序读写的 record。增加 `Option<u8>` 仍会改变编码布局，须同步发布生成的 Swift/Kotlin 和原生库，或提供独立 setter。C 的 URL/body 由 `zt_free_directive` 释放，异步调用者应让每个请求独占 directive 或先复制，最后一个回调结束才 `zt_close`。Rust 压测壳读响应使用 `read_to_end`，只改 `Connection: keep-alive` 会等不到 EOF；建议用成熟连接池客户端并复用完整 HTTP 状态映射。当前 Rust 壳把 401/429 等大多归入不带 `Retry-After` 的通用错误，不能据此验收四端策略一致。[UniFFI record](/Volumes/data/work/ZeroTrack/bindings/zerotrack-uniffi/src/lib.rs:112) · [Swift 编解码](/Volumes/data/work/ZeroTrack/sdks/apple/Sources/ZeroTrack/Generated/zerotrack_uniffi.swift:879) · [Kotlin 编解码](/Volumes/data/work/ZeroTrack/sdks/android/src/main/kotlin/uniffi/zerotrack_uniffi/zerotrack_uniffi.kt:1752) · [C 所有权](/Volumes/data/work/ZeroTrack/bindings/zerotrack-c/src/lib.rs:343) · [C close](/Volumes/data/work/ZeroTrack/bindings/zerotrack-c/src/lib.rs:163) · [Rust 读到 EOF](/Volumes/data/work/ZeroTrack/tools/zt-cli/src/bin/zt_soak_worker.rs:125) · [Rust 状态映射](/Volumes/data/work/ZeroTrack/tools/zt-cli/src/bin/zt_soak_worker.rs:405)

# 四、P2 改进建议与简化点

**OPT-2，64 KiB mmap。** 最大帧加哨兵实际需要 `align4(48 + 128 + 65,536) + 4 = 65,716 B`。`256 KiB − 192 KiB` 只有 65,536 B，少 **180 B**。按文档自己的余量要求，软水位上限应为 **196,428 B**，并且应由 `encoded_active_frame_layout` 推导。小容量兜底判断使用当前 `user_id.len()`、payload、对齐和哨兵；仅比较 payload 会错判。常规路径仍可能等 `seal_done`、锁内扫描复制整缓冲、注册新表写字典，Durable 还同步 flush mmap。将收益表述为“消除默认配置的大事件同步直通封段”，验收记录写入 p99.9、最大值、锁等待和 sealer 滞后。[原常量](/Volumes/data/work/ZeroTrack/crates/zerotrack-proto/src/lib.rs:30) · [帧布局](/Volumes/data/work/ZeroTrack/crates/zerotrack-proto/src/mmap_frame.rs:124) · [can_fit](/Volumes/data/work/ZeroTrack/crates/zerotrack-store-mmap/src/active_buf.rs:265) · [同步 flush](/Volumes/data/work/ZeroTrack/crates/zerotrack-store-mmap/src/active_buf.rs:313) · [等待双缓冲](/Volumes/data/work/ZeroTrack/crates/zerotrack-store-mmap/src/store.rs:1391)

**OPT-2 的恢复和回滚要分别设计。** 新版读取旧版 144 KiB 头是可行的，但 `reinitialize` 明确保留原容量。应先把两个旧文件按原 offset/capacity 恢复并提交，再逐文件创建新映射并原子替换。反向回滚风险更高：旧 decoder 遇到首个 64 KiB 帧会报长度错误，扫描随即停止，后面的合法小帧也无法恢复，启动流程随后会重新初始化缓冲。仅提升文件版本也不够，旧 `open_or_create` 遇未知头会走重建。可先发布能读大帧的兼容版本，再打开大帧写入；若必须支持退回更老二进制，则使用隔离文件名并定义可恢复的降级流程。测试加入两种容量并存、替换中断、恢复中再次强杀，以及异步 sealer 写失败后计数仍反映待恢复数据。现有 worker 在失败分支也清空 sealing 计数。[读取原容量](/Volumes/data/work/ZeroTrack/crates/zerotrack-store-mmap/src/active_buf.rs:92) · [重置保留容量](/Volumes/data/work/ZeroTrack/crates/zerotrack-store-mmap/src/active_buf.rs:225) · [旧 decoder 的长度限制](/Volumes/data/work/ZeroTrack/crates/zerotrack-proto/src/mmap_frame.rs:245) · [遇错停扫](/Volumes/data/work/ZeroTrack/crates/zerotrack-store-mmap/src/active_buf.rs:207) · [sealer 失败清计数](/Volumes/data/work/ZeroTrack/crates/zerotrack-store-mmap/src/store.rs:1306)

**OPT-3，按日分区改变重放语义。** 同一事件在 UTC 午夜前后两次到达，`received_date` 不同，会进入两个日分区，后台 merge 无法跨分区消除重复；切换期间简单 `UNION ALL` 还会重复展示双写和回填数据。对外定义按事件键、按 `server_recv_ts` 选取版本的查询口径，显式验证跨日重放；使用 `FINAL` 时也需核对实际分区设置。`ttl_only_drop_parts=1` 有利于移除完全过期的 part，物理释放仍取决于后台调度、part 数及清理条件，不能承诺到点毫秒级删完整天。[实际分区及版本列](/Volumes/data/work/ZeroTrack/migrations/clickhouse/002_replicated.sql:55) · [ClickHouse 分区内合并](https://clickhouse.com/docs/concepts/features/operations/update/replacing-merge-tree) · [ClickHouse TTL 调度](https://clickhouse.com/docs/concepts/features/operations/delete/ttl)

**OPT-4，BGProcessingTask 应是机会式补传。** 宿主除 permitted identifier 外还需开启 `UIBackgroundModes=processing`，在应用启动完成前对每个 identifier 注册一次，并处理注册/提交失败。系统决定何时运行，`requiresNetworkConnectivity` 也不能表达 Wi-Fi-only。`minPendingBytes` 应作预约阈值，避免“剩余 1 条 Critical，小于 256 KiB，就被判定排空成功”。expiration 先停止该任务所属的派发，由一次性状态转移处理取消与迟到 completion，区分系统取消和端点故障，以免取消四笔请求触发 failover。冷启动、首次解锁前文件不可用、前台重新接管和 expiration 同时到达，都应进入真机验收。[方案后台契约](/Volumes/data/work/ZeroTrack/docs/CONCURRENT_UPLOAD_AND_OPTIMIZATION_PLAN.md:472) · [实际文件保护级别](/Volumes/data/work/ZeroTrack/sdks/apple/Sources/ZeroTrack/ZeroTrack.swift:82) · [Apple 注册要求](https://developer.apple.com/documentation/backgroundtasks/bgtaskscheduler/register%28fortaskwithidentifier%3Ausing%3Alaunchhandler%3A%29) · [Apple 后台处理能力](https://developer.apple.com/documentation/backgroundtasks/bgprocessingtask/)

**OPT-5，硬顶与编码尺寸存在可直接验证的矛盾。** 磁盘格式是 `12 + 48 × N` 字节，1024 项为 **49,164 B，比 48 KiB 多 12 B**。writer 能保留超过 512 个有段 Boot，reader 却只读 `min(count, 256×2)`；第 513 个起可能丢掉已有 drop 记录。当前策略只在总数超过 256 时剪枝，所以排空到个位数也不推出文件 `<1 KiB`。若有 1025 个各持一小段的 Boot，“1024 硬顶”和“保留全部活跃条目”不可同时成立。建议先修 reader，按文件长度校验全部记录；为无段历史设独立保留目标，为有段 Boot 保留完整证据。若业务确需绝对上限，明确整 Boot 退役和最终状态交付的代价。还需在删除最高序号前保住高水位，例如 seq 2 Critical 先 ACK、seq 1 Normal 留盘后重启，仅靠残段会将历史 `H` 重建成 1。[reader 上限](/Volumes/data/work/ZeroTrack/crates/zerotrack-store-mmap/src/store.rs:463) · [剪枝与编码](/Volumes/data/work/ZeroTrack/crates/zerotrack-store-mmap/src/store.rs:534) · [历史高水位来源](/Volumes/data/work/ZeroTrack/crates/zerotrack-store-mmap/src/store.rs:998)

**性能目标应统一计量口径。** 按默认 3 槽、256 KiB 满包、900 ms 每轮计算，忽略所有开销的 wire 上限约 **853 KiB/s**，已低于文档 `≥900 KiB/s` 的下界。若目标是原始事件吞吐，则需要给出压缩比、批次填充率和 ACK 后去重的有效事件数。配额同理，源码的 20 MiB 是已索引 sealed 文件的软阈值，Critical 有 25% 余量，leased 段不能淘汰，`stats()` 也不计 mmap、临时文件且把 quarantine 报为 0。建议分别验收逻辑积压、目录实际占用和进程峰值内存。[验收指标](/Volumes/data/work/ZeroTrack/docs/CONCURRENT_UPLOAD_AND_OPTIMIZATION_PLAN.md:528) · [Critical 余量](/Volumes/data/work/ZeroTrack/crates/zerotrack-store-mmap/src/store.rs:1062) · [磁盘统计口径](/Volumes/data/work/ZeroTrack/crates/zerotrack-store-mmap/src/store.rs:1786)

# 五、值得肯定的设计点与修订后的实施建议顺序

值得保留的三个决定是：**保持单 envelope 单 `(boot_id,key_id)`、在 Store 锁内选择候选并生成快照、让平台只负责传输而由 Rust 裁决结果**。前两项和真实协议及存储所有权吻合，第三项能让四个平台共享同一套退避、隔离和审计规则。增加 `unleased_segments/bytes` 也有明确价值，应分别用于“现在可派发多少”和“总共还欠多少”两个判断。[envelope 所有权检查](/Volumes/data/work/ZeroTrack/crates/zerotrack-proto/src/envelope.rs:117) · [同锁生成快照](/Volumes/data/work/ZeroTrack/crates/zerotrack-store-mmap/src/store.rs:1563) · [现有 PriorityStats](/Volumes/data/work/ZeroTrack/crates/zerotrack-store-mmap/src/backend.rs:97)

| 顺序 | 建议交付 | 能决定是否进入下一阶段的验证 |
|---|---|---|
| 1 | 修复现有单槽下也存在的租约清理、purge、账本及快照确认问题 | 构造失败后无孤儿租约；ACK/expiry 两种先后顺序；purge 穿越构造和回调；账本写失败、写后删前强杀；真实 ingest 重现并修复 A/B/A 尾批反例。 |
| 2 | 先开放**跨 Boot**并发，同 Boot 暂限一笔，明确旧服务端的收敛边界 | 真实四个历史 Boot 乱序提交；并发 429→200、401→刷新→旧 401、超时相隔 1600 ms、配置 11→10；缩窗后没有新增越限派发。 |
| 3 | 接入四端单 coordinator、物理请求上限和生命周期管理 | 在“读序号—规划—入睡”之间注入通知；WorkManager 冷启动及停止；iOS 后台到期与 completion 竞争；Rust 长连接响应不关闭；重放请求每租约只完成一次。 |
| 4 | 在稳定基线上开放同 Boot 流水线、尾批屏障及 64 KiB 写入 | 单 Boot 两段与多段、不同 key/priority、尾段淘汰、413 父子共存、旧 mmap 升降级；同时核对事件唯一集合、最高已提交 revision、pending 和 drop。 |
| 5 | 独立演练 ClickHouse 双副本迁移，再决定放量与账本节流 | 两机房交错写入、复制延迟、跨日重放、部分节点切换失败，以及切换后新写入的回滚可见性。按键差集和内容验证通过后再退役旧链。 |

最值得先补的测试是**真实 ingest 的重复摘要携带新快照**，以及**账本持久化失败后重启**。现有恢复测试用 `BTreeSet` 验证序号存在，部分用例靠离开作用域模拟崩溃，而 `MmapStore::drop` 会等待 sealer；这些测试能发现遗漏，却不能覆盖物理重复、任意崩溃点或快照被去重层吞掉。把这两类测试移到并发编码之前，才能让后续吞吐提升建立在可验证的正确性上。[现有恢复断言](/Volumes/data/work/ZeroTrack/crates/zerotrack-store-mmap/tests/recovery_and_invariants.rs:142) · [Store 析构](/Volumes/data/work/ZeroTrack/crates/zerotrack-store-mmap/src/store.rs:211) · [现有 ingest 端到端测试入口](/Volumes/data/work/ZeroTrack/tools/zt-ingest/tests/e2e_closed_loop.rs:25)
