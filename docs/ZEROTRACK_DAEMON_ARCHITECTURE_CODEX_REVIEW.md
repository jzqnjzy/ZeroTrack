# ZeroTrack daemon v1.1 形式化架构评审

**结论：暂缓按现文档启动 M0。** 业务进程写本地 Spool、daemon 独立上传的拆分值得保留。阻塞开工的是几个会固化进磁盘格式和 SDK ABI 的决定：谁有权发布和删除数据，`track()` 成功究竟承诺什么，重启后如何保持事件身份与 nonce 唯一，以及一个 ACK 能退休哪些字节。把这些问题留到 M1，会出现 SDK 已经返回成功、daemon 却无法恢复或正确对账的情况。[M0/M1 原验收条件](./ZEROTRACK_DAEMON_ARCHITECTURE.md:333)

评审对象是工作树中的 v1.1 草案，源码基线为 `d5d43c8`。已核对指定的四份文档、三个源码模块，并追到实际分配序号和计数器的 `zerotrack-store-mmap`、实际计算对账结果的 ClickHouse 迁移。当前 workspace 尚无 `zerotrack-spool` 或 `zerotrack-daemon` 实现。下列交错是由设计允许的故障轨迹，涉及已有实现的地方单独标明。验证中运行了仓库已有的预编译协议 golden vectors，7/7 通过，并对三批 ACK 顺序做了内存穷举。没有执行 Linux 断电、systemd 或真实 ClickHouse 故障演练。[Workspace 成员](../Cargo.toml:3) · [协议测试](../crates/zerotrack-proto/tests/golden_vectors.rs:134)

## P0 · 开工前必须修订

### P0-1　目录先可见、writer 后加锁，回收器能删除活跃 boot

**最小交错**　① SDK 创建最终目录和 `writer.lock`，在 `open` 与 `flock` 之间被抢占。② daemon 打开同一文件，取得 EX 锁，按文档立即解锁并标记 `ORPHAN_DRAINING`，扫描结果为空。③ SDK 取得 EX 锁，写入 meta 和事件并返回成功。④ daemon 按先前的空扫描递归删除目录。即使 SDK 仍持有段 FD，后续写入也可能成功，数据却已没有可供重启发现的路径。这个反例无需回收器把“锁文件不存在”误判为孤儿。[设计 §3.1](./ZEROTRACK_DAEMON_ARCHITECTURE.md:118) · [Linux `flock(2)`](https://man7.org/linux/man-pages/man2/flock.2.html) · [Linux `unlink(2)`](https://man7.org/linux/man-pages/man2/unlink.2.html)

**修订**　同一文件系统内使用不可消费的 staging 目录。SDK 先持有 writer 锁，完成并校验 meta、首段和必要同步，再以不覆盖已有目录的原子操作发布 boot。daemon 只消费已发布目录。回收器取得稳定 inode 上的 EX 锁后一直持有，重新核对身份、终态账本和排空条件，再移入独占回收区删除。锁文件缺失、权限错误、元数据不全均进入可诊断状态。未发布 staging 的清理由单独的创建者仲裁处理。

### P0-2　`O_APPEND` 无法把“追加、判短写、回滚、占号”合成一次提交

在本机支持相应语义的普通文件上，`O_APPEND` 将定位 EOF 与**一次写调用**绑定，`write()` 和 `writev()` 仍可短写。文档的单 writer 前提若真正成立，daemon 只读本身不会制造第二个追加者。危险来自 fork 后沿用 SDK、Core 与 RT flusher 没共用同一提交锁，以及批内完整前缀已被读走。[设计 §3.2](./ZEROTRACK_DAEMON_ARCHITECTURE.md:152) · [RT 的 `writev` 路径](./ZEROTRACK_DAEMON_ARCHITECTURE.md:173) · [Linux `write(2)`](https://man7.org/linux/man-pages/man2/write.2.html) · [Linux `open(2)`](https://man7.org/linux/man-pages/man2/open.2.html)

- **两个 writer**　W1 记下 EOF=`x`，仅写入半帧。W2 追加完整帧并返回成功。W1 执行 `ftruncate(x)`，连 W2 的成功帧一起删除。进程内 mutex 不能串行化 fork 后的两个进程。
- **一个 writer 也会失败**　`writev(F1,F2)` 写完 F1 和半个 F2。daemon 验证并上传 F1。若 flusher 按“本次调用失败”截回批首并复用 F1 的序号，服务端会看到同一事件键对应两份内容。若整批消耗序号，未提交的 F2 又造成空洞。

**修订**　限定本地受支持文件系统，每个 boot 只有一个可写进程，fork 子进程沿用旧句柄时返回明确错误，子进程通过受支持的初始化路径取得新 boot。Core、RT、切段共用提交仲裁。短 `writev` 按**完整帧前缀**提交，只允许处理未发布的残尾，失败返回已提交条数；`ftruncate` 或同步失败则冻结该段。更易验证的 M0 做法是 daemon 只消费已封段文件，孤儿接管时再解析 active 段。已有 RT 存储确实是逐条成功后推进 `next_event_seq` 和 `committed_count`。[现有前缀提交实现](../crates/zerotrack-store-mmap/src/store.rs:969)

### P0-3　EOF、切段、持久 ACK 缺少共同提交点

**最小交错**　段 N 的末批 X 慢，N+1 的批 Y 先成功。若按 Y 的 `(seg,offset)` 推进 `.daemon.ack`，N 又已读到 EOF，daemon 即可按文档删除 N。随后 X 失败或 daemon 崩溃，重启从 N+1 恢复，X 永久缺失。单段内两个出口乱序也成立。对三个连续区间穷举全部 6 种回执顺序，“取最大成功位置”在 5 种顺序中的某个中间状态会越过缺口，“只推进连续前缀”在该模型中为 0 种。[设计 §3.1](./ZEROTRACK_DAEMON_ARCHITECTURE.md:120) · [现有 Core 的租约和 digest 检查](../crates/zerotrack-core/src/tracker.rs:1010)

**修订**　区分读取位置、已提交区间集合、可回收连续前缀。每个租约绑定 boot、段代次、起止帧边界、固定出口和批身份。迟到回执必须匹配当前租约；跨段前必须证明旧段已封存、知道其最终长度，并已处置全部区间。M0 可把同一 boot 限制为一个顺序在途批，跨 boot 继续并行。恢复时验证 ACK 的版本、校验、boot、段代次和帧边界，越界或损坏时保守重放并告警。

**断电边界**　`write → Ok → SIGKILL` 与 `write → Ok → 整机掉电` 有不同结果。前者的完整页缓存帧通常可由另一进程读取，后者可能丢失。文档给 ACK 的 `fsync(tmp) → rename` 也缺少父目录 `fsync`。应明确 Standard 的进程崩溃承诺；Durable 必须在返回成功前完成数据和必要目录同步。ACK、封段发布、删除分别规定顺序：先使替代数据或远端收据成立，再持久化本地提交记录及目录，最后删除源文件并按恢复协议同步目录。任一步失败都保留可重放来源。[总架构耐久性矩阵](./ARCHITECTURE.md:21) · [Linux `fsync(2)`](https://man7.org/linux/man-pages/man2/fsync.2.html)

### P0-4　daemon 可以代理多个 boot，但一个普通 Envelope 只能代表一个归属域

**最小交错**　业务 B1、B2 各自产生 `seq=1`。把两份已封段数据装入同一 Envelope，编码器会因 `boot_id` 不同返回 `DomainMismatch`；同 boot 混 `key_id` 也被拒。若为通过校验而把两条原始记录重封到同一 daemon boot、保留 `seq=1`，服务端事件主键碰撞。若改调 `ZeroTrackCore::track()`，它又会从自己的 store 取 boot、序号、用户和当前时间，无法保持原事件身份，且直接拒绝 `BestEffort`。[Envelope 编码校验](../crates/zerotrack-proto/src/envelope.rs:156) · [网关按 `(app_id,key_id)` 查钥](../tools/zt-ingest/src/server.rs:241) · [Core 接纳路径](../crates/zerotrack-core/src/tracker.rs:593)

**修订**　boot 发布时冻结 `app_id、install_id、boot_id、key_id` 和授权目的地。草案 meta 缺少 `install_id`，故障矩阵却依赖 `host_install_id`。为它定义唯一创建者或原子“不存在才发布、竞争者重读赢家”的初始化；把确定值记入每个 boot。已有 `load_or_create_install_id()` 是先读、后生成、再替换，两个首次启动者都读到缺失后可以先后发布不同 ID，不能原样作为跨进程初始化证明。daemon 按四元组分批，按 priority 封 `.zts`，保留每条原始记录，携带本批字典，校验名称碰撞。4 MiB ZSP 段还须拆到现有 **1 MiB 单段原文、4 MiB 批原文、1 MiB HTTP body** 预算以内。[草案目录字段](./ZEROTRACK_DAEMON_ARCHITECTURE.md:109) · [安装 ID 实现](../crates/zerotrack-store-mmap/src/store.rs:445) · [单优先级约束](../crates/zerotrack-proto/src/segment.rs:295) · [协议大小上限](../crates/zerotrack-proto/src/lib.rs:35) · [HTTP 上限](../tools/zt-ingest/src/server.rs:232)

### P0-5　同一业务 boot 在 daemon 重启后重封，存在真实的 nonce 复用条件

**答案是有条件地会。** 实际 HKDF salt 是 `install_id || boot_id`，加密 key 的 info 还绑定 `app_id、suite、key_id`。nonce 是 `domain:u32 LE || chunk_counter:u64 LE`。`segment_id` 和 `chunk_index` 进入 AAD，均不会使 nonce 改变。`seal_segment()` 的计数器由调用者传入，proto 自身不持久化它。[HKDF 与 nonce 实现](../crates/zerotrack-proto/src/crypto.rs:27) · [实际加密调用](../crates/zerotrack-proto/src/segment.rs:357)

**最小交错**　D1 为业务 boot B 使用 `(K, Normal, 0)` 加密 X 并发出。D1 崩溃。D2 接管仍在工作的 B，以相同密钥材料派生出 K，从 0 为不同 chunk Y 加密。两次调用使用同一 `(K,nonce)`，破坏 ChaCha20-Poly1305 的保密与认证前提。是否收到 HTTP ACK 无关。**原封不动重发已生成的密文字节是安全重传**。另一个已核实的差异是总架构提到 `recovery_salt`，源码每次 open 却把恢复 counter 初始化为 0，恢复时传入旧 boot，用同一派生函数及 `Recovery` 域重封。连续恢复同一旧 boot 时，单靠区分 Normal/Recovery 不能证明恢复域内部唯一。[架构 ADR-04](./ARCHITECTURE.md:52) · [计数器初始化](../crates/zerotrack-store-mmap/src/store.rs:539) · [旧 boot 恢复](../crates/zerotrack-store-mmap/src/store.rs:1570) · [恢复封段派生](../crates/zerotrack-store-mmap/src/store.rs:1676) · [RFC 8439](https://www.rfc-editor.org/rfc/rfc8439#section-2.8)

**修订**　每个加密 epoch、每个 nonce domain 只有一个分配者。**先持久化预留区间的排他上界，再使用区间内第一个 counter**；崩溃后烧掉未用余额。计数器耗尽、已用 epoch 的账本丢失或回滚时停止重封并告警。首发前持久化不可变密文及“源帧范围 → chunk → 批”的清单，重试复用；413 按已有 chunk 拆分。`batch_digest` 包含原始段号、块号、密文长度和认证标签，重新加密或重新分块也会改变 digest，草案第 299 行的“重启后 digest 不变”需要上述清单才能成立。[摘要实现](../crates/zerotrack-proto/src/envelope.rs:93) · [免重加密拆分](../crates/zerotrack-proto/src/segment.rs:493)

### P0-6　A/B 共用序号却只有 A 进入健康视图，终态对账必然失真

**最小交错**　同一 boot 的 `1→A、2→B、3→A` 全部成功。A 上报终态 `H=3，P=0，D=0`，ClickHouse 对账 bitmap 只有 `{1,3}`，结果是 `CONFIRMED_GAP_LOSS`。若将成功的 B 记作淘汰，又会虚报损失。若热重载恰在“B 已提交、ACK 丢失”之后把同一帧改走 A，两处都会留下业务事实。[双出口设计](./ZEROTRACK_DAEMON_ARCHITECTURE.md:234) · [实际 bitmap 来源](../migrations/clickhouse/002_replicated.sql:96) · [视图计算式](../migrations/clickhouse/002_replicated.sql:175)

**现有验收也能漏掉真丢失。** 视图使用 `greatest(0,H−R−P−D)`。例如 `H=3，R={1,2}，P=0，D={2}`，序号 3 消失，序号 2 同时被计为收到和淘汰，有符号差额仍为零。运行中 ACK 丢失还会使本地 pending 与服务端 received 暂时重叠。视图按 `(app_id,install_id,boot_id)` 分组，`user_id` 来自最新快照，不能用作每个用户各自的连续序列域。[服务端对账边界](./SERVER_INGEST_ARCHITECTURE.md:430) · [实际分组与快照选择](../migrations/clickhouse/002_replicated.sql:122)

**修订**　建议 M0/M1 仅启用 A。启用 B 前须选定并持久化一种契约：在占号前分成独立逻辑流，各自拥有 boot/序号/账本；或让 B 的提交事实也按原事件键进入统一对账。每条已接纳事件固定路由版本和逻辑目的地。每个 boot 都要持久化 `H、淘汰记录、snapshot_rev`，按同一观察截面统计并扣除本批，`pending_normal` 折入 BestEffort；保留同 boot 尾批屏障，尾段被淘汰时发送已有的零段 status-sync，收到终态回执后才回收最后账本。否则 daemon 重启后从小 revision 补送，服务端仍会选择旧快照。[快照折叠](../crates/zerotrack-store-mmap/src/store.rs:1956) · [尾批屏障](../crates/zerotrack-store-mmap/src/store.rs:2934) · [终态同步回归用例](../tools/zt-ingest/tests/e2e_closed_loop.rs:544)

### P0-7　出口 A 和 B 都有无法支持“200 即可删、全链路零重复”的路径

| 已核实的路径 | 最小反例与影响 | 必须修订 |
|---|---|---|
| A 的 `zt-ingest` 在无 DSN 时使用 `MemorySink`，同样签发正常 digest 收据 | 内存接收 → SDK 删除源段 → 网关重启。唯一副本消失。 | 生产入口缺少持久 sink 时启动失败。demo 模式须显式启用，部署验收要核实 sink 类型。[入口配置](../tools/zt-ingest/src/main.rs:32) · [提交分支](../tools/zt-ingest/src/server.rs:185) |
| B 只要求 CH `200 OK`。A 的 CH sink 虽设置同步参数，却把读取响应体错误转为空串 | 收到成功响应头 → 响应体读取失败 → 空串通过异常字符串检测 → 未知提交结果被确认。普通批和终态批都有这个分支。 | 使用同步 INSERT，读完并验证执行结果，body 传输错误保留租约和源数据，按幂等协议重试。A 同时验证 HTTP 200、相应 digest 和当前租约。[普通批响应处理](../tools/zt-ingest/src/sink.rs:393) · [终态批响应处理](../tools/zt-ingest/src/sink.rs:456) · [ClickHouse HTTP 语义](https://clickhouse.com/docs/interfaces/http#http-response-codes-caveats) |
| B 的 `rtc_qos_snapshots` 和 `srv_logs` 是 `ReplicatedMergeTree`；QoS 的分钟 MV 直接 `count()` | B 首次插入成功但回包丢失 → 重启后改变批边界重发 → 两次插入均可生效，`sample_cnt` 从 1 变 2。事后对明细去重也不会撤销已累加的 MV。 | 为 B 定义稳定事件键及重试身份，在聚合之前实现幂等；或将 B 明确限定在接受重复的遥测。对分钟聚合直接验收。[QoS 表引擎](../migrations/clickhouse/004_backend_telemetry.sql:68) · [分钟 MV](../migrations/clickhouse/004_backend_telemetry.sql:104) · [日志表引擎](../migrations/clickhouse/004_backend_telemetry.sql:186) |
| A 的明细按接收日分区，`ReplacingMergeTree` 后台合并限于分区 | 同一事件午夜前提交，失去 ACK，次日经另一网关重发。两天均有明细行，健康 bitmap 仍只计一个。 | 将承诺写为“至少一次传输，按事件键逻辑去重”。精确明细查询使用跨分区归并口径。仓库的迁移已明确记录此边界。[实际分区键](../migrations/clickhouse/002_replicated.sql:57) · [跨午夜查询视图](../migrations/clickhouse/003_migrate_events_daily.sql:94) |

### P0-8　SDK 和 daemon 双侧淘汰，事件可能同时属于“已收到”和“已丢弃”

**最小交错**　daemon 租借段 S 并持有 FD。SDK 看到超额，将 S 记为淘汰并 `unlink`。daemon 仍能从原 FD 读完并上传，S 同时进入 `R` 与 `D`；若 daemon 随后失败，文件名又已消失。另一条路径是两个淘汰者都先记账再删，同一段被算两次。ZSP 允许不同优先级混写，按“最旧 Normal 段”整段删除还可能带走 Critical。[双侧淘汰设计](./ZEROTRACK_DAEMON_ARCHITECTURE.md:229) · [Realtime 子配额原契约](./REALTIME_WAITFREE_CHANNEL_DESIGN.md:226)

**修订**　固定一个段退休权威。SDK 在没有可用额度时执行写前拒绝、背压或显式失败，daemon 只淘汰已封存、无租约且远端结果已确定的段；曾发送而结果未知的段须先完成幂等重试或核实。隔离优先级，淘汰记录含事件身份范围、数量、原因，并与状态选择在一次可恢复提交中落盘，再 `unlink`。保留空间供账本和 ACK 使用。

**已有代码也不能直接当作原子事务。** `finish_quota_evictions_unlocked()` 分别写 `boot_ledger`、tombstones、status-sync。若第一份已替换就崩溃，旧数据仍在而 tombstone 缺失，启动扫描可重新索引它。选用一份可重放日志或带代次的一致 manifest，可以同时解决两文件撕裂与重复记账。[淘汰写入顺序](../crates/zerotrack-store-mmap/src/store.rs:327) · [启动重新索引](../crates/zerotrack-store-mmap/src/store.rs:1513)

### P0-9　多线程 double-fork 和 Panic Hook 都能锁死业务进程

| 路径 | 最小交错 | 修订 |
|---|---|---|
| 多线程进程内 fork | T1 持有运行库或日志锁。T2 fork。子进程只保留 T2，却带着锁状态；旧内核回退若用 Rust `read_dir("/proc/self/fd")`、分配或日志，就可能等待永远不会出现的解锁。若卡在中间子进程，父进程的 `waitpid` 也无期限等待。 | 优先由独立服务管理器启动。需 Auto-Spawn 时，用 `posix_spawn` 等受支持路径执行受信任的独立 launcher，在 exec 后的单线程环境完成脱离、FD 清理及最终启动。明确定义信号 mask、stdio、FD 白名单、失败回报和子进程回收。中间进程退出不能充当 daemon ready 收据。[设计 §6.2](./ZEROTRACK_DAEMON_ARCHITECTURE.md:255) · [Linux `fork(2)`](https://man7.org/linux/man-pages/man2/fork.2.html) · [`posix_spawn(3)`](https://man7.org/linux/man-pages/man3/posix_spawn.3.html) |
| Panic Hook 重入 | T 持 Spool 锁时 panic。Rust 在展开栈、析构锁 guard **之前**调用 hook。hook 再同步 `track(Critical)`，同线程自锁。若 tracing 捕获写入失败产生的日志，还会递归进入同一路径。 | hook 设重入保护，避开常规锁、tracing、动态堆栈符号化及常规 seq 分配。可向预打开的独立应急文件尽力写有界记录，恢复后由正常 writer 导入；忙或失败时允许退出。“堆栈 100% 落库”从验收中移除。[设计 §4.2](./ZEROTRACK_DAEMON_ARCHITECTURE.md:176) · [Rust `set_hook`](https://doc.rust-lang.org/std/panic/fn.set_hook.html) |

### P0-10　共享目录和裸 PID 接管跨越了权限与进程身份边界

- **升级误杀。** SDK 读取旧 daemon 的 PID → 旧进程退出 → 内核将该 PID 分给另一个同 UID 服务 → SDK 的 `SIGTERM` 命中无关服务。比较 semver、等待三秒或先检查 PID 存在都不能消除该窗口。建议由原 daemon 经已认证控制通道自退，或由 systemd 管理明确的 unit。若使用 pidfd，须先把实例身份与句柄绑定，不能相信过期 meta 再单独 `pidfd_open`。超时保留旧锁与未决批，恢复仍走正常重放协议。[版本接管草案](./ZEROTRACK_DAEMON_ARCHITECTURE.md:267) · [Linux `pidfd_open(2)`](https://man7.org/linux/man-pages/man2/pidfd_open.2.html)
- **共享组能改变控制目录项。** `2770` 仅提供组共享与 GID 继承。若业务组可改 `.daemon.lock` 的父目录，旧 daemon 持有 inode I，新 daemon 可能在同名 inode J 也成功取得 EX 锁，形成双消费者。生产者可写的 meta 同样不能单独授权 daemon 使用某租户密钥、某个目的地或直写 CH。默认同 UID 的业务与 daemon 共享 OS 信任边界。生产模式应使用 daemon 专属控制、密钥、ACK 和可执行目录，按生产者身份划分投递子目录，集中配置绑定 `生产者 → app_id/key_id → 允许出口`；明文 Spool 和堆栈使用最小读取权限。当前 `zt-ingest` 入口还只为各 app 装载示例 key，正式接入须改为按版本加载真实密钥并保留积压所需旧版本。[权限与密钥设计](./ZEROTRACK_DAEMON_ARCHITECTURE.md:277) · [网关实际装钥入口](../tools/zt-ingest/src/main.rs:46) · [Linux `flock(2)`](https://man7.org/linux/man-pages/man2/flock.2.html)
- **嵌入式二进制的检查与执行分离。** `write .tmp → chmod 0755 → rename` 可以原子发布名字，不能证明执行时路径仍指向验证过的内容。组可写父目录、可预测临时名、路径替换都破坏这一前提；文件名中的 `sha8` 不是完整性验证。首选受信安装目录。保留 embedded feature 时，要求受信所有者及目录链、独占临时文件、受约束的 dirfd 路径解析、全摘要或签名验证，并将验证和执行绑定到同一不可被他人修改的对象。`noexec` 应产生明确的安装路径错误；运行时目录和 `/tmp` 不能承载跨重启持久性承诺。[解压与回退路径](./ZEROTRACK_DAEMON_ARCHITECTURE.md:267) · [`openat2(2)`](https://man7.org/linux/man-pages/man2/openat2.2.html) · [`execve(2)`](https://man7.org/linux/man-pages/man2/execve.2.html) · [XDG 运行时目录生命周期](https://specifications.freedesktop.org/basedir/latest/)

## P1 · 高并发、运维与状态机边界

| 发现 | 最小交错及修订 |
|---|---|
| **活跃段超时跳段会丢整段后缀，孤儿短尾又可能永久等待** | 活跃 N 的一帧校验失败 → 50 ms 后 reader 跳到 N+1 → writer 继续在 N 写入合法 Critical。反方向，孤儿只剩 12 B 时会先命中“长度不足，等下一次唤醒”，已无 writer。明确 `active / sealed(final_len) / orphan` 三种 EOF 规则。活跃尾只等；封段或孤儿短尾按最后完整边界结案；中间损坏隔离并保留证据，不能只加一次 `dropped_corrupted` 就宣称后续事件均已对账。若按现文跳过并删掉已成功后缀，影响升级为 P0。[读取状态机](./ZEROTRACK_DAEMON_ARCHITECTURE.md:155) |
| **`LOCK_SH` 探活只能观察一瞬间，不能证明 ready 或消除惊群** | SDK A 放掉 SH 并 spawn，SDK B 此时正持 SH，新 daemon 的 EX 尝试可以失败，即使没有任何 daemon ready。另一方向，持 EX 的 daemon 也可能已卡死。使用稳定的单实例 inode，另设启动仲裁、ready 握手、有限重试和抖动；区分锁竞争、权限和 I/O 故障。idle-exit 决定后恰有新 writer 发布时也须重新协调。[设计 §6.1](./ZEROTRACK_DAEMON_ARCHITECTURE.md:247) · [Linux `flock(2)`](https://man7.org/linux/man-pages/man2/flock.2.html) |
| **`setsid` 不改变 cgroup，15 秒自愈有前提** | 最后一个业务 unit 停止 → `KillMode=control-group` 同时终止 writer、daemon 和探活线程 → 机器仍有积压，但已无任何重拉者。独立 user scope 也依赖可用的 user manager 及其生命周期。要求无人排干的主机使用独立受托管 service，验证实际 cgroup；无托管模式明确为“下次有业务启动时恢复”。避免留下不受资源配额或停机策略管理的游离进程。[设计 §6.3](./ZEROTRACK_DAEMON_ARCHITECTURE.md:262) · [systemd 的 KillMode 定义](https://www.freedesktop.org/software/systemd/man/latest/systemd.kill.html) |
| **锁 FD 继承会延迟孤儿发现** | 业务 fork 出长期子进程 → 原 writer 退出 → 子进程仍引用同一 open file description，锁继续存在。`CLOEXEC` 仅在 exec 生效。应规定 fork 后句柄失效及继承 FD 的关闭责任，测试未 exec 子进程；目录扫描同时处理丢失通知和 `IN_Q_OVERFLOW`，不能靠 socket 或 inotify 事件计数推断数据量。[设计的锁释放承诺](./ZEROTRACK_DAEMON_ARCHITECTURE.md:124) · [Linux `flock(2)`](https://man7.org/linux/man-pages/man2/flock.2.html) · [Linux `inotify(7)`](https://man7.org/linux/man-pages/man7/inotify.7.html) |
| **“整机 8 GiB”缺少整机仲裁者** | 两个 UID 各自的 daemon 都只扫描自己的 root，各看到 5 GiB 未超额，整机已经占用 10 GiB。多个 writer 同时通过写前 `stat` 也可以超卖。区分每 UID 软预算与文件系统硬配额，统计 active、sealed、密文、临时文件以及已 unlink 但仍打开的空间；Critical 在空间耗尽时向调用者返回错误。[配额设计](./ZEROTRACK_DAEMON_ARCHITECTURE.md:229) · [UID 回退策略](./ZEROTRACK_DAEMON_ARCHITECTURE.md:277) |
| **“复用现有网关”还需固定部署契约** | 单机 `001_init.sql` 的 digest 是 `FixedString(32)`，实际 sink 发 64 字符 HEX，复制版 `002` 才是 `FixedString(64)`。同样，server 有 `set_signed_config`，当前 main 初始化后直接启动 router，未接入草案承诺的配置装载。为支持的 schema 建真实往返测试，明确签名配置来源、按 app 生效及重载失败时的行为。[单机 DDL](../migrations/clickhouse/001_init.sql:8) · [复制版 DDL](../migrations/clickhouse/002_replicated.sql:11) · [sink 编码](../tools/zt-ingest/src/sink.rs:345) · [网关启动](../tools/zt-ingest/src/main.rs:68) |

## P2 · 协议打磨与可维护性

- **冻结 ZSP1 的规范化字节表示。** 按草案字段，`total_len = align4(36 + table_len + user_id_len + payload_len) + 4`，合法最小值为 **44 B**，最大值为 **65,832 B**。现有 `40..=66,560` 只能用作外层粗筛。应先做有界加法，再校验内部长度精确相符、UTF-8、padding、保留位、优先级及 `seq≥1`。`total_len=0` 在纯 append 文件中的含义也需唯一。已有 magic 是 `ZTMB/ZTSG/ZTBE`，应给 ZSP1 独立版本与跨语言 golden vectors。[ZSP1 字段表](./ZEROTRACK_DAEMON_ARCHITECTURE.md:130) · [现有 magic](../crates/zerotrack-proto/src/lib.rs:20)
- **明确 payload 是文本还是任意字节。** ZSP1 接受任意 payload，现有 CH sink 使用 `String::from_utf8_lossy`。非 UTF-8 字节能收到成功 ACK，但内容已被替换。选择入口限制并显式拒收，或使用可逆编码并验收字节级往返；若承诺任意字节保真，此项也是开工门槛。[ZSP1 payload](./ZEROTRACK_DAEMON_ARCHITECTURE.md:142) · [实际入库转换](../tools/zt-ingest/src/sink.rs:377)
- **把纳秒、微秒和退出时间写成可测 SLO。** 分别测 RT 入队、Core Standard、Core Durable、切段、磁盘压力下的 P50/P99/P99.9。RT `Enqueued` 后、drain 前遭 `SIGKILL` 可以丢失且没有 seq；正常关闭应先关准入、等生产者退出、排 drain，再报告完整或部分完成。`<1 ms` 与“所有尾帧均已安全提交”不能作为无条件的同一返回契约。[草案时延承诺](./ZEROTRACK_DAEMON_ARCHITECTURE.md:169) · [现有 RT 关闭与归属契约](./REALTIME_WAITFREE_CHANNEL_DESIGN.md:143)

## 值得保留的设计

保留每个业务 boot 独占写入空间、压缩加密及网络调度移出 RTC 进程、Realtime 在 drain 成功前不占序号、使用现有 v3 协议、以 inotify 和非阻塞 datagram 加速发现。它们共同允许业务进程在 daemon 暂停时继续工作，也允许 daemon 在业务退出后独立排干。`flock` 适合做**已发布对象的所有权仲裁**，CRC 适合检测意外损坏，两者都应继续使用。[原架构数据流](./ZEROTRACK_DAEMON_ARCHITECTURE.md:48)

## 可执行修订与验收门槛

| 时点 | 必交付 | 通过条件 |
|---|---|---|
| **M0 开工前** | 冻结 boot 发布、段封存、提交前缀、租约、淘汰、终态回收状态机。冻结身份字段、Standard/Durable、Core 成功与 RT 入队的 ABI 语义。确定 nonce 分配者、路由和密钥权限边界。 | 每个 `Ok(seq)` 有明确线性化点，每个 `unlink` 有唯一授权者和可持久验证的前置条件，每次加密都能指向先前已提交的 counter 预留记录。 |
| **M0 验收** | 建议先交付单 UID、本地持久文件系统、单 writer、封段消费、受托管 daemon。将 Auto-Spawn 作为可独立验收的功能。 | 在 `mkdir/open/flock/publish` 各边界暂停；注入单帧及跨帧短写、ENOSPC、回滚失败、持锁 panic、fork 继承。逐条核对成功返回的事件键和内容。Standard 做进程崩溃测试，Durable 另做断电恢复。 |
| **M1 出口 A** | 接入保留源身份的打包器、持久密文清单、连续前缀 ACK、单事务淘汰账本及终态 status-sync。 | 用真实持久 CH 覆盖双 boot、密钥轮换、多次恢复、ACK 逆序、回执丢失、413、跨午夜和最后一段淘汰。断言每次**新加密**的 `(key,nonce)` 唯一，精确重传字节一致，失配回执不能删源。 |
| **启用 B、跨 UID 或自动升级前** | 分别交付路由域与聚合幂等契约、目录权限模型、可信启动和升级协议。 | 热切换后同一源帧只有一个确定出口；重复投递后分钟聚合一致；业务账号不能改控制锁、ACK 和 daemon 二进制；noexec、PID 更替、最后一个业务 unit 停止均有确定结局。 |

**最终对账断言**应写成集合关系。对每个冻结的源域，设 `H` 为最后接纳序号，`R` 为服务端唯一事件集合，`D` 为有持久凭据的显式丢弃集合。排空后必须同时满足 **`P=0`、`R∩D=∅`、`R∪D={1..H}`**，并校验每个已收到事件的内容。无淘汰场景再要求 `D=∅`。这样才能发现重复退休、内容替换和一收一丢互相抵消，足以替代草案单独使用 `unexplained_delta == 0` 的验收条件。[现有 Realtime 验收要求](./REALTIME_WAITFREE_CHANNEL_DESIGN.md:363)