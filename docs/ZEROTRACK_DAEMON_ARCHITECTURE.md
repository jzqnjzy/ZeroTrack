# ZeroTrack 服务端终极工业架构：`zerotrack-spool` + `zerotrack-daemon` 设计方案

> 版本：v1.2（可冻结开工版 — 已逐项验证并修复 [Codex 形式化评审](./ZEROTRACK_DAEMON_ARCHITECTURE_CODEX_REVIEW.md) 全部 **10 项 P0、6 项 P1、3 项 P2** 问题）  
> 适用场景：十几台至数百台 Rust / Go / C++ 后端与 RTC 服务器集群，统一汇总至 ZeroTrack 现有 ClickHouse 集群  
> 关联文档：[总架构设计](./ARCHITECTURE.md) | [存储格式规范](./STORAGE_FORMAT.md) | [Realtime 无锁通道设计](./REALTIME_WAITFREE_CHANNEL_DESIGN.md) | [服务端接入架构](./SERVER_INGEST_ARCHITECTURE.md) | [Codex 形式化评审归档](./ZEROTRACK_DAEMON_ARCHITECTURE_CODEX_REVIEW.md)

---

## v1.1 → v1.2 评审修订摘要（全量关闭 P0/P1/P2）

| 编号 | 评审发现核心问题 | v1.2 冻结修订方案 |
| :--- | :--- | :--- |
| **P0-1** | 目录先可见、writer 后加锁导致回收器误删活跃 boot | 引入同文件系统不可消费 `.staging/` → 先加 `writer.lock` + 落盘校验 `meta.json` → 原子发布；回收器**持续持有**稳定 inode `LOCK_EX` 复核并移入独占 `.trash/` 后删除 |
| **P0-2** | `O_APPEND` 短写 + `ftruncate` 回滚竞态与 `fork()` 双 writer | 单 boot 单 writer + PID 校验（`fork()` 子进程沿用旧句柄直接报错）；Core/RT/切段共用单提交锁；短 `writev` 仅按**完整帧前缀**提交推进序号；**M0 仅消费已封段 `.zsp`**，活跃段仅在孤儿持锁接管后解析 |
| **P0-3** | 跨段乱序 ACK 推进单点位点越过缺口 + 缺父目录 `fsync` | 区分读位点、已提交区间集与**可回收连续前缀**（M0 单 boot 严格单在途顺序批，跨 boot 并发）；明确 Standard vs Durable `fsync(file) → rename → fsync(dir)` 顺序 |
| **P0-4** | 多 boot 混入单 Envelope 违背协议 + 缺 `install_id` + 4 MiB 超 1 MiB 协议上限 | 原子 `O_CREAT\|O_EXCL` 生成唯一 `host_install_id` 并固化到每个 boot 的 `meta.json`；严格按 `(app_id, install_id, boot_id, key_id)` + 单 `priority` 拆分为 `≤ 1 MiB` 原文段 / `≤ 512 KiB` Envelope |
| **P0-5** | daemon 重启重封同 `boot_id` 导致 **ChaCha20-Poly1305 `(K, nonce)` 复用** | **先持久化预留 `nonce_counter` 独占上界（块步长 1024），再加密块内首帧，崩溃烧毁余额**；首发前持久化不可变 `.zts` 密文与映射清单，重传与 413 拆包复用原密文、零重加密 |
| **P0-6** | A/B 双出口共用 `event_seq` 导致健康视图误报 `CONFIRMED_GAP_LOSS` | **M0/M1 严格仅启用出口 A（`zerotrack-ingest`）**；未来启用 B 必须在占号前拆为独立逻辑流；终态对账改用集合不变量 `P=0 ∧ R∩D=∅ ∧ R∪D={1..H}` |
| **P0-7** | `MemorySink` 静默回退、CH body 读错误判成功、B 通道 MV 重复计数、跨午夜分区 | 生产模式缺持久 sink 拒绝启动；强制同步 INSERT + 完整读体校验失败保留租约；明确“至少一次传输 + 按事件键逻辑去重”及跨午夜查询视图口径 |
| **P0-8** | SDK 与 daemon 双侧并发 `unlink` 导致事件既在 `R` 又在 `D`、混优误删 Critical | **单一淘汰权威**：仅 `zerotrack-daemon` 拥有段 `unlink` 权（仅限已封存、无租约、无未知在途状态的段），SDK 仅执行写前配额拒收/背压；按优先级分文件隔离，淘汰账本与状态单文件原子落盘 |
| **P0-9** | 多线程 `double-fork` POSIX 死锁风险 + Panic Hook 持锁重入死锁 | Auto-Spawn 禁用多线程 `fork()`，改用 **`posix_spawn` 拉起极薄受信单线程 launcher**；Panic Hook 设线程局部重入守卫，**绝不拿 Spool 锁/不调 `tracing`**，仅向预打开独立应急 fd 尽力写有界记录 |
| **P0-10** | 裸 PID `SIGTERM` 误杀无关进程（PID 复用）+ 共享目录替换 `.daemon.lock` + 嵌入式二进制 TOCTOU | 禁止裸 PID 强杀，升级仅经**已认证 Unix 控制面自退**或 systemd 管理；daemon 独占控制/锁/ACK/密钥目录与生产者投递子目录隔离；**生产移除 `embedded-daemon`**，固定受信只读路径 `/usr/local/bin/zerotrack-daemon` |
| **P1 / P2** | `active/sealed/orphan` EOF 规则、`LOCK_SH` 竞态、`KillMode` 诚实边界、ZSP1 精确长度 `44..=65,832 B`、UTF-8 载荷契约、可测 SLO | 全部逐项冻结写入 §3～§8 |

---

## 0. 统一命名规范（与 ZeroTrack Workspace 保持一致）

全线新模块统一采用 **`zerotrack-*` / `zero`** 命名体系：

| 组件 / 概念 | 统一名称 | 路径 / 标识 | 说明 |
| :--- | :--- | :--- | :--- |
| **极薄业务写盘 SDK** | `zerotrack-spool` | `crates/zerotrack-spool` | 嵌入业务进程（Rust crate / `libzerotrack_spool.a` C ABI） |
| **每机统一守护进程** | `zerotrack-daemon` | `tools/zerotrack-daemon` | 受信只读二进制 `/usr/local/bin/zerotrack-daemon`、`zerotrack-daemon.service` |
| **独立单线程启动器** | `zerotrack-launcher` | `/usr/local/libexec/zerotrack-launcher` | 仅用于 Auto-Spawn（经 `posix_spawn` 调用，彻底规避多线程 `fork()`） |
| **Spool 帧格式 / 扩展名** | `ZSP1` / `.zsp` | `0000000001.zsp`（活跃）→ `.zsp.sealed`（封存） | 4B ASCII Magic `b"ZSP1"`（独立于 `ZTMB/ZTSG/ZTBE`） |
| **控制与状态目录** | `<root>/control/` | 仅 `zerotrack-daemon` 拥有写权限（`0700`） | 存放 `.daemon.lock`、`.daemon.sock`、nonce 预留账本、密文缓存与 ACK manifest |
| **投递目录（Dropbox）** | `<root>/spool/<service>/` | 按生产者权限隔离 | 存放 `.staging/` 与已发布 `<tag>__<boot_id>/` |
| **入库网关兼容** | `zerotrack-ingest` | 兼容现有 `tools/zt-ingest` 二进制 | 协议 `/v1/ingest` v3 100% 兼容 |

---

## 1. 设计哲学与信任边界

### 1.1 物理双进程解耦
- **`zerotrack-spool`（业务进程内，极薄、无重依赖）**：仅依赖 `std` + `libc` + `crc32fast`（**零 `tokio`、零 HTTP/TLS、零 LZ4/AEAD**），只负责将事件规范写入本机受支持本地文件系统（ext4/xfs/btrfs/APFS，**不支持 NFS/FUSE**）上的定额 Spool 队列。
- **`zerotrack-daemon`（独立进程）**：全权负责帧校验、优先级分桶加密（`Chunked LZ4 + ChaCha20-Poly1305`）、不可变密文清单、并发 HTTP Keep-Alive 上报、多机房 Failover、Ed25519 远程配置、配额淘汰与孤儿 `boot_id` 回收。

### 1.2 两种部署与信任边界（明确区分，不混为一谈）

| 模式 | 适用场景 | 进程管理 | 信任与权限边界 |
| :--- | :--- | :--- | :--- |
| **生产托管模式（推荐，支持无人值守排干）** | 生产 RTC/后端集群、多用户服务共享宿主机 | `systemd` 托管 `zerotrack-daemon.service`（独立 cgroup `CPUQuota`/`MemoryMax`/`CPUAffinity`） | `zerotrack` 专用系统账号独占 `control/`、密钥（`0600`）、ACK 与可执行文件；业务进程只可写自身投递目录，**无法触碰密钥、控制锁或伪造 `app_id/key_id`** |
| **单 UID Auto-Spawn 免运维模式（可选）** | 单用户开发/灰度/轻量单机部署 | 业务启动时经 `posix_spawn(zerotrack-launcher)` 自动按需拉起；支持空闲退场 | 业务与 daemon 同 UID，**共享同一 OS 信任边界**；若宿主机所有业务 unit 在 `KillMode=control-group` 下全部停止，剩余积压明确承诺**在下次任意业务启动时自动恢复排干**（需无人排干请使用托管模式） |

---

## 2. 总体架构与端到端数据流

```mermaid
flowchart LR
    subgraph Host["单台 Linux 宿主机 (本地持久文件系统)"]
        direction TB
        subgraph Biz["业务进程 (zero-rtc-server 等)"]
            RT["RTC 转发核\nWait-Free Multi-Lane Ring\n(0 锁 · 入队不占 seq)"]
            Core["业务/信令线程 + TracingLayer\n单提交锁 + PID 校验"]
            Flush["极薄本地刷盘线程\n按完整帧前缀提交"]
            Panic["Panic Hook (重入保护 · 无锁)\n独立预打开应急 fd"]
            RT --> Flush
        end

        subgraph Drop["投递目录: <root>/spool/<service>/ (业务可写)"]
            Stage[".staging/<tmp>/ (daemon 不可见)"]
            Pub["<tag>__<boot_id>/ (原子发布)\n├── writer.lock (稳定 inode EX 锁)\n├── meta.json (冻结四元组)\n├── p0_000001.zsp.sealed (按优先级分文件)\n└── p2_000002.zsp (活跃段)"]
            Stage -->|"先持 flock + 校验 meta\n再原子 rename 发布"| Pub
        end

        subgraph Ctrl["控制目录: <root>/control/ (仅 daemon 独占 0700)"]
            Locks[".daemon.lock + .daemon.sock\n.trash/ (独占回收区)"]
            Ledger["单文件原子状态账本 (manifest)\n• nonce_counter 独占预留上界\n• 不可变 .zts 密文缓存\n• 连续前缀 ACK + 淘汰凭据"]
        end

        subgraph Daemon["zerotrack-daemon (独立进程 / cgroup 隔离)"]
            Watch["inotify (处理 IN_Q_OVERFLOW) + 定期扫描"]
            Pack["按 (app_id,install_id,boot_id,key_id,prio)\n预留 nonce 块 -> 封不可变 .zts -> 清单"]
            Sched["SmartScheduler (413 零重加密拆包\n同 boot M0 单在途顺序批 / 跨 boot 并发)"]
            Reap["孤儿回收器: 持续持有 writer.lock EX\n核对终态 -> 移入 .trash/ -> 删除"]
            Watch --> Pack --> Sched
        end

        Core --> Pub
        Flush --> Pub
        Pub -->|"M0 只消费 .zsp.sealed\n孤儿接管后再解析活跃段"| Watch
        Pack <--> Ledger
        Sched -.->|"收到 200+digest 后\n更新连续前缀 ACK -> 单一权威 unlink"| Pub
        Reap -.-> Pub
    end

    subgraph Center["数据中心 (M0/M1 严格仅启用出口 A)"]
        GW["zerotrack-ingest (强制持久 Sink)\nSingleflight + 微批 + 完整读体校验"]
        CH["ClickHouse 集群 (002_replicated.sql)\nzt_ingest_batches -> zt_events & v_user_upload_health"]
    end

    Sched -->|"POST /v1/ingest\n(Chunked LZ4 + AEAD + HMAC)"| GW --> CH
```

---

## 3. 核心协议：零竞态发布、`ZSP1` 帧规范与耐久性模型

### 3.1 Staging → 原子发布 → 独占回收状态机（关闭 P0-1）

1. **Host `install_id` 唯一初始化（关闭 P0-4）**：
   - `host_install_id`（16B UUIDv4）由唯一创建协议生成：先写临时文件 + `fsync`，再通过原子不覆盖创建（`linkat` / `O_CREAT | O_EXCL`）发布至 `<root>/control/host_install_id`（生产由 daemon 启动初始化；单 UID 模式竞争者遇 `EEXIST` 直接重读赢家文件），确保同机同域永远只有一个确定 `install_id`。
2. **Boot 安全发布流程（绝不让未加锁目录暴露给 daemon）**：
   - SDK 先在不可消费目录 `<service>/.staging/<pid>_<rand>/` 中创建目录；
   - 打开并获取 `writer.lock` 的独占锁 `flock(LOCK_EX | LOCK_NB)`（**全生命周期持有，绝不中途释放**）；
   - 写入冻结的 `meta.json`（含 `app_id, install_id, boot_id, key_id, service, process_tag, host, pid, created_at_ms, schema_ver=1`）并 `fsync`；
   - 创建首批按优先级隔离的段文件并完成目录同步；
   - 使用原子 `rename(.staging/<tmp>, <service>/<tag>__<boot_id>)` 发布（目标已存在则报错，永不覆盖）。**`zerotrack-daemon` 严格忽略 `.staging/` 与任何无完整 `meta.json` 的目录**。
3. **孤儿回收协议（杜绝误删活跃 boot）**：
   - `zerotrack-daemon` 仅对**已发布目录**尝试 `flock(writer.lock, LOCK_EX | LOCK_NB)`：
     - 拿不到锁 → 业务进程存活，绝不进入孤儿流程；
     - 拿到锁 → **一直持有该稳定 inode 的 `LOCK_EX` 锁直至回收完毕（严禁中途解锁！）**，核对 `meta.json` 身份、解析残留活跃段、完成全部在途批与终态 `status-sync`（拿到远端回执）、再将目录原子 `rename` 移入 `control/.trash/<boot_id>`，最后递归删除并释放锁。
   - 若 `writer.lock` 缺失、权限拒绝或 `meta.json` 损坏：记入可诊断隔离态并告警，**严禁直接视为孤儿删除**。
   - 崩溃残留的 `.staging/` 子目录：仅当其中 `writer.lock` 可被独占锁定且超过 5 分钟未发布时，才由 daemon 移入 `.trash/` 清理。

### 3.2 单 Writer、按优先级隔离与前缀提交（关闭 P0-2、P0-8、P1-4）

- **单 Writer 与 `fork()` 保护**：每个 `ZeroTrackSpool` 实例记录创建时的 `owner_pid = getpid()`；每次调用 `track()` / `flush()` 前检查当前 `getpid() == owner_pid`——若进程在初始化后执行了 `fork()`，子进程沿用旧句柄直接返回 `Err(SpoolError::ForkedProcess)`，必须重新 `init()` 取得独立 `boot_id`。锁 FD 均设置 `O_CLOEXEC`；文档明确要求业务 `fork()` 后未立即 `exec` 的长命子进程不得继承 Spool FD。
- **按优先级物理分文件（杜绝淘汰连坐）**：每个 `boot_id` 目录下按优先级独立切段：
  - `p0_<seg_id>.zsp`（Critical）
  - `p1_<seg_id>.zsp`（Urgent）
  - `p2_<seg_id>.zsp`（Normal）
  - `p3_<seg_id>.zsp`（BestEffort / Realtime）
- **单提交锁 + 完整帧前缀提交**：Core 写入、Realtime 刷盘线程、切段封存共用进程内同一把短提交锁。
  - Realtime 刷盘线程批量 `writev` 时，仅对**完整落盘的帧前缀**推进 `next_event_seq` 与 `committed_count`（与仓库现有 `zerotrack-store-mmap` 前缀提交模型严格一致）；若发生短写，仅允许尝试回滚未对外发布成功的残尾；若 `ftruncate` 或同步失败，**立即冻结该段（冻结封存）并切换新段**，绝不覆写或复用已可见帧的 `event_seq`。
- **段封存发布（M0 推荐封段消费模型）**：
  - 活跃段写满 `seg_max_bytes`（默认 `512 KiB`，不超过 `zerotrack-proto` 的 `1 MiB` 单段明文上限！）或达到时间窗（如 `500 ms` 或收到 `Critical`/显式 `flush`）时，写入精确长度尾封并原子重命名为 `p<prio>_<seg_id>.zsp.sealed`（Durable 模式下须先 `fsync(seg) → rename → fsync(dir)`）。
  - **M0 阶段 `zerotrack-daemon` 只消费 `.zsp.sealed` 不可变封存段**（彻底消除一切读写并发边界与 50ms 误跳段风险！）；活跃 `.zsp` 仅在孤儿接管持稳 `writer.lock` 后按「最后完整合法帧边界」解析结案。

### 3.3 `ZSP1` 规范化字节格式与 Payload 契约（关闭 P2-1、P2-2）

固定 36B 头部 + 变长体 + `0..3B` 零填充 + 4B IEEE CRC32（全 Little-Endian，`from_le_bytes` 编解码）：

```text
Offset  Size  Field           Constraints
------  ----  --------------  ----------------------------------------------------
0       4     total_len       精确等于 align4(36 + table_len + user_id_len + payload_len) + 4
                              合法精确闭区间: 44 <= total_len <= 65,832 (B)
4       4     magic           固定 4B ASCII: b"ZSP1"
8       1     priority        0=Critical, 1=Urgent, 2=Normal, 3=BestEffort (其他值非法)
9       1     flags           bit0=panic_frame, bit1=payload_truncated, bit2=realtime_origin; 其余位必须为 0
10      2     table_len       1 <= table_len <= 128 (合法 UTF-8)
12      2     user_id_len     0 <= user_id_len <= 128 (合法 UTF-8)
14      2     reserved        必须为 0
16      4     payload_len     0 <= payload_len <= 65,536
20      8     event_seq       严格 >= 1，同 boot_id 内单调递增
28      8     event_time_ms   采集时刻 UTC 毫秒 (i64)
36      ...   table_utf8      table_name UTF-8
...     ...   user_id_utf8    user_id UTF-8
...     ...   payload         payload 字节（见下方 UTF-8 契约）
...     0..3  padding         全部字节必须为 0x00
end-4   4     crc32_ieee      IEEE CRC32，覆盖 [4 .. end-4]
```

- **解析严格校验（有界加法防溢出）**：校验 `44 <= total_len <= 65,832`、`total_len % 4 == 0`、有界计算 `align4(36 + table_len + user_id_len + payload_len) + 4 == total_len`、`magic == b"ZSP1"`、`priority <= 3`、`reserved == 0`、`padding` 全 0、`event_seq >= 1`、`table/user_id` 合法 UTF-8、CRC32 匹配。M0 必须配套跨语言 Golden Vectors 单测。
- **Payload UTF-8 契约（关闭 P2-2）**：鉴于现有 ClickHouse `zt_events.payload` 列及 `zt-ingest` sink 按文本处理（`String::from_utf8_lossy`），`zerotrack-spool` **默认契约冻结为 UTF-8 文本/JSON 载荷**，入口对非法 UTF-8 显式拒收返回 `Err(SpoolError::InvalidUtf8)`（绝不静默替换字节并返回 `Ok`）；若未来业务确需二进制载荷，须由调用方显式 Base64 编码或启用独立二进制字段版本。
- **显式耐久性分级（关闭 P0-3 断电边界）**：
  - **Standard 模式（默认，高吞吐）**：`track()` 完成完整帧写入 OS Page Cache 后返回 `Ok(event_seq)`，承诺**进程崩溃 / `SIGKILL` 零丢失（配额内）**，不承诺整机突然断电不丢页缓存尾帧；
  - **Durable 模式（金融/计费可选）**：在返回 `Ok(event_seq)` 或封段发布前强制执行 `fdatasync(file)` 及必要 `fsync(dir)`，以更高延迟换取整机掉电持久性。
- **EOF 与损坏处理规则（关闭 P1-1）**：
  - `sealed` 段（不可变，已知 `final_len`）：必须完整解析至 `final_len`；若中间或尾部出现 CRC 校验失败，**严禁静默跳段删除**——立即将该段移入可诊断隔离区 `control/quarantine/` 并上报告警（保留原始证据）；
  - `orphan` 活跃段（业务崩溃瞬间可能截断尾帧）：按最后完整合法帧边界提交有效前缀；若末尾残留不足一帧或尾帧 CRC 失败，记录截断诊断并结案，绝不无限等待。

---

## 4. 加密 Nonce 唯一性、不可变密文清单与连续前缀 ACK（关闭 P0-3、P0-4、P0-5、P0-6、P0-7、P0-8）

### 4.1 严格单归属域打包与协议上限对齐（关闭 P0-4）
- `zerotrack-daemon` 严格按四元组 **`(app_id, install_id, boot_id, key_id)`** 隔离状态机，每个 `BatchEnvelope` 仅包含同一四元组、且单个 `.zts` 分片仅包含同一 `priority`；
- 打包体积严格遵守 `zerotrack-proto` 与 `zerotrack-ingest` 硬上限：单 `.zts` 原文 `≤ 1 MiB`、单批原文 `≤ 4 MiB`、单 HTTP body `≤ 512 KiB`（硬上限 `1 MiB`）。

### 4.2 ChaCha20-Poly1305 Nonce 永不复用协议（关闭 P0-5 致命加密漏洞）
- **问题根源**：`zerotrack-proto` 的 HKDF `epoch_key` 绑定 `(device_key, app_id, install_id, boot_id, suite, key_id)`，Nonce 为 `domain(u32 LE) || chunk_counter(u64 LE)`。若 `zerotrack-daemon` 崩溃重启后继续接管同一业务 `boot_id` 并从 `0` 开始分配 `chunk_counter`，将造成致命的 **`(K, nonce)` 密钥流重用**！
- **冻结解法（先持久化上界预留，再加密 + 不可变密文清单）**：
  1. `zerotrack-daemon` 在 `control/state/<boot_id>.manifest`（单文件 WAL/原子 manifest，写 `.tmp → fsync → rename → fsync(dir)`）中，为每个 `(boot_id, key_id, nonce_domain)` 持久化 **`nonce_reserved_hi: u64`**；
  2. **硬不变量**：在加密该区间内**第 1 个 chunk 之前**，必须先把 `nonce_reserved_hi += 1024` 持久化落盘并 `fsync`（含父目录）；进程重启恢复后**直接从持久化的 `nonce_reserved_hi` 起分配新 counter（烧毁崩溃前未用余额）**；若账本损坏/丢失或计数器逼近 `u64::MAX`，立即停止该 `boot_id` 重封并上报告警，绝不回退到 `0`！
  3. **不可变密文与批清单（保证精确重传 & 413 零重加密 & `batch_digest` 不变）**：
     - 每次将已封存 `.zsp.sealed` 加密生成 `.zts` 时，先将不可变 `.zts` 密文落入 `control/sealed_zts/` 并把映射 `(source_zsp_id, seq_range -> zts_id, chunks, batch_digest)` 记入 manifest，然后才发往网络；
     - 网络超时、网关回包丢失或 `zerotrack-daemon` 重启重发时，**直接原封不动重发已生成的 `.zts` 密文**（数学上属于安全重传，`batch_digest` 100% 保持不变）；遇 `413` 直接复用 `zerotrack-proto` 现有零解密按 Chunk 拆分逻辑，永不重加密。

### 4.3 连续前缀 ACK 与单一淘汰权威（关闭 P0-3、P0-8）
- **连续前缀 ACK（M0 顺序单在途）**：
  - M0/M1 对**同一 `boot_id` 限制为严格顺序的 1 个在途批**（不同 `boot_id` / 不同服务之间保持并发上传窗口 `1..4`），消除同 boot 跨段乱序回执；
  - 若后续版本放开同 boot 多并发批，必须显式维护 `acked_ranges` 集合，**仅推进连续无空洞的前缀 `contiguous_acked_seg_id`**，且每笔回执严格校验 `(boot_id, lease_gen, acked_batch_digest)` 三者全匹配，迟到/失配回执一律丢弃。
  - 删除顺序硬约束：`收到合法 200+digest → 原子持久化 manifest(新前缀 ACK) + fsync(file) + fsync(dir) → unlink 已退休 .zts 与 .zsp.sealed → fsync(dir)`。
- **单一淘汰权威（彻底杜绝双侧并发 `unlink`）**：
  - **只有 `zerotrack-daemon` 有权 `unlink` 段文件**；`zerotrack-spool` SDK **永远不删除**任何已发布 `.zsp` 段！
  - 当业务侧检测到本地 Spool 超过配额（或 `zerotrack-daemon` 长期异常导致积压到顶）时，SDK 仅执行**写前拒收 / 背压**（`BestEffort` 走 RingBuffer 丢弃统计，`Normal/Urgent` 返回 `Err(QuotaExceeded)`，`Critical` 在物理磁盘耗尽时返回 `Err(DiskFull)`），绝不越权删段。
  - `zerotrack-daemon` 淘汰时只允许淘汰 **已封存、无在途租约且远端结果已确定** 的低优段（顺序 `p3 → p2 → p1`，默认保护 `p0`），并在 **同一份原子 manifest 提交** 中同时写入淘汰事件范围 `(boot_id, seg_id, min_seq..=max_seq, count, reason)` 与新 `snapshot_rev`，`fsync` 成功后再 `unlink` 文件，彻底消除两文件撕裂与重复记账。

### 4.4 出口策略、现有网关加固与终态集合对账（关闭 P0-6、P0-7、P1-6）
- **M0/M1 严格仅启用出口 A（`zerotrack-ingest`）**：
  - 彻底避免 A/B 混路由造成 `event_seq` 空洞与 `v_user_upload_health` 误报 `CONFIRMED_GAP_LOSS`；
  - 未来（M2）若需启用出口 B（内网直写 ClickHouse 宽表如 `rtc_qos_snapshots`），必须在**分配 `event_seq` 之前**即切分为完全独立的逻辑流（独立 `boot_id`/独立通道，不共享出口 A 的 `event_seq`），且每条已接纳事件永久绑定路由版本，同时在聚合前做幂等去重（不得直接对无去重 `MergeTree` 做不可逆 `count()` MV 累加并宣称零重复）。
- **必须同步加固的现有网关与迁移缺口（M1 验收前置条件）**：
  1. `tools/zt-ingest/src/main.rs`：生产模式缺少 `ZT_DB_DSNS` 时必须**启动失败拒绝运行**，仅在显式 `--allow-memory-sink` 下允许内存回退；加载真实按 `(app_id, key_id)` 版本化密钥（保留积压期旧版本），并接入签名配置装载源；
  2. `tools/zt-ingest/src/sink.rs`：修复 HTTP 响应体读取失败被吞成空串的分支——同步 INSERT 下 body 读错必须返回错误，保留租约按幂等重传；
  3. `migrations/clickhouse/001_init.sql`：将 `batch_digest` 与 `002_replicated.sql` 统一对齐为 `FixedString(64)`；
  4. **跨午夜去重边界声明**：明确全链路语义为 **「至少一次传输，按 `(app_id, install_id, boot_id, event_seq)` 逻辑去重」**；精确明细查询采用 [003_migrate_events_daily.sql](../migrations/clickhouse/003_migrate_events_daily.sql) 中的跨分区归并口径。
- **终态对账数学断言（替代单一 `unexplained_delta == 0`）**：
  - 对每个冻结的源域 `(app_id, install_id, boot_id)`，设 `H` 为最后接纳序号，`R` 为服务端去重后的唯一事件序号集合，`D` 为有持久凭据的显式丢弃/淘汰序号集合，`P` 为本地待传数。排空终态（含尾批屏障与零段 `status-sync` 回执）必须同时满足：
    $$P = 0 \;\land\; R \cap D = \varnothing \;\land\; R \cup D = \{1, 2, \dots, H\}$$
    且逐条核对已收到事件的载荷内容一致（无淘汰场景另要求 $D = \varnothing$）。

---

## 5. `zerotrack-spool` 业务 SDK 与安全 Panic Hook（关闭 P0-9、P2-3）

### 5.1 Panic Hook 无锁防重入规范（关闭 P0-9）
- **禁止行为**：Panic Hook 内**绝对禁止**获取 Spool 常规提交锁、调用 `track()`、调用 `tracing::*` 或执行重型动态堆栈符号化（因为线程可能正持有 Spool 锁时发生 Panic，重入会瞬间同线程自锁！）。
- **冻结实现**：
  - `ZeroTrackSpool::init()` 预先打开一个独立应急文件 `<boot_dir>/.panic.emergency`（`O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC`）；
  - Hook 内部使用 `thread_local! Cell<bool>` 重入守卫：若已在 Hook 中直接退出；否则在栈上固定缓冲区（如 `4 KiB`）格式化 Panic 位置、简短消息与时间戳，单次 `libc::write(panic_fd, ...)` 尽力写出即返回；
  - `zerotrack-daemon` 仅在孤儿接管该 `boot_id` 时读取 `.panic.emergency` 并转为系统诊断事件上报；
  - 诚实边界：Panic 现场为 **Best-Effort（尽力而为）**，不作为“100% 必达”验收条款。

### 5.2 优雅关闭与可测 SLO（关闭 P2-3）
- **关闭顺序**：`flush_and_close(timeout)` 严格按「① 关闭 Realtime 准入 (`close_admission`) → ② 等待已进入的 RT 刷盘排干 → ③ 封存当前所有非空 `.zsp` 为 `.zsp.sealed` 并执行对应耐久性同步 → ④ 释放 `writer.lock`」执行，返回 `CloseReport { sealed_segments, rt_drained, rt_dropped, elapsed_ms }`（明确区分“全部尾帧已封存”与“超时部分完成”，不再做无条件 `< 1 ms` 的绝对承诺）。
- **可测性能 SLO（实测分项验收）**：分别在 16 核 Linux 压测并输出 P50 / P99 / P99.9：
  - Realtime Wait-Free 入队（0 锁，目标 P99 < 1 µs；明确 `Enqueued` 后 drain 前遇 `SIGKILL` 允许丢失且不占 `event_seq`）；
  - Core Standard 追加（目标 P99 < 15 µs）；
  - Core Durable 落盘与切段耗时（依底层 NVMe/SSD 实测建基线）。

---

## 6. Auto-Spawn 安全拉起、权限隔离与生命周期规范（关闭 P0-9、P0-10、P1-2、P1-3、P1-5）

### 6.1 生产托管优先 + 安全的 `posix_spawn` Auto-Spawn（关闭 P0-9）
- **生产首选**：由 `systemd` 托管 `zerotrack-daemon.service`（独立 cgroup `CPUQuota=200%`、`MemoryMax=512M`、`CPUAffinity=<control_cores>`），SDK 检测到控制套接字健康即直接跳过拉起，**零连坐杀、支持无业务时持续排干**。
- **Auto-Spawn 安全实现（仅单 UID 免运维模式）**：
  - **严格禁止在多线程业务进程内调用 `fork()` / `double-fork`**（规避 POSIX async-signal-safety 锁死风险）！
  - 改用 **`posix_spawn`** 直接执行固定受信路径的极薄单线程 C/Rust 启动器 `/usr/local/libexec/zerotrack-launcher`（配合 `POSIX_SPAWN_SETSID` / 关闭非白名单 FD，或在 `exec` 后的单线程 launcher 内安全完成 `setsid()`、`close_range(3, u32::MAX, 0)`、stdio 重定向 `/dev/null` 并 `execve("/usr/local/bin/zerotrack-daemon", ...)`），父进程回收短命 launcher（< 2ms 退出）绝不留僵尸进程。
  - **移除 `embedded-daemon` 生产默认能力（关闭 P0-10 TOCTOU）**：守护进程二进制固定从 root 拥有的只读目录 `/usr/local/bin/zerotrack-daemon` 加载，彻底杜绝 `/tmp` `noexec`、组可写目录替换与检查-执行分离风险。

### 6.2 无竞态启动仲裁、认证控制面与版本升级（关闭 P0-10、P1-2）
- **稳定单实例仲裁**：`control/.daemon.lock`（独占 `flock`）+ 独立启动仲裁锁 `control/.spawn.lock`（避免 `LOCK_SH` 探活瞬态空窗与惊群）+ 本地 Unix Domain Socket `control/.daemon.sock`（`SO_PEERCRED` 校验对端 UID）提供真实 **Ready 握手**（而非把中间子进程退出误当 Ready）。
- **禁止裸 PID `SIGTERM` 升级（消除 PID 复用误杀）**：
  - 托管模式由 `systemd` 管理升级（`systemctl restart zerotrack-daemon`）；
  - Auto-Spawn 模式下，若需高版本接管低版本，新进程通过 `control/.daemon.sock` 发送带实例 `daemon_instance_id` 与新版本号的 `ShutdownForUpgrade` 请求，**由旧 `zerotrack-daemon` 自行校验 `new_ver > self_ver` 后优雅完成在途 ACK 并自退释放 `.daemon.lock`**，绝不从外部读取过期 PID 文件发 `kill()`！
- **空闲退场防竞态**：`zerotrack-daemon` 决定空闲退场前须先获取 `.spawn.lock` 复核无新发布目录与活跃 `writer.lock`，再有序关闭 `.daemon.sock` 并释放 `.daemon.lock`，防止退场瞬间漏接新业务启动。

### 6.3 权限边界与配额诚实声明（关闭 P0-10、P1-5）
- **生产目录隔离**：`control/`（含 `.daemon.lock`、`.daemon.sock`、`.daemon.ack`、密钥文件）属主 `zerotrack:zerotrack` 权限 `0700`，**业务进程绝对不可写、不可替换 inode**；业务进程仅对各自 `<root>/spool/<service>/` 具备写权限；集中配置 `/etc/zerotrack/daemon.toml` 显式绑定 `service_dir → (app_id, key_id, allowed_sinks)`，生产者 `meta.json` 不可越权指定租户密钥或目标出口。
- **配额边界透明化**：单 UID 模式下每个 daemon 治理本 UID 软配额（统计 `active + sealed + sealed_zts + tmp + unlinked-open` 空间，并为 `control/` 账本预留独立 64 MiB 保护空间）；整机跨多 UID 硬上限由宿主机文件系统独立分区/配额（如单独挂载 `/var/spool/zerotrack` 分区或 XFS project quota）兜底，绝不宣称单 UID daemon 能控制其他 UID 的磁盘占用。
- **无托管模式停机边界（关闭 P1-3）**：明确告知运维——在无 `systemd` 托管的 Auto-Spawn 模式下，若宿主机**最后一个**业务 unit 在 `KillMode=control-group` 下被停止，daemon 也会随 cgroup 终止；残留积压安全保留在本地磁盘，并在下次任意业务启动时自动拉起续传；若要求“全部业务停机后仍无人值守排干”，必须启用 `zerotrack-daemon.service` 托管模式。

---

## 7. Workspace 规划与分阶段验收门槛

```text
ZeroTrack/
├── crates/
│   ├── zerotrack-proto/          # 复用：Chunked LZ4 + AEAD + BatchEnvelope
│   ├── zerotrack-core/           # 复用：SmartScheduler + Failover + Ed25519 配置
│   └── zerotrack-spool/          # [新增] 极薄业务 SDK（ZSP1 + Staging发布 + 前缀提交 + Wait-Free Ring + TracingLayer + 无锁 PanicHook + C ABI）
├── tools/
│   ├── zt-ingest/                # 加固复用：生产禁用隐式 MemorySink + 完整读体校验 + 版本化密钥
│   ├── zerotrack-daemon/         # [新增] 单实例守护进程（nonce 预留账本 + 不可变密文清单 + 连续前缀 ACK + 孤儿回收 + Prometheus）
│   ├── zerotrack-launcher/       # [新增，可选 Auto-Spawn] 极薄单线程 posix_spawn 脱钩启动器
│   └── zt-cli/                   # 扩展：spool-inspect 本地排障命令
└── migrations/clickhouse/
    ├── 001_init.sql              # 对齐 FixedString(64)
    ├── 002_replicated.sql        # 复用：zt_events & v_user_upload_health
    └── 004_backend_telemetry.sql # 复用：后续 M2 扩展表结构
```

| 阶段 | 核心交付 | 强制验收门槛 |
| :--- | :--- | :--- |
| **M0：核心写入与封段协议**（先交付单 UID、本地文件系统、单 writer、封段消费、托管 daemon） | `crates/zerotrack-spool`（Staging 原子发布、`ZSP1` 44..65832B 规范化与 Golden Vectors、PID `fork()` 拒收、前缀提交、优先级分文件、无锁 Panic Hook） | 故障注入暂停 `mkdir/open/flock/publish` 各边界；注入单帧/跨帧短写、ENOSPC、回滚失败、持锁 panic、fork 继承；核对全部 `Ok(seq)` 事件键与内容 100% 匹配 |
| **M1：守护进程 + 出口 A 严密闭环** | `tools/zerotrack-daemon`（`nonce_reserved_hi` 预留账本、不可变 `.zts` 清单、单 boot 顺序在途 + 连续前缀 ACK、单文件淘汰账本、孤儿独占锁回收、终态 `status-sync`）+ `zt-ingest` 加固 | 真实持久 ClickHouse 覆盖双 boot、密钥轮换、多次崩溃恢复、回执丢失、413 拆包、跨午夜与尾段淘汰；断言每次**新加密 `(K, nonce)` 绝对唯一**，最终满足集合不变量 **`P=0 ∧ R∩D=∅ ∧ R∪D={1..H}`** 且载荷字节级一致 |
| **M2：Auto-Spawn + C/Go 绑定 + 按需出口 B** | `zerotrack-launcher`（`posix_spawn` + `.spawn.lock` + `.daemon.sock` Ready 握手与认证自退升级）、`libzerotrack_spool.a` + Go cgo 薄壳；若启用出口 B 则按独立逻辑流与幂等聚合单独验收 | 验证多线程高并发下 `posix_spawn` 零死锁、无端口 fd 泄漏、8 进程同时启动严格单实例、版本单向平滑接管、跨 UID 隔离与无托管停机恢复 |
| **M3：十几台服务器灰度与全量铺开** | 1 台 RTC 服务器 24h 灰度观测 P99/P99.9 延迟、RSS 与集合对账 → Ansible 铺开全集群 + Grafana 看板与 Prometheus 告警 | 全集群 0 丢失、0 重复、RTC 媒体转发尾延迟无回归 |
