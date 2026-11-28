# ZeroTrack 存储引擎与唯一二进制格式规范

> 版本：v0.3（可冻结开工版 — 唯一字节权威规范）  
> 关联文档：[总架构设计](./ARCHITECTURE.md) | [智能上报与传输协议](./SMART_UPLOAD_PROTOCOL.md) | [服务端接入与对账架构](./SERVER_INGEST_ARCHITECTURE.md)

**解析安全铁律**：
1. 全部多字节整数均采用 **Little-Endian**（HKDF `info` 中的 `key_id` 等明确注明 `BE` 的字段除外）；所有 UUID（`install_id`、`boot_id`）均按 RFC 4122 原始 16 字节大端字节序存放。
2. 所有 Magic 均以 **ASCII 字节串**定义（严禁按小端整数写入导致字节反转）。
3. 除明确标注为 `AtomicU32` 的 4B 对齐状态/提交字外，其余字段一律使用 `from_le_bytes` / `to_le_bytes` 读写，crate 级开启 `#![deny(clippy::cast_ptr_alignment, clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]`。
4. 未知 `flags` 位在解析时须按版本规则显式检查（保留位非 0 拒绝解析，防静默误读新格式）。

---

## 1. 完整 `StorageBackend` Trait（原生同步后端）

> 注：Web 端因 IndexedDB 事务为异步模型，使用独立的 `AsyncWebStore` 驱动，不强行实现同步 `StorageBackend: Send + Sync`。

```rust
pub type SegmentId = u64;
pub type TableId = u32;          // FNV-1a 32-bit(table_name_utf8)，见 §1.1
pub type LeaseGeneration = u64;  // 单调递增租约代际，防止旧请求迟到回调误伤新租约

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
#[repr(u8)]
pub enum Priority {
    Critical = 0,
    Urgent   = 1,
    Normal   = 2,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PriorityMask(pub u8); // bit0=Critical, bit1=Urgent, bit2=Normal

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DropReason {
    QuotaDropOld,
    CorruptedHeaderOrTag,
    OversizeSingleChunk,
    ServerSchemaInvalid,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StorageError {
    Saturated,          // 全部活跃缓冲都在封存中，无法接纳新写
    DiskFull,           // ENOSPC 且淘汰后仍无空间
    PayloadTooLarge,    // 超过单条硬上限（默认 64 KiB）
    InvalidLease,       // lease_generation 过期或已归还/已确认
    Io(String),
    Crypto(String),
    Corrupted(String),
}

/// 原子采集的端侧实时快照（在同一存储互斥锁内读取，确保 H/P/D 属于同一观察截面）
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClientStatusSnapshot {
    pub snapshot_rev: u64,       // 本 boot 单调递增持久化版本号
    pub snapshot_at_ms: i64,     // 采集时间戳（UTC ms）
    pub client_max_seq: u64,     // H：当前已分配最大 event_seq
    pub pending_critical: u32,   // P0：扣除本批后的本地待传 Critical 条数
    pub pending_urgent: u32,     // P1：扣除本批后的本地待传 Urgent 条数
    pub pending_normal: u32,     // P2：扣除本批后的本地待传 Normal 条数
    pub pending_bytes: u64,      // 扣除本批后的本地待传总字节数
    pub dropped_quota: u32,      // D_quota：已分配 seq 后因配额淘汰条数
    pub dropped_oversize: u32,   // D_oversize：已分配 seq 后因单块 413 不可拆丢弃条数
    pub dropped_corrupted: u32,  // D_corrupted：已分配 seq 后因坏块/隔离丢弃条数
    pub dropped_saturated: u32,  // D_saturated：已分配 seq 后写入失败放弃条数（正常为 0）
}

pub struct LeasedSegmentMeta {
    pub segment_id: SegmentId,
    pub lease_gen: LeaseGeneration,
    pub boot_id: [u8; 16],
    pub key_id: u16,
    pub priority: Priority,
    pub min_seq: u64,
    pub max_seq: u64,
    pub event_count: u32,
    pub chunk_count: u16,
    pub total_bytes: u32,        // 已封存 .zts 密文总字节数（保证 100% 密文）
    pub split_depth: u8,
    pub lease_expires_at_ms: i64,
}

pub struct LeasedBatchPlan {
    pub lease_gen: LeaseGeneration,
    pub boot_id: [u8; 16],       // 硬不变量：单批严格属于同一 (app_id, install_id, boot_id)
    pub segments: Vec<LeasedSegmentMeta>,
    pub snapshot: ClientStatusSnapshot, // 与租借动作在同一临界区原子拍下
}

pub trait StorageBackend: Send + Sync {
    /// 同步追加事件（user_id 在采集瞬间固化进帧），提交达标后才返回 Ok(event_seq)
    fn append(
        &self,
        table_id: TableId,
        table_name: &str,
        priority: Priority,
        user_id: &str,
        timestamp_ms: i64,
        payload: &[u8],
    ) -> Result<u64, StorageError>;

    /// 强制封存当前活跃缓冲（返回新封存分片数；到期调度必须先调此接口再 lease）
    fn seal_active(&self, force: bool) -> Result<usize, StorageError>;

    /// 在同一存储临界区内：按单一归属域、优先级门控、完整 Envelope 预算租借 1..N 个分片，
    /// 同时原子采集 ClientStatusSnapshot（并递增 snapshot_rev）
    fn lease_next_batch(
        &self,
        max_envelope_bytes: usize,
        eligible: PriorityMask,
        now_ms: i64,
        lease_ttl_ms: u64,
    ) -> Result<Option<LeasedBatchPlan>, StorageError>;

    /// Pin 分片并流式读取指定偏移字节（在读期间受 pin 保护，不会被配额/purge 误删）
    fn read_segment_into(
        &self,
        segment_id: SegmentId,
        lease_gen: LeaseGeneration,
        offset: usize,
        dst: &mut [u8],
    ) -> Result<usize, StorageError>;

    /// 校验 lease_gen 所有权后，批量永久删除已提交分片
    fn ack_segments(&self, segment_ids: &[SegmentId], lease_gen: LeaseGeneration) -> Result<(), StorageError>;

    /// 校验 lease_gen 所有权后归还租约
    fn nack_segments(&self, segment_ids: &[SegmentId], lease_gen: LeaseGeneration) -> Result<(), StorageError>;

    /// 413 零解密拆包：校验 lease_gen -> 先完整发布两个子分片 -> 再退役父分片
    /// 若 chunk_count <= 1 则返回 Ok(None)
    fn split_segment_by_chunks(
        &self,
        segment_id: SegmentId,
        lease_gen: LeaseGeneration,
    ) -> Result<Option<(SegmentId, SegmentId)>, StorageError>;

    /// 回收已过期的租约（由独立单调时钟 deadline 定时器与 next_directive 共同驱动）
    fn expire_leases(&self, now_ms: i64) -> usize;

    /// 校验 lease_gen 后将确认坏块/毒丸移入可恢复 quarantine/ 隔离区
    fn quarantine_segment(
        &self,
        segment_id: SegmentId,
        lease_gen: LeaseGeneration,
        reason: DropReason,
        now_ms: i64,
    ) -> Result<(), StorageError>;

    /// 执行磁盘配额淘汰（严格受 pin 保护；远程下调配额时仅平滑淘汰低优，绝不瞬删 Critical）
    fn enforce_quota(&self, max_total_bytes: u64, protect_critical: bool) -> Result<QuotaStats, StorageError>;

    /// 获取按优先级拆分的实时统计（活跃 + 封存中 + 已封存未确认）
    fn stats(&self) -> StorageStats;

    /// 在全局并发屏障下彻底清空数据（等待 Sealer/同步队列清空并作废所有在途租约）
    fn purge_all(&self, reset_install_id: bool) -> Result<(), StorageError>;
}
```

### 1.1 表名映射与持久字典（解决断网/代传/乱序丢表名）
- `table_id = fnv1a_32(table_name.as_bytes())`（标准 FNV-1a 32-bit：offset basis `0x811C9DC5`，prime `0x01000193`；检测到本地不同字符串哈希碰撞时返回显式错误）。
- 每个 `process_tag` 目录将 `(table_id -> table_name)` 持久化到 `table_dict.bin`（原子 `temp → fsync → rename`）；
- **强制随包携带**：每个 `BatchEnvelope` 头部**必带本批事件实际使用到的全部 `(table_id, table_name)` 词条**（一般仅几十～几百字节），彻底消除“仅首包发字典”在乱序、网关重启或多进程代传时丢失表名的风险。

---

## 2. 原生端目录布局（`zerotrack-store-mmap`）

```text
<app_data_dir>/zerotrack/
├── install_id.bin                 # 全 App 共享 16B install_id（原子 temp->fsync->rename->dir_fsync 初始化）
├── config.bin                     # 已验签持久化远程配置 + 最高已接受 config_version / config_epoch
└── proc_<process_tag>/            # 各进程独占目录（通过 .lock 互斥；不支持 fork() 后父子共享写）
    ├── .lock                      # 进程独占文件锁 (flock / LockFileEx)
    ├── meta.bin                   # 持久化 next_segment_id + snapshot_rev + learned_max_batch_bytes
    ├── table_dict.bin             # 本目录使用过的 table_id -> table_name 持久字典
    ├── active_0.mmap              # 活跃写缓冲 0（1 页头 + 144 KiB 数据区）
    ├── active_1.mmap              # 活跃写缓冲 1（双缓冲；高突发场景可配 active_2.mmap）
    ├── segments/
    │   ├── p0_0000000000000001.zts
    │   └── .tmp_p1_0000000000000002.zts
    └── quarantine/                # 可恢复隔离区（TTL=24h，上限 2 MiB）
```

> **防 `ENOSPC` / `SIGBUS` 契约**：创建 `active_*.mmap` 时按平台执行真实物理块预分配（Linux `fallocate` / macOS `fcntl(F_PREALLOCATE)` / 兜底写零）并校验实际文件长度；运行期严禁截短处于映射状态的活跃文件；对 `.tmp`/`.zts` 的 `write_all`、`fsync`、`rename`、`dir_fsync` 失败分别有显式错误回退状态，绝不静默丢数据。

---

## 3. 动态页对齐活跃 `mmap` 格式（`active_*.mmap`）

### 3.1 Metadata Header（固定 64 字节，位于偏移 `0x0000`）
文件总大小 = `data_offset + data_capacity`；其中 `data_offset` 在建档时写入当前系统页大小（4 KiB 或 16 KiB），**重开旧文件时必须读取并校验文件中的 `data_offset` 与 `data_capacity`，绝不按当前机器页大小猜测旧数据起点**。默认 `data_capacity = 144 KiB (147_456 B)`，异步封存软水位 `112 KiB (114_688 B)`。

| 偏移 | 大小 | 字段 | 说明 |
| :--- | :--- | :--- | :--- |
| `0x00` | 4B | `magic` | ASCII 字节串 `b"ZTMB"` (`[0x5A, 0x54, 0x4D, 0x42]`) |
| `0x04` | 2B | `version` | `3u16` (LE) |
| `0x06` | 2B | `flags` | `0u16`（保留位必须为 0） |
| `0x08` | 4B | `state` | `AtomicU32`：`0=Invalid/Reinit`, `1=Active`, `2=Sealing` |
| `0x0C` | 4B | `data_offset` | 建档系统页大小（4096 或 16384），即数据区起始偏移 |
| `0x10` | 4B | `data_capacity` | 数据区容量，默认 `147_456` (144 KiB) |
| `0x14` | 4B | `reserved1` | `0u32` |
| `0x18` | 16B | `boot_id` | 本活跃缓冲所属进程启动的 128-bit UUID（恢复时原样保留） |
| `0x28` | 8B | `buffer_generation` | 本缓冲文件单调递增代际号（每次复用 `+1`，彻底隔绝跨周期/跨 boot 旧帧） |
| `0x30` | 12B | `reserved2` | 全 `0` |
| `0x3C` | 4B | `header_crc32` | 对 `0x00..0x3C`（不含变动 `state` 时以固定占位 `0` 参与校验，或仅校验不可变字段 `0x00..0x08 || 0x0C..0x3C`）的 CRC32-IEEE |

*(注：为了在 `state` 从 `Invalid→Active→Sealing` 原子流转时不破坏 `header_crc32`，规定 **`header_crc32` 覆盖 `0x00..0x08` 拼接 `0x0C..0x3C`**，跳过 `state` 4 字节！)*

**缓冲复用发布序列（严格有序）**：
1. `state.store(0 /*Invalid*/, Release)`；
2. 写入新 `boot_id`、`buffer_generation += 1`、重算 `header_crc32`；
3. 将 Data Region 偏移 `0` 处前 4 字节写 `0u32`（首帧哨兵）；
4. `state.store(1 /*Active*/, Release)`。

### 3.2 活跃缓冲事件帧布局（4B 严格对齐，彻底解决未对齐 `AtomicU32` 与越界！）
单条事件分流规则：
- `payload ≤ 16 KiB`（`16_384 B`）且 `user_id ≤ 128 B` → 写活跃 `mmap` 缓冲；
- `16 KiB < payload ≤ 64 KiB`（`65_536 B`）→ 直走**独立大事件通道**（直接生成单块 `.zts` 分片，提交达标后返回 `Ok(event_seq)`）；
- `payload > 64 KiB` → 前置拒收，返回 `Err(StorageError::PayloadTooLarge)`（**不占 `event_seq`**）。

每帧固定头 **44 字节** + 可变 `user_id` + 可变 `payload` + 4B `crc32_ieee` + `0..3B` 对齐填充：

| 偏移 | 大小 | 字段 | 说明 |
| :--- | :--- | :--- | :--- |
| `0x00` | 4B | `logical_len` | **`AtomicU32`（必在 4B 对齐地址！）** 整帧逻辑长度 `48 + user_id_len + payload_len`；`0` 表示终点哨兵 |
| `0x04` | 8B | `buffer_generation` | 必须严格等于 Metadata Header 的 `buffer_generation` |
| `0x0C` | 4B | `frame_no` | 缓冲内连续帧号（从 `0` 起严格 `+1`，与全局 `event_seq` 解耦！） |
| `0x10` | 8B | `event_seq` | 本 boot 全局唯一单调递增事件号（从 `1` 起） |
| `0x18` | 4B | `table_id` | FNV-1a 32-bit 表 ID |
| `0x1C` | 1B | `priority` | `0=Critical`, `1=Urgent`, `2=Normal` |
| `0x1D` | 1B | `frame_flags` | `0`（保留位须为 0） |
| `0x1E` | 2B | `user_id_len` | 采集时固化的 `user_id` UTF-8 字节数（`0..=128`） |
| `0x20` | 8B | `timestamp_ms` | 事件采集时间（UTC 毫秒，有符号 `i64`） |
| `0x28` | 4B | `payload_len` | payload 字节数（`0..=16_384`） |
| `0x2C` | `U` B | `user_id` | UTF-8 字节 |
| `0x2C+U` | `P` B | `payload` | 原始业务载荷 |
| `0x2C+U+P` | 4B | `crc32_ieee` | 覆盖 `0x00 .. (0x2C+U+P)`（含 `logical_len` 真值）的 CRC32-IEEE |
| 末尾 | `0..3` B | `padding` | `pad = (4 - (logical_len % 4)) % 4`，写 `0`；`stride = logical_len + pad` |

**写前安全边界检查与提交顺序（在短互斥锁内串行化执行）**：
1. 计算 `logical_len = 48 + U + P`、`stride = align_up(logical_len, 4)`；
2. Checked arithmetic 校验：`offset.checked_add(stride)?.checked_add(4)? <= data_capacity`（`+4` 为下一帧 4B 哨兵）；不足则**立即先切换至空闲缓冲**（若全部缓冲均在封存中，返回 `Err(StorageError::Saturated)` 且**不消耗 `event_seq`**）；
3. 写入 `0x04..0x2C+U+P`、计算并写入 `crc32_ieee`、写入 `padding`、在 `offset + stride` 写入 `0u32` 下一哨兵；
4. **`logical_len.store(logical_len_val, Release)`** 发布本帧；
5. 若新 `offset >= 112 KiB`（软水位），切缓冲并唤醒后台 `Sealer`。

---

## 4. 解耦 `fsync` 封存与不可变分片格式（`.zts` — Chunked AEAD）

### 4.1 封存两阶段与释放不变量
1. **阶段一（关键路径，无 `fsync`）**：`Sealer` 将旧缓冲按 `priority` 拆分为最多 3 组（`p0/p1/p2`），每组按 **16–32 KiB 明文目标**切分为自包含 Micro-Chunk，逐块执行 `LZ4 Block 压缩 → AEAD 加密`，将**全部非空子分片** `write_all()` 到 `segments/.tmp_p<prio>_<seg_id>.zts`。
   - **释放硬不变量**：Standard 模式下，**必须等本缓冲拆出的全部子分片均完成 `write_all` 之后**，才允许重置并释放源活跃缓冲；Durable 模式下，必须等全部子分片完成 `fsync + rename + dir_fsync` 后才释放源缓冲。
2. **阶段二（有界异步持久化队列）**：将待持久化 `.tmp` 列表推入有界队列（上限如 16 个分片）顺序执行 `fsync → rename → dir_fsync`，避免单个慢 `fsync` 卡死下一次缓冲封存。

### 4.2 `.zts` Segment Header（固定 64 字节，Little-Endian）
| 偏移 | 大小 | 字段 | 说明 |
| :--- | :--- | :--- | :--- |
| `0x00` | 4B | `magic` | ASCII 字节串 `b"ZTSG"` (`[0x5A, 0x54, 0x53, 0x47]`) |
| `0x04` | 1B | `version` | `3u8` |
| `0x05` | 1B | `priority` | `0=Critical`, `1=Urgent`, `2=Normal` |
| `0x06` | 1B | `compression` | `0=None`, `1=LZ4Block`（生产默认 `1`） |
| `0x07` | 1B | `cipher` | `1=ChaCha20Poly1305`（默认）, `2=Aes128Gcm`（生产禁用 `0`） |
| `0x08` | 2B | `key_id` | 密钥版本号（`u16`） |
| `0x0A` | 2B | `chunk_count` | 包含的 Micro-Chunk 数量（`>= 1`） |
| `0x0C` | 1B | `split_depth` | 413 拆包深度（`0..=8`） |
| `0x0D` | 3B | `reserved` | 全 `0` |
| `0x10` | 16B | `boot_id` | 所属启动周期 UUID |
| `0x20` | 8B | `segment_id` | 本分片单调递增 ID（持久化于 `meta.bin`） |
| `0x28` | 8B | `min_seq` | 本分片所有 Chunk 的 `min(chunk_min_seq)`（413 拆包时由块头精确重算！） |
| `0x30` | 8B | `max_seq` | 本分片所有 Chunk 的 `max(chunk_max_seq)`（413 拆包时由块头精确重算！） |
| `0x38` | 4B | `event_count` | 本分片所有 Chunk 的 `sum(chunk.event_count)` |
| `0x3C` | 4B | `header_crc32` | 对 `0x00..0x3C` 的 CRC32-IEEE |

### 4.3 Micro-Chunk 布局（固定 40B 头部 + 12B Nonce + 密文 + 16B Tag）
每个 Micro-Chunk 固定开销为 **`40 + 12 + 16 = 68 B`**（估算 Envelope 预算时必须计入）：

| 偏移 | 大小 | 字段 | 说明 |
| :--- | :--- | :--- | :--- |
| `0x00` | 8B | `origin_segment_id` | 最初封存的原始分片 ID（413 拆包后永不变！） |
| `0x08` | 4B | `chunk_index` | 块在原始分片内序号（从 `0` 递增，拆包后永不变！） |
| `0x0C` | 4B | `event_count` | 本块包含的事件条数 |
| `0x10` | 8B | `chunk_min_seq` | 本块最小 `event_seq`（支持 413 零解密重建子分片头！） |
| `0x18` | 8B | `chunk_max_seq` | 本块最大 `event_seq` |
| `0x20` | 4B | `raw_len` | LZ4 Block 解压后精确明文字节数（硬上限 `128 KiB`） |
| `0x24` | 4B | `cipher_len` | 密文字节数（不含 12B Nonce 与 16B Tag） |
| `0x28` | 12B | `nonce` | 计数 Nonce：`nonce_domain(4B, LE) || chunk_counter(8B, LE)` |
| `0x34` | `C` B | `ciphertext` | AEAD 加密载荷 |
| `0x34+C` | 16B | `auth_tag` | Poly1305 / GCM 128-bit 认证标签 |

**Chunk 明文内记录编码**：LZ4 Block 解压出 `raw_len` 字节，由紧凑连续的事件记录组成（`[event_seq(8B) | table_id(4B) | priority(1B) | timestamp_ms(8B) | user_id_len(2B) | payload_len(4B) | user_id | payload]*`），解析必须恰好消费全部 `raw_len` 字节（**任何尾随字节一律视为损坏**）。单条 64 KiB 不可压缩大事件作为一个完整单块（`chunk_count = 1`），绝不把单条事件硬截进两个 Chunk。

### 4.4 密钥派生与 75B 规范化 `AAD_chunk`
- **子密钥派生（HKDF-SHA256）**：
  - `ikm`：设备独立密钥（推荐）或过渡主密钥；
  - `salt = install_id(16B) || boot_id(16B)`（32B）；
  - `enc_key(32B)  = HKDF-Expand(prk, b"zt-v3-enc"  || app_id_utf8 || suite(1B) || key_id(2B, BE))`；
  - `auth_key(32B) = HKDF-Expand(prk, b"zt-v3-auth" || app_id_utf8 || key_id(2B, BE))`（用于外层 `BatchEnvelope` 整批 HMAC 认证）。
- **75B 规范化 `AAD_chunk`**（绑定全部不可变块属性，绝不绑定外层可变 `segment_id`/`chunk_count`）：
  ```text
  AAD_chunk (75 bytes) =
    b"ZTC3"               (4B)
    || version            (1B)  // 3
    || cipher             (1B)  // 1=ChaCha20Poly1305, 2=Aes128Gcm
    || compression        (1B)  // 0=None, 1=LZ4Block
    || priority           (1B)
    || key_id             (2B, BE)
    || app_id_hash        (8B)  // SHA-256(app_id_utf8)[0..8]
    || install_id         (16B)
    || boot_id            (16B)
    || origin_segment_id  (8B, LE)
    || chunk_index        (4B, LE)
    || event_count        (4B, LE)
    || raw_len            (4B, LE)
    || cipher_len         (4B, LE)
    || chunk_flags        (1B)  // 0
  ```
  *(校验：`4+1+1+1+1+2+8+16+16+8+4+4+4+4+1 = 75 B`。)*

---

## 5. `BatchEnvelope` 统一上报容器（含 64B 版本化快照 + 32B 整批 HMAC）

**硬不变量**：一个 `BatchEnvelope` **严格只装同一归属域 `(app_id, install_id, boot_id)`** 的 `1..N` 个 `.zts` 分片。

```text
+-------------------------------------------------------------------+
| Envelope Header:                                                  |
|   magic(b"ZTBE", 4B) | version(3u8, 1B) | flags(1B)               |
|   key_id(2B, LE) | segment_count(2B, LE)                          |
|   app_id_len(1B) | app_id(UTF-8)                                  |
|   install_id(16B) | boot_id(16B) | attempt_id(16B, 每次尝试随机)   |
|   batch_digest(32B, SHA-256 不可变逻辑批摘要)                      |
|   client_ts_ms(8B, i64) | auth_token_len(2B) | auth_token(可选)    |
+-------------------------------------------------------------------+
| Table Dict (本批用到的全部表名，自包含防乱序/代传丢表名):            |
|   dict_count(2B) | [table_id(4B) | name_len(1B) | name_utf8]*     |
+-------------------------------------------------------------------+
| Client Status Snapshot (精确 64 bytes，版本化 TLV):                |
|   snapshot_version(1B=1) | snapshot_len(2B=64) | snap_flags(1B=0) |
|   snapshot_rev(8B, u64)  | snapshot_at_ms(8B, i64)                |
|   client_max_seq(8B, u64)                                         |
|   pending_critical(4B)   | pending_urgent(4B) | pending_normal(4B)|
|   pending_bytes(8B, u64)                                          |
|   dropped_quota(4B)      | dropped_oversize(4B)                   |
|   dropped_corrupted(4B)  | dropped_saturated(4B)                  |
+-------------------------------------------------------------------+
| Segments Payload:                                                 |
|   [segment_len(4B) | segment_bytes(.zts 完整字节流)] * segment_cnt |
+-------------------------------------------------------------------+
| Envelope Auth Trailer (32 bytes):                                 |
|   envelope_mac = HMAC-SHA256(auth_key,                            |
|                  EnvelopeHeader(不含 attempt_id/client_ts/token)  |
|                  || TableDict || Snapshot || SegmentsPayload)     |
+-------------------------------------------------------------------+
```
- **快照字节复算**：`1+2+1 + 8+8+8 + 4+4+4+8 + 4+4+4+4 = 64 B`，精确无误！
- **`batch_digest`（32B 强摘要，取代不安全的 FNV64）**：`SHA-256(b"ZTB3" || app_id || install_id || boot_id || sorted([origin_segment_id, chunk_index, cipher_len, auth_tag]))`；逻辑批身份与网络重试（`attempt_id`/`client_ts`/`auth_token` 变化）解耦，且跨进程/跨 boot 绝对不碰撞！
- **整批归属认证**：`envelope_mac` 绑定租户、安装、启动周期、表名字典、快照与全部 `.zts` 块清单，彻底堵住外层伪造、漏块或替换账户归属漏洞。

---

## 6. 崩溃恢复算法（零误删、绝不凭 `sealed_max_seq` 跳过）

1. **`.tmp_*` 临时分片四分类恢复**：
   - `Valid`（Header CRC + 长度 + 若有密钥则全部 Chunk Tag 通过）→ 执行 `fsync + rename + dir_fsync` 提升（promote）为正式 `.zts`；
   - `KeyUnavailable / TransientIoError`（暂时缺密钥或权限错误）→ **原样保留不删**，等待密钥/权限恢复；
   - `Truncated / Corrupt`（明确半写或 CRC/Tag 损坏）→ 仅当对应源 `active_*.mmap` 仍持有未复用数据时安全删除；否则移入 `quarantine/` 留证。
2. **正式 `.zts` 索引重建**：校验全部 `segments/*.zts` 的 Header CRC 与文件总长，非法文件移入 `quarantine/`。
3. **活跃 `active_*.mmap` 安全恢复**：
   - 校验 64B Metadata Header 的 `magic`、`header_crc32`、`data_offset`、`data_capacity`；
   - 若 `state == Invalid(0)`，说明上次复用尚未完成，跳过；
   - 否则从 `data_offset` 处开始顺序扫描帧（`expected_frame_no = 0, 1, 2...`）：严格验证 `offset + 48 <= data_capacity`、`logical_len != 0`、`offset + stride <= data_capacity`、`frame.buffer_generation == header.buffer_generation`、`frame.frame_no == expected_frame_no`、`CRC32-IEEE` 校验通过，遇不满足即止；
   - **M0 恢复铁律**：**将扫描出的全部有效帧保留原 `header.boot_id` 与原 `event_seq` 按 `priority` 全部重封为 `.zts` 分片（使用独立恢复 nonce 域 `nonce_domain = 1` 防 nonce 复用），绝不使用 `sealed_max_seq` 过滤跳过！** 极小概率出现的“封存刚完成、重置未完成时崩溃”产生的重复事件，100% 交由服务端 `(app_id, install_id, boot_id, event_seq)` 事件级幂等层精确消重。
4. **初始化新周期**：为本次启动生成全新 128-bit `boot_id`，新 `event_seq` 从 `1` 单调递增；按 `buffer_generation + 1` 重新发布活跃缓冲；清理过期 `quarantine/` 文件。
