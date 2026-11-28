# ZeroTrack 自动智能上报引擎与传输协议规范

> 版本：v0.3（可冻结开工版）  
> 关联文档：[总架构设计](./ARCHITECTURE.md) | [存储引擎与唯一字节规范](./STORAGE_FORMAT.md) | [服务端接入与对账架构](./SERVER_INGEST_ARCHITECTURE.md)

---

## 1. 完备智能调度状态机（`SmartScheduler`）

```mermaid
stateDiagram-v2
    [*] --> Idle

    Idle --> Debouncing : "track(Critical) / 切后台"
    Idle --> Waiting : "track(Urgent/Normal) / 启动有积压"
    Idle --> PausedOffline : "网络断开"

    Debouncing --> Uploading : "防抖到期 -> 先 seal_active -> lease_next_batch"
    Debouncing --> PausedOffline : "网络断开"

    Waiting --> Uploading : "定时/阈值到期 -> 先 seal_active -> lease_next_batch"
    Waiting --> Debouncing : "收到 Critical 事件"
    Waiting --> PausedOffline : "网络断开"

    Uploading --> Waiting : "200 明确收据(digest+lease_gen匹配) 且仍有符合条件积压"
    Uploading --> Idle : "200 明确收据 且队列已空"
    Uploading --> Backoff : "超时 / 5xx / 429 / 裸202 / 400熔断 / 租约TTL到期"
    Uploading --> Uploading : "413 零解密分块拆包重试 (split_depth <= 8)"
    Uploading --> Waiting : "可定位 400 SCHEMA_INVALID -> 最小失败段移入 quarantine 并继续"
    Uploading --> PausedAuth : "401 / 403 / KEY_UNKNOWN (连续刷新 <= 3)"
    Uploading --> PausedOffline : "检测到断网"

    Backoff --> Uploading : "max(local_backoff, server_retry_not_before) 到期"
    Backoff --> PausedOffline : "网络断开"

    PausedAuth --> Uploading : "Token/密钥刷新成功"
    PausedAuth --> Backoff : "刷新失败或连续 401 超 3 次"
    PausedAuth --> PausedOffline : "网络断开"

    PausedOffline --> Waiting : "网络恢复 (加 1~5s 随机抖动防惊群)"
```

### 核心防死锁与所有权不变量
1. **到期必先 `seal → lease`（解决“有事件却永远无包可发”死锁）**：
   - 当只有 1 条 `Critical` 写入活跃缓冲（远低于 112 KiB 软水位），防抖到期时，调度器必须先触发 **`seal_active(true)`**，待分片发布完成并通知唤醒后，再调用 `lease_next_batch()` 取包发送。
2. **租约所有权（`lease_generation`）与独立 Deadline 定时器**：
   - 壳层若一直 `await` 卡死的 HTTP 请求，不会主动回 `next_directive()`；因此壳层必须在 HTTP 调用外层套用**单调时钟独立超时/取消（`timeout_ms + 5s`）**，超时主动触发 `expire_leases()`；
   - 每次租借赋予全局单调递增的 **`lease_generation`**，后续任何 `ack / nack / split / quarantine` 回调都必须校验 `lease_gen` 匹配，迟到的旧回调直接丢弃，绝不误伤已重新租出的分片。
3. **本地预算预拆（解决弱网大段永久跳过死锁）**：
   - 若队头分片本身大于当前弱网 `max_envelope_bytes`（例如 Wi-Fi 时封存了 100 KiB 分片，切弱网后预算降到 48 KiB），`lease_next_batch` 不得无限跳过卡死，而应先尝试在本地调用 `split_segment_by_chunks()` 预拆至预算内；若已是不可拆单块（如 64 KiB 大事件），则允许作为单块例外放行一次以探测链路承载能力。
4. **严格区分 `server_retry_not_before_ms` 与本地退避**：
   - 服务端显式返回 `429 Retry-After`（同时支持整数秒与 RFC 9110 HTTP-date，clamp 至 `[1s, 600s]`）时，写入 `server_retry_not_before_ms`；**`Critical` 事件绝不得覆盖服务端显式限流时间**，仅在纯本地故障退避期间允许将本地剩余退避封顶至 `30s`。
   - 退避抖动算法明确使用标准 **Equal Jitter**：`half = cap / 2; delay = half + rand(0..=half)`，其中 `cap = min(300s, 2s * 2^min(failures, 10))`。

---

## 2. 优先级门控与自适应策略

### 2.1 三级优先级独立调度（口径统一为：活跃 + 封存中 + 磁盘未确认）
| 优先级 | 防抖 / 最大等待周期 | 立即触发水位（总未确认） | 低电量模式策略 |
| :--- | :--- | :--- | :--- |
| **`Critical` (p0)** | 防抖 `300 ms`（上限 `1 s`） | ≥ 1 条 | **永不降频、永不采样、永不远程禁用** |
| **`Urgent` (p1)** | 周期 `5 s` | ≥ 20 条 或 ≥ 32 KiB | 周期拉长 `2x` |
| **`Normal` (p2)** | 周期 `30 s`（远程可调） | ≥ 100 条 或 ≥ 112 KiB | 周期拉长 `3x~5x`（或可配仅 Wi-Fi） |

### 2.2 网络制式自适应预算（完整 `BatchEnvelope` 字节数，含头/字典/快照/68B 块开销）
| 环境状态 | `max_envelope_bytes` | `timeout_ms` | 说明 |
| :--- | :--- | :--- | :--- |
| **Wi-Fi / 有线** | `256 KiB ~ 512 KiB` | `15,000 ms` | 支持多分片同归属域合并打包 |
| **4G / 5G 蜂窝** | `128 KiB ~ 256 KiB` | `15,000 ms` | 平衡压缩率与移动射频能耗 |
| **弱网（2G/3G 或近 3 次 RTT > 3s）** | 降档至 `32 KiB ~ 64 KiB` | `20,000 ms` | 本地按预算预拆，连续 3 次好转平滑回升 |
| **Web `sendBeacon` 关页通道** | 硬上限 **`48 KiB`**（需警惕共享 64 KiB keepalive 累计配额） | — | 仅发单批最高优数据 |
| **离线 / 飞行模式** | `0`（挂起） | — | 彻底休眠，0 唤醒、0 耗电 |

---

## 3. 严格 ACK 收据、错误分级与 400/413 精细化处理

### 3.1 严格已提交收据（彻底杜绝普通 `202` 假 ACK）
- **仅当 HTTP 状态码为 `200 OK` 且响应 JSON 中 `acked_batch_digest == sent.batch_digest`** 时，客户端才确认本批已持久化提交并执行 `ack_segments(unlink)`；
- 普通 **`202 Accepted`**、非预期空响应体或 `acked_batch_digest` 不匹配，一律视为未确认可恢复状态（`nack` + 退避重试），绝不删除本地最后一份副本。

### 3.2 机器可读错误码处理矩阵
| HTTP / 错误码 | Core 动作 |
| :--- | :--- |
| `200 OK` + 匹配 `acked_batch_digest` | `ack_segments`（校验 `lease_gen`），清零连续失败计数，验签并应用可选顺风车配置 |
| `429` + `Retry-After` | 设置 `server_retry_not_before_ms`（支持秒/HTTP-date，clamp `[1s, 600s]`），`nack` 进 `Backoff` |
| `5xx` / 超时 / 断网 / 裸 `202` | `nack` + Equal Jitter 指数退避 |
| `413` / `PAYLOAD_TOO_LARGE` | ① 多分片批 → 拆为单分片；② 单分片 → `split_segment_by_chunks()` 零解密在块边界一分为二（`split_depth ≤ 8`）；③ 单块仍 413 → 先区分是否因 `table_dict`/`auth_token` 膨胀或代理更低上限；按 `(endpoint, path)` 学习并持久化带 TTL（24h）的 `learned_max_envelope_bytes = max(8 KiB, failed_body_len / 2)`；单块超限确认后移入 `quarantine/` |
| `401 / 403` / `KEY_UNKNOWN` | 切入 `PausedAuth` 下发 `RefreshAuth`（最多连续 3 次，超限进 `Backoff`） |
| `400 / 422` + `SCHEMA_INVALID`（带可定位 `bad_segment_ids` 或已缩至单分片） | 仅将定位到的最小失败分片移入可恢复 `quarantine/`（**绝不因 1 个坏分片牵连同批好分片！**）；若为多分片批未定位，先拆成单分片重试定位；**滑动窗口熔断**：近 10 次请求中出现 ≥ 5 次 400/422 立即熔断停止隔离、切入 `Backoff` + 半开单包探测 |
| `400` + `DECRYPT_FAILED` / 裸 `400` | 按疑似服务端异常处理：`nack` + 熔断计数 + `Backoff`，**绝不删除数据** |

---

## 4. Core ↔ Platform Shell 协作契约（带世代唤醒防丢通知）

```rust
pub struct UploadBatch {
    pub batch_digest: [u8; 32],         // 逻辑批唯一内容摘要（用于 ACK 严格校验）
    pub attempt_id: [u8; 16],           // 本次网络尝试 ID
    pub lease_gen: LeaseGeneration,     // 租约所有权代际
    pub segment_ids: Vec<u64>,
    pub endpoint_url: String,
    pub headers: Vec<(String, String)>, // Content-Type 等标准头
    pub body: Vec<u8>,                  // BatchEnvelope 完整字节流（含 HMAC）
    pub timeout_ms: u32,
    pub background_safe: bool,
}

pub enum UploadDirective {
    Idle { wake_gen: u64 },             // 带世代号：壳层仅当当前 wake_gen 未变化时才进入睡眠，彻底杜绝丢通知竞态
    Wait { delay_ms: u64, wake_gen: u64 },
    SendBatch { batch: UploadBatch },
    RefreshAuth,
}

pub enum UploadOutcome {
    Committed {
        acked_batch_digest: [u8; 32],
        server_time_ms: Option<i64>,
        signed_config_raw: Option<Vec<u8>>,
        latency_ms: u32,
    },
    RetryableError {
        http_status: Option<u16>,
        error_code: Option<String>,
        retry_after_ms: Option<u64>,
        latency_ms: u32,
    },
    PayloadTooLarge { failed_body_len: usize },
    SchemaInvalid { http_status: u16, bad_segment_ids: Vec<u64> },
    AuthOrKeyExpired { error_code: Option<String> },
}
```
所有状态变更源（`track` 需缩短等待、`Sealer` 发布新分片、`on_network_changed`、`on_lifecycle_changed`、`on_low_power_changed`、`report_auth_refreshed`、`flush`）均递增 `wake_gen` 并触发 `wakeSignal.notify()`。

---

## 5. Web 端 `sendBeacon` 专属兼容与安全契约

1. **同源优先与 CORS 规避**：浏览器跨源发送 `application/octet-stream` 可能触发 CORS 预检（`sendBeacon` 失败或被拦截）；官方推荐通过业务同源 HTTPS 反向代理路径（如 `/api/zt/ingest`）接收，并使用 `Blob([envelope], { type: 'application/octet-stream' })`。
2. **合并事件触发与排队检查**：`pagehide` 与 `visibilitychange(hidden)` 合并去抖触发（同一卸载周期仅发一次）；检查 `navigator.sendBeacon(...)` 返回布尔值，记录排队成功/失败（失败时绝不假定发出）。
3. **诚实投递语义**：仅对已完成 IndexedDB 事务的数据承诺下次启动补发；`sendBeacon` 本身 **fire-and-forget，不 `ack` IndexedDB 分片**，由服务端事件级幂等去重；单包硬上限 `≤ 48 KiB`（且一次卸载仅排队 1 包，避免打爆浏览器全局 64 KiB keepalive 累计配额）。
4. **凭证最小权限与防泄露**：短时 `auth_token` 限定 `aud=zerotrack-ingest`、仅写权限、短 TTL（如 15 分钟）且绑定租户/安装身份，**仅在临发送组入 `BatchEnvelope` 瞬间注入**；服务端与客户端严格排除请求体日志、APM 抓包和本地 WAL 中的 bearer 令牌，且禁止 HTTP 3xx 跨源重定向携带凭证。

---

## 6. 顺风车动态调控协议（RFC 8785 + Ed25519 + 绝对过期时间）

- **规范化签名输入（彻底消除跨语言序列化差异）**：
  - 采用 **RFC 8785（JCS, JSON Canonicalization Scheme）** 对 `payload` 对象进行规范化 UTF-8 序列化（仅使用整数与字符串，采样率用万分比整数 `sample_rate_bps: 0..=10000` 彻底避免浮点 `1.0` vs `1` 差异！）；
  - 待签名字节串：`b"zt-cfg-v3\0" || canonical_jcs(payload)`。
- **响应格式示例**：
```json
{
  "code": 0,
  "acked_batch_digest": "<64-hex-sha256>",
  "server_ts": 1795685400000,
  "signed_config": {
    "signing_key_id": 1,
    "signature_ed25519_hex": "<128-hex>",
    "payload": {
      "app_id": "luluchat-android",
      "protocol_version": 3,
      "config_epoch": 1,
      "config_version": 42,
      "issued_at_ms": 1795685000000,
      "expires_at_ms": 1795771400000,
      "normal_interval_ms": 60000,
      "urgent_interval_ms": 5000,
      "max_envelope_bytes": 262144,
      "max_disk_bytes": 20971520,
      "sample_rate_bps": 10000,
      "disabled_tables": [],
      "wifi_only_normal": false
    }
  }
}
```
- **客户端 6 步安全生效流水线**：
  1. 未配置可信 `configVerifyPubKey` 时直接关闭远程配置功能；
  2. 按 `signing_key_id` 用 Ed25519 公钥验证签名，并核对 `app_id` 与 `protocol_version == 3`；
  3. **绝对过期校验**：若 `now_ms >= expires_at_ms` 直接拒绝（防止首次见到旧签名的设备凭 `now + ttl` 复活过期配置！）；
  4. **防回退校验**：要求 `(config_epoch, config_version) > (persisted_epoch, persisted_version)`；合法回滚需签发更高 `config_version`，全局重置需签发更高 `config_epoch`；过期后仅回退内存生效值为默认配置，**持久化最高已接受版本不回退**；
  5. **安全 Clamp 与平滑配额**：`max_disk_bytes ∈ [2 MiB, 100 MiB]`、`max_envelope_bytes ∈ [32 KiB, 1 MiB]`、`normal_interval_ms ∈ [5s, 3600s]`；**下调 `max_disk_bytes` 时仅约束新增或平滑淘汰低优，绝不瞬删 `Critical` 分片**；`sample_rate_bps` 按 `sha256(install_id)[0..2] % 10000 < sample_rate_bps` 分桶，**`Critical` 永不受采样/禁用影响**；
  6. 原子写入 `config.bin` → 通过 `ArcSwap<RuntimeConfig>` 无锁原子替换快照。

---

## 7. 业务开发者极简 API 预览

### Android (Kotlin)
```kotlin
ZeroTrack.init(
    application = this,
    config = ZeroTrackConfig(
        endpoint = "https://ingest.example.com/v1/ingest",
        appId = "luluchat-android",
        deviceKeyProvider = { fetchOrLoadDeviceKey() },
        configVerifyPubKey = ed25519PubKey,
        enableWorkManagerFallback = true,
    )
)

// 登录后绑定用户；采集时直接固化到每条事件帧，切换账号绝不污染旧事件
ZeroTrack.setUserId("u_10086")

ZeroTrack.track(table = "click", payload = """{"btn":"send"}""", priority = Priority.URGENT)
ZeroTrack.track(table = "pay",   payload = protoBytes,          priority = Priority.CRITICAL)
```

### iOS (Swift)
```swift
ZeroTrack.initialize(config: ZeroTrackConfig(
    endpoint: "https://ingest.example.com/v1/ingest",
    appId: "luluchat-ios",
    deviceKeyProvider: { fetchOrLoadDeviceKey() },
    configVerifyPubKey: ed25519PubKey
))

ZeroTrack.setUserId("u_10086")
ZeroTrack.track(table: "click", json: #"{"btn":"send"}"#, priority: .urgent)
```

### Web (TypeScript)
```ts
import { ZeroTrack, Priority } from '@zerotrack/web';

ZeroTrack.init({
  endpoint: '/api/zt/ingest', // 推荐同源 HTTPS 路径，免 sendBeacon CORS 预检
  appId: 'luluchat-web',
  sessionKeyProvider: () => fetchSessionKey(),
  authTokenProvider: () => fetchShortLivedIngestToken(),
  lazyLoadWasm: true,
});

ZeroTrack.setUserId('u_10086');
ZeroTrack.track('page_view', { path: '/home' }, Priority.Normal);
```
