---
name: zerotrack-server-smoke
description: >-
  ZeroTrack 服务端多场景冒烟与混沌压测技能（10 轮×5 分钟或自定义轮次）。
  内置完整缺陷回归与优化矩阵（覆盖 #1-#15 及高优加固项：event_seq 唯一性、中文/ASCII 超长 Panic UTF-8/JSON 与原始时间戳恢复、
  Realtime DroppedInvalidArg 丢弃汇总与满批自适应零丢弃 drain、_zt_* 保留表拦截、daemon 内存/FD/processed_zsp 卫生、
  34KiB chunk 边界 + daemon kill -9 重启防 AEAD Nonce 重用、多段 HTTP 413 缩包保 Critical、
  主节点 503 故障切换与自动回切、ZEROTRACK_APP_KEYS_FILE 多密钥轮转与启动 fail-closed、单 boot 错误隔离防饿死、
  控制面 .daemon.sock 高频 PING 防 WouldBlock、zt-ingest L1 幂等 server_ts 一致性），
  支持本机快速冒烟及 macOS 交叉编译一键部署至远端 Linux 服务器隔离实测。
  当用户要求对 ZeroTrack 服务端跑多轮冒烟测试、混沌压测、发布前回归验收或远端 Linux 实测时使用本技能。
---

# ZeroTrack 服务端多场景冒烟与混沌测试（Skill）

本技能将 ZeroTrack 服务端的 **自动化缺陷回归测试（21 项红绿单测）** 与 **真实多进程服务端多轮冒烟/混沌编排（`scripts/run_server_smoke_rounds.py`）** 固化为标准发布前验收流水线。

---

## 1. 测试资产清单

| 资产路径 | 作用 |
| :--- | :--- |
| `crates/zerotrack-spool/tests/issue_repro.rs` | Spool 5 项缺陷回归单测（#1, #2a, #2b, #3, #5） |
| `tools/zerotrack-daemon/tests/issue_repro.rs` | Daemon 13 项缺陷与优化回归测试（#6, #7a/b/c, #8, #9a/b, #10, #11a/b, #12, 单 boot 错误隔离, CLI 无密钥启动 fail-closed） |
| `tools/zt-ingest/tests/issue_repro.rs` | Ingest 5 项缺陷回归集成测试（#14a–e） |
| `tools/zerotrack-daemon/src/bin/zerotrack_spool_bench.rs` | 多场景压测/混沌发生器（支持 `bench` / `panic_and_exit` / `sigkill_target` / `chunk_boundary_34k` / `rt_drop_and_guard` / `multi_seg_413_critical`） |
| `scripts/run_server_smoke_rounds.py` | 服务端多轮冒烟与混沌编排器（内置双 `zt-ingest` + 故障注入反代，零侵入不触碰线上服务） |

---

## 2. 每轮冒烟覆盖的场景矩阵（对标 #1–#15）

每轮默认 `300s`（5 分钟），默认执行 `10` 轮（50 分钟），包含 8 个连续子阶段：

1. **启动前置门禁（CLI 无密钥 fail-closed）**：无任何密钥环境变量拉起 `zerotrack-daemon`，必须立即 `exit(2)` 并输出 `FATAL: no encryption key configured`。
2. **Phase A（多密钥 3 服务并发 + 坏 boot 隔离）**：
   - 使用 `ZEROTRACK_APP_KEYS_FILE` 同时加载 `key_id=1` 与 `key_id=2` 双密钥，模拟在线轮转：`zero-rtc-server`（`key_id=1`，4 Core + 4 Wait-Free RT，240 EPS）、`signaling-svc`（`key_id=2`，4 Core，4 KiB 负载，80 EPS）、`billing-svc`（`key_id=1`，2 Core `Durable`，20 EPS）。
   - 同时注入一个未注册 `key_id=99` 的故障服务 `bad-key-svc`，验证 daemon 严格 fail-closed（0 个 `.zts`、`zerotrack_daemon_boot_errors_total >= 1`），且**完全不饿死同机其余健康服务**。
   - **奇数轮注入主节点瞬时 503 故障（8s）**：验证无缝切备节点，主节点恢复后验证自动探测回切主节点（**#11b**）。
   - **偶数轮注入 `zerotrack-daemon` `SIGKILL` + `chunk_boundary_34k`（24×34 KiB 事件）**：验证 daemon 自动拉起与精确 chunk 预留跨重启零 AEAD Nonce 重用（**#8**）。
3. **Phase B（无节流多线程 Burst + 自适应 RT Drain 门禁）**：4 Core × 5,000 + 4 RT × 5,000，记录吞吐 EPS、Core P50/P99（µs）、RT P50/P99（ns），并强校验 `rt_drop <= 200`（正常为 `0`）。
4. **Phase C（业务进程 `SIGKILL`）**：写入中强杀不 flush，验证孤儿 `.zsp` 尾部恢复与目录收割。
5. **Phase D（增强型 Panic Hook）**：同时触发 >2400B 中文 UTF-8 panic（含 0/1 字节对齐前缀）与 >2200B 纯 ASCII panic，校验 `.panic.emergency` 合法 UTF-8、闭合 JSON 及原始 `ts` 保留（**#2a/#2b/#9a/#9b**）。
6. **Phase E（RT Drop Summary & `_zt_*` 守卫）**：断言公开 `register_table`/`track` 拒绝 `_zt_*`（**#5**），并触发 5 次 `DroppedInvalidArg` 验证 `_zt_realtime_drop_summary` 上报（**#3**）。
7. **Phase F（多段 HTTP 413 代理限流）**：反代动态设 `max_body=2500B`，发送 4 段 ~1.1 KiB 不可压缩 `Critical` 段，断言触发 413 后自动缩包、**4/4 全部送达且 `quarantine=0`、`dropped_oversize=0`**（**#10**）。
8. **Phase G（Ingest 协议探针 + 控制面高频 `PING` 压测）**：校验 `/healthz == 200`、未认证 `/v1/admin/user-health == 401`、L1 幂等重放 `server_ts` 一致（**#14d**），并对 `.daemon.sock` 连续发起 20 次高频 `PING`，断言 **20/20 返回 `PONG`**（防 `O_NONBLOCK` 竞态）。
9. **Phase H（排空、资源卫生与精确守恒对账）**：等待 `spool_backlog_bytes == 0` 且健康孤儿目录全部收割，核验全部硬门禁。

---

## 3. 标准执行步骤

### 步骤 1：先跑静态与 21 项红绿回归全量单测
```bash
cd /Volumes/data/work/ZeroTrack
cargo test --workspace -- --test-threads=1
```

### 步骤 2：编译 4 个服务端可执行文件
- **本机运行（macOS / Linux 本机）**：
```bash
cargo build --release \
  -p zerotrack-launcher \
  -p zerotrack-daemon \
  -p zt-ingest \
  --bins
```
- **macOS 交叉编译远端 Linux x86_64（需 `cargo-zigbuild`）**：
```bash
cargo zigbuild --release --target x86_64-unknown-linux-gnu.2.31 \
  -p zerotrack-launcher \
  -p zerotrack-daemon \
  -p zt-ingest \
  --bins
```

### 步骤 3：快速单轮预检（30 秒确认环境无误）
```bash
python3 scripts/run_server_smoke_rounds.py \
  --rounds 1 --round-secs 30 \
  --bin-dir target/release \
  --work-dir /tmp/zt_smoke_dryrun
```

### 步骤 4：远端 Linux 测试机执行完整 10 轮 × 5 分钟实测
> **注意**：严禁停止或修改远端 `/opt/zerotrack` 线上服务；使用 `--work-dir /tmp/zt_smoke_10r` 与独立 loopback 端口（默认 `19890..19894`）完全隔离运行。

```bash
TARGET="ubuntu@15.204.89.2"   # 替换为目标 Linux 测试机
BIN_DIR="/Volumes/data/work/ZeroTrack/target/x86_64-unknown-linux-gnu/release"

ssh "$TARGET" 'rm -rf /tmp/zt_smoke_10r && mkdir -p /tmp/zt_smoke_10r/bin'
tar -czf - \
  -C "$BIN_DIR" zerotrack-launcher zerotrack-daemon zerotrack_spool_bench zt-ingest \
  -C /Volumes/data/work/ZeroTrack/scripts run_server_smoke_rounds.py | \
  ssh "$TARGET" 'tar -xzf - -C /tmp/zt_smoke_10r/bin && mv /tmp/zt_smoke_10r/bin/run_server_smoke_rounds.py /tmp/zt_smoke_10r/ && chmod +x /tmp/zt_smoke_10r/bin/* /tmp/zt_smoke_10r/run_server_smoke_rounds.py'

# 后台常驻运行（抗 SSH 断连），日志写入 /tmp/zt_smoke_10r/run.log
ssh "$TARGET" 'nohup python3 /tmp/zt_smoke_10r/run_server_smoke_rounds.py \
  --rounds 10 --round-secs 300 \
  --bin-dir /tmp/zt_smoke_10r/bin \
  --work-dir /tmp/zt_smoke_10r \
  > /tmp/zt_smoke_10r/run.log 2>&1 < /dev/null & echo $! > /tmp/zt_smoke_10r/pid; cat /tmp/zt_smoke_10r/pid'
```

### 步骤 5：查看进度、拉取报告并清理远端临时目录
```bash
# 查看实时进度与 Markdown 报告
ssh "$TARGET" 'cat /tmp/zt_smoke_10r/smoke_report.md'

# 全部完成后拉取报告并清理远端 /tmp/zt_smoke_10r
scp "$TARGET:/tmp/zt_smoke_10r/smoke_report.md" ./soak_reports/
scp "$TARGET:/tmp/zt_smoke_10r/rounds.jsonl" ./soak_reports/
ssh "$TARGET" 'rm -rf /tmp/zt_smoke_10r'
```

---

## 4. 验收硬门禁（每轮必须全部满足才判 `PASS`）

- `unexplained_delta == 0` 且 `client_pending_total == 0`
- `quarantine_files == 0`、`remaining_boot_dirs == 0`
- `max_processed_zsp <= 2`（防 Manifest 膨胀 #7a）
- `daemon_rss_mb <= 96.0` 且 `daemon_fds <= 64`（防内存/FD 泄漏 #6）
- `rt_drop <= 200`（Burst 自适应 RT drain 门禁，实测应趋近 `0`）
- `bad_boot_iso == OK`（未知 `key_id=99` 零 `.zts`、`boot_errors >= 1` 且不饿死健康 boot）
- `ZEROTRACK_APP_KEYS_FILE` 多密钥（`key_id=1` & `key_id=2`）并发上报 100% 守恒，无密钥启动 `exit(2)`
- 控制面 `.daemon.sock` 20/20 连续 `PING` 全通
- 奇数轮 `failback == OK`（必须同时观测到切备成功与主节点恢复后回切成功 #11b）
- 每轮 Phase F `413 Crit == 4/4` 且 `dropped_oversize == 0`（#10）
- 每轮 Phase D/E/G 零错误（#2/#3/#5/#9/#12/#14d）
