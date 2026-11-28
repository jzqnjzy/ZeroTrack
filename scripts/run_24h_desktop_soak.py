#!/usr/bin/env python3
"""
ZeroTrack 24-Hour REAL macOS (Swift Apple SDK) + Linux (x86_64 Rust SDK) Chaos Soak Orchestrator.
Runs macOS (local Mac Studio Apple Silicon) and Linux (remote x86_64 Ubuntu) in parallel threads:
  - 4-thread variable-rate writers (400 eps normal + 1,600 eps 4x burst + 4-20 KiB direct-channel payloads)
  - Real abrupt `SIGKILL` (kill -9) mid-write kills (NO flush!) + restart mmap salvage
  - Offline/Online network cycles + intentional duplicate HTTP replays
  - Multi-endpoint JP <-> US2 primary/fallback alternation & failover during shared 30-min SPOF chaos
  - Live Markdown dashboards + ClickHouse exact reconciliation every 5-min cycle
"""

import argparse
import datetime
import json
import os
import signal
import subprocess
import threading
import time
from pathlib import Path

JP_HOST = os.environ.get("ZT_PRIMARY_HOST", "127.0.0.1")
JP_SSH_PORT = os.environ.get("ZT_PRIMARY_SSH_PORT", "22")
US2_HOST = os.environ.get("ZT_SECONDARY_HOST", "127.0.0.1")
JP_INGEST = f"http://{JP_HOST}:18900/v1/ingest"
US2_INGEST = f"http://{US2_HOST}:18900/v1/ingest"
JP_BASE = f"http://{JP_HOST}:18900"
US2_BASE = f"http://{US2_HOST}:18900"
ADMIN_TOKEN = os.environ.get("ZT_ADMIN_TOKEN", "CHANGE_ME")
CH_USER = os.environ.get("ZT_CH_USER", "zerotrack")
CH_PASS = os.environ.get("ZT_CH_PASS", "CHANGE_ME")
APP_ID = os.environ.get("ZT_APP_ID", "zerotrack-ha")
REPO_ROOT = Path(__file__).resolve().parent.parent
MACOS_BIN = os.environ.get("ZT_MACOS_BIN", str(REPO_ROOT / "sdks/macos-soak-cli/zt_macos_soak"))

STOP_REQUESTED = False


def handle_sig(signum, frame):
    global STOP_REQUESTED
    STOP_REQUESTED = True


signal.signal(signal.SIGTERM, handle_sig)
signal.signal(signal.SIGINT, handle_sig)


def run_cmd(cmd, timeout=30):
    try:
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
        return r.returncode, r.stdout.strip(), r.stderr.strip()
    except Exception as e:
        return -1, "", str(e)


def ssh_jp(script, timeout=25):
    return run_cmd(
        ["ssh", "-p", JP_SSH_PORT, "-o", "ConnectTimeout=8", f"root@{JP_HOST}", script],
        timeout=timeout,
    )


def ch_query(host, sql, timeout=15):
    return run_cmd(
        [
            "curl", "-fsS", "--max-time", str(timeout),
            "-H", f"X-ClickHouse-User: {CH_USER}",
            "-H", f"X-ClickHouse-Key: {CH_PASS}",
            "--data-binary", sql,
            f"http://{host}:18123/",
        ],
        timeout=timeout + 3,
    )


def query_user_health(base_url, user_id):
    rc, out, _ = run_cmd(
        [
            "curl", "-fsS", "--max-time", "10",
            "-H", f"X-ZT-Admin-Token: {ADMIN_TOKEN}",
            f"{base_url}/v1/admin/user-health?app_id={APP_ID}&user_id={user_id}",
        ],
        timeout=15,
    )
    if rc == 0 and out:
        try:
            return json.loads(out)
        except Exception:
            return None
    return None


def parse_heartbeats(path):
    if not path.exists():
        return []
    rows = []
    for line in path.read_text(errors="ignore").splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            obj = json.loads(line)
            if obj.get("event") == "heartbeat":
                rows.append(obj)
        except Exception:
            pass
    return rows


def summarize(hbs):
    if not hbs:
        return {}
    by_pid = {}
    for h in hbs:
        by_pid[h.get("pid")] = h

    total_raw = sum(h.get("raw_bytes", 0) for h in by_pid.values())
    total_wire = sum(h.get("wire_bytes", 0) for h in by_pid.values())
    total_batches = sum(h.get("batches_ok", 0) for h in by_pid.values())
    total_errs = sum(h.get("batches_err", 0) for h in by_pid.values())
    total_dups = sum(h.get("dup_replays", h.get("duplicate_replays", 0)) for h in by_pid.values())
    total_failovers = sum(h.get("failovers", 0) for h in by_pid.values())
    total_over16 = sum(h.get("over_16ms", 0) for h in by_pid.values())
    total_rt_enq = sum(h.get("rt_enqueued", 0) for h in by_pid.values())
    total_rt_drn = sum(h.get("rt_drained", 0) for h in by_pid.values())
    total_rt_drop = sum(h.get("rt_dropped", 0) for h in by_pid.values())
    total_rt_over1 = sum(h.get("rt_over_1ms", 0) for h in by_pid.values())

    cpus = [h.get("cpu_1core_pct", h.get("cpu_pct", 0.0)) for h in hbs if h.get("cpu_1core_pct", h.get("cpu_pct", 0.0)) > 0]
    mems = [h.get("phys_kb", h.get("pss_kb", h.get("rss_kb", 0))) / 1024.0 for h in hbs if h.get("phys_kb", h.get("pss_kb", h.get("rss_kb", 0))) > 0]
    rsss = [h.get("rss_kb", 0) / 1024.0 for h in hbs if h.get("rss_kb", 0) > 0]
    p50s = [h.get("p50_us", 0.0) for h in hbs if h.get("p50_us", 0.0) > 0]
    p99s = [h.get("p99_us", 0.0) for h in hbs if h.get("p99_us", 0.0) > 0]
    rt_p99s = [h.get("rt_p99_us", 0.0) for h in hbs if h.get("rt_p99_us", 0.0) > 0]
    rt_maxs = [h.get("rt_max_us", 0.0) for h in hbs if h.get("rt_max_us", 0.0) > 0]
    last = hbs[-1]

    return {
        "boots": len(by_pid),
        "raw_mib": total_raw / 1048576.0,
        "wire_mib": total_wire / 1048576.0,
        "comp_ratio": (total_raw / total_wire) if total_wire > 0 else 0.0,
        "batches_ok": total_batches,
        "batches_err": total_errs,
        "dup_replays": total_dups,
        "failovers": total_failovers,
        "over_16ms": total_over16,
        "rt_enqueued": total_rt_enq,
        "rt_drained": total_rt_drn,
        "rt_dropped": total_rt_drop,
        "rt_over_1ms": total_rt_over1,
        "max_rt_p99_us": max(rt_p99s) if rt_p99s else 0.0,
        "max_rt_max_us": max(rt_maxs) if rt_maxs else 0.0,
        "avg_cpu": sum(cpus) / len(cpus) if cpus else 0.0,
        "avg_mem_mb": sum(mems) / len(mems) if mems else 0.0,
        "peak_mem_mb": max(mems) if mems else 0.0,
        "peak_rss_mb": max(rsss) if rsss else 0.0,
        "avg_p50_us": sum(p50s) / len(p50s) if p50s else 0.0,
        "max_p99_us": max(p99s) if p99s else 0.0,
        "last": last,
    }


def write_dashboard(platform_title, mem_label, report_dir, run_id, user_id, start_ts, target_secs, cycle_idx, kills, stats, jp_health, us2_health, jp_cnt, us2_cnt, status="RUNNING"):
    elapsed_h = (time.time() - start_ts) / 3600.0
    now_str = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    def agg(rows):
        if not rows:
            return 0, 0, 0, 0, 0, 0
        return (
            len(rows),
            sum(r.get("client_max_seq", 0) for r in rows),
            sum(r.get("server_received_events", 0) for r in rows),
            sum(r.get("client_pending_total", 0) for r in rows),
            sum(r.get("unexplained_delta", 0) for r in rows),
            sum(1 for r in rows if r.get("health_status") != "HEALTHY"),
        )

    jb, jc, js, jp_p, jd, ju = agg(jp_health)
    ub, uc, us, up_p, ud, uu = agg(us2_health)
    last = stats.get("last", {})

    md = f"""# ZeroTrack REAL {platform_title} SDK + HA ClickHouse LIVE DASHBOARD

- **Run ID**: `{run_id}` (User: `{user_id}`)
- **Updated**: `{now_str}`
- **Elapsed**: `{elapsed_h:.2f} h` / Target `{target_secs / 3600.0:.2f} h`
- **Status**: `{status}`

## 1. Chaos & Workload Summary
| Metric | Value |
| :--- | :--- |
| Completed Cycles / Process Boots | `{cycle_idx}` / `{stats.get("boots", 0)}` |
| Real `SIGKILL` (`kill -9`) + `mmap` Recoveries | `{kills}` |
| Multi-Endpoint Failovers (`JP ↔ US2`) | `{stats.get("failovers", 0)}` |
| Intentional Duplicate Batch Replays | `{stats.get("dup_replays", 0)}` |
| Batches Committed / Errors | `{stats.get("batches_ok", 0)}` / `{stats.get("batches_err", 0)}` |
| Raw Logged / Encrypted Wire Volume | `{stats.get("raw_mib", 0.0):.2f} MiB` → `{stats.get("wire_mib", 0.0):.2f} MiB` (Compression **`{stats.get("comp_ratio", 0.0):.2f}x`**) |

## 2. Resource Consumption
| Resource | Measured Value |
| :--- | :--- |
| CPU (Avg % of 1 core) | `{stats.get("avg_cpu", 0.0):.1f}%` of 1 core |
| Memory {mem_label} (Avg / Peak) | `{stats.get("avg_mem_mb", 0.0):.2f} MiB` / **`{stats.get("peak_mem_mb", 0.0):.2f} MiB`** (Peak RSS `{stats.get("peak_rss_mb", 0.0):.2f} MiB`) |
| `track()` Latency (`avg p50` / `max p99`) | `{stats.get("avg_p50_us", 0.0):.1f} µs` / `{stats.get("max_p99_us", 0.0):.1f} µs` (`>16.6ms`: `{stats.get("over_16ms", 0)}`) |
| v1.4 Wait-Free Realtime (`enq` / `drained` / `dropped`) | `{stats.get("rt_enqueued", 0)}` / `{stats.get("rt_drained", 0)}` / `{stats.get("rt_dropped", 0)}` (`max p99`: `{stats.get("max_rt_p99_us", 0.0):.2f} µs`, `max`: `{stats.get("max_rt_max_us", 0.0):.2f} µs`, **`>1ms`: `{stats.get("rt_over_1ms", 0)}`**) |
| Local `zerotrack` Disk Dir | `{last.get("dir_bytes", 0) / 1024.0:.1f} KiB` |

## 3. Data Integrity & ClickHouse Cross-Continent Reconciliation
| Check | JP ClickHouse (`{JP_HOST}`) | US2 ClickHouse (`{US2_HOST}`) |
| :--- | :---: | :---: |
| `zt_events FINAL` Deduplicated Count | **`{jp_cnt}`** | **`{us2_cnt}`** |
| `v_user_upload_health` Boots Tracked | `{jb}` | `{ub}` |
| `sum(client_max_seq)` | `{jc}` | `{uc}` |
| `sum(server_received_events)` | `{js}` | `{us}` |
| `sum(client_pending_total)` | `{jp_p}` | `{up_p}` |
| `sum(unexplained_delta)` | **`{jd}`** | **`{ud}`** |
| Unhealthy Boots | **`{ju}`** | **`{uu}`** |
"""
    (report_dir / "live_status.md").write_text(md)
    if status != "RUNNING":
        (report_dir / "FINAL_REPORT.md").write_text(md)


def reconcile_and_record(tag, platform_title, mem_label, report_dir, log_fn, run_id, user_id, start_ts, target_secs, cycle_idx, kills, metrics_path, status="RUNNING"):
    hbs = parse_heartbeats(metrics_path)
    stats = summarize(hbs)
    jp_health = query_user_health(JP_BASE, user_id)
    us2_health = query_user_health(US2_BASE, user_id)
    _, jp_cnt_s, _ = ch_query(JP_HOST, f"SELECT count() FROM zerotrack.zt_events FINAL WHERE app_id='{APP_ID}' AND user_id='{user_id}'")
    _, us2_cnt_s, _ = ch_query(US2_HOST, f"SELECT count() FROM zerotrack.zt_events FINAL WHERE app_id='{APP_ID}' AND user_id='{user_id}'")
    jp_cnt = int(jp_cnt_s) if jp_cnt_s.isdigit() else -1
    us2_cnt = int(us2_cnt_s) if us2_cnt_s.isdigit() else -1
    jd = sum(r.get("unexplained_delta", 0) for r in (jp_health or []))
    ud = sum(r.get("unexplained_delta", 0) for r in (us2_health or []))
    ju = sum(1 for r in (jp_health or []) if r.get("health_status") != "HEALTHY")
    uu = sum(1 for r in (us2_health or []) if r.get("health_status") != "HEALTHY")
    log_fn(f"[{tag} AUDIT #{cycle_idx}] JP_CH={jp_cnt} US2_CH={us2_cnt} delta(JP/US2)={jd}/{ud} unhealthy={ju}/{uu} cpu={stats.get('avg_cpu',0):.1f}% mem={stats.get('avg_mem_mb',0):.1f}MiB p50={stats.get('avg_p50_us',0):.1f}us rt_p99={stats.get('max_rt_p99_us',0):.2f}us rt_>1ms={stats.get('rt_over_1ms',0)}")
    write_dashboard(platform_title, mem_label, report_dir, run_id, user_id, start_ts, target_secs, cycle_idx, kills, stats, jp_health, us2_health, jp_cnt, us2_cnt, status=status)


def macos_loop(duration_secs, cycle_secs, base_rate, kill_interval_secs, run_tag="20261127"):
    run_id = f"soak_24h_macos_{run_tag}"
    user_id = f"macstudio_{run_id}"
    report_dir = Path(f"/Volumes/data/work/ZeroTrack/soak_reports/{run_id}")
    report_dir.mkdir(parents=True, exist_ok=True)
    log_path = report_dir / "orchestrator.log"
    metrics_path = report_dir / "macos_metrics.jsonl"

    def log(msg):
        ts = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        line = f"[{ts}] {msg}"
        print(line, flush=True)
        with log_path.open("a") as f:
            f.write(line + "\n")

    start_ts = time.time()
    end_ts = start_ts + duration_secs
    cycle_idx = 0
    kills = 0
    modes = ["normal", "burst", "offline_cycle", "normal"]

    def spawn_mac(mode_arg, pri, fb):
        return subprocess.Popen(
            [
                MACOS_BIN,
                "--run-id", run_id,
                "--user-id", user_id,
                "--mode", mode_arg,
                "--base-rate", str(base_rate),
                "--primary", pri,
                "--fallback", fb,
                "--metrics", str(metrics_path),
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )

    log(f"=== Starting 24h REAL macOS High-Intensity Crash Storm: kill_every={kill_interval_secs}s ===")

    while not STOP_REQUESTED and time.time() < end_ts:
        cycle_idx += 1
        mode = modes[(cycle_idx - 1) % len(modes)]
        primary = JP_INGEST if (cycle_idx % 3 != 0) else US2_INGEST
        fallback = US2_INGEST if primary == JP_INGEST else JP_INGEST

        log(f"--- macOS Cycle #{cycle_idx}: mode={mode}, crash_storm=True (every {kill_interval_secs}s), rate={base_rate} eps, primary={primary} ---")
        proc = spawn_mac(mode, primary, fallback)

        cycle_end = min(end_ts, time.time() + cycle_secs)
        next_kill_ts = time.time() + max(15, kill_interval_secs)
        double_tap_done = False

        while not STOP_REQUESTED and time.time() < cycle_end:
            now = time.time()
            if proc.poll() is not None:
                proc = spawn_mac(mode, primary, fallback)
            if now >= next_kill_ts and (cycle_end - now) >= 15:
                proc.kill()
                try:
                    proc.wait(timeout=5)
                except Exception:
                    pass
                kills += 1
                log(f"[macOS SIGKILL #{kills}] Killed mid-{mode} (NO flush!)...")
                time.sleep(1.0)
                if not double_tap_done:
                    double_tap_done = True
                    p2 = spawn_mac(mode, primary, fallback)
                    time.sleep(2.5)
                    p2.kill()
                    try:
                        p2.wait(timeout=5)
                    except Exception:
                        pass
                    kills += 1
                    log(f"[macOS DOUBLE-TAP #{kills}] Killed mid-recovery!")
                    time.sleep(1.0)
                proc = spawn_mac(mode, primary, fallback)
                next_kill_ts = time.time() + max(15, kill_interval_secs)
                continue
            time.sleep(min(1.5, max(0.2, cycle_end - time.time())))

        if proc.poll() is None:
            proc.kill()
            try:
                proc.wait(timeout=5)
            except Exception:
                pass
            kills += 1
            log(f"[macOS SIGKILL #{kills}] End-of-cycle kill + drain salvage verification...")
        time.sleep(1.0)
        drain = spawn_mac("drain_only", JP_INGEST, US2_INGEST)
        time.sleep(15)
        drain.terminate()
        try:
            drain.wait(timeout=5)
        except Exception:
            drain.kill()

        reconcile_and_record("macOS", "macOS Apple Silicon Swift", "phys_footprint", report_dir, log, run_id, user_id, start_ts, duration_secs, cycle_idx, kills, metrics_path)

    drain = spawn_mac("drain_only", JP_INGEST, US2_INGEST)
    time.sleep(20)
    drain.terminate()
    reconcile_and_record("macOS", "macOS Apple Silicon Swift", "phys_footprint", report_dir, log, run_id, user_id, start_ts, duration_secs, cycle_idx, kills, metrics_path, status="COMPLETED")


def linux_loop(duration_secs, cycle_secs, base_rate, kill_interval_secs, run_tag="20261127"):
    run_id = f"soak_24h_linux_{run_tag}"
    user_id = f"linux_x86_{run_id}"
    report_dir = Path(f"/Volumes/data/work/ZeroTrack/soak_reports/{run_id}")
    report_dir.mkdir(parents=True, exist_ok=True)
    log_path = report_dir / "orchestrator.log"
    metrics_local = report_dir / "linux_metrics.jsonl"
    remote_metrics = f"/opt/zerotrack/linux-soak/metrics_{run_id}.jsonl"
    remote_data = f"/opt/zerotrack/linux-soak/data_{run_id}"

    def log(msg):
        ts = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        line = f"[{ts}] {msg}"
        print(line, flush=True)
        with log_path.open("a") as f:
            f.write(line + "\n")

    def spawn_linux(mode_arg, pri, fb):
        ssh_jp(
            f"pkill -9 -x zt_soak_worker 2>/dev/null || true; "
            f"nohup /opt/zerotrack/linux-soak/zt_soak_worker "
            f"--data-dir {remote_data} --metrics-log {remote_metrics} "
            f"--app-id {APP_ID} --user-id {user_id} "
            f"--primary {pri} --fallback {fb} "
            f"--duration-secs 0 --mode {mode_arg} --threads 4 --base-rate {base_rate} "
            f">/opt/zerotrack/linux-soak/worker.out 2>&1 </dev/null &"
        )

    ssh_jp(f"mkdir -p {remote_data}")
    start_ts = time.time()
    end_ts = start_ts + duration_secs
    cycle_idx = 0
    kills = 0
    modes = ["normal", "burst", "offline_cycle", "bg_cycle"]

    log(f"=== Starting 24h REAL Linux x86_64 High-Intensity Crash Storm: kill_every={kill_interval_secs}s ===")

    while not STOP_REQUESTED and time.time() < end_ts:
        cycle_idx += 1
        mode = modes[(cycle_idx - 1) % len(modes)]
        primary = US2_INGEST if (cycle_idx % 2 == 1) else JP_INGEST
        fallback = JP_INGEST if primary == US2_INGEST else US2_INGEST

        log(f"--- Linux Cycle #{cycle_idx}: mode={mode}, crash_storm=True (every {kill_interval_secs}s), rate={base_rate} eps, primary={primary} ---")
        spawn_linux(mode, primary, fallback)

        cycle_end = min(end_ts, time.time() + cycle_secs)
        next_kill_ts = time.time() + max(15, kill_interval_secs)
        double_tap_done = False

        while not STOP_REQUESTED and time.time() < cycle_end:
            now = time.time()
            if now >= next_kill_ts and (cycle_end - now) >= 15:
                ssh_jp("pkill -9 -x zt_soak_worker || true")
                kills += 1
                log(f"[Linux SIGKILL #{kills}] Killed remote x86_64 worker mid-{mode} (NO flush!)...")
                time.sleep(1.0)
                if not double_tap_done:
                    double_tap_done = True
                    spawn_linux(mode, primary, fallback)
                    time.sleep(2.5)
                    ssh_jp("pkill -9 -x zt_soak_worker || true")
                    kills += 1
                    log(f"[Linux DOUBLE-TAP #{kills}] Killed mid-recovery!")
                    time.sleep(1.0)
                spawn_linux(mode, primary, fallback)
                next_kill_ts = time.time() + max(15, kill_interval_secs)
                continue
            time.sleep(min(2.0, max(0.5, cycle_end - time.time())))

        if not STOP_REQUESTED:
            ssh_jp("pkill -9 -x zt_soak_worker || true")
            kills += 1
            log(f"[Linux SIGKILL #{kills}] End-of-cycle kill + drain salvage verification...")
            time.sleep(1.5)
            ssh_jp(
                f"/opt/zerotrack/linux-soak/zt_soak_worker "
                f"--data-dir {remote_data} --metrics-log {remote_metrics} "
                f"--app-id {APP_ID} --user-id {user_id} "
                f"--primary {JP_INGEST} --fallback {US2_INGEST} "
                f"--duration-secs 15 --mode drain_only --threads 1 --base-rate 100",
                timeout=35,
            )

        run_cmd(["scp", "-P", JP_SSH_PORT, "-o", "ConnectTimeout=8", f"root@{JP_HOST}:{remote_metrics}", str(metrics_local)], timeout=20)
        reconcile_and_record("Linux", "Linux x86_64 Rust", "PSS", report_dir, log, run_id, user_id, start_ts, duration_secs, cycle_idx, kills, metrics_local)

    ssh_jp(
        f"pkill -9 -x zt_soak_worker 2>/dev/null || true; "
        f"/opt/zerotrack/linux-soak/zt_soak_worker --data-dir {remote_data} --metrics-log {remote_metrics} "
        f"--app-id {APP_ID} --user-id {user_id} --primary {JP_INGEST} --fallback {US2_INGEST} "
        f"--duration-secs 20 --mode drain_only --threads 1 --base-rate 100",
        timeout=40,
    )
    run_cmd(["scp", "-P", JP_SSH_PORT, "-o", "ConnectTimeout=8", f"root@{JP_HOST}:{remote_metrics}", str(metrics_local)], timeout=20)
    reconcile_and_record("Linux", "Linux x86_64 Rust", "PSS", report_dir, log, run_id, user_id, start_ts, duration_secs, cycle_idx, kills, metrics_local, status="COMPLETED")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--duration-secs", type=int, default=86400)
    ap.add_argument("--cycle-secs", type=int, default=300)
    ap.add_argument("--kill-interval-secs", type=int, default=25)
    ap.add_argument("--base-rate", type=int, default=400)
    ap.add_argument("--run-tag", default="20261127")
    args = ap.parse_args()

    t_mac = threading.Thread(target=macos_loop, args=(args.duration_secs, args.cycle_secs, args.base_rate, args.kill_interval_secs, args.run_tag), name="macos-soak")
    t_lin = threading.Thread(target=linux_loop, args=(args.duration_secs, args.cycle_secs, args.base_rate, args.kill_interval_secs, args.run_tag), name="linux-soak")
    t_mac.start()
    t_lin.start()
    t_mac.join()
    t_lin.join()


if __name__ == "__main__":
    main()
