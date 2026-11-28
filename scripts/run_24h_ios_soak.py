#!/usr/bin/env python3
"""
ZeroTrack 24-Hour REAL iOS App (`com.zerotrack.soak.ios`) + HA ClickHouse Soak & Chaos Orchestrator.
Drives the visible SwiftUI `ZeroTrackSoak` app on the connected iPhone 13 Pro Max via `xcrun devicectl`:
  - Full Swift (`ZeroTrack.swift` + `zt_fast_track_c` + `URLSession` Keep-Alive + `NWPathMonitor`) stack
  - Variable rates (400 eps normal + 1,600 eps 4x burst + 4-20 KiB large payloads)
  - Real abrupt `SIGKILL` process kills mid-write (NO flush!) + restart mmap salvage
  - Offline/Online buffering cycles + intentional duplicate HTTP replays (every 25th batch)
  - Shared cross-continent HA ClickHouse (JP <-> US2) reconciliation alongside Android Mate 20!
"""

import argparse
import datetime
import json
import os
import signal
import subprocess
import time
from pathlib import Path

DEVICE_ID = os.environ.get("ZT_IOS_DEVICE_ID", "YOUR_IOS_DEVICE_UDID")
BUNDLE_ID = "com.zerotrack.soak.ios"
JP_HOST = os.environ.get("ZT_PRIMARY_HOST", "127.0.0.1")
US2_HOST = os.environ.get("ZT_SECONDARY_HOST", "127.0.0.1")
JP_INGEST = f"http://{JP_HOST}:18900/v1/ingest"
US2_INGEST = f"http://{US2_HOST}:18900/v1/ingest"
JP_BASE = f"http://{JP_HOST}:18900"
US2_BASE = f"http://{US2_HOST}:18900"
ADMIN_TOKEN = os.environ.get("ZT_ADMIN_TOKEN", "CHANGE_ME")
CH_USER = os.environ.get("ZT_CH_USER", "zerotrack")
CH_PASS = os.environ.get("ZT_CH_PASS", "CHANGE_ME")
APP_ID = os.environ.get("ZT_APP_ID", "zerotrack-ha")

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


def ch_query(host, sql, timeout=15):
    return run_cmd(
        [
            "curl",
            "-fsS",
            "--max-time",
            str(timeout),
            "-H",
            f"X-ClickHouse-User: {CH_USER}",
            "-H",
            f"X-ClickHouse-Key: {CH_PASS}",
            "--data-binary",
            sql,
            f"http://{host}:18123/",
        ],
        timeout=timeout + 3,
    )


def query_user_health(base_url, user_id):
    rc, out, _ = run_cmd(
        [
            "curl",
            "-fsS",
            "--max-time",
            "10",
            "-H",
            f"X-ZT-Admin-Token: {ADMIN_TOKEN}",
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


def launch_ios_app(run_id, user_id, mode, base_rate, primary, fallback, terminate_existing=True):
    cmd = [
        "xcrun",
        "devicectl",
        "device",
        "process",
        "launch",
        "--device",
        DEVICE_ID,
    ]
    if terminate_existing:
        cmd.append("--terminate-existing")
    cmd.extend([
        BUNDLE_ID,
        "--",
        "--run-id",
        run_id,
        "--user-id",
        user_id,
        "--mode",
        mode,
        "--base-rate",
        str(base_rate),
        "--primary",
        primary,
        "--fallback",
        fallback,
    ])
    return run_cmd(cmd, timeout=30)


def find_ios_app_pid():
    rc, out, _ = run_cmd(
        [
            "xcrun",
            "devicectl",
            "device",
            "info",
            "processes",
            "--device",
            DEVICE_ID,
        ],
        timeout=20,
    )
    if rc != 0:
        return None
    for line in out.splitlines():
        if "ZeroTrackSoak.app/ZeroTrackSoak" in line:
            parts = line.split()
            if parts and parts[0].isdigit():
                return int(parts[0])
    return None


def sigkill_ios_app():
    pid = find_ios_app_pid()
    if pid is None:
        return False, "not_running"
    rc, out, err = run_cmd(
        [
            "xcrun",
            "devicectl",
            "device",
            "process",
            "signal",
            "--device",
            DEVICE_ID,
            "--pid",
            str(pid),
            "--signal",
            "SIGKILL",
        ],
        timeout=20,
    )
    return rc == 0, f"pid={pid} rc={rc} {err}"


def pull_ios_metrics(run_id, dest_path):
    rc, _, _ = run_cmd(
        [
            "xcrun",
            "devicectl",
            "device",
            "copy",
            "from",
            "--device",
            DEVICE_ID,
            "--domain-type",
            "appDataContainer",
            "--domain-identifier",
            BUNDLE_ID,
            "--source",
            f"Documents/soak_metrics_{run_id}.jsonl",
            "--destination",
            str(dest_path),
        ],
        timeout=25,
    )
    return rc == 0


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


def summarize_metrics(hbs):
    if not hbs:
        return {}
    by_pid = {}
    for h in hbs:
        by_pid[h.get("pid")] = h

    total_raw = sum(h.get("raw_bytes", 0) for h in by_pid.values())
    total_wire = sum(h.get("wire_bytes", 0) for h in by_pid.values())
    total_batches = sum(h.get("batches_ok", 0) for h in by_pid.values())
    total_errs = sum(h.get("batches_err", 0) for h in by_pid.values())
    total_dups = sum(h.get("dup_replays", 0) for h in by_pid.values())
    total_failovers = sum(h.get("failovers", 0) for h in by_pid.values())
    total_over16 = sum(h.get("over_16ms", 0) for h in by_pid.values())

    cpus = [h.get("cpu_1core_pct", 0.0) for h in hbs if h.get("cpu_1core_pct", 0.0) > 0]
    phys = [h.get("phys_kb", 0) / 1024.0 for h in hbs if h.get("phys_kb", 0) > 0]
    rss = [h.get("rss_kb", 0) / 1024.0 for h in hbs if h.get("rss_kb", 0) > 0]
    p50s = [h.get("p50_us", 0.0) for h in hbs if h.get("p50_us", 0.0) > 0]
    p99s = [h.get("p99_us", 0.0) for h in hbs if h.get("p99_us", 0.0) > 0]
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
        "avg_cpu_1core": sum(cpus) / len(cpus) if cpus else 0.0,
        "avg_phys_mb": sum(phys) / len(phys) if phys else 0.0,
        "peak_phys_mb": max(phys) if phys else 0.0,
        "peak_rss_mb": max(rss) if rss else 0.0,
        "avg_p50_us": sum(p50s) / len(p50s) if p50s else 0.0,
        "max_p99_us": max(p99s) if p99s else 0.0,
        "last": last,
    }


def write_dashboard(report_dir, run_id, user_id, start_ts, target_secs, cycle_idx, kills, stats, jp_health, us2_health, jp_cnt, us2_cnt, status="RUNNING"):
    elapsed_h = (time.time() - start_ts) / 3600.0
    now_str = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    def agg_health(rows):
        if not rows:
            return 0, 0, 0, 0, 0, 0
        boots = len(rows)
        cmax = sum(r.get("client_max_seq", 0) for r in rows)
        srecv = sum(r.get("server_received_events", 0) for r in rows)
        pend = sum(r.get("client_pending_total", 0) for r in rows)
        delta = sum(r.get("unexplained_delta", 0) for r in rows)
        unhealthy = sum(1 for r in rows if r.get("health_status") != "HEALTHY")
        return boots, cmax, srecv, pend, delta, unhealthy

    jb, jc, js, jp_p, jd, ju = agg_health(jp_health)
    ub, uc, us, up_p, ud, uu = agg_health(us2_health)
    last = stats.get("last", {})

    md = f"""# ZeroTrack REAL iOS App (`ZeroTrackSoak`) + HA ClickHouse LIVE DASHBOARD

- **Run ID**: `{run_id}` (User: `{user_id}`, Device: `iPhone 13 Pro Max`, Bundle: `{BUNDLE_ID}`)
- **Updated**: `{now_str}`
- **Elapsed**: `{elapsed_h:.2f} h` / Target `{target_secs / 3600.0:.2f} h`
- **Status**: `{status}`

## 1. Real iOS Chaos & Workload Summary
| Metric | Value |
| :--- | :--- |
| Completed Cycles / App Boots | `{cycle_idx}` / `{stats.get("boots", 0)}` |
| Real `SIGKILL` Kills + `mmap` Recoveries | `{kills}` |
| Multi-Endpoint Failovers (`JP ↔ US2`) | `{stats.get("failovers", 0)}` |
| Intentional Duplicate Batch Replays | `{stats.get("dup_replays", 0)}` |
| Batches Committed / Errors (`URLSession`) | `{stats.get("batches_ok", 0)}` / `{stats.get("batches_err", 0)}` |
| Raw Logged / Encrypted Wire Volume | `{stats.get("raw_mib", 0.0):.2f} MiB` → `{stats.get("wire_mib", 0.0):.2f} MiB` (Compression **`{stats.get("comp_ratio", 0.0):.2f}x`**) |

## 2. Real iOS App Resource Consumption (iPhone 13 Pro Max, A15 6-Core ARM64)
| Resource | Measured Value |
| :--- | :--- |
| Battery / Thermal State | `{last.get("bat_pct", -1)}%` / **`{last.get("thermal", "unknown")}`** |
| App CPU (Avg % of 1 core / 6-core A15) | `{stats.get("avg_cpu_1core", 0.0):.1f}%` of 1 core (`{stats.get("avg_cpu_1core", 0.0) / 6.0:.2f}%` of device) |
| App Memory `phys_footprint` (Avg / Peak) | `{stats.get("avg_phys_mb", 0.0):.2f} MiB` / **`{stats.get("peak_phys_mb", 0.0):.2f} MiB`** (Peak RSS `{stats.get("peak_rss_mb", 0.0):.2f} MiB`) |
| `ZeroTrack.track()` C-FFI Latency (`avg p50` / `max p99`) | `{stats.get("avg_p50_us", 0.0):.1f} µs` / `{stats.get("max_p99_us", 0.0):.1f} µs` (`>16.6ms` calls: `{stats.get("over_16ms", 0)}`) |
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


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-id", default="soak_24h_ios_20261127")
    ap.add_argument("--duration-secs", type=int, default=86400)
    ap.add_argument("--cycle-secs", type=int, default=300)
    ap.add_argument("--kill-interval-secs", type=int, default=40)
    ap.add_argument("--base-rate", type=int, default=400)
    ap.add_argument("--init-cycles", type=int, default=0)
    ap.add_argument("--init-kills", type=int, default=0)
    ap.add_argument("--init-elapsed-secs", type=int, default=0)
    args = ap.parse_args()

    run_id = args.run_id
    user_id = f"iphone13pm_{run_id}"
    report_dir = Path(f"/Volumes/data/work/ZeroTrack/soak_reports/{run_id}")
    report_dir.mkdir(parents=True, exist_ok=True)
    log_path = report_dir / "orchestrator.log"
    metrics_local = report_dir / "ios_metrics.jsonl"

    def log(msg):
        ts = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        line = f"[{ts}] {msg}"
        print(line, flush=True)
        with log_path.open("a") as f:
            f.write(line + "\n")

    start_ts = time.time() - args.init_elapsed_secs
    end_ts = start_ts + args.duration_secs
    cycle_idx = args.init_cycles
    kills = args.init_kills
    modes = ["normal", "burst", "offline_cycle", "normal"]

    log(f"=== Starting/Resuming 24h REAL iOS High-Intensity Crash Storm: run_id={run_id}, kill_every={args.kill_interval_secs}s ===")

    while not STOP_REQUESTED and time.time() < end_ts:
        cycle_idx += 1
        mode = modes[(cycle_idx - 1) % len(modes)]
        primary = JP_INGEST if (cycle_idx % 3 != 0) else US2_INGEST
        fallback = US2_INGEST if primary == JP_INGEST else JP_INGEST

        log(f"--- iOS Cycle #{cycle_idx}: mode={mode}, crash_storm=True (every {args.kill_interval_secs}s), rate={args.base_rate} eps, primary={primary} ---")
        rc, out, err = launch_ios_app(run_id, user_id, mode, args.base_rate, primary, fallback, terminate_existing=True)
        if rc != 0:
            log(f"[WARN] launch_ios_app rc={rc} err={err}")

        cycle_end = min(end_ts, time.time() + args.cycle_secs)
        next_kill_ts = time.time() + max(20, args.kill_interval_secs)
        double_tap_done = False

        while not STOP_REQUESTED and time.time() < cycle_end:
            now = time.time()
            if now >= next_kill_ts and (cycle_end - now) >= 20:
                ok, info = sigkill_ios_app()
                if ok:
                    kills += 1
                    log(f"[iOS SIGKILL #{kills}] Killed ({info}) mid-{mode}! Relaunching...")
                    time.sleep(1.5)
                    if not double_tap_done:
                        double_tap_done = True
                        launch_ios_app(run_id, user_id, mode, args.base_rate, primary, fallback, terminate_existing=False)
                        time.sleep(4)
                        ok2, info2 = sigkill_ios_app()
                        if ok2:
                            kills += 1
                            log(f"[iOS DOUBLE-TAP #{kills}] Killed mid-recovery ({info2})!")
                            time.sleep(1.5)
                launch_ios_app(run_id, user_id, mode, args.base_rate, primary, fallback, terminate_existing=True)
                next_kill_ts = time.time() + max(20, args.kill_interval_secs)
                continue
            time.sleep(min(2.0, max(0.5, cycle_end - time.time())))

        if not STOP_REQUESTED:
            ok, info = sigkill_ios_app()
            if ok:
                kills += 1
                log(f"[iOS SIGKILL #{kills}] End-of-cycle kill ({info}) + drain salvage verification...")
                time.sleep(1.5)
            launch_ios_app(run_id, user_id, "drain_only", args.base_rate, JP_INGEST, US2_INGEST, terminate_existing=True)
            time.sleep(18)

        pull_ios_metrics(run_id, metrics_local)
        hbs = parse_heartbeats(metrics_local)
        stats = summarize_metrics(hbs)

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
        last = stats.get("last", {})
        log(f"[iOS AUDIT #{cycle_idx}] JP_CH={jp_cnt} US2_CH={us2_cnt} delta(JP/US2)={jd}/{ud} unhealthy={ju}/{uu} bat={last.get('bat_pct',-1)}%/{last.get('thermal','?')}")

        write_dashboard(report_dir, run_id, user_id, start_ts, args.duration_secs, cycle_idx, kills, stats, jp_health, us2_health, jp_cnt, us2_cnt, status="RUNNING")

    # Final drain & reconciliation
    log("=== Final iOS drain_only phase (30s) ===")
    launch_ios_app(run_id, user_id, "drain_only", args.base_rate, JP_INGEST, US2_INGEST, terminate_existing=True)
    time.sleep(30)
    pull_ios_metrics(run_id, metrics_local)
    stats = summarize_metrics(parse_heartbeats(metrics_local))
    jp_health = query_user_health(JP_BASE, user_id)
    us2_health = query_user_health(US2_BASE, user_id)
    _, jp_cnt_s, _ = ch_query(JP_HOST, f"SELECT count() FROM zerotrack.zt_events FINAL WHERE app_id='{APP_ID}' AND user_id='{user_id}'")
    _, us2_cnt_s, _ = ch_query(US2_HOST, f"SELECT count() FROM zerotrack.zt_events FINAL WHERE app_id='{APP_ID}' AND user_id='{user_id}'")
    write_dashboard(report_dir, run_id, user_id, start_ts, args.duration_secs, cycle_idx, kills, stats, jp_health, us2_health, int(jp_cnt_s or -1), int(us2_cnt_s or -1), status="COMPLETED")
    log("=== 24h REAL iOS Soak COMPLETED ===")


if __name__ == "__main__":
    main()
