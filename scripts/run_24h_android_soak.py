#!/usr/bin/env python3
"""
ZeroTrack 24-Hour Android + Cross-Continent HA ClickHouse Soak & Chaos Orchestrator.
Drives a real connected Android phone (via adb) against JP + US2 ClickHouse Replicated cluster,
injecting:
  1. Multi-threaded variable-rate writes (normal / burst / 20 KiB large payloads)
  2. Real SIGKILL (`kill -9`) mid-write crashes + restart mmap salvage
  3. Offline/Online network cycles + weak cellular + duplicate HTTP replays
  4. App background / low-power transitions
  5. Periodic real server SPOF chaos (JP zt-ingest stop, JP ClickHouse stop, US2 full-node stop)
  6. Continuous client battery/CPU/PSS/UFS + server CPU/RAM/disk + ClickHouse exact reconciliation
"""

import argparse
import datetime
import json
import os
import signal
import subprocess
import sys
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


def adb_shell(script, timeout=30):
    return run_cmd(["adb", "shell", script], timeout=timeout)


def ssh_jp(script, timeout=20):
    return run_cmd(
        ["ssh", "-p", JP_SSH_PORT, "-o", "ConnectTimeout=8", f"root@{JP_HOST}", script],
        timeout=timeout,
    )


def ssh_us2(script, timeout=20):
    return run_cmd(
        ["ssh", "-o", "ConnectTimeout=8", f"ubuntu@{US2_HOST}", script],
        timeout=timeout,
    )


def ch_query(host, sql, timeout=15):
    rc, out, err = run_cmd(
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
    return rc, out, err


def sample_android_battery():
    rc, out, _ = adb_shell("dumpsys battery", timeout=10)
    info = {}
    if rc == 0:
        for line in out.splitlines():
            if ":" in line:
                k, v = line.split(":", 1)
                k = k.strip().lower()
                if k in ("level", "temperature", "voltage", "status", "charge counter", "current now"):
                    info[k] = v.strip()
    return info


def sample_server_stats():
    stats = {}
    rc, out, _ = ssh_jp(
        "ps -o rss,%cpu,comm -C clickhouse -C zt-ingest --no-headers; echo '---'; df -BG / | tail -n 1"
    )
    stats["jp"] = out if rc == 0 else "unreachable"
    rc2, out2, _ = ssh_us2(
        "ps -o rss,%cpu,comm -C clickhouse -C zt-ingest --no-headers; echo '---'; df -BG / | tail -n 1"
    )
    stats["us2"] = out2 if rc2 == 0 else "unreachable"
    return stats


def check_us2_disk_free_gb():
    rc, out, _ = ssh_us2("df -BG / | awk 'NR==2 {gsub(/G/,\"\",$4); print $4}'")
    if rc == 0 and out.isdigit():
        return int(out)
    return 999


def query_user_health(base_url, user_id):
    url = f"{base_url}/v1/admin/user-health?app_id={APP_ID}&user_id={user_id}"
    rc, out, err = run_cmd(
        ["curl", "-fsS", "--max-time", "15", "-H", f"X-ZT-Admin-Token: {ADMIN_TOKEN}", url],
        timeout=18,
    )
    if rc != 0:
        return None, err
    try:
        return json.loads(out), ""
    except Exception as e:
        return None, str(e)


def reconcile_cluster(user_id):
    sql_exact = (
        f"SELECT count() FROM zerotrack.zt_events FINAL "
        f"WHERE app_id='{APP_ID}' AND user_id='{user_id}'"
    )
    sql_raw = (
        f"SELECT count() FROM zerotrack.zt_events "
        f"WHERE app_id='{APP_ID}' AND user_id='{user_id}'"
    )
    _, jp_exact, _ = ch_query(JP_HOST, sql_exact)
    _, us2_exact, _ = ch_query(US2_HOST, sql_exact)
    _, jp_raw, _ = ch_query(JP_HOST, sql_raw)
    _, us2_raw, _ = ch_query(US2_HOST, sql_raw)

    jp_health, _ = query_user_health(JP_BASE, user_id)
    us2_health, _ = query_user_health(US2_BASE, user_id)

    def summarize_health(rows):
        if not rows:
            return {"boots": 0, "sum_client_max": 0, "sum_server_recv": 0, "sum_pending": 0, "sum_delta": 0, "unhealthy": 0}
        return {
            "boots": len(rows),
            "sum_client_max": sum(int(r.get("client_max_seq", 0)) for r in rows),
            "sum_server_recv": sum(int(r.get("server_received_events", 0)) for r in rows),
            "sum_pending": sum(int(r.get("client_pending_total", 0)) for r in rows),
            "sum_delta": sum(int(r.get("unexplained_delta", 0)) for r in rows),
            "unhealthy": sum(1 for r in rows if r.get("health_status") != "HEALTHY"),
        }

    return {
        "jp_events_final": int(jp_exact) if jp_exact.isdigit() else -1,
        "us2_events_final": int(us2_exact) if us2_exact.isdigit() else -1,
        "jp_events_raw": int(jp_raw) if jp_raw.isdigit() else -1,
        "us2_events_raw": int(us2_raw) if us2_raw.isdigit() else -1,
        "jp_health": summarize_health(jp_health),
        "us2_health": summarize_health(us2_health),
    }


def pull_phone_metrics(remote_metrics_path, local_metrics_path):
    run_cmd(["adb", "pull", remote_metrics_path, str(local_metrics_path)], timeout=20)
    rows = []
    if local_metrics_path.exists():
        for line in local_metrics_path.read_text(errors="ignore").splitlines():
            line = line.strip()
            if not line:
                continue
            try:
                rows.append(json.loads(line))
            except Exception:
                pass
    return rows


def ensure_all_server_services_up():
    ssh_jp("systemctl start zerotrack-ch-keeper.service zerotrack-clickhouse.service zerotrack-ingest.service")
    ssh_us2("sudo systemctl start zerotrack-clickhouse.service zerotrack-ingest.service")


def run_spof_chaos(chaos_idx, log_fn):
    kind = chaos_idx % 3
    if kind == 0:
        log_fn("[CHAOS] Stopping JP zt-ingest gateway for 20s (testing client auto-failover JP -> US2)...")
        ssh_jp("systemctl stop zerotrack-ingest.service")
        time.sleep(20)
        ssh_jp("systemctl start zerotrack-ingest.service")
        log_fn("[CHAOS] Restored JP zt-ingest gateway.")
        return "jp_gateway_kill"
    elif kind == 1:
        log_fn("[CHAOS] Stopping JP clickhouse-server for 20s (Keeper stays up; JP zt-ingest fails over DB -> US2)...")
        ssh_jp("systemctl stop zerotrack-clickhouse.service")
        time.sleep(20)
        ssh_jp("systemctl start zerotrack-clickhouse.service")
        log_fn("[CHAOS] Restored JP clickhouse-server (auto catch-up from US2).")
        return "jp_clickhouse_kill"
    else:
        log_fn("[CHAOS] Stopping ENTIRE US2 stack (zt-ingest + clickhouse-server) for 20s...")
        ssh_us2("sudo systemctl stop zerotrack-ingest.service zerotrack-clickhouse.service")
        time.sleep(20)
        ssh_us2("sudo systemctl start zerotrack-clickhouse.service zerotrack-ingest.service")
        log_fn("[CHAOS] Restored ENTIRE US2 stack (auto catch-up from JP).")
        return "us2_full_node_kill"


def write_markdown_report(
    report_path,
    run_id,
    user_id,
    start_ts,
    target_duration,
    cycles_done,
    sigkills_done,
    chaos_events,
    bat_start,
    bat_now,
    phone_rows,
    reconcile,
    server_stats,
    is_final=False,
):
    elapsed_h = (time.time() - start_ts) / 3600.0
    heartbeats = [r for r in phone_rows if r.get("event") == "heartbeat"]
    boots_started = len([r for r in phone_rows if r.get("event") == "boot_start"])

    max_pss_mb = max((r.get("pss_kb", 0) for r in heartbeats), default=0) / 1024.0
    avg_pss_mb = (
        sum(r.get("pss_kb", 0) for r in heartbeats) / max(len(heartbeats), 1) / 1024.0
    )
    max_rss_mb = max((r.get("rss_kb", 0) for r in heartbeats), default=0) / 1024.0
    avg_cpu_1core = sum(r.get("cpu_1core_pct", 0.0) for r in heartbeats) / max(len(heartbeats), 1)
    max_p99_us = max((r.get("p99_us", 0.0) for r in heartbeats), default=0.0)
    avg_p50_us = sum(r.get("p50_us", 0.0) for r in heartbeats) / max(len(heartbeats), 1)
    total_over_16ms = sum(r.get("over_16ms", 0) for r in phone_rows if r.get("event") == "boot_clean_exit")

    # Aggregate raw/wire/failover across latest snapshot per boot_id
    per_boot = {}
    for r in phone_rows:
        bid = r.get("boot_id")
        if bid and r.get("event") in ("heartbeat", "boot_clean_exit", "drain_done"):
            prev = per_boot.get(bid, {})
            for k in ("tracked_ok", "raw_bytes", "wire_bytes", "batches_ok", "dup_replays", "failovers"):
                prev[k] = max(prev.get(k, 0), r.get(k, 0))
            per_boot[bid] = prev

    tot_tracked_client = sum(v.get("tracked_ok", 0) for v in per_boot.values())
    tot_raw_mb = sum(v.get("raw_bytes", 0) for v in per_boot.values()) / (1024.0 * 1024.0)
    tot_wire_mb = sum(v.get("wire_bytes", 0) for v in per_boot.values()) / (1024.0 * 1024.0)
    tot_batches = sum(v.get("batches_ok", 0) for v in per_boot.values())
    tot_dup_replays = sum(v.get("dup_replays", 0) for v in per_boot.values())
    tot_failovers = sum(v.get("failovers", 0) for v in per_boot.values())
    comp_ratio = (tot_raw_mb / tot_wire_mb) if tot_wire_mb > 0 else 0.0

    title = "FINAL 24H SOAK REPORT" if is_final else "LIVE SOAK DASHBOARD"
    t_start_c = int(bat_start.get("temperature", "0")) / 10.0 if bat_start.get("temperature", "").isdigit() else 0.0
    t_now_c = int(bat_now.get("temperature", "0")) / 10.0 if bat_now.get("temperature", "").isdigit() else 0.0

    md = f"""# ZeroTrack Android + HA ClickHouse {title}

- **Run ID**: `{run_id}` (User: `{user_id}`)
- **Updated**: `{datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")}`
- **Elapsed**: `{elapsed_h:.2f} h` / Target `{target_duration / 3600.0:.2f} h`
- **Status**: `{"COMPLETED" if is_final else "RUNNING"}`

## 1. Chaos & Workload Summary
| Metric | Value |
| :--- | :--- |
| Completed Cycles | `{cycles_done}` (Total Boots: `{boots_started}`) |
| Real `SIGKILL (-9)` Mid-Write Crashes | `{sigkills_done}` |
| Real Server SPOF Chaos Injections | `{len(chaos_events)}` (`{", ".join(chaos_events[-6:]) if chaos_events else "none yet"}`) |
| Client Multi-Endpoint Failovers | `{tot_failovers}` |
| Intentional Duplicate Batch Replays | `{tot_dup_replays}` |
| Total Batches Committed | `{tot_batches}` |
| Raw Logged Volume / Wire Volume | `{tot_raw_mb:.2f} MiB` → `{tot_wire_mb:.2f} MiB` (Compression **`{comp_ratio:.2f}x`**) |

## 2. Android Device Resource Consumption (Huawei Mate 20, Kirin 980)
| Resource | Measured Value |
| :--- | :--- |
| Battery Level / Temp | Start `{bat_start.get("level", "?")}%` / `{t_start_c:.1f}°C` → Now `{bat_now.get("level", "?")}%` / `{t_now_c:.1f}°C` |
| CPU (Avg % of 1 core / 8-core device) | `{avg_cpu_1core:.1f}%` of 1 core (`{avg_cpu_1core / 8.0:.2f}%` of device) |
| Memory PSS (Avg / Peak) | `{avg_pss_mb:.2f} MiB` / **`{max_pss_mb:.2f} MiB`** (Peak RSS `{max_rss_mb:.2f} MiB`) |
| `track()` Latency (`avg p50` / `max p99`) | `{avg_p50_us:.1f} µs` / `{max_p99_us:.1f} µs` (`>16.6ms` clean-cycle calls: `{total_over_16ms}`) |

## 3. Data Integrity & ClickHouse Cross-Continent Reconciliation
| Check | Primary ClickHouse (`{JP_HOST}`) | Secondary ClickHouse (`{US2_HOST}`) |
| :--- | :---: | :---: |
| `zt_events FINAL` Deduplicated Count | **`{reconcile["jp_events_final"]}`** | **`{reconcile["us2_events_final"]}`** |
| `v_user_upload_health` Boots Tracked | `{reconcile["jp_health"]["boots"]}` | `{reconcile["us2_health"]["boots"]}` |
| `sum(client_max_seq)` | `{reconcile["jp_health"]["sum_client_max"]}` | `{reconcile["us2_health"]["sum_client_max"]}` |
| `sum(server_received_events)` | `{reconcile["jp_health"]["sum_server_recv"]}` | `{reconcile["us2_health"]["sum_server_recv"]}` |
| `sum(client_pending_total)` | `{reconcile["jp_health"]["sum_pending"]}` | `{reconcile["us2_health"]["sum_pending"]}` |
| `sum(unexplained_delta)` | **`{reconcile["jp_health"]["sum_delta"]}`** | **`{reconcile["us2_health"]["sum_delta"]}`** |
| Unhealthy Boots | **`{reconcile["jp_health"]["unhealthy"]}`** | **`{reconcile["us2_health"]["unhealthy"]}`** |

- Client reported `tracked_ok` (lower bound, excludes in-flight `kill -9` tail): `{tot_tracked_client}`
- Exact zero-loss check (`JP == US2 == sum(client_max_seq)` and `sum_delta == 0`): **`{"PASS" if (reconcile["jp_events_final"] == reconcile["us2_events_final"] and reconcile["jp_health"]["sum_delta"] == 0 and reconcile["us2_health"]["sum_delta"] == 0 and reconcile["jp_events_final"] > 0) else "CHECK_PENDING_OR_DRIFT"}`**

## 4. Server Resource Snapshots (Primary & Secondary)
### Primary (`{JP_HOST}`)
```
{server_stats.get("jp", "")}
```
### Secondary (`{US2_HOST}`)
```
{server_stats.get("us2", "")}
```
"""
    report_path.write_text(md)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--duration-secs", type=int, default=86400)
    ap.add_argument("--cycle-secs", type=int, default=180)
    ap.add_argument("--chaos-interval-secs", type=int, default=1800)
    ap.add_argument("--base-rate", type=int, default=500)
    ap.add_argument("--run-id", type=str, default="")
    args = ap.parse_args()

    run_id = args.run_id or datetime.datetime.now().strftime("soak_%Y%m%d_%H%M%S")
    user_id = f"mate20_{run_id}"
    out_dir = Path("/Volumes/data/work/ZeroTrack/soak_reports") / run_id
    out_dir.mkdir(parents=True, exist_ok=True)
    log_file = out_dir / "orchestrator.log"

    def log(msg):
        line = f"[{datetime.datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] {msg}"
        print(line, flush=True)
        with open(log_file, "a") as f:
            f.write(line + "\n")

    remote_data_dir = f"/data/local/tmp/zt_soak_data_{run_id}"
    remote_metrics = f"/data/local/tmp/zt_soak_metrics_{run_id}.jsonl"
    local_metrics = out_dir / "phone_metrics.jsonl"
    audit_jsonl = out_dir / "audit_snapshots.jsonl"

    adb_shell(f"rm -rf {remote_data_dir} {remote_metrics} && mkdir -p {remote_data_dir}")
    ensure_all_server_services_up()

    start_ts = time.time()
    bat_start = sample_android_battery()
    log(f"Starting ZeroTrack Soak Run `{run_id}` (target={args.duration_secs}s, base_rate={args.base_rate} eps, user={user_id})")
    log(f"Initial Phone Battery: {bat_start}")

    scenarios = [
        ("normal", False, JP_INGEST, US2_INGEST),
        ("burst", True, JP_INGEST, US2_INGEST),          # Killed with SIGKILL -9 mid-burst!
        ("offline_cycle", False, JP_INGEST, US2_INGEST),
        ("bg_cycle", False, US2_INGEST, JP_INGEST),
        ("normal", True, US2_INGEST, JP_INGEST),         # Killed with SIGKILL -9 mid-write!
    ]

    cycles_done = 0
    sigkills_done = 0
    chaos_events = []
    last_chaos_ts = start_ts
    chaos_idx = 0

    while not STOP_REQUESTED and (time.time() - start_ts) < args.duration_secs:
        remaining = int(args.duration_secs - (time.time() - start_ts))
        if remaining < 10:
            break

        mode, do_sigkill, pri, fb = scenarios[cycles_done % len(scenarios)]
        dur = min(args.cycle_secs, remaining)

        # Disk safety guard on US2 (keep >= 20 GiB free at all times)
        us2_free_gb = check_us2_disk_free_gb()
        eff_rate = args.base_rate if us2_free_gb >= 20 else min(args.base_rate, 100)

        log(
            f"--- Cycle #{cycles_done + 1}: mode={mode}, sigkill={do_sigkill}, dur={dur}s, rate={eff_rate} eps, primary={pri}, US2_free={us2_free_gb}GB ---"
        )

        # Launch worker on Android phone via adb
        worker_cmd = (
            f"/data/local/tmp/zt_soak_worker "
            f"--data-dir {remote_data_dir} "
            f"--metrics-log {remote_metrics} "
            f"--app-id {APP_ID} "
            f"--user-id {user_id} "
            f"--primary {pri} "
            f"--fallback {fb} "
            f"--duration-secs {dur if not do_sigkill else 0} "
            f"--mode {mode} "
            f"--threads 4 "
            f"--base-rate {eff_rate}"
        )

        proc = subprocess.Popen(["adb", "shell", worker_cmd], stdout=subprocess.PIPE, stderr=subprocess.PIPE)

        # Optionally inject server SPOF chaos concurrently while phone is writing!
        did_chaos_this_cycle = False
        if (time.time() - last_chaos_ts) >= args.chaos_interval_secs and dur >= 25:
            time.sleep(5)
            chaos_name = run_spof_chaos(chaos_idx, log)
            chaos_events.append(chaos_name)
            chaos_idx += 1
            last_chaos_ts = time.time()
            did_chaos_this_cycle = True

        if do_sigkill:
            kill_after = max(5, dur - (25 if did_chaos_this_cycle else 0))
            time.sleep(kill_after)
            log("[KILL -9] Sending real SIGKILL to zt_soak_worker on Android phone mid-write (NO flush!)...")
            adb_shell("pkill -9 -f zt_soak_worker || killall -9 zt_soak_worker || true")
            try:
                proc.wait(timeout=10)
            except Exception:
                proc.kill()
            sigkills_done += 1
            # Immediately restart worker in drain_only mode to salvage mmap & verify crash recovery!
            log("[RECOVER] Reopening store on phone to salvage unflushed mmap frames and upload...")
            adb_shell(
                f"/data/local/tmp/zt_soak_worker "
                f"--data-dir {remote_data_dir} "
                f"--metrics-log {remote_metrics} "
                f"--app-id {APP_ID} "
                f"--user-id {user_id} "
                f"--primary {pri} "
                f"--fallback {fb} "
                f"--mode drain_only",
                timeout=90,
            )
        else:
            try:
                proc.wait(timeout=dur + 90)
            except subprocess.TimeoutExpired:
                log("[WARN] Worker cycle timed out, terminating gracefully...")
                adb_shell("pkill -TERM -f zt_soak_worker || true")
                proc.kill()

        cycles_done += 1

        # Wait briefly for trans-Pacific CH replication, then audit & update live dashboard
        time.sleep(3)
        phone_rows = pull_phone_metrics(remote_metrics, local_metrics)
        reconcile = reconcile_cluster(user_id)
        bat_now = sample_android_battery()
        srv_stats = sample_server_stats()

        snap = {
            "ts": datetime.datetime.now().isoformat(),
            "cycle": cycles_done,
            "sigkills": sigkills_done,
            "chaos_count": len(chaos_events),
            "battery": bat_now,
            "reconcile": reconcile,
        }
        with open(audit_jsonl, "a") as f:
            f.write(json.dumps(snap) + "\n")

        write_markdown_report(
            out_dir / "live_status.md",
            run_id,
            user_id,
            start_ts,
            args.duration_secs,
            cycles_done,
            sigkills_done,
            chaos_events,
            bat_start,
            bat_now,
            phone_rows,
            reconcile,
            srv_stats,
            is_final=False,
        )
        log(
            f"[AUDIT #{cycles_done}] JP_CH={reconcile['jp_events_final']} US2_CH={reconcile['us2_events_final']} "
            f"delta(JP/US2)={reconcile['jp_health']['sum_delta']}/{reconcile['us2_health']['sum_delta']} "
            f"unhealthy={reconcile['jp_health']['unhealthy']}/{reconcile['us2_health']['unhealthy']} "
            f"bat={bat_now.get('level')}%/{bat_now.get('temperature')}"
        )

    # Final recovery + drain + convergence wait + final report
    log("Soak loop ended. Ensuring all servers UP and executing final phone drain...")
    ensure_all_server_services_up()
    time.sleep(5)
    adb_shell(
        f"/data/local/tmp/zt_soak_worker "
        f"--data-dir {remote_data_dir} "
        f"--metrics-log {remote_metrics} "
        f"--app-id {APP_ID} "
        f"--user-id {user_id} "
        f"--primary {JP_INGEST} "
        f"--fallback {US2_INGEST} "
        f"--mode drain_only",
        timeout=120,
    )

    # Wait up to 30s for final ClickHouse replication convergence
    reconcile = {}
    for _ in range(15):
        reconcile = reconcile_cluster(user_id)
        if (
            reconcile["jp_events_final"] > 0
            and reconcile["jp_events_final"] == reconcile["us2_events_final"]
            and reconcile["jp_health"]["sum_delta"] == 0
            and reconcile["us2_health"]["sum_delta"] == 0
            and reconcile["jp_health"]["unhealthy"] == 0
            and reconcile["us2_health"]["unhealthy"] == 0
        ):
            break
        time.sleep(2)

    phone_rows = pull_phone_metrics(remote_metrics, local_metrics)
    bat_end = sample_android_battery()
    srv_end = sample_server_stats()
    final_md = out_dir / "FINAL_REPORT.md"
    write_markdown_report(
        final_md,
        run_id,
        user_id,
        start_ts,
        args.duration_secs,
        cycles_done,
        sigkills_done,
        chaos_events,
        bat_start,
        bat_end,
        phone_rows,
        reconcile,
        srv_end,
        is_final=True,
    )
    # Clean temporary phone data dir for this run
    adb_shell(f"rm -rf {remote_data_dir} {remote_metrics}")
    log(f"DONE! Final report saved to {final_md}")
    log(
        f"FINAL RECONCILE: JP={reconcile['jp_events_final']}, US2={reconcile['us2_events_final']}, "
        f"delta={reconcile['jp_health']['sum_delta']}/{reconcile['us2_health']['sum_delta']}, "
        f"unhealthy={reconcile['jp_health']['unhealthy']}/{reconcile['us2_health']['unhealthy']}"
    )


if __name__ == "__main__":
    main()
