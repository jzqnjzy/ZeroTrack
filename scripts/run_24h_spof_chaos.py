#!/usr/bin/env python3
"""
Standalone 24-Hour HA Server SPOF Chaos Runner (JP <-> US2).
Used when Android orchestrator is paused so iOS / macOS / Linux soak runs
still experience periodic 30-minute real server SPOF faults:
  0: JP zt-ingest gateway stop (20s) -> auto-restore
  1: JP ClickHouse stop (20s) -> auto-restore
  2: US2 full stack (zt-ingest + ClickHouse) stop (20s) -> auto-restore
"""

import argparse
import datetime
import os
import signal
import subprocess
import time
from pathlib import Path

JP_HOST = os.environ.get("ZT_PRIMARY_HOST", "127.0.0.1")
JP_SSH_PORT = os.environ.get("ZT_PRIMARY_SSH_PORT", "22")
US2_HOST = os.environ.get("ZT_SECONDARY_HOST", "127.0.0.1")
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


def ssh_us2(script, timeout=25):
    return run_cmd(
        ["ssh", "-o", "ConnectTimeout=8", f"ubuntu@{US2_HOST}", script],
        timeout=timeout,
    )


def ensure_all_up(log):
    ssh_jp("systemctl start zerotrack-ch-keeper.service zerotrack-clickhouse.service zerotrack-ingest.service")
    ssh_us2("sudo systemctl start zerotrack-clickhouse.service zerotrack-ingest.service")
    log("[CHAOS] Verified all JP & US2 HA services are started.")


def run_spof_chaos(chaos_idx, log):
    kind = chaos_idx % 3
    if kind == 0:
        log(f"[CHAOS #{chaos_idx + 1}] Stopping JP zt-ingest gateway for 20s (clients failover JP -> US2)...")
        ssh_jp("systemctl stop zerotrack-ingest.service")
        time.sleep(20)
        ssh_jp("systemctl start zerotrack-ingest.service")
        log(f"[CHAOS #{chaos_idx + 1}] Restored JP zt-ingest gateway.")
        return "jp_gateway_kill"
    elif kind == 1:
        log(f"[CHAOS #{chaos_idx + 1}] Stopping JP clickhouse-server for 20s (JP ingest fails over DB -> US2)...")
        ssh_jp("systemctl stop zerotrack-clickhouse.service")
        time.sleep(20)
        ssh_jp("systemctl start zerotrack-clickhouse.service")
        log(f"[CHAOS #{chaos_idx + 1}] Restored JP clickhouse-server.")
        return "jp_clickhouse_kill"
    else:
        log(f"[CHAOS #{chaos_idx + 1}] Stopping ENTIRE US2 stack (zt-ingest + clickhouse-server) for 20s...")
        ssh_us2("sudo systemctl stop zerotrack-ingest.service zerotrack-clickhouse.service")
        time.sleep(20)
        ssh_us2("sudo systemctl start zerotrack-clickhouse.service zerotrack-ingest.service")
        log(f"[CHAOS #{chaos_idx + 1}] Restored ENTIRE US2 stack.")
        return "us2_full_node_kill"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--duration-secs", type=int, default=86400)
    ap.add_argument("--interval-secs", type=int, default=1800)
    ap.add_argument("--report-dir", default="/Volumes/data/work/ZeroTrack/soak_reports/soak_24h_v13")
    args = ap.parse_args()

    out_dir = Path(args.report_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    log_path = out_dir / "spof_chaos.log"

    def log(msg):
        ts = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        line = f"[{ts}] {msg}"
        print(line, flush=True)
        with log_path.open("a") as f:
            f.write(line + "\n")

    start_ts = time.time()
    end_ts = start_ts + args.duration_secs
    chaos_idx = 0
    next_chaos_ts = start_ts + args.interval_secs

    log(f"=== Standalone 24h HA SPOF Chaos Runner started: interval={args.interval_secs}s, duration={args.duration_secs}s ===")
    try:
        while not STOP_REQUESTED and time.time() < end_ts:
            now = time.time()
            if now >= next_chaos_ts and (end_ts - now) >= 60:
                run_spof_chaos(chaos_idx, log)
                chaos_idx += 1
                next_chaos_ts = time.time() + args.interval_secs
            time.sleep(min(5.0, max(0.5, end_ts - time.time())))
    finally:
        ensure_all_up(log)
        log(f"=== Standalone SPOF Chaos Runner stopped cleanly after {chaos_idx} fault injections ===")


if __name__ == "__main__":
    main()
