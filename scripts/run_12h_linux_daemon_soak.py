#!/usr/bin/env python3
"""
ZeroTrack 12-Hour Multi-Thread, Multi-Scenario Linux Server Soak & Chaos Orchestrator.
Runs directly on the Linux server against the live HA ingest + ClickHouse Replicated cluster,
analyzing every 15-minute cycle for bugs, memory/FD leaks, latency drift, and exact
cross-replica JP <-> US2 data integrity.
"""
import argparse
import datetime
import json
import os
import re
import signal
import socket
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

STOP_REQUESTED = False


def handle_sig(signum, frame):
    global STOP_REQUESTED
    STOP_REQUESTED = True


signal.signal(signal.SIGTERM, handle_sig)
signal.signal(signal.SIGINT, handle_sig)


def load_ch_password(systemd_unit: str) -> str:
    env_pass = os.environ.get("ZT_CH_PASS")
    if env_pass:
        return env_pass
    unit_path = Path(f"/etc/systemd/system/{systemd_unit}")
    if unit_path.exists():
        for line in unit_path.read_text(errors="ignore").splitlines():
            m = re.search(r"ZT_DB_PASSWORD=(.+)", line)
            if m:
                return m.group(1).strip()
    return ""


def ch_query(host: str, ch_user: str, ch_pass: str, sql: str) -> str:
    req = urllib.request.Request(
        f"http://{host}:18123/",
        data=sql.encode("utf-8"),
        method="POST",
        headers={"X-ClickHouse-User": ch_user, "X-ClickHouse-Key": ch_pass},
    )
    with urllib.request.urlopen(req, timeout=25) as resp:
        return resp.read().decode("utf-8").strip()


def run_cmd(cmd, timeout=30):
    try:
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
        return r.returncode, r.stdout.strip(), r.stderr.strip()
    except Exception as e:
        return -1, "", str(e)


def parse_kv_line(text: str, prefix: str) -> dict:
    for line in text.splitlines():
        if line.startswith(prefix):
            out = {}
            for tok in line[len(prefix):].split():
                if "=" in tok:
                    k, v = tok.split("=", 1)
                    out[k] = v.strip('"')
            return out
    return {}


def find_daemon_pid(daemon_bin: str) -> int:
    rc, out, _ = run_cmd(["pgrep", "-f", daemon_bin], timeout=5)
    if rc == 0 and out:
        for line in out.splitlines():
            if line.strip().isdigit():
                return int(line.strip())
    return 0


def inspect_daemon_os(pid: int, metrics_port: int, root_dir: Path) -> dict:
    info = {
        "pid": pid,
        "ppid": 0,
        "ni": 0,
        "rss_mb": 0.0,
        "cpu_pct": 0.0,
        "fds": 0,
        "metrics": {},
        "quarantine_files": 0,
        "remaining_boot_dirs": 0,
        "spool_bytes": 0,
    }
    if pid > 0:
        rc, out, _ = run_cmd(["ps", "-o", "ppid=,ni=,rss=,pcpu=", "-p", str(pid)], timeout=5)
        if rc == 0 and out:
            parts = out.split()
            if len(parts) >= 4:
                info["ppid"] = int(parts[0])
                info["ni"] = int(parts[1])
                info["rss_mb"] = round(int(parts[2]) / 1024.0, 2)
                info["cpu_pct"] = float(parts[3])
        fd_dir = Path(f"/proc/{pid}/fd")
        if fd_dir.exists():
            try:
                info["fds"] = len(list(fd_dir.iterdir()))
            except Exception:
                pass
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{metrics_port}/metrics", timeout=5) as r:
            for line in r.read().decode().splitlines():
                if not line.startswith("#") and " " in line:
                    k, v = line.split(" ", 1)
                    try:
                        info["metrics"][k] = float(v)
                    except ValueError:
                        pass
    except Exception:
        pass

    q_dir = root_dir / "control" / "quarantine"
    if q_dir.exists():
        info["quarantine_files"] = len([p for p in q_dir.iterdir() if p.is_file()])

    spool_base = root_dir / "spool"
    remain = 0
    total_sz = 0
    if spool_base.exists():
        for svc in spool_base.iterdir():
            if not svc.is_dir():
                continue
            for entry in svc.iterdir():
                if entry.is_dir() and not entry.name.startswith("."):
                    remain += 1
        for p in root_dir.rglob("*"):
            if p.is_file():
                try:
                    total_sz += p.stat().st_size
                except OSError:
                    pass
    info["remaining_boot_dirs"] = remain
    info["spool_bytes"] = total_sz
    return info


def reconcile_cycle(
    ch_hosts: list, ch_user: str, ch_pass: str, app_id: str, cycle_uid: str, panic_window_secs: int
) -> dict:
    res = {}
    sql_health = f"""
    SELECT
      count() AS boots,
      sum(client_max_seq) AS sum_client_max,
      sum(server_received_events) AS sum_server_recv,
      sum(client_pending_total) AS sum_pending,
      sum(client_explicit_dropped) AS sum_dropped,
      sum(unexplained_delta) AS sum_delta,
      countIf(health_status != 'HEALTHY') AS unhealthy
    FROM zerotrack.v_user_upload_health
    WHERE app_id = '{app_id}' AND user_id = '{cycle_uid}'
    FORMAT JSONEachRow
    """
    sql_final = f"""
    SELECT count() FROM zerotrack.zt_events FINAL
    WHERE app_id = '{app_id}' AND received_date >= today() - 1 AND user_id = '{cycle_uid}'
    """
    sql_panic = f"""
    SELECT count() FROM zerotrack.zt_events FINAL
    WHERE app_id = '{app_id}' AND received_date >= today() - 1
      AND table_name = '_zt_panic_emergency'
      AND server_recv_ts >= now() - INTERVAL {max(60, panic_window_secs)} SECOND
    """
    for name, host in ch_hosts:
        entry = {"health": {}, "events_final": -1, "panic_recent": -1, "error": ""}
        try:
            h_raw = ch_query(host, ch_user, ch_pass, sql_health)
            entry["health"] = json.loads(h_raw) if h_raw else {}
            entry["events_final"] = int(ch_query(host, ch_user, ch_pass, sql_final) or "0")
            entry["panic_recent"] = int(ch_query(host, ch_user, ch_pass, sql_panic) or "0")
        except Exception as e:
            entry["error"] = str(e)
        res[name] = entry
    return res


def shutdown_daemon_authenticated(ctrl_sock: Path):
    if not ctrl_sock.exists():
        return
    try:
        s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        s.settimeout(3.0)
        s.connect(str(ctrl_sock))
        s.sendall(b"SHUTDOWN_UPGRADE 9.9.9\n")
        _ = s.recv(128)
        s.close()
    except Exception:
        pass


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--duration-secs", type=int, default=43200)  # 12 hours
    ap.add_argument("--cycle-secs", type=int, default=900)       # 15 minutes
    ap.add_argument("--root", type=str, default="/tmp/zt_soak_12h/spool")
    ap.add_argument("--bin-dir", type=str, default="/tmp/zt_soak_12h/bin")
    ap.add_argument("--out-dir", type=str, default="/tmp/zt_soak_12h")
    ap.add_argument("--app-id", type=str, default="zerotrack-ha")
    ap.add_argument("--primary", type=str, default=os.environ.get("ZT_PRIMARY_INGEST", "http://127.0.0.1:18900/v1/ingest"))
    ap.add_argument("--fallback", type=str, default=os.environ.get("ZT_FALLBACK_INGEST", ""))
    ap.add_argument("--jp-ch-host", type=str, default=os.environ.get("ZT_PRIMARY_CH_HOST", "127.0.0.1"))
    ap.add_argument("--us2-ch-host", type=str, default=os.environ.get("ZT_SECONDARY_CH_HOST", ""))
    ap.add_argument("--ch-user", type=str, default=os.environ.get("ZT_CH_USER", "zerotrack"))
    ap.add_argument("--ch-pass-unit", type=str, default="zerotrack-ingest.service")
    ap.add_argument("--metrics-port", type=int, default=19599)
    ap.add_argument("--enable-spof", action="store_true")
    args = ap.parse_args()

    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    root_dir = Path(args.root)
    bin_dir = Path(args.bin_dir)
    launcher_bin = str(bin_dir / "zerotrack-launcher")
    daemon_bin = str(bin_dir / "zerotrack-daemon")
    bench_bin = str(bin_dir / "zerotrack_spool_bench")

    ch_pass = load_ch_password(args.ch_pass_unit)
    ch_hosts = [("JP", args.jp_ch_host)]
    if args.us2_ch_host:
        ch_hosts.append(("US2", args.us2_ch_host))

    run_id = f"soak12h_{datetime.datetime.now(datetime.timezone.utc).strftime('%Y%m%d_%H%M%S')}"
    cycles_jsonl = out_dir / "cycles.jsonl"
    report_md = out_dir / "analysis_report.md"
    env = os.environ.copy()
    env["ZEROTRACK_METRICS_BIND"] = f"127.0.0.1:{args.metrics_port}"

    total_cycles = max(1, (args.duration_secs + args.cycle_secs - 1) // args.cycle_secs)
    start_ts = time.time()
    end_ts = start_ts + args.duration_secs

    report_md.write_text(
        f"# ZeroTrack 12-Hour Linux Server Multi-Scenario Soak & Analysis Report\n\n"
        f"- **Run ID**: `{run_id}`\n"
        f"- **Started (UTC)**: `{datetime.datetime.now(datetime.timezone.utc).isoformat()}`\n"
        f"- **Planned Duration**: `{args.duration_secs}s` ({total_cycles} cycles × `{args.cycle_secs}s`)\n"
        f"- **Scenarios per 15-min Cycle**: 3 Concurrent Services (RTC 4 Core+4 RT / Signaling 4 Core + 4KiB / Billing 2 Core Durable) + High-Rate Burst Benchmark + Real Business `SIGKILL` + Lock-Free Panic Hook + Periodic Daemon `kill -9` (30m) + Periodic JP Ingest SPOF Failover (45m)\n\n"
        f"| Cycle | Time (UTC) | Chaos | Burst EPS | Core P50/P99 (µs) | RT P50/P99 (ns) | Daemon RSS / FDs | Orphans Left | JP Events | US2 Events | Delta | Unhealthy | Verdict |\n"
        f"| :---: | :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |\n"
    )

    all_records = []
    cycle = 0
    try:
        while not STOP_REQUESTED and time.time() < end_ts:
            cycle += 1
            c_start = time.time()
            cycle_uid = f"{run_id}_c{cycle:02d}"
            chaos_tags = []

            # Leave ~90s at end of each cycle for chaos, drain, and reconciliation
            steady_secs = max(20, min(args.cycle_secs - 90, int(end_ts - time.time() - 60)))

            # --- Sub-phase A: 3 Concurrent Services Steady Multi-Thread Load ---
            common = [
                "--root", str(root_dir),
                "--app-id", args.app_id,
                "--user-id", cycle_uid,
                "--endpoint", args.primary,
                "--launcher-bin", launcher_bin,
                "--daemon-bin", daemon_bin,
                "--auto-spawn",
            ]
            if args.fallback:
                common += ["--fallback", args.fallback]

            p_rtc = subprocess.Popen(
                [bench_bin, *common, "--service", "zero-rtc-server", "--tag", f"rtc_c{cycle}",
                 "--core-threads", "4", "--rt-threads", "4", "--duration-secs", str(steady_secs),
                 "--target-eps", "200"],
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, env=env,
            )
            p_sig = subprocess.Popen(
                [bench_bin, *common, "--service", "signaling-svc", "--tag", f"sig_c{cycle}",
                 "--core-threads", "4", "--rt-threads", "0", "--duration-secs", str(steady_secs),
                 "--target-eps", "80", "--payload-bytes", "4096"],
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, env=env,
            )
            p_bill = subprocess.Popen(
                [bench_bin, *common, "--service", "billing-svc", "--tag", f"bill_c{cycle}",
                 "--core-threads", "2", "--rt-threads", "0", "--duration-secs", str(steady_secs),
                 "--target-eps", "20", "--durable"],
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, env=env,
            )

            # Mid-cycle Chaos Injection while all 3 services are actively writing!
            half_wait = max(5, steady_secs // 3)
            for _ in range(half_wait):
                if STOP_REQUESTED:
                    break
                time.sleep(1)

            # Every 2nd cycle (30 min): Real SIGKILL on zerotrack-daemon!
            if not STOP_REQUESTED and cycle % 2 == 0:
                dpid = find_daemon_pid(daemon_bin)
                if dpid > 0:
                    chaos_tags.append(f"daemon_kill9({dpid})")
                    try:
                        os.kill(dpid, signal.SIGKILL)
                    except OSError:
                        pass

            # Every 3rd cycle (45 min): Real JP zt-ingest 12s SPOF outage -> US2 failover!
            if not STOP_REQUESTED and args.enable_spof and args.fallback and cycle % 3 == 0:
                chaos_tags.append("jp_ingest_spof_12s")
                run_cmd(["systemctl", "stop", "zerotrack-ingest.service"], timeout=15)
                time.sleep(12)
                run_cmd(["systemctl", "start", "zerotrack-ingest.service"], timeout=15)

            steady_outputs = {}
            for name, p in (("rtc", p_rtc), ("sig_4k", p_sig), ("bill_durable", p_bill)):
                try:
                    out, _ = p.communicate(timeout=steady_secs + 60)
                    steady_outputs[name] = (p.returncode, out)
                except subprocess.TimeoutExpired:
                    p.kill()
                    out, _ = p.communicate()
                    steady_outputs[name] = (-9, out)

            steady_core_errs = 0
            steady_stats = {}
            for name, (rc, out) in steady_outputs.items():
                kv = parse_kv_line(out, "BENCH_DONE ")
                kv["rc"] = rc
                steady_stats[name] = kv
                steady_core_errs += int(kv.get("core_err", "0"))
                if rc != 0:
                    steady_core_errs += 1

            # --- Sub-phase B: Unthrottled Multi-Thread Burst Benchmark (4 Core x 10k + 4 RT x 10k) ---
            burst_r = subprocess.run(
                [bench_bin, *common, "--service", "zero-rtc-server", "--tag", f"burst_c{cycle}",
                 "--core-threads", "4", "--rt-threads", "4", "--events-per-thread", "10000"],
                capture_output=True, text=True, timeout=120, env=env,
            )
            burst_kv = parse_kv_line(burst_r.stdout, "BENCH_DONE ")

            # --- Sub-phase C: Real Business Producer SIGKILL Mid-Write (No Flush!) ---
            chaos_tags.append("biz_sigkill")
            p_kill = subprocess.Popen(
                [bench_bin, *common, "--service", "zero-rtc-server", "--tag", f"kill_c{cycle}",
                 "--mode", "sigkill_target"],
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, env=env,
            )
            time.sleep(0.8)
            try:
                p_kill.send_signal(signal.SIGKILL)
            except OSError:
                pass
            p_kill.wait(timeout=10)

            # --- Sub-phase D: Real Lock-Free Panic Hook Injection ---
            chaos_tags.append("panic_hook")
            subprocess.run(
                [bench_bin, *common, "--service", "zero-rtc-server", "--tag", f"panic_c{cycle}",
                 "--mode", "panic_and_exit"],
                capture_output=True, text=True, timeout=30, env=env,
            )

            # --- Drain Wait (up to 60s for daemon alive + all orphan boot dirs drained & reaped) ---
            drain_ms = 0
            for i in range(240):
                d_info = inspect_daemon_os(find_daemon_pid(daemon_bin), args.metrics_port, root_dir)
                backlog = d_info["metrics"].get("zerotrack_daemon_spool_backlog_bytes", -1)
                if d_info["pid"] > 0 and d_info["remaining_boot_dirs"] == 0 and backlog == 0:
                    drain_ms = i * 250
                    break
                time.sleep(0.25)
            else:
                drain_ms = 60000

            # Allow 3s for ClickHouse JP -> US2 async replication convergence
            time.sleep(3)
            os_info = inspect_daemon_os(find_daemon_pid(daemon_bin), args.metrics_port, root_dir)
            panic_win = max(60, min(args.cycle_secs - 30, 840))
            reconcile = reconcile_cycle(ch_hosts, args.ch_user, ch_pass, args.app_id, cycle_uid, panic_win)

            jp_rec = reconcile.get("JP", {})
            us2_rec = reconcile.get("US2", {})
            jp_h = jp_rec.get("health", {})
            us2_h = us2_rec.get("health", {})
            jp_boots = int(jp_h.get("boots", 0) or 0)
            jp_ev = jp_rec.get("events_final", -1)
            us2_ev = us2_rec.get("events_final", jp_ev) if args.us2_ch_host else jp_ev
            jp_delta = int(jp_h.get("sum_delta", -1) or 0)
            us2_delta = int(us2_h.get("sum_delta", 0) or 0) if args.us2_ch_host else 0
            unhealthy = int(jp_h.get("unhealthy", 0) or 0) + (int(us2_h.get("unhealthy", 0) or 0) if args.us2_ch_host else 0)
            panic_cnt = jp_rec.get("panic_recent", 0)

            # Automated Bug & Optimization Detection
            alerts = []
            if os_info["pid"] <= 0:
                alerts.append("BUG:daemon_dead")
            if steady_core_errs > 0:
                alerts.append(f"BUG:steady_core_errs={steady_core_errs}")
            if jp_boots < 6 or jp_ev <= 0:
                alerts.append(f"BUG:missing_boots(boots={jp_boots},ev={jp_ev})")
            if jp_delta != 0 or us2_delta != 0:
                alerts.append(f"BUG:delta(jp={jp_delta},us2={us2_delta})")
            if unhealthy > 0:
                alerts.append(f"BUG:unhealthy_boots={unhealthy}")
            if args.us2_ch_host and jp_ev != us2_ev:
                alerts.append(f"WARN:replica_lag(jp={jp_ev},us2={us2_ev})")
            if os_info["quarantine_files"] > 0:
                alerts.append(f"BUG:quarantined={os_info['quarantine_files']}")
            if os_info["remaining_boot_dirs"] > 0:
                alerts.append(f"WARN:orphans_left={os_info['remaining_boot_dirs']}")
            if panic_cnt < 1:
                alerts.append("BUG:panic_missing")
            if os_info["rss_mb"] > 64.0:
                alerts.append(f"OPT:high_rss={os_info['rss_mb']}MB")
            if os_info["fds"] > 64:
                alerts.append(f"BUG:fd_leak={os_info['fds']}")

            verdict = "PASS" if not alerts else ";".join(alerts)
            now_str = datetime.datetime.now(datetime.timezone.utc).strftime("%H:%M:%S")
            record = {
                "cycle": cycle,
                "ts_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
                "cycle_uid": cycle_uid,
                "elapsed_s": round(time.time() - c_start, 1),
                "drain_ms": drain_ms,
                "chaos": chaos_tags,
                "steady_core_errs": steady_core_errs,
                "steady": steady_stats,
                "burst": burst_kv,
                "daemon_os": os_info,
                "reconcile": reconcile,
                "verdict": verdict,
            }
            all_records.append(record)
            with cycles_jsonl.open("a") as f:
                f.write(json.dumps(record) + "\n")

            row_md = (
                f"| {cycle}/{total_cycles} | {now_str} | {','.join(chaos_tags)} | "
                f"{burst_kv.get('eps', '?')} | "
                f"{burst_kv.get('core_p50_us', '?')} / {burst_kv.get('core_p99_us', '?')} | "
                f"{burst_kv.get('rt_p50_ns', '?')} / {burst_kv.get('rt_p99_ns', '?')} | "
                f"{os_info['rss_mb']} MiB / {os_info['fds']} | "
                f"{os_info['remaining_boot_dirs']} | {jp_ev} | {us2_ev} | "
                f"{jp_delta + us2_delta} | {unhealthy} | **{verdict}** |\n"
            )
            with report_md.open("a") as f:
                f.write(row_md)

            print(f"[CYCLE {cycle}/{total_cycles}] {now_str} verdict={verdict} jp={jp_ev} us2={us2_ev} "
                  f"rss={os_info['rss_mb']}MiB fds={os_info['fds']} "
                  f"core_p50={burst_kv.get('core_p50_us')}us core_p99={burst_kv.get('core_p99_us')}us "
                  f"rt_p50={burst_kv.get('rt_p50_ns')}ns", flush=True)

            # Sleep remaining cycle budget if any
            rem = args.cycle_secs - (time.time() - c_start)
            while rem > 0 and not STOP_REQUESTED and time.time() < end_ts:
                time.sleep(min(2.0, rem))
                rem = args.cycle_secs - (time.time() - c_start)
    finally:
        # Guaranteed recovery of JP ingest + clean daemon shutdown
        run_cmd(["systemctl", "start", "zerotrack-ingest.service"], timeout=15)
        shutdown_daemon_authenticated(root_dir / "control" / ".daemon.sock")
        time.sleep(1)
        pass_cnt = sum(1 for r in all_records if r["verdict"] == "PASS")
        total_jp = sum(max(0, r["reconcile"].get("JP", {}).get("events_final", 0)) for r in all_records)
        summary = (
            f"\n## Final Summary ({datetime.datetime.now(datetime.timezone.utc).isoformat()})\n"
            f"- Completed Cycles: `{len(all_records)}` / `{total_cycles}` (PASS: `{pass_cnt}`)\n"
            f"- Total Verified Events (JP ClickHouse): `{total_jp}`\n"
            f"- Final Daemon Process Count: `{find_daemon_pid(daemon_bin)}`\n"
        )
        with report_md.open("a") as f:
            f.write(summary)
        print(summary, flush=True)


if __name__ == "__main__":
    main()
