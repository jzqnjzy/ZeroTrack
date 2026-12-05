#!/usr/bin/env python3
"""
ZeroTrack Multi-Round Linux/macOS Server Smoke & Chaos Orchestrator (v2.0).

Covers all core & hardened regression scenarios from the ZeroTrack audit (#1-#15):
  - Multi-service concurrent Core + Wait-Free Realtime + Durable load
  - Unthrottled multi-thread burst (EPS, Core P50/P99 us, RT P50/P99 ns)
  - Real business producer SIGKILL mid-write -> orphan .zsp tail recovery & reaping
  - Real zerotrack-daemon SIGKILL mid-load + auto-respawn + 34 KiB chunk-boundary nonce test (#8)
  - Enhanced Panic Hook: >2400B Chinese UTF-8 + >2200B ASCII JSON/UTF-8 & ts preservation (#2a/#2b/#9a/#9b)
  - Realtime DroppedInvalidArg drop summary (#3) & reserved `_zt_*` prefix rejection (#5)
  - Multi-segment HTTP 413 reverse-proxy cap -> envelope shrink without Critical quarantine (#10)
  - Transient Primary HTTP 503 outage -> Backup failover -> automatic Primary failback (#11b)
  - Strict explicit key fail-closed (#12), L1 dedup `server_ts` stability (#14d), `/healthz` & 401 admin auth
  - Daemon memory RSS, FD count, quarantine=0, manifest `processed_zsp` hygiene (#6/#7a), and exact event conservation.

Supports:
  1. Standalone Dual-Ingest HA + Fault-Proxy mode (default, zero impact on live production services)
  2. Live ClickHouse cluster mode (--live-primary URL --ch-host HOST)
"""
import argparse
import datetime
import http.server
import json
import os
import signal
import socket
import socketserver
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

STOP_REQUESTED = False


def handle_sig(signum, frame):
    global STOP_REQUESTED
    STOP_REQUESTED = True


signal.signal(signal.SIGTERM, handle_sig)
signal.signal(signal.SIGINT, handle_sig)


# ---------------------------------------------------------------------------
# Embedded Fault-Injecting Reverse Proxy (HTTP 413 cap, HTTP 503 failover,
# request telemetry & last-envelope capture for L1 idempotent replay test)
# ---------------------------------------------------------------------------
class ChaosProxyState:
    def __init__(self, primary_upstream: str, backup_upstream: str):
        self.lock = threading.Lock()
        self.primary_upstream = primary_upstream.rstrip("/")
        self.backup_upstream = backup_upstream.rstrip("/")
        self.force_503 = False
        self.max_body_bytes = 0  # 0 = unlimited
        self.primary_ok = 0
        self.primary_503 = 0
        self.primary_413 = 0
        self.primary_err = 0
        self.backup_ok = 0
        self.backup_err = 0
        self.last_ok_body = None
        self.last_ok_server_ts = None

    def snapshot(self) -> dict:
        with self.lock:
            return {
                "force_503": self.force_503,
                "max_body_bytes": self.max_body_bytes,
                "primary_ok": self.primary_ok,
                "primary_503": self.primary_503,
                "primary_413": self.primary_413,
                "primary_err": self.primary_err,
                "backup_ok": self.backup_ok,
                "backup_err": self.backup_err,
            }


class ThreadingHTTPServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True
    allow_reuse_address = True


def start_fault_proxy(listen_port: int, upstream_url: str, state: ChaosProxyState, is_primary: bool):
    class Handler(http.server.BaseHTTPRequestHandler):
        def log_message(self, fmt, *args):
            pass

        def do_GET(self):
            if self.path == "/healthz":
                self.send_response(200)
                self.end_headers()
                self.wfile.write(b"ok")
                return
            self.send_response(404)
            self.end_headers()

        def do_POST(self):
            length = int(self.headers.get("Content-Length", "0"))
            body = self.rfile.read(length) if length > 0 else b""
            if is_primary:
                with state.lock:
                    f503 = state.force_503
                    cap = state.max_body_bytes
                if f503:
                    with state.lock:
                        state.primary_503 += 1
                    self.send_response(503)
                    self.end_headers()
                    self.wfile.write(b'{"error":"injected_503"}')
                    return
                if cap > 0 and len(body) > cap:
                    with state.lock:
                        state.primary_413 += 1
                    self.send_response(413)
                    self.end_headers()
                    self.wfile.write(b'{"error":"injected_413_body_limit"}')
                    return

            req = urllib.request.Request(
                f"{upstream_url}{self.path}",
                data=body,
                method="POST",
                headers={"Content-Type": self.headers.get("Content-Type", "application/octet-stream")},
            )
            try:
                with urllib.request.urlopen(req, timeout=15) as resp:
                    status = resp.status
                    resp_body = resp.read()
            except urllib.error.HTTPError as e:
                status = e.code
                resp_body = e.read()
            except Exception as e:
                status = 502
                resp_body = str(e).encode("utf-8")

            with state.lock:
                if is_primary:
                    if status == 200:
                        state.primary_ok += 1
                        if len(body) > 0:
                            try:
                                j = json.loads(resp_body.decode("utf-8"))
                                if "server_ts" in j:
                                    state.last_ok_body = body
                                    state.last_ok_server_ts = j["server_ts"]
                            except Exception:
                                pass
                    else:
                        state.primary_err += 1
                else:
                    if status == 200:
                        state.backup_ok += 1
                    else:
                        state.backup_err += 1

            try:
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(resp_body)))
                self.end_headers()
                self.wfile.write(resp_body)
            except (BrokenPipeError, ConnectionResetError):
                pass

    srv = ThreadingHTTPServer(("127.0.0.1", listen_port), Handler)
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    return srv


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def run_cmd(cmd, timeout=30, env=None):
    try:
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout, env=env)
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


def find_daemon_pid(daemon_bin: str, root_dir: Path) -> int:
    # Match specifically our isolated `--root <root_dir>` daemon process!
    rc, out, _ = run_cmd(["pgrep", "-f", f"{daemon_bin}.*{root_dir}"], timeout=5)
    if rc == 0 and out:
        for line in out.splitlines():
            if line.strip().isdigit():
                return int(line.strip())
    return 0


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


def inspect_daemon_os(pid: int, metrics_port: int, root_dir: Path) -> dict:
    info = {
        "pid": pid,
        "rss_mb": 0.0,
        "cpu_pct": 0.0,
        "fds": 0,
        "metrics": {},
        "quarantine_files": 0,
        "remaining_boot_dirs": 0,
        "max_processed_zsp": 0,
        "spool_bytes": 0,
    }
    if pid > 0:
        rc, out, _ = run_cmd(["ps", "-o", "rss=,pcpu=", "-p", str(pid)], timeout=5)
        if rc == 0 and out:
            parts = out.split()
            if len(parts) >= 2:
                info["rss_mb"] = round(int(parts[0]) / 1024.0, 2)
                info["cpu_pct"] = float(parts[1])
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

    state_dir = root_dir / "control" / "state"
    if state_dir.exists():
        for mf in state_dir.glob("*.manifest.json"):
            try:
                d = json.loads(mf.read_text())
                info["max_processed_zsp"] = max(
                    info["max_processed_zsp"], len(d.get("processed_zsp", []))
                )
            except Exception:
                pass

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


def http_get_json(url: str, headers=None, timeout=10):
    req = urllib.request.Request(url, headers=headers or {})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.status, json.loads(resp.read().decode("utf-8"))


def query_user_health(base_url: str, admin_token: str, app_id: str, user_id: str) -> list:
    qs = urllib.parse.urlencode({"app_id": app_id, "user_id": user_id})
    url = f"{base_url.rstrip('/')}/v1/admin/user-health?{qs}"
    status, data = http_get_json(url, headers={"X-ZT-Admin-Token": admin_token})
    if status != 200 or not isinstance(data, list):
        raise RuntimeError(f"bad health response ({status}): {data}")
    return data


def wait_healthz(base_url: str, timeout_s=15.0):
    dl = time.time() + timeout_s
    while time.time() < dl:
        try:
            with urllib.request.urlopen(f"{base_url.rstrip('/')}/healthz", timeout=2) as r:
                if r.status == 200:
                    return True
        except Exception:
            time.sleep(0.2)
    return False


def verify_control_ping_burst(ctrl_sock: Path, count: int = 20) -> list:
    """Verify rapid sequential PINGs on `.daemon.sock` never suffer WouldBlock drops."""
    errs = []
    if not ctrl_sock.exists():
        return ["BUG:ctrl_sock_missing"]
    ok = 0
    for _ in range(count):
        try:
            s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            s.settimeout(1.0)
            s.connect(str(ctrl_sock))
            s.sendall(b"PING\n")
            resp = s.recv(128).decode("utf-8", errors="replace").strip()
            s.close()
            if resp.startswith("PONG "):
                ok += 1
        except Exception:
            pass
    if ok != count:
        errs.append(f"BUG:ctrl_ping_burst({ok}/{count})")
    return errs


def verify_daemon_cli_fail_closed(daemon_bin: str, work_dir: Path) -> list:
    """Verify `zerotrack-daemon` exits(2) immediately when launched without any key configuration."""
    clean_env = {
        k: v
        for k, v in os.environ.items()
        if k
        not in (
            "ZEROTRACK_APP_KEYS_FILE",
            "ZEROTRACK_APP_KEYS",
            "ZEROTRACK_DEVICE_KEY_FILE",
            "ZEROTRACK_DEVICE_KEY_HEX",
        )
    }
    probe_root = work_dir / "fail_closed_probe"
    probe_root.mkdir(parents=True, exist_ok=True)
    rc, _, err = run_cmd([daemon_bin, "--root", str(probe_root)], timeout=10, env=clean_env)
    import shutil
    shutil.rmtree(probe_root, ignore_errors=True)
    if rc != 2 or "no encryption key configured" not in err:
        return [f"BUG#12:cli_fail_closed(rc={rc},err={err[:80]})"]
    return []


def verify_ingest_contracts(primary_base: str, admin_token: str, app_id: str, proxy_state: ChaosProxyState) -> list:
    errs = []
    # 1. /healthz == 200
    try:
        with urllib.request.urlopen(f"{primary_base}/healthz", timeout=5) as r:
            if r.status != 200:
                errs.append(f"healthz_status={r.status}")
    except Exception as e:
        errs.append(f"healthz_err={e}")

    # 2. Unauthenticated /v1/admin/user-health MUST be 401
    try:
        urllib.request.urlopen(f"{primary_base}/v1/admin/user-health?app_id={app_id}", timeout=5)
        errs.append("admin_unauth_not_401")
    except urllib.error.HTTPError as e:
        if e.code != 401:
            errs.append(f"admin_unauth_code={e.code}")
    except Exception as e:
        errs.append(f"admin_unauth_err={e}")

    # 3. Issue #14d: L1 idempotent replay returns EXACT same committed `server_ts`!
    with proxy_state.lock:
        body = proxy_state.last_ok_body
        orig_ts = proxy_state.last_ok_server_ts
    if body and orig_ts is not None:
        time.sleep(0.03)
        req = urllib.request.Request(
            f"{primary_base}/v1/ingest",
            data=body,
            method="POST",
            headers={"Content-Type": "application/vnd.zerotrack.envelope+octet-stream"},
        )
        try:
            with urllib.request.urlopen(req, timeout=10) as r:
                j = json.loads(r.read().decode("utf-8"))
                if j.get("server_ts") != orig_ts:
                    errs.append(f"BUG#14d:l1_server_ts_drift({orig_ts}->{j.get('server_ts')})")
        except Exception as e:
            errs.append(f"l1_replay_err={e}")
    return errs


def main():
    ap = argparse.ArgumentParser(description="ZeroTrack Multi-Round Server Smoke & Chaos Suite")
    ap.add_argument("--rounds", type=int, default=10, help="Number of smoke rounds (default 10)")
    ap.add_argument("--round-secs", type=int, default=300, help="Duration of each round in seconds (default 300 = 5 min)")
    ap.add_argument("--bin-dir", type=str, required=True, help="Directory with zerotrack-launcher, zerotrack-daemon, zerotrack_spool_bench, zt-ingest")
    ap.add_argument("--work-dir", type=str, default="/tmp/zt_smoke_suite", help="Isolated working & report directory")
    ap.add_argument("--app-id", type=str, default="zerotrack-smoke")
    ap.add_argument("--admin-token", type=str, default="zt-smoke-admin-token")
    ap.add_argument("--key-hex", type=str, default="5a" * 32)
    ap.add_argument("--key2-hex", type=str, default="7c" * 32, help="Second rotated key_id=2 for multi-key test")
    ap.add_argument("--base-port", type=int, default=19890, help="Base loopback port (uses +0..+4)")
    args = ap.parse_args()

    work_dir = Path(args.work_dir)
    root_dir = work_dir / "spool"
    if root_dir.exists():
        import shutil
        shutil.rmtree(root_dir, ignore_errors=True)
    work_dir.mkdir(parents=True, exist_ok=True)
    root_dir.mkdir(parents=True, exist_ok=True)

    bin_dir = Path(args.bin_dir)
    launcher_bin = str(bin_dir / "zerotrack-launcher")
    daemon_bin = str(bin_dir / "zerotrack-daemon")
    bench_bin = str(bin_dir / "zerotrack_spool_bench")
    ingest_bin = str(bin_dir / "zt-ingest")

    for b in (launcher_bin, daemon_bin, bench_bin, ingest_bin):
        if not Path(b).exists():
            print(f"FATAL: missing binary {b}", file=sys.stderr)
            sys.exit(2)

    p_proxy_port = args.base_port
    p_ingest_port = args.base_port + 1
    b_proxy_port = args.base_port + 2
    b_ingest_port = args.base_port + 3
    metrics_port = args.base_port + 4

    primary_ingest_base = f"http://127.0.0.1:{p_ingest_port}"
    backup_ingest_base = f"http://127.0.0.1:{b_ingest_port}"
    primary_ep = f"http://127.0.0.1:{p_proxy_port}/v1/ingest"
    backup_ep = f"http://127.0.0.1:{b_proxy_port}/v1/ingest"

    # Preflight CLI check: daemon without keys MUST fail closed with exit(2)!
    startup_errs = verify_daemon_cli_fail_closed(daemon_bin, work_dir)
    if startup_errs:
        print(f"FATAL: startup fail-closed check failed: {startup_errs}", file=sys.stderr)
        sys.exit(2)

    # Start isolated Dual zt-ingest (Primary + Backup) with TWO keys (key_id=1 & key_id=2)
    ingest_env_base = os.environ.copy()
    ingest_env_base["ZT_ALLOW_MEMORY_SINK"] = "1"
    ingest_env_base["ZT_APP_KEYS"] = f"{args.app_id}:1:{args.key_hex},{args.app_id}:2:{args.key2_hex}"
    ingest_env_base["ZT_ADMIN_TOKEN"] = args.admin_token
    ingest_env_base["ZT_BATCH_FLUSH_MS"] = "25"
    ingest_env_base["ZT_WORKER_THREADS"] = "2"

    p_env = ingest_env_base.copy()
    p_env["ZT_BIND"] = f"127.0.0.1:{p_ingest_port}"
    b_env = ingest_env_base.copy()
    b_env["ZT_BIND"] = f"127.0.0.1:{b_ingest_port}"

    p_log = (work_dir / "ingest_primary.log").open("w")
    b_log = (work_dir / "ingest_backup.log").open("w")
    proc_primary = subprocess.Popen([ingest_bin], env=p_env, stdout=p_log, stderr=subprocess.STDOUT)
    proc_backup = subprocess.Popen([ingest_bin], env=b_env, stdout=b_log, stderr=subprocess.STDOUT)

    proxy_state = ChaosProxyState(primary_ingest_base, backup_ingest_base)
    srv_p = start_fault_proxy(p_proxy_port, primary_ingest_base, proxy_state, is_primary=True)
    srv_b = start_fault_proxy(b_proxy_port, backup_ingest_base, proxy_state, is_primary=False)

    if not wait_healthz(primary_ingest_base) or not wait_healthz(backup_ingest_base):
        print("FATAL: zt-ingest failed healthz startup", file=sys.stderr)
        proc_primary.kill()
        proc_backup.kill()
        sys.exit(2)

    run_id = f"smoke_{datetime.datetime.now(datetime.timezone.utc).strftime('%Y%m%d_%H%M%S')}"
    rounds_jsonl = work_dir / "rounds.jsonl"
    report_md = work_dir / "smoke_report.md"

    # Producer/Daemon env with explicit multi-key file (key_id=1 & key_id=2)
    app_keys_path = work_dir / "app-keys.conf"
    app_keys_path.write_text(
        f"# Multi-key rotation test\n"
        f"{args.app_id}:1:{args.key_hex}\n"
        f"{args.app_id}:2:{args.key2_hex}\n"
    )
    env = os.environ.copy()
    env["ZEROTRACK_APP_KEYS_FILE"] = str(app_keys_path)
    env["ZEROTRACK_METRICS_BIND"] = f"127.0.0.1:{metrics_port}"

    report_md.write_text(
        f"# ZeroTrack Server Multi-Round Smoke & Chaos Report\n\n"
        f"- **Run ID**: `{run_id}`\n"
        f"- **Host**: `{socket.gethostname()}` (`{os.uname().sysname} {os.uname().release} {os.uname().machine}`)\n"
        f"- **Started (UTC)**: `{datetime.datetime.now(datetime.timezone.utc).isoformat()}`\n"
        f"- **Plan**: `{args.rounds}` rounds × `{args.round_secs}s` (total `{args.rounds * args.round_secs}s`)\n"
        f"- **Scenarios Every Round**: 3-Service Multi-Key Steady (`key_id=1` + `key_id=2`, Core+RT+Durable) + "
        f"Bad-Key Sibling Isolation (`key_id=99` fail-closed without starving healthy boots) + "
        f"Adaptive RT Burst Zero-Drop (`rt_drop <= 200`) + Control `.daemon.sock` 20x Rapid PING + "
        f"Business `SIGKILL` + Panic UTF-8/ASCII (`#2/#9`) + RT InvalidArg Drop Summary & `_zt_*` Guard (`#3/#5`) + "
        f"Multi-Seg HTTP 413 Critical (`#10`) + L1 Dedup `server_ts` (`#14d`) + "
        f"Alternating Primary 503 Failover/Failback (`#11b`) & Daemon `kill -9` + 34KiB Chunk Boundary (`#8`)\n\n"
        f"| Round | Time (UTC) | Chaos | Burst EPS | RT Drop | Core P50/P99 (µs) | RT P50/P99 (ns) | 413 Crit | Failback | BadBoot Iso | Daemon RSS/FDs | Orphans | Total Events | Delta | Verdict |\n"
        f"| :---: | :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |\n"
    )

    all_records = []
    try:
        for rnd in range(1, args.rounds + 1):
            if STOP_REQUESTED:
                break
            r_start = time.time()
            rnd_uid = f"{run_id}_r{rnd:02d}"
            crit413_uid = f"{rnd_uid}_c413"
            strict_uid = f"{rnd_uid}_strict"
            chaos_tags = []
            alerts = []

            # Reserve ~55s at end of each round for Phases B-H (or proportional for short dry-runs)
            steady_secs = max(8, args.round_secs - 65) if args.round_secs >= 80 else max(6, args.round_secs // 3)

            common = [
                "--root", str(root_dir),
                "--app-id", args.app_id,
                "--endpoint", primary_ep,
                "--fallback", backup_ep,
                "--launcher-bin", launcher_bin,
                "--daemon-bin", daemon_bin,
                "--auto-spawn",
            ]

            # --- Phase A: 3 Concurrent Services Steady Load (Multi-Key: key_id=1 & key_id=2) ---
            # Also inject a misconfigured sibling boot with unregistered key_id=99 to prove per-boot error isolation!
            os_round_start = inspect_daemon_os(find_daemon_pid(daemon_bin, root_dir), metrics_port, root_dir)
            boot_errs_before = int(os_round_start["metrics"].get("zerotrack_daemon_boot_errors_total", 0))
            bad_boot_dir = None
            bad_boot_id = None
            r_bad = subprocess.run(
                [bench_bin, *common, "--user-id", f"{rnd_uid}_badkey", "--service", "bad-key-svc",
                 "--tag", f"bad_r{rnd}", "--key-id", "99", "--core-threads", "1", "--rt-threads", "0",
                 "--events-per-thread", "5"],
                capture_output=True, text=True, timeout=20, env=env,
            )
            bad_init = parse_kv_line(r_bad.stdout, "INIT ")
            if bad_init.get("boot_dir"):
                bad_boot_dir = Path(bad_init["boot_dir"])
                bad_boot_id = bad_init.get("boot_id", "")
            chaos_tags.append("bad_key99_iso+k1k2")

            p_rtc = subprocess.Popen(
                [bench_bin, *common, "--user-id", rnd_uid, "--service", "zero-rtc-server",
                 "--tag", f"rtc_r{rnd}", "--key-id", "1", "--core-threads", "4", "--rt-threads", "4",
                 "--duration-secs", str(steady_secs), "--target-eps", "240"],
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, env=env,
            )
            p_sig = subprocess.Popen(
                [bench_bin, *common, "--user-id", rnd_uid, "--service", "signaling-svc",
                 "--tag", f"sig_r{rnd}", "--key-id", "2", "--core-threads", "4", "--rt-threads", "0",
                 "--duration-secs", str(steady_secs), "--target-eps", "80", "--payload-bytes", "4096"],
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, env=env,
            )
            p_bill = subprocess.Popen(
                [bench_bin, *common, "--user-id", rnd_uid, "--service", "billing-svc",
                 "--tag", f"bill_r{rnd}", "--key-id", "1", "--core-threads", "2", "--rt-threads", "0",
                 "--duration-secs", str(steady_secs), "--target-eps", "20", "--durable"],
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, env=env,
            )

            # Wait 1/3 of steady phase before injecting mid-round chaos
            wait_pre = max(3, steady_secs // 3)
            for _ in range(wait_pre):
                if STOP_REQUESTED:
                    break
                time.sleep(1)

            failback_status = "N/A"
            if not STOP_REQUESTED and rnd % 2 == 1:
                # Odd rounds: Transient Primary 503 Outage -> Backup Failover -> Primary Failback (#11b)
                outage_secs = min(8, max(3, steady_secs // 4))
                chaos_tags.append(f"primary_503_{outage_secs}s")
                snap_before = proxy_state.snapshot()
                with proxy_state.lock:
                    proxy_state.force_503 = True
                time.sleep(outage_secs)
                snap_mid = proxy_state.snapshot()
                with proxy_state.lock:
                    proxy_state.force_503 = False
                # Let traffic flow after primary recovery so daemon probes & fails back!
                time.sleep(min(8, max(3, steady_secs // 4)))
                snap_after = proxy_state.snapshot()
                failed_over = snap_after["backup_ok"] > snap_before["backup_ok"]
                failed_back = snap_after["primary_ok"] > snap_mid["primary_ok"]
                if failed_over and failed_back:
                    failback_status = "OK"
                else:
                    failback_status = f"FAIL(ov={failed_over},fb={failed_back})"
                    alerts.append(f"BUG#11b:failback({failback_status})")
            elif not STOP_REQUESTED and rnd % 2 == 0:
                # Even rounds: Real Daemon SIGKILL + 34 KiB Chunk Boundary Stress (#8)
                # Run chunk_boundary_34k right before and after daemon SIGKILL!
                r_c34 = subprocess.run(
                    [bench_bin, *common, "--user-id", strict_uid, "--service", "chunk34k-svc",
                     "--tag", f"c34a_r{rnd}", "--mode", "chunk_boundary_34k",
                     "--segment-max-bytes", "900000"],
                    capture_output=True, text=True, timeout=60, env=env,
                )
                if r_c34.returncode != 0:
                    alerts.append(f"BUG#8:chunk34k_a_rc={r_c34.returncode}")
                time.sleep(1.0)
                dpid = find_daemon_pid(daemon_bin, root_dir)
                if dpid > 0:
                    chaos_tags.append(f"daemon_kill9({dpid})+chunk34k")
                    try:
                        os.kill(dpid, signal.SIGKILL)
                    except OSError:
                        pass
                else:
                    chaos_tags.append("chunk34k")
                # Trigger second 34k burst so auto-spawned daemon resumes from nonce_reserved_hi
                r_c34b = subprocess.run(
                    [bench_bin, *common, "--user-id", strict_uid, "--service", "chunk34k-svc",
                     "--tag", f"c34b_r{rnd}", "--mode", "chunk_boundary_34k",
                     "--segment-max-bytes", "900000"],
                    capture_output=True, text=True, timeout=60, env=env,
                )
                if r_c34b.returncode != 0:
                    alerts.append(f"BUG#8:chunk34k_b_rc={r_c34b.returncode}")

            # Wait for Phase A steady producers to complete
            steady_errs = 0
            for name, proc in (("rtc", p_rtc), ("sig", p_sig), ("bill", p_bill)):
                try:
                    out, _ = proc.communicate(timeout=steady_secs + 60)
                    kv = parse_kv_line(out, "BENCH_DONE ")
                    if proc.returncode != 0 or int(kv.get("core_err", "0")) > 0:
                        steady_errs += 1
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.communicate()
                    steady_errs += 1
            if steady_errs > 0:
                alerts.append(f"BUG:steady_errs={steady_errs}")

            # --- Phase B: Unthrottled Multi-Thread Burst (Adaptive RT Drain Gate) ---
            burst_r = subprocess.run(
                [bench_bin, *common, "--user-id", strict_uid, "--service", "zero-rtc-server",
                 "--tag", f"burst_r{rnd}", "--core-threads", "4", "--rt-threads", "4",
                 "--events-per-thread", "5000"],
                capture_output=True, text=True, timeout=120, env=env,
            )
            burst_kv = parse_kv_line(burst_r.stdout, "BENCH_DONE ")
            if burst_r.returncode != 0:
                alerts.append(f"BUG:burst_rc={burst_r.returncode}")
            rt_drop_cnt = int(burst_kv.get("rt_drop", "999999"))
            if rt_drop_cnt > 200:
                alerts.append(f"OPT:high_rt_drop={rt_drop_cnt}")

            # --- Phase C: Real Business Producer SIGKILL Mid-Write ---
            chaos_tags.append("biz_sigkill")
            p_kill = subprocess.Popen(
                [bench_bin, *common, "--user-id", strict_uid, "--service", "zero-rtc-server",
                 "--tag", f"kill_r{rnd}", "--mode", "sigkill_target"],
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, env=env,
            )
            time.sleep(0.6)
            try:
                p_kill.send_signal(signal.SIGKILL)
            except OSError:
                pass
            p_kill.wait(timeout=10)

            # --- Phase D: Enhanced Panic Hook (#2a/#2b/#9a/#9b) ---
            chaos_tags.append("panic_zh_ascii")
            r_panic = subprocess.run(
                [bench_bin, *common, "--user-id", strict_uid, "--service", "zero-rtc-server",
                 "--tag", f"panic_r{rnd}", "--mode", "panic_and_exit"],
                capture_output=True, text=True, timeout=30, env=env,
            )
            if r_panic.returncode != 0:
                alerts.append(f"BUG#2/#9:panic_rc={r_panic.returncode}({r_panic.stderr.strip()[:80]})")

            # --- Phase E: RT InvalidArg Drop Summary (#3) + `_zt_*` Prefix Guard (#5) ---
            chaos_tags.append("rt_drop+zt_guard")
            r_rtg = subprocess.run(
                [bench_bin, *common, "--user-id", strict_uid, "--service", "zero-rtc-server",
                 "--tag", f"rtg_r{rnd}", "--mode", "rt_drop_and_guard", "--drop-summary-ms", "50"],
                capture_output=True, text=True, timeout=30, env=env,
            )
            if r_rtg.returncode != 0:
                alerts.append(f"BUG#3/#5:rtg_rc={r_rtg.returncode}({r_rtg.stderr.strip()[:80]})")

            # --- Phase F: Multi-Segment HTTP 413 Proxy Cap on Critical Segments (#10) ---
            chaos_tags.append("http_413_crit")
            snap_413_pre = proxy_state.snapshot()
            with proxy_state.lock:
                proxy_state.max_body_bytes = 2500
            r_413 = subprocess.run(
                [bench_bin, *common, "--user-id", crit413_uid, "--service", "crit413-svc",
                 "--tag", f"c413_r{rnd}", "--mode", "multi_seg_413_critical",
                 "--seal-interval-ms", "50"],
                capture_output=True, text=True, timeout=30, env=env,
            )
            if r_413.returncode != 0:
                alerts.append(f"BUG#10:crit413_proc_rc={r_413.returncode}")
            # Wait briefly for daemon to hit 413, shrink envelope, and deliver all 4 Critical segments
            crit413_ok = False
            crit413_recv = 0
            for _ in range(40):
                time.sleep(0.25)
                try:
                    rows_p = query_user_health(primary_ingest_base, args.admin_token, args.app_id, crit413_uid)
                    rows_b = query_user_health(backup_ingest_base, args.admin_token, args.app_id, crit413_uid)
                    all_c = rows_p + rows_b
                    crit413_recv = sum(int(r.get("server_received_events", 0)) for r in all_c)
                    crit413_drop = sum(int(r.get("client_explicit_dropped", 0)) for r in all_c)
                    if crit413_recv >= 4 and crit413_drop == 0:
                        crit413_ok = True
                        break
                except Exception:
                    pass
            with proxy_state.lock:
                proxy_state.max_body_bytes = 0
            snap_413_post = proxy_state.snapshot()
            saw_413 = snap_413_post["primary_413"] - snap_413_pre["primary_413"]
            crit413_label = f"{crit413_recv}/4(413x{saw_413})"
            if not crit413_ok:
                alerts.append(f"BUG#10:crit413_incomplete({crit413_label})")

            # --- Phase G: Direct zt-ingest Contracts (#14d) + Rapid Control PING Burst ---
            alerts.extend(verify_ingest_contracts(primary_ingest_base, args.admin_token, args.app_id, proxy_state))
            alerts.extend(verify_control_ping_burst(root_dir / "control" / ".daemon.sock", count=20))

            # Verify bad_key99 sibling boot was rejected (0 .zts sealed, boot_errors >= 1), then clean up its dir
            # so healthy orphan count check reflects ONLY healthy boots!
            bad_iso_status = "OK"
            os_pre_clean = inspect_daemon_os(find_daemon_pid(daemon_bin, root_dir), metrics_port, root_dir)
            boot_errs_cnt = int(os_pre_clean["metrics"].get("zerotrack_daemon_boot_errors_total", 0))
            bad_zts = []
            if bad_boot_id:
                zts_dir = root_dir / "control" / "sealed_zts"
                if zts_dir.exists():
                    bad_zts = [p.name for p in zts_dir.iterdir() if p.name.startswith(bad_boot_id)]
            if bad_zts:
                bad_iso_status = f"FAIL(zts={len(bad_zts)})"
                alerts.append(f"BUG#12:bad_key_sealed_zts={len(bad_zts)}")
            elif (rnd % 2 == 1 and boot_errs_cnt <= boot_errs_before) or (rnd % 2 == 0 and boot_errs_cnt < 1):
                bad_iso_status = f"FAIL(boot_err={boot_errs_cnt},prev={boot_errs_before})"
                alerts.append(f"BUG:opt01_boot_errors({boot_errs_cnt}<={boot_errs_before})")
            if bad_boot_dir and bad_boot_dir.exists():
                import shutil
                shutil.rmtree(bad_boot_dir, ignore_errors=True)
            if bad_boot_id:
                mf_bad = root_dir / "control" / "state" / f"{bad_boot_id}.manifest.json"
                if mf_bad.exists():
                    mf_bad.unlink(missing_ok=True)

            # --- Phase H: Drain Wait & Exact Conservation Reconciliation ---
            for _ in range(160):
                d_info = inspect_daemon_os(find_daemon_pid(daemon_bin, root_dir), metrics_port, root_dir)
                backlog = d_info["metrics"].get("zerotrack_daemon_spool_backlog_bytes", -1)
                if d_info["pid"] > 0 and d_info["remaining_boot_dirs"] == 0 and backlog == 0:
                    break
                time.sleep(0.25)

            os_info = inspect_daemon_os(find_daemon_pid(daemon_bin, root_dir), metrics_port, root_dir)
            if os_info["pid"] <= 0:
                alerts.append("BUG:daemon_dead")
            if os_info["quarantine_files"] > 0:
                alerts.append(f"BUG:quarantined={os_info['quarantine_files']}")
            if os_info["remaining_boot_dirs"] > 0:
                alerts.append(f"WARN:orphans_left={os_info['remaining_boot_dirs']}")
            if os_info["max_processed_zsp"] > 2:
                alerts.append(f"BUG#7a:processed_zsp_bloat={os_info['max_processed_zsp']}")
            if os_info["rss_mb"] > 96.0:
                alerts.append(f"BUG#6:high_rss={os_info['rss_mb']}MB")
            if os_info["fds"] > 64:
                alerts.append(f"BUG:fd_leak={os_info['fds']}")

            # Reconcile strict_uid (all non-failover boots) + rnd_uid (steady boots) + crit413_uid
            total_events = 0
            total_delta = 0
            for uid_label, uid_val, is_failover_uid in (
                ("strict", strict_uid, False),
                ("steady", rnd_uid, rnd % 2 == 1),
                ("crit413", crit413_uid, False),
            ):
                rp = query_user_health(primary_ingest_base, args.admin_token, args.app_id, uid_val)
                rb = query_user_health(backup_ingest_base, args.admin_token, args.app_id, uid_val)
                by_boot = {}
                for r in rp + rb:
                    bid = r["boot_id_hex"]
                    slot = by_boot.setdefault(bid, {"cmax": 0, "recv": 0, "pend": 0, "drop": 0, "rev": -1})
                    slot["recv"] += int(r.get("server_received_events", 0))
                    rev = int(r.get("latest_snapshot_rev", 0))
                    if rev >= slot["rev"]:
                        slot["rev"] = rev
                        slot["cmax"] = max(slot["cmax"], int(r.get("client_max_seq", 0)))
                        slot["pend"] = int(r.get("client_pending_total", 0))
                        slot["drop"] = int(r.get("client_explicit_dropped", 0))
                if not by_boot:
                    alerts.append(f"BUG:no_boots_for_{uid_label}")
                for bid, st in by_boot.items():
                    total_events += st["recv"]
                    delta = max(0, st["cmax"] - st["recv"] - st["pend"] - st["drop"])
                    total_delta += delta
                    if delta > 0:
                        alerts.append(f"BUG:delta_{uid_label}_{bid[:8]}={delta}")
                    if st["pend"] > 0:
                        alerts.append(f"BUG:pending_{uid_label}_{bid[:8]}={st['pend']}")
                    if not is_failover_uid and st["drop"] > 0:
                        alerts.append(f"BUG:drop_{uid_label}_{bid[:8]}={st['drop']}")

            verdict = "PASS" if not alerts else ";".join(alerts)
            now_str = datetime.datetime.now(datetime.timezone.utc).strftime("%H:%M:%S")
            record = {
                "round": rnd,
                "ts_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
                "elapsed_s": round(time.time() - r_start, 1),
                "chaos": chaos_tags,
                "burst": burst_kv,
                "rt_drop": rt_drop_cnt,
                "crit413": crit413_label,
                "failback": failback_status,
                "bad_boot_iso": bad_iso_status,
                "daemon_os": os_info,
                "proxy": proxy_state.snapshot(),
                "total_events": total_events,
                "total_delta": total_delta,
                "verdict": verdict,
            }
            all_records.append(record)
            with rounds_jsonl.open("a") as f:
                f.write(json.dumps(record) + "\n")

            row_md = (
                f"| {rnd}/{args.rounds} | {now_str} | {','.join(chaos_tags)} | "
                f"{burst_kv.get('eps', '?')} | {rt_drop_cnt} | "
                f"{burst_kv.get('core_p50_us', '?')} / {burst_kv.get('core_p99_us', '?')} | "
                f"{burst_kv.get('rt_p50_ns', '?')} / {burst_kv.get('rt_p99_ns', '?')} | "
                f"{crit413_label} | {failback_status} | {bad_iso_status} | "
                f"{os_info['rss_mb']} MiB / {os_info['fds']} | "
                f"{os_info['remaining_boot_dirs']} | {total_events} | {total_delta} | **{verdict}** |\n"
            )
            with report_md.open("a") as f:
                f.write(row_md)

            print(
                f"[ROUND {rnd}/{args.rounds}] {now_str} elapsed={record['elapsed_s']}s "
                f"verdict={verdict} events={total_events} delta={total_delta} "
                f"rt_drop={rt_drop_cnt} 413={crit413_label} failback={failback_status} bad_iso={bad_iso_status} "
                f"rss={os_info['rss_mb']}MiB fds={os_info['fds']} "
                f"eps={burst_kv.get('eps')} core_p50={burst_kv.get('core_p50_us')}us rt_p50={burst_kv.get('rt_p50_ns')}ns",
                flush=True,
            )

            # Pad remaining round duration so each round truly lasts `round_secs`
            rem = args.round_secs - (time.time() - r_start)
            while rem > 0 and not STOP_REQUESTED:
                time.sleep(min(2.0, rem))
                rem = args.round_secs - (time.time() - r_start)
    finally:
        shutdown_daemon_authenticated(root_dir / "control" / ".daemon.sock")
        time.sleep(0.8)
        dpid = find_daemon_pid(daemon_bin, root_dir)
        if dpid > 0:
            try:
                os.kill(dpid, signal.SIGTERM)
            except OSError:
                pass
        srv_p.shutdown()
        srv_b.shutdown()
        proc_primary.terminate()
        proc_backup.terminate()
        try:
            proc_primary.wait(timeout=5)
            proc_backup.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc_primary.kill()
            proc_backup.kill()
        p_log.close()
        b_log.close()

        pass_cnt = sum(1 for r in all_records if r["verdict"] == "PASS")
        tot_ev = sum(r["total_events"] for r in all_records)
        tot_delta = sum(r["total_delta"] for r in all_records)
        max_rss = max((r["daemon_os"]["rss_mb"] for r in all_records), default=0.0)
        max_fds = max((r["daemon_os"]["fds"] for r in all_records), default=0)
        summary = (
            f"\n## Final Summary ({datetime.datetime.now(datetime.timezone.utc).isoformat()})\n"
            f"- **Completed Rounds**: `{len(all_records)}` / `{args.rounds}` (**PASS**: `{pass_cnt}`, **FAIL**: `{len(all_records) - pass_cnt}`)\n"
            f"- **Total Verified Events**: `{tot_ev}` (`unexplained_delta = {tot_delta}`)\n"
            f"- **Peak Daemon RSS / FDs**: `{max_rss} MiB` / `{max_fds}`\n"
            f"- **Proxy Stats**: `{json.dumps(proxy_state.snapshot())}`\n"
        )
        with report_md.open("a") as f:
            f.write(summary)
        print(summary, flush=True)
        if pass_cnt != len(all_records) or len(all_records) == 0:
            sys.exit(1)


if __name__ == "__main__":
    main()
