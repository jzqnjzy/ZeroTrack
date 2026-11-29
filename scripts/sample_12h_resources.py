#!/usr/bin/env python3
"""
Lightweight 5-second /proc CPU (user/sys) & Memory (VmRSS/VmHWM/RssAnon/RssFile) + FD sampler
for the 12-hour ZeroTrack Linux soak test. Automatically exits once soak_pid terminates.
"""
import argparse
import datetime
import json
import os
import time
from pathlib import Path

CLK_TCK = os.sysconf(os.sysconf_names["SC_CLK_TCK"])


def read_proc_status(pid: int) -> dict:
    out = {}
    try:
        txt = Path(f"/proc/{pid}/status").read_text(errors="ignore")
    except OSError:
        return out
    for line in txt.splitlines():
        if ":" not in line:
            continue
        k, v = line.split(":", 1)
        if k in ("VmRSS", "VmHWM", "RssAnon", "RssFile", "VmSize", "Threads"):
            parts = v.strip().split()
            if parts and parts[0].isdigit():
                out[k] = int(parts[0])
    try:
        out["fds"] = len(os.listdir(f"/proc/{pid}/fd"))
    except OSError:
        out["fds"] = 0
    return out


def read_proc_cpu_ticks(pid: int):
    try:
        raw = Path(f"/proc/{pid}/stat").read_text(errors="ignore")
        rparen = raw.rfind(")")
        if rparen < 0:
            return None
        fields = raw[rparen + 2 :].split()
        # fields[11] = utime (14th field), fields[12] = stime (15th field)
        utime = int(fields[11])
        stime = int(fields[12])
        return utime, stime
    except Exception:
        return None


def classify_process(cmdline: str) -> str:
    argv0 = cmdline.split(" ", 1)[0]
    if argv0.endswith("/zerotrack-daemon") or argv0 == "zerotrack-daemon":
        return "zerotrack-daemon"
    if argv0.endswith("/zerotrack_spool_bench") or argv0 == "zerotrack_spool_bench":
        if "--service zero-rtc-server" in cmdline:
            if "--tag burst_" in cmdline:
                return "sdk:burst"
            if "--mode sigkill_target" in cmdline:
                return "sdk:sigkill"
            if "--mode panic_and_exit" in cmdline:
                return "sdk:panic"
            return "sdk:rtc_4c4r"
        if "--service signaling-svc" in cmdline:
            return "sdk:sig_4k"
        if "--service billing-svc" in cmdline:
            return "sdk:bill_durable"
        return "sdk:other"
    if argv0.endswith("/zt-ingest") or argv0 == "zt-ingest":
        return "zt-ingest"
    return ""


def scan_target_procs() -> dict:
    found = {}
    for entry in os.listdir("/proc"):
        if not entry.isdigit():
            continue
        pid = int(entry)
        try:
            cmd = Path(f"/proc/{pid}/cmdline").read_bytes().replace(b"\x00", b" ").decode(errors="ignore").strip()
        except OSError:
            continue
        if not cmd:
            continue
        role = classify_process(cmd)
        if not role:
            continue
        ticks = read_proc_cpu_ticks(pid)
        st = read_proc_status(pid)
        if ticks is None or not st:
            continue
        found[pid] = {
            "role": role,
            "utime": ticks[0],
            "stime": ticks[1],
            "rss_kb": st.get("VmRSS", 0),
            "hwm_kb": st.get("VmHWM", 0),
            "anon_kb": st.get("RssAnon", 0),
            "file_kb": st.get("RssFile", 0),
            "threads": st.get("Threads", 0),
            "fds": st.get("fds", 0),
        }
    return found


def read_host_mem() -> dict:
    mem = {}
    try:
        for line in Path("/proc/meminfo").read_text().splitlines():
            parts = line.split()
            if len(parts) >= 2 and parts[0] in ("MemTotal:", "MemAvailable:", "Dirty:", "Writeback:"):
                mem[parts[0].rstrip(":")] = int(parts[1])
    except OSError:
        pass
    return mem


def pid_alive(pid: int) -> bool:
    return pid > 0 and Path(f"/proc/{pid}").exists()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--soak-pid", type=int, required=True)
    ap.add_argument("--out", type=str, default="/tmp/zt_soak_12h/resources.jsonl")
    ap.add_argument("--interval", type=float, default=5.0)
    args = ap.parse_args()

    out_path = Path(args.out)
    prev_ticks = {}
    prev_ts = time.monotonic()

    # Initial baseline scan
    cur = scan_target_procs()
    for pid, d in cur.items():
        prev_ticks[pid] = (d["utime"], d["stime"])

    while pid_alive(args.soak_pid):
        time.sleep(args.interval)
        now_m = time.monotonic()
        dt = max(0.1, now_m - prev_ts)
        prev_ts = now_m

        cur = scan_target_procs()
        procs_out = {}
        new_prev = {}
        for pid, d in cur.items():
            ut, st = d["utime"], d["stime"]
            new_prev[pid] = (ut, st)
            user_pct = 0.0
            sys_pct = 0.0
            if pid in prev_ticks:
                pu, ps = prev_ticks[pid]
                du = max(0, ut - pu)
                ds = max(0, st - ps)
                # Percentage of 1 CPU core (100% = 1 full core)
                user_pct = round((du / CLK_TCK) / dt * 100.0, 2)
                sys_pct = round((ds / CLK_TCK) / dt * 100.0, 2)
            role = d["role"]
            procs_out[role] = {
                "pid": pid,
                "cpu_total_pct": round(user_pct + sys_pct, 2),
                "cpu_user_pct": user_pct,
                "cpu_sys_pct": sys_pct,
                "rss_mb": round(d["rss_kb"] / 1024.0, 2),
                "hwm_mb": round(d["hwm_kb"] / 1024.0, 2),
                "anon_mb": round(d["anon_kb"] / 1024.0, 2),
                "file_mb": round(d["file_kb"] / 1024.0, 2),
                "threads": d["threads"],
                "fds": d["fds"],
            }
        prev_ticks = new_prev

        rec = {
            "ts_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
            "dt_s": round(dt, 2),
            "host_mem_mb": {k: round(v / 1024.0, 1) for k, v in read_host_mem().items()},
            "procs": procs_out,
        }
        with out_path.open("a") as f:
            f.write(json.dumps(rec) + "\n")


if __name__ == "__main__":
    main()
