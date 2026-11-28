#!/usr/bin/env python3
"""
AWS Device Farm 5-Minute Multi-Thread / High-Freq / REAL SIGKILL Chaos Round Runner.
Supports launching a round on any (Android, iOS) device pair, waiting/collecting logs,
reconciling US2 <-> JP ClickHouse across all 5 boots, and strictly verifying 0 active runs.
"""
import argparse
import glob
import io
import json
import os
import re
import statistics
import subprocess
import sys
import time
import urllib.request
import zipfile
from collections import Counter

REGION = os.environ.get("AWS_DEFAULT_REGION", "us-west-2")
PROJECT_ARN = os.environ.get("ZT_AWS_DF_PROJECT_ARN", "arn:aws:devicefarm:us-west-2:000000000000:project:CHANGE_ME")
REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
APK_PATH = os.environ.get(
    "ZT_ANDROID_APK_PATH",
    os.path.join(REPO_ROOT, "sdks/android-soak-app/app/build/outputs/apk/debug/app-debug.apk"),
)
IPA_PATH = os.environ.get("ZT_IOS_IPA_PATH", "/tmp/zt_ios_df_ipa/ZeroTrackSoak.ipa")
BASE_OUT = os.environ.get("ZT_DF_OUT_DIR", os.path.join(REPO_ROOT, "soak_reports/aws_devicefarm_chaos_5rounds"))
JP_HOST = os.environ.get("ZT_PRIMARY_HOST", "127.0.0.1")
US2_HOST = os.environ.get("ZT_SECONDARY_HOST", "127.0.0.1")
CH_USER = os.environ.get("ZT_CH_USER", "zerotrack")
CH_PASS = os.environ.get("ZT_CH_PASS", "CHANGE_ME")

ANDROID_CHAOS_PY = r'''import os, subprocess, sys, time

udid = os.environ["DEVICEFARM_DEVICE_UDID"]
log_dir = os.environ.get("DEVICEFARM_LOG_DIR", "/tmp")
user_id = sys.argv[1]
run_id = sys.argv[2]

def adb(*args, check=False):
    cmd = ["adb", "-s", udid, *args]
    print("[ADB]", " ".join(cmd), flush=True)
    return subprocess.run(cmd, capture_output=True, text=True, errors="replace", check=check)

def start_app(mode, rate=400):
    r = adb(
        "shell", "am", "start", "-W",
        "-n", "com.zerotrack.soak/.MainActivity",
        "--es", "run_id", run_id,
        "--es", "user_id", user_id,
        "--es", "mode", mode,
        "--ei", "rate", str(rate),
    )
    print(r.stdout.strip(), r.stderr.strip(), flush=True)

def kill_app(label):
    # Real OS SIGKILL via am force-stop!
    pid = adb("shell", "pidof", "com.zerotrack.soak").stdout.strip()
    print(f"[CHAOS] REAL SIGKILL ({label}) pid={pid}", flush=True)
    adb("shell", "am", "force-stop", "com.zerotrack.soak")

adb("logcat", "-c")

# Boot 1: 45s multi-thread high-freq (400 Core + 600 RT = 1000 eps) -> SIGKILL #1
start_app("aws_full_chaos", 400)
time.sleep(45)
kill_app("kill1_mid_write")
time.sleep(3)

# Boot 2: 55s WAL recovery + 2x burst (800 Core + 600 RT = 1400 eps) -> SIGKILL #2 mid-burst
start_app("burst_kill", 400)
time.sleep(55)
kill_app("kill2_mid_burst")
time.sleep(3)

# Boot 3: 55s WAL recovery + 15s offline + reconnect -> SIGKILL #3
start_app("offline_kill", 400)
time.sleep(55)
kill_app("kill3_mid_offline_recovery")
time.sleep(3)

# Boot 4: 50s WAL recovery + sustained multi-thread -> SIGKILL #4
start_app("aws_full_chaos", 400)
time.sleep(50)
kill_app("kill4_sustained")
time.sleep(3)

# Boot 5: 85s cold relaunch drain_only (WAL recovery + full upload + terminal status-sync)
start_app("drain_only", 400)
time.sleep(85)

out = adb("logcat", "-d", "-v", "time").stdout
log_path = os.path.join(log_dir, "zt_android_full.logcat")
with open(log_path, "w", encoding="utf-8", errors="replace") as f:
    f.write(out)
print(f"[DONE] Saved {len(out)} bytes to {log_path}", flush=True)
'''

IOS_CHAOS_PY = r'''import json, os, sys, time, urllib.request, urllib.error

user_id = sys.argv[1]
run_id = sys.argv[2]
BUNDLE = "com.zerotrack.soak.ios"
BASE = "http://127.0.0.1:4723"

def wd(method, path, body=None, timeout=90):
    data = json.dumps(body).encode("utf-8") if body is not None else None
    req = urllib.request.Request(
        BASE + path,
        data=data,
        method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        err_body = e.read().decode("utf-8", errors="replace")
        print(f"[WD HTTP {e.code}] {method} {path}: {err_body[:400]}", flush=True)
        raise

def launch_args(mode, rate=400):
    return ["--run-id", run_id, "--user-id", user_id, "--mode", mode, "--base-rate", str(rate)]

# Create W3C session with Boot 1 processArguments so Boot 1 immediately uses our user_id!
print(f"[iOS CHAOS] Creating Appium XCUITest session for user_id={user_id}", flush=True)
sess = wd("POST", "/session", {
    "capabilities": {
        "alwaysMatch": {
            "appium:newCommandTimeout": 360,
            "appium:processArguments": {"args": launch_args("aws_full_chaos", 400)},
        }
    }
}, timeout=120)
sid = sess["value"]["sessionId"]
print(f"[iOS CHAOS] Session ready: {sid}", flush=True)

def kill_app(label):
    print(f"[iOS CHAOS] REAL SIGKILL ({label}) via mobile: terminateApp", flush=True)
    res = wd("POST", f"/session/{sid}/execute/sync", {
        "script": "mobile: terminateApp",
        "args": [{"bundleId": BUNDLE}],
    })
    print(f"  terminateApp -> {res.get('value')}", flush=True)

def relaunch(mode, rate=400):
    print(f"[iOS CHAOS] Cold relaunch mode={mode}", flush=True)
    wd("POST", f"/session/{sid}/execute/sync", {
        "script": "mobile: launchApp",
        "args": [{"bundleId": BUNDLE, "arguments": launch_args(mode, rate)}],
    })

try:
    # Boot 1: 45s multi-thread high-freq -> SIGKILL #1
    time.sleep(45)
    kill_app("kill1_mid_write")
    time.sleep(3)

    # Boot 2: 55s WAL recovery + 2x burst (1400 eps) -> SIGKILL #2
    relaunch("burst_kill", 400)
    time.sleep(55)
    kill_app("kill2_mid_burst")
    time.sleep(3)

    # Boot 3: 55s WAL recovery + 15s offline + reconnect -> SIGKILL #3
    relaunch("offline_kill", 400)
    time.sleep(55)
    kill_app("kill3_mid_offline_recovery")
    time.sleep(3)

    # Boot 4: 50s WAL recovery + sustained multi-thread -> SIGKILL #4
    relaunch("aws_full_chaos", 400)
    time.sleep(50)
    kill_app("kill4_sustained")
    time.sleep(3)

    # Boot 5: 85s cold relaunch drain_only -> recover & flush to 0 pending
    relaunch("drain_only", 400)
    time.sleep(85)
finally:
    try:
        wd("DELETE", f"/session/{sid}", timeout=30)
    except Exception as e:
        print(f"[iOS CHAOS] delete session warn: {e}", flush=True)
print("[iOS CHAOS] Completed 5-boot 4x-SIGKILL sequence cleanly!", flush=True)
'''

def make_android_spec(user_id, run_id):
    return f"""version: 0.1
android_test_host: amazon_linux_2023
phases:
  install:
    commands:
      - devicefarm-cli use python 3.14
      - python --version
  pre_test:
    commands:
      - echo "Android pure-ADB 5-boot 4x-SIGKILL chaos test ready"
  test:
    commands:
      - python3 -u $DEVICEFARM_TEST_PACKAGE_PATH/tests/test_android_chaos.py "{user_id}" "{run_id}"
  post_test:
    commands:
      - ls -la $DEVICEFARM_LOG_DIR
artifacts:
  - $DEVICEFARM_LOG_DIR
"""

def make_ios_spec(user_id, run_id):
    return f"""version: 0.1
ios_test_host: macos_sequoia
phases:
  install:
    commands:
      - devicefarm-cli use node 22
      - devicefarm-cli use appium 3
      - export APPIUM_BASE_PATH=
      - devicefarm-cli use python 3.11
  pre_test:
    commands:
      - |-
        APPIUM_DRIVER_VERSION=$(appium driver list --installed --json | jq -r ".xcuitest.version" | cut -d "." -f 1);
        CORRESPONDING_APPIUM_WDA=$(env | grep "DEVICEFARM_APPIUM_WDA_DERIVED_DATA_PATH_V${{APPIUM_DRIVER_VERSION}}")
        if [[ ! -z "$APPIUM_DRIVER_VERSION" ]] && [[ ! -z "$CORRESPONDING_APPIUM_WDA" ]]; then
          DEVICEFARM_APPIUM_WDA_DERIVED_DATA_PATH=$(echo $CORRESPONDING_APPIUM_WDA | cut -d "=" -f2)
        else
          LATEST_SUPPORTED_WDA_VERSION=$(env | grep "DEVICEFARM_APPIUM_WDA_DERIVED_DATA_PATH_V" | sort -V -r | head -n 1)
          DEVICEFARM_APPIUM_WDA_DERIVED_DATA_PATH=$(echo $LATEST_SUPPORTED_WDA_VERSION | cut -d "=" -f2)
        fi;
      - |-
        if [ $(echo $DEVICEFARM_DEVICE_OS_VERSION | cut -d "." -f 1) -le 16 ];
        then
          DEVICEFARM_DEVICE_UDID_FOR_APPIUM=$(echo $DEVICEFARM_DEVICE_UDID | tr -d "-");
        else
          DEVICEFARM_DEVICE_UDID_FOR_APPIUM=$DEVICEFARM_DEVICE_UDID;
        fi;
      - |-
        appium --base-path=$APPIUM_BASE_PATH --log-timestamp \
          --log-no-colors --relaxed-security --default-capabilities \
          "{{\\"appium:deviceName\\": \\"$DEVICEFARM_DEVICE_NAME\\", \
          \\"platformName\\": \\"$DEVICEFARM_DEVICE_PLATFORM_NAME\\", \
          \\"appium:app\\": \\"$DEVICEFARM_APP_PATH\\", \
          \\"appium:udid\\":\\"$DEVICEFARM_DEVICE_UDID_FOR_APPIUM\\", \
          \\"appium:platformVersion\\": \\"$DEVICEFARM_DEVICE_OS_VERSION\\", \
          \\"appium:derivedDataPath\\": \\"$DEVICEFARM_APPIUM_WDA_DERIVED_DATA_PATH\\", \
          \\"appium:usePrebuiltWDA\\": true, \
          \\"appium:isHeadless\\": false, \
          \\"appium:automationName\\": \\"XCUITest\\"}}" \
          >> $DEVICEFARM_LOG_DIR/appium.log 2>&1 &
      - |-
        appium_initialization_time=0;
        until curl --silent --fail "http://0.0.0.0:4723${{APPIUM_BASE_PATH}}/status"; do
          if [[ $appium_initialization_time -gt 30 ]]; then
            echo "Appium did not start within 30 seconds"; exit 1;
          fi;
          appium_initialization_time=$((appium_initialization_time + 1));
          sleep 1;
        done;
  test:
    commands:
      - python3 -u $DEVICEFARM_TEST_PACKAGE_PATH/tests/test_ios_chaos.py "{user_id}" "{run_id}"
  post_test:
    commands:
      - ls -la $DEVICEFARM_LOG_DIR
artifacts:
  - $DEVICEFARM_LOG_DIR
"""

def aws(*args):
    out = subprocess.check_output(["aws", "devicefarm", "--region", REGION, "--output", "json", *args], text=True)
    return json.loads(out)

def upload_bytes(name, upload_type, data_bytes):
    up = aws("create-upload", "--project-arn", PROJECT_ARN, "--name", name, "--type", upload_type)["upload"]
    arn = up["arn"]
    req = urllib.request.Request(up["url"], data=data_bytes, method="PUT")
    with urllib.request.urlopen(req, timeout=180) as resp:
        assert resp.status in (200, 201), f"PUT failed: {resp.status}"
    for _ in range(45):
        st = aws("get-upload", "--arn", arn)["upload"]
        if st["status"] == "SUCCEEDED":
            return arn
        if st["status"] == "FAILED":
            raise RuntimeError(f"Upload {name} failed: {st.get('metadata')}")
        time.sleep(2)
    raise TimeoutError(f"Upload {name} timed out")

def upload_file(path, upload_type):
    with open(path, "rb") as f:
        return upload_bytes(os.path.basename(path), upload_type, f.read())

def make_test_pkg_zip():
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("requirements.txt", "pytest\n")
        zf.writestr("tests/__init__.py", "")
        zf.writestr("tests/test_android_chaos.py", ANDROID_CHAOS_PY)
        zf.writestr("tests/test_ios_chaos.py", IOS_CHAOS_PY)
    return buf.getvalue()

def create_pool(name, device_arn):
    p = aws(
        "create-device-pool",
        "--project-arn", PROJECT_ARN,
        "--name", name,
        "--rules", json.dumps([{"attribute": "ARN", "operator": "IN", "value": json.dumps([device_arn])}]),
    )["devicePool"]
    return p["arn"]

def cmd_launch(args):
    ts = int(time.time())
    pkg_arn = upload_bytes(f"zt_chaos_pkg_r{args.round}_{ts}.zip", "APPIUM_PYTHON_TEST_PACKAGE", make_test_pkg_zip())
    exec_cfg = json.dumps({"jobTimeoutMinutes": 9, "accountsCleanup": False, "appPackagesCleanup": False})

    a_uid = f"aws_r{args.round}_android_{args.tag}"
    a_run_arn = ""
    if args.android_arn:
        a_app_arn = upload_file(APK_PATH, "ANDROID_APP")
        a_spec_arn = upload_bytes(f"android_spec_r{args.round}_{ts}.yml", "APPIUM_PYTHON_TEST_SPEC", make_android_spec(a_uid, f"r{args.round}_a").encode())
        a_pool = create_pool(f"zt-r{args.round}-a-{ts}", args.android_arn)
        a_run = aws(
            "schedule-run",
            "--project-arn", PROJECT_ARN,
            "--app-arn", a_app_arn,
            "--device-pool-arn", a_pool,
            "--name", f"zt-r{args.round}-{args.tag}-android",
            "--test", json.dumps({"type": "APPIUM_PYTHON", "testPackageArn": pkg_arn, "testSpecArn": a_spec_arn}),
            "--execution-configuration", exec_cfg,
        )["run"]
        a_run_arn = a_run["arn"]

    i_uid = f"aws_r{args.round}_ios_{args.tag}"
    i_run_arn = ""
    if args.ios_arn:
        i_app_arn = upload_file(IPA_PATH, "IOS_APP")
        i_spec_arn = upload_bytes(f"ios_spec_r{args.round}_{ts}.yml", "APPIUM_PYTHON_TEST_SPEC", make_ios_spec(i_uid, f"r{args.round}_i").encode())
        i_pool = create_pool(f"zt-r{args.round}-i-{ts}", args.ios_arn)
        i_run = aws(
            "schedule-run",
            "--project-arn", PROJECT_ARN,
            "--app-arn", i_app_arn,
            "--device-pool-arn", i_pool,
            "--name", f"zt-r{args.round}-{args.tag}-ios",
            "--test", json.dumps({"type": "APPIUM_PYTHON", "testPackageArn": pkg_arn, "testSpecArn": i_spec_arn}),
            "--execution-configuration", exec_cfg,
        )["run"]
        i_run_arn = i_run["arn"]

    meta = {
        "round": args.round,
        "tag": args.tag,
        "android_user_id": a_uid,
        "ios_user_id": i_uid,
        "android_run_arn": a_run_arn,
        "ios_run_arn": i_run_arn,
        "android_device_arn": args.android_arn,
        "ios_device_arn": args.ios_arn,
        "launched_at": time.strftime("%Y-%m-%d %H:%M:%S"),
    }
    rdir = os.path.join(BASE_OUT, f"round_{args.round}_{args.tag}")
    os.makedirs(rdir, exist_ok=True)
    with open(os.path.join(rdir, "meta.json"), "w") as f:
        json.dump(meta, f, indent=2)
    print(json.dumps(meta, indent=2))

def ch_post(host, sql):
    req = urllib.request.Request(
        f"http://{host}:18123/",
        data=sql.encode("utf-8"),
        method="POST",
        headers={"X-ClickHouse-User": CH_USER, "X-ClickHouse-Key": CH_PASS},
    )
    with urllib.request.urlopen(req, timeout=25) as resp:
        return resp.read().decode("utf-8").strip()

def cmd_collect(args):
    rdir = os.path.join(BASE_OUT, f"round_{args.round}_{args.tag}")
    with open(os.path.join(rdir, "meta.json")) as f:
        meta = json.load(f)

    all_done = True
    for side in ("android", "ios"):
        arn = meta.get(f"{side}_run_arn") or ""
        if not arn:
            continue
        r = aws("get-run", "--arn", arn)["run"]
        dm = r.get("deviceMinutes", {})
        print(f"[{side}] status={r['status']} result={r['result']} metered={dm.get('metered')}m total={dm.get('total')}m stopped={r.get('stopped')}")
        if r["status"] != "COMPLETED":
            all_done = False
            continue
        sdir = os.path.join(rdir, side)
        os.makedirs(sdir, exist_ok=True)
        for cat in ("LOG", "FILE"):
            arts = aws("list-artifacts", "--arn", arn, "--type", cat).get("artifacts", [])
            for idx, a in enumerate(arts):
                ext = (a.get("extension") or "log").strip(".")
                if ext.lower() == "mp4":
                    continue
                fname = f"{cat}_{idx:02d}_{a['name'].replace(' ', '_')}.{ext}"
                fpath = os.path.join(sdir, fname)
                if not os.path.exists(fpath):
                    urllib.request.urlretrieve(a["url"], fpath)
                    # unzip Customer Artifacts if zip
                    if ext.lower() == "zip":
                        try:
                            with zipfile.ZipFile(fpath) as zf:
                                zf.extractall(os.path.join(sdir, f"extracted_{idx:02d}"))
                        except Exception:
                            pass

    # Verify zero active runs/sessions
    runs = aws("list-runs", "--arn", PROJECT_ARN).get("runs", [])
    active_runs = [r["name"] for r in runs if r.get("status") != "COMPLETED"]
    sess = aws("list-remote-access-sessions", "--arn", PROJECT_ARN).get("remoteAccessSessions", [])
    active_sess = [s["name"] for s in sess if s.get("status") != "COMPLETED"]
    print(f"\n[AWS RELEASE CHECK] active_runs={len(active_runs)} {active_runs} | active_remote_sessions={len(active_sess)}")

    if not all_done:
        print("[WAIT] Not all runs completed yet.")
        return

    # Parse logs
    def parse_side(side, marker):
        sdir = os.path.join(rdir, side)
        files = []
        for root, _, fns in os.walk(sdir):
            for fn in fns:
                if any(fn.endswith(x) for x in (".logcat", ".syslog", ".txt", ".log")):
                    files.append(os.path.join(root, fn))
        rows = []
        for fp in sorted(files):
            with open(fp, errors="replace") as f:
                for line in f:
                    if marker in line:
                        i = line.find("{")
                        if i >= 0:
                            raw = line[i:].strip().replace("\\134", "\\")
                            try:
                                rows.append(json.loads(raw))
                            except Exception:
                                pass
        seen = set()
        out = []
        for r in rows:
            k = (r.get("event"), r.get("ts_ms"), r.get("pid"))
            if k not in seen:
                seen.add(k)
                out.append(r)
        out.sort(key=lambda x: x.get("ts_ms", 0))
        boots = [r for r in out if r.get("event") != "heartbeat"]
        hbs = [r for r in out if r.get("event") == "heartbeat"]
        pids = sorted({r.get("pid") for r in out if r.get("pid")})
        active = [h for h in hbs if h.get("actual_eps", 0) > 0]
        def st(arr, k):
            v = [h[k] for h in arr if k in h and isinstance(h[k], (int, float))]
            return f"med={statistics.median(v):.2f} max={max(v):.2f}" if v else "N/A"
        print(f"\n=== {side.upper()} LOG FORENSICS (files={len(files)}) ===")
        print(f"  distinct PIDs (boots): {len(pids)} -> {pids}")
        print(f"  boot/drain events: {len(boots)} | heartbeats: {len(hbs)} (active={len(active)})")
        for b in boots:
            print(f"    BOOT: ev={b.get('event')} pid={b.get('pid')} mode={b.get('mode')} ep={b.get('active_ep')}")
        if active:
            print(f"  Core track(): eps[{st(active,'actual_eps')}] p50[{st(active,'p50_us')}us] p95[{st(active,'p95_us')}us] p99[{st(active,'p99_us')}us]")
            print(f"  Realtime    : rt_p50[{st(active,'rt_p50_us')}us] rt_p99[{st(active,'rt_p99_us')}us] rt_max[{st(active,'rt_max_us')}us]")
            print(f"  CPU/RTT/Dir : cpu[{st(active,'cpu_1core_pct')}%] rtt[{st(active,'last_rtt_ms')}ms] dir[{st(active,'dir_bytes')}B]")
        if hbs:
            print(f"  Mem/Thermal : pss[{st(hbs,'pss_kb')}KB] phys[{st(hbs,'phys_kb')}KB] rss[{st(hbs,'rss_kb')}KB] temp[{st(hbs,'bat_temp_c')}C] thermal={dict(Counter(h.get('thermal') for h in hbs if 'thermal' in h))}")
            # per-boot final heartbeat
            by_pid = {}
            for h in hbs:
                by_pid[h.get("pid")] = h
            for pid, lh in by_pid.items():
                print(f"    PID {pid} last HB: mode={lh.get('mode')} trk={lh.get('tracked_ok')} seq={lh.get('max_seq')} bok={lh.get('batches_ok')} berr={lh.get('batches_err')} fo={lh.get('failovers')} >16ms={lh.get('over_16ms')} rt_enq={lh.get('rt_enqueued')} rt_drn={lh.get('rt_drained')} rt_drp={lh.get('rt_dropped')} rt>1ms={lh.get('rt_over_1ms')} ep={lh.get('active_ep')}")
        # Crash / ANR / Jetsam check
        crashes = []
        cre = re.compile(r"FATAL EXCEPTION|ANR in com\.zerotrack|OutOfMemoryError|EXC_BAD_ACCESS|SIGSEGV|SIGABRT|jetsam.*ZeroTrack|watchdog.*ZeroTrack", re.I)
        for fp in files:
            with open(fp, errors="replace") as f:
                for line in f:
                    if cre.search(line) and "ZT_SMOKE" not in line:
                        crashes.append(line.strip()[:200])
        print(f"  Crash/ANR/OOM/Jetsam hits: {len(crashes)}")
        for c in crashes[:10]:
            print("    !", c)

    parse_side("android", "ZT_SMOKE")
    parse_side("ios", "[ZT_SMOKE]")

    # ClickHouse reconciliation on JP & US2
    uids = f"('{meta['android_user_id']}', '{meta['ios_user_id']}')"
    sql_health = f"""
    SELECT user_id, boot_id_hex, health_status, unique_batches, client_max_seq,
           server_received_events, client_pending_total, client_explicit_dropped, unexplained_delta
    FROM zerotrack.v_user_upload_health
    WHERE user_id IN {uids}
    ORDER BY user_id, first_upload_at_ms
    FORMAT TSVWithNames
    """
    sql_prio = f"""
    SELECT user_id, priority, count() AS rows
    FROM zerotrack.zt_events FINAL
    WHERE app_id='zerotrack-ha' AND received_date >= today() - 1 AND user_id IN {uids}
    GROUP BY user_id, priority
    ORDER BY user_id, priority
    FORMAT TSVWithNames
    """
    sql_drops = f"""
    SELECT user_id, count() AS summary_rows,
           sum(JSONExtractUInt(payload,'dropped_ring_full')) AS ring_full,
           sum(JSONExtractUInt(payload,'dropped_oversize')) AS oversize,
           sum(JSONExtractUInt(payload,'dropped_contended')) AS contended,
           sum(JSONExtractUInt(payload,'dropped_rate_limited')) AS rate_lim,
           sum(JSONExtractUInt(payload,'dropped_store_err')) AS store_err,
           max(JSONExtractUInt(payload,'ring_high_watermark')) AS max_wm
    FROM (
      SELECT DISTINCT user_id, boot_id, event_seq, payload
      FROM zerotrack.zt_events
      WHERE app_id='zerotrack-ha' AND received_date >= today() - 1
        AND user_id IN {uids} AND table_name='_zt_realtime_drop_summary'
    )
    GROUP BY user_id ORDER BY user_id FORMAT TSVWithNames
    """
    for cname, host in [("JP", JP_HOST), ("US2", US2_HOST)]:
        print(f"\n=== CLICKHOUSE {cname} ({host}) ===")
        try:
            print("-- v_user_upload_health (per-boot) --")
            print(ch_post(host, sql_health))
            print("-- zt_events FINAL by priority --")
            print(ch_post(host, sql_prio))
            if cname == "JP":
                print("-- _zt_realtime_drop_summary --")
                print(ch_post(host, sql_drops))
        except Exception as e:
            print(f"  [WARN] {cname} query error: {e}")

if __name__ == "__main__":
    p = argparse.ArgumentParser()
    sub = p.add_subparsers(dest="cmd", required=True)
    pl = sub.add_parser("launch")
    pl.add_argument("--round", type=int, required=True)
    pl.add_argument("--tag", required=True)
    pl.add_argument("--android-arn", default="")
    pl.add_argument("--ios-arn", default="")
    pc = sub.add_parser("collect")
    pc.add_argument("--round", type=int, required=True)
    pc.add_argument("--tag", required=True)
    a = p.parse_args()
    if a.cmd == "launch":
        cmd_launch(a)
    else:
        cmd_collect(a)
