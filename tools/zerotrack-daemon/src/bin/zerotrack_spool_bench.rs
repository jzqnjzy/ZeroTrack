use std::env;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use zerotrack_spool::{
    now_utc_ms, probe_daemon_ready, zerotrack_fmt, DurabilityMode, Priority, RealtimeConfig,
    RealtimePushStatus, SpoolConfig, ZeroTrackSpool,
};

fn percentile_ns(sorted: &[u64], pct: f64) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let idx = (((sorted.len() - 1) as f64) * pct).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = env::args().collect();
    let get_arg = |flag: &str, default: &str| -> String {
        args.windows(2)
            .find(|w| w[0] == flag)
            .map(|w| w[1].clone())
            .unwrap_or_else(|| default.to_string())
    };
    let has_flag = |flag: &str| args.iter().any(|a| a == flag);

    let root_dir = PathBuf::from(get_arg("--root", "/tmp/zt_srv_test_spool"));
    let service = get_arg("--service", "zero-rtc-server");
    let app_id = get_arg("--app-id", "zerotrack-ha");
    let process_tag = get_arg("--tag", "sfu0");
    let user_id = get_arg("--user-id", "linux_srv_test");
    let endpoint = get_arg("--endpoint", "http://127.0.0.1:18900/v1/ingest");
    let fallback = get_arg("--fallback", "");
    let launcher_bin = PathBuf::from(get_arg(
        "--launcher-bin",
        "/tmp/zt_srv_bin/zerotrack-launcher",
    ));
    let daemon_bin = PathBuf::from(get_arg("--daemon-bin", "/tmp/zt_srv_bin/zerotrack-daemon"));
    let mode = get_arg("--mode", "bench");
    let core_threads: usize = get_arg("--core-threads", "4").parse().unwrap_or(4);
    let rt_threads: usize = get_arg("--rt-threads", "4").parse().unwrap_or(4);
    let events_per_thread: usize = get_arg("--events-per-thread", "10000")
        .parse()
        .unwrap_or(10000);
    let duration_secs: u64 = get_arg("--duration-secs", "0").parse().unwrap_or(0);
    let target_eps: u64 = get_arg("--target-eps", "0").parse().unwrap_or(0);
    let payload_extra_bytes: usize = get_arg("--payload-bytes", "0").parse().unwrap_or(0);
    let key_id: u16 = get_arg("--key-id", "1").parse().unwrap_or(1);
    let segment_max_bytes: usize = get_arg("--segment-max-bytes", "262144")
        .parse()
        .unwrap_or(256 * 1024);
    let seal_interval_ms: u64 = get_arg("--seal-interval-ms", "100")
        .parse()
        .unwrap_or(100);
    let drop_summary_interval_ms: u64 = get_arg("--drop-summary-ms", "5000")
        .parse()
        .unwrap_or(5000);
    let auto_spawn = has_flag("--auto-spawn");
    let durable = has_flag("--durable");

    let mut default_endpoints = vec![endpoint];
    if !fallback.is_empty() {
        default_endpoints.push(fallback);
    }

    let spool = Arc::new(ZeroTrackSpool::init(SpoolConfig {
        root_dir,
        service,
        app_id,
        process_tag,
        key_id,
        default_endpoints,
        durability: if durable {
            DurabilityMode::Durable
        } else {
            DurabilityMode::Standard
        },
        segment_max_bytes,
        seal_interval_ms,
        realtime: RealtimeConfig {
            enabled: rt_threads > 0 || mode == "rt_drop_and_guard",
            lane_count: 4,
            ring_slots_per_lane: 2048,
            max_payload_bytes: 2048,
            drain_batch_size: 256,
            drain_interval_ms: 5,
            drop_summary_interval_ms,
            ..Default::default()
        },
        auto_spawn_daemon: auto_spawn,
        launcher_bin_path: launcher_bin,
        daemon_bin_path: daemon_bin,
        auto_exit_idle_secs: 300,
        ..Default::default()
    })?);

    spool.install_panic_hook();
    let boot_hex: String = spool.boot_id().iter().map(|b| format!("{b:02x}")).collect();
    let inst_hex: String = spool
        .install_id()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    let ctrl_sock = spool.control_dir().join(".daemon.sock");
    let pong = probe_daemon_ready(&ctrl_sock, Duration::from_millis(500))
        .unwrap_or_else(|| "NONE".into());
    println!(
        "INIT pid={} boot_id={boot_hex} install_id={inst_hex} boot_dir={} daemon_probe=\"{pong}\"",
        std::process::id(),
        spool.boot_dir().display()
    );

    if mode == "panic_and_exit" {
        for i in 1..=50u32 {
            zerotrack_fmt!(
                spool,
                "pre_panic",
                &user_id,
                Priority::Normal,
                r#"{{"step":{i}}}"#
            )?;
        }
        // Regression #2a/#2b/#9a/#9b: trigger BOTH >2400B Chinese UTF-8 panic & >2200B ASCII panic!
        for pad in 0..2usize {
            let prefix = "x".repeat(pad);
            let big_zh = format!("{prefix}{}", "音视频卡顿诊断信息".repeat(120));
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
                panic!("{big_zh}");
            }));
        }
        let big_ascii = "A".repeat(2200);
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            panic!("{big_ascii}");
        }));

        // Immediately verify `.panic.emergency` is valid UTF-8 & valid closed JSON before exit!
        let panic_path = spool.boot_dir().join(".panic.emergency");
        let panic_raw = std::fs::read(&panic_path)?;
        let panic_txt = std::str::from_utf8(&panic_raw)
            .map_err(|e| format!("Issue #2a regression: invalid UTF-8 in .panic.emergency: {e}"))?;
        let mut valid_lines = 0usize;
        for line in panic_txt.lines().filter(|l| !l.trim().is_empty()) {
            let v: serde_json::Value = serde_json::from_str(line)
                .map_err(|e| format!("Issue #2b regression: invalid JSON in .panic.emergency: {e}"))?;
            if v.get("ts").and_then(|t| t.as_i64()).is_none() {
                return Err("Issue #9b regression: missing numeric ts in .panic.emergency".into());
            }
            valid_lines += 1;
        }
        if valid_lines < 3 {
            return Err(format!("expected >=3 valid panic lines, got {valid_lines}").into());
        }

        let rep = spool.flush_and_close(Duration::from_secs(3));
        println!(
            "PANIC_DONE boot_id={boot_hex} last_seq={} sealed={} panic_lines={valid_lines}",
            rep.last_event_seq, rep.sealed_segments
        );
        return Ok(());
    }

    if mode == "chunk_boundary_34k" {
        // Regression #8: write 24 x 34,000B events (each fills >50% of a 64 KiB chunk -> 1 event per chunk)
        // to exercise exact chunk reservation across nonce block boundaries.
        let mut rng: u64 = 0xCAFE_BABE_1234_5678 ^ (now_utc_ms() as u64);
        let mut payload = String::with_capacity(34_000);
        payload.push_str(r#"{"kind":"chunk_34k","d":""#);
        while payload.len() < 33_996 {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            payload.push((b'a' + (rng % 26) as u8) as char);
        }
        payload.push_str(r#""}"#);
        for _ in 0..24 {
            spool.track("srv_chunk34k", &user_id, payload.as_bytes(), Priority::Normal)?;
        }
        let rep = spool.flush_and_close(Duration::from_secs(5));
        println!(
            "CHUNK34K_DONE boot_id={boot_hex} last_seq={} sealed={}",
            rep.last_event_seq, rep.sealed_segments
        );
        return Ok(());
    }

    if mode == "rt_drop_and_guard" {
        // Regression #5: public API MUST reject reserved `_zt_*` table names!
        if spool.register_table("_zt_smoke_forbidden").is_ok() {
            return Err("Issue #5 regression: register_table accepted _zt_*".into());
        }
        if spool
            .track("_zt_smoke_forbidden", &user_id, b"{}", Priority::Normal)
            .is_ok()
        {
            return Err("Issue #5 regression: track accepted _zt_*".into());
        }
        // Regression #3: trigger 5 DroppedInvalidArg on RT channel and ensure drop summary emits!
        let tid = spool.register_table("rtc_qos_drop_test")?;
        let rt = spool
            .realtime_handle()
            .ok_or("rt_handle must be enabled in rt_drop_and_guard mode")?;
        let bad_uid = "x".repeat(200);
        for _ in 0..5 {
            let st = rt.track_id(tid, &bad_uid, b"{}", now_utc_ms(), 0);
            if st != RealtimePushStatus::DroppedInvalidArg {
                return Err(format!("expected DroppedInvalidArg, got {st:?}").into());
            }
        }
        // Also write 1 normal event with cycle user_id so boot appears in user-health under `user_id`
        spool.track("srv_guard_ok", &user_id, r#"{"guard":"ok"}"#.as_bytes(), Priority::Normal)?;
        thread::sleep(Duration::from_millis(drop_summary_interval_ms.min(500) + 120));
        let stats = spool.realtime_stats();
        let rep = spool.flush_and_close(Duration::from_secs(3));
        println!(
            "RT_GUARD_DONE boot_id={boot_hex} last_seq={} invalid_arg_drops={} sealed={}",
            rep.last_event_seq, stats.dropped_invalid_arg, rep.sealed_segments
        );
        return Ok(());
    }

    if mode == "multi_seg_413_critical" {
        // Regression #10: produce 4 separate ~1,100B incompressible Critical segments so a combined
        // envelope exceeds a tight proxy cap (e.g. 2,500B), forcing 413 shrink-before-split!
        for seg_idx in 0..4u64 {
            let mut seed: u64 = 0x517C_C1B7_2722_0A95 ^ (seg_idx.wrapping_mul(0x9E37_79B9_7F4A_7C15)) ^ (now_utc_ms() as u64);
            let mut s = String::with_capacity(1050);
            for _ in 0..1050 {
                seed ^= seed << 13;
                seed ^= seed >> 7;
                seed ^= seed << 17;
                let mut ch = (b'#' + (seed % 88) as u8) as char;
                if ch == '"' || ch == '\\' {
                    ch = 'Z';
                }
                s.push(ch);
            }
            let payload = format!(r#"{{"seg":{seg_idx},"d":"{s}"}}"#);
            spool.track("srv_crit_413", &user_id, payload.as_bytes(), Priority::Critical)?;
            spool.flush()?;
        }
        let rep = spool.flush_and_close(Duration::from_secs(3));
        println!(
            "CRIT413_DONE boot_id={boot_hex} last_seq={} sealed={}",
            rep.last_event_seq, rep.sealed_segments
        );
        return Ok(());
    }

    if mode == "sigkill_target" {
        let mut i = 0u64;
        loop {
            i += 1;
            let prio = if i % 100 == 0 {
                Priority::Critical
            } else {
                Priority::Normal
            };
            let seq = zerotrack_fmt!(
                spool,
                "sigkill_ev",
                &user_id,
                prio,
                r#"{{"n":{i},"msg":"sigkill_live_payload_0123456789"}}"#
            )?;
            if i == 200 || i % 2000 == 0 {
                println!("SIGKILL_PROGRESS n={i} last_ok_seq={seq}");
            }
            if i % 50 == 0 {
                thread::sleep(Duration::from_millis(2));
            }
        }
    }

    let qos_tid = spool.register_table("rtc_qos_snapshots")?;
    let rt_handle = spool.realtime_handle();
    let core_ok = Arc::new(AtomicU64::new(0));
    let core_err = Arc::new(AtomicU64::new(0));
    let rt_enq = Arc::new(AtomicU64::new(0));
    let rt_drop = Arc::new(AtomicU64::new(0));
    let pad_str = Arc::new("p".repeat(payload_extra_bytes.min(16_384)));

    let total_workers = (core_threads + rt_threads).max(1) as u64;
    let per_thread_eps = if target_eps > 0 {
        (target_eps / total_workers).max(1)
    } else {
        0
    };

    let t0 = Instant::now();
    let deadline = if duration_secs > 0 {
        Some(t0 + Duration::from_secs(duration_secs))
    } else {
        None
    };
    let mut handles = Vec::new();

    for tid in 0..core_threads {
        let sp = Arc::clone(&spool);
        let uid = user_id.clone();
        let ok_cnt = Arc::clone(&core_ok);
        let err_cnt = Arc::clone(&core_err);
        let pad = Arc::clone(&pad_str);
        handles.push(thread::spawn(move || {
            let mut lats = Vec::with_capacity(events_per_thread.min(200_000));
            let mut i = 0usize;
            let mut win_start = Instant::now();
            let mut win_sent = 0u64;
            loop {
                if let Some(dl) = deadline {
                    if Instant::now() >= dl {
                        break;
                    }
                } else if i >= events_per_thread {
                    break;
                }
                let prio = if i % 500 == 0 {
                    Priority::Critical
                } else if i % 50 == 0 {
                    Priority::Urgent
                } else {
                    Priority::Normal
                };
                let s0 = Instant::now();
                let res = zerotrack_fmt!(
                    sp,
                    "srv_core_ev",
                    &uid,
                    prio,
                    r#"{{"t":{tid},"i":{i},"room":"room_{}","msg":"zerotrack_linux_server_bench_payload","pad":"{}"}}"#,
                    i % 64,
                    pad.as_str()
                );
                if res.is_ok() {
                    ok_cnt.fetch_add(1, Ordering::Relaxed);
                } else {
                    err_cnt.fetch_add(1, Ordering::Relaxed);
                }
                if lats.len() < 200_000 {
                    lats.push(s0.elapsed().as_nanos() as u64);
                }
                i += 1;
                if per_thread_eps > 0 {
                    win_sent += 1;
                    let target_us = (win_sent * 1_000_000) / per_thread_eps;
                    let elapsed_us = win_start.elapsed().as_micros() as u64;
                    if target_us > elapsed_us + 2_000 {
                        thread::sleep(Duration::from_micros(target_us - elapsed_us));
                    }
                    if win_start.elapsed() >= Duration::from_secs(1) {
                        win_start = Instant::now();
                        win_sent = 0;
                    }
                }
            }
            (true, lats)
        }));
    }

    if let Some(rth) = rt_handle {
        for tid in 0..rt_threads {
            let rh = rth.clone();
            let uid = user_id.clone();
            let enq = Arc::clone(&rt_enq);
            let drp = Arc::clone(&rt_drop);
            handles.push(thread::spawn(move || {
                let mut lats = Vec::with_capacity(events_per_thread.min(200_000));
                let mut i = 0usize;
                let mut win_start = Instant::now();
                let mut win_sent = 0u64;
                loop {
                    if let Some(dl) = deadline {
                        if Instant::now() >= dl {
                            break;
                        }
                    } else if i >= events_per_thread {
                        break;
                    }
                    let base_ts = now_utc_ms();
                    let payload = format!(
                        r#"{{"room":"room_{}","rtt_ms":{},"up_loss":0,"fps":60,"t":{tid},"i":{i}}}"#,
                        i % 64,
                        18 + (i % 25)
                    );
                    let s0 = Instant::now();
                    let st = rh.track_id(qos_tid, &uid, payload.as_bytes(), base_ts, tid);
                    if lats.len() < 200_000 {
                        lats.push(s0.elapsed().as_nanos() as u64);
                    }
                    if st == RealtimePushStatus::Enqueued {
                        enq.fetch_add(1, Ordering::Relaxed);
                    } else {
                        drp.fetch_add(1, Ordering::Relaxed);
                    }
                    i += 1;
                    if per_thread_eps > 0 {
                        win_sent += 1;
                        let target_us = (win_sent * 1_000_000) / per_thread_eps;
                        let elapsed_us = win_start.elapsed().as_micros() as u64;
                        if target_us > elapsed_us + 2_000 {
                            thread::sleep(Duration::from_micros(target_us - elapsed_us));
                        }
                        if win_start.elapsed() >= Duration::from_secs(1) {
                            win_start = Instant::now();
                            win_sent = 0;
                        }
                    } else if i % 64 == 0 {
                        thread::sleep(Duration::from_millis(1));
                    }
                }
                (false, lats)
            }));
        }
    }

    let mut core_lats = Vec::new();
    let mut rt_lats = Vec::new();
    for h in handles {
        let (is_core, mut v) = h.join().expect("thread join");
        if is_core {
            core_lats.append(&mut v);
        } else {
            rt_lats.append(&mut v);
        }
    }
    let write_sec = t0.elapsed().as_secs_f64();
    let close_rep = spool.flush_and_close(Duration::from_secs(5));
    let rt_stats = spool.realtime_stats();

    core_lats.sort_unstable();
    rt_lats.sort_unstable();

    let total_committed = close_rep.last_event_seq;
    println!(
        "BENCH_DONE boot_id={boot_hex} elapsed_s={:.3} committed_seq={total_committed} eps={:.0} \
         core_ok={} core_err={} core_p50_us={:.2} core_p99_us={:.2} core_p999_us={:.2} \
         rt_enq={} rt_committed={} rt_drop={} rt_p50_ns={} rt_p99_ns={} rt_p999_ns={} \
         close_ms={} close_ok={}",
        write_sec,
        total_committed as f64 / write_sec.max(0.001),
        core_ok.load(Ordering::Relaxed),
        core_err.load(Ordering::Relaxed),
        percentile_ns(&core_lats, 0.50) as f64 / 1000.0,
        percentile_ns(&core_lats, 0.99) as f64 / 1000.0,
        percentile_ns(&core_lats, 0.999) as f64 / 1000.0,
        rt_enq.load(Ordering::Relaxed),
        rt_stats.drained_committed,
        rt_drop.load(Ordering::Relaxed),
        percentile_ns(&rt_lats, 0.50),
        percentile_ns(&rt_lats, 0.99),
        percentile_ns(&rt_lats, 0.999),
        close_rep.elapsed_ms,
        close_rep.completed_within_timeout
    );
    Ok(())
}
