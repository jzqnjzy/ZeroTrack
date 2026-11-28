use std::fs::{self, OpenOptions};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream, ToSocketAddrs};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde_json::Value;
use zerotrack_core::*;
use zerotrack_proto::Priority;
use zerotrack_store_mmap::StoreConfig;

#[derive(Debug, Clone, Default)]
struct ProcMetrics {
    utime_ticks: u64,
    stime_ticks: u64,
    rss_kb: u64,
    pss_kb: u64,
    private_dirty_kb: u64,
    wchar_bytes: u64,
    write_bytes: u64,
}

fn now_epoch_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn clk_tck() -> f64 {
    #[cfg(unix)]
    unsafe {
        let v = libc::sysconf(libc::_SC_CLK_TCK);
        if v > 0 {
            return v as f64;
        }
    }
    100.0
}

fn read_proc_metrics() -> ProcMetrics {
    let mut m = ProcMetrics::default();
    if let Ok(stat) = fs::read_to_string("/proc/self/stat") {
        if let Some(rparen) = stat.rfind(')') {
            let parts: Vec<&str> = stat[rparen + 1..].split_whitespace().collect();
            if parts.len() > 12 {
                m.utime_ticks = parts[11].parse().unwrap_or(0);
                m.stime_ticks = parts[12].parse().unwrap_or(0);
            }
        }
    }
    if let Ok(smaps) = fs::read_to_string("/proc/self/smaps_rollup") {
        for line in smaps.lines() {
            if let Some(v) = line.strip_prefix("Rss:").and_then(|s| s.split_whitespace().next()).and_then(|s| s.parse().ok()) {
                m.rss_kb = v;
            } else if let Some(v) = line.strip_prefix("Pss:").and_then(|s| s.split_whitespace().next()).and_then(|s| s.parse().ok()) {
                m.pss_kb = v;
            } else if let Some(v) = line.strip_prefix("Private_Dirty:").and_then(|s| s.split_whitespace().next()).and_then(|s| s.parse().ok()) {
                m.private_dirty_kb = v;
            }
        }
    }
    if let Ok(io_txt) = fs::read_to_string("/proc/self/io") {
        for line in io_txt.lines() {
            if let Some(v) = line.strip_prefix("wchar:").and_then(|s| s.trim().parse().ok()) {
                m.wchar_bytes = v;
            } else if let Some(v) = line.strip_prefix("write_bytes:").and_then(|s| s.trim().parse().ok()) {
                m.write_bytes = v;
            }
        }
    }
    m
}

fn dir_size_bytes(path: &Path) -> u64 {
    let mut total = 0u64;
    if let Ok(rd) = fs::read_dir(path) {
        for entry in rd.flatten() {
            let p = entry.path();
            if p.is_dir() {
                total = total.saturating_add(dir_size_bytes(&p));
            } else if let Ok(md) = entry.metadata() {
                total = total.saturating_add(md.len());
            }
        }
    }
    total
}

fn parse_http_url(url: &str) -> Result<(String, u16, String), String> {
    let stripped = url
        .strip_prefix("http://")
        .ok_or_else(|| format!("only http:// supported: {url}"))?;
    let (host_port, path) = match stripped.find('/') {
        Some(idx) => (&stripped[..idx], stripped[idx..].to_string()),
        None => (stripped, "/".to_string()),
    };
    let (host, port) = match host_port.rsplit_once(':') {
        Some((h, p)) => (h.to_string(), p.parse::<u16>().map_err(|e| e.to_string())?),
        None => (host_port.to_string(), 80u16),
    };
    Ok((host, port, path))
}

fn http_post_envelope(
    url: &str,
    body: &[u8],
    timeout_ms: u32,
) -> Result<(u16, Option<u64>, Vec<u8>), String> {
    let (host, port, path) = parse_http_url(url)?;
    let addr_str = format!("{host}:{port}");
    let sock_addr: SocketAddr = addr_str
        .to_socket_addrs()
        .map_err(|e| format!("resolve {addr_str}: {e}"))?
        .next()
        .ok_or_else(|| format!("no addr for {addr_str}"))?;

    let connect_timeout = Duration::from_millis((timeout_ms as u64).clamp(2_000, 5_000));
    let io_timeout = Duration::from_millis((timeout_ms as u64).clamp(4_000, 15_000));

    let mut stream =
        TcpStream::connect_timeout(&sock_addr, connect_timeout).map_err(|e| format!("connect {addr_str}: {e}"))?;
    let _ = stream.set_read_timeout(Some(io_timeout));
    let _ = stream.set_write_timeout(Some(io_timeout));

    let header = format!(
        "POST {path} HTTP/1.1\r\nHost: {host}:{port}\r\nConnection: close\r\nContent-Type: application/vnd.zerotrack.envelope+octet-stream\r\nContent-Length: {}\r\n\r\n",
        body.len()
    );
    stream.write_all(header.as_bytes()).map_err(|e| e.to_string())?;
    stream.write_all(body).map_err(|e| e.to_string())?;
    stream.flush().map_err(|e| e.to_string())?;

    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).map_err(|e| e.to_string())?;
    let header_end = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or_else(|| "malformed HTTP response".to_string())?;
    let header_str = String::from_utf8_lossy(&raw[..header_end]);
    let status: u16 = header_str
        .lines()
        .next()
        .unwrap_or("")
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| "bad HTTP status".to_string())?;

    let retry_after_ms = header_str.lines().find_map(|l| {
        let (k, v) = l.split_once(':')?;
        if k.trim().eq_ignore_ascii_case("retry-after") {
            let secs = v.trim().parse::<u64>().ok()?;
            Some(secs.min(600).saturating_mul(1000))
        } else {
            None
        }
    });

    let body_raw = &raw[header_end + 4..];
    let is_chunked = header_str
        .lines()
        .any(|l| l.to_ascii_lowercase().starts_with("transfer-encoding:") && l.to_ascii_lowercase().contains("chunked"));
    let body_out = if is_chunked {
        decode_chunked(body_raw)?
    } else {
        body_raw.to_vec()
    };
    Ok((status, retry_after_ms, body_out))
}

fn decode_chunked(mut data: &[u8]) -> Result<Vec<u8>, String> {
    let mut out = Vec::new();
    loop {
        let Some(pos) = data.windows(2).position(|w| w == b"\r\n") else {
            break;
        };
        let len_str = std::str::from_utf8(&data[..pos]).map_err(|e| e.to_string())?.trim();
        let len_hex = len_str.split(';').next().unwrap_or(len_str);
        let chunk_len = usize::from_str_radix(len_hex, 16).map_err(|e| e.to_string())?;
        data = &data[pos + 2..];
        if chunk_len == 0 {
            break;
        }
        if data.len() < chunk_len {
            return Err("truncated chunk".into());
        }
        out.extend_from_slice(&data[..chunk_len]);
        data = &data[chunk_len..];
        if data.starts_with(b"\r\n") {
            data = &data[2..];
        }
    }
    Ok(out)
}

fn hex_decode_32(s: &str) -> Result<[u8; 32], String> {
    if s.len() != 64 {
        return Err(format!("expected 64 hex chars, got {}", s.len()));
    }
    let mut out = [0u8; 32];
    for i in 0..32 {
        out[i] = u8::from_str_radix(&s[i * 2..i * 2 + 2], 16).map_err(|e| e.to_string())?;
    }
    Ok(out)
}

fn make_payload(seed: usize, target_len: usize) -> Vec<u8> {
    let prefix = format!(
        "{{\"soak\":\"android_24h\",\"k\":{},\"scene\":\"feed_im_pay\",\"v\":\"",
        seed
    );
    let mut out = Vec::with_capacity(target_len.max(prefix.len() + 2));
    out.extend_from_slice(prefix.as_bytes());
    let dict = b"abcdefghijklmnopqrstuvwxyz0123456789_-:,./";
    let mut x = (seed as u64).wrapping_mul(6364136223846793005).wrapping_add(1);
    while out.len() + 2 < target_len {
        x = x.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        if (x & 7) == 0 && out.len() + 14 < target_len {
            out.extend_from_slice(b"evt_payload_");
        } else {
            out.push(dict[((x >> 32) as usize) % dict.len()]);
        }
    }
    out.extend_from_slice(b"\"}");
    out
}

fn percentile_us(sorted_ns: &[u64], pct: f64) -> f64 {
    if sorted_ns.is_empty() {
        return 0.0;
    }
    let idx = ((sorted_ns.len() as f64 - 1.0) * pct / 100.0).round() as usize;
    sorted_ns[idx.min(sorted_ns.len() - 1)] as f64 / 1000.0
}

fn append_jsonl(path: &Path, line: &str) {
    if let Ok(mut f) = OpenOptions::new().create(true).append(true).open(path) {
        let _ = writeln!(f, "{line}");
    }
}

/// Args:
///   --data-dir <path>
///   --metrics-log <path>
///   --app-id <id>
///   --user-id <uid>
///   --primary <url>
///   --fallback <url>
///   --duration-secs <u64>       (0 = run until killed or --drain-only)
///   --mode <normal|burst|offline_cycle|bg_cycle|drain_only>
///   --threads <usize>
///   --base-rate <u64>           (events/sec across all threads)
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    let get_arg = |flag: &str, default: &str| -> String {
        args.windows(2)
            .find(|w| w[0] == flag)
            .map(|w| w[1].clone())
            .unwrap_or_else(|| default.to_string())
    };

    let data_dir = PathBuf::from(get_arg("--data-dir", "/data/local/tmp/zt_soak_store"));
    let metrics_log = PathBuf::from(get_arg("--metrics-log", "/data/local/tmp/zt_soak_metrics.jsonl"));
    let app_id = get_arg("--app-id", "zerotrack-ha");
    let user_id = get_arg("--user-id", "mate20_soak_u1");
    let primary = get_arg("--primary", "http://127.0.0.1:18900/v1/ingest");
    let fallback = get_arg("--fallback", "http://127.0.0.1:18901/v1/ingest");
    let duration_secs: u64 = get_arg("--duration-secs", "30").parse().unwrap_or(30);
    let mode = get_arg("--mode", "normal");
    let threads: usize = get_arg("--threads", "4").parse().unwrap_or(4).max(1);
    let base_rate: u64 = get_arg("--base-rate", "800").parse().unwrap_or(800).max(10);

    let mut store_cfg = StoreConfig::new(data_dir.clone(), &app_id, vec![0x42u8; 32]);
    store_cfg.max_disk_bytes = 32 * 1024 * 1024; // 32 MiB hard quota
    store_cfg.target_chunk_raw_bytes = 32 * 1024;
    store_cfg.data_capacity = 512 * 1024;

    let rt_cfg = RuntimeConfig {
        max_envelope_bytes: 256 * 1024,
        max_disk_bytes: 32 * 1024 * 1024,
        critical_debounce_ms: 200,
        urgent_interval_ms: 2_000,
        normal_interval_ms: 8_000,
        ..Default::default()
    };

    let rt_channel_cfg = RealtimeConfig {
        enabled: true,
        ring_slots: 1024,
        max_payload_bytes: 4096,
        lane_count: 1,
        prefault_pages: true,
        ..RealtimeConfig::default()
    };

    let core = Arc::new(ZeroTrackCore::open_with_realtime(
        CoreConfig {
            store: store_cfg,
            endpoint_url: primary.clone(),
            fallback_endpoints: vec![fallback.clone()],
            config_verify_pub_key: None,
            initial_runtime_config: rt_cfg,
        },
        rt_channel_cfg,
    )?);
    core.set_user_id(&user_id);
    let rt_table_id = core.register_realtime_table("linux_rtc_qos")?;
    let rt_producer = core.acquire_realtime_producer();

    let boot_hex: String = core.boot_id().iter().map(|b| format!("{b:02x}")).collect();
    let install_hex: String = core.install_id().iter().map(|b| format!("{b:02x}")).collect();
    let pid = std::process::id();

    let stop_writers = Arc::new(AtomicBool::new(false));
    let stop_uploader = Arc::new(AtomicBool::new(false));
    let simulated_offline = Arc::new(AtomicBool::new(false));

    let tracked_ok = Arc::new(AtomicU64::new(0));
    let raw_bytes = Arc::new(AtomicU64::new(0));
    let max_seq_seen = Arc::new(AtomicU64::new(0));
    let batches_ok = Arc::new(AtomicU64::new(0));
    let batches_err = Arc::new(AtomicU64::new(0));
    let duplicate_replays = Arc::new(AtomicU64::new(0));
    let wire_bytes = Arc::new(AtomicU64::new(0));
    let failovers = Arc::new(AtomicU64::new(0));
    let over_16ms = Arc::new(AtomicU64::new(0));
    let lat_window: Arc<Mutex<Vec<u64>>> = Arc::new(Mutex::new(Vec::with_capacity(4096)));
    let rt_over_1ms = Arc::new(AtomicU64::new(0));
    let rt_lat_window: Arc<Mutex<Vec<u64>>> = Arc::new(Mutex::new(Vec::with_capacity(4096)));

    // Record boot start immediately so supervisor knows every boot_id even if killed with SIGKILL!
    append_jsonl(
        &metrics_log,
        &serde_json::json!({
            "event": "boot_start",
            "ts_ms": now_epoch_ms(),
            "pid": pid,
            "mode": mode,
            "install_id": install_hex,
            "boot_id": boot_hex,
            "user_id": user_id,
            "primary": primary,
            "fallback": fallback,
        })
        .to_string(),
    );

    // 1. Background Pull-Only Coordinator + 4-Worker Concurrent HTTP Pool (real WAN HTTP + failover + replay)
    let up_core = Arc::clone(&core);
    let up_stop = Arc::clone(&stop_uploader);
    let up_offline = Arc::clone(&simulated_offline);
    let up_bok = Arc::clone(&batches_ok);
    let up_berr = Arc::clone(&batches_err);
    let up_dup = Arc::clone(&duplicate_replays);
    let up_wire = Arc::clone(&wire_bytes);
    let up_fo = Arc::clone(&failovers);
    let init_ep = primary.clone();

    let uploader_handle = thread::spawn(move || {
        let wake_pair = Arc::new((Mutex::new(0u64), Condvar::new()));
        let drain_wake = Arc::clone(&wake_pair);
        up_core.set_wake_callback(Arc::new(move || {
            let (m, cv) = &*drain_wake;
            if let Ok(mut g) = m.lock() {
                *g = g.wrapping_add(1);
                cv.notify_all();
            }
        }));
        let (tx, rx) = std::sync::mpsc::sync_channel::<(UploadBatch, bool)>(8);
        let shared_rx = Arc::new(Mutex::new(rx));

        let mut workers = Vec::with_capacity(4);
        for _ in 0..4 {
            let w_rx = Arc::clone(&shared_rx);
            let w_core = Arc::clone(&up_core);
            let w_wake = Arc::clone(&wake_pair);
            let w_bok = Arc::clone(&up_bok);
            let w_berr = Arc::clone(&up_berr);
            let w_dup = Arc::clone(&up_dup);
            let w_wire = Arc::clone(&up_wire);
            workers.push(thread::spawn(move || {
                loop {
                    let item = {
                        let guard = w_rx.lock().unwrap();
                        guard.recv().ok()
                    };
                    let Some((batch, replay)) = item else {
                        break;
                    };
                    let reps = if replay { 2 } else { 1 };
                    for r in 0..reps {
                        let t0 = Instant::now();
                        match http_post_envelope(&batch.endpoint_url, &batch.body, batch.timeout_ms) {
                            Ok((200, _, resp_bytes)) => {
                                let lat = t0.elapsed().as_millis() as u32;
                                if let Ok(val) = serde_json::from_slice::<Value>(&resp_bytes) {
                                    if let Some(hex_s) = val["acked_batch_digest"].as_str() {
                                        if let Ok(dig) = hex_decode_32(hex_s) {
                                            if r + 1 == reps {
                                                let _ = w_core.report_outcome(
                                                    batch.lease_gen,
                                                    UploadOutcome::Committed {
                                                        acked_batch_digest: dig,
                                                        server_time_ms: val["server_ts"].as_i64(),
                                                        signed_config_raw: None,
                                                        latency_ms: lat,
                                                    },
                                                );
                                                w_bok.fetch_add(1, Ordering::Relaxed);
                                                w_wire.fetch_add(batch.body.len() as u64, Ordering::Relaxed);
                                            } else {
                                                w_dup.fetch_add(1, Ordering::Relaxed);
                                            }
                                            continue;
                                        }
                                    }
                                }
                                w_berr.fetch_add(1, Ordering::Relaxed);
                                let _ = w_core.report_outcome(
                                    batch.lease_gen,
                                    UploadOutcome::RetryableError {
                                        http_status: Some(200),
                                        error_code: Some("BAD_ACK".into()),
                                        retry_after_ms: None,
                                        latency_ms: lat,
                                    },
                                );
                                break;
                            }
                            Ok((413, _, _)) => {
                                w_berr.fetch_add(1, Ordering::Relaxed);
                                let _ = w_core.report_outcome(
                                    batch.lease_gen,
                                    UploadOutcome::PayloadTooLarge { failed_body_len: batch.body.len() },
                                );
                                break;
                            }
                            Ok((401 | 403, _, resp_bytes)) => {
                                w_berr.fetch_add(1, Ordering::Relaxed);
                                let code_str = serde_json::from_slice::<Value>(&resp_bytes)
                                    .ok()
                                    .and_then(|v| v["code"].as_str().map(str::to_string));
                                let _ = w_core.report_outcome(
                                    batch.lease_gen,
                                    UploadOutcome::AuthOrKeyExpired { error_code: code_str },
                                );
                                break;
                            }
                            Ok((code @ (400 | 422), _, resp_bytes)) => {
                                w_berr.fetch_add(1, Ordering::Relaxed);
                                let code_str = serde_json::from_slice::<Value>(&resp_bytes)
                                    .ok()
                                    .and_then(|v| v["code"].as_str().map(str::to_string));
                                if code_str.as_deref() == Some("SCHEMA_INVALID") {
                                    let _ = w_core.report_outcome(
                                        batch.lease_gen,
                                        UploadOutcome::SchemaInvalid {
                                            http_status: code,
                                            bad_segment_ids: Vec::new(),
                                        },
                                    );
                                } else {
                                    let _ = w_core.report_outcome(
                                        batch.lease_gen,
                                        UploadOutcome::RetryableError {
                                            http_status: Some(code),
                                            error_code: code_str,
                                            retry_after_ms: None,
                                            latency_ms: t0.elapsed().as_millis() as u32,
                                        },
                                    );
                                }
                                break;
                            }
                            Ok((code, retry_after_ms, _)) => {
                                w_berr.fetch_add(1, Ordering::Relaxed);
                                let _ = w_core.report_outcome(
                                    batch.lease_gen,
                                    UploadOutcome::RetryableError {
                                        http_status: Some(code),
                                        error_code: if code == 429 { Some("RATE_LIMITED".into()) } else { None },
                                        retry_after_ms,
                                        latency_ms: t0.elapsed().as_millis() as u32,
                                    },
                                );
                                break;
                            }
                            Err(_) => {
                                w_berr.fetch_add(1, Ordering::Relaxed);
                                let _ = w_core.report_outcome(
                                    batch.lease_gen,
                                    UploadOutcome::RetryableError {
                                        http_status: None,
                                        error_code: None,
                                        retry_after_ms: None,
                                        latency_ms: t0.elapsed().as_millis() as u32,
                                    },
                                );
                                break;
                            }
                        }
                    }
                    let (lk, cv) = &*w_wake;
                    if let Ok(mut g) = lk.lock() {
                        *g = g.wrapping_add(1);
                        cv.notify_all();
                    }
                }
            }));
        }

        let mut last_ep = init_ep;
        let mut batch_counter = 0u64;
        loop {
            if up_offline.load(Ordering::Relaxed) {
                thread::sleep(Duration::from_millis(100));
                continue;
            }
            let obs_gen = *wake_pair.0.lock().unwrap();
            match up_core.next_directive() {
                Ok(UploadDirective::Idle { .. }) => {
                    if up_stop.load(Ordering::Relaxed) && up_core.in_flight_count() == 0 {
                        break;
                    }
                    let (lk, cv) = &*wake_pair;
                    let g = lk.lock().unwrap();
                    if *g == obs_gen {
                        let _ = cv.wait_timeout(g, Duration::from_millis(50));
                    }
                }
                Ok(UploadDirective::Wait { delay_ms, .. }) => {
                    let sleep_ms = delay_ms.min(250);
                    let (lk, cv) = &*wake_pair;
                    let g = lk.lock().unwrap();
                    if *g == obs_gen {
                        let _ = cv.wait_timeout(g, Duration::from_millis(sleep_ms));
                    }
                }
                Ok(UploadDirective::RefreshAuth) => {
                    up_core.report_auth_refreshed(true);
                }
                Ok(UploadDirective::SendBatch { batch }) => {
                    if batch.endpoint_url != last_ep {
                        up_fo.fetch_add(1, Ordering::Relaxed);
                        last_ep = batch.endpoint_url.clone();
                    }
                    batch_counter += 1;
                    let replay = batch_counter % 25 == 0;
                    if tx.send((batch, replay)).is_err() {
                        break;
                    }
                }
                Err(_) => {
                    thread::sleep(Duration::from_millis(100));
                }
            }
        }
        drop(tx);
        for w in workers {
            let _ = w.join();
        }
    });

    // If drain_only mode: flush salvaged segments from previous kill -9 and drain completely to Idle!
    if mode == "drain_only" {
        core.flush();
        stop_uploader.store(true, Ordering::Relaxed);
        uploader_handle.join().expect("uploader panic");
        let pm = read_proc_metrics();
        append_jsonl(
            &metrics_log,
            &serde_json::json!({
                "event": "drain_done",
                "ts_ms": now_epoch_ms(),
                "pid": pid,
                "boot_id": boot_hex,
                "batches_ok": batches_ok.load(Ordering::Relaxed),
                "batches_err": batches_err.load(Ordering::Relaxed),
                "wire_bytes": wire_bytes.load(Ordering::Relaxed),
                "failovers": failovers.load(Ordering::Relaxed),
                "pss_kb": pm.pss_kb,
                "rss_kb": pm.rss_kb,
                "dir_bytes": dir_size_bytes(&data_dir),
            })
            .to_string(),
        );
        return Ok(());
    }

    // 2. Environment Chaos Thread (offline/online, background/foreground, low-power mode)
    let env_core = Arc::clone(&core);
    let env_stop = Arc::clone(&stop_writers);
    let env_offline = Arc::clone(&simulated_offline);
    let env_mode = mode.clone();
    let env_handle = thread::spawn(move || {
        let mut tick = 0u64;
        while !env_stop.load(Ordering::Relaxed) {
            thread::sleep(Duration::from_secs(2));
            tick += 1;
            match env_mode.as_str() {
                "offline_cycle" => {
                    // Alternate: 10s offline (accumulate locally), 12s WiFi online (burst catch-up)
                    let phase = tick % 11;
                    if phase < 5 {
                        env_offline.store(true, Ordering::Relaxed);
                        env_core.update_env(EnvState {
                            network: NetworkType::Offline,
                            lifecycle: AppLifecycle::Foreground,
                            low_power_mode: false,
                        });
                    } else {
                        env_offline.store(false, Ordering::Relaxed);
                        env_core.update_env(EnvState {
                            network: if phase % 2 == 0 { NetworkType::Wifi } else { NetworkType::CellularFast },
                            lifecycle: AppLifecycle::Foreground,
                            low_power_mode: false,
                        });
                    }
                }
                "bg_cycle" => {
                    // Alternate: Foreground -> Background + flush -> Low Power CellularSlow -> Foreground
                    match tick % 6 {
                        0 | 1 => env_core.update_env(EnvState {
                            network: NetworkType::Wifi,
                            lifecycle: AppLifecycle::Foreground,
                            low_power_mode: false,
                        }),
                        2 | 3 => {
                            env_core.update_env(EnvState {
                                network: NetworkType::CellularFast,
                                lifecycle: AppLifecycle::Background,
                                low_power_mode: true,
                            });
                            env_core.flush();
                        }
                        _ => env_core.update_env(EnvState {
                            network: NetworkType::CellularSlow,
                            lifecycle: AppLifecycle::Foreground,
                            low_power_mode: true,
                        }),
                    }
                }
                _ => {
                    // Normal / burst: occasional WiFi <-> 5G transition
                    if tick % 10 == 0 {
                        env_core.update_env(EnvState {
                            network: NetworkType::CellularFast,
                            lifecycle: AppLifecycle::Foreground,
                            low_power_mode: false,
                        });
                    } else if tick % 10 == 5 {
                        env_core.update_env(EnvState {
                            network: NetworkType::Wifi,
                            lifecycle: AppLifecycle::Foreground,
                            low_power_mode: false,
                        });
                    }
                }
            }
        }
        // Always restore online before final drain
        env_offline.store(false, Ordering::Relaxed);
        env_core.update_env(EnvState {
            network: NetworkType::Wifi,
            lifecycle: AppLifecycle::Foreground,
            low_power_mode: false,
        });
    });

    // 3. Multi-Threaded Writer Pool (realistic small + 4KiB + 20KiB direct-channel large payloads!)
    let pool_small: Arc<Vec<Vec<u8>>> = Arc::new((0..64).map(|i| make_payload(i, 256)).collect());
    let pool_med: Arc<Vec<Vec<u8>>> = Arc::new((0..16).map(|i| make_payload(1000 + i, 4 * 1024)).collect());
    let pool_big: Arc<Vec<Vec<u8>>> = Arc::new((0..4).map(|i| make_payload(9000 + i, 20 * 1024)).collect());

    let effective_rate = if mode == "burst" { base_rate.saturating_mul(4) } else { base_rate };
    let per_thread_rate = (effective_rate as f64 / threads as f64).max(5.0);

    let mut writer_handles = Vec::with_capacity(threads);
    for tid in 0..threads {
        let c = Arc::clone(&core);
        let sw = Arc::clone(&stop_writers);
        let ps = Arc::clone(&pool_small);
        let pm = Arc::clone(&pool_med);
        let pb = Arc::clone(&pool_big);
        let tok = Arc::clone(&tracked_ok);
        let rb = Arc::clone(&raw_bytes);
        let mseq = Arc::clone(&max_seq_seen);
        let o16 = Arc::clone(&over_16ms);
        let lats = Arc::clone(&lat_window);

        writer_handles.push(thread::spawn(move || {
            let t0 = Instant::now();
            let mut i = 0u64;
            while !sw.load(Ordering::Relaxed) {
                // Smooth rate pacing (with wave bursts every 10s)
                let target_ns = ((i as f64) * 1_000_000_000.0 / per_thread_rate) as u64;
                let elapsed_ns = t0.elapsed().as_nanos() as u64;
                if target_ns > elapsed_ns + 500_000 {
                    thread::sleep(Duration::from_nanos((target_ns - elapsed_ns).min(20_000_000)));
                }

                let idx = (i as usize).wrapping_add(tid);
                let (table, prio, payload) = if i % 500 == 0 {
                    // 20 KiB large-event direct channel!
                    ("crash_dump", Priority::Critical, &pb[idx % pb.len()])
                } else if i % 100 == 0 {
                    ("pay_critical", Priority::Critical, &ps[idx % ps.len()])
                } else if i % 40 == 0 {
                    ("perf_trace", Priority::Urgent, &pm[idx % pm.len()])
                } else if i % 5 == 0 {
                    ("im_msg", Priority::Urgent, &ps[idx % ps.len()])
                } else {
                    ("feed_view", Priority::Normal, &ps[idx % ps.len()])
                };

                let lt0 = Instant::now();
                if let Ok(seq) = c.track(table, payload, prio) {
                    let dt_ns = lt0.elapsed().as_nanos() as u64;
                    tok.fetch_add(1, Ordering::Relaxed);
                    rb.fetch_add(payload.len() as u64, Ordering::Relaxed);
                    mseq.fetch_max(seq, Ordering::Relaxed);
                    if dt_ns >= 16_600_000 {
                        o16.fetch_add(1, Ordering::Relaxed);
                    }
                    if i % 8 == 0 {
                        if let Ok(mut g) = lats.try_lock() {
                            if g.len() < 4096 {
                                g.push(dt_ns);
                            }
                        }
                    }
                }
                i += 1;
            }
        }));
    }

    // 3b. Dedicated v1.4 Wait-Free Realtime RTC Producer Thread (500 eps, Priority::BestEffort)
    let rt_writer_handle = if mode != "drain_only" {
        rt_producer.map(|rt_h| {
            let stop_rt = Arc::clone(&stop_writers);
            let rt_o1 = Arc::clone(&rt_over_1ms);
            let rt_lats = Arc::clone(&rt_lat_window);
            let rt_rb = Arc::clone(&raw_bytes);
            let rt_payloads = Arc::clone(&pool_small);
            thread::spawn(move || {
                let oversize = vec![b'Z'; 4097];
                let mut cnt = 0u64;
                while !stop_rt.load(Ordering::Relaxed) {
                    let tick0 = Instant::now();
                    let ts_ms = now_epoch_ms();
                    for _ in 0..25u32 {
                        cnt += 1;
                        let payload: &[u8] = if cnt % 5000 == 0 {
                            &oversize
                        } else {
                            &rt_payloads[(cnt as usize) % rt_payloads.len()]
                        };
                        let t0 = Instant::now();
                        let st = rt_h.try_push_id(rt_table_id, payload, ts_ms, 0);
                        let dt_ns = t0.elapsed().as_nanos() as u64;
                        if st == RealtimePushStatus::Enqueued {
                            rt_rb.fetch_add(payload.len() as u64, Ordering::Relaxed);
                        }
                        if dt_ns > 1_000_000 {
                            rt_o1.fetch_add(1, Ordering::Relaxed);
                        }
                        if cnt % 4 == 0 {
                            if let Ok(mut g) = rt_lats.try_lock() {
                                if g.len() < 4096 {
                                    g.push(dt_ns);
                                }
                            }
                        }
                    }
                    let el = tick0.elapsed();
                    if el < Duration::from_millis(50) {
                        thread::sleep(Duration::from_millis(50) - el);
                    }
                }
            })
        })
    } else {
        None
    };

    // 4. Periodic Telemetry Loop (logs every 10 seconds until duration_secs expires)
    let start = Instant::now();
    let mut prev_m = read_proc_metrics();
    let mut prev_t = Instant::now();

    loop {
        let elapsed = start.elapsed().as_secs();
        if duration_secs > 0 && elapsed >= duration_secs {
            break;
        }
        let step = if duration_secs > 0 {
            (duration_secs - elapsed).min(10)
        } else {
            10
        };
        thread::sleep(Duration::from_secs(step));

        let cur_m = read_proc_metrics();
        let dt_sec = prev_t.elapsed().as_secs_f64().max(0.001);
        let d_ticks = cur_m.utime_ticks.saturating_sub(prev_m.utime_ticks)
            + cur_m.stime_ticks.saturating_sub(prev_m.stime_ticks);
        let cpu_1core_pct = ((d_ticks as f64 / clk_tck()) / dt_sec) * 100.0;
        let d_write = cur_m.write_bytes.saturating_sub(prev_m.write_bytes);
        prev_m = cur_m.clone();
        prev_t = Instant::now();

        let (p50, p95, p99, max_us) = {
            let mut g = lat_window.lock().unwrap();
            g.sort_unstable();
            let res = (
                percentile_us(&g, 50.0),
                percentile_us(&g, 95.0),
                percentile_us(&g, 99.0),
                percentile_us(&g, 100.0),
            );
            g.clear();
            res
        };

        let (rt_p99, rt_max) = {
            let mut g = rt_lat_window.lock().unwrap();
            g.sort_unstable();
            let res = (percentile_us(&g, 99.0), percentile_us(&g, 100.0));
            g.clear();
            res
        };
        let rt_stats = core.realtime_stats();

        append_jsonl(
            &metrics_log,
            &serde_json::json!({
                "event": "heartbeat",
                "ts_ms": now_epoch_ms(),
                "pid": pid,
                "boot_id": boot_hex,
                "mode": mode,
                "tracked_ok": tracked_ok.load(Ordering::Relaxed),
                "max_seq": max_seq_seen.load(Ordering::Relaxed),
                "raw_bytes": raw_bytes.load(Ordering::Relaxed),
                "batches_ok": batches_ok.load(Ordering::Relaxed),
                "batches_err": batches_err.load(Ordering::Relaxed),
                "dup_replays": duplicate_replays.load(Ordering::Relaxed),
                "wire_bytes": wire_bytes.load(Ordering::Relaxed),
                "failovers": failovers.load(Ordering::Relaxed),
                "active_ep": core.active_endpoint(),
                "cpu_1core_pct": (cpu_1core_pct * 10.0).round() / 10.0,
                "rss_kb": cur_m.rss_kb,
                "pss_kb": cur_m.pss_kb,
                "private_dirty_kb": cur_m.private_dirty_kb,
                "delta_block_write": d_write,
                "dir_bytes": dir_size_bytes(&data_dir),
                "p50_us": (p50 * 10.0).round() / 10.0,
                "p95_us": (p95 * 10.0).round() / 10.0,
                "p99_us": (p99 * 10.0).round() / 10.0,
                "max_us": (max_us * 10.0).round() / 10.0,
                "over_16ms": over_16ms.load(Ordering::Relaxed),
                "rt_enqueued": rt_stats.enqueued,
                "rt_drained": rt_stats.drained_committed,
                "rt_dropped": rt_stats.dropped_ring_full + rt_stats.dropped_oversize + rt_stats.dropped_contended + rt_stats.dropped_rate_limited,
                "rt_p99_us": (rt_p99 * 100.0).round() / 100.0,
                "rt_max_us": (rt_max * 100.0).round() / 100.0,
                "rt_over_1ms": rt_over_1ms.load(Ordering::Relaxed),
            })
            .to_string(),
        );
    }

    // Graceful shutdown of this worker cycle: stop writers, flush, drain uploader to Idle
    stop_writers.store(true, Ordering::Relaxed);
    for h in writer_handles {
        let _ = h.join();
    }
    if let Some(rh) = rt_writer_handle {
        let _ = rh.join();
    }
    let _ = env_handle.join();
    core.flush();
    stop_uploader.store(true, Ordering::Relaxed);
    let _ = uploader_handle.join();

    let end_m = read_proc_metrics();
    append_jsonl(
        &metrics_log,
        &serde_json::json!({
            "event": "boot_clean_exit",
            "ts_ms": now_epoch_ms(),
            "pid": pid,
            "boot_id": boot_hex,
            "mode": mode,
            "tracked_ok": tracked_ok.load(Ordering::Relaxed),
            "max_seq": max_seq_seen.load(Ordering::Relaxed),
            "raw_bytes": raw_bytes.load(Ordering::Relaxed),
            "batches_ok": batches_ok.load(Ordering::Relaxed),
            "batches_err": batches_err.load(Ordering::Relaxed),
            "dup_replays": duplicate_replays.load(Ordering::Relaxed),
            "wire_bytes": wire_bytes.load(Ordering::Relaxed),
            "failovers": failovers.load(Ordering::Relaxed),
            "total_write_bytes": end_m.write_bytes,
            "pss_kb": end_m.pss_kb,
            "rss_kb": end_m.rss_kb,
            "dir_bytes": dir_size_bytes(&data_dir),
            "over_16ms": over_16ms.load(Ordering::Relaxed),
        })
        .to_string(),
    );
    Ok(())
}
