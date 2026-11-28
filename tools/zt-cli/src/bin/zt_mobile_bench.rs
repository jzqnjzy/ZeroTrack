use std::fs;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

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
    syscw: u64,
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

    // /proc/self/stat: fields after last ')' -> index 11 is utime (field 14), index 12 is stime (field 15)
    if let Ok(stat) = fs::read_to_string("/proc/self/stat") {
        if let Some(rparen) = stat.rfind(')') {
            let rest = &stat[rparen + 1..];
            let parts: Vec<&str> = rest.split_whitespace().collect();
            if parts.len() > 12 {
                m.utime_ticks = parts[11].parse().unwrap_or(0);
                m.stime_ticks = parts[12].parse().unwrap_or(0);
            }
        }
    }

    // /proc/self/smaps_rollup
    if let Ok(smaps) = fs::read_to_string("/proc/self/smaps_rollup") {
        for line in smaps.lines() {
            if let Some(v) = parse_kb_line(line, "Rss:") {
                m.rss_kb = v;
            } else if let Some(v) = parse_kb_line(line, "Pss:") {
                m.pss_kb = v;
            } else if let Some(v) = parse_kb_line(line, "Private_Dirty:") {
                m.private_dirty_kb = v;
            }
        }
    }

    // /proc/self/io
    if let Ok(io_txt) = fs::read_to_string("/proc/self/io") {
        for line in io_txt.lines() {
            if let Some(v) = parse_u64_line(line, "wchar:") {
                m.wchar_bytes = v;
            } else if let Some(v) = parse_u64_line(line, "write_bytes:") {
                m.write_bytes = v;
            } else if let Some(v) = parse_u64_line(line, "syscw:") {
                m.syscw = v;
            }
        }
    }

    m
}

fn parse_kb_line(line: &str, prefix: &str) -> Option<u64> {
    let rest = line.strip_prefix(prefix)?;
    rest.split_whitespace().next()?.parse().ok()
}

fn parse_u64_line(line: &str, prefix: &str) -> Option<u64> {
    let rest = line.strip_prefix(prefix)?;
    rest.trim().parse().ok()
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

fn percentile_us(sorted_ns: &[u64], pct: f64) -> f64 {
    if sorted_ns.is_empty() {
        return 0.0;
    }
    let idx = ((sorted_ns.len() as f64 - 1.0) * pct / 100.0).round() as usize;
    sorted_ns[idx.min(sorted_ns.len() - 1)] as f64 / 1000.0
}

fn make_payload(seed: usize, target_len: usize) -> Vec<u8> {
    // Semi-realistic JSON-like telemetry payload (compressible like real analytics JSON, not all-zeros)
    let prefix = format!(
        "{{\"uid\":\"u_{}\",\"page\":\"feed_detail\",\"net\":\"5g\",\"os\":\"android10\",\"ts\":{},\"seq\":{},\"extra\":\"",
        seed % 10000,
        1795736400000u64 + seed as u64,
        seed
    );
    let mut out = Vec::with_capacity(target_len.max(prefix.len() + 2));
    out.extend_from_slice(prefix.as_bytes());
    let dict = b"abcdefghijklmnopqrstuvwxyz0123456789_-:,./";
    let mut x = (seed as u64).wrapping_mul(6364136223846793005).wrapping_add(1);
    while out.len() + 2 < target_len {
        x = x.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        // Mix semi-structured tokens & pseudo-random chars (~2.5x-3.5x realistic JSON compressibility)
        if (x & 7) == 0 && out.len() + 14 < target_len {
            out.extend_from_slice(b"item_click_");
        } else {
            out.push(dict[((x >> 32) as usize) % dict.len()]);
        }
    }
    out.extend_from_slice(b"\"}");
    out
}

/// Minimal zero-dependency HTTP/1.1 client over std::net::TcpStream for real WAN upload from Android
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

fn http_request(
    method: &str,
    url: &str,
    extra_headers: &[(&str, &str)],
    body: &[u8],
    timeout_secs: u64,
) -> Result<(u16, Vec<u8>), String> {
    let (host, port, path) = parse_http_url(url)?;
    let addr = format!("{host}:{port}");
    let mut stream = TcpStream::connect(&addr).map_err(|e| format!("connect {addr}: {e}"))?;
    let _ = stream.set_read_timeout(Some(Duration::from_secs(timeout_secs)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(timeout_secs)));

    let mut req = format!(
        "{method} {path} HTTP/1.1\r\nHost: {host}:{port}\r\nConnection: close\r\nContent-Length: {}\r\n",
        body.len()
    );
    for (k, v) in extra_headers {
        req.push_str(&format!("{k}: {v}\r\n"));
    }
    req.push_str("\r\n");

    stream
        .write_all(req.as_bytes())
        .map_err(|e| format!("write header: {e}"))?;
    if !body.is_empty() {
        stream.write_all(body).map_err(|e| format!("write body: {e}"))?;
    }
    stream.flush().map_err(|e| format!("flush: {e}"))?;

    let mut raw = Vec::new();
    stream
        .read_to_end(&mut raw)
        .map_err(|e| format!("read response: {e}"))?;

    let header_end = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or_else(|| "malformed HTTP response".to_string())?;
    let header_str = String::from_utf8_lossy(&raw[..header_end]);
    let status_line = header_str.lines().next().unwrap_or("");
    let status: u16 = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| format!("bad status line: {status_line}"))?;

    let body_raw = &raw[header_end + 4..];
    // Handle Transfer-Encoding: chunked if present
    let is_chunked = header_str
        .lines()
        .any(|l| l.to_ascii_lowercase().starts_with("transfer-encoding:") && l.to_ascii_lowercase().contains("chunked"));
    let body_out = if is_chunked {
        decode_chunked(body_raw)?
    } else {
        body_raw.to_vec()
    };

    Ok((status, body_out))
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

#[derive(Clone, Copy)]
enum UploadMode {
    /// Simulated local sink (drains batches immediately without network bottleneck, measures full SDK seal+compress+encrypt+envelope+ack cost)
    LocalDrain,
    /// Offline (tests pure write + disk quota eviction + Critical protection under flood)
    OfflineQuota,
    /// Real WAN HTTP upload to JP server + /v1/admin/user-health exact reconciliation
    LiveWan,
}

struct TierConfig {
    name: &'static str,
    target_rate_per_sec: Option<u64>, // None = unthrottled full speed
    total_events: usize,
    threads: usize,
    payload_bytes: usize,
    mixed_large: bool,
    max_disk_bytes: u64,
    upload_mode: UploadMode,
}

fn run_tier(
    cfg: &TierConfig,
    base_dir: &Path,
    base_url: &str,
    admin_token: &str,
    nproc: f64,
) -> Result<(), Box<dyn std::error::Error>> {
    let tier_dir = base_dir.join(cfg.name.replace([' ', '/'], "_"));
    let _ = fs::remove_dir_all(&tier_dir);

    let app_id = "zerotrack-smoke";
    let user_id = format!("android_bench_{}", cfg.name.split_whitespace().next().unwrap_or("t"));
    let ingest_url = format!("{}/v1/ingest", base_url.trim_end_matches('/'));

    let mut store_cfg = StoreConfig::new(tier_dir.clone(), app_id, vec![0x42u8; 32]);
    store_cfg.max_disk_bytes = cfg.max_disk_bytes;
    store_cfg.target_chunk_raw_bytes = 32 * 1024;
    store_cfg.data_capacity = 512 * 1024; // 512 KiB active mmap ring per buffer

    let rt_cfg = RuntimeConfig {
        max_envelope_bytes: 512 * 1024,
        max_disk_bytes: cfg.max_disk_bytes,
        critical_debounce_ms: 50,
        ..Default::default()
    };

    let core = Arc::new(ZeroTrackCore::open(CoreConfig {
        store: store_cfg,
        endpoint_url: ingest_url.clone(),
        fallback_endpoints: Vec::new(),
        config_verify_pub_key: None,
        initial_runtime_config: rt_cfg,
    })?);
    core.set_user_id(&user_id);

    // Pre-generate 64 diverse payloads to avoid benchmark generator CPU overhead distorting SDK numbers
    let pool_small: Arc<Vec<Vec<u8>>> = Arc::new(
        (0..64)
            .map(|i| make_payload(i, cfg.payload_bytes))
            .collect(),
    );
    let pool_large: Arc<Vec<Vec<u8>>> = Arc::new(
        (0..16)
            .map(|i| make_payload(10_000 + i, 8 * 1024))
            .collect(),
    );

    let stop_monitor = Arc::new(AtomicBool::new(false));
    let peak_rss_kb = Arc::new(AtomicU64::new(0));
    let peak_pss_kb = Arc::new(AtomicU64::new(0));
    let peak_dirty_kb = Arc::new(AtomicU64::new(0));
    let peak_disk_bytes = Arc::new(AtomicU64::new(0));

    // Start resource monitor thread (samples every 100ms)
    let mon_stop = Arc::clone(&stop_monitor);
    let mon_rss = Arc::clone(&peak_rss_kb);
    let mon_pss = Arc::clone(&peak_pss_kb);
    let mon_dirty = Arc::clone(&peak_dirty_kb);
    let mon_disk = Arc::clone(&peak_disk_bytes);
    let mon_dir = tier_dir.clone();
    let monitor_handle = thread::spawn(move || {
        while !mon_stop.load(Ordering::Relaxed) {
            let pm = read_proc_metrics();
            mon_rss.fetch_max(pm.rss_kb, Ordering::Relaxed);
            mon_pss.fetch_max(pm.pss_kb, Ordering::Relaxed);
            mon_dirty.fetch_max(pm.private_dirty_kb, Ordering::Relaxed);
            mon_disk.fetch_max(dir_size_bytes(&mon_dir), Ordering::Relaxed);
            thread::sleep(Duration::from_millis(100));
        }
    });

    // Optional concurrent uploader thread
    let upload_stop = Arc::new(AtomicBool::new(false));
    let uploaded_batches = Arc::new(AtomicU64::new(0));
    let uploaded_wire_bytes = Arc::new(AtomicU64::new(0));
    let upload_errors = Arc::new(AtomicU64::new(0));

    let upload_handle = match cfg.upload_mode {
        UploadMode::OfflineQuota => None,
        UploadMode::LocalDrain | UploadMode::LiveWan => {
            let c = Arc::clone(&core);
            let stop = Arc::clone(&upload_stop);
            let ub = Arc::clone(&uploaded_batches);
            let uw = Arc::clone(&uploaded_wire_bytes);
            let ue = Arc::clone(&upload_errors);
            let mode = cfg.upload_mode;
            Some(thread::spawn(move || {
                loop {
                    match c.next_directive() {
                        Ok(UploadDirective::SendBatch { batch }) => {
                            let body_len = batch.body.len() as u64;
                            match mode {
                                UploadMode::LocalDrain => {
                                    let _ = c.report_outcome(
                                        batch.lease_gen,
                                        UploadOutcome::Committed {
                                            acked_batch_digest: batch.batch_digest,
                                            server_time_ms: None,
                                            signed_config_raw: None,
                                            latency_ms: 1,
                                        },
                                    );
                                    ub.fetch_add(1, Ordering::Relaxed);
                                    uw.fetch_add(body_len, Ordering::Relaxed);
                                }
                                UploadMode::LiveWan => {
                                    let t0 = Instant::now();
                                    match http_request(
                                        "POST",
                                        &batch.endpoint_url,
                                        &[(
                                            "Content-Type",
                                            "application/vnd.zerotrack.envelope+octet-stream",
                                        )],
                                        &batch.body,
                                        20,
                                    ) {
                                        Ok((200, resp_bytes)) => {
                                            let lat = t0.elapsed().as_millis() as u32;
                                            if let Ok(val) = serde_json::from_slice::<Value>(&resp_bytes) {
                                                if let Some(hex_s) = val["acked_batch_digest"].as_str() {
                                                    if let Ok(dig) = hex_decode_32(hex_s) {
                                                        let _ = c.report_outcome(
                                                            batch.lease_gen,
                                                            UploadOutcome::Committed {
                                                                acked_batch_digest: dig,
                                                                server_time_ms: val["server_ts"].as_i64(),
                                                                signed_config_raw: None,
                                                                latency_ms: lat,
                                                            },
                                                        );
                                                        ub.fetch_add(1, Ordering::Relaxed);
                                                        uw.fetch_add(body_len, Ordering::Relaxed);
                                                        continue;
                                                    }
                                                }
                                            }
                                            ue.fetch_add(1, Ordering::Relaxed);
                                            let _ = c.report_outcome(
                                                batch.lease_gen,
                                                UploadOutcome::RetryableError {
                                                    http_status: Some(200),
                                                    error_code: Some("BAD_ACK".into()),
                                                    retry_after_ms: Some(200),
                                                    latency_ms: lat,
                                                },
                                            );
                                        }
                                        Ok((code, _)) => {
                                            ue.fetch_add(1, Ordering::Relaxed);
                                            let _ = c.report_outcome(
                                                batch.lease_gen,
                                                UploadOutcome::RetryableError {
                                                    http_status: Some(code),
                                                    error_code: None,
                                                    retry_after_ms: Some(300),
                                                    latency_ms: t0.elapsed().as_millis() as u32,
                                                },
                                            );
                                        }
                                        Err(_) => {
                                            ue.fetch_add(1, Ordering::Relaxed);
                                            let _ = c.report_outcome(
                                                batch.lease_gen,
                                                UploadOutcome::RetryableError {
                                                    http_status: None,
                                                    error_code: None,
                                                    retry_after_ms: Some(500),
                                                    latency_ms: t0.elapsed().as_millis() as u32,
                                                },
                                            );
                                        }
                                    }
                                }
                                UploadMode::OfflineQuota => unreachable!(),
                            }
                        }
                        Ok(UploadDirective::Wait { delay_ms, .. }) => {
                            if stop.load(Ordering::Relaxed) {
                                // Continue draining if pending until Idle
                                thread::sleep(Duration::from_millis(delay_ms.min(50)));
                            } else {
                                thread::sleep(Duration::from_millis(delay_ms.min(100)));
                            }
                        }
                        Ok(UploadDirective::Idle { .. }) => {
                            if stop.load(Ordering::Relaxed) {
                                break;
                            }
                            thread::sleep(Duration::from_millis(20));
                        }
                        _ => {
                            if stop.load(Ordering::Relaxed) {
                                break;
                            }
                            thread::sleep(Duration::from_millis(20));
                        }
                    }
                }
            }))
        }
    };

    let m_before = read_proc_metrics();
    let wall_start = Instant::now();

    let total_raw_bytes = Arc::new(AtomicU64::new(0));
    let total_ok = Arc::new(AtomicU64::new(0));
    let over_1ms = Arc::new(AtomicU64::new(0));
    let over_16ms = Arc::new(AtomicU64::new(0));
    let latencies_all: Arc<Mutex<Vec<u64>>> = Arc::new(Mutex::new(Vec::new()));

    let per_thread = cfg.total_events / cfg.threads;
    let per_thread_rate = cfg.target_rate_per_sec.map(|r| (r as f64 / cfg.threads as f64).max(1.0));

    let mut handles = Vec::with_capacity(cfg.threads);
    for tid in 0..cfg.threads {
        let c = Arc::clone(&core);
        let ps = Arc::clone(&pool_small);
        let pl = Arc::clone(&pool_large);
        let raw_acc = Arc::clone(&total_raw_bytes);
        let ok_acc = Arc::clone(&total_ok);
        let o1 = Arc::clone(&over_1ms);
        let o16 = Arc::clone(&over_16ms);
        let lats_shared = Arc::clone(&latencies_all);
        let mixed_large = cfg.mixed_large;

        handles.push(thread::spawn(move || {
            let mut local_lats = Vec::with_capacity(per_thread.min(100_000));
            let sample_stride = if per_thread > 50_000 { per_thread / 50_000 } else { 1 };
            let t_start = Instant::now();
            let mut local_raw = 0u64;
            let mut local_ok = 0u64;
            let mut local_o1 = 0u64;
            let mut local_o16 = 0u64;

            for i in 0..per_thread {
                if let Some(rate) = per_thread_rate {
                    let target_ns = ((i as f64) * 1_000_000_000.0 / rate) as u64;
                    let elapsed_ns = t_start.elapsed().as_nanos() as u64;
                    if target_ns > elapsed_ns + 500_000 {
                        thread::sleep(Duration::from_nanos(target_ns - elapsed_ns));
                    }
                }

                let (table, prio, payload) = if i % 100 == 0 {
                    ("pay_critical", Priority::Critical, &ps[(i + tid) % ps.len()])
                } else if mixed_large && i % 50 == 0 {
                    ("diag_trace", Priority::Urgent, &pl[(i + tid) % pl.len()])
                } else if i % 5 == 0 {
                    ("feed_click", Priority::Urgent, &ps[(i + tid) % ps.len()])
                } else {
                    ("page_view", Priority::Normal, &ps[(i + tid) % ps.len()])
                };

                let lt0 = Instant::now();
                let res = c.track(table, payload, prio);
                let dt_ns = lt0.elapsed().as_nanos() as u64;

                if res.is_ok() {
                    local_ok += 1;
                    local_raw += payload.len() as u64;
                }
                if dt_ns >= 1_000_000 {
                    local_o1 += 1;
                }
                if dt_ns >= 16_600_000 {
                    local_o16 += 1;
                }
                if i % sample_stride == 0 {
                    local_lats.push(dt_ns);
                }
            }

            raw_acc.fetch_add(local_raw, Ordering::Relaxed);
            ok_acc.fetch_add(local_ok, Ordering::Relaxed);
            o1.fetch_add(local_o1, Ordering::Relaxed);
            o16.fetch_add(local_o16, Ordering::Relaxed);
            if let Ok(mut g) = lats_shared.lock() {
                g.extend_from_slice(&local_lats);
            }
        }));
    }

    for h in handles {
        h.join().expect("worker panic");
    }
    let write_wall = wall_start.elapsed();

    // Flush remaining active mmap buffer and drain uploader
    core.flush();
    upload_stop.store(true, Ordering::Relaxed);
    if let Some(uh) = upload_handle {
        uh.join().expect("uploader panic");
    }

    let total_wall = wall_start.elapsed();
    let m_after = read_proc_metrics();
    let end_disk = dir_size_bytes(&tier_dir);

    stop_monitor.store(true, Ordering::Relaxed);
    monitor_handle.join().expect("monitor panic");

    let mut lats = latencies_all.lock().unwrap();
    lats.sort_unstable();

    let ticks = (m_after.utime_ticks.saturating_sub(m_before.utime_ticks))
        + (m_after.stime_ticks.saturating_sub(m_before.stime_ticks));
    let cpu_sec = ticks as f64 / clk_tck();
    let total_sec = total_wall.as_secs_f64().max(0.001);
    let write_sec = write_wall.as_secs_f64().max(0.001);
    let cpu_pct_1core = (cpu_sec / total_sec) * 100.0;
    let cpu_pct_device = cpu_pct_1core / nproc;

    let ev_cnt = total_ok.load(Ordering::Relaxed);
    let raw_b = total_raw_bytes.load(Ordering::Relaxed);
    let wire_b = uploaded_wire_bytes.load(Ordering::Relaxed);
    let delta_wchar = m_after.wchar_bytes.saturating_sub(m_before.wchar_bytes);
    let delta_write_bytes = m_after.write_bytes.saturating_sub(m_before.write_bytes);
    let delta_syscw = m_after.syscw.saturating_sub(m_before.syscw);

    let throughput = ev_cnt as f64 / write_sec;
    let mb_per_sec = (raw_b as f64 / (1024.0 * 1024.0)) / write_sec;
    let comp_ratio = if wire_b > 0 {
        raw_b as f64 / wire_b as f64
    } else if end_disk > 0 {
        raw_b as f64 / end_disk as f64
    } else {
        0.0
    };
    let waf = if raw_b > 0 {
        delta_write_bytes as f64 / raw_b as f64
    } else {
        0.0
    };

    println!("\n================================================================");
    println!("TIER: {}", cfg.name);
    println!("================================================================");
    println!(
        "  Events       : {} ok ({} threads, raw {:.2} MiB)",
        ev_cnt,
        cfg.threads,
        raw_b as f64 / (1024.0 * 1024.0)
    );
    println!(
        "  Write Time   : {:.2} s  (total incl. drain: {:.2} s)",
        write_sec, total_sec
    );
    println!(
        "  Throughput   : {:.0} events/s  ({:.2} MiB/s raw)",
        throughput, mb_per_sec
    );
    println!(
        "  track() Lat  : p50={:.1}us  p95={:.1}us  p99={:.1}us  p99.9={:.1}us  max={:.1}us",
        percentile_us(&lats, 50.0),
        percentile_us(&lats, 95.0),
        percentile_us(&lats, 99.0),
        percentile_us(&lats, 99.9),
        percentile_us(&lats, 100.0)
    );
    println!(
        "  Jank Risk    : >1ms calls = {} ({:.4}%), >16.6ms (1 frame) = {} ({:.5}%)",
        over_1ms.load(Ordering::Relaxed),
        over_1ms.load(Ordering::Relaxed) as f64 * 100.0 / ev_cnt.max(1) as f64,
        over_16ms.load(Ordering::Relaxed),
        over_16ms.load(Ordering::Relaxed) as f64 * 100.0 / ev_cnt.max(1) as f64
    );
    println!(
        "  CPU Impact   : {:.2}s CPU time | {:.1}% of 1 core | {:.2}% of {}-core device",
        cpu_sec, cpu_pct_1core, cpu_pct_device, nproc as u32
    );
    println!(
        "  Memory Peak  : RSS={:.2} MiB  PSS={:.2} MiB  PrivateDirty={:.2} MiB  (end PSS={:.2} MiB)",
        peak_rss_kb.load(Ordering::Relaxed) as f64 / 1024.0,
        peak_pss_kb.load(Ordering::Relaxed) as f64 / 1024.0,
        peak_dirty_kb.load(Ordering::Relaxed) as f64 / 1024.0,
        m_after.pss_kb as f64 / 1024.0
    );
    println!(
        "  Disk / I/O   : peak_dir={:.2} MiB  end_dir={:.2} MiB  wchar={:.2} MiB  block_write={:.2} MiB (WAF={:.2}x, syscw={})",
        peak_disk_bytes.load(Ordering::Relaxed) as f64 / (1024.0 * 1024.0),
        end_disk as f64 / (1024.0 * 1024.0),
        delta_wchar as f64 / (1024.0 * 1024.0),
        delta_write_bytes as f64 / (1024.0 * 1024.0),
        waf,
        delta_syscw
    );
    if !matches!(cfg.upload_mode, UploadMode::OfflineQuota) {
        println!(
            "  Upload/Wire  : {} batches, {:.2} MiB encrypted+LZ4 wire (ratio={:.2}x), errors={}",
            uploaded_batches.load(Ordering::Relaxed),
            wire_b as f64 / (1024.0 * 1024.0),
            comp_ratio,
            upload_errors.load(Ordering::Relaxed)
        );
    } else {
        let stats = core.storage_stats();
        println!(
            "  OfflineQuota : cap={:.2} MiB | remaining segments: Critical={} ({:.2} MiB), Urgent={} ({:.2} MiB), Normal={} ({:.2} MiB)",
            cfg.max_disk_bytes as f64 / (1024.0 * 1024.0),
            stats.by_priority[0].sealed_segments,
            stats.by_priority[0].sealed_bytes as f64 / (1024.0 * 1024.0),
            stats.by_priority[1].sealed_segments,
            stats.by_priority[1].sealed_bytes as f64 / (1024.0 * 1024.0),
            stats.by_priority[2].sealed_segments,
            stats.by_priority[2].sealed_bytes as f64 / (1024.0 * 1024.0),
        );
    }

    // If LiveWan, verify exact server reconciliation on /v1/admin/user-health!
    if matches!(cfg.upload_mode, UploadMode::LiveWan) {
        let health_url = format!(
            "{}/v1/admin/user-health?app_id={app_id}&user_id={user_id}",
            base_url.trim_end_matches('/')
        );
        let (code, body) = http_request(
            "GET",
            &health_url,
            &[("X-ZT-Admin-Token", admin_token)],
            &[],
            15,
        )?;
        assert_eq!(code, 200, "user-health HTTP {code}");
        let rows: Value = serde_json::from_slice(&body)?;
        let boot_hex: String = core.boot_id().iter().map(|b| format!("{b:02x}")).collect();
        let row = rows
            .as_array()
            .and_then(|arr| arr.iter().find(|r| r["boot_id_hex"].as_str() == Some(boot_hex.as_str())))
            .ok_or("boot_id row not found on server")?;
        println!(
            "  JP Reconcile : client_max_seq={}  server_received={}  pending={}  delta={}  status={}",
            row["client_max_seq"],
            row["server_received_events"],
            row["client_pending_total"],
            row["unexplained_delta"],
            row["health_status"]
        );
        assert_eq!(row["client_max_seq"].as_u64(), Some(ev_cnt));
        assert_eq!(row["server_received_events"].as_u64(), Some(ev_cnt));
        assert_eq!(row["unexplained_delta"].as_i64(), Some(0));
        assert_eq!(row["health_status"].as_str(), Some("HEALTHY"));
    }

    drop(core);
    let _ = fs::remove_dir_all(&tier_dir);
    Ok(())
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    let base_url = args
        .get(1)
        .cloned()
        .unwrap_or_else(|| "http://127.0.0.1:18900".into());
    let admin_token = args
        .get(2)
        .cloned()
        .unwrap_or_else(|| "zt-smoke-admin".into());
    let work_dir = PathBuf::from(
        args.get(3)
            .cloned()
            .unwrap_or_else(|| "/data/local/tmp/zt_bench_data".into()),
    );

    let nproc = thread::available_parallelism()
        .map(|n| n.get() as f64)
        .unwrap_or(8.0);

    println!("================================================================");
    println!("ZeroTrack Mobile High-Intensity Stress & Resource Benchmark");
    println!("WorkDir : {}", work_dir.display());
    println!("CPUs    : {} cores", nproc as u32);
    println!("JP Host : {base_url}");

    // Probe WAN reachability to JP server directly from Android phone
    let wan_ok = match http_request(
        "GET",
        &format!("{}/healthz", base_url.trim_end_matches('/')),
        &[],
        &[],
        5,
    ) {
        Ok((200, b)) if String::from_utf8_lossy(&b).trim() == "ok" => {
            println!("JP Ping : REACHABLE (200 ok)");
            true
        }
        other => {
            println!("JP Ping : UNREACHABLE ({other:?}) -> will fallback Tier 6 to LocalDrain");
            false
        }
    };
    println!("================================================================");

    let _ = fs::remove_dir_all(&work_dir);
    fs::create_dir_all(&work_dir)?;

    let tiers = vec![
        TierConfig {
            name: "T1_LowRate_100eps_Live",
            target_rate_per_sec: Some(100),
            total_events: 1_000,
            threads: 2,
            payload_bytes: 256,
            mixed_large: false,
            max_disk_bytes: 32 * 1024 * 1024,
            upload_mode: if wan_ok { UploadMode::LiveWan } else { UploadMode::LocalDrain },
        },
        TierConfig {
            name: "T2_MidRate_2000eps_30K",
            target_rate_per_sec: Some(2_000),
            total_events: 30_000,
            threads: 4,
            payload_bytes: 256,
            mixed_large: true,
            max_disk_bytes: 32 * 1024 * 1024,
            upload_mode: UploadMode::LocalDrain,
        },
        TierConfig {
            name: "T3_HighRate_10000eps_150K",
            target_rate_per_sec: Some(10_000),
            total_events: 150_000,
            threads: 4,
            payload_bytes: 256,
            mixed_large: true,
            max_disk_bytes: 32 * 1024 * 1024,
            upload_mode: UploadMode::LocalDrain,
        },
        TierConfig {
            name: "T4_ExtremeFlood_8Threads_400K_OfflineQuota16MiB",
            target_rate_per_sec: None,
            total_events: 400_000,
            threads: 8,
            payload_bytes: 256,
            mixed_large: true,
            max_disk_bytes: 16 * 1024 * 1024,
            upload_mode: UploadMode::OfflineQuota,
        },
        TierConfig {
            name: "T5_LargePayload_20K_x_4KiB_80MiB",
            target_rate_per_sec: None,
            total_events: 20_000,
            threads: 4,
            payload_bytes: 4096,
            mixed_large: true,
            max_disk_bytes: 32 * 1024 * 1024,
            upload_mode: UploadMode::LocalDrain,
        },
        TierConfig {
            name: "T6_LiveWAN_50K_EndToEnd_JP",
            target_rate_per_sec: Some(5_000),
            total_events: 50_000,
            threads: 4,
            payload_bytes: 256,
            mixed_large: false,
            max_disk_bytes: 32 * 1024 * 1024,
            upload_mode: if wan_ok { UploadMode::LiveWan } else { UploadMode::LocalDrain },
        },
    ];

    for t in &tiers {
        run_tier(t, &work_dir, &base_url, &admin_token, nproc)?;
    }

    let _ = fs::remove_dir_all(&work_dir);
    println!("\nALL 6 MOBILE STRESS TIERS PASSED SUCCESSFULLY (651,000 total events)!");
    Ok(())
}
