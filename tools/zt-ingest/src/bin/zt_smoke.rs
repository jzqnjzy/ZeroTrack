use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use reqwest::Client;
use serde_json::Value;
use zerotrack_core::*;
use zerotrack_proto::Priority;
use zerotrack_store_mmap::StoreConfig;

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

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    let base_url = args
        .get(1)
        .cloned()
        .unwrap_or_else(|| "http://127.0.0.1:18900".into());
    let admin_token = args
        .get(2)
        .cloned()
        .unwrap_or_else(|| "zt-smoke-admin".into());

    let app_id = "zerotrack-smoke";
    let user_id = "smoke_user_001";
    let device_key = vec![0x42u8; 32];
    let ingest_url = format!("{}/v1/ingest", base_url.trim_end_matches('/'));
    let health_url = format!(
        "{}/v1/admin/user-health?app_id={app_id}&user_id={user_id}",
        base_url.trim_end_matches('/')
    );

    let tmp_dir = PathBuf::from(format!("/tmp/zt_smoke_client_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp_dir);

    println!("=== ZeroTrack Automated WAN Smoke Test ===");
    println!("Target Ingest : {ingest_url}");

    let http = Client::builder().timeout(Duration::from_secs(15)).build()?;

    // 0. Check /healthz + unauthorized /v1/admin/user-health rejected with 401
    let hz = http
        .get(format!("{}/healthz", base_url.trim_end_matches('/')))
        .send()
        .await?;
    assert_eq!(hz.status().as_u16(), 200, "/healthz failed");
    let unauth = http.get(&health_url).send().await?;
    assert_eq!(unauth.status().as_u16(), 401, "expected 401 without admin token");
    println!("[PASS] 0. /healthz OK & unauthenticated admin query rejected (401)");

    // 1. Initialize ZeroTrackCore
    let mut store_cfg = StoreConfig::new(tmp_dir.clone(), app_id, device_key);
    store_cfg.target_chunk_raw_bytes = 8 * 1024;
    let core = Arc::new(ZeroTrackCore::open(CoreConfig {
        store: store_cfg,
        endpoint_url: ingest_url.clone(),
        fallback_endpoints: Vec::new(),
        config_verify_pub_key: None,
        initial_runtime_config: RuntimeConfig::default(),
    })?);
    core.set_user_id(user_id);

    // 2. Concurrent 10-thread tracking + large 20 KiB event + "login" FNV-1a overflow table!
    let t0 = Instant::now();
    // Write 1 large 20 KiB event + 1 "login" Normal event + 1000 concurrent Urgent/Critical events
    let s1 = core.track("login", b"{\"action\":\"smoke_login\"}", Priority::Normal)?;
    let s2 = core.track("pay", &vec![b'P'; 20 * 1024], Priority::Critical)?;
    assert_eq!((s1, s2), (1, 2));

    let mut handles = Vec::new();
    for tid in 0..10 {
        let c = Arc::clone(&core);
        handles.push(std::thread::spawn(move || {
            for i in 0..100 {
                let p = format!("{{\"thread\":{tid},\"idx\":{i},\"msg\":\"wan_smoke\"}}");
                let prio = if i % 10 == 0 { Priority::Critical } else { Priority::Urgent };
                c.track("click", p.as_bytes(), prio).expect("track failed");
            }
        }));
    }
    for h in handles {
        h.join().expect("thread join failed");
    }
    let write_ms = t0.elapsed().as_secs_f64() * 1000.0;
    println!("[PASS] 1. Tracked 1,002 events across 10 threads (incl. 20 KiB large event & 'login') in {write_ms:.2} ms");

    // 3. Flush and drive Pull scheduler against live remote JP server (with intentional duplicate replay on batch #1!)
    core.flush();
    let mut batches_sent = 0usize;
    let mut total_bytes_sent = 0usize;
    let upload_start = Instant::now();

    loop {
        match core.next_directive()? {
            UploadDirective::Idle { .. } => break,
            UploadDirective::Wait { delay_ms, .. } => {
                tokio::time::sleep(Duration::from_millis(delay_ms.min(500))).await;
            }
            UploadDirective::RefreshAuth => return Err("unexpected RefreshAuth".into()),
            UploadDirective::SendBatch { batch } => {
                // Intentionally replay batch #0 TWICE to verify live server L1+L2 deduplication!
                let reps = if batches_sent == 0 { 2 } else { 1 };
                let mut last_resp_json = Value::Null;
                let mut lat_ms = 0u32;
                for r in 0..reps {
                    let req_t0 = Instant::now();
                    let resp = http
                        .post(&batch.endpoint_url)
                        .header("Content-Type", "application/vnd.zerotrack.envelope+octet-stream")
                        .body(batch.body.clone())
                        .send()
                        .await?;
                    lat_ms = req_t0.elapsed().as_millis() as u32;
                    let status = resp.status();
                    let text = resp.text().await?;
                    if status.as_u16() != 200 {
                        return Err(format!("upload failed ({status}): {text}").into());
                    }
                    last_resp_json = serde_json::from_str(&text)?;
                    if r == 0 {
                        total_bytes_sent += batch.body.len();
                    }
                }

                let ack_hex = last_resp_json["acked_batch_digest"]
                    .as_str()
                    .ok_or("missing acked_batch_digest")?;
                let acked_digest = hex_decode_32(ack_hex)?;
                assert_eq!(acked_digest, batch.batch_digest, "server acked_batch_digest mismatch");

                core.report_outcome(
                    batch.lease_gen,
                    UploadOutcome::Committed {
                        acked_batch_digest: acked_digest,
                        server_time_ms: last_resp_json["server_ts"].as_i64(),
                        signed_config_raw: None,
                        latency_ms: lat_ms,
                    },
                )?;
                batches_sent += 1;
            }
        }
    }
    println!(
        "[PASS] 2. Uploaded {batches_sent} batches ({total_bytes_sent} compressed+encrypted bytes, batch#0 replayed 2x) in {} ms",
        upload_start.elapsed().as_millis()
    );

    // 4. Query /v1/admin/user-health on remote JP server and assert exact reconciliation!
    let h_resp = http
        .get(&health_url)
        .header("X-ZT-Admin-Token", &admin_token)
        .send()
        .await?;
    assert_eq!(h_resp.status().as_u16(), 200, "user-health request failed");
    let rows: Value = h_resp.json().await?;
    let arr = rows.as_array().ok_or("expected JSON array")?;
    assert!(!arr.is_empty(), "expected >= 1 boot health row");

    let boot_hex: String = core.boot_id().iter().map(|b| format!("{b:02x}")).collect();
    let row = arr
        .iter()
        .find(|r| r["boot_id_hex"].as_str() == Some(boot_hex.as_str()))
        .ok_or("current boot_id row not found in /v1/admin/user-health")?;

    println!("[INFO] Server User Health Row: {}", serde_json::to_string_pretty(row)?);
    assert_eq!(row["client_max_seq"].as_u64(), Some(1002));
    assert_eq!(row["server_received_events"].as_u64(), Some(1002));
    assert_eq!(row["client_pending_total"].as_u64(), Some(0));
    assert_eq!(row["client_explicit_dropped"].as_u64(), Some(0));
    assert_eq!(row["unexplained_delta"].as_i64(), Some(0));
    assert_eq!(row["health_status"].as_str(), Some("HEALTHY"));

    println!("[PASS] 3. Exact server reconciliation verified: 1002/1002 events, 0 duplicates, 0 pending, 0 loss, HEALTHY!");

    // 4. Verify server rejects oversized (> 1 MiB) envelope with 413 Payload Too Large
    let big_resp = http
        .post(&ingest_url)
        .header("Content-Type", "application/vnd.zerotrack.envelope+octet-stream")
        .body(vec![0u8; 1024 * 1024 + 64])
        .send()
        .await?;
    assert_eq!(big_resp.status().as_u16(), 413, "expected 413 for >1 MiB body");
    println!("[PASS] 4. Server rejected >1 MiB body with 413 Payload Too Large");

    // 5. Crash-recovery simulation (SIGKILL before flush) + reopen + live WAN upload
    let crash_dir = PathBuf::from(format!("/tmp/zt_smoke_crash_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&crash_dir);
    let crash_user = format!("smoke_crash_{}", std::process::id());
    let crashed_boot_hex: String;
    {
        let crash_core = ZeroTrackCore::open(CoreConfig {
            store: StoreConfig::new(crash_dir.clone(), app_id, vec![0x42u8; 32]),
            endpoint_url: ingest_url.clone(),
            fallback_endpoints: Vec::new(),
            config_verify_pub_key: None,
            initial_runtime_config: RuntimeConfig::default(),
        })?;
        crash_core.set_user_id(&crash_user);
        crashed_boot_hex = crash_core.boot_id().iter().map(|b| format!("{b:02x}")).collect();
        for i in 1..=25u32 {
            crash_core.track(
                "crash_event",
                format!("{{\"step\":{i},\"pre_kill\":true}}").as_bytes(),
                Priority::Critical,
            )?;
        }
        // Intentionally drop WITHOUT calling flush(), simulating sudden process death!
    }
    // Reopen after crash: mmap active buffer must be salvaged into a sealed segment & uploaded
    let recovered_core = ZeroTrackCore::open(CoreConfig {
        store: StoreConfig::new(crash_dir.clone(), app_id, vec![0x42u8; 32]),
        endpoint_url: ingest_url.clone(),
        fallback_endpoints: Vec::new(),
        config_verify_pub_key: None,
        initial_runtime_config: RuntimeConfig::default(),
    })?;
    recovered_core.set_user_id(&crash_user);
    recovered_core.flush();
    loop {
        match recovered_core.next_directive()? {
            UploadDirective::Idle { .. } => break,
            UploadDirective::Wait { delay_ms, .. } => {
                tokio::time::sleep(Duration::from_millis(delay_ms.min(200))).await;
            }
            UploadDirective::RefreshAuth => return Err("unexpected RefreshAuth".into()),
            UploadDirective::SendBatch { batch } => {
                let resp = http
                    .post(&batch.endpoint_url)
                    .header("Content-Type", "application/vnd.zerotrack.envelope+octet-stream")
                    .body(batch.body.clone())
                    .send()
                    .await?;
                assert_eq!(resp.status().as_u16(), 200);
                let json: Value = resp.json().await?;
                let acked = hex_decode_32(json["acked_batch_digest"].as_str().ok_or("missing ack")?)?;
                assert_eq!(acked, batch.batch_digest);
                recovered_core.report_outcome(
                    batch.lease_gen,
                    UploadOutcome::Committed {
                        acked_batch_digest: acked,
                        server_time_ms: json["server_ts"].as_i64(),
                        signed_config_raw: None,
                        latency_ms: 50,
                    },
                )?;
            }
        }
    }
    let crash_health_url = format!(
        "{}/v1/admin/user-health?app_id={app_id}&user_id={crash_user}",
        base_url.trim_end_matches('/')
    );
    let ch_rows: Value = http
        .get(&crash_health_url)
        .header("X-ZT-Admin-Token", &admin_token)
        .send()
        .await?
        .json()
        .await?;
    let ch_row = ch_rows
        .as_array()
        .and_then(|a| a.iter().find(|r| r["boot_id_hex"].as_str() == Some(crashed_boot_hex.as_str())))
        .ok_or("crashed boot_id row not found")?;
    assert_eq!(ch_row["client_max_seq"].as_u64(), Some(25));
    assert_eq!(ch_row["server_received_events"].as_u64(), Some(25));
    assert_eq!(ch_row["unexplained_delta"].as_i64(), Some(0));
    assert_eq!(ch_row["health_status"].as_str(), Some("HEALTHY"));
    println!("[PASS] 5. Crash-recovery (unflushed mmap -> reopen -> WAN upload) reconciled: 25/25 events, HEALTHY!");

    // 6. v1.4 Wait-Free Realtime Channel (4 KiB / 4 MiB) + Priority::BestEffort (3) live WAN E2E!
    let rt_dir = PathBuf::from(format!("/tmp/zt_smoke_rt_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&rt_dir);
    let rt_user = format!("smoke_rt_v14_{}", std::process::id());
    let rt_cfg = RealtimeConfig {
        enabled: true,
        ring_slots: 1024,
        max_payload_bytes: 4096,
        lane_count: 1,
        prefault_pages: true,
        drain_active_interval_ms: 5,
        drain_idle_interval_ms: 15,
        max_events_per_sec: 0,
        max_bytes_per_sec: 0,
        drop_summary_interval_ms: 200,
        ..RealtimeConfig::default()
    };
    let rt_core = Arc::new(ZeroTrackCore::open_with_realtime(
        CoreConfig {
            store: StoreConfig::new(rt_dir.clone(), app_id, vec![0x42u8; 32]),
            endpoint_url: ingest_url.clone(),
            fallback_endpoints: Vec::new(),
            config_verify_pub_key: None,
            initial_runtime_config: RuntimeConfig {
                best_effort_interval_ms: 200,
                best_effort_count_threshold: 1,
                ..RuntimeConfig::default()
            },
        },
        rt_cfg,
    )?);
    rt_core.set_user_id(&rt_user);
    let rt_boot_hex: String = rt_core.boot_id().iter().map(|b| format!("{b:02x}")).collect();
    let rt_tid = rt_core.register_realtime_table("rtc_qos_frame")?;
    let rt_handle = rt_core.acquire_realtime_producer().ok_or("missing realtime handle")?;

    // Reject oversize 4097 B immediately -> triggers _zt_realtime_drop_summary
    assert_eq!(
        rt_handle.try_push_id(rt_tid, &vec![b'Z'; 4097], 1_795_800_000_000, 0),
        RealtimePushStatus::DroppedOversize
    );

    // Hammer Core track() + flush() from 4 background threads while RT thread pushes 2,000 events!
    let stop_bg = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut bg_handles = Vec::new();
    for worker in 0..4usize {
        let c = Arc::clone(&rt_core);
        let st = Arc::clone(&stop_bg);
        bg_handles.push(std::thread::spawn(move || {
            let p = vec![b'C'; 1024];
            let mut n = 0usize;
            while !st.load(std::sync::atomic::Ordering::Relaxed) && n < 40 {
                let _ = c.track("core_bg_fsync", &p, Priority::Normal);
                if n % 10 == 0 {
                    c.flush();
                }
                n += 1;
            }
            let _ = worker;
        }));
    }

    let mut rt_lats_ns = Vec::with_capacity(2000);
    let mut rt_enqueued = 0u64;
    let now_base_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64;
    for i in 0..2000u32 {
        let payload = format!("{{\"rtc_frame\":{i},\"jitter_ms\":2,\"loss_bps\":0}}");
        let t_call = Instant::now();
        let st = rt_handle.try_push_id(rt_tid, payload.as_bytes(), now_base_ms + i64::from(i), 0);
        let dt_ns = t_call.elapsed().as_nanos() as u64;
        rt_lats_ns.push(dt_ns);
        if st == RealtimePushStatus::Enqueued {
            rt_enqueued += 1;
        }
        // Gentle 100us pacing every 16 frames to simulate ~1600 eps burst while draining cleanly
        if i % 16 == 15 {
            std::thread::sleep(Duration::from_micros(200));
        }
    }
    stop_bg.store(true, std::sync::atomic::Ordering::Relaxed);
    for h in bg_handles {
        let _ = h.join();
    }

    rt_lats_ns.sort_unstable();
    let over_1ms = rt_lats_ns.iter().filter(|&&ns| ns > 1_000_000).count();
    let p50_us = rt_lats_ns[rt_lats_ns.len() / 2] as f64 / 1000.0;
    let p99_us = rt_lats_ns[(rt_lats_ns.len() * 99) / 100] as f64 / 1000.0;
    let max_us = *rt_lats_ns.last().unwrap_or(&0) as f64 / 1000.0;
    assert_eq!(over_1ms, 0, "RT producer had {over_1ms} calls > 1ms (max={max_us:.1} us)!");

    // Wait for background drain thread to commit all enqueued RT events + drop summary
    for _ in 0..100 {
        if rt_core.realtime_stats().drained_committed >= rt_enqueued {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    rt_core.flush();

    let mut rt_batches = 0usize;
    loop {
        match rt_core.next_directive()? {
            UploadDirective::Idle { .. } => break,
            UploadDirective::Wait { delay_ms, .. } => {
                tokio::time::sleep(Duration::from_millis(delay_ms.min(200))).await;
            }
            UploadDirective::RefreshAuth => return Err("unexpected RefreshAuth".into()),
            UploadDirective::SendBatch { batch } => {
                let resp = http
                    .post(&batch.endpoint_url)
                    .header("Content-Type", "application/vnd.zerotrack.envelope+octet-stream")
                    .body(batch.body.clone())
                    .send()
                    .await?;
                let status = resp.status();
                let text = resp.text().await?;
                assert_eq!(status.as_u16(), 200, "rt upload failed ({status}): {text}");
                let json: Value = serde_json::from_str(&text)?;
                let acked = hex_decode_32(json["acked_batch_digest"].as_str().ok_or("missing ack")?)?;
                assert_eq!(acked, batch.batch_digest);
                rt_core.report_outcome(
                    batch.lease_gen,
                    UploadOutcome::Committed {
                        acked_batch_digest: acked,
                        server_time_ms: json["server_ts"].as_i64(),
                        signed_config_raw: None,
                        latency_ms: 40,
                    },
                )?;
                rt_batches += 1;
            }
        }
    }

    let rt_health_url = format!(
        "{}/v1/admin/user-health?app_id={app_id}&user_id={rt_user}",
        base_url.trim_end_matches('/')
    );
    let rt_rows: Value = http
        .get(&rt_health_url)
        .header("X-ZT-Admin-Token", &admin_token)
        .send()
        .await?
        .json()
        .await?;
    let rt_row = rt_rows
        .as_array()
        .and_then(|a| a.iter().find(|r| r["boot_id_hex"].as_str() == Some(rt_boot_hex.as_str())))
        .ok_or("realtime boot_id row not found")?;
    assert_eq!(rt_row["client_pending_total"].as_u64(), Some(0));
    assert_eq!(rt_row["unexplained_delta"].as_i64(), Some(0));
    assert_eq!(rt_row["health_status"].as_str(), Some("HEALTHY"));
    println!(
        "[PASS] 6. v1.4 Wait-Free Realtime E2E (user={rt_user}, batches={rt_batches}, enqueued={rt_enqueued}/2000): p50={p50_us:.2}us p99={p99_us:.2}us max={max_us:.2}us (>1ms=0), server_received={}/{}, delta=0, HEALTHY!",
        rt_row["server_received_events"].as_u64().unwrap_or(0),
        rt_row["client_max_seq"].as_u64().unwrap_or(0),
    );

    let _ = std::fs::remove_dir_all(&tmp_dir);
    let _ = std::fs::remove_dir_all(&crash_dir);
    let _ = std::fs::remove_dir_all(&rt_dir);
    Ok(())
}
