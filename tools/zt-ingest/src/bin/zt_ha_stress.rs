use std::path::PathBuf;
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use reqwest::Client;
use serde_json::Value;
use zerotrack_core::*;
use zerotrack_proto::Priority;
use zerotrack_store_mmap::StoreConfig;

const APP_ID: &str = "zerotrack-ha";

struct ClusterEnv {
    jp_host: String,
    jp_ssh_user: String,
    jp_ssh_port: Option<u16>,
    us2_host: String,
    us2_ssh_user: String,
    us2_ssh_port: Option<u16>,
    jp_base: String,
    us2_base: String,
    jp_ingest: String,
    us2_ingest: String,
    admin_token: String,
    ch_user: String,
    ch_pass: String,
}

impl ClusterEnv {
    fn from_env() -> Self {
        let jp_host = std::env::var("ZT_PRIMARY_HOST").unwrap_or_else(|_| "127.0.0.1".into());
        let us2_host = std::env::var("ZT_SECONDARY_HOST").unwrap_or_else(|_| "127.0.0.1".into());
        let jp_ssh_user = std::env::var("ZT_PRIMARY_SSH_USER").unwrap_or_else(|_| "root".into());
        let us2_ssh_user =
            std::env::var("ZT_SECONDARY_SSH_USER").unwrap_or_else(|_| "ubuntu".into());
        let jp_ssh_port = std::env::var("ZT_PRIMARY_SSH_PORT")
            .ok()
            .and_then(|s| s.parse::<u16>().ok());
        let us2_ssh_port = std::env::var("ZT_SECONDARY_SSH_PORT")
            .ok()
            .and_then(|s| s.parse::<u16>().ok());
        let jp_base = format!("http://{jp_host}:18900");
        let us2_base = format!("http://{us2_host}:18900");
        let jp_ingest = format!("{jp_base}/v1/ingest");
        let us2_ingest = format!("{us2_base}/v1/ingest");
        let admin_token =
            std::env::var("ZT_ADMIN_TOKEN").unwrap_or_else(|_| "CHANGE_ME".into());
        let ch_user = std::env::var("ZT_CH_USER").unwrap_or_else(|_| "zerotrack".into());
        let ch_pass = std::env::var("ZT_CH_PASS").unwrap_or_else(|_| "CHANGE_ME".into());
        Self {
            jp_host,
            jp_ssh_user,
            jp_ssh_port,
            us2_host,
            us2_ssh_user,
            us2_ssh_port,
            jp_base,
            us2_base,
            jp_ingest,
            us2_ingest,
            admin_token,
            ch_user,
            ch_pass,
        }
    }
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

fn ssh_exec(target: &str, port: Option<u16>, cmd: &str) -> Result<String, String> {
    let mut c = Command::new("ssh");
    if let Some(p) = port {
        c.arg("-p").arg(p.to_string());
    }
    c.arg("-o").arg("ConnectTimeout=10");
    c.arg(target).arg(cmd);
    let out = c.output().map_err(|e| format!("ssh spawn failed: {e}"))?;
    if !out.status.success() {
        return Err(format!(
            "ssh {target} failed ({}): {}",
            out.status,
            String::from_utf8_lossy(&out.stderr)
        ));
    }
    Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
}

fn ch_count_events(host: &str, ch_user: &str, ch_pass: &str, tag_prefix: &str) -> Result<u64, String> {
    let sql = format!(
        "SELECT count() FROM zerotrack.zt_events FINAL WHERE app_id = '{APP_ID}' AND startsWith(user_id, '{tag_prefix}')"
    );
    let out = Command::new("curl")
        .args([
            "-fsS",
            "--max-time",
            "15",
            "-H",
            &format!("X-ClickHouse-User: {ch_user}"),
            "-H",
            &format!("X-ClickHouse-Key: {ch_pass}"),
            "--data-binary",
            &sql,
            &format!("http://{host}:18123/"),
        ])
        .output()
        .map_err(|e| e.to_string())?;
    if !out.status.success() {
        return Err(format!(
            "CH query {host} failed: {}",
            String::from_utf8_lossy(&out.stderr)
        ));
    }
    let s = String::from_utf8_lossy(&out.stdout).trim().to_string();
    s.parse::<u64>()
        .map_err(|e| format!("parse CH count '{s}' from {host}: {e}"))
}

#[allow(clippy::too_many_arguments)]
async fn run_virtual_client(
    http: Client,
    client_idx: usize,
    user_id: String,
    primary: String,
    fallback: String,
    events_to_write: usize,
    batches_ok: Arc<AtomicU64>,
    wire_bytes: Arc<AtomicU64>,
    failovers: Arc<AtomicU64>,
) -> Result<String, String> {
    let dir = PathBuf::from(format!("/tmp/zt_ha_client_{}_{}", std::process::id(), client_idx));
    let _ = std::fs::remove_dir_all(&dir);

    let mut store_cfg = StoreConfig::new(dir.clone(), APP_ID, vec![0x42u8; 32]);
    store_cfg.target_chunk_raw_bytes = 32 * 1024;
    store_cfg.soft_watermark = 96 * 1024;

    let rt_cfg = RuntimeConfig {
        max_envelope_bytes: 512 * 1024,
        critical_debounce_ms: 50,
        urgent_interval_ms: 1_000,
        ..Default::default()
    };

    let core = ZeroTrackCore::open(CoreConfig {
        store: store_cfg,
        endpoint_url: primary.clone(),
        fallback_endpoints: vec![fallback.clone()],
        config_verify_pub_key: None,
        initial_runtime_config: rt_cfg,
    })
    .map_err(|e| format!("open core {client_idx}: {e}"))?;
    core.set_user_id(&user_id);

    let boot_hex: String = core.boot_id().iter().map(|b| format!("{b:02x}")).collect();
    let payload_template = format!(
        "{{\"client\":{client_idx},\"region_test\":\"jp_us2_ha\",\"msg\":\"zerotrack_replicated_stress_payload_0123456789abcdef\"}}"
    );

    let mut written = 0usize;
    let chunk_step = (events_to_write / 5).max(1);
    let mut last_endpoint = primary.clone();

    while written < events_to_write {
        let end = (written + chunk_step).min(events_to_write);
        for i in written..end {
            let prio = if i % 50 == 0 {
                Priority::Critical
            } else if i % 5 == 0 {
                Priority::Urgent
            } else {
                Priority::Normal
            };
            core.track("ha_stress", payload_template.as_bytes(), prio)
                .map_err(|e| format!("track {client_idx}: {e}"))?;
        }
        written = end;
        if written == events_to_write {
            core.flush();
        }

        // Pump scheduler until either caught up (or still more to write)
        loop {
            match core.next_directive().map_err(|e| e.to_string())? {
                UploadDirective::Idle { .. } => break,
                UploadDirective::Wait { delay_ms, .. } => {
                    if written < events_to_write && delay_ms > 200 {
                        break; // go write next chunk while waiting
                    }
                    tokio::time::sleep(Duration::from_millis(delay_ms.min(500))).await;
                }
                UploadDirective::RefreshAuth => return Err("unexpected RefreshAuth".into()),
                UploadDirective::SendBatch { batch } => {
                    if batch.endpoint_url != last_endpoint {
                        failovers.fetch_add(1, Ordering::Relaxed);
                        last_endpoint = batch.endpoint_url.clone();
                    }
                    let t0 = Instant::now();
                    let resp = http
                        .post(&batch.endpoint_url)
                        .header("Content-Type", "application/vnd.zerotrack.envelope+octet-stream")
                        .body(batch.body.clone())
                        .send()
                        .await;
                    let lat_ms = t0.elapsed().as_millis() as u32;
                    match resp {
                        Ok(r) => {
                            let code = r.status().as_u16();
                            let body_text = r.text().await.unwrap_or_default();
                            if code == 200 {
                                let json: Value = serde_json::from_str(&body_text)
                                    .map_err(|e| format!("bad JSON from {}: {e}", batch.endpoint_url))?;
                                let ack_hex = json["acked_batch_digest"]
                                    .as_str()
                                    .ok_or("missing acked_batch_digest")?;
                                let dig = hex_decode_32(ack_hex)?;
                                core.report_outcome(
                                    batch.lease_gen,
                                    UploadOutcome::Committed {
                                        acked_batch_digest: dig,
                                        server_time_ms: json["server_ts"].as_i64(),
                                        signed_config_raw: None,
                                        latency_ms: lat_ms,
                                    },
                                )
                                .map_err(|e| e.to_string())?;
                                batches_ok.fetch_add(1, Ordering::Relaxed);
                                wire_bytes.fetch_add(batch.body.len() as u64, Ordering::Relaxed);
                            } else {
                                core.report_outcome(
                                    batch.lease_gen,
                                    UploadOutcome::RetryableError {
                                        http_status: Some(code),
                                        error_code: None,
                                        retry_after_ms: None,
                                        latency_ms: lat_ms,
                                    },
                                )
                                .map_err(|e| e.to_string())?;
                            }
                        }
                        Err(_) => {
                            core.report_outcome(
                                batch.lease_gen,
                                UploadOutcome::RetryableError {
                                    http_status: None,
                                    error_code: None,
                                    retry_after_ms: None,
                                    latency_ms: lat_ms,
                                },
                            )
                            .map_err(|e| e.to_string())?;
                        }
                    }
                }
            }
        }
    }

    let _ = std::fs::remove_dir_all(&dir);
    Ok(boot_hex)
}

async fn verify_admin_health(
    http: &Client,
    base_url: &str,
    admin_token: &str,
    user_id: &str,
    expected_events: u64,
) -> Result<(), String> {
    let url = format!("{base_url}/v1/admin/user-health?app_id={APP_ID}&user_id={user_id}");
    let mut last_err = String::new();
    for _ in 0..20 {
        let resp = match http
            .get(&url)
            .header("X-ZT-Admin-Token", admin_token)
            .send()
            .await
        {
            Ok(r) => r,
            Err(e) => {
                last_err = format!("health GET {url}: {e}");
                tokio::time::sleep(Duration::from_millis(500)).await;
                continue;
            }
        };
        if resp.status().as_u16() != 200 {
            last_err = format!("health {url} returned {}", resp.status());
            tokio::time::sleep(Duration::from_millis(500)).await;
            continue;
        }
        let rows: Value = resp.json().await.map_err(|e| e.to_string())?;
        if let Some(row) = rows.as_array().and_then(|arr| arr.first()) {
            let max_seq = row["client_max_seq"].as_u64().unwrap_or(0);
            let recv = row["server_received_events"].as_u64().unwrap_or(0);
            let delta = row["unexplained_delta"].as_i64().unwrap_or(-1);
            let status = row["health_status"].as_str().unwrap_or("");
            if max_seq == expected_events && recv == expected_events && delta == 0 && status == "HEALTHY" {
                return Ok(());
            }
            last_err = format!(
                "health mismatch for {user_id} on {base_url}: max_seq={max_seq}, recv={recv}, delta={delta}, status={status}"
            );
        } else {
            last_err = format!("no health row yet for {user_id} on {base_url}");
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    Err(last_err)
}

async fn wait_replication_converge(
    env: &ClusterEnv,
    run_tag: &str,
    expected: u64,
) -> Result<(u64, u64, f64), String> {
    let t0 = Instant::now();
    for _ in 0..60 {
        let jp = ch_count_events(&env.jp_host, &env.ch_user, &env.ch_pass, run_tag).unwrap_or(0);
        let us2 = ch_count_events(&env.us2_host, &env.ch_user, &env.ch_pass, run_tag).unwrap_or(0);
        if jp == expected && us2 == expected {
            return Ok((jp, us2, t0.elapsed().as_secs_f64()));
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    let jp = ch_count_events(&env.jp_host, &env.ch_user, &env.ch_pass, run_tag).unwrap_or(0);
    let us2 = ch_count_events(&env.us2_host, &env.ch_user, &env.ch_pass, run_tag).unwrap_or(0);
    Err(format!(
        "replication did not converge to {expected}: JP={jp}, US2={us2}"
    ))
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let env = ClusterEnv::from_env();
    let jp_ssh = format!("{}@{}", env.jp_ssh_user, env.jp_host);
    let us2_ssh = format!("{}@{}", env.us2_ssh_user, env.us2_host);
    let run_tag = format!("run{}_", std::process::id());

    let http = Client::builder()
        .timeout(Duration::from_secs(12))
        .connect_timeout(Duration::from_secs(4))
        .build()?;

    println!("================================================================");
    println!("ZeroTrack Cross-Continent HA ClickHouse Stress & Chaos Test");
    println!("Node 1 (JP)  : {} + ClickHouse Replicated (replica=jp)", env.jp_base);
    println!("Node 2 (US2) : {} + ClickHouse Replicated (replica=us2)", env.us2_base);
    println!("Run Tag      : {run_tag}");
    println!("================================================================");

    // =========================================================================
    // PHASE 1: Active-Active High-Concurrency Stress (20 clients x 5,000 = 100,000 events)
    // =========================================================================
    println!("\n[PHASE 1] Active-Active Stress: 20 concurrent clients x 5,000 = 100,000 events (10 -> JP, 10 -> US2)");
    let p1_batches = Arc::new(AtomicU64::new(0));
    let p1_wire = Arc::new(AtomicU64::new(0));
    let p1_failovers = Arc::new(AtomicU64::new(0));
    let t0 = Instant::now();

    let mut tasks = Vec::new();
    let mut p1_users = Vec::new();
    for i in 0..20 {
        let uid = format!("{run_tag}p1_u{i}");
        p1_users.push(uid.clone());
        let (pri, fb) = if i % 2 == 0 {
            (env.jp_ingest.clone(), env.us2_ingest.clone())
        } else {
            (env.us2_ingest.clone(), env.jp_ingest.clone())
        };
        tasks.push(tokio::spawn(run_virtual_client(
            http.clone(),
            i,
            uid,
            pri,
            fb,
            5_000,
            Arc::clone(&p1_batches),
            Arc::clone(&p1_wire),
            Arc::clone(&p1_failovers),
        )));
    }
    for t in tasks {
        t.await??;
    }
    let p1_sec = t0.elapsed().as_secs_f64();
    let (jp_c1, us2_c1, rep1_sec) = wait_replication_converge(&env, &run_tag, 100_000).await?;
    verify_admin_health(&http, &env.jp_base, &env.admin_token, &p1_users[0], 5_000).await?;
    verify_admin_health(&http, &env.us2_base, &env.admin_token, &p1_users[0], 5_000).await?;
    println!(
        "[PASS] PHASE 1: 100,000 events ingested in {:.2}s ({:.0} events/s, {} batches, {:.2} MiB wire) | CH Replicated: JP={jp_c1}, US2={us2_c1} (converged in {:.2}s) | Cross-node /user-health HEALTHY!",
        p1_sec,
        100_000.0 / p1_sec,
        p1_batches.load(Ordering::Relaxed),
        p1_wire.load(Ordering::Relaxed) as f64 / (1024.0 * 1024.0),
        rep1_sec
    );

    // =========================================================================
    // PHASE 2: SPOF CHAOS #1 — Kill JP zt-ingest Gateway! Clients (Primary=JP) auto-failover to US2!
    // =========================================================================
    println!("\n[PHASE 2] SPOF Chaos #1: Stopping JP zt-ingest while 4 clients (Primary=JP, Fallback=US2) send 20,000 events...");
    ssh_exec(&jp_ssh, env.jp_ssh_port, "systemctl stop zerotrack-ingest.service")?;

    let p2_batches = Arc::new(AtomicU64::new(0));
    let p2_wire = Arc::new(AtomicU64::new(0));
    let p2_failovers = Arc::new(AtomicU64::new(0));
    let t2 = Instant::now();
    let mut p2_tasks = Vec::new();
    let mut p2_users = Vec::new();
    for i in 0..4 {
        let uid = format!("{run_tag}p2_u{i}");
        p2_users.push(uid.clone());
        p2_tasks.push(tokio::spawn(run_virtual_client(
            http.clone(),
            100 + i,
            uid,
            env.jp_ingest.clone(),
            env.us2_ingest.clone(),
            5_000,
            Arc::clone(&p2_batches),
            Arc::clone(&p2_wire),
            Arc::clone(&p2_failovers),
        )));
    }
    for t in p2_tasks {
        t.await??;
    }
    let p2_sec = t2.elapsed().as_secs_f64();
    let (jp_c2, us2_c2, rep2_sec) = wait_replication_converge(&env, &run_tag, 120_000).await?;
    // Restore JP zt-ingest
    ssh_exec(&jp_ssh, env.jp_ssh_port, "systemctl start zerotrack-ingest.service && sleep 1")?;
    verify_admin_health(&http, &env.jp_base, &env.admin_token, &p2_users[0], 5_000).await?;
    println!(
        "[PASS] PHASE 2: JP Gateway DOWN -> clients auto-failed over ({} failovers) to US2, 20,000 events in {:.2}s | Replicated back to JP CH: JP={jp_c2}, US2={us2_c2} ({:.2}s)!",
        p2_failovers.load(Ordering::Relaxed),
        p2_sec,
        rep2_sec
    );

    // =========================================================================
    // PHASE 3: SPOF CHAOS #2 — Kill JP ClickHouse Server (Keeper stays alive)!
    //          JP zt-ingest MUST seamlessly failover its DB writes to US2 ClickHouse!
    // =========================================================================
    println!("\n[PHASE 3] SPOF Chaos #2: Stopping JP clickhouse-server while clients send 20,000 events directly to JP zt-ingest...");
    ssh_exec(&jp_ssh, env.jp_ssh_port, "systemctl stop zerotrack-clickhouse.service")?;

    let p3_batches = Arc::new(AtomicU64::new(0));
    let p3_wire = Arc::new(AtomicU64::new(0));
    let p3_failovers = Arc::new(AtomicU64::new(0));
    let t3 = Instant::now();
    let mut p3_tasks = Vec::new();
    let mut p3_users = Vec::new();
    for i in 0..4 {
        let uid = format!("{run_tag}p3_u{i}");
        p3_users.push(uid.clone());
        // Primary = JP zt-ingest! Because JP zt-ingest fails over its DB sink to US2 CH,
        // clients should NOT even need to leave JP zt-ingest (0 client failovers)!
        p3_tasks.push(tokio::spawn(run_virtual_client(
            http.clone(),
            200 + i,
            uid,
            env.jp_ingest.clone(),
            env.us2_ingest.clone(),
            5_000,
            Arc::clone(&p3_batches),
            Arc::clone(&p3_wire),
            Arc::clone(&p3_failovers),
        )));
    }
    for t in p3_tasks {
        t.await??;
    }
    let p3_sec = t3.elapsed().as_secs_f64();
    let us2_while_jp_down = ch_count_events(&env.us2_host, &env.ch_user, &env.ch_pass, &run_tag)?;
    assert_eq!(us2_while_jp_down, 140_000, "US2 CH should hold all 140,000 events while JP CH is stopped");
    // Query admin health via JP zt-ingest while JP CH is STILL down -> proves read failover too!
    verify_admin_health(&http, &env.jp_base, &env.admin_token, &p3_users[0], 5_000).await?;

    // Now restart JP ClickHouse and verify automatic catch-up replication from US2 -> JP!
    println!("  Restarting JP clickhouse-server and verifying automatic catch-up from US2 -> JP...");
    ssh_exec(&jp_ssh, env.jp_ssh_port, "systemctl start zerotrack-clickhouse.service")?;
    let (jp_c3, us2_c3, rep3_sec) = wait_replication_converge(&env, &run_tag, 140_000).await?;
    println!(
        "[PASS] PHASE 3: JP ClickHouse DOWN -> JP zt-ingest failed over DB writes+reads to US2 CH seamlessly ({} client failovers, {:.2}s)! After JP CH restart, auto-caught up to JP={jp_c3}, US2={us2_c3} in {:.2}s!",
        p3_failovers.load(Ordering::Relaxed),
        p3_sec,
        rep3_sec
    );

    // =========================================================================
    // PHASE 4: SPOF CHAOS #3 — Kill ENTIRE US2 Node (BOTH zt-ingest AND clickhouse-server)!
    //          Clients (Primary=US2) failover to JP, then US2 recovers & auto-syncs all missed data!
    // =========================================================================
    println!("\n[PHASE 4] SPOF Chaos #3: Stopping ENTIRE US2 stack (zt-ingest + clickhouse-server) while clients (Primary=US2) send 20,000 events...");
    ssh_exec(
        &us2_ssh,
        env.us2_ssh_port,
        "sudo systemctl stop zerotrack-ingest.service zerotrack-clickhouse.service",
    )?;

    let p4_batches = Arc::new(AtomicU64::new(0));
    let p4_wire = Arc::new(AtomicU64::new(0));
    let p4_failovers = Arc::new(AtomicU64::new(0));
    let t4 = Instant::now();
    let mut p4_tasks = Vec::new();
    let mut p4_users = Vec::new();
    for i in 0..4 {
        let uid = format!("{run_tag}p4_u{i}");
        p4_users.push(uid.clone());
        p4_tasks.push(tokio::spawn(run_virtual_client(
            http.clone(),
            300 + i,
            uid,
            env.us2_ingest.clone(),
            env.jp_ingest.clone(),
            5_000,
            Arc::clone(&p4_batches),
            Arc::clone(&p4_wire),
            Arc::clone(&p4_failovers),
        )));
    }
    for t in p4_tasks {
        t.await??;
    }
    let p4_sec = t4.elapsed().as_secs_f64();
    let jp_while_us2_down = ch_count_events(&env.jp_host, &env.ch_user, &env.ch_pass, &run_tag)?;
    assert_eq!(jp_while_us2_down, 160_000, "JP CH should hold all 160,000 events while US2 is completely down");

    println!("  Restarting US2 ClickHouse + zt-ingest and verifying automatic catch-up from JP -> US2...");
    ssh_exec(
        &us2_ssh,
        env.us2_ssh_port,
        "sudo systemctl start zerotrack-clickhouse.service zerotrack-ingest.service",
    )?;
    let (jp_c4, us2_c4, rep4_sec) = wait_replication_converge(&env, &run_tag, 160_000).await?;
    verify_admin_health(&http, &env.us2_base, &env.admin_token, &p4_users[0], 5_000).await?;
    println!(
        "[PASS] PHASE 4: Entire US2 node DOWN -> clients auto-failed over ({} failovers) to JP, 20,000 events in {:.2}s! After US2 restart, auto-caught up to JP={jp_c4}, US2={us2_c4} in {:.2}s!",
        p4_failovers.load(Ordering::Relaxed),
        p4_sec,
        rep4_sec
    );

    println!("\n================================================================");
    println!("ALL 4 HA STRESS & SPOF CHAOS PHASES PASSED 100%!");
    println!("Final Verified Deduplicated Total: JP ClickHouse = {jp_c4}, US2 ClickHouse = {us2_c4} (expected 160,000, 0 loss, 0 dup!)");
    println!("================================================================");
    Ok(())
}
