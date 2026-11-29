use std::collections::HashMap;
use std::env;
use std::net::SocketAddr;

use zt_ingest::server::{build_router, IngestServerConfig, IngestState};

fn main() {
    let workers: usize = env::var("ZT_WORKER_THREADS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(4)
        .clamp(1, 16);
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(workers)
        .enable_all()
        .build()
        .expect("tokio runtime");
    rt.block_on(async_main(workers));
}

fn decode_hex_key(hex: &str) -> Result<Vec<u8>, String> {
    let s = hex.trim();
    if s.len() != 64 {
        return Err(format!("expected 64 hex chars (32B key), got {}", s.len()));
    }
    let mut out = Vec::with_capacity(32);
    for i in 0..32 {
        let byte = u8::from_str_radix(&s[i * 2..i * 2 + 2], 16)
            .map_err(|e| format!("invalid hex byte at {}: {e}", i * 2))?;
        out.push(byte);
    }
    Ok(out)
}

fn parse_app_key_spec(
    spec: &str,
    map: &mut HashMap<(String, u16), Vec<u8>>,
) -> Result<(), String> {
    for raw in spec.split([',', '\n']) {
        let line = raw.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let mut parts = line.splitn(3, ':');
        let app_id = parts
            .next()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| format!("missing app_id in key entry: {line}"))?;
        let key_id: u16 = parts
            .next()
            .ok_or_else(|| format!("missing key_id in key entry: {line}"))?
            .trim()
            .parse()
            .map_err(|e| format!("invalid key_id in '{line}': {e}"))?;
        let key_hex = parts
            .next()
            .ok_or_else(|| format!("missing key hex in key entry: {line}"))?;
        let key = decode_hex_key(key_hex)?;
        map.insert((app_id.to_string(), key_id), key);
    }
    Ok(())
}

async fn async_main(workers: usize) {
    let args: Vec<String> = env::args().collect();
    let allow_memory_sink = args.iter().any(|a| a == "--allow-memory-sink")
        || matches!(
            env::var("ZT_ALLOW_MEMORY_SINK").as_deref(),
            Ok("1") | Ok("true") | Ok("TRUE")
        );

    let bind = env::var("ZT_BIND").unwrap_or_else(|_| "0.0.0.0:8080".into());
    let admin_token = env::var("ZT_ADMIN_TOKEN").unwrap_or_else(|_| "zt-dev-admin".into());
    let batch_flush_ms: u64 = env::var("ZT_BATCH_FLUSH_MS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(200)
        .clamp(10, 2_000);
    let clickhouse_dsns: Vec<String> = env::var("ZT_DB_DSNS")
        .or_else(|_| env::var("ZT_DB_DSN"))
        .map(|s| {
            s.split(',')
                .map(str::trim)
                .filter(|x| !x.is_empty())
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default();
    if clickhouse_dsns.is_empty() && !allow_memory_sink {
        eprintln!(
            "FATAL: ZT_DB_DSNS / ZT_DB_DSN is not configured. Refusing to silently fall back to non-durable MemorySink. \
             Pass --allow-memory-sink or ZT_ALLOW_MEMORY_SINK=1 explicitly for dev/testing."
        );
        std::process::exit(2);
    }

    let clickhouse_db = env::var("ZT_DB_NAME").unwrap_or_else(|_| "zerotrack".into());
    let clickhouse_user = env::var("ZT_DB_USER").ok();
    let clickhouse_password = env::var("ZT_DB_PASSWORD").ok();

    let mut app_keys = HashMap::new();
    if let Ok(path) = env::var("ZT_APP_KEYS_FILE") {
        let content = std::fs::read_to_string(&path).unwrap_or_else(|e| {
            eprintln!("FATAL: failed to read ZT_APP_KEYS_FILE '{path}': {e}");
            std::process::exit(2);
        });
        if let Err(e) = parse_app_key_spec(&content, &mut app_keys) {
            eprintln!("FATAL: invalid ZT_APP_KEYS_FILE '{path}': {e}");
            std::process::exit(2);
        }
    }
    if let Ok(spec) = env::var("ZT_APP_KEYS") {
        if let Err(e) = parse_app_key_spec(&spec, &mut app_keys) {
            eprintln!("FATAL: invalid ZT_APP_KEYS: {e}");
            std::process::exit(2);
        }
    }
    if app_keys.is_empty() {
        let app_ids_raw = env::var("ZT_APP_IDS")
            .or_else(|_| env::var("ZT_DEMO_APP_ID"))
            .unwrap_or_else(|_| "luluchat-android,zerotrack-smoke".into());
        for id in app_ids_raw.split(',').map(str::trim).filter(|s| !s.is_empty()) {
            app_keys.insert((id.to_string(), 1u16), vec![0x42u8; 32]);
        }
        eprintln!(
            "[WARN] Using demo keys for ZT_APP_IDS; configure ZT_APP_KEYS or ZT_APP_KEYS_FILE in production."
        );
    }

    let mode = if clickhouse_dsns.is_empty() {
        "MemorySink(EXPLICIT_DEV_ONLY)".to_string()
    } else {
        format!("ClickHouseHA({:?}, db={clickhouse_db})", clickhouse_dsns)
    };

    let cfg = IngestServerConfig {
        app_keys,
        admin_token,
        batch_flush_ms,
        clickhouse_dsns,
        clickhouse_db,
        clickhouse_user,
        clickhouse_password,
        ..Default::default()
    };

    let state = IngestState::new(cfg);
    let app = build_router(state);

    let addr: SocketAddr = bind.parse().expect("valid ZT_BIND address");
    println!(
        "ZeroTrack Ingest v0.3.2 listening on http://{addr} [workers={workers}, flush={batch_flush_ms}ms, sink={mode}]"
    );
    let listener = tokio::net::TcpListener::bind(addr).await.expect("bind failed");
    axum::serve(listener, app).await.expect("serve failed");
}
