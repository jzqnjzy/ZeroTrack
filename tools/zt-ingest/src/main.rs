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

async fn async_main(workers: usize) {
    let bind = env::var("ZT_BIND").unwrap_or_else(|_| "0.0.0.0:8080".into());
    let app_ids_raw = env::var("ZT_APP_IDS")
        .or_else(|_| env::var("ZT_DEMO_APP_ID"))
        .unwrap_or_else(|_| "luluchat-android,zerotrack-smoke".into());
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
    let clickhouse_db = env::var("ZT_DB_NAME").unwrap_or_else(|_| "zerotrack".into());
    let clickhouse_user = env::var("ZT_DB_USER").ok();
    let clickhouse_password = env::var("ZT_DB_PASSWORD").ok();

    let mut app_keys = HashMap::new();
    for id in app_ids_raw.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        app_keys.insert((id.to_string(), 1u16), vec![0x42u8; 32]);
    }

    let mode = if clickhouse_dsns.is_empty() {
        "MemorySink".to_string()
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
