use std::collections::HashMap;
use std::env;
use std::fs::OpenOptions;
use std::os::fd::AsRawFd;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;
use zerotrack_daemon::{
    generate_instance_id, ControlPlane, DaemonConfig, DaemonEngine, DaemonMetricsSnapshot,
    DAEMON_SEMVER,
};

fn decode_hex_32(hex: &str) -> Result<Vec<u8>, String> {
    let s = hex.trim();
    if s.len() != 64 {
        return Err(format!("expected 64 hex chars, got {}", s.len()));
    }
    let mut out = Vec::with_capacity(32);
    for i in 0..32 {
        let byte = u8::from_str_radix(&s[i * 2..i * 2 + 2], 16).map_err(|e| e.to_string())?;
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
        let key = decode_hex_32(key_hex)?;
        map.insert((app_id.to_string(), key_id), key);
    }
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let args: Vec<String> = env::args().collect();
    let get_arg = |flag: &str| -> Option<String> {
        args.windows(2)
            .find(|w| w.first().map(String::as_str) == Some(flag))
            .and_then(|w| w.get(1).cloned())
    };

    let mut cfg = DaemonConfig::default();
    if let Some(root) = get_arg("--root") {
        cfg.root_dir = PathBuf::from(root);
    }
    if let Some(idle) = get_arg("--auto-exit-idle-secs").and_then(|s| s.parse().ok()) {
        cfg.auto_exit_idle_secs = idle;
    }
    if let Some(ep) = get_arg("--endpoint").or_else(|| env::var("ZEROTRACK_ENDPOINT").ok()) {
        cfg.primary_endpoint = Some(ep);
    }
    if let Some(fbs) = get_arg("--fallbacks").or_else(|| env::var("ZEROTRACK_FALLBACKS").ok()) {
        cfg.fallback_endpoints = fbs
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .collect();
    }
    if let Some(bind) = get_arg("--metrics-bind").or_else(|| env::var("ZEROTRACK_METRICS_BIND").ok())
    {
        cfg.metrics_bind = Some(bind);
    }
    if let Some(app_keys_file) =
        get_arg("--app-keys-file").or_else(|| env::var("ZEROTRACK_APP_KEYS_FILE").ok())
    {
        match std::fs::read_to_string(&app_keys_file)
            .map_err(|e| e.to_string())
            .and_then(|s| parse_app_key_spec(&s, &mut cfg.app_keys))
        {
            Ok(()) => {}
            Err(e) => {
                eprintln!("FATAL: failed to load ZEROTRACK_APP_KEYS_FILE '{app_keys_file}': {e}");
                std::process::exit(2);
            }
        }
    }
    if let Ok(app_keys_spec) = env::var("ZEROTRACK_APP_KEYS") {
        if let Err(e) = parse_app_key_spec(&app_keys_spec, &mut cfg.app_keys) {
            eprintln!("FATAL: invalid ZEROTRACK_APP_KEYS: {e}");
            std::process::exit(2);
        }
    }
    if let Ok(key_hex) = env::var("ZEROTRACK_DEVICE_KEY_HEX") {
        match decode_hex_32(&key_hex) {
            Ok(k) => cfg.default_device_key = k,
            Err(e) => {
                eprintln!("FATAL: invalid ZEROTRACK_DEVICE_KEY_HEX: {e}");
                std::process::exit(2);
            }
        }
    } else if let Ok(key_file) = env::var("ZEROTRACK_DEVICE_KEY_FILE") {
        match std::fs::read_to_string(&key_file).and_then(|s| {
            decode_hex_32(&s).map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))
        }) {
            Ok(k) => cfg.default_device_key = k,
            Err(e) => {
                eprintln!("FATAL: failed to read ZEROTRACK_DEVICE_KEY_FILE '{key_file}': {e}");
                std::process::exit(2);
            }
        }
    }
    if cfg.app_keys.is_empty() && cfg.default_device_key.len() != 32 {
        eprintln!(
            "FATAL: no encryption key configured. Provide ZEROTRACK_APP_KEYS_FILE / ZEROTRACK_APP_KEYS \
             (app_id:key_id:64hex) or ZEROTRACK_DEVICE_KEY_FILE / ZEROTRACK_DEVICE_KEY_HEX."
        );
        std::process::exit(2);
    }

    let instance_id = generate_instance_id();
    let metrics = Arc::new(Mutex::new(DaemonMetricsSnapshot {
        version: DAEMON_SEMVER.to_string(),
        instance_id: instance_id.clone(),
        ..Default::default()
    }));
    let shutdown_flag = Arc::new(AtomicBool::new(false));
    let wake_flag = Arc::new(AtomicBool::new(false));

    let control_dir = cfg.root_dir.join("control");
    let _ctrl = match ControlPlane::start(
        &control_dir,
        instance_id,
        Arc::clone(&metrics),
        Arc::clone(&shutdown_flag),
        Arc::clone(&wake_flag),
    ) {
        Ok(c) => c,
        Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
            // Another instance won `.daemon.lock`; exit cleanly (P0-1 / §6.1).
            std::process::exit(0);
        }
        Err(e) => {
            eprintln!("FATAL: failed to start control plane: {e}");
            std::process::exit(1);
        }
    };

    if let Some(ref bind_addr) = cfg.metrics_bind {
        let addr = bind_addr.clone();
        let m = Arc::clone(&metrics);
        let sh = Arc::clone(&shutdown_flag);
        tokio::spawn(async move {
            if let Ok(listener) = TcpListener::bind(&addr).await {
                while !sh.load(Ordering::Acquire) {
                    if let Ok((mut sock, _)) = listener.accept().await {
                        let body = m.lock().render_prometheus();
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: text/plain; version=0.0.4\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            body.len(),
                            body
                        );
                        let _ = sock.write_all(resp.as_bytes()).await;
                    }
                }
            }
        });
    }

    let mut engine = match DaemonEngine::new(cfg.clone(), Arc::clone(&metrics)) {
        Ok(e) => e,
        Err(e) => {
            eprintln!("FATAL: failed to initialize DaemonEngine: {e}");
            std::process::exit(1);
        }
    };

    let tick = Duration::from_millis(cfg.tick_interval_ms.clamp(20, 1000));
    while !shutdown_flag.load(Ordering::Acquire) {
        let _ = engine.tick_once().await;

        if engine.should_idle_exit() {
            // P1-2: Synchronize idle-exit decision under `.spawn.lock` so we never miss a new publisher!
            let spawn_lock = OpenOptions::new()
                .create(true)
                .read(true)
                .write(true)
                .truncate(false)
                .open(control_dir.join(".spawn.lock"));
            if let Ok(lock_f) = spawn_lock {
                let rc = unsafe { libc::flock(lock_f.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
                if rc == 0 {
                    let _ = engine.tick_once().await;
                    if engine.should_idle_exit() {
                        break;
                    }
                }
            }
        }

        if wake_flag.swap(false, Ordering::AcqRel) {
            continue;
        }
        tokio::time::sleep(tick).await;
    }
}
