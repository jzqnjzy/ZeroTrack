use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::net::{UnixDatagram, UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::Duration;

use parking_lot::Mutex;
use serde::Serialize;

pub const DAEMON_SEMVER: &str = env!("CARGO_PKG_VERSION");

#[derive(Debug, Clone, Default, Serialize)]
pub struct DaemonMetricsSnapshot {
    pub version: String,
    pub instance_id: String,
    pub active_boots: usize,
    pub orphan_boots_reaped: u64,
    pub segments_sealed_zts: u64,
    pub batches_acked: u64,
    pub batches_retried: u64,
    pub batches_split_413: u64,
    pub events_acked: u64,
    pub events_evicted_quota: u64,
    pub quarantined_segments: u64,
    pub boot_errors: u64,
    pub spool_backlog_bytes: u64,
}

impl DaemonMetricsSnapshot {
    pub fn render_prometheus(&self) -> String {
        format!(
            "# HELP zerotrack_daemon_active_boots Active boot directories tracked by daemon\n\
             # TYPE zerotrack_daemon_active_boots gauge\n\
             zerotrack_daemon_active_boots {}\n\
             # HELP zerotrack_daemon_orphan_boots_reaped_total Orphan boot directories fully drained and removed\n\
             # TYPE zerotrack_daemon_orphan_boots_reaped_total counter\n\
             zerotrack_daemon_orphan_boots_reaped_total {}\n\
             # HELP zerotrack_daemon_events_acked_total Total events durably acknowledged by ingest\n\
             # TYPE zerotrack_daemon_events_acked_total counter\n\
             zerotrack_daemon_events_acked_total {}\n\
             # HELP zerotrack_daemon_batches_acked_total Total envelopes acknowledged by ingest\n\
             # TYPE zerotrack_daemon_batches_acked_total counter\n\
             zerotrack_daemon_batches_acked_total {}\n\
             # HELP zerotrack_daemon_batches_retried_total Total retryable batch attempts\n\
             # TYPE zerotrack_daemon_batches_retried_total counter\n\
             zerotrack_daemon_batches_retried_total {}\n\
             # HELP zerotrack_daemon_dropped_quota_total Total events evicted due to disk quota\n\
             # TYPE zerotrack_daemon_dropped_quota_total counter\n\
             zerotrack_daemon_dropped_quota_total {}\n\
             # HELP zerotrack_daemon_quarantined_segments_total Corrupted sealed segments quarantined\n\
             # TYPE zerotrack_daemon_quarantined_segments_total counter\n\
             zerotrack_daemon_quarantined_segments_total {}\n\
             # HELP zerotrack_daemon_boot_errors_total Isolated single-boot processing errors\n\
             # TYPE zerotrack_daemon_boot_errors_total counter\n\
             zerotrack_daemon_boot_errors_total {}\n\
             # HELP zerotrack_daemon_spool_backlog_bytes Pending ciphertext backlog bytes\n\
             # TYPE zerotrack_daemon_spool_backlog_bytes gauge\n\
             zerotrack_daemon_spool_backlog_bytes {}\n",
            self.active_boots,
            self.orphan_boots_reaped,
            self.events_acked,
            self.batches_acked,
            self.batches_retried,
            self.events_evicted_quota,
            self.quarantined_segments,
            self.boot_errors,
            self.spool_backlog_bytes
        )
    }
}

pub struct ControlPlane {
    _daemon_lock: File,
    control_sock_path: PathBuf,
    notify_sock_path: PathBuf,
    shutdown_flag: Arc<AtomicBool>,
    listener_join: Option<JoinHandle<()>>,
    notify_join: Option<JoinHandle<()>>,
}

impl ControlPlane {
    /// Acquire exclusive single-instance `.daemon.lock` (`flock`) and bind `.daemon.sock` + `.notify.sock`.
    pub fn start(
        control_dir: &Path,
        instance_id: String,
        metrics: Arc<Mutex<DaemonMetricsSnapshot>>,
        shutdown_flag: Arc<AtomicBool>,
        wake_flag: Arc<AtomicBool>,
    ) -> io::Result<Self> {
        fs::create_dir_all(control_dir)?;
        let lock_path = control_dir.join(".daemon.lock");
        let daemon_lock = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&lock_path)?;

        // SAFETY: `daemon_lock` is a valid open fd.
        let rc = unsafe { libc::flock(daemon_lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
        if rc != 0 {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "another zerotrack-daemon instance holds .daemon.lock",
            ));
        }

        let control_sock_path = control_dir.join(".daemon.sock");
        let _ = fs::remove_file(&control_sock_path);
        let listener = UnixListener::bind(&control_sock_path)?;
        listener.set_nonblocking(true)?;

        let notify_sock_path = control_dir.join(".notify.sock");
        let _ = fs::remove_file(&notify_sock_path);
        let notify = UnixDatagram::bind(&notify_sock_path)?;
        notify.set_nonblocking(true)?;

        let sh1 = Arc::clone(&shutdown_flag);
        let m1 = Arc::clone(&metrics);
        let inst = instance_id.clone();
        let listener_join = thread::Builder::new()
            .name("zt-daemon-ctrl".into())
            .spawn(move || {
                while !sh1.load(Ordering::Acquire) {
                    match listener.accept() {
                        Ok((stream, _)) => {
                            handle_control_client(stream, &inst, &m1, &sh1);
                        }
                        Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                            thread::sleep(Duration::from_millis(25));
                        }
                        Err(_) => {
                            thread::sleep(Duration::from_millis(50));
                        }
                    }
                }
            })?;

        let sh2 = Arc::clone(&shutdown_flag);
        let wf = Arc::clone(&wake_flag);
        let notify_join = thread::Builder::new()
            .name("zt-daemon-wake".into())
            .spawn(move || {
                let mut buf = [0u8; 64];
                while !sh2.load(Ordering::Acquire) {
                    match notify.recv(&mut buf) {
                        Ok(_) => {
                            wf.store(true, Ordering::Release);
                        }
                        Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                            thread::sleep(Duration::from_millis(20));
                        }
                        Err(_) => {
                            thread::sleep(Duration::from_millis(50));
                        }
                    }
                }
            })?;

        Ok(Self {
            _daemon_lock: daemon_lock,
            control_sock_path,
            notify_sock_path,
            shutdown_flag,
            listener_join: Some(listener_join),
            notify_join: Some(notify_join),
        })
    }
}

impl Drop for ControlPlane {
    fn drop(&mut self) {
        self.shutdown_flag.store(true, Ordering::Release);
        if let Some(j) = self.listener_join.take() {
            let _ = j.join();
        }
        if let Some(j) = self.notify_join.take() {
            let _ = j.join();
        }
        let _ = fs::remove_file(&self.control_sock_path);
        let _ = fs::remove_file(&self.notify_sock_path);
    }
}

fn handle_control_client(
    mut stream: UnixStream,
    instance_id: &str,
    metrics: &Arc<Mutex<DaemonMetricsSnapshot>>,
    shutdown_flag: &Arc<AtomicBool>,
) {
    // On BSD/macOS, accepted sockets inherit O_NONBLOCK from the non-blocking UnixListener;
    // reset to blocking before relying on `set_read_timeout` so immediate `read()` never spuriously fails with WouldBlock.
    let _ = stream.set_nonblocking(false);
    let _ = stream.set_read_timeout(Some(Duration::from_millis(200)));
    let _ = stream.set_write_timeout(Some(Duration::from_millis(200)));
    let mut buf = [0u8; 256];
    let Ok(n) = stream.read(&mut buf) else {
        return;
    };
    let Some(slice) = buf.get(0..n) else {
        return;
    };
    let Ok(line) = std::str::from_utf8(slice) else {
        return;
    };
    let cmd = line.trim();
    if cmd == "PING" {
        let reply = format!("PONG {DAEMON_SEMVER} {instance_id}\n");
        let _ = stream.write_all(reply.as_bytes());
    } else if cmd == "STATS" {
        let snap = metrics.lock().clone();
        if let Ok(json) = serde_json::to_string(&snap) {
            let _ = stream.write_all(json.as_bytes());
            let _ = stream.write_all(b"\n");
        }
    } else if let Some(new_ver) = cmd.strip_prefix("SHUTDOWN_UPGRADE ") {
        // P0-10: Peer UID authentication + strictly newer semver check before self-shutdown!
        if peer_uid_matches_self(&stream) && is_semver_strictly_newer(new_ver.trim(), DAEMON_SEMVER)
        {
            shutdown_flag.store(true, Ordering::Release);
            let _ = stream.write_all(b"OK SHUTTING_DOWN\n");
        } else {
            let _ = stream.write_all(b"ERR REJECTED\n");
        }
    } else {
        let _ = stream.write_all(b"ERR UNKNOWN\n");
    }
}

fn peer_uid_matches_self(stream: &UnixStream) -> bool {
    let my_uid = unsafe { libc::geteuid() };
    #[cfg(target_os = "macos")]
    {
        let mut euid: libc::uid_t = u32::MAX;
        let mut egid: libc::gid_t = u32::MAX;
        let rc = unsafe { libc::getpeereid(stream.as_raw_fd(), &mut euid, &mut egid) };
        rc == 0 && euid == my_uid
    }
    #[cfg(target_os = "linux")]
    {
        let mut cred = libc::ucred {
            pid: 0,
            uid: u32::MAX,
            gid: u32::MAX,
        };
        let mut len = std::mem::size_of::<libc::ucred>() as libc::socklen_t;
        let rc = unsafe {
            libc::getsockopt(
                stream.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_PEERCRED,
                (&mut cred as *mut libc::ucred).cast::<libc::c_void>(),
                &mut len,
            )
        };
        rc == 0 && cred.uid == my_uid
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    {
        let _ = (stream, my_uid);
        false
    }
}

pub fn parse_semver(s: &str) -> Option<(u64, u64, u64)> {
    let mut parts = s.trim().split('.');
    let major = parts.next()?.parse().ok()?;
    let minor = parts.next()?.parse().ok()?;
    let patch_raw = parts.next()?.split('-').next()?;
    let patch = patch_raw.parse().ok()?;
    Some((major, minor, patch))
}

pub fn is_semver_strictly_newer(candidate: &str, current: &str) -> bool {
    match (parse_semver(candidate), parse_semver(current)) {
        (Some(c), Some(cur)) => c > cur,
        _ => false,
    }
}
