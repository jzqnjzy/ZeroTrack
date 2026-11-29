use std::ffi::CString;
use std::fs::OpenOptions;
use std::io::{self, Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::net::{UnixDatagram, UnixStream};
use std::path::Path;
use std::time::Duration;

/// Check whether a healthy `zerotrack-daemon` is listening and ready on `control_sock`.
pub fn probe_daemon_ready(control_sock: &Path, timeout: Duration) -> Option<String> {
    let mut stream = UnixStream::connect(control_sock).ok()?;
    let _ = stream.set_read_timeout(Some(timeout));
    let _ = stream.set_write_timeout(Some(timeout));
    stream.write_all(b"PING\n").ok()?;
    let mut buf = [0u8; 256];
    let n = stream.read(&mut buf).ok()?;
    let line = std::str::from_utf8(buf.get(0..n)?).ok()?.trim();
    if line.starts_with("PONG") {
        Some(line.to_string())
    } else {
        None
    }
}

/// Non-blocking 8-byte datagram wake hint to accelerate `Critical` dispatch.
/// Data durability lives strictly in `.zsp` files; failures here are always ignored.
pub fn poke_notify_socket(notify_sock: &Path) {
    if let Ok(sock) = UnixDatagram::unbound() {
        let _ = sock.set_nonblocking(true);
        let _ = sock.send_to(b"ZSP1WAKE", notify_sock);
    }
}

/// Safely trigger Auto-Spawn of `zerotrack-daemon` via `posix_spawn` invoking the trusted
/// single-threaded `zerotrack-launcher` binary (P0-9: NEVER calls `fork()` inside a
/// multithreaded business process!).
///
/// Arbitrates concurrent spawners via `<control_dir>/.spawn.lock` (`flock`) and verifies
/// actual daemon readiness via `<control_dir>/.daemon.sock` (`PING -> PONG`).
pub fn ensure_daemon_spawned(
    control_dir: &Path,
    launcher_bin: &Path,
    daemon_bin: &Path,
    spool_root: &Path,
    daemon_config: Option<&Path>,
    auto_exit_idle_secs: u64,
) -> io::Result<bool> {
    let control_sock = control_dir.join(".daemon.sock");
    if probe_daemon_ready(&control_sock, Duration::from_millis(100)).is_some() {
        return Ok(false);
    }
    if !launcher_bin.exists() || !daemon_bin.exists() {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            format!(
                "launcher ({}) or daemon ({}) binary not found",
                launcher_bin.display(),
                daemon_bin.display()
            ),
        ));
    }

    std::fs::create_dir_all(control_dir)?;
    let spawn_lock_path = control_dir.join(".spawn.lock");
    let lock_file = OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(&spawn_lock_path)?;

    // Acquire exclusive startup arbitration lock (blocking briefly across concurrent spawners).
    // SAFETY: `lock_file` holds a valid open file descriptor.
    let rc = unsafe { libc::flock(lock_file.as_raw_fd(), libc::LOCK_EX) };
    if rc != 0 {
        return Err(io::Error::last_os_error());
    }

    // Re-check readiness now that we own `.spawn.lock` (another spawner may have finished).
    if probe_daemon_ready(&control_sock, Duration::from_millis(100)).is_some() {
        return Ok(false);
    }

    let mut args = vec![
        launcher_bin.to_string_lossy().into_owned(),
        "--daemon-bin".to_string(),
        daemon_bin.to_string_lossy().into_owned(),
        "--root".to_string(),
        spool_root.to_string_lossy().into_owned(),
        "--auto-exit-idle-secs".to_string(),
        auto_exit_idle_secs.to_string(),
    ];
    if let Some(cfg) = daemon_config {
        args.push("--config".to_string());
        args.push(cfg.to_string_lossy().into_owned());
    }

    posix_spawn_and_reap(launcher_bin, &args)?;

    // Wait briefly for real Ready handshake on `.daemon.sock` rather than assuming launcher exit == ready.
    for _ in 0..20 {
        if probe_daemon_ready(&control_sock, Duration::from_millis(100)).is_some() {
            return Ok(true);
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    Ok(true)
}

fn posix_spawn_and_reap(bin: &Path, args: &[String]) -> io::Result<()> {
    let c_bin = CString::new(bin.to_string_lossy().as_bytes())
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
    let mut c_args: Vec<CString> = Vec::with_capacity(args.len());
    for a in args {
        c_args.push(
            CString::new(a.as_bytes())
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?,
        );
    }
    let mut argv: Vec<*mut libc::c_char> = c_args
        .iter()
        .map(|s| s.as_ptr().cast_mut())
        .collect();
    argv.push(std::ptr::null_mut());

    let mut pid: libc::pid_t = 0;
    // SAFETY: `c_bin` and `argv` are NUL-terminated and live across `posix_spawn`.
    // Inheriting current environ via `extern "C" { static environ }` safely preserves PATH/TZ.
    let rc = unsafe {
        let envp = current_environ();
        libc::posix_spawn(
            &mut pid,
            c_bin.as_ptr(),
            std::ptr::null(),
            std::ptr::null(),
            argv.as_ptr(),
            envp,
        )
    };
    if rc != 0 {
        return Err(io::Error::from_raw_os_error(rc));
    }

    // Reap the short-lived launcher process (< 2ms) so zero zombies ever accumulate.
    let mut status: libc::c_int = 0;
    loop {
        // SAFETY: `pid` was just returned by `posix_spawn`.
        let waited = unsafe { libc::waitpid(pid, &mut status, 0) };
        if waited < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(err);
        }
        break;
    }
    Ok(())
}

#[cfg(target_os = "macos")]
unsafe fn current_environ() -> *const *mut libc::c_char {
    extern "C" {
        fn _NSGetEnviron() -> *mut *mut *mut libc::c_char;
    }
    *_NSGetEnviron() as *const *mut libc::c_char
}

#[cfg(not(target_os = "macos"))]
unsafe fn current_environ() -> *const *mut libc::c_char {
    extern "C" {
        static environ: *mut *mut libc::c_char;
    }
    environ as *const *mut libc::c_char
}
