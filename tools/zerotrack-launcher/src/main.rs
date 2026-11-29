//! Single-threaded launcher invoked via `posix_spawn` by `zerotrack-spool` (P0-9).
//! Because this binary has exactly 1 thread after `exec`, `fork()` + `setsid()` + FD cleanup
//! is 100% async-signal-safe and avoids multithreaded `fork()` deadlocks in business processes.

use std::env;
use std::ffi::CString;
use std::process;

fn close_fds_from_3() {
    #[cfg(target_os = "linux")]
    unsafe {
        // Use Linux close_range(3, ~0U, 0) syscall when available (kernel >= 5.9).
        let rc = libc::syscall(libc::SYS_close_range, 3u32, u32::MAX, 0u32);
        if rc == 0 {
            return;
        }
    }
    // Safe fallback in single-threaded child: close up to RLIMIT_NOFILE cap (clamped to 65536).
    let max_fd = unsafe {
        let lim = libc::sysconf(libc::_SC_OPEN_MAX);
        if lim > 3 {
            (lim as libc::c_int).min(65_536)
        } else {
            4096
        }
    };
    for fd in 3..max_fd {
        unsafe {
            let _ = libc::close(fd);
        }
    }
}

fn redirect_stdio_to_devnull() {
    let Ok(devnull) = CString::new("/dev/null") else {
        return;
    };
    unsafe {
        let fd = libc::open(devnull.as_ptr(), libc::O_RDWR);
        if fd >= 0 {
            let _ = libc::dup2(fd, 0);
            let _ = libc::dup2(fd, 1);
            let _ = libc::dup2(fd, 2);
            if fd > 2 {
                let _ = libc::close(fd);
            }
        }
    }
}

fn main() {
    let args: Vec<String> = env::args().collect();
    let get_arg = |flag: &str| -> Option<String> {
        args.windows(2)
            .find(|w| w.first().map(String::as_str) == Some(flag))
            .and_then(|w| w.get(1).cloned())
    };

    let Some(daemon_bin) = get_arg("--daemon-bin") else {
        eprintln!("zerotrack-launcher: missing --daemon-bin");
        process::exit(2);
    };
    let Some(root_dir) = get_arg("--root") else {
        eprintln!("zerotrack-launcher: missing --root");
        process::exit(2);
    };
    let idle_secs = get_arg("--auto-exit-idle-secs").unwrap_or_else(|| "600".into());
    let config_path = get_arg("--config");

    let Ok(c_bin) = CString::new(daemon_bin.as_bytes()) else {
        process::exit(2);
    };
    let mut daemon_args = vec![
        daemon_bin,
        "--root".into(),
        root_dir,
        "--auto-exit-idle-secs".into(),
        idle_secs,
    ];
    if let Some(cfg) = config_path {
        daemon_args.push("--config".into());
        daemon_args.push(cfg);
    }
    let mut c_args: Vec<CString> = Vec::with_capacity(daemon_args.len());
    for a in &daemon_args {
        let Ok(cs) = CString::new(a.as_bytes()) else {
            process::exit(2);
        };
        c_args.push(cs);
    }
    let mut argv: Vec<*const libc::c_char> = c_args.iter().map(|s| s.as_ptr()).collect();
    argv.push(std::ptr::null());

    // Single clean fork in a single-threaded process: parent exits 0 immediately so business
    // caller's `waitpid` finishes in < 2ms with zero zombies; child detaches via `setsid()`.
    let pid = unsafe { libc::fork() };
    if pid < 0 {
        process::exit(1);
    }
    if pid > 0 {
        process::exit(0);
    }

    unsafe {
        let _ = libc::setsid();
        let _ = libc::setpriority(libc::PRIO_PROCESS, 0, 10);
    }
    redirect_stdio_to_devnull();
    close_fds_from_3();

    unsafe {
        libc::execv(c_bin.as_ptr(), argv.as_ptr());
        libc::_exit(127);
    }
}
