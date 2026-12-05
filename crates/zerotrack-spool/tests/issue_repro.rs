use std::collections::HashMap;
use std::fs;
use std::sync::Mutex;
use std::time::Duration;

static PANIC_HOOK_TEST_LOCK: Mutex<()> = Mutex::new(());

use tempfile::TempDir;
use zerotrack_spool::{
    now_utc_ms, parse_segment_frames, Priority, RealtimeConfig, SpoolConfig, ZeroTrackSpool,
};

fn base_cfg(tmp: &TempDir) -> SpoolConfig {
    SpoolConfig {
        root_dir: tmp.path().to_path_buf(),
        service: "repro-svc".into(),
        app_id: "repro-app".into(),
        process_tag: "t0".into(),
        segment_max_bytes: 4096,
        seal_interval_ms: 60_000, // disable background time-seal interference
        auto_spawn_daemon: false,
        ..Default::default()
    }
}

/// Issue #1: Full-segment `seal` error (e.g. `rename` fails) happens AFTER frame is already
/// encoded into active `.zsp`, yet `next_event_seq` is NOT incremented on `Err` -> next write
/// reuses the exact same `event_seq` for a different business event!
#[test]
fn repro_issue_01_full_segment_seal_error_reuses_published_event_seq() {
    let tmp = TempDir::new().expect("tmp");
    let spool = ZeroTrackSpool::init(base_cfg(&tmp)).expect("init");
    let boot_dir = spool.boot_dir().to_path_buf();

    // capacity=4096; frame1=align4(36+2+2+2000)+4=2044 bytes
    let seq1 = spool
        .track("ev", "u1", &vec![b'A'; 2000], Priority::Normal)
        .expect("event 1");
    assert_eq!(seq1, 1);

    // Block rename target `p2_0000000001.zsp.sealed` with a non-empty directory so `fs::rename` fails!
    let blocker = boot_dir.join("p2_0000000001.zsp.sealed");
    fs::create_dir_all(&blocker).expect("mkdir blocker");
    fs::write(blocker.join("keep"), b"block").expect("write keep");

    // Event 2 fits inside active mmap (2044 + 2044 = 4088 <= 4096), triggers `full` (4088 + 44 > 4096),
    // encodes frame `seq=2` into `p2_0000000001.zsp`, truncates it, then FAILS on `fs::rename`!
    let res2 = spool.track("ev", "u1", &vec![b'B'; 2000], Priority::Normal);
    assert!(res2.is_err(), "expected rename error on blocked .zsp.sealed");

    // Clear the transient rename blocker and write a DIFFERENT Event 3.
    fs::remove_dir_all(&blocker).expect("rm blocker");
    let seq3 = spool
        .track("ev", "u1", &vec![b'C'; 64], Priority::Normal)
        .expect("event 3");
    spool.flush().expect("flush");

    // Scan ALL segment files (`.zsp` and `.zsp.sealed`) in boot_dir to collect every published frame.
    let mut seq_to_payloads: HashMap<u64, Vec<Vec<u8>>> = HashMap::new();
    for entry in fs::read_dir(&boot_dir).expect("read_dir").flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.ends_with(".zsp") || name.ends_with(".zsp.sealed") {
            let bytes = fs::read(entry.path()).expect("read seg");
            let parsed = parse_segment_frames(&bytes, true).expect("parse");
            for f in parsed.frames {
                seq_to_payloads.entry(f.event_seq).or_default().push(f.payload);
            }
        }
    }

    // Invariant: No two distinct business payloads may ever share the same `event_seq`!
    for (seq, payloads) in &seq_to_payloads {
        assert_eq!(
            payloads.len(),
            1,
            "BUG REPRODUCED (Issue #1): event_seq={seq} was REUSED across {} distinct events! (seq3 returned {seq3})",
            payloads.len()
        );
    }
}

/// Issue #2: `.panic.emergency` 2048B StackBuf reserves only 2 bytes (`buf.len() - 2`) while
/// suffix `\"}\n` is 3 bytes (so closing `\"}\n` is silently omitted!), AND iterates raw UTF-8
/// bytes (slicing multi-byte Chinese characters mid-codepoint -> invalid UTF-8!).
#[test]
fn repro_issue_02_panic_emergency_truncation_corrupts_json_and_utf8() {
    let _guard = PANIC_HOOK_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let tmp = TempDir::new().expect("tmp");
    let spool = ZeroTrackSpool::init(base_cfg(&tmp)).expect("init");
    let boot_dir = spool.boot_dir().to_path_buf();
    spool.install_panic_hook();

    // Trigger 3 controlled panics with 0/1/2-byte ASCII prefixes + >2100B 3-byte Chinese UTF-8
    // so regardless of PID decimal digit length, at least one panic slices a 3-byte UTF-8 char mid-codepoint!
    for pad in 0..3usize {
        let prefix = "x".repeat(pad);
        let big_msg = format!("{prefix}{}", "音视频卡顿诊断信息".repeat(120));
        let handle = std::thread::spawn(move || {
            panic!("{big_msg}");
        });
        let _ = handle.join();
    }

    let panic_path = boot_dir.join(".panic.emergency");
    let raw = fs::read(&panic_path).expect("read .panic.emergency");
    assert!(!raw.is_empty(), "panic emergency file should not be empty");

    // Invariant 1: Must be valid UTF-8 (otherwise daemon `fs::read_to_string` fails and drops ALL panics!)
    let text = std::str::from_utf8(&raw).unwrap_or_else(|e| {
        panic!(
            "BUG REPRODUCED (Issue #2a): .panic.emergency contains INVALID UTF-8 (len={}): {e}",
            raw.len()
        );
    });

    // Invariant 2: Every line must be valid closed JSON!
    for (idx, line) in text.lines().enumerate() {
        serde_json::from_str::<serde_json::Value>(line).unwrap_or_else(|e| {
            let tail: String = line.chars().rev().take(16).collect::<Vec<_>>().into_iter().rev().collect();
            panic!(
                "BUG REPRODUCED (Issue #2b): .panic.emergency line {idx} is INVALID/UNCLOSED JSON (len={}, tail={tail:?}): {e}",
                line.len()
            );
        });
    }
}

/// Issue #2b: Even with pure ASCII (>2048B), `StackBuf::write_str` caps at `2048 - 2 = 2046`,
/// leaving only 2 bytes for the 3-byte suffix `\"}\n`, so closing `\"}\n` is silently omitted!
#[test]
fn repro_issue_02b_panic_emergency_ascii_truncation_omits_json_closing_suffix() {
    let _guard = PANIC_HOOK_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let tmp = TempDir::new().expect("tmp");
    let spool = ZeroTrackSpool::init(base_cfg(&tmp)).expect("init");
    let boot_dir = spool.boot_dir().to_path_buf();
    spool.install_panic_hook();

    let big_ascii = "A".repeat(2200);
    let handle = std::thread::spawn(move || {
        panic!("{big_ascii}");
    });
    let _ = handle.join();

    let panic_path = boot_dir.join(".panic.emergency");
    let text = fs::read_to_string(&panic_path).expect("pure ASCII should be valid UTF-8");
    for (idx, line) in text.lines().enumerate() {
        serde_json::from_str::<serde_json::Value>(line).unwrap_or_else(|e| {
            panic!(
                "BUG REPRODUCED (Issue #2b): pure-ASCII .panic.emergency line {idx} is UNCLOSED JSON \
                 (len={}, tail={:?}): {e}",
                line.len(),
                &line[line.len().saturating_sub(24)..]
            );
        });
    }
}

/// Issue #3: Realtime drop summary omits `dropped_invalid_arg` (and `dropped_closed`) from `cur_drops`.
#[test]
fn repro_issue_03_rt_drop_summary_misses_invalid_arg_drops() {
    let tmp = TempDir::new().expect("tmp");
    let mut cfg = base_cfg(&tmp);
    cfg.realtime = RealtimeConfig {
        enabled: true,
        lane_count: 1,
        ring_slots_per_lane: 32,
        max_payload_bytes: 256,
        drain_interval_ms: 5,
        drop_summary_interval_ms: 20,
        ..Default::default()
    };
    let spool = ZeroTrackSpool::init(cfg).expect("init");
    let boot_dir = spool.boot_dir().to_path_buf();
    let tid = spool.register_table("rtc_qos").expect("reg");
    let rt = spool.realtime_handle().expect("rt");

    // Push invalid UTF-8 payload -> increments `dropped_invalid_arg`
    let bad_uid = "x".repeat(200); // > MAX_USER_ID_LEN (128) -> DroppedInvalidArg
    for _ in 0..5 {
        let _ = rt.track_id(tid, &bad_uid, b"{}", now_utc_ms(), 0);
    }
    let stats = spool.realtime_stats();
    assert_eq!(stats.dropped_invalid_arg, 5);

    std::thread::sleep(Duration::from_millis(80));
    spool.flush().expect("flush");

    let mut found_summary = false;
    for entry in fs::read_dir(&boot_dir).expect("read_dir").flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.ends_with(".zsp.sealed") || name.ends_with(".zsp") {
            let bytes = fs::read(entry.path()).expect("read");
            let parsed = parse_segment_frames(&bytes, true).expect("parse");
            for f in parsed.frames {
                if f.table == "_zt_realtime_drop_summary" {
                    found_summary = true;
                }
            }
        }
    }

    assert!(
        found_summary,
        "BUG REPRODUCED (Issue #3): 5 Realtime DroppedInvalidArg drops occurred (stats={stats:?}), \
         but ZERO `_zt_realtime_drop_summary` events were emitted!"
    );
}

/// Issue #5: Public `register_table` and `track` allow business callers to write reserved `_zt_*` tables.
#[test]
fn repro_issue_05_public_api_allows_reserved_zt_table_names() {
    let tmp = TempDir::new().expect("tmp");
    let spool = ZeroTrackSpool::init(base_cfg(&tmp)).expect("init");

    let reg = spool.register_table("_zt_srv_boot");
    let trk = spool.track("_zt_panic_emergency", "u1", b"{}", Priority::Critical);

    assert!(
        reg.is_err() && trk.is_err(),
        "BUG REPRODUCED (Issue #5): public API accepted reserved `_zt_*` table names! register={reg:?}, track={trk:?}"
    );
}
