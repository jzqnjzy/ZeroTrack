use std::collections::BTreeSet;
use std::fs;
use std::os::fd::AsRawFd;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use tempfile::TempDir;
use zerotrack_spool::{
    canonical_frame_len, decode_frame, encode_frame_into, load_or_create_host_install_id,
    parse_segment_frames, zerotrack_fmt, BootMeta, DurabilityMode, FrameError, FrameInput,
    Priority, RealtimeConfig, RealtimePushStatus, SpoolConfig, SpoolError, ZeroTrackSpool,
    MAX_PAYLOAD_LEN, MAX_TABLE_NAME_LEN, MAX_USER_ID_LEN, ZSP1_MAGIC, ZSP1_MAX_FRAME_LEN,
    ZSP1_MIN_FRAME_LEN,
};

#[test]
fn zsp1_golden_vector_bounds_and_strict_validation() {
    // Exact minimum canonical frame: 1B table, 0B user_id, 0B payload => 44B
    assert_eq!(canonical_frame_len(1, 0, 0), Ok(ZSP1_MIN_FRAME_LEN));
    assert_eq!(ZSP1_MIN_FRAME_LEN, 44);
    // Exact maximum canonical frame: 128B table, 128B user_id, 65536B payload => 65,832B
    assert_eq!(
        canonical_frame_len(MAX_TABLE_NAME_LEN, MAX_USER_ID_LEN, MAX_PAYLOAD_LEN),
        Ok(ZSP1_MAX_FRAME_LEN)
    );
    assert_eq!(ZSP1_MAX_FRAME_LEN, 65_832);

    // Roundtrip minimum frame
    let mut buf = Vec::new();
    let len = encode_frame_into(
        &mut buf,
        &FrameInput {
            priority: Priority::Critical,
            flags: 0,
            event_seq: 1,
            event_time_ms: 1_764_380_000_123,
            table: "a",
            user_id: "",
            payload: b"",
        },
    )
    .expect("encode min frame");
    assert_eq!(len, ZSP1_MIN_FRAME_LEN);
    assert_eq!(&buf[4..8], &ZSP1_MAGIC);

    let (decoded, consumed) = decode_frame(&buf).expect("decode min frame");
    assert_eq!(consumed, ZSP1_MIN_FRAME_LEN);
    assert_eq!(decoded.event_seq, 1);
    assert_eq!(decoded.table, "a");
    assert_eq!(decoded.priority, Priority::Critical);

    // Tamper padding byte (must reject non-zero padding)
    let mut bad_pad = buf.clone();
    bad_pad[37] = 0x01; // padding byte between 1B table and 4B CRC
    assert!(matches!(decode_frame(&bad_pad), Err(FrameError::Corrupted(_))));

    // Tamper reserved field (must reject non-zero reserved)
    let mut bad_res = buf.clone();
    bad_res[14] = 0x01;
    assert!(matches!(decode_frame(&bad_res), Err(FrameError::Corrupted(_))));

    // Reject non-UTF-8 payload explicitly (P2-2)
    let mut scratch = Vec::new();
    let res = encode_frame_into(
        &mut scratch,
        &FrameInput {
            priority: Priority::Normal,
            flags: 0,
            event_seq: 2,
            event_time_ms: 100,
            table: "ev",
            user_id: "u1",
            payload: &[0xff, 0xfe, 0x00],
        },
    );
    assert_eq!(res, Err(FrameError::InvalidUtf8));

    // Reject seq == 0
    let res0 = encode_frame_into(
        &mut scratch,
        &FrameInput {
            priority: Priority::Normal,
            flags: 0,
            event_seq: 0,
            event_time_ms: 100,
            table: "ev",
            user_id: "u1",
            payload: b"{}",
        },
    );
    assert_eq!(res0, Err(FrameError::InvalidEventSeq));
}

#[test]
fn sealed_vs_orphan_truncated_tail_rules() {
    let mut seg = Vec::new();
    for seq in 1..=3u64 {
        encode_frame_into(
            &mut seg,
            &FrameInput {
                priority: Priority::Normal,
                flags: 0,
                event_seq: seq,
                event_time_ms: 1000 + seq as i64,
                table: "rtc_ev",
                user_id: "u1",
                payload: br#"{"ok":true}"#,
            },
        )
        .expect("encode");
    }
    let valid_end = seg.len();
    // Append partial 12-byte truncated tail simulating abrupt SIGKILL mid-write
    seg.extend_from_slice(&[0x40, 0x00, 0x00, 0x00, b'Z', b'S', b'P', b'1', 2, 0, 1, 0]);

    // Sealed immutable segment MUST reject truncated tail (quarantine, never silently drop!)
    assert!(parse_segment_frames(&seg, false).is_err());

    // Orphan active segment recovers valid prefix and reports exact truncated tail bytes
    let parsed = parse_segment_frames(&seg, true).expect("orphan parse");
    assert_eq!(parsed.frames.len(), 3);
    assert_eq!(parsed.valid_bytes, valid_end);
    assert_eq!(parsed.truncated_tail_bytes, 12);

    // Pre-allocated mmap zero-filled tail is CLEAN EOF for orphan active segment (0 corrupted!)
    // while strictly rejected for sealed immutable segment!
    let mut mmap_like = seg[..valid_end].to_vec();
    mmap_like.resize(valid_end + 4096, 0);
    assert!(parse_segment_frames(&mmap_like, false).is_err());
    let clean_orphan = parse_segment_frames(&mmap_like, true).expect("clean zero-sentinel orphan");
    assert_eq!(clean_orphan.frames.len(), 3);
    assert_eq!(clean_orphan.valid_bytes, valid_end);
    assert_eq!(clean_orphan.truncated_tail_bytes, 0);
}

#[test]
fn atomic_host_install_id_concurrent_init_converges_to_single_winner() {
    let tmp = TempDir::new().expect("tmp");
    let dir = Arc::new(tmp.path().join("control"));
    let mut handles = Vec::new();
    for _ in 0..8 {
        let d = Arc::clone(&dir);
        handles.push(thread::spawn(move || {
            load_or_create_host_install_id(&d).expect("install_id")
        }));
    }
    let ids: BTreeSet<[u8; 16]> = handles
        .into_iter()
        .map(|h| h.join().expect("join"))
        .collect();
    assert_eq!(ids.len(), 1, "all concurrent callers must converge on 1 install_id");
}

#[test]
fn staging_publish_holds_writer_lock_and_isolates_priorities() {
    let tmp = TempDir::new().expect("tmp");
    let cfg = SpoolConfig {
        root_dir: tmp.path().to_path_buf(),
        service: "zero-rtc-server".into(),
        app_id: "zerotrack-rtc".into(),
        process_tag: "sfu0".into(),
        durability: DurabilityMode::Durable,
        seal_interval_ms: 50,
        ..Default::default()
    };

    let spool = ZeroTrackSpool::init(cfg).expect("init");
    let boot_dir = spool.boot_dir().to_path_buf();

    // Staging dir must be empty after atomic publish
    let staging_entries: Vec<_> = fs::read_dir(tmp.path().join("spool/zero-rtc-server/.staging"))
        .expect("staging")
        .collect();
    assert!(staging_entries.is_empty());

    // meta.json must be frozen and valid
    let meta: BootMeta =
        serde_json::from_slice(&fs::read(boot_dir.join("meta.json")).expect("read meta"))
            .expect("parse meta");
    assert_eq!(meta.app_id, "zerotrack-rtc");
    assert_eq!(meta.service, "zero-rtc-server");

    // writer.lock must be held exclusively while spool is alive
    let probe = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(boot_dir.join("writer.lock"))
        .expect("open writer.lock");
    let rc = unsafe { libc::flock(probe.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
    assert_ne!(rc, 0, "writer.lock must be exclusively held by active spool");
    drop(probe);

    // Track different priorities + zerotrack_fmt! macro
    let s1 = spool
        .track("join", "u1", br#"{"room":"r1"}"#, Priority::Critical)
        .expect("crit");
    let s2 = zerotrack_fmt!(spool, "stats", "u1", Priority::Normal, r#"{{"rtt":{}}}"#, 24)
        .expect("fmt");
    let s3 = spool
        .track("leave", "u1", br#"{"room":"r1"}"#, Priority::Urgent)
        .expect("urg");
    assert_eq!((s1, s2, s3), (1, 2, 3));

    let report = spool.flush_and_close(Duration::from_secs(2));
    assert_eq!(report.last_event_seq, 3);
    assert!(report.completed_within_timeout);

    // Verify separate priority-isolated `.zsp.sealed` files (p0, p1, p2)
    let mut sealed_names: Vec<String> = fs::read_dir(&boot_dir)
        .expect("rd")
        .filter_map(|e| e.ok())
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .filter(|n| n.ends_with(".zsp.sealed"))
        .collect();
    sealed_names.sort();
    assert_eq!(sealed_names.len(), 3);
    assert!(sealed_names.iter().any(|n| n.starts_with("p0_")));
    assert!(sealed_names.iter().any(|n| n.starts_with("p1_")));
    assert!(sealed_names.iter().any(|n| n.starts_with("p2_")));
}

#[test]
fn core_and_realtime_multithreaded_seq_conservation_no_gaps() {
    let tmp = TempDir::new().expect("tmp");
    let cfg = SpoolConfig {
        root_dir: tmp.path().to_path_buf(),
        service: "rtc-mt".into(),
        app_id: "zerotrack-rtc".into(),
        segment_max_bytes: 32 * 1024,
        seal_interval_ms: 40,
        realtime: RealtimeConfig {
            enabled: true,
            lane_count: 4,
            ring_slots_per_lane: 256,
            max_payload_bytes: 1024,
            drain_interval_ms: 5,
            drop_summary_interval_ms: 50,
            ..Default::default()
        },
        ..Default::default()
    };
    let spool = Arc::new(ZeroTrackSpool::init(cfg).expect("init"));
    let rt_tid = spool.register_table("rtc_qos").expect("reg");
    let rt = spool.realtime_handle().expect("rt");

    let mut threads = Vec::new();
    for t in 0..4usize {
        let sp = Arc::clone(&spool);
        threads.push(thread::spawn(move || {
            for i in 0..500usize {
                zerotrack_fmt!(sp, "core_ev", "u_core", Priority::Normal, r#"{{"t":{t},"i":{i}}}"#)
                    .expect("core track");
            }
        }));
    }
    for t in 0..4usize {
        let rth = rt.clone();
        threads.push(thread::spawn(move || {
            for i in 0..400usize {
                let payload = format!(r#"{{"rt_t":{t},"i":{i}}}"#);
                let st = rth.track_id(rt_tid, "u_rt", payload.as_bytes(), 1_764_380_000_000, t);
                assert!(matches!(
                    st,
                    RealtimePushStatus::Enqueued
                        | RealtimePushStatus::DroppedRingFull
                        | RealtimePushStatus::DroppedContended
                ));
            }
        }));
    }
    for h in threads {
        h.join().expect("join");
    }

    let report = spool.flush_and_close(Duration::from_secs(3));
    assert!(report.last_event_seq >= 2000);

    // Parse ALL sealed files and verify EXACT contiguous set {1..=last_event_seq} with ZERO gaps/dups!
    let mut seqs = BTreeSet::new();
    for entry in fs::read_dir(spool.boot_dir()).expect("rd").flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.ends_with(".zsp.sealed") {
            let bytes = fs::read(entry.path()).expect("read");
            let parsed = parse_segment_frames(&bytes, false).expect("strict sealed parse");
            for f in parsed.frames {
                assert!(seqs.insert(f.event_seq), "duplicate seq {}", f.event_seq);
            }
        }
    }
    assert_eq!(seqs.len() as u64, report.last_event_seq);
    assert_eq!(*seqs.iter().next().expect("min"), 1);
    assert_eq!(*seqs.iter().next_back().expect("max"), report.last_event_seq);
}

#[test]
fn sdk_enforces_prewrite_quota_without_ever_unlinking_segments() {
    let tmp = TempDir::new().expect("tmp");
    let cfg = SpoolConfig {
        root_dir: tmp.path().to_path_buf(),
        service: "quota-svc".into(),
        app_id: "zerotrack-rtc".into(),
        segment_max_bytes: 4096,
        max_service_disk_bytes: 8 * 1024, // tight 8 KiB quota
        seal_interval_ms: 5000,
        ..Default::default()
    };
    let spool = ZeroTrackSpool::init(cfg).expect("init");
    let big_payload = "x".repeat(1024);
    let mut hit_quota = false;
    for _ in 0..40 {
        match spool.track("ev", "u1", big_payload.as_bytes(), Priority::Normal) {
            Ok(_) => {}
            Err(SpoolError::QuotaExceeded { .. }) => {
                hit_quota = true;
                break;
            }
            Err(e) => panic!("unexpected err: {e}"),
        }
    }
    assert!(hit_quota, "Normal writes must be rejected when service quota exceeded");
    // Critical writes remain permitted under soft quota
    assert!(spool
        .track("crit", "u1", br#"{"alert":1}"#, Priority::Critical)
        .is_ok());

    let report = spool.flush_and_close(Duration::from_secs(2));
    // Verify previously sealed segments were NEVER deleted by SDK (single retirement authority: daemon)
    let sealed_count = fs::read_dir(spool.boot_dir())
        .expect("rd")
        .flatten()
        .filter(|e| e.file_name().to_string_lossy().ends_with(".zsp.sealed"))
        .count();
    assert!(sealed_count >= 2 && report.last_event_seq >= 2);
}

#[test]
fn panic_hook_writes_emergency_file_without_deadlock() {
    let tmp = TempDir::new().expect("tmp");
    let cfg = SpoolConfig {
        root_dir: tmp.path().to_path_buf(),
        service: "panic-svc".into(),
        app_id: "zerotrack-rtc".into(),
        ..Default::default()
    };
    let spool = ZeroTrackSpool::init(cfg).expect("init");
    spool.install_panic_hook();

    let res = std::panic::catch_unwind(|| {
        panic!("simulated_rtc_panic_boom");
    });
    assert!(res.is_err());

    let content = fs::read_to_string(spool.boot_dir().join(".panic.emergency"))
        .expect("read panic emergency");
    assert!(
        content.contains("simulated_rtc_panic_boom"),
        "expected panic payload in .panic.emergency, got: {content}"
    );
}
