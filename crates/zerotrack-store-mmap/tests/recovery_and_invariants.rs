use std::collections::BTreeSet;
use std::fs;
use std::sync::Arc;
use std::thread;

use tempfile::tempdir;
use zerotrack_proto::*;
use zerotrack_store_mmap::*;

fn decrypt_all_segments(store: &MmapStore, app_id: &str, device_key: &[u8]) -> Vec<EventRecord> {
    let install_id = store.install_id();
    let mut all = Vec::new();
    for seg_id in store.segment_ids() {
        let bytes = store.read_segment_bytes_unleased(seg_id).unwrap();
        let parsed = parse_segment(&bytes).unwrap();
        let keys = derive_epoch_keys(
            device_key,
            app_id,
            &install_id,
            &parsed.header.boot_id,
            parsed.header.cipher,
            parsed.header.key_id,
        )
        .unwrap();
        let (_hdr, evs) = decode_and_decrypt_segment(app_id, &install_id, &keys.enc_key, &bytes).unwrap();
        all.extend(evs);
    }
    all
}

#[test]
fn recovery_small1_big2_small3_preserves_all_events_and_original_boot_id() {
    // Regression test for Codex P0-2: [small 1, big 2 (direct channel), small 3]
    let tmp = tempdir().unwrap();
    let key = vec![0x33u8; 32];
    let app_id = "test-app";
    let login_tid = fnv1a_32(b"login");

    let old_boot_id;
    {
        let store = MmapStore::open(StoreConfig::new(tmp.path().to_path_buf(), app_id, key.clone())).unwrap();
        old_boot_id = store.boot_id();

        let s1 = store.append(login_tid, "login", Priority::Normal, "u1", 1001, b"small-1").unwrap();
        let s2 = store
            .append(login_tid, "login", Priority::Urgent, "u1", 1002, &vec![0xBB; 20 * 1024])
            .unwrap();
        let s3 = store.append(login_tid, "login", Priority::Critical, "u2", 1003, b"small-3").unwrap();
        assert_eq!((s1, s2, s3), (1, 2, 3));
        // Simulate abrupt crash WITHOUT calling seal_active()!
    }

    // Reopen store: must recover all 3 events with original boot_id!
    let store2 = MmapStore::open(StoreConfig::new(tmp.path().to_path_buf(), app_id, key.clone())).unwrap();
    assert_ne!(store2.boot_id(), old_boot_id);

    let mut seqs: BTreeSet<u64> = BTreeSet::new();
    for seg_id in store2.segment_ids() {
        let bytes = store2.read_segment_bytes_unleased(seg_id).unwrap();
        let parsed = parse_segment(&bytes).unwrap();
        assert_eq!(parsed.header.boot_id, old_boot_id, "recovered segment must keep old boot_id");
    }
    let recovered = decrypt_all_segments(&store2, app_id, &key);
    for ev in &recovered {
        seqs.insert(ev.event_seq);
    }
    assert_eq!(seqs, BTreeSet::from([1, 2, 3]));
}

#[test]
fn recovery_does_not_drop_normal_seq1_when_critical_seq2_already_sealed() {
    // Regression test for Codex P0-1 minimum counterexample:
    // Active buffer has seq=1 Normal and seq=2 Critical.
    // Critical `.tmp` finished writing before crash, Normal `.tmp` did NOT finish.
    // Restart promotes Critical (seq=2), and MUST STILL recover Normal (seq=1)!
    let tmp = tempdir().unwrap();
    let key = vec![0x44u8; 32];
    let app_id = "test-app";
    let tid = fnv1a_32(b"click");

    let (install_id, old_boot_id);
    {
        let store = MmapStore::open(StoreConfig::new(tmp.path().to_path_buf(), app_id, key.clone())).unwrap();
        install_id = store.install_id();
        old_boot_id = store.boot_id();

        let s1 = store.append(tid, "click", Priority::Normal, "u1", 1001, b"normal-1").unwrap();
        let s2 = store.append(tid, "click", Priority::Critical, "u1", 1002, b"critical-2").unwrap();
        assert_eq!((s1, s2), (1, 2));
        // Crash before sealing active buffer...
    }

    // Manually plant a valid `.tmp_p0_...` containing ONLY seq=2 Critical (simulating partial seal crash!)
    let keys = derive_epoch_keys(
        &key,
        app_id,
        &install_id,
        &old_boot_id,
        CipherSuite::ChaCha20Poly1305,
        1,
    )
    .unwrap();
    let mut ctr = 999;
    let crit_seg = seal_segment(
        app_id,
        &install_id,
        &old_boot_id,
        50,
        Priority::Critical,
        Compression::Lz4Block,
        CipherSuite::ChaCha20Poly1305,
        1,
        &keys.enc_key,
        NonceDomain::Normal,
        &mut ctr,
        16 * 1024,
        &[EventRecord {
            event_seq: 2,
            table_id: tid,
            priority: Priority::Critical,
            timestamp_ms: 1002,
            user_id: "u1".into(),
            payload: b"critical-2".to_vec(),
        }],
    )
    .unwrap();
    let tmp_seg_path = tmp
        .path()
        .join("proc_main")
        .join("segments")
        .join(".tmp_p0_0000000000000050.zts");
    fs::write(&tmp_seg_path, &crit_seg).unwrap();

    // Also plant a truncated `.tmp_p2_...` (simulating half-written Normal segment!)
    let bad_tmp_path = tmp
        .path()
        .join("proc_main")
        .join("segments")
        .join(".tmp_p2_0000000000000051.zts");
    fs::write(&bad_tmp_path, &crit_seg[..30]).unwrap();

    // Reopen: Critical `.tmp` promoted, half-written `.tmp` removed, AND Normal seq=1 MUST be recovered!
    let store2 = MmapStore::open(StoreConfig::new(tmp.path().to_path_buf(), app_id, key.clone())).unwrap();
    let recovered = decrypt_all_segments(&store2, app_id, &key);
    let seqs: BTreeSet<u64> = recovered.iter().map(|e| e.event_seq).collect();
    assert!(seqs.contains(&1), "seq=1 Normal MUST NOT be dropped by sealed_max_seq!");
    assert!(seqs.contains(&2), "seq=2 Critical MUST be preserved!");
}

#[test]
fn boundary_fill_and_zero_decrypt_413_split_with_lease_generation_guard() {
    let tmp = tempdir().unwrap();
    let key = vec![0x55u8; 32];
    let app_id = "test-app";
    let tid = fnv1a_32(b"event");

    let mut cfg = StoreConfig::new(tmp.path().to_path_buf(), app_id, key.clone());
    cfg.target_chunk_raw_bytes = 4 * 1024; // produce multiple chunks for 413 split testing
    let store = MmapStore::open(cfg).unwrap();

    // Write 100 events with unaligned payload sizes (including exact 16 KiB edge)
    for i in 1..=100u64 {
        let len = if i == 50 { 16 * 1024 } else { (i as usize * 17) % 1024 + 1 };
        let seq = store
            .append(tid, "event", Priority::Urgent, "user_a", 2000 + i as i64, &vec![0x7A; len])
            .unwrap();
        assert_eq!(seq, i);
    }
    store.seal_active(true).unwrap();

    // Lease next batch
    let plan = store
        .lease_next_batch(512 * 1024, PriorityMask::ALL, 5000, 30_000)
        .unwrap()
        .expect("should lease segments");
    assert!(!plan.segments.is_empty());
    let first_seg = plan.segments[0].segment_id;
    let lease_gen = plan.lease_gen;

    // Stale lease_gen must be rejected!
    assert_eq!(
        store.ack_segments(&[first_seg], lease_gen + 999),
        Err(StorageError::InvalidLease)
    );

    // Split a multi-chunk segment without decrypting!
    let multi = plan.segments.iter().find(|s| s.chunk_count > 1).unwrap();
    let (left_id, right_id) = store
        .split_segment_by_chunks(multi.segment_id, lease_gen)
        .unwrap()
        .expect("should split into two children");

    // Verify all 100 events still decrypt intact across all remaining segments!
    let all = decrypt_all_segments(&store, app_id, &key);
    let seqs: BTreeSet<u64> = all.iter().map(|e| e.event_seq).collect();
    assert_eq!(seqs.len(), 100);

    // Expire leases and re-lease left & right children
    store.expire_leases(50_000);
    let plan2 = store
        .lease_next_batch(512 * 1024, PriorityMask::ALL, 50_001, 30_000)
        .unwrap()
        .unwrap();
    let leased_ids: Vec<SegmentId> = plan2.segments.iter().map(|s| s.segment_id).collect();
    assert!(leased_ids.contains(&left_id) || leased_ids.contains(&right_id));
    store.ack_segments(&leased_ids, plan2.lease_gen).unwrap();
}

#[test]
fn quota_evicts_normal_before_protecting_critical() {
    let tmp = tempdir().unwrap();
    let key = vec![0x66u8; 32];
    let store = MmapStore::open(StoreConfig::new(tmp.path().to_path_buf(), "app", key.clone())).unwrap();
    let tid = fnv1a_32(b"ev");

    for i in 0..20 {
        store.append(tid, "ev", Priority::Normal, "u1", 1000 + i, &vec![i as u8; 2000]).unwrap();
    }
    store.append(tid, "ev", Priority::Critical, "u1", 2000, b"must-survive").unwrap();
    store.seal_active(true).unwrap();

    // Enforce tiny quota with protect_critical = true
    let q = store.enforce_quota(100, true).unwrap();
    assert!(q.dropped_segments >= 1);

    let remaining = decrypt_all_segments(&store, "app", &key);
    assert!(remaining.iter().any(|e| e.priority == Priority::Critical && e.payload == b"must-survive"));
    assert!(remaining.iter().all(|e| e.priority != Priority::Normal));
}

#[test]
fn quota_hard_cap_prevents_unbounded_disk_growth_during_outage() {
    let tmp = tempdir().unwrap();
    let key = vec![0x67u8; 32];
    let mut cfg = StoreConfig::new(tmp.path().to_path_buf(), "app", key.clone());
    // Tiny soft quota: 512 KiB -> absolute Critical ceiling = 512 KiB + 256 KiB = 768 KiB
    cfg.max_disk_bytes = 512 * 1024;
    let store = MmapStore::open(cfg).unwrap();
    let tid = fnv1a_32(b"critical_outage");

    // Simulate prolonged domain outage writing 100% incompressible 24 KiB Critical events
    // through the large-event direct channel (~2.4 MiB total written, 3x+ over hard cap).
    for i in 0..100u64 {
        let mut payload = vec![0u8; 24 * 1024];
        for (idx, b) in payload.iter_mut().enumerate() {
            // Deterministic pseudo-random incompressible bytes
            *b = ((i.wrapping_mul(131) ^ (idx as u64).wrapping_mul(37)) & 0xFF) as u8;
        }
        store
            .append(tid, "critical_outage", Priority::Critical, "u_outage", 10_000 + i as i64, &payload)
            .unwrap();
    }

    let stats = store.stats();
    let hard_cap = 512 * 1024 + 256 * 1024;
    assert!(
        stats.total_disk_bytes <= hard_cap,
        "even 100% Critical flood must stay <= hard_cap ({hard_cap}), got {}",
        stats.total_disk_bytes
    );
    assert!(stats.total_disk_bytes > 0, "newest Critical segments must be retained");
}

#[test]
fn concurrent_10_threads_zero_missing_seq() {
    let tmp = tempdir().unwrap();
    let key = vec![0x77u8; 32];
    let store = Arc::new(
        MmapStore::open(StoreConfig::new(tmp.path().to_path_buf(), "stress-app", key.clone())).unwrap(),
    );
    let tid = fnv1a_32(b"click");

    let mut handles = Vec::new();
    for t in 0..10 {
        let s = Arc::clone(&store);
        handles.push(thread::spawn(move || {
            for i in 0..200 {
                let payload = format!("{{\"t\":{t},\"i\":{i}}}");
                let seq = s
                    .append(tid, "click", Priority::Urgent, "u_stress", 10_000 + i, payload.as_bytes())
                    .unwrap();
                assert!(seq >= 1);
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    store.seal_active(true).unwrap();

    let all = decrypt_all_segments(&store, "stress-app", &key);
    let seqs: BTreeSet<u64> = all.iter().map(|e| e.event_seq).collect();
    assert_eq!(seqs.len(), 2000);
    assert_eq!(*seqs.first().unwrap(), 1);
    assert_eq!(*seqs.last().unwrap(), 2000);
}

#[test]
fn cross_boot_persisted_quota_drops_survive_crash_and_report_exact_snapshot() {
    let tmp = tempdir().unwrap();
    let key = vec![0x88u8; 32];
    let tid_n = fnv1a_32(b"normal_ev");
    let tid_c = fnv1a_32(b"critical_ev");

    // Boot 1 writes 10 Critical events + ~1 MiB of incompressible Normal events under a 512 KiB quota
    let boot1_id;
    let boot1_total_seq;
    {
        let mut cfg = StoreConfig::new(tmp.path().to_path_buf(), "quota-boot-app", key.clone());
        cfg.max_disk_bytes = 512 * 1024;
        let store1 = MmapStore::open(cfg).unwrap();
        boot1_id = store1.boot_id();

        for i in 0..10u64 {
            store1
                .append(tid_c, "critical_ev", Priority::Critical, "u_q", 1_000 + i as i64, b"{\"pay\":1}")
                .unwrap();
        }
        let mut seq = 0u64;
        for i in 0..60u64 {
            let mut payload = vec![0u8; 18 * 1024];
            let mut x = i.wrapping_mul(0x9E37_79B9_7F4A_7C15).wrapping_add(7);
            for b in &mut payload {
                x = x.wrapping_mul(6364136223846793005).wrapping_add(1);
                *b = (x >> 24) as u8;
            }
            seq = store1
                .append(tid_n, "normal_ev", Priority::Normal, "u_q", 2_000 + i as i64, &payload)
                .unwrap();
        }
        store1.seal_active(true).unwrap();
        boot1_total_seq = seq;
    }

    // Boot 2 restarts after crash, triggers additional quota eviction on Boot 1's Normal segments,
    // and then crashes BEFORE uploading Boot 1!
    {
        let mut cfg = StoreConfig::new(tmp.path().to_path_buf(), "quota-boot-app", key.clone());
        cfg.max_disk_bytes = 256 * 1024;
        let store2 = MmapStore::open(cfg).unwrap();
        let evicted = store2.enforce_quota(128 * 1024, true).unwrap();
        assert!(evicted.dropped_events > 0, "Boot 2 must evict some Boot 1 Normal segments");
    }

    // Boot 3 restarts and drains ALL remaining Boot 1 segments; verify zero unexplained delta!
    let mut cfg = StoreConfig::new(tmp.path().to_path_buf(), "quota-boot-app", key.clone());
    cfg.max_disk_bytes = 512 * 1024;
    let store3 = MmapStore::open(cfg).unwrap();
    let mut received_for_boot1 = 0u64;
    let mut last_snap = None;
    loop {
        let Some(plan) = store3
            .lease_next_batch(512 * 1024, PriorityMask::ALL, 99_999, 30_000)
            .unwrap()
        else {
            break;
        };
        let ids: Vec<u64> = plan.segments.iter().map(|s| s.segment_id).collect();
        if plan.boot_id == boot1_id {
            let evs: u64 = plan.segments.iter().map(|s| u64::from(s.event_count)).sum();
            received_for_boot1 += evs;
            last_snap = Some(plan.snapshot);
        }
        store3.ack_segments(&ids, plan.lease_gen).unwrap();
    }

    let snap = last_snap.expect("Boot 1 must have remaining Critical/Normal segments to upload");
    assert_eq!(snap.client_max_seq, boot1_total_seq);
    assert_eq!(snap.pending_critical + snap.pending_urgent + snap.pending_normal, 0);
    assert!(snap.dropped_quota > 0, "Boot 1 dropped_quota must survive across Boot 2 -> Boot 3 crashes");
    assert_eq!(
        received_for_boot1 + u64::from(snap.dropped_quota),
        snap.client_max_seq,
        "received ({received_for_boot1}) + dropped_quota ({}) must equal client_max_seq ({}) => unexplained_delta == 0",
        snap.dropped_quota,
        snap.client_max_seq
    );
}

#[test]
fn large_64kib_active_mmap_async_seal_and_legacy_144kib_upgrade_recovery() {
    let tmp = tempdir().unwrap();
    let key = vec![0x99u8; 32];
    let tid = fnv1a_32(b"big_evt");

    // 1. Simulate legacy binary creating 144 KiB active_0.mmap / active_1.mmap and crashing with unsealed data
    {
        let mut legacy_cfg = StoreConfig::new(tmp.path().to_path_buf(), "upgrade-app", key.clone());
        legacy_cfg.data_capacity = 144 * 1024;
        legacy_cfg.soft_watermark = 112 * 1024;
        let legacy_store = MmapStore::open(legacy_cfg).unwrap();
        legacy_store.append(tid, "big_evt", Priority::Normal, "u_old", 1_000, b"legacy_1").unwrap();
        legacy_store
            .append(tid, "big_evt", Priority::Urgent, "u_old", 1_001, &vec![b'L'; 18 * 1024])
            .unwrap();
        // Drop without seal_active -> simulates crash with live frames in 144 KiB mmap!
    }

    // 2. Open with new default 256 KiB active mmap -> MUST salvage all legacy frames, resize active
    //    buffers to 256 KiB, and accept max 64 KiB payload + 128 B user_id through active mmap!
    let max_uid = "u".repeat(128);
    let big_64k = vec![0xABu8; 64 * 1024];
    {
        let store = MmapStore::open(StoreConfig::new(
            tmp.path().to_path_buf(),
            "upgrade-app",
            key.clone(),
        ))
        .unwrap();
        // Verify active_0.mmap was resized >= 256 KiB
        let mmap_len = std::fs::metadata(tmp.path().join("proc_main/active_0.mmap"))
            .unwrap()
            .len();
        assert!(mmap_len >= 256 * 1024, "active_0.mmap must upgrade to >= 256 KiB, got {mmap_len}");

        let s1 = store.append(tid, "big_evt", Priority::Critical, &max_uid, 2_000, &big_64k).unwrap();
        let s2 = store.append(tid, "big_evt", Priority::Normal, &max_uid, 2_001, &big_64k).unwrap();
        assert_eq!((s1, s2), (1, 2));
        // Drop without seal_active to verify 64 KiB active mmap frames survive crash recovery!
    }

    // 3. Reopen and verify ALL 4 events (2 legacy + 2 new 64 KiB) recovered with exact payloads!
    let store3 = MmapStore::open(StoreConfig::new(
        tmp.path().to_path_buf(),
        "upgrade-app",
        key.clone(),
    ))
    .unwrap();
    let all = decrypt_all_segments(&store3, "upgrade-app", &key);
    assert_eq!(all.len(), 4);
    let big_recovered = all.iter().filter(|e| e.payload.len() == 64 * 1024).count();
    assert_eq!(big_recovered, 2, "both 64 KiB events must survive crash recovery intact");
}

#[test]
fn boot_ledger_reader_loads_over_512_entries_without_truncation() {
    let tmp = tempdir().unwrap();
    let key = vec![0xAAu8; 32];
    let proc_dir = tmp.path().join("proc_main");
    std::fs::create_dir_all(&proc_dir).unwrap();

    // Synthesize a valid v1 boot_ledger.bin with 600 entries (> old 512 truncation bug!)
    let count = 600u32;
    let mut raw = Vec::with_capacity(12 + (count as usize) * 48);
    raw.extend_from_slice(b"ZTBL");
    raw.extend_from_slice(&1u32.to_le_bytes());
    raw.extend_from_slice(&count.to_le_bytes());
    let mut target_boot = [0u8; 16];
    for i in 0..count {
        let mut bid = [0u8; 16];
        bid[0..4].copy_from_slice(&i.to_le_bytes());
        bid[15] = 0x5A;
        if i == 599 {
            target_boot = bid;
        }
        raw.extend_from_slice(&bid);
        raw.extend_from_slice(&(100u64 + u64::from(i)).to_le_bytes()); // max_seq
        raw.extend_from_slice(&(u64::from(i) + 1).to_le_bytes()); // last_touch (599 is newest!)
        raw.extend_from_slice(&77u32.to_le_bytes()); // dropped_quota
        raw.extend_from_slice(&0u32.to_le_bytes());
        raw.extend_from_slice(&0u32.to_le_bytes());
        raw.extend_from_slice(&0u32.to_le_bytes());
    }
    std::fs::write(proc_dir.join("boot_ledger.bin"), &raw).unwrap();

    // Reopen store -> startup recovery prunes down to 256 newest entries, which MUST KEEP #599!
    let _store = MmapStore::open(StoreConfig::new(
        tmp.path().to_path_buf(),
        "ledger-600-app",
        key,
    ))
    .unwrap();

    // Inspect persisted boot_ledger.bin and verify target_boot (#599) survived with dropped_quota = 77!
    let after = std::fs::read(proc_dir.join("boot_ledger.bin")).unwrap();
    let after_count = u32::from_le_bytes(after[8..12].try_into().unwrap()) as usize;
    let mut found_599 = false;
    for idx in 0..after_count {
        let off = 12 + idx * 48;
        if &after[off..off + 16] == target_boot.as_slice() {
            let dq = u32::from_le_bytes(after[off + 32..off + 36].try_into().unwrap());
            assert_eq!(dq, 77);
            found_599 = true;
            break;
        }
    }
    assert!(found_599, "entry #599 (beyond old 512 truncation limit) must be loaded and retained");
}

#[test]
fn best_effort_physical_isolation_25pct_subquota_and_scoped_table_dict() {
    let tmp = tempdir().unwrap();
    let key = vec![0x55u8; 32];
    let mut cfg = StoreConfig::new(tmp.path().to_path_buf(), "be-iso-app", key.clone());
    cfg.max_disk_bytes = 2 * 1024 * 1024; // 2 MiB -> 25% BE sub-quota = 512 KiB
    cfg.target_chunk_raw_bytes = 32 * 1024;

    let store = MmapStore::open(cfg.clone()).unwrap();

    // 1. Write 20 Core events (Critical + Normal) across 2 tables
    let t_pay = store.register_table_public("pay").unwrap();
    let t_click = store.register_table_public("click").unwrap();
    for i in 0..10u32 {
        let p = format!("{{\"core_c\":{i}}}");
        store.append(t_pay, "pay", Priority::Critical, "u_core", 1000 + i64::from(i), p.as_bytes()).unwrap();
        let p2 = format!("{{\"core_n\":{i}}}");
        store.append(t_click, "click", Priority::Normal, "u_core", 2000 + i64::from(i), p2.as_bytes()).unwrap();
    }
    store.seal_active_core_only(true).unwrap();

    // Register 100 extra tables to prove scoped table_dict_for_segments never bloats Core batches!
    for i in 0..100u32 {
        store.register_table_public(&format!("rtc_extra_table_{i}")).unwrap();
    }

    // 2. Flood BestEffort with ~900 KiB of incompressible data (> 512 KiB 25% BE sub-quota, < 2 MiB global!)
    let t_rtc = store.register_table_public("rtc_audio").unwrap();
    let mut seed: u64 = 0x1234_5678_9ABC_DEF0;
    for batch_i in 0..30u32 {
        let mut bufs = Vec::with_capacity(8);
        for _ in 0..8u32 {
            let mut buf = vec![0u8; 4000];
            for b in &mut buf {
                seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                *b = (seed >> 24) as u8;
            }
            bufs.push(buf);
        }
        let items: Vec<zerotrack_store_mmap::BatchEventInput<'_>> = bufs
            .iter()
            .enumerate()
            .map(|(j, buf)| zerotrack_store_mmap::BatchEventInput {
                table_id: t_rtc,
                table_name: "rtc_audio",
                user_id: "u_rtc",
                timestamp_ms: 5000 + i64::from(batch_i * 10 + j as u32),
                payload: buf.as_slice(),
            })
            .collect();
        let report = store.append_batch_best_effort(&items);
        assert!(report.first_error.is_none(), "unexpected BE append error: {:?}", report.first_error);
        store.seal_active(true).unwrap();
    }

    // Verify physical isolation: active_be_0.mmap and segments_be/ exist!
    assert!(tmp.path().join("proc_main/active_be_0.mmap").exists());
    assert!(tmp.path().join("proc_main/segments_be").exists());

    // Core Critical & Normal MUST have 0 drops (all 20 events intact!)
    let core_lease = store
        .lease_next_batch_with_options(
            1024 * 1024,
            zerotrack_proto::PriorityMask::CORE_ONLY,
            10_000,
            60_000,
            zerotrack_store_mmap::LeaseOptions::default(),
        )
        .unwrap()
        .expect("core segments must be intact");
    assert!(!core_lease.segments.is_empty());
    // Level-1 BE sub-quota MUST have evicted BE segments (recorded in snapshot.dropped_quota)
    assert!(
        core_lease.snapshot.dropped_quota > 0,
        "BE flood > 25% sub-quota must trigger Level-1 BE eviction"
    );
    // P0-9: Scoped table dict for Core segments must ONLY contain pay & click (NOT 100 extra tables!)
    let seg_ids: Vec<u64> = core_lease.segments.iter().map(|s| s.segment_id).collect();
    let scoped = store.table_dict_for_segments(&seg_ids);
    assert!(
        scoped.len() <= 2,
        "scoped table_dict must only include tables used by leased segments, got {}",
        scoped.len()
    );
    let mut core_count = 0usize;
    for seg in &core_lease.segments {
        let mut raw = vec![0u8; seg.total_bytes as usize];
        let n = store
            .read_segment_into(seg.segment_id, core_lease.lease_gen, 0, &mut raw)
            .unwrap();
        raw.truncate(n);
        let keys = zerotrack_proto::derive_epoch_keys(
            &key,
            "be-iso-app",
            &store.install_id(),
            &seg.boot_id,
            zerotrack_proto::CipherSuite::ChaCha20Poly1305,
            1,
        )
        .unwrap();
        let (_, evs) = zerotrack_proto::decode_and_decrypt_segment(
            "be-iso-app",
            &store.install_id(),
            &keys.enc_key,
            &raw,
        )
        .unwrap();
        assert!(evs.iter().all(|e| e.priority != Priority::BestEffort));
        core_count += evs.len();
    }
    assert_eq!(core_count, 20, "all 20 Core events must survive BE sub-quota eviction with 0 drops");
}

#[test]
fn concurrent_purge_all_and_async_sealer_never_deadlocks() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use std::thread;

    let tmp = tempdir().unwrap();
    let mut cfg = StoreConfig::new(tmp.path().to_path_buf(), "purge-stress", vec![0x77; 32]);
    cfg.soft_watermark = 8 * 1024;
    cfg.data_capacity = 32 * 1024;
    let store = Arc::new(MmapStore::open(cfg).unwrap());
    let stop = Arc::new(AtomicBool::new(false));

    let s1 = Arc::clone(&store);
    let st1 = Arc::clone(&stop);
    let writer = thread::spawn(move || {
        let tid = fnv1a_32(b"stress_t");
        let payload = vec![0x41u8; 2048];
        let mut i = 0i64;
        while !st1.load(Ordering::Relaxed) {
            let _ = s1.append(tid, "stress_t", Priority::Normal, "u1", 1000 + i, &payload);
            let _ = s1.seal_active(false);
            i += 1;
        }
    });

    for _ in 0..15 {
        store.purge_all(false).unwrap();
        thread::sleep(std::time::Duration::from_millis(5));
    }
    stop.store(true, Ordering::Relaxed);
    writer.join().unwrap();
}
