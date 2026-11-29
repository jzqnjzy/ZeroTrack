use std::env;
use std::fs;
use std::path::PathBuf;
use std::process::ExitCode;

use zerotrack_proto::*;
use zerotrack_store_mmap::*;

fn decode_hex(s: &str) -> Result<Vec<u8>, String> {
    let clean = s.trim().trim_start_matches("0x");
    if clean.len() % 2 != 0 {
        return Err("hex string length must be even".into());
    }
    let mut out = Vec::with_capacity(clean.len() / 2);
    let bytes = clean.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        let pair = std::str::from_utf8(&bytes[i..i + 2]).map_err(|e| e.to_string())?;
        let val = u8::from_str_radix(pair, 16).map_err(|e| e.to_string())?;
        out.push(val);
        i += 2;
    }
    Ok(out)
}

fn to_hex(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        s.push_str(&format!("{b:02x}"));
    }
    s
}

fn cmd_inspect_mmap(path: &str) -> Result<(), String> {
    let bytes = fs::read(path).map_err(|e| format!("read {path}: {e}"))?;
    let hdr = decode_mmap_header(&bytes).map_err(|e| format!("invalid mmap header: {e}"))?;
    println!("=== ZeroTrack Active Mmap ===");
    println!("file          : {path} ({} bytes)", bytes.len());
    println!("state         : {:?}", hdr.state);
    println!("data_offset   : {} bytes", hdr.data_offset);
    println!("data_capacity : {} bytes", hdr.data_capacity);
    println!("boot_id       : {}", to_hex(&hdr.boot_id));
    println!("buffer_gen    : {}", hdr.buffer_generation);

    let start = hdr.data_offset as usize;
    let end = start + hdr.data_capacity as usize;
    let data = bytes.get(start..end).ok_or("mmap file shorter than header capacity")?;
    let mut off = 0usize;
    let mut expected_fno = 0u32;
    let mut count = 0usize;
    while off < data.len() {
        match decode_active_frame(&data[off..], hdr.buffer_generation, expected_fno) {
            Ok(Some((frame, stride))) => {
                println!(
                    "  frame[{expected_fno}] seq={} prio={:?} table_id={} user='{}' ts={} payload_len={} stride={}",
                    frame.event_seq,
                    frame.priority,
                    frame.table_id,
                    frame.user_id,
                    frame.timestamp_ms,
                    frame.payload.len(),
                    stride
                );
                off += stride;
                expected_fno += 1;
                count += 1;
            }
            Ok(None) => break,
            Err(e) => {
                println!("  [stop at offset {off}: {e}]");
                break;
            }
        }
    }
    println!("valid frames  : {count}");
    Ok(())
}

fn cmd_inspect_segment(
    path: &str,
    app_id: Option<&str>,
    install_hex: Option<&str>,
    key_hex: Option<&str>,
) -> Result<(), String> {
    let bytes = fs::read(path).map_err(|e| format!("read {path}: {e}"))?;
    let parsed = parse_segment(&bytes).map_err(|e| format!("invalid segment: {e}"))?;
    let h = parsed.header;
    println!("=== ZeroTrack Segment (.zts) ===");
    println!("file        : {path} ({} bytes)", bytes.len());
    println!("segment_id  : {} (split_depth={})", h.segment_id, h.split_depth);
    println!("boot_id     : {}", to_hex(&h.boot_id));
    println!("priority    : {:?}", h.priority);
    println!("compression : {:?} | cipher: {:?} | key_id: {}", h.compression, h.cipher, h.key_id);
    println!("events      : {} (seq {}..={})", h.event_count, h.min_seq, h.max_seq);
    println!("chunks      : {}", h.chunk_count);
    for (idx, ch) in parsed.chunks.iter().enumerate() {
        println!(
            "  chunk[{idx}] orig_seg={} orig_idx={} events={} seq={}..={} raw={}B cipher={}B",
            ch.header.origin_segment_id,
            ch.header.chunk_index,
            ch.header.event_count,
            ch.header.chunk_min_seq,
            ch.header.chunk_max_seq,
            ch.header.raw_len,
            ch.header.cipher_len
        );
    }

    if let (Some(app), Some(inst_h), Some(key_h)) = (app_id, install_hex, key_hex) {
        let inst_v = decode_hex(inst_h)?;
        let inst: [u8; 16] = inst_v.try_into().map_err(|_| "install_id must be 16 bytes hex")?;
        let dev_key = decode_hex(key_h)?;
        let keys = derive_epoch_keys(&dev_key, app, &inst, &h.boot_id, h.cipher, h.key_id)
            .map_err(|e| format!("derive keys: {e}"))?;
        let (_, events) = decode_and_decrypt_segment(app, &inst, &keys.enc_key, &bytes)
            .map_err(|e| format!("decrypt failed: {e}"))?;
        println!("decrypted   : OK ({} events)", events.len());
        for ev in events.iter().take(10) {
            let preview = String::from_utf8_lossy(&ev.payload);
            let short = if preview.len() > 64 { &preview[..64] } else { &preview };
            println!(
                "  ev seq={} table_id={} user='{}' payload='{}'",
                ev.event_seq, ev.table_id, ev.user_id, short
            );
        }
    }
    Ok(())
}

fn cmd_golden_demo(dir: &str) -> Result<(), String> {
    let root = PathBuf::from(dir);
    let key = vec![0x42u8; 32];
    let app_id = "zerotrack-demo";
    let mut cfg = StoreConfig::new(root.clone(), app_id, key.clone());
    cfg.target_chunk_raw_bytes = 2048;

    let store = MmapStore::open(cfg).map_err(|e| format!("open store: {e}"))?;
    let login_id = fnv1a_32(b"login");
    let pay_id = fnv1a_32(b"pay");

    // Demonstrate [small 1, big 2, small 3..12]
    store.append(login_id, "login", Priority::Normal, "u_10086", 1700000001000, b"{\"step\":\"open\"}").map_err(|e| e.to_string())?;
    store.append(pay_id, "pay", Priority::Urgent, "u_10086", 1700000002000, &vec![b'X'; 18 * 1024]).map_err(|e| e.to_string())?;
    for i in 3..=12 {
        let p = format!("{{\"event\":\"click\",\"idx\":{i},\"pad\":\"{}\"}}", "a".repeat(350));
        store.append(login_id, "login", Priority::Critical, "u_10086", 1700000000000 + i * 1000, p.as_bytes()).map_err(|e| e.to_string())?;
    }
    store.seal_active(true).map_err(|e| e.to_string())?;

    let plan = store
        .lease_next_batch(512 * 1024, PriorityMask::ALL, 1700000020000, 30_000)
        .map_err(|e| e.to_string())?
        .ok_or("no batch leased")?;

    let mut seg_blobs = Vec::new();
    for seg in &plan.segments {
        let mut buf = vec![0u8; seg.total_bytes as usize];
        let n = store
            .read_segment_into(seg.segment_id, plan.lease_gen, 0, &mut buf)
            .map_err(|e| e.to_string())?;
        buf.truncate(n);
        seg_blobs.push(buf);
    }

    let keys = derive_epoch_keys(
        &key,
        app_id,
        &store.install_id(),
        &plan.boot_id,
        CipherSuite::ChaCha20Poly1305,
        plan.key_id,
    )
    .map_err(|e| e.to_string())?;

    let dict = store.table_dict_entries();
    let env = encode_envelope(
        &BatchEnvelopeInput {
            app_id,
            install_id: store.install_id(),
            boot_id: plan.boot_id,
            key_id: plan.key_id,
            attempt_id: [0x11; 16],
            client_ts_ms: 1700000020000,
            auth_token: b"",
            table_dict: &dict,
            snapshot: plan.snapshot,
            segments: &seg_blobs,
        },
        &keys.auth_key,
    )
    .map_err(|e| e.to_string())?;

    let env_path = root.join("demo_batch.ztbe");
    fs::write(&env_path, &env.wire_bytes).map_err(|e| e.to_string())?;

    // Verify full envelope roundtrip
    let decoded = decode_and_verify_envelope(&env.wire_bytes, |a, i, b, k| {
        Ok(derive_epoch_keys(&key, a, i, b, CipherSuite::ChaCha20Poly1305, k)?.auth_key)
    })
    .map_err(|e| format!("verify envelope: {e}"))?;

    println!("=== ZeroTrack Golden Demo OK ===");
    println!("dir          : {}", root.display());
    println!("install_id   : {}", to_hex(&store.install_id()));
    println!("boot_id      : {}", to_hex(&plan.boot_id));
    println!("batch_digest : {}", to_hex(&decoded.batch_digest));
    println!("envelope     : {} ({} bytes)", env_path.display(), env.wire_bytes.len());
    println!(
        "snapshot     : rev={} max_seq={} pending=(p0={},p1={},p2={})",
        decoded.snapshot.snapshot_rev,
        decoded.snapshot.client_max_seq,
        decoded.snapshot.pending_critical,
        decoded.snapshot.pending_urgent,
        decoded.snapshot.pending_normal
    );
    Ok(())
}

fn collect_zsp_files(path: &std::path::Path, out: &mut Vec<PathBuf>) {
    if path.is_file() {
        let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
        if name.ends_with(".zsp") || name.ends_with(".zsp.sealed") {
            out.push(path.to_path_buf());
        }
        return;
    }
    if let Ok(rd) = fs::read_dir(path) {
        for entry in rd.flatten() {
            let p = entry.path();
            if p.is_dir() {
                if !entry.file_name().to_string_lossy().starts_with('.') {
                    collect_zsp_files(&p, out);
                }
            } else {
                collect_zsp_files(&p, out);
            }
        }
    }
}

fn cmd_spool_inspect(target: &str, tail_n: Option<usize>) -> Result<(), String> {
    let root = PathBuf::from(target);
    if !root.exists() {
        return Err(format!("path does not exist: {target}"));
    }
    let mut files = Vec::new();
    collect_zsp_files(&root, &mut files);
    files.sort();

    let mut all_lines = Vec::new();
    let mut total_truncated_bytes = 0usize;
    for f in &files {
        let bytes = fs::read(f).map_err(|e| format!("read {}: {e}", f.display()))?;
        let allow_trunc = !f.to_string_lossy().ends_with(".zsp.sealed");
        match zerotrack_spool::parse_segment_frames(&bytes, allow_trunc) {
            Ok(parsed) => {
                total_truncated_bytes += parsed.truncated_tail_bytes;
                for fr in parsed.frames {
                    let payload_str = String::from_utf8_lossy(&fr.payload);
                    all_lines.push(format!(
                        "[{}] seq={} prio={:?} ts={} table={} user={} payload={}",
                        f.file_name().and_then(|n| n.to_str()).unwrap_or("?"),
                        fr.event_seq,
                        fr.priority,
                        fr.event_time_ms,
                        fr.table,
                        fr.user_id,
                        payload_str
                    ));
                }
            }
            Err(e) => {
                all_lines.push(format!("[{}] CORRUPTED: {e}", f.display()));
            }
        }
    }

    let start = match tail_n {
        Some(n) if n < all_lines.len() => all_lines.len() - n,
        _ => 0,
    };
    println!(
        "=== ZeroTrack Spool Inspect ({} files, {} frames, truncated_tail={}B) ===",
        files.len(),
        all_lines.len(),
        total_truncated_bytes
    );
    for line in &all_lines[start..] {
        println!("{line}");
    }
    Ok(())
}

fn main() -> ExitCode {
    let args: Vec<String> = env::args().collect();
    let res = match args.get(1).map(String::as_str) {
        Some("inspect-mmap") => match args.get(2) {
            Some(p) => cmd_inspect_mmap(p),
            None => Err("usage: zt-cli inspect-mmap <path>".into()),
        },
        Some("inspect-segment") => match args.get(2) {
            Some(p) => cmd_inspect_segment(
                p,
                args.get(3).map(String::as_str),
                args.get(4).map(String::as_str),
                args.get(5).map(String::as_str),
            ),
            None => Err("usage: zt-cli inspect-segment <path> [app_id install_id_hex key_hex]".into()),
        },
        Some("golden-demo") => match args.get(2) {
            Some(d) => cmd_golden_demo(d),
            None => Err("usage: zt-cli golden-demo <dir>".into()),
        },
        Some("spool-inspect") => match args.get(2) {
            Some(p) => {
                let tail_n = args
                    .windows(2)
                    .find(|w| w[0] == "--tail")
                    .and_then(|w| w[1].parse::<usize>().ok());
                cmd_spool_inspect(p, tail_n)
            }
            None => Err("usage: zt-cli spool-inspect <zsp-file-or-dir> [--tail N]".into()),
        },
        _ => {
            println!("ZeroTrack CLI (v0.3)");
            println!("  zt-cli inspect-mmap <active.mmap>");
            println!("  zt-cli inspect-segment <seg.zts> [app_id install_id_hex key_hex]");
            println!("  zt-cli spool-inspect <zsp-file-or-dir> [--tail N]");
            println!("  zt-cli golden-demo <output_dir>");
            Ok(())
        }
    };

    match res {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::FAILURE
        }
    }
}
