use ed25519_dalek::{Signer, SigningKey};
use zerotrack_proto::*;

fn test_ids() -> ([u8; 16], [u8; 16], [u8; 32]) {
    let install_id = [
        0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x47, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff,
        0x01,
    ];
    let boot_id = [
        0xa1, 0xb2, 0xc3, 0xd4, 0xe5, 0xf6, 0x47, 0x08, 0x89, 0x9a, 0xab, 0xbc, 0xcd, 0xde, 0xef,
        0x10,
    ];
    let device_key = [0x42u8; 32];
    (install_id, boot_id, device_key)
}

#[test]
fn golden_fnv1a_login_exceeds_i32_max() {
    // Verified regression vector from Codex P0-8:
    // "login" must hash to 3_380_555_570 (0xC97D8A32), confirming BIGINT requirement in PG.
    assert_eq!(fnv1a_32(b"login"), 3_380_555_570);
    assert!(fnv1a_32(b"login") > i32::MAX as u32);
}

#[test]
fn golden_magic_ascii_byte_order() {
    let (install_id, boot_id, _) = test_ids();
    let mmap_hdr = MmapHeader {
        flags: 0,
        state: MmapState::Active,
        data_offset: 16384,
        data_capacity: DEFAULT_DATA_CAPACITY as u32,
        boot_id,
        buffer_generation: 7,
    };
    let enc = encode_mmap_header(&mmap_hdr);
    assert_eq!(&enc[0..4], b"ZTMB");
    let dec = decode_mmap_header(&enc).unwrap();
    assert_eq!(dec, mmap_hdr);

    // Mutating state byte (0x08..0x0C) must NOT break header_crc32!
    let mut enc_sealing = enc;
    enc_sealing[8..12].copy_from_slice(&(MmapState::Sealing as u32).to_le_bytes());
    let dec_sealing = decode_mmap_header(&enc_sealing).unwrap();
    assert_eq!(dec_sealing.state, MmapState::Sealing);

    let seg_hdr = SegmentHeader {
        priority: Priority::Critical,
        compression: Compression::Lz4Block,
        cipher: CipherSuite::ChaCha20Poly1305,
        key_id: 1,
        chunk_count: 1,
        split_depth: 0,
        boot_id,
        segment_id: 1,
        min_seq: 1,
        max_seq: 10,
        event_count: 10,
    };
    let seg_enc = seg_hdr.encode();
    assert_eq!(&seg_enc[0..4], b"ZTSG");
    assert_eq!(SegmentHeader::decode(&seg_enc).unwrap(), seg_hdr);
    let _ = install_id;
}

#[test]
fn golden_snapshot_exact_64_bytes() {
    let snap = ClientStatusSnapshot {
        snapshot_rev: 99,
        snapshot_at_ms: 1_795_685_400_000,
        client_max_seq: 500,
        pending_critical: 1,
        pending_urgent: 20,
        pending_normal: 100,
        pending_bytes: 65_536,
        dropped_quota: 5,
        dropped_oversize: 1,
        dropped_corrupted: 0,
        dropped_saturated: 0,
    };
    let encoded = snap.encode();
    assert_eq!(encoded.len(), 64);
    assert_eq!(encoded[0], SNAPSHOT_VERSION);
    assert_eq!(u16::from_le_bytes([encoded[1], encoded[2]]), 64);
    let (decoded, consumed) = ClientStatusSnapshot::decode(&encoded).unwrap();
    assert_eq!(consumed, 64);
    assert_eq!(decoded, snap);
}

#[test]
fn golden_active_frame_4byte_alignment_and_unaligned_payloads() {
    let mut buf = vec![0u8; 4096];
    let mut offset = 0usize;
    // Payloads of lengths 0, 1, 2, 3, 5, 13 to exercise every alignment remainder mod 4.
    let lengths = [0usize, 1, 2, 3, 5, 13];
    for (idx, &plen) in lengths.iter().enumerate() {
        assert_eq!(offset % 4, 0, "frame start must always be 4B aligned");
        let frame = ActiveFrame {
            buffer_generation: 42,
            frame_no: idx as u32,
            event_seq: (idx as u64) * 2 + 1, // non-contiguous event_seq (simulating big events!)
            table_id: fnv1a_32(b"login"),
            priority: Priority::Urgent,
            timestamp_ms: 1_795_685_400_000 + idx as i64,
            user_id: if idx % 2 == 0 { "u_10086".into() } else { "".into() },
            payload: vec![0xAB; plen],
        };
        let (logical_len, stride) =
            encode_active_frame_into(&frame, &mut buf[offset..], true).unwrap();
        assert_eq!(stride % 4, 0);
        assert!(logical_len as usize >= ACTIVE_FRAME_FIXED_OVERHEAD);
        offset += stride;
    }
    // Zero sentinel at next 4B aligned offset
    assert_eq!(offset % 4, 0);
    buf[offset..offset + 4].copy_from_slice(&0u32.to_le_bytes());

    // Decode all frames sequentially verifying generation + frame_no
    let mut cur = 0usize;
    for (idx, &plen) in lengths.iter().enumerate() {
        let (dec, stride) = decode_active_frame(&buf[cur..], 42, idx as u32)
            .unwrap()
            .expect("frame should decode");
        assert_eq!(dec.event_seq, (idx as u64) * 2 + 1);
        assert_eq!(dec.payload.len(), plen);
        cur += stride;
    }
    assert!(decode_active_frame(&buf[cur..], 42, lengths.len() as u32)
        .unwrap()
        .is_none());
}

#[test]
fn golden_chunked_aead_double_413_split_zero_decrypt_and_envelope() {
    let (install_id, boot_id, device_key) = test_ids();
    let app_id = "luluchat-android";
    let key_id = 1u16;
    let keys = derive_epoch_keys(
        &device_key,
        app_id,
        &install_id,
        &boot_id,
        CipherSuite::ChaCha20Poly1305,
        key_id,
    )
    .unwrap();

    // Create 60 events (~45 KiB total) so seal_segment creates >= 4 Micro-Chunks (target 8 KiB each).
    let mut events = Vec::new();
    for i in 1..=60u64 {
        events.push(EventRecord {
            event_seq: i * 3, // non-contiguous priority-filtered seqs
            table_id: fnv1a_32(b"login"),
            priority: Priority::Urgent,
            timestamp_ms: 1_795_685_400_000 + i as i64,
            user_id: "u_10086".into(),
            payload: vec![(i & 0xFF) as u8; 700],
        });
    }

    let mut chunk_ctr = 0u64;
    let seg_bytes = seal_segment(
        app_id,
        &install_id,
        &boot_id,
        10,
        Priority::Urgent,
        Compression::Lz4Block,
        CipherSuite::ChaCha20Poly1305,
        key_id,
        &keys.enc_key,
        NonceDomain::Normal,
        &mut chunk_ctr,
        8 * 1024,
        &events,
    )
    .unwrap();

    let parsed = parse_segment(&seg_bytes).unwrap();
    assert!(parsed.chunks.len() >= 4, "expected >= 4 chunks, got {}", parsed.chunks.len());

    // First 413 split (ZERO DECRYPT!)
    let (left, right) = split_segment_zero_decrypt(&seg_bytes, 11, 12).unwrap().unwrap();
    // Second 413 split on left child (depth = 2, ZERO DECRYPT!)
    let (ll, lr) = split_segment_zero_decrypt(&left, 13, 14).unwrap().unwrap();

    // Verify ALL 3 resulting segments decrypt cleanly with original AEAD tags intact!
    let mut recovered = Vec::new();
    for part in [&ll, &lr, &right] {
        let (hdr, evs) = decode_and_decrypt_segment(app_id, &install_id, &keys.enc_key, part).unwrap();
        assert!(hdr.split_depth >= 1);
        assert_eq!(hdr.event_count as usize, evs.len());
        recovered.extend(evs);
    }
    assert_eq!(recovered, events);

    // Wrap into BatchEnvelope and verify HMAC + batch_digest
    let dict = vec![TableDictEntry::new("login").unwrap()];
    let snap = ClientStatusSnapshot {
        snapshot_rev: 5,
        snapshot_at_ms: 1_795_685_401_000,
        client_max_seq: 180,
        pending_urgent: 12,
        ..Default::default()
    };
    let env = encode_envelope(
        &BatchEnvelopeInput {
            app_id,
            install_id,
            boot_id,
            key_id,
            attempt_id: [0x77; 16],
            client_ts_ms: 1_795_685_401_000,
            auth_token: b"short-jwt-token",
            table_dict: &dict,
            snapshot: snap,
            segments: &[ll.clone(), lr.clone()],
        },
        &keys.auth_key,
    )
    .unwrap();

    // Retry with different attempt_id / client_ts / auth_token MUST yield identical batch_digest!
    let env_retry = encode_envelope(
        &BatchEnvelopeInput {
            app_id,
            install_id,
            boot_id,
            key_id,
            attempt_id: [0x88; 16],
            client_ts_ms: 1_795_685_409_999,
            auth_token: b"refreshed-jwt-token",
            table_dict: &dict,
            snapshot: snap,
            segments: &[ll, lr],
        },
        &keys.auth_key,
    )
    .unwrap();
    assert_eq!(env.batch_digest, env_retry.batch_digest);

    let dec_env = decode_and_verify_envelope(&env.wire_bytes, |a, i, b, k| {
        Ok(derive_epoch_keys(&device_key, a, i, b, CipherSuite::ChaCha20Poly1305, k)?.auth_key)
    })
    .unwrap();
    assert_eq!(dec_env.snapshot, snap);
    assert_eq!(dec_env.table_dict, dict);
    assert_eq!(dec_env.segments_parsed.len(), 2);

    // Tampering any byte inside snapshot MUST fail envelope HMAC!
    let mut tampered = env.wire_bytes.clone();
    let mid = tampered.len() / 2;
    tampered[mid] ^= 0x01;
    let err = decode_and_verify_envelope(&tampered, |a, i, b, k| {
        Ok(derive_epoch_keys(&device_key, a, i, b, CipherSuite::ChaCha20Poly1305, k)?.auth_key)
    })
    .unwrap_err();
    assert_eq!(err, ProtoError::EnvelopeMacInvalid);
}

#[test]
fn golden_rejects_plaintext_cipher_and_trailing_bytes() {
    assert_eq!(CipherSuite::from_u8(0), Err(ProtoError::ForbiddenPlaintextCipher));

    let (install_id, boot_id, device_key) = test_ids();
    let keys = derive_epoch_keys(
        &device_key,
        "app",
        &install_id,
        &boot_id,
        CipherSuite::Aes128Gcm,
        1,
    )
    .unwrap();
    let mut ctr = 0;
    let mut seg = seal_segment(
        "app",
        &install_id,
        &boot_id,
        1,
        Priority::Critical,
        Compression::Lz4Block,
        CipherSuite::Aes128Gcm,
        1,
        &keys.enc_key,
        NonceDomain::Normal,
        &mut ctr,
        16 * 1024,
        &[EventRecord {
            event_seq: 1,
            table_id: fnv1a_32(b"pay"),
            priority: Priority::Critical,
            timestamp_ms: 1000,
            user_id: "u1".into(),
            payload: b"hello".to_vec(),
        }],
    )
    .unwrap();

    // Appending 1 trailing byte must be rejected!
    seg.push(0x00);
    assert_eq!(parse_segment(&seg), Err(ProtoError::TrailingBytes(1)));
}

#[test]
fn golden_ed25519_config_signature() {
    let signing_key = SigningKey::from_bytes(&[0x55u8; 32]);
    let pub_key = signing_key.verifying_key().to_bytes();
    let jcs = br#"{"app_id":"luluchat","config_epoch":1,"config_version":2}"#;
    let mut msg = Vec::new();
    msg.extend_from_slice(CONFIG_SIGN_DOMAIN);
    msg.extend_from_slice(jcs);
    let sig = signing_key.sign(&msg).to_bytes();

    verify_config_signature(&pub_key, jcs, &sig).unwrap();
    let mut bad = sig;
    bad[0] ^= 0x80;
    assert_eq!(
        verify_config_signature(&pub_key, jcs, &bad),
        Err(ProtoError::SignatureInvalid)
    );
}
