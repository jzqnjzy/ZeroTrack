use alloc::string::String;
use alloc::vec::Vec;
use sha2::{Digest, Sha256};

use crate::crypto::{compute_envelope_mac, verify_envelope_mac, ENVELOPE_MAC_LEN};
use crate::error::ProtoError;
use crate::segment::{parse_segment, ParsedSegment};
use crate::types::{
    fnv1a_32, read_array, read_i64_le, read_u16_le, read_u32_le, read_u8, slice_at,
    ClientStatusSnapshot, TableDictEntry,
};
use crate::{
    BATCH_DIGEST_DOMAIN, ENVELOPE_FLAG_STATUS_SYNC, MAGIC_ENVELOPE, MAX_APP_ID_LEN,
    MAX_TABLE_NAME_LEN, MAX_USER_ID_LEN, PROTOCOL_VERSION, STATUS_SYNC_DIGEST_DOMAIN,
};

#[derive(Debug, Clone)]
pub struct BatchEnvelopeInput<'a> {
    pub app_id: &'a str,
    pub install_id: [u8; 16],
    pub boot_id: [u8; 16],
    pub key_id: u16,
    pub attempt_id: [u8; 16],
    pub client_ts_ms: i64,
    pub auth_token: &'a [u8],
    pub table_dict: &'a [TableDictEntry],
    pub snapshot: ClientStatusSnapshot,
    pub segments: &'a [Vec<u8>],
}

/// Lightweight 0-segment terminal status-sync envelope (`flags = ENVELOPE_FLAG_STATUS_SYNC`)
/// used to synchronize final `pending = 0` + `dropped_quota` for boots evicted to empty.
#[derive(Debug, Clone)]
pub struct StatusSyncEnvelopeInput<'a> {
    pub app_id: &'a str,
    pub install_id: [u8; 16],
    pub boot_id: [u8; 16],
    pub key_id: u16,
    pub attempt_id: [u8; 16],
    pub client_ts_ms: i64,
    pub auth_token: &'a [u8],
    pub user_id: &'a str,
    pub snapshot: ClientStatusSnapshot,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BatchEnvelope {
    pub batch_digest: [u8; 32],
    pub wire_bytes: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodedEnvelope {
    pub app_id: String,
    pub install_id: [u8; 16],
    pub boot_id: [u8; 16],
    pub key_id: u16,
    pub attempt_id: [u8; 16],
    pub batch_digest: [u8; 32],
    pub client_ts_ms: i64,
    pub auth_token: Vec<u8>,
    pub table_dict: Vec<TableDictEntry>,
    pub snapshot: ClientStatusSnapshot,
    pub segments_raw: Vec<Vec<u8>>,
    pub segments_parsed: Vec<ParsedSegment>,
    pub is_status_sync: bool,
    pub sync_user_id: String,
}

/// Deterministic digest for 0-segment status-sync envelopes:
/// SHA-256(b"ZTS3" || app_id || install_id || boot_id || snapshot.encode())
pub fn compute_status_sync_digest(
    app_id: &str,
    install_id: &[u8; 16],
    boot_id: &[u8; 16],
    snapshot: &ClientStatusSnapshot,
) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(STATUS_SYNC_DIGEST_DOMAIN);
    hasher.update((app_id.len() as u16).to_le_bytes());
    hasher.update(app_id.as_bytes());
    hasher.update(install_id);
    hasher.update(boot_id);
    hasher.update(snapshot.encode());
    let res = hasher.finalize();
    let mut out = [0u8; 32];
    out.copy_from_slice(&res);
    out
}

/// Deterministic strong batch content digest:
/// SHA-256(b"ZTB3" || app_id || install_id || boot_id || sorted([origin_seg_id, chunk_idx, cipher_len, tag]))
pub fn compute_batch_digest(
    app_id: &str,
    install_id: &[u8; 16],
    boot_id: &[u8; 16],
    parsed_segments: &[ParsedSegment],
) -> [u8; 32] {
    let mut chunk_entries: Vec<(u64, u32, u32, [u8; 16])> = Vec::new();
    for seg in parsed_segments {
        for ch in &seg.chunks {
            chunk_entries.push((
                ch.header.origin_segment_id,
                ch.header.chunk_index,
                ch.header.cipher_len,
                ch.auth_tag,
            ));
        }
    }
    chunk_entries.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.cmp(&b.1)).then(a.3.cmp(&b.3)));

    let mut hasher = Sha256::new();
    hasher.update(BATCH_DIGEST_DOMAIN);
    hasher.update((app_id.len() as u16).to_le_bytes());
    hasher.update(app_id.as_bytes());
    hasher.update(install_id);
    hasher.update(boot_id);
    for (orig_seg, ch_idx, ct_len, tag) in chunk_entries {
        hasher.update(orig_seg.to_le_bytes());
        hasher.update(ch_idx.to_le_bytes());
        hasher.update(ct_len.to_le_bytes());
        hasher.update(tag);
    }
    let res = hasher.finalize();
    let mut out = [0u8; 32];
    out.copy_from_slice(&res);
    out
}

pub fn encode_envelope(
    input: &BatchEnvelopeInput<'_>,
    auth_key: &[u8; 32],
) -> Result<BatchEnvelope, ProtoError> {
    if input.app_id.is_empty() || input.app_id.len() > MAX_APP_ID_LEN {
        return Err(ProtoError::InvalidLength {
            field: "app_id",
            value: input.app_id.len(),
            limit: MAX_APP_ID_LEN,
        });
    }
    if input.segments.is_empty() || input.segments.len() > u16::MAX as usize {
        return Err(ProtoError::InvalidLength {
            field: "segment_count",
            value: input.segments.len(),
            limit: u16::MAX as usize,
        });
    }
    if input.auth_token.len() > u16::MAX as usize {
        return Err(ProtoError::InvalidLength {
            field: "auth_token",
            value: input.auth_token.len(),
            limit: u16::MAX as usize,
        });
    }

    let mut parsed_segs = Vec::with_capacity(input.segments.len());
    for seg_bytes in input.segments {
        let parsed = parse_segment(seg_bytes)?;
        if parsed.header.boot_id != input.boot_id {
            return Err(ProtoError::DomainMismatch(
                "segment boot_id mismatches envelope boot_id",
            ));
        }
        if parsed.header.key_id != input.key_id {
            return Err(ProtoError::DomainMismatch(
                "segment key_id mismatches envelope key_id",
            ));
        }
        parsed_segs.push(parsed);
    }

    let batch_digest =
        compute_batch_digest(input.app_id, &input.install_id, &input.boot_id, &parsed_segs);

    // 1. Immutable header prefix (covered by HMAC)
    let mut hdr_immutable = Vec::with_capacity(64 + input.app_id.len());
    hdr_immutable.extend_from_slice(&MAGIC_ENVELOPE);
    hdr_immutable.push(PROTOCOL_VERSION);
    hdr_immutable.push(0u8); // flags
    hdr_immutable.extend_from_slice(&input.key_id.to_le_bytes());
    hdr_immutable.extend_from_slice(&(input.segments.len() as u16).to_le_bytes());
    hdr_immutable.push(input.app_id.len() as u8);
    hdr_immutable.extend_from_slice(input.app_id.as_bytes());
    hdr_immutable.extend_from_slice(&input.install_id);
    hdr_immutable.extend_from_slice(&input.boot_id);

    // 2. Per-attempt mutable header fields (attempt_id, client_ts_ms, auth_token)
    // Note: batch_digest is immutable and covered by HMAC.
    let mut tail_body = Vec::new();
    // Table dict
    tail_body.extend_from_slice(
        &u16::try_from(input.table_dict.len())
            .map_err(|_| ProtoError::ArithmeticOverflow)?
            .to_le_bytes(),
    );
    for entry in input.table_dict {
        if entry.table_name.is_empty() || entry.table_name.len() > MAX_TABLE_NAME_LEN {
            return Err(ProtoError::InvalidLength {
                field: "table_name",
                value: entry.table_name.len(),
                limit: MAX_TABLE_NAME_LEN,
            });
        }
        tail_body.extend_from_slice(&entry.table_id.to_le_bytes());
        tail_body.push(entry.table_name.len() as u8);
        tail_body.extend_from_slice(entry.table_name.as_bytes());
    }

    // 64B ClientStatusSnapshot
    tail_body.extend_from_slice(&input.snapshot.encode());

    // Segments payload
    for seg in input.segments {
        let len = u32::try_from(seg.len()).map_err(|_| ProtoError::ArithmeticOverflow)?;
        tail_body.extend_from_slice(&len.to_le_bytes());
        tail_body.extend_from_slice(seg);
    }

    // Compute HMAC over immutable envelope identity + batch_digest + table_dict + snapshot + segments
    let mac = compute_envelope_mac(auth_key, &[&hdr_immutable, &batch_digest, &tail_body])?;

    let mut wire = Vec::with_capacity(
        hdr_immutable.len() + 16 + 32 + 8 + 2 + input.auth_token.len() + tail_body.len() + ENVELOPE_MAC_LEN,
    );
    wire.extend_from_slice(&hdr_immutable);
    wire.extend_from_slice(&input.attempt_id);
    wire.extend_from_slice(&batch_digest);
    wire.extend_from_slice(&input.client_ts_ms.to_le_bytes());
    wire.extend_from_slice(&(input.auth_token.len() as u16).to_le_bytes());
    wire.extend_from_slice(input.auth_token);
    wire.extend_from_slice(&tail_body);
    wire.extend_from_slice(&mac);

    Ok(BatchEnvelope { batch_digest, wire_bytes: wire })
}

/// Encode a 0-segment terminal status-sync envelope (`flags = ENVELOPE_FLAG_STATUS_SYNC`).
pub fn encode_status_sync_envelope(
    input: &StatusSyncEnvelopeInput<'_>,
    auth_key: &[u8; 32],
) -> Result<BatchEnvelope, ProtoError> {
    if input.app_id.is_empty() || input.app_id.len() > MAX_APP_ID_LEN {
        return Err(ProtoError::InvalidLength {
            field: "app_id",
            value: input.app_id.len(),
            limit: MAX_APP_ID_LEN,
        });
    }
    if input.user_id.len() > MAX_USER_ID_LEN {
        return Err(ProtoError::InvalidLength {
            field: "user_id",
            value: input.user_id.len(),
            limit: MAX_USER_ID_LEN,
        });
    }
    if input.auth_token.len() > u16::MAX as usize {
        return Err(ProtoError::InvalidLength {
            field: "auth_token",
            value: input.auth_token.len(),
            limit: u16::MAX as usize,
        });
    }

    let batch_digest = compute_status_sync_digest(
        input.app_id,
        &input.install_id,
        &input.boot_id,
        &input.snapshot,
    );

    let mut hdr_immutable = Vec::with_capacity(64 + input.app_id.len());
    hdr_immutable.extend_from_slice(&MAGIC_ENVELOPE);
    hdr_immutable.push(PROTOCOL_VERSION);
    hdr_immutable.push(ENVELOPE_FLAG_STATUS_SYNC);
    hdr_immutable.extend_from_slice(&input.key_id.to_le_bytes());
    hdr_immutable.extend_from_slice(&0u16.to_le_bytes()); // segment_count == 0
    hdr_immutable.push(input.app_id.len() as u8);
    hdr_immutable.extend_from_slice(input.app_id.as_bytes());
    hdr_immutable.extend_from_slice(&input.install_id);
    hdr_immutable.extend_from_slice(&input.boot_id);

    let mut tail_body = Vec::with_capacity(2 + 64 + 1 + input.user_id.len());
    tail_body.extend_from_slice(&0u16.to_le_bytes()); // table_dict_count == 0
    tail_body.extend_from_slice(&input.snapshot.encode());
    tail_body.push(input.user_id.len() as u8);
    tail_body.extend_from_slice(input.user_id.as_bytes());

    let mac = compute_envelope_mac(auth_key, &[&hdr_immutable, &batch_digest, &tail_body])?;

    let mut wire = Vec::with_capacity(
        hdr_immutable.len() + 16 + 32 + 8 + 2 + input.auth_token.len() + tail_body.len() + ENVELOPE_MAC_LEN,
    );
    wire.extend_from_slice(&hdr_immutable);
    wire.extend_from_slice(&input.attempt_id);
    wire.extend_from_slice(&batch_digest);
    wire.extend_from_slice(&input.client_ts_ms.to_le_bytes());
    wire.extend_from_slice(&(input.auth_token.len() as u16).to_le_bytes());
    wire.extend_from_slice(input.auth_token);
    wire.extend_from_slice(&tail_body);
    wire.extend_from_slice(&mac);

    Ok(BatchEnvelope { batch_digest, wire_bytes: wire })
}

/// Decode a BatchEnvelope and verify `envelope_mac`, `batch_digest`, single-domain invariants,
/// and exact framing (no trailing bytes).
pub fn decode_and_verify_envelope(
    wire: &[u8],
    auth_key_lookup: impl FnOnce(&str, &[u8; 16], &[u8; 16], u16) -> Result<[u8; 32], ProtoError>,
) -> Result<DecodedEnvelope, ProtoError> {
    if wire.len() < 11 + ENVELOPE_MAC_LEN {
        return Err(ProtoError::TruncatedBuffer {
            needed: 11 + ENVELOPE_MAC_LEN,
            available: wire.len(),
        });
    }
    let magic: [u8; 4] = read_array(wire, 0)?;
    if magic != MAGIC_ENVELOPE {
        return Err(ProtoError::InvalidMagic { expected: MAGIC_ENVELOPE, actual: magic });
    }
    let version = read_u8(wire, 4)?;
    if version != PROTOCOL_VERSION {
        return Err(ProtoError::UnsupportedVersion(u16::from(version)));
    }
    let flags = read_u8(wire, 5)?;
    let is_status_sync = match flags {
        0 => false,
        ENVELOPE_FLAG_STATUS_SYNC => true,
        other => return Err(ProtoError::NonZeroReservedFlags(u16::from(other))),
    };
    let key_id = read_u16_le(wire, 6)?;
    let segment_count = read_u16_le(wire, 8)? as usize;
    if is_status_sync {
        if segment_count != 0 {
            return Err(ProtoError::InvalidLength {
                field: "segment_count",
                value: segment_count,
                limit: 0,
            });
        }
    } else if segment_count == 0 {
        return Err(ProtoError::InvalidLength {
            field: "segment_count",
            value: 0,
            limit: u16::MAX as usize,
        });
    }
    let app_id_len = read_u8(wire, 10)? as usize;
    if app_id_len == 0 || app_id_len > MAX_APP_ID_LEN {
        return Err(ProtoError::InvalidLength {
            field: "app_id",
            value: app_id_len,
            limit: MAX_APP_ID_LEN,
        });
    }
    let app_id_slice = slice_at(wire, 11, app_id_len)?;
    let app_id: String = core::str::from_utf8(app_id_slice)
        .map_err(|_| ProtoError::InvalidUtf8("app_id"))?
        .into();

    let mut off = 11 + app_id_len;
    let install_id: [u8; 16] = read_array(wire, off)?;
    off += 16;
    let boot_id: [u8; 16] = read_array(wire, off)?;
    off += 16;
    let hdr_immutable_end = off;

    let attempt_id: [u8; 16] = read_array(wire, off)?;
    off += 16;
    let batch_digest: [u8; 32] = read_array(wire, off)?;
    off += 32;
    let client_ts_ms = read_i64_le(wire, off)?;
    off += 8;
    let token_len = read_u16_le(wire, off)? as usize;
    off += 2;
    let auth_token = slice_at(wire, off, token_len)?.to_vec();
    off += token_len;

    let tail_body_start = off;
    let mac_start = wire
        .len()
        .checked_sub(ENVELOPE_MAC_LEN)
        .ok_or(ProtoError::TruncatedBuffer { needed: ENVELOPE_MAC_LEN, available: wire.len() })?;
    if tail_body_start > mac_start {
        return Err(ProtoError::TruncatedBuffer {
            needed: tail_body_start + ENVELOPE_MAC_LEN,
            available: wire.len(),
        });
    }

    let stored_mac: [u8; ENVELOPE_MAC_LEN] = read_array(wire, mac_start)?;
    let hdr_immutable = slice_at(wire, 0, hdr_immutable_end)?;
    let tail_body = slice_at(wire, tail_body_start, mac_start - tail_body_start)?;

    let auth_key = auth_key_lookup(&app_id, &install_id, &boot_id, key_id)?;
    verify_envelope_mac(&auth_key, &[hdr_immutable, &batch_digest, tail_body], &stored_mac)?;

    // Parse table dict
    let mut t_off = 0usize;
    let dict_count = read_u16_le(tail_body, t_off)? as usize;
    t_off += 2;
    let mut table_dict = Vec::with_capacity(dict_count);
    for _ in 0..dict_count {
        let tid = read_u32_le(tail_body, t_off)?;
        t_off += 4;
        let name_len = read_u8(tail_body, t_off)? as usize;
        t_off += 1;
        let name_slice = slice_at(tail_body, t_off, name_len)?;
        t_off += name_len;
        let table_name: String = core::str::from_utf8(name_slice)
            .map_err(|_| ProtoError::InvalidUtf8("table_name"))?
            .into();
        if fnv1a_32(table_name.as_bytes()) != tid {
            return Err(ProtoError::DomainMismatch("table_dict table_id mismatches fnv1a_32"));
        }
        table_dict.push(TableDictEntry { table_id: tid, table_name });
    }

    // Parse 64B ClientStatusSnapshot
    let (snapshot, snap_consumed) =
        ClientStatusSnapshot::decode(slice_at(tail_body, t_off, tail_body.len() - t_off)?)?;
    t_off += snap_consumed;

    let mut segments_raw = Vec::with_capacity(segment_count);
    let mut segments_parsed = Vec::with_capacity(segment_count);
    let sync_user_id: String;

    if is_status_sync {
        if !table_dict.is_empty() {
            return Err(ProtoError::DomainMismatch("status_sync must have empty table_dict"));
        }
        let uid_len = read_u8(tail_body, t_off)? as usize;
        t_off += 1;
        if uid_len > MAX_USER_ID_LEN {
            return Err(ProtoError::InvalidLength {
                field: "user_id",
                value: uid_len,
                limit: MAX_USER_ID_LEN,
            });
        }
        let uid_slice = slice_at(tail_body, t_off, uid_len)?;
        t_off += uid_len;
        sync_user_id = core::str::from_utf8(uid_slice)
            .map_err(|_| ProtoError::InvalidUtf8("user_id"))?
            .into();
    } else {
        sync_user_id = String::new();
        for _ in 0..segment_count {
            let seg_len = read_u32_le(tail_body, t_off)? as usize;
            t_off += 4;
            let seg_slice = slice_at(tail_body, t_off, seg_len)?;
            t_off += seg_len;
            let parsed = parse_segment(seg_slice)?;
            if parsed.header.boot_id != boot_id {
                return Err(ProtoError::DomainMismatch("segment boot_id mismatches envelope"));
            }
            if parsed.header.key_id != key_id {
                return Err(ProtoError::DomainMismatch("segment key_id mismatches envelope"));
            }
            segments_raw.push(seg_slice.to_vec());
            segments_parsed.push(parsed);
        }
    }

    if t_off != tail_body.len() {
        return Err(ProtoError::TrailingBytes(tail_body.len() - t_off));
    }

    let computed_digest = if is_status_sync {
        compute_status_sync_digest(&app_id, &install_id, &boot_id, &snapshot)
    } else {
        compute_batch_digest(&app_id, &install_id, &boot_id, &segments_parsed)
    };
    if computed_digest != batch_digest {
        return Err(ProtoError::BatchDigestMismatch);
    }

    Ok(DecodedEnvelope {
        app_id,
        install_id,
        boot_id,
        key_id,
        attempt_id,
        batch_digest,
        client_ts_ms,
        auth_token,
        table_dict,
        snapshot,
        segments_raw,
        segments_parsed,
        is_status_sync,
        sync_user_id,
    })
}
