use alloc::string::String;
use alloc::vec::Vec;
use crc32fast::Hasher;

use crate::crypto::{
    aead_decrypt, aead_encrypt, build_chunk_aad, make_nonce, AUTH_TAG_LEN, NONCE_LEN,
};
use crate::error::ProtoError;
use crate::types::{
    read_array, read_i64_le, read_u16_le, read_u32_le, read_u64_le, read_u8, slice_at, CipherSuite,
    Compression, EventRecord, NonceDomain, Priority,
};
use crate::{
    DEFAULT_TARGET_CHUNK_RAW_BYTES, MAGIC_SEGMENT, MAX_CHUNK_RAW_LEN, MAX_EVENT_PAYLOAD,
    MAX_SEGMENT_RAW_LEN, MAX_SPLIT_DEPTH, MAX_USER_ID_LEN, PROTOCOL_VERSION,
};

pub const SEGMENT_HEADER_SIZE: usize = 64;
pub const CHUNK_HEADER_SIZE: usize = 40;
/// 40B chunk header + 12B nonce + 16B AEAD tag = 68B fixed overhead per chunk.
pub const CHUNK_FIXED_OVERHEAD: usize = CHUNK_HEADER_SIZE + NONCE_LEN + AUTH_TAG_LEN;
const RECORD_FIXED_HEADER_LEN: usize = 27; // 8 + 4 + 1 + 8 + 2 + 4

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SegmentHeader {
    pub priority: Priority,
    pub compression: Compression,
    pub cipher: CipherSuite,
    pub key_id: u16,
    pub chunk_count: u16,
    pub split_depth: u8,
    pub boot_id: [u8; 16],
    pub segment_id: u64,
    pub min_seq: u64,
    pub max_seq: u64,
    pub event_count: u32,
}

impl SegmentHeader {
    pub fn encode(&self) -> [u8; SEGMENT_HEADER_SIZE] {
        let mut out = [0u8; SEGMENT_HEADER_SIZE];
        out[0x00..0x04].copy_from_slice(&MAGIC_SEGMENT);
        out[0x04] = PROTOCOL_VERSION;
        out[0x05] = self.priority.as_u8();
        out[0x06] = self.compression as u8;
        out[0x07] = self.cipher as u8;
        out[0x08..0x0A].copy_from_slice(&self.key_id.to_le_bytes());
        out[0x0A..0x0C].copy_from_slice(&self.chunk_count.to_le_bytes());
        out[0x0C] = self.split_depth;
        // 0x0D..0x10 reserved = 0
        out[0x10..0x20].copy_from_slice(&self.boot_id);
        out[0x20..0x28].copy_from_slice(&self.segment_id.to_le_bytes());
        out[0x28..0x30].copy_from_slice(&self.min_seq.to_le_bytes());
        out[0x30..0x38].copy_from_slice(&self.max_seq.to_le_bytes());
        out[0x38..0x3C].copy_from_slice(&self.event_count.to_le_bytes());
        let mut h = Hasher::new();
        h.update(&out[0x00..0x3C]);
        out[0x3C..0x40].copy_from_slice(&h.finalize().to_le_bytes());
        out
    }

    pub fn decode(input: &[u8]) -> Result<Self, ProtoError> {
        let raw: [u8; SEGMENT_HEADER_SIZE] = read_array(input, 0)?;
        let magic: [u8; 4] = read_array(&raw, 0)?;
        if magic != MAGIC_SEGMENT {
            return Err(ProtoError::InvalidMagic { expected: MAGIC_SEGMENT, actual: magic });
        }
        let version = read_u8(&raw, 0x04)?;
        if version != PROTOCOL_VERSION {
            return Err(ProtoError::UnsupportedVersion(u16::from(version)));
        }
        let stored_crc = read_u32_le(&raw, 0x3C)?;
        let mut h = Hasher::new();
        h.update(&raw[0x00..0x3C]);
        let computed_crc = h.finalize();
        if stored_crc != computed_crc {
            return Err(ProtoError::CrcMismatch { expected: stored_crc, actual: computed_crc });
        }
        if raw[0x0D] != 0 || raw[0x0E] != 0 || raw[0x0F] != 0 {
            return Err(ProtoError::NonZeroReservedFlags(u16::from(raw[0x0D])));
        }
        let chunk_count = read_u16_le(&raw, 0x0A)?;
        if chunk_count == 0 {
            return Err(ProtoError::InvalidLength {
                field: "chunk_count",
                value: 0,
                limit: u16::MAX as usize,
            });
        }
        let split_depth = read_u8(&raw, 0x0C)?;
        if split_depth > MAX_SPLIT_DEPTH {
            return Err(ProtoError::MaxSplitDepthExceeded(split_depth));
        }
        let min_seq = read_u64_le(&raw, 0x28)?;
        let max_seq = read_u64_le(&raw, 0x30)?;
        let event_count = read_u32_le(&raw, 0x38)?;
        if min_seq == 0 || max_seq < min_seq || event_count == 0 {
            return Err(ProtoError::SequenceInvariantViolation("invalid segment seq bounds"));
        }
        Ok(Self {
            priority: Priority::from_u8(read_u8(&raw, 0x05)?)?,
            compression: Compression::from_u8(read_u8(&raw, 0x06)?)?,
            cipher: CipherSuite::from_u8(read_u8(&raw, 0x07)?)?,
            key_id: read_u16_le(&raw, 0x08)?,
            chunk_count,
            split_depth,
            boot_id: read_array(&raw, 0x10)?,
            segment_id: read_u64_le(&raw, 0x20)?,
            min_seq,
            max_seq,
            event_count,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChunkHeader {
    pub origin_segment_id: u64,
    pub chunk_index: u32,
    pub event_count: u32,
    pub chunk_min_seq: u64,
    pub chunk_max_seq: u64,
    pub raw_len: u32,
    pub cipher_len: u32,
}

impl ChunkHeader {
    pub fn encode(&self) -> [u8; CHUNK_HEADER_SIZE] {
        let mut out = [0u8; CHUNK_HEADER_SIZE];
        out[0x00..0x08].copy_from_slice(&self.origin_segment_id.to_le_bytes());
        out[0x08..0x0C].copy_from_slice(&self.chunk_index.to_le_bytes());
        out[0x0C..0x10].copy_from_slice(&self.event_count.to_le_bytes());
        out[0x10..0x18].copy_from_slice(&self.chunk_min_seq.to_le_bytes());
        out[0x18..0x20].copy_from_slice(&self.chunk_max_seq.to_le_bytes());
        out[0x20..0x24].copy_from_slice(&self.raw_len.to_le_bytes());
        out[0x24..0x28].copy_from_slice(&self.cipher_len.to_le_bytes());
        out
    }

    pub fn decode(input: &[u8]) -> Result<Self, ProtoError> {
        let raw: [u8; CHUNK_HEADER_SIZE] = read_array(input, 0)?;
        let event_count = read_u32_le(&raw, 0x0C)?;
        let chunk_min_seq = read_u64_le(&raw, 0x10)?;
        let chunk_max_seq = read_u64_le(&raw, 0x18)?;
        let raw_len = read_u32_le(&raw, 0x20)?;
        let cipher_len = read_u32_le(&raw, 0x24)?;
        if event_count == 0 || chunk_min_seq == 0 || chunk_max_seq < chunk_min_seq {
            return Err(ProtoError::SequenceInvariantViolation("invalid chunk seq bounds"));
        }
        if (raw_len as usize) > MAX_CHUNK_RAW_LEN {
            return Err(ProtoError::DecompressionBomb {
                raw_len: raw_len as usize,
                limit: MAX_CHUNK_RAW_LEN,
            });
        }
        Ok(Self {
            origin_segment_id: read_u64_le(&raw, 0x00)?,
            chunk_index: read_u32_le(&raw, 0x08)?,
            event_count,
            chunk_min_seq,
            chunk_max_seq,
            raw_len,
            cipher_len,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MicroChunk {
    pub header: ChunkHeader,
    pub nonce: [u8; NONCE_LEN],
    pub ciphertext: Vec<u8>,
    pub auth_tag: [u8; AUTH_TAG_LEN],
}

impl MicroChunk {
    pub fn encoded_len(&self) -> usize {
        CHUNK_FIXED_OVERHEAD + self.ciphertext.len()
    }

    pub fn encode_into(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.header.encode());
        out.extend_from_slice(&self.nonce);
        out.extend_from_slice(&self.ciphertext);
        out.extend_from_slice(&self.auth_tag);
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedSegment {
    pub header: SegmentHeader,
    pub chunks: Vec<MicroChunk>,
}

pub fn encode_chunk_records(records: &[EventRecord]) -> Result<Vec<u8>, ProtoError> {
    let mut out = Vec::new();
    for rec in records {
        rec.validate()?;
        let u = rec.user_id.as_bytes();
        let p = rec.payload.as_slice();
        out.extend_from_slice(&rec.event_seq.to_le_bytes());
        out.extend_from_slice(&rec.table_id.to_le_bytes());
        out.push(rec.priority.as_u8());
        out.extend_from_slice(&rec.timestamp_ms.to_le_bytes());
        out.extend_from_slice(&(u.len() as u16).to_le_bytes());
        out.extend_from_slice(&(p.len() as u32).to_le_bytes());
        out.extend_from_slice(u);
        out.extend_from_slice(p);
    }
    Ok(out)
}

pub fn decode_chunk_records(raw: &[u8]) -> Result<Vec<EventRecord>, ProtoError> {
    let mut offset = 0usize;
    let mut out = Vec::new();
    while offset < raw.len() {
        if raw.len() - offset < RECORD_FIXED_HEADER_LEN {
            return Err(ProtoError::TrailingBytes(raw.len() - offset));
        }
        let event_seq = read_u64_le(raw, offset)?;
        let table_id = read_u32_le(raw, offset + 8)?;
        let priority = Priority::from_u8(read_u8(raw, offset + 12)?)?;
        let timestamp_ms = read_i64_le(raw, offset + 13)?;
        let user_id_len = read_u16_le(raw, offset + 21)? as usize;
        let payload_len = read_u32_le(raw, offset + 23)? as usize;

        if user_id_len > MAX_USER_ID_LEN {
            return Err(ProtoError::InvalidLength {
                field: "record_user_id_len",
                value: user_id_len,
                limit: MAX_USER_ID_LEN,
            });
        }
        if payload_len > MAX_EVENT_PAYLOAD {
            return Err(ProtoError::InvalidLength {
                field: "record_payload_len",
                value: payload_len,
                limit: MAX_EVENT_PAYLOAD,
            });
        }
        let u_start = offset + RECORD_FIXED_HEADER_LEN;
        let u_slice = slice_at(raw, u_start, user_id_len)?;
        let user_id: String = core::str::from_utf8(u_slice)
            .map_err(|_| ProtoError::InvalidUtf8("record_user_id"))?
            .into();
        let p_start = u_start + user_id_len;
        let p_slice = slice_at(raw, p_start, payload_len)?;
        offset = p_start + payload_len;

        let rec = EventRecord {
            event_seq,
            table_id,
            priority,
            timestamp_ms,
            user_id,
            payload: p_slice.to_vec(),
        };
        rec.validate()?;
        out.push(rec);
    }
    Ok(out)
}

/// Seal a homogeneous-priority list of events into a Chunked AEAD `.zts` segment.
/// Updates `chunk_counter` monotonically for every emitted chunk.
#[allow(clippy::too_many_arguments)]
pub fn seal_segment(
    app_id: &str,
    install_id: &[u8; 16],
    boot_id: &[u8; 16],
    segment_id: u64,
    priority: Priority,
    compression: Compression,
    cipher: CipherSuite,
    key_id: u16,
    enc_key: &[u8; 32],
    nonce_domain: NonceDomain,
    chunk_counter: &mut u64,
    target_chunk_raw_bytes: usize,
    events: &[EventRecord],
) -> Result<Vec<u8>, ProtoError> {
    if events.is_empty() {
        return Err(ProtoError::InvalidLength { field: "events", value: 0, limit: 1 });
    }
    let target = if target_chunk_raw_bytes == 0 {
        DEFAULT_TARGET_CHUNK_RAW_BYTES
    } else {
        target_chunk_raw_bytes.min(MAX_CHUNK_RAW_LEN)
    };

    // Partition events into Micro-Chunk groups without splitting any single event across chunks.
    let mut groups: Vec<&[EventRecord]> = Vec::new();
    let mut start = 0usize;
    let mut cur_bytes = 0usize;
    for (idx, ev) in events.iter().enumerate() {
        ev.validate()?;
        if ev.priority != priority {
            return Err(ProtoError::DomainMismatch("mixed priority inside single segment"));
        }
        let rec_len = RECORD_FIXED_HEADER_LEN + ev.user_id.len() + ev.payload.len();
        if idx > start && cur_bytes.saturating_add(rec_len) > target {
            if let Some(g) = events.get(start..idx) {
                groups.push(g);
            }
            start = idx;
            cur_bytes = 0;
        }
        cur_bytes = cur_bytes.saturating_add(rec_len);
    }
    if let Some(g) = events.get(start..events.len()) {
        if !g.is_empty() {
            groups.push(g);
        }
    }

    let mut chunks = Vec::with_capacity(groups.len());
    let mut seg_min_seq = u64::MAX;
    let mut seg_max_seq = 0u64;
    let mut total_raw = 0usize;

    for (chunk_idx, group) in groups.iter().enumerate() {
        let raw_plain = encode_chunk_records(group)?;
        if raw_plain.len() > MAX_CHUNK_RAW_LEN {
            return Err(ProtoError::DecompressionBomb {
                raw_len: raw_plain.len(),
                limit: MAX_CHUNK_RAW_LEN,
            });
        }
        total_raw = total_raw.checked_add(raw_plain.len()).ok_or(ProtoError::ArithmeticOverflow)?;
        if total_raw > MAX_SEGMENT_RAW_LEN {
            return Err(ProtoError::DecompressionBomb {
                raw_len: total_raw,
                limit: MAX_SEGMENT_RAW_LEN,
            });
        }

        let compressed = match compression {
            Compression::None => raw_plain.clone(),
            Compression::Lz4Block => lz4_flex::block::compress(&raw_plain),
        };

        let mut c_min = u64::MAX;
        let mut c_max = 0u64;
        for ev in *group {
            c_min = c_min.min(ev.event_seq);
            c_max = c_max.max(ev.event_seq);
        }
        seg_min_seq = seg_min_seq.min(c_min);
        seg_max_seq = seg_max_seq.max(c_max);

        let chunk_index = u32::try_from(chunk_idx).map_err(|_| ProtoError::ArithmeticOverflow)?;
        let event_count = u32::try_from(group.len()).map_err(|_| ProtoError::ArithmeticOverflow)?;
        let raw_len = u32::try_from(raw_plain.len()).map_err(|_| ProtoError::ArithmeticOverflow)?;
        let cipher_len =
            u32::try_from(compressed.len()).map_err(|_| ProtoError::ArithmeticOverflow)?;

        let aad = build_chunk_aad(
            cipher,
            compression,
            priority,
            key_id,
            app_id,
            install_id,
            boot_id,
            segment_id,
            chunk_index,
            event_count,
            raw_len,
            cipher_len,
            0,
        );

        let ctr = *chunk_counter;
        *chunk_counter = chunk_counter.checked_add(1).ok_or(ProtoError::ArithmeticOverflow)?;
        let nonce = make_nonce(nonce_domain, ctr);

        let (ciphertext, auth_tag) = aead_encrypt(cipher, enc_key, &nonce, &aad, &compressed)?;
        chunks.push(MicroChunk {
            header: ChunkHeader {
                origin_segment_id: segment_id,
                chunk_index,
                event_count,
                chunk_min_seq: c_min,
                chunk_max_seq: c_max,
                raw_len,
                cipher_len,
            },
            nonce,
            ciphertext,
            auth_tag,
        });
    }

    let header = SegmentHeader {
        priority,
        compression,
        cipher,
        key_id,
        chunk_count: u16::try_from(chunks.len()).map_err(|_| ProtoError::ArithmeticOverflow)?,
        split_depth: 0,
        boot_id: *boot_id,
        segment_id,
        min_seq: seg_min_seq,
        max_seq: seg_max_seq,
        event_count: u32::try_from(events.len()).map_err(|_| ProtoError::ArithmeticOverflow)?,
    };

    let mut out = Vec::with_capacity(
        SEGMENT_HEADER_SIZE + chunks.iter().map(MicroChunk::encoded_len).sum::<usize>(),
    );
    out.extend_from_slice(&header.encode());
    for c in &chunks {
        c.encode_into(&mut out);
    }
    Ok(out)
}

/// Structural parse of `.zts` without requiring decryption keys.
/// Verifies header CRC, exact length, chunk counts, seq bounds, and rejects trailing bytes.
pub fn parse_segment(bytes: &[u8]) -> Result<ParsedSegment, ProtoError> {
    let header = SegmentHeader::decode(bytes)?;
    let mut offset = SEGMENT_HEADER_SIZE;
    let mut chunks = Vec::with_capacity(usize::from(header.chunk_count));
    let mut total_events = 0u64;
    let mut min_seq = u64::MAX;
    let mut max_seq = 0u64;

    for _ in 0..header.chunk_count {
        let ch = ChunkHeader::decode(slice_at(bytes, offset, CHUNK_HEADER_SIZE)?)?;
        offset += CHUNK_HEADER_SIZE;
        let nonce: [u8; NONCE_LEN] = read_array(bytes, offset)?;
        offset += NONCE_LEN;
        let ct = slice_at(bytes, offset, ch.cipher_len as usize)?;
        offset += ch.cipher_len as usize;
        let tag: [u8; AUTH_TAG_LEN] = read_array(bytes, offset)?;
        offset += AUTH_TAG_LEN;

        total_events =
            total_events.checked_add(u64::from(ch.event_count)).ok_or(ProtoError::ArithmeticOverflow)?;
        min_seq = min_seq.min(ch.chunk_min_seq);
        max_seq = max_seq.max(ch.chunk_max_seq);

        chunks.push(MicroChunk {
            header: ch,
            nonce,
            ciphertext: ct.to_vec(),
            auth_tag: tag,
        });
    }

    if offset != bytes.len() {
        return Err(ProtoError::TrailingBytes(bytes.len() - offset));
    }
    if total_events != u64::from(header.event_count)
        || min_seq != header.min_seq
        || max_seq != header.max_seq
    {
        return Err(ProtoError::SequenceInvariantViolation(
            "segment header summary does not match chunk headers",
        ));
    }

    Ok(ParsedSegment { header, chunks })
}

pub type SplitSegments = (Vec<u8>, Vec<u8>);

/// Zero-decrypt, zero-re-encrypt 413 split at Micro-Chunk boundaries.
/// Rebuilds valid left/right SegmentHeaders from ChunkHeader seq bounds & counts while
/// preserving every Micro-Chunk byte and Poly1305/GCM tag untouched!
pub fn split_segment_zero_decrypt(
    segment_bytes: &[u8],
    left_segment_id: u64,
    right_segment_id: u64,
) -> Result<Option<SplitSegments>, ProtoError> {
    let parsed = parse_segment(segment_bytes)?;
    if parsed.chunks.len() <= 1 {
        return Ok(None);
    }
    let next_depth = parsed
        .header
        .split_depth
        .checked_add(1)
        .ok_or(ProtoError::MaxSplitDepthExceeded(u8::MAX))?;
    if next_depth > MAX_SPLIT_DEPTH {
        return Err(ProtoError::MaxSplitDepthExceeded(next_depth));
    }

    let mid = parsed.chunks.len() / 2;
    let left_chunks = parsed.chunks.get(..mid).ok_or(ProtoError::ArithmeticOverflow)?;
    let right_chunks = parsed.chunks.get(mid..).ok_or(ProtoError::ArithmeticOverflow)?;

    let build_child = |seg_id: u64, sub: &[MicroChunk]| -> Result<Vec<u8>, ProtoError> {
        let mut min_seq = u64::MAX;
        let mut max_seq = 0u64;
        let mut ev_count = 0u32;
        for c in sub {
            min_seq = min_seq.min(c.header.chunk_min_seq);
            max_seq = max_seq.max(c.header.chunk_max_seq);
            ev_count = ev_count
                .checked_add(c.header.event_count)
                .ok_or(ProtoError::ArithmeticOverflow)?;
        }
        let hdr = SegmentHeader {
            priority: parsed.header.priority,
            compression: parsed.header.compression,
            cipher: parsed.header.cipher,
            key_id: parsed.header.key_id,
            chunk_count: u16::try_from(sub.len()).map_err(|_| ProtoError::ArithmeticOverflow)?,
            split_depth: next_depth,
            boot_id: parsed.header.boot_id,
            segment_id: seg_id,
            min_seq,
            max_seq,
            event_count: ev_count,
        };
        let mut out = Vec::with_capacity(
            SEGMENT_HEADER_SIZE + sub.iter().map(MicroChunk::encoded_len).sum::<usize>(),
        );
        out.extend_from_slice(&hdr.encode());
        for c in sub {
            c.encode_into(&mut out);
        }
        Ok(out)
    };

    Ok(Some((
        build_child(left_segment_id, left_chunks)?,
        build_child(right_segment_id, right_chunks)?,
    )))
}

/// Full decrypt + decompress + verify of a `.zts` segment.
pub fn decode_and_decrypt_segment(
    app_id: &str,
    install_id: &[u8; 16],
    enc_key: &[u8; 32],
    bytes: &[u8],
) -> Result<(SegmentHeader, Vec<EventRecord>), ProtoError> {
    let parsed = parse_segment(bytes)?;
    let h = parsed.header;
    let mut all_events = Vec::with_capacity(h.event_count as usize);
    let mut total_raw = 0usize;

    for chunk in &parsed.chunks {
        let ch = chunk.header;
        total_raw = total_raw
            .checked_add(ch.raw_len as usize)
            .ok_or(ProtoError::ArithmeticOverflow)?;
        if total_raw > MAX_SEGMENT_RAW_LEN {
            return Err(ProtoError::DecompressionBomb {
                raw_len: total_raw,
                limit: MAX_SEGMENT_RAW_LEN,
            });
        }

        let aad = build_chunk_aad(
            h.cipher,
            h.compression,
            h.priority,
            h.key_id,
            app_id,
            install_id,
            &h.boot_id,
            ch.origin_segment_id,
            ch.chunk_index,
            ch.event_count,
            ch.raw_len,
            ch.cipher_len,
            0,
        );

        let compressed = aead_decrypt(
            h.cipher,
            enc_key,
            &chunk.nonce,
            &aad,
            &chunk.ciphertext,
            &chunk.auth_tag,
        )?;

        let raw_plain = match h.compression {
            Compression::None => {
                if compressed.len() != ch.raw_len as usize {
                    return Err(ProtoError::InvalidLength {
                        field: "chunk_raw_len",
                        value: compressed.len(),
                        limit: ch.raw_len as usize,
                    });
                }
                compressed
            }
            Compression::Lz4Block => {
                let dec = lz4_flex::block::decompress(&compressed, ch.raw_len as usize)
                    .map_err(|e| ProtoError::DecompressionFailed(alloc::format!("{e}")))?;
                if dec.len() != ch.raw_len as usize {
                    return Err(ProtoError::InvalidLength {
                        field: "lz4_decompressed_len",
                        value: dec.len(),
                        limit: ch.raw_len as usize,
                    });
                }
                dec
            }
        };

        let events = decode_chunk_records(&raw_plain)?;
        if events.len() != ch.event_count as usize {
            return Err(ProtoError::SequenceInvariantViolation(
                "decoded event count mismatches chunk header",
            ));
        }
        let mut c_min = u64::MAX;
        let mut c_max = 0u64;
        for ev in &events {
            if ev.priority != h.priority {
                return Err(ProtoError::DomainMismatch("event priority mismatches segment header"));
            }
            c_min = c_min.min(ev.event_seq);
            c_max = c_max.max(ev.event_seq);
        }
        if c_min != ch.chunk_min_seq || c_max != ch.chunk_max_seq {
            return Err(ProtoError::SequenceInvariantViolation(
                "decoded seq bounds mismatch chunk header",
            ));
        }
        all_events.extend(events);
    }

    Ok((h, all_events))
}
