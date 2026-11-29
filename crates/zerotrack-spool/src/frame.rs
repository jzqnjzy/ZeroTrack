use crc32fast::Hasher as Crc32;
use thiserror::Error;

/// 4-byte ASCII Magic for ZeroTrack Spool v1 frames (distinct from ZTMB/ZTSG/ZTBE).
pub const ZSP1_MAGIC: [u8; 4] = *b"ZSP1";
pub const ZSP1_HEADER_LEN: usize = 36;
pub const ZSP1_TRAILER_LEN: usize = 4;
pub const MAX_TABLE_NAME_LEN: usize = 128;
pub const MAX_USER_ID_LEN: usize = 128;
pub const MAX_PAYLOAD_LEN: usize = 65_536;

/// Exact canonical minimum frame size: align4(36 + 1 + 0 + 0) + 4 = 44 bytes.
pub const ZSP1_MIN_FRAME_LEN: usize = 44;
/// Exact canonical maximum frame size: align4(36 + 128 + 128 + 65536) + 4 = 65,832 bytes.
pub const ZSP1_MAX_FRAME_LEN: usize = 65_832;

pub const FLAG_PANIC_FRAME: u8 = 1 << 0;
pub const FLAG_PAYLOAD_TRUNCATED: u8 = 1 << 1;
pub const FLAG_REALTIME_ORIGIN: u8 = 1 << 2;
pub const VALID_FLAGS_MASK: u8 = FLAG_PANIC_FRAME | FLAG_PAYLOAD_TRUNCATED | FLAG_REALTIME_ORIGIN;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(u8)]
pub enum Priority {
    Critical = 0,
    Urgent = 1,
    Normal = 2,
    BestEffort = 3,
}

impl Priority {
    pub const COUNT: usize = 4;

    pub const fn as_u8(self) -> u8 {
        self as u8
    }

    pub const fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::Critical),
            1 => Some(Self::Urgent),
            2 => Some(Self::Normal),
            3 => Some(Self::BestEffort),
            _ => None,
        }
    }
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum FrameError {
    #[error("invalid table name length {0} (must be 1..=128)")]
    InvalidTableLen(usize),
    #[error("invalid user_id length {0} (must be 0..=128)")]
    InvalidUserIdLen(usize),
    #[error("payload length {0} exceeds 65536 bytes")]
    PayloadTooLarge(usize),
    #[error("payload is not valid UTF-8")]
    InvalidUtf8,
    #[error("invalid event_seq 0 (must be >= 1)")]
    InvalidEventSeq,
    #[error("invalid flags 0x{0:02x}")]
    InvalidFlags(u8),
    #[error("need more bytes")]
    NeedMoreBytes,
    #[error("corrupted ZSP1 frame: {0}")]
    Corrupted(String),
}

#[derive(Debug, Clone, Copy)]
pub struct FrameInput<'a> {
    pub priority: Priority,
    pub flags: u8,
    pub event_seq: u64,
    pub event_time_ms: i64,
    pub table: &'a str,
    pub user_id: &'a str,
    pub payload: &'a [u8],
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodedFrame {
    pub priority: Priority,
    pub flags: u8,
    pub event_seq: u64,
    pub event_time_ms: i64,
    pub table: String,
    pub user_id: String,
    pub payload: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SegmentParseResult {
    pub frames: Vec<DecodedFrame>,
    pub valid_bytes: usize,
    pub truncated_tail_bytes: usize,
}

#[inline]
pub const fn align4(n: usize) -> usize {
    (n + 3) & !3
}

/// Compute exact canonical encoded length for a validated ZSP1 frame.
pub fn canonical_frame_len(
    table_len: usize,
    user_id_len: usize,
    payload_len: usize,
) -> Result<usize, FrameError> {
    if table_len == 0 || table_len > MAX_TABLE_NAME_LEN {
        return Err(FrameError::InvalidTableLen(table_len));
    }
    if user_id_len > MAX_USER_ID_LEN {
        return Err(FrameError::InvalidUserIdLen(user_id_len));
    }
    if payload_len > MAX_PAYLOAD_LEN {
        return Err(FrameError::PayloadTooLarge(payload_len));
    }
    let body = ZSP1_HEADER_LEN
        .checked_add(table_len)
        .and_then(|v| v.checked_add(user_id_len))
        .and_then(|v| v.checked_add(payload_len))
        .ok_or_else(|| FrameError::Corrupted("length overflow".into()))?;
    let total = align4(body)
        .checked_add(ZSP1_TRAILER_LEN)
        .ok_or_else(|| FrameError::Corrupted("aligned length overflow".into()))?;
    if !(ZSP1_MIN_FRAME_LEN..=ZSP1_MAX_FRAME_LEN).contains(&total) {
        return Err(FrameError::Corrupted(format!(
            "frame len {total} outside [{ZSP1_MIN_FRAME_LEN}, {ZSP1_MAX_FRAME_LEN}]"
        )));
    }
    Ok(total)
}

/// Encode a canonical ZSP1 frame directly into a pre-sized destination slice (zero heap allocation,
/// zero extra copy — ideal for writing straight into an active `mmap` region!).
///
/// Writes bytes `[4..total_len]` (magic, header, body, zero padding, CRC32) FIRST, emits a
/// `Release` memory fence, and commits `total_len` at `[0..4]` LAST so an abrupt `SIGKILL`
/// mid-write leaves `total_len == 0` (clean sentinel EOF) rather than a torn partial frame.
pub fn encode_frame_into_slice(dst: &mut [u8], input: &FrameInput<'_>) -> Result<usize, FrameError> {
    if input.event_seq == 0 {
        return Err(FrameError::InvalidEventSeq);
    }
    if (input.flags & !VALID_FLAGS_MASK) != 0 {
        return Err(FrameError::InvalidFlags(input.flags));
    }
    if std::str::from_utf8(input.payload).is_err() {
        return Err(FrameError::InvalidUtf8);
    }
    let t_bytes = input.table.as_bytes();
    let u_bytes = input.user_id.as_bytes();
    let p_bytes = input.payload;
    let total_len = canonical_frame_len(t_bytes.len(), u_bytes.len(), p_bytes.len())?;
    if dst.len() < total_len {
        return Err(FrameError::Corrupted(format!(
            "destination slice {} < frame len {total_len}",
            dst.len()
        )));
    }
    let frame = dst
        .get_mut(0..total_len)
        .ok_or_else(|| FrameError::Corrupted("dst slice bounds".into()))?;

    let target_before_crc = total_len - ZSP1_TRAILER_LEN;
    if let Some(s) = frame.get_mut(4..8) {
        s.copy_from_slice(&ZSP1_MAGIC);
    }
    if let Some(slot) = frame.get_mut(8) {
        *slot = input.priority.as_u8();
    }
    if let Some(slot) = frame.get_mut(9) {
        *slot = input.flags;
    }
    if let Some(s) = frame.get_mut(10..12) {
        s.copy_from_slice(&(t_bytes.len() as u16).to_le_bytes());
    }
    if let Some(s) = frame.get_mut(12..14) {
        s.copy_from_slice(&(u_bytes.len() as u16).to_le_bytes());
    }
    if let Some(s) = frame.get_mut(14..16) {
        s.copy_from_slice(&0u16.to_le_bytes());
    }
    if let Some(s) = frame.get_mut(16..20) {
        s.copy_from_slice(&(p_bytes.len() as u32).to_le_bytes());
    }
    if let Some(s) = frame.get_mut(20..28) {
        s.copy_from_slice(&input.event_seq.to_le_bytes());
    }
    if let Some(s) = frame.get_mut(28..36) {
        s.copy_from_slice(&input.event_time_ms.to_le_bytes());
    }

    let t_end = ZSP1_HEADER_LEN + t_bytes.len();
    let u_end = t_end + u_bytes.len();
    let p_end = u_end + p_bytes.len();
    if let Some(s) = frame.get_mut(ZSP1_HEADER_LEN..t_end) {
        s.copy_from_slice(t_bytes);
    }
    if let Some(s) = frame.get_mut(t_end..u_end) {
        s.copy_from_slice(u_bytes);
    }
    if let Some(s) = frame.get_mut(u_end..p_end) {
        s.copy_from_slice(p_bytes);
    }
    if let Some(pad) = frame.get_mut(p_end..target_before_crc) {
        pad.fill(0);
    }

    let crc = {
        let crc_slice = frame
            .get(4..target_before_crc)
            .ok_or_else(|| FrameError::Corrupted("crc slice bounds".into()))?;
        let mut hasher = Crc32::new();
        hasher.update(crc_slice);
        hasher.finalize()
    };
    if let Some(s) = frame.get_mut(target_before_crc..total_len) {
        s.copy_from_slice(&crc.to_le_bytes());
    }

    // Publish `total_len` LAST with Release barrier so SIGKILL before this point leaves sentinel 0.
    std::sync::atomic::fence(std::sync::atomic::Ordering::Release);
    if let Some(s) = frame.get_mut(0..4) {
        s.copy_from_slice(&(total_len as u32).to_le_bytes());
    }
    Ok(total_len)
}

/// Encode a canonical ZSP1 frame into `out`, returning exact byte length written.
/// Enforces the UTF-8 payload contract (P2-2): non-UTF-8 bytes are explicitly rejected.
pub fn encode_frame_into(out: &mut Vec<u8>, input: &FrameInput<'_>) -> Result<usize, FrameError> {
    let total_len = canonical_frame_len(
        input.table.len(),
        input.user_id.len(),
        input.payload.len(),
    )?;
    let start = out.len();
    out.resize(start + total_len, 0);
    let dst = out
        .get_mut(start..start + total_len)
        .ok_or_else(|| FrameError::Corrupted("vec resize bounds".into()))?;
    match encode_frame_into_slice(dst, input) {
        Ok(n) => Ok(n),
        Err(e) => {
            out.truncate(start);
            Err(e)
        }
    }
}

/// Strictly decode one canonical ZSP1 frame from the start of `buf`.
pub fn decode_frame(buf: &[u8]) -> Result<(DecodedFrame, usize), FrameError> {
    if buf.len() < 4 {
        return Err(FrameError::NeedMoreBytes);
    }
    let total_len_arr: [u8; 4] = buf
        .get(0..4)
        .and_then(|s| s.try_into().ok())
        .ok_or(FrameError::NeedMoreBytes)?;
    let total_len = u32::from_le_bytes(total_len_arr) as usize;
    if total_len == 0 {
        return Err(FrameError::Corrupted("unexpected zero total_len sentinel".into()));
    }
    if !(ZSP1_MIN_FRAME_LEN..=ZSP1_MAX_FRAME_LEN).contains(&total_len) || (total_len % 4) != 0 {
        return Err(FrameError::Corrupted(format!(
            "invalid total_len {total_len}"
        )));
    }
    if buf.len() < total_len {
        return Err(FrameError::NeedMoreBytes);
    }
    let frame = buf
        .get(0..total_len)
        .ok_or(FrameError::NeedMoreBytes)?;

    let magic = frame
        .get(4..8)
        .ok_or_else(|| FrameError::Corrupted("missing magic".into()))?;
    if magic != ZSP1_MAGIC {
        return Err(FrameError::Corrupted(format!("bad magic {magic:?}")));
    }

    let prio_byte = *frame
        .get(8)
        .ok_or_else(|| FrameError::Corrupted("missing priority".into()))?;
    let priority = Priority::from_u8(prio_byte)
        .ok_or_else(|| FrameError::Corrupted(format!("invalid priority {prio_byte}")))?;

    let flags = *frame
        .get(9)
        .ok_or_else(|| FrameError::Corrupted("missing flags".into()))?;
    if (flags & !VALID_FLAGS_MASK) != 0 {
        return Err(FrameError::Corrupted(format!(
            "unknown flags 0x{flags:02x}"
        )));
    }

    let table_len = u16::from_le_bytes(
        frame
            .get(10..12)
            .and_then(|s| s.try_into().ok())
            .ok_or_else(|| FrameError::Corrupted("missing table_len".into()))?,
    ) as usize;
    let user_id_len = u16::from_le_bytes(
        frame
            .get(12..14)
            .and_then(|s| s.try_into().ok())
            .ok_or_else(|| FrameError::Corrupted("missing user_id_len".into()))?,
    ) as usize;
    let reserved = u16::from_le_bytes(
        frame
            .get(14..16)
            .and_then(|s| s.try_into().ok())
            .ok_or_else(|| FrameError::Corrupted("missing reserved".into()))?,
    );
    if reserved != 0 {
        return Err(FrameError::Corrupted(format!(
            "non-zero reserved field 0x{reserved:04x}"
        )));
    }

    let payload_len = u32::from_le_bytes(
        frame
            .get(16..20)
            .and_then(|s| s.try_into().ok())
            .ok_or_else(|| FrameError::Corrupted("missing payload_len".into()))?,
    ) as usize;

    let expected_total = canonical_frame_len(table_len, user_id_len, payload_len)?;
    if expected_total != total_len {
        return Err(FrameError::Corrupted(format!(
            "total_len {total_len} != canonical {expected_total}"
        )));
    }

    let event_seq = u64::from_le_bytes(
        frame
            .get(20..28)
            .and_then(|s| s.try_into().ok())
            .ok_or_else(|| FrameError::Corrupted("missing event_seq".into()))?,
    );
    if event_seq == 0 {
        return Err(FrameError::Corrupted("event_seq must be >= 1".into()));
    }

    let event_time_ms = i64::from_le_bytes(
        frame
            .get(28..36)
            .and_then(|s| s.try_into().ok())
            .ok_or_else(|| FrameError::Corrupted("missing event_time_ms".into()))?,
    );

    // Verify CRC32 BEFORE parsing strings
    let crc_offset = total_len - ZSP1_TRAILER_LEN;
    let stored_crc = u32::from_le_bytes(
        frame
            .get(crc_offset..total_len)
            .and_then(|s| s.try_into().ok())
            .ok_or_else(|| FrameError::Corrupted("missing crc".into()))?,
    );
    let crc_region = frame
        .get(4..crc_offset)
        .ok_or_else(|| FrameError::Corrupted("crc slice".into()))?;
    let mut hasher = Crc32::new();
    hasher.update(crc_region);
    let computed_crc = hasher.finalize();
    if computed_crc != stored_crc {
        return Err(FrameError::Corrupted(format!(
            "crc mismatch: stored=0x{stored_crc:08x}, computed=0x{computed_crc:08x}"
        )));
    }

    let t_start = ZSP1_HEADER_LEN;
    let t_end = t_start + table_len;
    let u_end = t_end + user_id_len;
    let p_end = u_end + payload_len;

    // Padding bytes must be strictly 0x00
    let pad_slice = frame
        .get(p_end..crc_offset)
        .ok_or_else(|| FrameError::Corrupted("pad slice".into()))?;
    if pad_slice.iter().any(|&b| b != 0) {
        return Err(FrameError::Corrupted("non-zero padding bytes".into()));
    }

    let table = std::str::from_utf8(
        frame
            .get(t_start..t_end)
            .ok_or_else(|| FrameError::Corrupted("table slice".into()))?,
    )
    .map_err(|_| FrameError::Corrupted("table is not valid UTF-8".into()))?
    .to_string();

    let user_id = std::str::from_utf8(
        frame
            .get(t_end..u_end)
            .ok_or_else(|| FrameError::Corrupted("user_id slice".into()))?,
    )
    .map_err(|_| FrameError::Corrupted("user_id is not valid UTF-8".into()))?
    .to_string();

    let payload_slice = frame
        .get(u_end..p_end)
        .ok_or_else(|| FrameError::Corrupted("payload slice".into()))?;
    if std::str::from_utf8(payload_slice).is_err() {
        return Err(FrameError::Corrupted("payload is not valid UTF-8".into()));
    }

    Ok((
        DecodedFrame {
            priority,
            flags,
            event_seq,
            event_time_ms,
            table,
            user_id,
            payload: payload_slice.to_vec(),
        },
        total_len,
    ))
}

/// Parse all frames in a `.zsp` segment buffer according to explicit sealed vs orphan rules (P1-1):
/// - `allow_truncated_tail = false` (sealed immutable segment): ANY zero sentinel, short tail, or
///   corruption is an Err so the caller quarantines the segment rather than silently skipping events.
/// - `allow_truncated_tail = true` (orphan crashed active mmap segment):
///   - A `total_len == 0` sentinel followed by all-zero pre-allocated mmap tail is a CLEAN EOF
///     (`truncated_tail_bytes = 0`).
///   - Any non-zero partial or corrupt trailing bytes stop parsing and report `truncated_tail_bytes > 0`.
pub fn parse_segment_frames(
    bytes: &[u8],
    allow_truncated_tail: bool,
) -> Result<SegmentParseResult, FrameError> {
    let mut frames = Vec::new();
    let mut offset = 0usize;
    while offset < bytes.len() {
        let rem = bytes
            .get(offset..)
            .ok_or_else(|| FrameError::Corrupted("offset out of range".into()))?;

        // Clean zero-sentinel EOF detection for pre-allocated active mmap `.zsp` segments.
        if allow_truncated_tail && rem.len() >= 4 && rem.get(0..4) == Some(&[0, 0, 0, 0]) {
            let all_zero = rem.iter().all(|&b| b == 0);
            return Ok(SegmentParseResult {
                frames,
                valid_bytes: offset,
                truncated_tail_bytes: if all_zero {
                    0
                } else {
                    bytes.len().saturating_sub(offset)
                },
            });
        }

        match decode_frame(rem) {
            Ok((frame, consumed)) => {
                frames.push(frame);
                offset = offset
                    .checked_add(consumed)
                    .ok_or_else(|| FrameError::Corrupted("offset overflow".into()))?;
            }
            Err(FrameError::NeedMoreBytes) | Err(FrameError::Corrupted(_))
                if allow_truncated_tail =>
            {
                return Ok(SegmentParseResult {
                    frames,
                    valid_bytes: offset,
                    truncated_tail_bytes: bytes.len().saturating_sub(offset),
                });
            }
            Err(e) => return Err(e),
        }
    }
    Ok(SegmentParseResult {
        frames,
        valid_bytes: offset,
        truncated_tail_bytes: 0,
    })
}
