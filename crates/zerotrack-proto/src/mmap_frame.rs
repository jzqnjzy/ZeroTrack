use alloc::string::String;
use alloc::vec::Vec;
use crc32fast::Hasher;

use crate::error::ProtoError;
use crate::types::{
    read_array, read_i64_le, read_u16_le, read_u32_le, read_u64_le, read_u8, slice_at, Priority,
    TableId,
};
use crate::{MAGIC_MMAP, MAX_ACTIVE_PAYLOAD, MAX_USER_ID_LEN, MMAP_VERSION};

pub const MMAP_HEADER_SIZE: usize = 64;
/// 44-byte fixed frame header + 4-byte trailing CRC32-IEEE = 48 bytes.
pub const ACTIVE_FRAME_FIXED_OVERHEAD: usize = 48;
pub const SENTINEL_SIZE: usize = 4;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u32)]
pub enum MmapState {
    Invalid = 0,
    Active = 1,
    Sealing = 2,
}

impl MmapState {
    pub fn from_u32(v: u32) -> Result<Self, ProtoError> {
        match v {
            0 => Ok(Self::Invalid),
            1 => Ok(Self::Active),
            2 => Ok(Self::Sealing),
            _ => Err(ProtoError::InvalidEnumValue { field: "mmap_state", value: (v & 0xFF) as u8 }),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MmapHeader {
    pub flags: u16,
    pub state: MmapState,
    pub data_offset: u32,
    pub data_capacity: u32,
    pub boot_id: [u8; 16],
    pub buffer_generation: u64,
}

fn compute_mmap_header_crc(raw: &[u8; MMAP_HEADER_SIZE]) -> u32 {
    let mut h = Hasher::new();
    // Skip state field (0x08..0x0C) so atomic state transitions keep header_crc32 valid.
    h.update(&raw[0x00..0x08]);
    h.update(&raw[0x0C..0x3C]);
    h.finalize()
}

pub fn encode_mmap_header(hdr: &MmapHeader) -> [u8; MMAP_HEADER_SIZE] {
    let mut out = [0u8; MMAP_HEADER_SIZE];
    out[0x00..0x04].copy_from_slice(&MAGIC_MMAP);
    out[0x04..0x06].copy_from_slice(&MMAP_VERSION.to_le_bytes());
    out[0x06..0x08].copy_from_slice(&hdr.flags.to_le_bytes());
    out[0x08..0x0C].copy_from_slice(&(hdr.state as u32).to_le_bytes());
    out[0x0C..0x10].copy_from_slice(&hdr.data_offset.to_le_bytes());
    out[0x10..0x14].copy_from_slice(&hdr.data_capacity.to_le_bytes());
    // 0x14..0x18 reserved1 = 0
    out[0x18..0x28].copy_from_slice(&hdr.boot_id);
    out[0x28..0x30].copy_from_slice(&hdr.buffer_generation.to_le_bytes());
    // 0x30..0x3C reserved2 = 0
    let crc = compute_mmap_header_crc(&out);
    out[0x3C..0x40].copy_from_slice(&crc.to_le_bytes());
    out
}

pub fn decode_mmap_header(input: &[u8]) -> Result<MmapHeader, ProtoError> {
    let raw: [u8; MMAP_HEADER_SIZE] = read_array(input, 0)?;
    let magic: [u8; 4] = read_array(&raw, 0)?;
    if magic != MAGIC_MMAP {
        return Err(ProtoError::InvalidMagic { expected: MAGIC_MMAP, actual: magic });
    }
    let version = read_u16_le(&raw, 0x04)?;
    if version != MMAP_VERSION {
        return Err(ProtoError::UnsupportedVersion(version));
    }
    let flags = read_u16_le(&raw, 0x06)?;
    if flags != 0 {
        return Err(ProtoError::NonZeroReservedFlags(flags));
    }
    let stored_crc = read_u32_le(&raw, 0x3C)?;
    let computed_crc = compute_mmap_header_crc(&raw);
    if stored_crc != computed_crc {
        return Err(ProtoError::CrcMismatch { expected: stored_crc, actual: computed_crc });
    }
    let state = MmapState::from_u32(read_u32_le(&raw, 0x08)?)?;
    let data_offset = read_u32_le(&raw, 0x0C)?;
    let data_capacity = read_u32_le(&raw, 0x10)?;
    if data_offset < MMAP_HEADER_SIZE as u32 || (data_offset % 4 != 0) || data_capacity < 64 {
        return Err(ProtoError::InvalidLength {
            field: "data_offset/data_capacity",
            value: data_offset as usize,
            limit: data_capacity as usize,
        });
    }
    Ok(MmapHeader {
        flags,
        state,
        data_offset,
        data_capacity,
        boot_id: read_array(&raw, 0x18)?,
        buffer_generation: read_u64_le(&raw, 0x28)?,
    })
}

pub const fn align_up_4(n: usize) -> Result<usize, ProtoError> {
    match n.checked_add(3) {
        Some(v) => Ok(v & !3usize),
        None => Err(ProtoError::ArithmeticOverflow),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ActiveFrameLayout {
    pub logical_len: usize,
    pub stride: usize,
    pub pad_len: usize,
}

pub fn encoded_active_frame_layout(
    user_id_len: usize,
    payload_len: usize,
) -> Result<ActiveFrameLayout, ProtoError> {
    if user_id_len > MAX_USER_ID_LEN {
        return Err(ProtoError::InvalidLength {
            field: "user_id_len",
            value: user_id_len,
            limit: MAX_USER_ID_LEN,
        });
    }
    if payload_len > MAX_ACTIVE_PAYLOAD {
        return Err(ProtoError::InvalidLength {
            field: "active_payload_len",
            value: payload_len,
            limit: MAX_ACTIVE_PAYLOAD,
        });
    }
    let logical_len = ACTIVE_FRAME_FIXED_OVERHEAD
        .checked_add(user_id_len)
        .and_then(|v| v.checked_add(payload_len))
        .ok_or(ProtoError::ArithmeticOverflow)?;
    let stride = align_up_4(logical_len)?;
    let pad_len = stride - logical_len;
    Ok(ActiveFrameLayout { logical_len, stride, pad_len })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActiveFrame {
    pub buffer_generation: u64,
    pub frame_no: u32,
    pub event_seq: u64,
    pub table_id: TableId,
    pub priority: Priority,
    pub timestamp_ms: i64,
    pub user_id: String,
    pub payload: Vec<u8>,
}

/// Zero-copy borrowed view of an `ActiveFrame` for hot-path encoding into mmap without heap clones.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ActiveFrameRef<'a> {
    pub buffer_generation: u64,
    pub frame_no: u32,
    pub event_seq: u64,
    pub table_id: TableId,
    pub priority: Priority,
    pub timestamp_ms: i64,
    pub user_id: &'a str,
    pub payload: &'a [u8],
}

fn write_slice_at(dst: &mut [u8], offset: usize, src: &[u8]) -> Result<(), ProtoError> {
    let available = dst.len();
    let end = offset.checked_add(src.len()).ok_or(ProtoError::ArithmeticOverflow)?;
    let target = dst
        .get_mut(offset..end)
        .ok_or(ProtoError::TruncatedBuffer { needed: end, available })?;
    target.copy_from_slice(src);
    Ok(())
}

/// Zero-copy encoder for `ActiveFrameRef` directly into `dst` (length >= `stride`),
/// leaving `dst[0..4]` zeroed until caller publishes `logical_len` via Release store
/// (or sets it directly when `publish_len == true`).
/// Returns `(logical_len_u32, stride)`.
pub fn encode_active_frame_ref_into(
    frame: &ActiveFrameRef<'_>,
    dst: &mut [u8],
    publish_len: bool,
) -> Result<(u32, usize), ProtoError> {
    if frame.event_seq == 0 {
        return Err(ProtoError::SequenceInvariantViolation("event_seq must be >= 1"));
    }
    let u_bytes = frame.user_id.as_bytes();
    let p_bytes = frame.payload;
    let layout = encoded_active_frame_layout(u_bytes.len(), p_bytes.len())?;
    if dst.len() < layout.stride {
        return Err(ProtoError::TruncatedBuffer {
            needed: layout.stride,
            available: dst.len(),
        });
    }
    let logical_len_u32 = u32::try_from(layout.logical_len).map_err(|_| ProtoError::ArithmeticOverflow)?;

    let body = dst
        .get_mut(0..layout.stride)
        .ok_or(ProtoError::ArithmeticOverflow)?;

    // Write logical_len temporarily into CRC calculation (not yet published if publish_len == false).
    let len_bytes = logical_len_u32.to_le_bytes();
    write_slice_at(body, 0x00, &[0u8; 4])?;
    write_slice_at(body, 0x04, &frame.buffer_generation.to_le_bytes())?;
    write_slice_at(body, 0x0C, &frame.frame_no.to_le_bytes())?;
    write_slice_at(body, 0x10, &frame.event_seq.to_le_bytes())?;
    write_slice_at(body, 0x18, &frame.table_id.to_le_bytes())?;
    write_slice_at(body, 0x1C, &[frame.priority.as_u8(), 0u8])?;
    write_slice_at(body, 0x1E, &(u_bytes.len() as u16).to_le_bytes())?;
    write_slice_at(body, 0x20, &frame.timestamp_ms.to_le_bytes())?;
    write_slice_at(body, 0x28, &(p_bytes.len() as u32).to_le_bytes())?;

    let u_end = 0x2C + u_bytes.len();
    let p_end = u_end + p_bytes.len();
    write_slice_at(body, 0x2C, u_bytes)?;
    write_slice_at(body, u_end, p_bytes)?;

    let mut hasher = Hasher::new();
    hasher.update(&len_bytes);
    hasher.update(slice_at(body, 0x04, p_end - 0x04)?);
    let crc = hasher.finalize();

    write_slice_at(body, p_end, &crc.to_le_bytes())?;
    if let Some(pad) = body.get_mut(layout.logical_len..layout.stride) {
        pad.fill(0);
    }

    if publish_len {
        write_slice_at(body, 0x00, &len_bytes)?;
    }

    Ok((logical_len_u32, layout.stride))
}

/// Encodes an ActiveFrame into `dst` (which must have length >= `stride`),
/// leaving `dst[0..4]` zeroed until caller publishes `logical_len` via Release store
/// (or sets it directly when `publish_len == true`).
/// Returns `(logical_len_u32, stride)`.
pub fn encode_active_frame_into(
    frame: &ActiveFrame,
    dst: &mut [u8],
    publish_len: bool,
) -> Result<(u32, usize), ProtoError> {
    let borrowed = ActiveFrameRef {
        buffer_generation: frame.buffer_generation,
        frame_no: frame.frame_no,
        event_seq: frame.event_seq,
        table_id: frame.table_id,
        priority: frame.priority,
        timestamp_ms: frame.timestamp_ms,
        user_id: &frame.user_id,
        payload: &frame.payload,
    };
    encode_active_frame_ref_into(&borrowed, dst, publish_len)
}

/// Decodes one 4B-aligned ActiveFrame from `src`, verifying `expected_gen`, `expected_frame_no`,
/// exact length consistency, UTF-8 `user_id`, and CRC32-IEEE.
/// Returns `Ok(None)` cleanly if a `0` sentinel is encountered.
pub fn decode_active_frame(
    src: &[u8],
    expected_gen: u64,
    expected_frame_no: u32,
) -> Result<Option<(ActiveFrame, usize)>, ProtoError> {
    if src.len() < 4 {
        return Ok(None);
    }
    let logical_len = read_u32_le(src, 0)? as usize;
    if logical_len == 0 {
        return Ok(None);
    }
    let max_logical = ACTIVE_FRAME_FIXED_OVERHEAD + MAX_USER_ID_LEN + MAX_ACTIVE_PAYLOAD;
    if logical_len < ACTIVE_FRAME_FIXED_OVERHEAD || logical_len > max_logical {
        return Err(ProtoError::InvalidLength {
            field: "logical_len",
            value: logical_len,
            limit: max_logical,
        });
    }
    let stride = align_up_4(logical_len)?;
    if src.len() < stride {
        return Err(ProtoError::TruncatedBuffer { needed: stride, available: src.len() });
    }

    let crc_offset = logical_len - 4;
    let stored_crc = read_u32_le(src, crc_offset)?;
    let mut hasher = Hasher::new();
    hasher.update(slice_at(src, 0, crc_offset)?);
    let computed_crc = hasher.finalize();
    if stored_crc != computed_crc {
        return Err(ProtoError::CrcMismatch { expected: stored_crc, actual: computed_crc });
    }

    let buffer_generation = read_u64_le(src, 0x04)?;
    if buffer_generation != expected_gen {
        return Err(ProtoError::GenerationMismatch {
            expected: expected_gen,
            actual: buffer_generation,
        });
    }
    let frame_no = read_u32_le(src, 0x0C)?;
    if frame_no != expected_frame_no {
        return Err(ProtoError::FrameNoMismatch { expected: expected_frame_no, actual: frame_no });
    }
    let event_seq = read_u64_le(src, 0x10)?;
    if event_seq == 0 {
        return Err(ProtoError::SequenceInvariantViolation("event_seq must be >= 1"));
    }
    let table_id = read_u32_le(src, 0x18)?;
    let priority = Priority::from_u8(read_u8(src, 0x1C)?)?;
    let frame_flags = read_u8(src, 0x1D)?;
    if frame_flags != 0 {
        return Err(ProtoError::NonZeroReservedFlags(u16::from(frame_flags)));
    }
    let user_id_len = read_u16_le(src, 0x1E)? as usize;
    let timestamp_ms = read_i64_le(src, 0x20)?;
    let payload_len = read_u32_le(src, 0x28)? as usize;

    let expected_layout = encoded_active_frame_layout(user_id_len, payload_len)?;
    if expected_layout.logical_len != logical_len {
        return Err(ProtoError::InvalidLength {
            field: "logical_len_mismatch",
            value: logical_len,
            limit: expected_layout.logical_len,
        });
    }

    let u_slice = slice_at(src, 0x2C, user_id_len)?;
    let user_id = core::str::from_utf8(u_slice)
        .map_err(|_| ProtoError::InvalidUtf8("user_id"))?
        .into();
    let p_slice = slice_at(src, 0x2C + user_id_len, payload_len)?;

    Ok(Some((
        ActiveFrame {
            buffer_generation,
            frame_no,
            event_seq,
            table_id,
            priority,
            timestamp_ms,
            user_id,
            payload: p_slice.to_vec(),
        },
        stride,
    )))
}
