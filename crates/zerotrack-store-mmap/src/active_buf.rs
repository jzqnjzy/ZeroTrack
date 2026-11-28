use std::fs::{File, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};

use memmap2::MmapMut;
use zerotrack_proto::{
    decode_active_frame, decode_mmap_header, encode_active_frame_ref_into, encode_mmap_header,
    encoded_active_frame_layout, ActiveFrame, ActiveFrameRef, MmapHeader, MmapState,
    DEFAULT_DATA_CAPACITY, MMAP_HEADER_SIZE,
};

use crate::backend::StorageError;

pub fn system_page_size() -> usize {
    #[cfg(unix)]
    {
        // SAFETY: sysconf(_SC_PAGESIZE) is thread-safe and has no preconditions.
        let ps = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
        if ps >= 4096 {
            ps as usize
        } else {
            4096
        }
    }
    #[cfg(not(unix))]
    {
        4096
    }
}

fn zero_fill_file(file: &mut File, total_len: usize) -> Result<(), StorageError> {
    file.set_len(total_len as u64)?;
    file.seek(SeekFrom::Start(0))?;
    let zeros = [0u8; 4096];
    let mut remaining = total_len;
    while remaining > 0 {
        let chunk = remaining.min(zeros.len());
        let slice = zeros.get(..chunk).ok_or_else(|| StorageError::Io("slice error".into()))?;
        file.write_all(slice)?;
        remaining -= chunk;
    }
    file.sync_all()?;
    Ok(())
}

/// Write a `u32` atomically with `Release` ordering at a strictly 4-byte aligned offset in `mmap`.
fn atomic_store_u32_release(mmap: &mut MmapMut, byte_offset: usize, val: u32) -> Result<(), StorageError> {
    if byte_offset % 4 != 0 || byte_offset.checked_add(4).map_or(true, |end| end > mmap.len()) {
        return Err(StorageError::Corrupted("unaligned or out-of-bounds atomic u32 write".into()));
    }
    let ptr = mmap.as_mut_ptr();
    if (ptr as usize) % 4 != 0 {
        return Err(StorageError::Corrupted("mmap base address not 4B aligned".into()));
    }
    // SAFETY: `byte_offset` is checked 4B-aligned, base pointer is checked 4B-aligned,
    // and `byte_offset + 4 <= mmap.len()`. Exclusive `&mut MmapMut` guarantees no conflicting mut ref.
    #[allow(clippy::cast_ptr_alignment)]
    unsafe {
        let target = ptr.add(byte_offset).cast::<AtomicU32>();
        (*target).store(val, Ordering::Release);
    }
    Ok(())
}

pub struct ActiveMmapBuffer {
    path: PathBuf,
    _file: File,
    mmap: MmapMut,
    header: MmapHeader,
    write_offset: usize,
    next_frame_no: u32,
    event_count: u32,
}

impl ActiveMmapBuffer {
    /// Open existing active buffer (preserving persisted `data_offset` & `data_capacity`)
    /// or create a fresh page-aligned buffer if missing/uninitialized.
    pub fn open_or_create(path: PathBuf, data_capacity: usize) -> Result<(Self, bool), StorageError> {
        let cap = if data_capacity == 0 { DEFAULT_DATA_CAPACITY } else { data_capacity };
        let existed = path.exists();
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)?;

        let file_len = file.metadata()?.len() as usize;
        let mut needs_init = !existed || file_len < MMAP_HEADER_SIZE;

        if !needs_init {
            // Map existing file and inspect persisted header.
            // SAFETY: File is exclusively locked at directory level (`.lock`) and never truncated while mapped.
            let mmap = unsafe { MmapMut::map_mut(&file)? };
            match decode_mmap_header(&mmap) {
                Ok(hdr) => {
                    let expected_total = (hdr.data_offset as usize)
                        .checked_add(hdr.data_capacity as usize)
                        .ok_or_else(|| StorageError::Corrupted("header size overflow".into()))?;
                    if mmap.len() >= expected_total {
                        // Pre-touch pages sequentially to avoid major faults on hot write path.
                        Self::pretouch(&mmap);
                        return Ok((
                            Self {
                                path,
                                _file: file,
                                mmap,
                                header: hdr,
                                write_offset: 0,
                                next_frame_no: 0,
                                event_count: 0,
                            },
                            true,
                        ));
                    }
                    needs_init = true;
                }
                Err(_) => {
                    needs_init = true;
                }
            }
        }

        if needs_init {
            let page = system_page_size();
            let total_len = page
                .checked_add(cap)
                .ok_or_else(|| StorageError::Io("size overflow".into()))?;
            zero_fill_file(&mut file, total_len)?;
            // SAFETY: File is preallocated to `total_len` and exclusively owned via `.lock`.
            let mmap = unsafe { MmapMut::map_mut(&file)? };
            Self::pretouch(&mmap);
            let hdr = MmapHeader {
                flags: 0,
                state: MmapState::Invalid,
                data_offset: page as u32,
                data_capacity: cap as u32,
                boot_id: [0u8; 16],
                buffer_generation: 0,
            };
            return Ok((
                Self {
                    path,
                    _file: file,
                    mmap,
                    header: hdr,
                    write_offset: 0,
                    next_frame_no: 0,
                    event_count: 0,
                },
                false,
            ));
        }

        Err(StorageError::Corrupted("unreachable open state".into()))
    }

    fn pretouch(mmap: &MmapMut) {
        let step = system_page_size();
        let mut idx = 0usize;
        let mut acc = 0u8;
        while idx < mmap.len() {
            if let Some(&b) = mmap.get(idx) {
                acc = acc.wrapping_add(b);
            }
            idx = idx.saturating_add(step);
        }
        std::hint::black_box(acc);
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn header(&self) -> MmapHeader {
        self.header
    }

    pub fn write_offset(&self) -> usize {
        self.write_offset
    }

    pub fn event_count(&self) -> u32 {
        self.event_count
    }

    pub fn data_capacity(&self) -> usize {
        self.header.data_capacity as usize
    }

    /// Scan all valid contiguous frames from `data_offset` matching `(buffer_generation, frame_no, CRC32)`.
    pub fn scan_valid_frames(&self) -> Vec<ActiveFrame> {
        if self.header.state == MmapState::Invalid {
            return Vec::new();
        }
        let start = self.header.data_offset as usize;
        let cap = self.header.data_capacity as usize;
        let Some(data) = self.mmap.get(start..start.saturating_add(cap)) else {
            return Vec::new();
        };

        let mut out = Vec::new();
        let mut offset = 0usize;
        let mut expected_frame_no = 0u32;

        while offset < data.len() {
            let Some(slice) = data.get(offset..) else {
                break;
            };
            match decode_active_frame(slice, self.header.buffer_generation, expected_frame_no) {
                Ok(Some((frame, stride))) => {
                    out.push(frame);
                    offset = offset.saturating_add(stride);
                    expected_frame_no = expected_frame_no.saturating_add(1);
                }
                Ok(None) | Err(_) => break,
            }
        }
        out
    }

    /// Strict buffer reuse publish sequence:
    /// `Invalid(0) -> write header & first 0 sentinel -> Active(1)` (no 144 KiB zero-fill!).
    pub fn reinitialize(&mut self, boot_id: [u8; 16], next_generation: u64) -> Result<(), StorageError> {
        // 1. Mark Invalid first
        atomic_store_u32_release(&mut self.mmap, 0x08, MmapState::Invalid as u32)?;

        // 2. Write new header with state = Invalid, then clear first 4B sentinel at data_offset
        let mut new_hdr = MmapHeader {
            flags: 0,
            state: MmapState::Invalid,
            data_offset: self.header.data_offset,
            data_capacity: self.header.data_capacity,
            boot_id,
            buffer_generation: next_generation,
        };
        let encoded = encode_mmap_header(&new_hdr);
        if let Some(dst) = self.mmap.get_mut(0..MMAP_HEADER_SIZE) {
            dst.copy_from_slice(&encoded);
        } else {
            return Err(StorageError::Corrupted("mmap too small for header".into()));
        }

        let data_start = self.header.data_offset as usize;
        atomic_store_u32_release(&mut self.mmap, data_start, 0)?;

        // 3. Publish Active(1)
        atomic_store_u32_release(&mut self.mmap, 0x08, MmapState::Active as u32)?;
        new_hdr.state = MmapState::Active;
        self.header = new_hdr;
        self.write_offset = 0;
        self.next_frame_no = 0;
        self.event_count = 0;
        Ok(())
    }

    /// Mark buffer as Sealing before handing off to Sealer.
    pub fn mark_sealing(&mut self) -> Result<(), StorageError> {
        atomic_store_u32_release(&mut self.mmap, 0x08, MmapState::Sealing as u32)?;
        self.header.state = MmapState::Sealing;
        Ok(())
    }

    /// Atomically replace an undersized legacy mmap buffer (e.g. 144 KiB -> 256 KiB) AFTER all
    /// frames from the old buffer have been durably salvaged during startup recovery.
    pub fn replace_with_capacity(
        path: PathBuf,
        new_capacity: usize,
        boot_id: [u8; 16],
        next_generation: u64,
    ) -> Result<Self, StorageError> {
        let cap = if new_capacity == 0 { DEFAULT_DATA_CAPACITY } else { new_capacity };
        let parent = path
            .parent()
            .ok_or_else(|| StorageError::Io("missing parent dir for active mmap".into()))?;
        let fname = path
            .file_name()
            .and_then(|n| n.to_str())
            .ok_or_else(|| StorageError::Io("invalid active mmap filename".into()))?;
        let tmp_path = parent.join(format!(".tmp_{fname}"));
        let page = system_page_size();
        let total_len = page
            .checked_add(cap)
            .ok_or_else(|| StorageError::Io("size overflow".into()))?;

        let mut tmp_file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&tmp_path)?;
        zero_fill_file(&mut tmp_file, total_len)?;
        drop(tmp_file);

        std::fs::rename(&tmp_path, &path)?;
        let file = OpenOptions::new().read(true).write(true).open(&path)?;
        // SAFETY: File is preallocated to `total_len` and exclusively locked at directory level.
        let mmap = unsafe { MmapMut::map_mut(&file)? };
        Self::pretouch(&mmap);
        let hdr = MmapHeader {
            flags: 0,
            state: MmapState::Invalid,
            data_offset: page as u32,
            data_capacity: cap as u32,
            boot_id: [0u8; 16],
            buffer_generation: 0,
        };
        let mut buf = Self {
            path,
            _file: file,
            mmap,
            header: hdr,
            write_offset: 0,
            next_frame_no: 0,
            event_count: 0,
        };
        buf.reinitialize(boot_id, next_generation)?;
        Ok(buf)
    }

    /// Check whether a single frame `(user_id_len, payload_len)` plus 4B sentinel can fit in an empty buffer.
    pub fn can_fit_empty(&self, user_id_len: usize, payload_len: usize) -> Result<bool, StorageError> {
        let layout = encoded_active_frame_layout(user_id_len, payload_len)?;
        let needed = layout
            .stride
            .checked_add(4)
            .ok_or(StorageError::Corrupted("offset overflow".into()))?;
        Ok(needed <= self.data_capacity())
    }

    /// Check whether a frame with `(user_id_len, payload_len)` plus trailing 4B sentinel fits.
    pub fn can_fit(&self, user_id_len: usize, payload_len: usize) -> Result<bool, StorageError> {
        let layout = encoded_active_frame_layout(user_id_len, payload_len)?;
        let needed_end = self
            .write_offset
            .checked_add(layout.stride)
            .and_then(|v| v.checked_add(4))
            .ok_or(StorageError::Corrupted("offset overflow".into()))?;
        Ok(needed_end <= self.data_capacity())
    }

    /// Zero-allocation append of a borrowed frame into the active buffer using 4B-aligned stride + Release publish.
    /// Returns `Ok(true)` if appended, `Ok(false)` if insufficient space (caller should swap/seal first).
    pub fn try_append_ref(
        &mut self,
        frame: &ActiveFrameRef<'_>,
        sync_durable: bool,
    ) -> Result<bool, StorageError> {
        if !self.can_fit(frame.user_id.len(), frame.payload.len())? {
            return Ok(false);
        }

        let data_start = self.header.data_offset as usize;
        let abs_offset = data_start
            .checked_add(self.write_offset)
            .ok_or_else(|| StorageError::Corrupted("abs offset overflow".into()))?;

        let frame_with_meta = ActiveFrameRef {
            buffer_generation: self.header.buffer_generation,
            frame_no: self.next_frame_no,
            event_seq: frame.event_seq,
            table_id: frame.table_id,
            priority: frame.priority,
            timestamp_ms: frame.timestamp_ms,
            user_id: frame.user_id,
            payload: frame.payload,
        };

        let dst_slice = self
            .mmap
            .get_mut(abs_offset..)
            .ok_or_else(|| StorageError::Corrupted("mmap slice out of bounds".into()))?;

        // Write body + CRC + padding, keeping logical_len = 0 until sentinel is cleared.
        let (logical_len, stride) =
            encode_active_frame_ref_into(&frame_with_meta, dst_slice, false)?;

        // Clear next frame's 4B sentinel first!
        let next_sentinel_abs = abs_offset
            .checked_add(stride)
            .ok_or_else(|| StorageError::Corrupted("sentinel offset overflow".into()))?;
        atomic_store_u32_release(&mut self.mmap, next_sentinel_abs, 0)?;

        // Publish logical_len with Release ordering!
        atomic_store_u32_release(&mut self.mmap, abs_offset, logical_len)?;

        if sync_durable {
            self.mmap.flush()?;
        }

        self.write_offset = self
            .write_offset
            .checked_add(stride)
            .ok_or_else(|| StorageError::Corrupted("write_offset overflow".into()))?;
        self.next_frame_no = self
            .next_frame_no
            .checked_add(1)
            .ok_or_else(|| StorageError::Corrupted("frame_no overflow".into()))?;
        self.event_count = self
            .event_count
            .checked_add(1)
            .ok_or_else(|| StorageError::Corrupted("event_count overflow".into()))?;
        Ok(true)
    }

    /// Append a frame into the active buffer using 4B-aligned stride + Release publish.
    /// Returns `Ok(true)` if appended, `Ok(false)` if insufficient space (caller should swap/seal first).
    pub fn try_append(&mut self, frame: &ActiveFrame, sync_durable: bool) -> Result<bool, StorageError> {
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
        self.try_append_ref(&borrowed, sync_durable)
    }

    pub fn flush_sync(&self) -> Result<(), StorageError> {
        self.mmap.flush()?;
        Ok(())
    }
}
