#![no_std]
#![deny(
    clippy::cast_ptr_alignment,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing
)]

extern crate alloc;
#[cfg(feature = "std")]
extern crate std;

pub mod crypto;
pub mod envelope;
pub mod error;
pub mod mmap_frame;
pub mod segment;
pub mod types;

pub const PROTOCOL_VERSION: u8 = 3;
pub const MMAP_VERSION: u16 = 3;

pub const MAGIC_MMAP: [u8; 4] = *b"ZTMB";
pub const MAGIC_SEGMENT: [u8; 4] = *b"ZTSG";
pub const MAGIC_ENVELOPE: [u8; 4] = *b"ZTBE";
pub const AAD_CHUNK_DOMAIN: [u8; 4] = *b"ZTC3";
pub const BATCH_DIGEST_DOMAIN: [u8; 4] = *b"ZTB3";
pub const STATUS_SYNC_DIGEST_DOMAIN: [u8; 4] = *b"ZTS3";
pub const ENVELOPE_FLAG_STATUS_SYNC: u8 = 0x01;
pub const CONFIG_SIGN_DOMAIN: &[u8] = b"zt-cfg-v3\0";

pub const DEFAULT_DATA_CAPACITY: usize = 256 * 1024; // 256 KiB (262,144 B)
/// Leaves 69,632 B >= max_frame_with_sentinel (align4(48 + 128 + 65,536) + 4 = 65,716 B) headroom.
pub const DEFAULT_SOFT_WATERMARK: usize = 188 * 1024; // 188 KiB (192,512 B <= 196,428 B)
pub const MAX_ACTIVE_PAYLOAD: usize = 64 * 1024; // 64 KiB (unified with MAX_EVENT_PAYLOAD)
pub const MAX_EVENT_PAYLOAD: usize = 64 * 1024; // 64 KiB
pub const MAX_USER_ID_LEN: usize = 128;
pub const MAX_TABLE_NAME_LEN: usize = 128;
pub const MAX_APP_ID_LEN: usize = 128;
pub const DEFAULT_TARGET_CHUNK_RAW_BYTES: usize = 24 * 1024; // 24 KiB target (16-32 KiB)
pub const MAX_CHUNK_RAW_LEN: usize = 128 * 1024; // 128 KiB hard decompression bomb cap
pub const MAX_SEGMENT_RAW_LEN: usize = 1024 * 1024; // 1 MiB per segment
pub const MAX_BATCH_RAW_LEN: usize = 4 * 1024 * 1024; // 4 MiB per batch
pub const MAX_SPLIT_DEPTH: u8 = 8;

pub use crypto::{
    aead_decrypt, aead_encrypt, build_chunk_aad, compute_envelope_mac, derive_epoch_keys,
    make_nonce, verify_config_signature, verify_envelope_mac, DerivedKeys,
};
pub use envelope::{
    compute_batch_digest, compute_status_sync_digest, decode_and_verify_envelope, encode_envelope,
    encode_status_sync_envelope, BatchEnvelope, BatchEnvelopeInput, DecodedEnvelope,
    StatusSyncEnvelopeInput,
};
pub use error::ProtoError;
pub use mmap_frame::{
    align_up_4, decode_active_frame, decode_mmap_header, encode_active_frame_into,
    encode_active_frame_ref_into, encode_mmap_header, encoded_active_frame_layout, ActiveFrame,
    ActiveFrameLayout, ActiveFrameRef, MmapHeader, MmapState, ACTIVE_FRAME_FIXED_OVERHEAD,
    MMAP_HEADER_SIZE,
};
pub use segment::{
    decode_and_decrypt_segment, decode_chunk_records, encode_chunk_records, parse_segment,
    seal_segment, split_segment_zero_decrypt, ChunkHeader, MicroChunk, ParsedSegment,
    SegmentHeader, CHUNK_FIXED_OVERHEAD, CHUNK_HEADER_SIZE, SEGMENT_HEADER_SIZE,
};
pub use types::{
    app_id_hash, fnv1a_32, CipherSuite, ClientStatusSnapshot, Compression, EventRecord,
    NonceDomain, Priority, PriorityMask, TableDictEntry, TableId, SNAPSHOT_LEN, SNAPSHOT_VERSION,
};
