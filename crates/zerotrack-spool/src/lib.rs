#![deny(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::cast_ptr_alignment
)]

pub mod frame;
pub mod meta;
pub mod realtime;
pub mod spawn;
pub mod spool;

use std::cell::RefCell;

pub use frame::{
    align4, canonical_frame_len, decode_frame, encode_frame_into, encode_frame_into_slice,
    parse_segment_frames, DecodedFrame, FrameError, FrameInput, Priority, SegmentParseResult,
    FLAG_PANIC_FRAME, FLAG_PAYLOAD_TRUNCATED, FLAG_REALTIME_ORIGIN, MAX_PAYLOAD_LEN,
    MAX_TABLE_NAME_LEN, MAX_USER_ID_LEN, ZSP1_HEADER_LEN, ZSP1_MAGIC, ZSP1_MAX_FRAME_LEN,
    ZSP1_MIN_FRAME_LEN, ZSP1_TRAILER_LEN,
};
pub use meta::{
    atomic_write_file, current_hostname, hex_decode_16, hex_encode_16,
    load_or_create_host_install_id, now_utc_ms, random_uuid_v4, sanitize_name, sync_dir, BootMeta,
    BOOT_META_SCHEMA_VER,
};
pub use realtime::{
    DrainedRealtimeEvent, RealtimeConfig, RealtimeProducerHandle, RealtimePushStatus, RealtimeStats,
};
pub use spawn::{ensure_daemon_spawned, poke_notify_socket, probe_daemon_ready};
pub use spool::{
    CloseReport, DurabilityMode, SpoolConfig, SpoolError, ZeroTrackSpool,
    DEFAULT_SEGMENT_MAX_BYTES, MAX_ALLOWED_SEGMENT_BYTES,
};

thread_local! {
    #[doc(hidden)]
    pub static __ZT_FMT_SCRATCH: RefCell<String> = RefCell::new(String::with_capacity(1024));
}

/// Zero-heap-allocation formatted tracking macro reusing a thread-local `String` scratch buffer.
#[macro_export]
macro_rules! zerotrack_fmt {
    ($spool:expr, $table:expr, $user_id:expr, $prio:expr, $($arg:tt)*) => {{
        $crate::__ZT_FMT_SCRATCH.with(|cell| {
            let mut buf = cell.borrow_mut();
            buf.clear();
            let _ = ::std::fmt::Write::write_fmt(&mut *buf, ::std::format_args!($($arg)*));
            $spool.track($table, $user_id, buf.as_bytes(), $prio)
        })
    }};
}
