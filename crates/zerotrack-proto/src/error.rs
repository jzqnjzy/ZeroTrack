use alloc::string::String;
use core::fmt;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProtoError {
    InvalidMagic { expected: [u8; 4], actual: [u8; 4] },
    UnsupportedVersion(u16),
    NonZeroReservedFlags(u16),
    InvalidEnumValue { field: &'static str, value: u8 },
    ForbiddenPlaintextCipher,
    TruncatedBuffer { needed: usize, available: usize },
    TrailingBytes(usize),
    InvalidLength { field: &'static str, value: usize, limit: usize },
    InvalidUtf8(&'static str),
    CrcMismatch { expected: u32, actual: u32 },
    GenerationMismatch { expected: u64, actual: u64 },
    FrameNoMismatch { expected: u32, actual: u32 },
    BatchDigestMismatch,
    DomainMismatch(&'static str),
    EnvelopeMacInvalid,
    AeadAuthFailed,
    SignatureInvalid,
    CompressionFailed(String),
    DecompressionFailed(String),
    DecompressionBomb { raw_len: usize, limit: usize },
    SequenceInvariantViolation(&'static str),
    MaxSplitDepthExceeded(u8),
    ArithmeticOverflow,
}

impl fmt::Display for ProtoError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidMagic { expected, actual } => {
                write!(f, "invalid magic: expected {:?}, got {:?}", expected, actual)
            }
            Self::UnsupportedVersion(v) => write!(f, "unsupported version: {v}"),
            Self::NonZeroReservedFlags(fl) => write!(f, "non-zero reserved flags: 0x{fl:04x}"),
            Self::InvalidEnumValue { field, value } => {
                write!(f, "invalid enum value for {field}: {value}")
            }
            Self::ForbiddenPlaintextCipher => write!(f, "plaintext cipher (0) is forbidden"),
            Self::TruncatedBuffer { needed, available } => {
                write!(f, "truncated buffer: need {needed} bytes, have {available}")
            }
            Self::TrailingBytes(n) => write!(f, "unexpected {n} trailing bytes"),
            Self::InvalidLength { field, value, limit } => {
                write!(f, "invalid length for {field}: {value} (limit {limit})")
            }
            Self::InvalidUtf8(field) => write!(f, "invalid UTF-8 in {field}"),
            Self::CrcMismatch { expected, actual } => {
                write!(f, "CRC32 mismatch: expected 0x{expected:08x}, got 0x{actual:08x}")
            }
            Self::GenerationMismatch { expected, actual } => {
                write!(f, "buffer generation mismatch: expected {expected}, got {actual}")
            }
            Self::FrameNoMismatch { expected, actual } => {
                write!(f, "frame_no mismatch: expected {expected}, got {actual}")
            }
            Self::BatchDigestMismatch => write!(f, "batch_digest mismatch"),
            Self::DomainMismatch(msg) => write!(f, "domain invariant violated: {msg}"),
            Self::EnvelopeMacInvalid => write!(f, "envelope HMAC verification failed"),
            Self::AeadAuthFailed => write!(f, "AEAD authentication failed"),
            Self::SignatureInvalid => write!(f, "Ed25519 signature verification failed"),
            Self::CompressionFailed(e) => write!(f, "compression failed: {e}"),
            Self::DecompressionFailed(e) => write!(f, "decompression failed: {e}"),
            Self::DecompressionBomb { raw_len, limit } => {
                write!(f, "decompression size {raw_len} exceeds safety limit {limit}")
            }
            Self::SequenceInvariantViolation(msg) => write!(f, "sequence invariant violated: {msg}"),
            Self::MaxSplitDepthExceeded(d) => write!(f, "split_depth {d} exceeds max"),
            Self::ArithmeticOverflow => write!(f, "arithmetic overflow"),
        }
    }
}

#[cfg(feature = "std")]
impl std::error::Error for ProtoError {}
