use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::Path;

use serde::{Deserialize, Serialize};

pub const BOOT_META_SCHEMA_VER: u32 = 1;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct BootMeta {
    pub schema_ver: u32,
    pub app_id: String,
    pub install_id_hex: String,
    pub boot_id_hex: String,
    pub key_id: u16,
    pub service: String,
    pub process_tag: String,
    pub host: String,
    pub pid: u32,
    pub created_at_ms: i64,
    #[serde(default)]
    pub default_endpoints: Vec<String>,
}

pub fn random_uuid_v4() -> io::Result<[u8; 16]> {
    let mut b = [0u8; 16];
    getrandom::getrandom(&mut b).map_err(|e| io::Error::other(format!("getrandom: {e}")))?;
    b[6] = (b[6] & 0x0f) | 0x40;
    b[8] = (b[8] & 0x3f) | 0x80;
    Ok(b)
}

pub fn hex_encode_16(bytes: &[u8; 16]) -> String {
    let mut s = String::with_capacity(32);
    for b in bytes {
        let _ = std::fmt::Write::write_fmt(&mut s, format_args!("{b:02x}"));
    }
    s
}

pub fn hex_decode_16(s: &str) -> Option<[u8; 16]> {
    let clean = s.trim();
    if clean.len() != 32 {
        return None;
    }
    let mut out = [0u8; 16];
    for (i, slot) in out.iter_mut().enumerate() {
        let pair = clean.get(i * 2..i * 2 + 2)?;
        *slot = u8::from_str_radix(pair, 16).ok()?;
    }
    Some(out)
}

pub fn sanitize_name(raw: &str, fallback: &str) -> String {
    let mut out = String::with_capacity(raw.len().min(64));
    for ch in raw.chars() {
        if out.len() >= 64 {
            break;
        }
        if ch.is_ascii_alphanumeric() || ch == '-' || ch == '_' {
            out.push(ch);
        } else {
            out.push('_');
        }
    }
    let trimmed = out.trim_matches('_');
    if trimmed.is_empty() {
        fallback.to_string()
    } else {
        trimmed.to_string()
    }
}

pub fn sync_dir(dir: &Path) -> io::Result<()> {
    let f = File::open(dir)?;
    f.sync_all()
}

/// Atomically write `data` to `path` via temp file + `fsync(file)` + `rename` + `fsync(parent_dir)`.
pub fn atomic_write_file(path: &Path, data: &[u8]) -> io::Result<()> {
    let parent = path
        .parent()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "path has no parent"))?;
    let name = path
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "invalid filename"))?;
    let rand = random_uuid_v4()?;
    let [r0, r1, r2, r3, ..] = rand;
    let suffix = u32::from_le_bytes([r0, r1, r2, r3]);
    let tmp = parent.join(format!(".{name}.{}.{suffix:08x}.tmp", std::process::id()));
    {
        let mut f = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&tmp)?;
        f.write_all(data)?;
        f.sync_all()?;
    }
    fs::rename(&tmp, path)?;
    sync_dir(parent)?;
    Ok(())
}

/// Atomic publish-if-absent initialization for `host_install_id` (P0-4):
/// writes temp file + `fsync`, publishes via `hard_link` (never overwrites existing),
/// and re-reads the winning ID on `AlreadyExists`.
pub fn load_or_create_host_install_id(dir: &Path) -> io::Result<[u8; 16]> {
    fs::create_dir_all(dir)?;
    let id_path = dir.join("host_install_id");
    let read_valid = |p: &Path| -> Option<[u8; 16]> {
        let bytes = fs::read(p).ok()?;
        if bytes.len() == 16 {
            return bytes.try_into().ok();
        }
        if let Ok(s) = std::str::from_utf8(&bytes) {
            return hex_decode_16(s);
        }
        None
    };

    if let Some(id) = read_valid(&id_path) {
        return Ok(id);
    }

    let id = random_uuid_v4()?;
    let [r0, r1, r2, r3, ..] = id;
    let suffix = u32::from_le_bytes([r0, r1, r2, r3]);
    let tmp = dir.join(format!(
        ".host_install_id.{}.{suffix:08x}.tmp",
        std::process::id()
    ));
    let hex = hex_encode_16(&id);
    {
        let mut f = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&tmp)?;
        f.write_all(hex.as_bytes())?;
        f.sync_all()?;
    }

    match fs::hard_link(&tmp, &id_path) {
        Ok(()) => {
            let _ = fs::remove_file(&tmp);
            sync_dir(dir)?;
            Ok(id)
        }
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
            let _ = fs::remove_file(&tmp);
            read_valid(&id_path).ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidData, "host_install_id winner unreadable")
            })
        }
        Err(_) => {
            let _ = fs::remove_file(&tmp);
            match OpenOptions::new()
                .create_new(true)
                .write(true)
                .open(&id_path)
            {
                Ok(mut f) => {
                    f.write_all(hex.as_bytes())?;
                    f.sync_all()?;
                    sync_dir(dir)?;
                    Ok(id)
                }
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                    read_valid(&id_path).ok_or_else(|| {
                        io::Error::new(
                            io::ErrorKind::InvalidData,
                            "host_install_id winner unreadable",
                        )
                    })
                }
                Err(e) => Err(e),
            }
        }
    }
}

pub fn now_utc_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

pub fn current_hostname() -> String {
    let mut buf = [0u8; 256];
    // SAFETY: `buf` is valid writable memory of length `buf.len()`.
    let rc = unsafe { libc::gethostname(buf.as_mut_ptr().cast::<libc::c_char>(), buf.len()) };
    if rc == 0 {
        let nul = buf.iter().position(|&b| b == 0).unwrap_or(buf.len());
        if let Some(slice) = buf.get(0..nul) {
            if let Ok(s) = std::str::from_utf8(slice) {
                if !s.is_empty() {
                    return s.to_string();
                }
            }
        }
    }
    "unknown-host".to_string()
}
