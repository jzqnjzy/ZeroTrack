use alloc::vec::Vec;
use aes_gcm::aead::{Aead, KeyInit, Payload};
use aes_gcm::Aes128Gcm;
use chacha20poly1305::ChaCha20Poly1305;
use ed25519_dalek::{Signature, Verifier, VerifyingKey};
use hkdf::Hkdf;
use hmac::{Hmac, Mac};
use sha2::Sha256;

use crate::error::ProtoError;
use crate::types::{app_id_hash, CipherSuite, Compression, NonceDomain, Priority};
use crate::{AAD_CHUNK_DOMAIN, CONFIG_SIGN_DOMAIN, PROTOCOL_VERSION};

type HmacSha256 = Hmac<Sha256>;

pub const AAD_CHUNK_LEN: usize = 75;
pub const NONCE_LEN: usize = 12;
pub const AUTH_TAG_LEN: usize = 16;
pub const ENVELOPE_MAC_LEN: usize = 32;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DerivedKeys {
    pub enc_key: [u8; 32],
    pub auth_key: [u8; 32],
}

/// Derive per-boot encryption & envelope authentication keys using HKDF-SHA256.
/// salt = install_id(16B) || boot_id(16B)
/// enc_info  = b"zt-v3-enc"  || app_id_utf8 || suite(1B) || key_id(2B, BE)
/// auth_info = b"zt-v3-auth" || app_id_utf8 || key_id(2B, BE)
pub fn derive_epoch_keys(
    ikm: &[u8],
    app_id: &str,
    install_id: &[u8; 16],
    boot_id: &[u8; 16],
    suite: CipherSuite,
    key_id: u16,
) -> Result<DerivedKeys, ProtoError> {
    let mut salt = [0u8; 32];
    salt[..16].copy_from_slice(install_id);
    salt[16..32].copy_from_slice(boot_id);

    let hk = Hkdf::<Sha256>::new(Some(&salt), ikm);

    let mut enc_info = Vec::with_capacity(9 + app_id.len() + 3);
    enc_info.extend_from_slice(b"zt-v3-enc");
    enc_info.extend_from_slice(app_id.as_bytes());
    enc_info.push(suite as u8);
    enc_info.extend_from_slice(&key_id.to_be_bytes());

    let mut auth_info = Vec::with_capacity(10 + app_id.len() + 2);
    auth_info.extend_from_slice(b"zt-v3-auth");
    auth_info.extend_from_slice(app_id.as_bytes());
    auth_info.extend_from_slice(&key_id.to_be_bytes());

    let mut enc_key = [0u8; 32];
    let mut auth_key = [0u8; 32];
    hk.expand(&enc_info, &mut enc_key)
        .map_err(|_| ProtoError::AeadAuthFailed)?;
    hk.expand(&auth_info, &mut auth_key)
        .map_err(|_| ProtoError::AeadAuthFailed)?;

    Ok(DerivedKeys { enc_key, auth_key })
}

/// Deterministic monotonic nonce: nonce_domain(4B, LE) || chunk_counter(8B, LE).
pub fn make_nonce(domain: NonceDomain, chunk_counter: u64) -> [u8; NONCE_LEN] {
    let mut nonce = [0u8; NONCE_LEN];
    nonce[..4].copy_from_slice(&(domain as u32).to_le_bytes());
    nonce[4..12].copy_from_slice(&chunk_counter.to_le_bytes());
    nonce
}

/// Canonical 75-byte chunk AAD binding all immutable chunk attributes (STORAGE_FORMAT.md §4.4).
#[allow(clippy::too_many_arguments)]
pub fn build_chunk_aad(
    cipher: CipherSuite,
    compression: Compression,
    priority: Priority,
    key_id: u16,
    app_id: &str,
    install_id: &[u8; 16],
    boot_id: &[u8; 16],
    origin_segment_id: u64,
    chunk_index: u32,
    event_count: u32,
    raw_len: u32,
    cipher_len: u32,
    chunk_flags: u8,
) -> [u8; AAD_CHUNK_LEN] {
    let mut aad = [0u8; AAD_CHUNK_LEN];
    aad[0..4].copy_from_slice(&AAD_CHUNK_DOMAIN);
    aad[4] = PROTOCOL_VERSION;
    aad[5] = cipher as u8;
    aad[6] = compression as u8;
    aad[7] = priority as u8;
    aad[8..10].copy_from_slice(&key_id.to_be_bytes());
    aad[10..18].copy_from_slice(&app_id_hash(app_id));
    aad[18..34].copy_from_slice(install_id);
    aad[34..50].copy_from_slice(boot_id);
    aad[50..58].copy_from_slice(&origin_segment_id.to_le_bytes());
    aad[58..62].copy_from_slice(&chunk_index.to_le_bytes());
    aad[62..66].copy_from_slice(&event_count.to_le_bytes());
    aad[66..70].copy_from_slice(&raw_len.to_le_bytes());
    aad[70..74].copy_from_slice(&cipher_len.to_le_bytes());
    aad[74] = chunk_flags;
    aad
}

/// Encrypt plaintext returning (ciphertext, 16-byte auth_tag).
pub fn aead_encrypt(
    suite: CipherSuite,
    enc_key: &[u8; 32],
    nonce: &[u8; NONCE_LEN],
    aad: &[u8],
    plaintext: &[u8],
) -> Result<(Vec<u8>, [u8; AUTH_TAG_LEN]), ProtoError> {
    let combined = match suite {
        CipherSuite::ChaCha20Poly1305 => {
            let cipher = ChaCha20Poly1305::new(enc_key.into());
            cipher
                .encrypt(nonce.into(), Payload { msg: plaintext, aad })
                .map_err(|_| ProtoError::AeadAuthFailed)?
        }
        CipherSuite::Aes128Gcm => {
            let key16: &[u8; 16] = enc_key[..16]
                .try_into()
                .map_err(|_| ProtoError::AeadAuthFailed)?;
            let cipher = Aes128Gcm::new(key16.into());
            cipher
                .encrypt(nonce.into(), Payload { msg: plaintext, aad })
                .map_err(|_| ProtoError::AeadAuthFailed)?
        }
    };

    if combined.len() < AUTH_TAG_LEN {
        return Err(ProtoError::AeadAuthFailed);
    }
    let ct_len = combined.len() - AUTH_TAG_LEN;
    let tag_slice = combined
        .get(ct_len..)
        .ok_or(ProtoError::AeadAuthFailed)?;
    let tag: [u8; AUTH_TAG_LEN] = tag_slice
        .try_into()
        .map_err(|_| ProtoError::AeadAuthFailed)?;
    let mut ct = combined;
    ct.truncate(ct_len);
    Ok((ct, tag))
}

/// Decrypt ciphertext + 16-byte auth_tag verifying AAD.
pub fn aead_decrypt(
    suite: CipherSuite,
    enc_key: &[u8; 32],
    nonce: &[u8; NONCE_LEN],
    aad: &[u8],
    ciphertext: &[u8],
    tag: &[u8; AUTH_TAG_LEN],
) -> Result<Vec<u8>, ProtoError> {
    let mut combined = Vec::with_capacity(
        ciphertext
            .len()
            .checked_add(AUTH_TAG_LEN)
            .ok_or(ProtoError::ArithmeticOverflow)?,
    );
    combined.extend_from_slice(ciphertext);
    combined.extend_from_slice(tag);

    match suite {
        CipherSuite::ChaCha20Poly1305 => {
            let cipher = ChaCha20Poly1305::new(enc_key.into());
            cipher
                .decrypt(nonce.into(), Payload { msg: &combined, aad })
                .map_err(|_| ProtoError::AeadAuthFailed)
        }
        CipherSuite::Aes128Gcm => {
            let key16: &[u8; 16] = enc_key[..16]
                .try_into()
                .map_err(|_| ProtoError::AeadAuthFailed)?;
            let cipher = Aes128Gcm::new(key16.into());
            cipher
                .decrypt(nonce.into(), Payload { msg: &combined, aad })
                .map_err(|_| ProtoError::AeadAuthFailed)
        }
    }
}

pub fn compute_envelope_mac(auth_key: &[u8; 32], chunks: &[&[u8]]) -> Result<[u8; ENVELOPE_MAC_LEN], ProtoError> {
    let mut mac = <HmacSha256 as Mac>::new_from_slice(auth_key)
        .map_err(|_| ProtoError::EnvelopeMacInvalid)?;
    for part in chunks {
        mac.update(part);
    }
    let result = mac.finalize().into_bytes();
    let arr: [u8; ENVELOPE_MAC_LEN] = result
        .as_slice()
        .try_into()
        .map_err(|_| ProtoError::EnvelopeMacInvalid)?;
    Ok(arr)
}

pub fn verify_envelope_mac(
    auth_key: &[u8; 32],
    chunks: &[&[u8]],
    expected_mac: &[u8; ENVELOPE_MAC_LEN],
) -> Result<(), ProtoError> {
    let mut mac = <HmacSha256 as Mac>::new_from_slice(auth_key)
        .map_err(|_| ProtoError::EnvelopeMacInvalid)?;
    for part in chunks {
        mac.update(part);
    }
    mac.verify_slice(expected_mac)
        .map_err(|_| ProtoError::EnvelopeMacInvalid)
}

/// Verify Ed25519 signature over `b"zt-cfg-v3\0" || canonical_jcs_payload`.
pub fn verify_config_signature(
    public_key_bytes: &[u8; 32],
    canonical_jcs_payload: &[u8],
    signature_bytes: &[u8; 64],
) -> Result<(), ProtoError> {
    let vk = VerifyingKey::from_bytes(public_key_bytes)
        .map_err(|_| ProtoError::SignatureInvalid)?;
    let sig = Signature::from_bytes(signature_bytes);
    let mut msg = Vec::with_capacity(CONFIG_SIGN_DOMAIN.len() + canonical_jcs_payload.len());
    msg.extend_from_slice(CONFIG_SIGN_DOMAIN);
    msg.extend_from_slice(canonical_jcs_payload);
    vk.verify(&msg, &sig)
        .map_err(|_| ProtoError::SignatureInvalid)
}
