//! The cryptographic primitives bucketkeep uses, as thin wrappers over the RustCrypto crates and
//! checked against the published test vectors: SHA-256 (FIPS 180-4), HMAC (RFC 2104), HKDF
//! (RFC 5869), PBKDF2 (RFC 8018), MD5 (RFC 1321, for S3's `Content-MD5` only, never for
//! security) and ChaCha20-Poly1305 (RFC 8439).

pub mod chacha20poly1305;
pub mod ct;
pub mod hkdf;
pub mod hmac;
pub mod md5;
pub mod pbkdf2;
pub mod sha256;

pub use ct::ct_eq;
pub use hkdf::hkdf_sha256;
pub use hmac::{HmacSha256, hmac_sha256};
pub use md5::{Md5Hasher, md5};
pub use pbkdf2::pbkdf2_hmac_sha256;
pub use sha256::{Sha256, sha256};

#[cfg(test)]
pub(crate) fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

#[cfg(test)]
pub(crate) fn unhex(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
        .collect()
}
