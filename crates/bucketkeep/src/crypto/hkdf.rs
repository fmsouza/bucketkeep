//! HKDF-SHA256 (RFC 5869).

use super::hmac::{HmacSha256, hmac_sha256};
use crate::{Error, Result};

/// Fill `out` with HKDF-SHA256(salt, ikm, info). `out` may be at most 255 × 32 bytes.
pub fn hkdf_sha256(salt: &[u8], ikm: &[u8], info: &[u8], out: &mut [u8]) -> Result<()> {
    if out.len() > 255 * 32 {
        return Err(Error::invalid("hkdf output length", "at most 8160 bytes"));
    }
    let salt = if salt.is_empty() {
        &[0u8; 32][..]
    } else {
        salt
    };
    let prk = hmac_sha256(salt, ikm);
    let mut previous: Option<[u8; 32]> = None;
    for (counter, chunk) in (1u8..=255).zip(out.chunks_mut(32)) {
        let mut m = HmacSha256::new(&prk);
        if let Some(t) = &previous {
            m.update(t);
        }
        m.update(info);
        m.update(&[counter]);
        let t = m.finalize();
        chunk.copy_from_slice(&t[..chunk.len()]);
        previous = Some(t);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crypto::{hex, unhex};

    #[test]
    fn matches_rfc5869_case1_when_salt_and_info_given() {
        // Arrange
        let ikm = [0x0b; 22];
        let salt = unhex("000102030405060708090a0b0c");
        let info = unhex("f0f1f2f3f4f5f6f7f8f9");
        let mut okm = [0u8; 42];
        // Act
        hkdf_sha256(&salt, &ikm, &info, &mut okm).unwrap();
        // Assert
        assert_eq!(
            hex(&okm),
            "3cb25f25faacd57a90434f64d0362f2a2d2d0a90cf1a5a4c5db02d56ecc4c5bf34007208d5b887185865"
        );
    }

    #[test]
    fn matches_rfc5869_case3_when_salt_and_info_are_empty() {
        // Arrange
        let ikm = [0x0b; 22];
        let mut okm = [0u8; 42];
        // Act
        hkdf_sha256(&[], &ikm, &[], &mut okm).unwrap();
        // Assert
        assert_eq!(
            hex(&okm),
            "8da4e775a563c18f715f802a063c5a31b8a11f5c5ee1879ec3454e5f3c738d2d9d201395faa4b61a96c8"
        );
    }

    #[test]
    fn rejects_output_when_longer_than_255_blocks() {
        // Arrange
        let mut okm = vec![0u8; 255 * 32 + 1];
        // Act
        let result = hkdf_sha256(&[], b"k", &[], &mut okm);
        // Assert
        assert!(result.is_err());
    }
}
