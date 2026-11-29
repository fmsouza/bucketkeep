//! PBKDF2-HMAC-SHA256 (RFC 8018).

use super::hmac::HmacSha256;
use crate::{Error, Result};

/// Fill `out` with PBKDF2-HMAC-SHA256(password, salt, iterations).
pub fn pbkdf2_hmac_sha256(
    password: &[u8],
    salt: &[u8],
    iterations: u32,
    out: &mut [u8],
) -> Result<()> {
    if iterations == 0 {
        return Err(Error::invalid("pbkdf2 iterations", "must be at least 1"));
    }
    let keyed = HmacSha256::new(password);
    for (i, chunk) in out.chunks_mut(32).enumerate() {
        let block_index =
            u32::try_from(i + 1).map_err(|_| Error::invalid("pbkdf2 output length", "too long"))?;
        let mut m = keyed.clone();
        m.update(salt);
        m.update(&block_index.to_be_bytes());
        let mut u = m.finalize();
        let mut t = u;
        for _ in 1..iterations {
            let mut m = keyed.clone();
            m.update(&u);
            u = m.finalize();
            for (a, b) in t.iter_mut().zip(u) {
                *a ^= b;
            }
        }
        chunk.copy_from_slice(&t[..chunk.len()]);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crypto::hex;

    fn derive(iterations: u32) -> String {
        let mut out = [0u8; 32];
        pbkdf2_hmac_sha256(b"password", b"salt", iterations, &mut out).unwrap();
        hex(&out)
    }

    #[test]
    fn matches_known_vector_when_one_iteration() {
        // Arrange / Act
        let out = derive(1);
        // Assert
        assert_eq!(
            out,
            "120fb6cffcf8b32c43e7225256c4f837a86548c92ccc35480805987cb70be17b"
        );
    }

    #[test]
    fn matches_known_vector_when_two_iterations() {
        // Arrange / Act
        let out = derive(2);
        // Assert
        assert_eq!(
            out,
            "ae4d0c95af6b46d32d0adff928f06dd02a303f8ef3c251dfd6e2d85a95474c43"
        );
    }

    #[test]
    fn matches_known_vector_when_4096_iterations() {
        // Arrange / Act
        let out = derive(4096);
        // Assert
        assert_eq!(
            out,
            "c5e478d59288c841aa530db6845c4c8d962893a001ce4e11a4963873aa98134a"
        );
    }

    #[test]
    fn rejects_derivation_when_iterations_is_zero() {
        // Arrange
        let mut out = [0u8; 32];
        // Act
        let result = pbkdf2_hmac_sha256(b"p", b"s", 0, &mut out);
        // Assert
        assert!(result.is_err());
    }
}
