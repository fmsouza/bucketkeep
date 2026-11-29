//! ChaCha20-Poly1305 AEAD (RFC 8439), from RustCrypto's `chacha20poly1305`.

use chacha20poly1305::aead::{Aead, Payload};
use chacha20poly1305::{ChaCha20Poly1305, KeyInit};

use crate::{Error, Result};

/// Encrypt and authenticate. Returns `ciphertext ‖ 16-byte tag`.
///
/// A (key, nonce) pair must never seal two different plaintexts; callers derive the nonce from
/// a unique write id (see `sync::envelope`).
pub fn seal(key: &[u8; 32], nonce: &[u8; 12], aad: &[u8], plaintext: &[u8]) -> Result<Vec<u8>> {
    ChaCha20Poly1305::new(key.into())
        .encrypt(
            nonce.into(),
            Payload {
                msg: plaintext,
                aad,
            },
        )
        .map_err(|_| Error::Crypto("plaintext too long to seal"))
}

/// Verify and decrypt `ciphertext ‖ tag`. The tag is checked before any plaintext is produced.
pub fn open(key: &[u8; 32], nonce: &[u8; 12], aad: &[u8], sealed: &[u8]) -> Result<Vec<u8>> {
    if sealed.len() < 16 {
        return Err(Error::Crypto("ciphertext shorter than its tag"));
    }
    ChaCha20Poly1305::new(key.into())
        .decrypt(nonce.into(), Payload { msg: sealed, aad })
        .map_err(|_| Error::Crypto("authentication tag mismatch"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crypto::{hex, unhex};

    const PLAINTEXT: &[u8] = b"Ladies and Gentlemen of the class of '99: If I could offer you only one tip for the future, sunscreen would be it.";

    fn key() -> [u8; 32] {
        let mut k = [0u8; 32];
        for (i, b) in k.iter_mut().enumerate() {
            *b = 0x80 + i as u8;
        }
        k
    }

    fn nonce() -> [u8; 12] {
        let mut n = [0u8; 12];
        n.copy_from_slice(&unhex("070000004041424344454647"));
        n
    }

    #[test]
    fn matches_rfc8439_vector_when_sealing() {
        // Arrange
        let aad = unhex("50515253c0c1c2c3c4c5c6c7");
        // Act
        let sealed = seal(&key(), &nonce(), &aad, PLAINTEXT).unwrap();
        // Assert
        let (ct, tag) = sealed.split_at(sealed.len() - 16);
        assert_eq!(
            hex(ct),
            "d31a8d34648e60db7b86afbc53ef7ec2a4aded51296e08fea9e2b5a736ee62d63dbea45e8ca9671282fafb69da92728b1a71de0a9e060b2905d6a5b67ecd3b3692ddbd7f2d778b8c9803aee328091b58fab324e4fad675945585808b4831d7bc3ff4def08e4b7a9de576d26586cec64b6116"
        );
        assert_eq!(hex(tag), "1ae10b594f09e26a7e902ecbd0600691");
    }

    #[test]
    fn returns_plaintext_when_opening_what_was_sealed() {
        // Arrange
        let sealed = seal(&key(), &nonce(), b"aad", PLAINTEXT).unwrap();
        // Act
        let opened = open(&key(), &nonce(), b"aad", &sealed).unwrap();
        // Assert
        assert_eq!(opened, PLAINTEXT);
    }

    #[test]
    fn rejects_ciphertext_when_any_bit_is_flipped() {
        // Arrange
        let sealed = seal(&key(), &nonce(), b"aad", b"short message").unwrap();
        // Act / Assert
        for i in 0..sealed.len() {
            let mut tampered = sealed.clone();
            tampered[i] ^= 0x01;
            assert!(
                open(&key(), &nonce(), b"aad", &tampered).is_err(),
                "byte {i}"
            );
        }
    }

    #[test]
    fn rejects_ciphertext_when_aad_differs() {
        // Arrange
        let sealed = seal(&key(), &nonce(), b"aad", b"message").unwrap();
        // Act
        let result = open(&key(), &nonce(), b"other", &sealed);
        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn rejects_input_when_shorter_than_a_tag() {
        // Arrange / Act
        let result = open(&key(), &nonce(), b"", &[0u8; 15]);
        // Assert
        assert!(result.is_err());
    }
}
