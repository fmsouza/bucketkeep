//! Optional encryption: ChaCha20-Poly1305 per object with nonces derived, not drawn (WASM has
//! no randomness source), and keyed content ids so the bucket cannot confirm a known file.

use crate::crypto::{HmacSha256, chacha20poly1305, hkdf_sha256, hmac_sha256, pbkdf2_hmac_sha256};
use crate::encoding::hex;
use crate::{Error, Result, Secret};

/// PBKDF2 iterations [`EncryptionKey::from_passphrase`] callers should use (OWASP 2023).
pub const DEFAULT_PBKDF2_ITERATIONS: u32 = 600_000;
const MAGIC: &[u8; 3] = b"BK1";
const TAG_LEN: usize = 16;

/// A 32-byte master key. Never printed; wiped on drop.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncryptionKey {
    master_key: Secret,
}

impl EncryptionKey {
    /// Use 32 random bytes the app keeps safe.
    pub fn from_bytes(bytes: [u8; 32]) -> Self {
        Self {
            master_key: Secret::new(bytes.to_vec()),
        }
    }

    /// Derive a key from a passphrase with PBKDF2-HMAC-SHA256. The salt should be unique to the
    /// bucket (its name and prefix are a reasonable choice).
    pub fn from_passphrase(passphrase: &[u8], salt: &[u8], iterations: u32) -> Result<Self> {
        if passphrase.is_empty() || iterations == 0 {
            return Err(Error::invalid(
                "passphrase",
                "must be non-empty, with at least one iteration",
            ));
        }
        let mut out = [0u8; 32];
        pbkdf2_hmac_sha256(passphrase, salt, iterations, &mut out)?;
        let key = Self::from_bytes(out);
        out.fill(0);
        Ok(key)
    }
}

/// Subkeys derived from the master key.
#[derive(Debug, Clone)]
pub(crate) struct Keys {
    enc: Secret,
    id: Secret,
    nonce: Secret,
}

fn derive(master: &[u8], info: &[u8]) -> Secret {
    let mut out = [0u8; 32];
    // HKDF only fails for outputs over 255 blocks; 32 bytes cannot.
    let _ = hkdf_sha256(b"bucketkeep-v1", master, info, &mut out);
    let s = Secret::new(out.to_vec());
    out.fill(0);
    s
}

fn key32(s: &Secret) -> [u8; 32] {
    let mut k = [0u8; 32];
    k.copy_from_slice(&s.expose()[..32]);
    k
}

impl Keys {
    pub(crate) fn derive(key: &EncryptionKey) -> Self {
        let m = key.master_key.expose();
        Self {
            enc: derive(m, b"encrypt"),
            id: derive(m, b"content-id"),
            nonce: derive(m, b"nonce"),
        }
    }

    /// Keyed content id: hex HMAC-SHA256, so the bucket cannot be probed for known content.
    pub(crate) fn content_id(&self, data: &[u8]) -> String {
        hex::encode(&hmac_sha256(self.id.expose(), data))
    }

    /// A streaming form of [`Self::content_id`].
    pub(crate) fn content_hasher(&self) -> HmacSha256 {
        HmacSha256::new(self.id.expose())
    }

    fn nonce(&self, object_key: &str, write_id: &str) -> [u8; 12] {
        let mut info = Vec::with_capacity(object_key.len() + write_id.len() + 1);
        info.extend_from_slice(object_key.as_bytes());
        info.push(0);
        info.extend_from_slice(write_id.as_bytes());
        let mut n = [0u8; 12];
        let _ = hkdf_sha256(b"", self.nonce.expose(), &info, &mut n);
        n
    }

    /// `BK1 ‖ len ‖ write id ‖ ciphertext ‖ tag`, bound to `object_key`. The nonce comes from
    /// the object key and the write id, so callers must never reuse a write id for different
    /// plaintext at the same key ([`Keys::write_id`] derives one from the plaintext).
    pub(crate) fn seal(
        &self,
        object_key: &str,
        write_id: &str,
        plaintext: &[u8],
    ) -> Result<Vec<u8>> {
        let id = &write_id.as_bytes()[..write_id.len().min(255)];
        let id_text = String::from_utf8_lossy(id);
        let nonce = self.nonce(object_key, &id_text);
        let mut out = Vec::with_capacity(4 + id.len() + plaintext.len() + TAG_LEN);
        out.extend_from_slice(MAGIC);
        out.push(id.len() as u8);
        out.extend_from_slice(id);
        let mut k = key32(&self.enc);
        let sealed = chacha20poly1305::seal(&k, &nonce, object_key.as_bytes(), plaintext);
        k.fill(0);
        out.extend_from_slice(&sealed?);
        Ok(out)
    }

    /// A write id unique to this plaintext (a keyed hash), so nonces never repeat.
    pub(crate) fn write_id(&self, plaintext: &[u8]) -> String {
        self.content_id(plaintext)[..32].to_string()
    }

    /// Open a [`Keys::seal`] envelope read from `object_key`.
    pub(crate) fn open(&self, object_key: &str, data: &[u8]) -> Result<Vec<u8>> {
        let bad = || Error::Crypto("object cannot be decrypted with this key");
        let rest = data.strip_prefix(MAGIC).ok_or_else(bad)?;
        let (&len, rest) = rest.split_first().ok_or_else(bad)?;
        let len = usize::from(len);
        if rest.len() < len + TAG_LEN {
            return Err(bad());
        }
        let (id, sealed) = rest.split_at(len);
        let id = std::str::from_utf8(id).map_err(|_| bad())?;
        let nonce = self.nonce(object_key, id);
        let mut k = key32(&self.enc);
        let out =
            chacha20poly1305::open(&k, &nonce, object_key.as_bytes(), sealed).map_err(|_| bad());
        k.fill(0);
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn keys() -> Keys {
        Keys::derive(&EncryptionKey::from_bytes([7u8; 32]))
    }

    #[test]
    fn round_trips_when_sealed_then_opened() {
        // Arrange
        let k = keys();
        // Act
        let sealed = k
            .seal("journal/a/1.json", "w1", b"secret path a.txt")
            .unwrap();
        let opened = k.open("journal/a/1.json", &sealed).unwrap();
        // Assert
        assert_eq!(opened, b"secret path a.txt");
        assert!(sealed.starts_with(b"BK1"));
        assert!(!sealed.windows(6).any(|w| w == b"secret"));
    }

    #[test]
    fn rejects_object_when_moved_to_another_key() {
        // Arrange
        let k = keys();
        let sealed = k.seal("journal/a/1.json", "w1", b"data").unwrap();
        // Act
        let out = k.open("journal/a/2.json", &sealed);
        // Assert
        assert!(matches!(out, Err(crate::Error::Crypto(_))));
    }

    #[test]
    fn rejects_object_when_a_byte_is_flipped() {
        // Arrange
        let k = keys();
        let mut sealed = k.seal("k", "w1", b"data").unwrap();
        let last = sealed.len() - 1;
        sealed[last] ^= 1;
        // Act
        let out = k.open("k", &sealed);
        // Assert
        assert!(matches!(out, Err(crate::Error::Crypto(_))));
    }

    #[test]
    fn rejects_object_when_key_is_wrong() {
        // Arrange
        let sealed = keys().seal("k", "w1", b"data").unwrap();
        let other = Keys::derive(&EncryptionKey::from_bytes([8u8; 32]));
        // Act
        let out = other.open("k", &sealed);
        // Assert
        assert!(out.is_err());
    }

    #[test]
    fn rejects_envelope_when_truncated_at_every_byte() {
        // Arrange
        let k = keys();
        let sealed = k.seal("k", "write-id", b"some data").unwrap();
        // Act / Assert
        for n in 0..sealed.len() {
            assert!(k.open("k", &sealed[..n]).is_err(), "{n}");
        }
    }

    #[test]
    fn uses_distinct_nonces_when_write_ids_differ() {
        // Arrange
        let k = keys();
        // Act
        let a = k.seal("k", "w1", b"same").unwrap();
        let b = k.seal("k", "w2", b"same").unwrap();
        let c = k.seal("k", "w1", b"same").unwrap();
        // Assert
        assert_ne!(a[a.len() - 20..], b[b.len() - 20..]);
        assert_eq!(a, c);
    }

    #[test]
    fn hides_content_identity_when_ids_are_keyed() {
        // Arrange
        let k = keys();
        // Act
        let id = k.content_id(b"known file");
        // Assert
        assert_ne!(
            id,
            crate::encoding::hex::encode(&crate::crypto::sha256(b"known file"))
        );
        assert_eq!(id.len(), 64);
        assert_eq!(id, k.content_id(b"known file"));
    }

    #[test]
    fn derives_same_key_when_passphrase_and_salt_match() {
        // Arrange / Act
        let a = EncryptionKey::from_passphrase(b"correct horse", b"bucket-salt", 1000).unwrap();
        let b = EncryptionKey::from_passphrase(b"correct horse", b"bucket-salt", 1000).unwrap();
        let c = EncryptionKey::from_passphrase(b"correct horse", b"other-salt", 1000).unwrap();
        // Assert
        assert_eq!(a, b);
        assert_ne!(a, c);
        assert!(EncryptionKey::from_passphrase(b"", b"s", 1000).is_err());
        assert!(!format!("{a:?}").contains("7"));
    }
}
