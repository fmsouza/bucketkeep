//! MD5 (RFC 1321), from RustCrypto's `md-5`. Only for S3's `Content-MD5` header, never for
//! security.

use md5::Digest;

/// MD5 of `data`.
pub fn md5(data: &[u8]) -> [u8; 16] {
    md5::Md5::digest(data).into()
}

/// MD5 over data that arrives in pieces (for files too large to hold in memory).
#[derive(Debug, Clone, Default)]
pub struct Md5Hasher(md5::Md5);

impl Md5Hasher {
    /// A hasher that has seen nothing.
    pub fn new() -> Self {
        Self::default()
    }

    /// Feed `data`.
    pub fn update(&mut self, data: &[u8]) {
        md5::Digest::update(&mut self.0, data);
    }

    /// The digest of everything fed so far.
    pub fn finish(self) -> [u8; 16] {
        self.0.finalize().into()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crypto::hex;

    #[test]
    fn matches_one_shot_digest_when_data_arrives_in_pieces() {
        // Arrange
        let mut h = Md5Hasher::new();
        // Act
        h.update(b"message ");
        h.update(b"digest");
        // Assert
        assert_eq!(h.finish(), md5(b"message digest"));
    }

    #[test]
    fn matches_rfc1321_suite_when_hashing_reference_inputs() {
        // Arrange
        let cases: [(&[u8], &str); 7] = [
            (b"", "d41d8cd98f00b204e9800998ecf8427e"),
            (b"a", "0cc175b9c0f1b6a831c399e269772661"),
            (b"abc", "900150983cd24fb0d6963f7d28e17f72"),
            (b"message digest", "f96b697d7cb7938d525a2f31aaf161d0"),
            (
                b"abcdefghijklmnopqrstuvwxyz",
                "c3fcd3d76192e4007dfb496cca67e13b",
            ),
            (
                b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789",
                "d174ab98d277d9f5a5611c2c9f419d9f",
            ),
            (
                b"12345678901234567890123456789012345678901234567890123456789012345678901234567890",
                "57edf4a22be3c955ac49da2e2107b67a",
            ),
        ];
        // Act / Assert
        for (input, expected) in cases {
            assert_eq!(hex(&md5(input)), expected);
        }
    }
}
