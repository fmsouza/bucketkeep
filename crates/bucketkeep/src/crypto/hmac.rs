//! HMAC-SHA256 (RFC 2104), tested with RFC 4231.

use super::sha256::{Sha256, sha256};

/// Keyed HMAC-SHA256 state, reusable for many messages under one key.
#[derive(Clone, Debug)]
pub struct HmacSha256 {
    inner: Sha256,
    outer: Sha256,
}

impl HmacSha256 {
    /// Prepare HMAC under `key`.
    pub fn new(key: &[u8]) -> Self {
        let mut block = [0u8; 64];
        if key.len() > 64 {
            block[..32].copy_from_slice(&sha256(key));
        } else {
            block[..key.len()].copy_from_slice(key);
        }
        let mut ipad = [0x36u8; 64];
        let mut opad = [0x5cu8; 64];
        for i in 0..64 {
            ipad[i] ^= block[i];
            opad[i] ^= block[i];
        }
        let mut inner = Sha256::new();
        inner.update(&ipad);
        let mut outer = Sha256::new();
        outer.update(&opad);
        block.fill(0);
        Self { inner, outer }
    }

    /// Absorb message bytes.
    pub fn update(&mut self, data: &[u8]) {
        self.inner.update(data);
    }

    /// Finish and return the tag.
    pub fn finalize(self) -> [u8; 32] {
        let inner = self.inner.finalize();
        let mut outer = self.outer;
        outer.update(&inner);
        outer.finalize()
    }
}

/// One-shot HMAC-SHA256.
pub fn hmac_sha256(key: &[u8], data: &[u8]) -> [u8; 32] {
    let mut m = HmacSha256::new(key);
    m.update(data);
    m.finalize()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crypto::{hex, unhex};

    fn assert_hmac(key: &[u8], data: &[u8], expected: &str) {
        assert_eq!(hex(&hmac_sha256(key, data)), expected);
    }

    #[test]
    fn matches_rfc4231_case1_when_key_is_twenty_bytes() {
        // Arrange
        let key = [0x0b; 20];
        // Act / Assert
        assert_hmac(
            &key,
            b"Hi There",
            "b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7",
        );
    }

    #[test]
    fn matches_rfc4231_case2_when_key_is_shorter_than_digest() {
        // Arrange
        let data = b"what do ya want for nothing?";
        // Act / Assert
        assert_hmac(
            b"Jefe",
            data,
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843",
        );
    }

    #[test]
    fn matches_rfc4231_case3_when_data_is_fifty_bytes() {
        // Arrange
        let (key, data) = ([0xaa; 20], [0xdd; 50]);
        // Act / Assert
        assert_hmac(
            &key,
            &data,
            "773ea91e36800e46854db8ebd09181a72959098b3ef8c122d9635514ced565fe",
        );
    }

    #[test]
    fn matches_rfc4231_case4_when_key_is_twenty_five_bytes() {
        // Arrange
        let key = unhex("0102030405060708090a0b0c0d0e0f10111213141516171819");
        // Act / Assert
        assert_hmac(
            &key,
            &[0xcd; 50],
            "82558a389a443c0ea4cc819899f2083a85f0faa3e578f8077a2e3ff46729665b",
        );
    }

    #[test]
    fn matches_rfc4231_case6_when_key_is_longer_than_a_block() {
        // Arrange
        let data = b"Test Using Larger Than Block-Size Key - Hash Key First";
        // Act / Assert
        assert_hmac(
            &[0xaa; 131],
            data,
            "60e431591ee0b67f0d8a26aacbf5b77f8e0bc6213728c5140546040f0ee37f54",
        );
    }

    #[test]
    fn matches_rfc4231_case7_when_key_and_data_exceed_a_block() {
        // Arrange
        let data = b"This is a test using a larger than block-size key and a larger than block-size data. The key needs to be hashed before being used by the HMAC algorithm.";
        // Act / Assert
        assert_hmac(
            &[0xaa; 131],
            data,
            "9b09ffa71b942fcb27635fbcd5b0e944bfdc63644f0713938a7f51535c3a35e2",
        );
    }
}
