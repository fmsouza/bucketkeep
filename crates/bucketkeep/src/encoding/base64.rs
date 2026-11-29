//! Base64 (RFC 4648 §4) with padding, and base64url (§5) without padding.

use crate::{Error, Result};

const STD: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
const URL: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

fn encode_with(bytes: &[u8], alphabet: &[u8; 64], pad: bool) -> String {
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let b = [
            chunk[0],
            *chunk.get(1).unwrap_or(&0),
            *chunk.get(2).unwrap_or(&0),
        ];
        let n = (u32::from(b[0]) << 16) | (u32::from(b[1]) << 8) | u32::from(b[2]);
        let emit = chunk.len() + 1;
        for i in 0..4 {
            if i < emit {
                let idx = ((n >> (18 - 6 * i)) & 0x3f) as usize;
                out.push(char::from(alphabet[idx]));
            } else if pad {
                out.push('=');
            }
        }
    }
    out
}

fn decode_with(text: &str, alphabet: &[u8; 64], padded: bool) -> Result<Vec<u8>> {
    let err = |why: &str| Error::parse("base64", why.to_string());
    let bytes = text.as_bytes();
    let body = if padded {
        if !bytes.len().is_multiple_of(4) {
            return Err(err("length is not a multiple of 4"));
        }
        let pad = bytes.iter().rev().take_while(|&&c| c == b'=').count();
        if pad > 2 {
            return Err(err("too much padding"));
        }
        &bytes[..bytes.len() - pad]
    } else {
        if bytes.len() % 4 == 1 {
            return Err(err("impossible length"));
        }
        bytes
    };
    let mut lookup = [0xffu8; 256];
    for (i, &c) in alphabet.iter().enumerate() {
        lookup[usize::from(c)] = i as u8;
    }
    let mut out = Vec::with_capacity(body.len() * 3 / 4);
    for chunk in body.chunks(4) {
        if chunk.len() == 1 {
            return Err(err("dangling character"));
        }
        let mut n = 0u32;
        for (i, &c) in chunk.iter().enumerate() {
            let v = lookup[usize::from(c)];
            if v == 0xff {
                return Err(err("character outside the alphabet"));
            }
            n |= u32::from(v) << (18 - 6 * i);
        }
        let produced = chunk.len() - 1;
        let unused_bits = n & ((1u32 << (24 - 8 * produced)) - 1);
        if unused_bits != 0 {
            return Err(err("non-zero trailing bits"));
        }
        for i in 0..produced {
            out.push((n >> (16 - 8 * i)) as u8);
        }
    }
    Ok(out)
}

/// Standard base64 with `=` padding.
pub fn encode(bytes: &[u8]) -> String {
    encode_with(bytes, STD, true)
}

/// Decode standard, padded base64. Strict: no whitespace, canonical padding and trailing bits.
pub fn decode(text: &str) -> Result<Vec<u8>> {
    decode_with(text, STD, true)
}

/// base64url without padding.
pub fn encode_url(bytes: &[u8]) -> String {
    encode_with(bytes, URL, false)
}

/// Decode base64url without padding.
pub fn decode_url(text: &str) -> Result<Vec<u8>> {
    decode_with(text, URL, false)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_rfc4648_vectors_when_encoding() {
        // Arrange
        let cases = [
            ("", ""),
            ("f", "Zg=="),
            ("fo", "Zm8="),
            ("foo", "Zm9v"),
            ("foob", "Zm9vYg=="),
            ("fooba", "Zm9vYmE="),
            ("foobar", "Zm9vYmFy"),
        ];
        // Act / Assert
        for (plain, encoded) in cases {
            assert_eq!(encode(plain.as_bytes()), encoded);
            assert_eq!(decode(encoded).unwrap(), plain.as_bytes());
        }
    }

    #[test]
    fn uses_url_alphabet_without_padding_when_encoding_url() {
        // Arrange
        let bytes = [0xfb, 0xff, 0xbf, 0x01];
        // Act
        let text = encode_url(&bytes);
        // Assert
        assert_eq!(text, "-_-_AQ");
        assert_eq!(decode_url(&text).unwrap(), bytes);
    }

    #[test]
    fn rejects_input_when_padding_or_alphabet_is_wrong() {
        // Arrange / Act / Assert
        assert!(decode("Zg=").is_err());
        assert!(decode("Zg").is_err());
        assert!(decode("Z===").is_err());
        assert!(decode("Zm9v!A==").is_err());
        assert!(decode("Zh==").is_err(), "non-zero trailing bits");
        assert!(decode("Zg==Zg==").is_err(), "padding in the middle");
    }
}
