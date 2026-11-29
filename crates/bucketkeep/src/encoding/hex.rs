//! Lowercase hexadecimal.

use crate::{Error, Result};

const DIGITS: &[u8; 16] = b"0123456789abcdef";

/// Lowercase hex of `bytes`.
pub fn encode(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        out.push(char::from(DIGITS[usize::from(b >> 4)]));
        out.push(char::from(DIGITS[usize::from(b & 0x0f)]));
    }
    out
}

fn nibble(c: u8) -> Option<u8> {
    match c {
        b'0'..=b'9' => Some(c - b'0'),
        b'a'..=b'f' => Some(c - b'a' + 10),
        b'A'..=b'F' => Some(c - b'A' + 10),
        _ => None,
    }
}

/// Decode hex (either case).
pub fn decode(text: &str) -> Result<Vec<u8>> {
    let bytes = text.as_bytes();
    if !bytes.len().is_multiple_of(2) {
        return Err(Error::parse("hex", "odd length"));
    }
    bytes
        .chunks_exact(2)
        .map(|pair| match (nibble(pair[0]), nibble(pair[1])) {
            (Some(h), Some(l)) => Ok((h << 4) | l),
            _ => Err(Error::parse("hex", "not a hex digit")),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encodes_lowercase_when_bytes_span_full_range() {
        // Arrange / Act
        let text = encode(&[0x00, 0x0f, 0xa0, 0xff]);
        // Assert
        assert_eq!(text, "000fa0ff");
    }

    #[test]
    fn decodes_any_case_when_input_is_valid() {
        // Arrange / Act
        let bytes = decode("00Fa0f").unwrap();
        // Assert
        assert_eq!(bytes, vec![0x00, 0xfa, 0x0f]);
    }

    #[test]
    fn rejects_input_when_length_is_odd_or_char_is_not_hex() {
        // Arrange / Act / Assert
        assert!(decode("abc").is_err());
        assert!(decode("zz").is_err());
        assert!(decode("é0").is_err());
    }
}
