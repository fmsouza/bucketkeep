//! RFC 3986 percent-encoding, in the exact form AWS SigV4 requires: every byte except the
//! unreserved set `A-Z a-z 0-9 - _ . ~` is encoded as `%XX` (uppercase), and `/` is kept or
//! encoded depending on whether the text is a path or a query component.

use crate::{Error, Result};

fn is_unreserved(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~')
}

/// Percent-encode `text`; `/` is kept when `keep_slash` (paths) and encoded otherwise.
pub fn encode(text: &str, keep_slash: bool) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut out = String::with_capacity(text.len());
    for &b in text.as_bytes() {
        if is_unreserved(b) || (keep_slash && b == b'/') {
            out.push(char::from(b));
        } else {
            out.push('%');
            out.push(char::from(HEX[usize::from(b >> 4)]));
            out.push(char::from(HEX[usize::from(b & 0x0f)]));
        }
    }
    out
}

/// Decode `%XX` escapes; the result must be UTF-8. `+` is literal (S3 does not use form encoding).
pub fn decode(text: &str) -> Result<String> {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while let Some(&b) = bytes.get(i) {
        if b == b'%' {
            let hex = bytes
                .get(i + 1..i + 3)
                .and_then(|h| std::str::from_utf8(h).ok())
                .and_then(|h| u8::from_str_radix(h, 16).ok())
                .ok_or_else(|| {
                    Error::parse("percent-encoding", format!("bad escape at byte {i}"))
                })?;
            out.push(hex);
            i += 3;
        } else {
            out.push(b);
            i += 1;
        }
    }
    String::from_utf8(out).map_err(|_| Error::parse("percent-encoding", "not utf-8"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keeps_unreserved_when_encoding() {
        // Arrange / Act
        let text = encode("AZaz09-_.~", false);
        // Assert
        assert_eq!(text, "AZaz09-_.~");
    }

    #[test]
    fn encodes_reserved_and_unicode_when_encoding_component() {
        // Arrange / Act
        let text = encode("a b+c/d=é*", false);
        // Assert
        assert_eq!(text, "a%20b%2Bc%2Fd%3D%C3%A9%2A");
    }

    #[test]
    fn keeps_slash_when_encoding_path() {
        // Arrange / Act
        let text = encode("photos/2026 trip/a+b.jpg", true);
        // Assert
        assert_eq!(text, "photos/2026%20trip/a%2Bb.jpg");
    }

    #[test]
    fn round_trips_when_decoding_encoded_text() {
        // Arrange
        let original = "ünï cödé/+%&=?#";
        // Act
        let decoded = decode(&encode(original, false)).unwrap();
        // Assert
        assert_eq!(decoded, original);
    }

    #[test]
    fn rejects_input_when_escape_is_truncated_or_not_utf8() {
        // Arrange / Act / Assert
        assert!(decode("%4").is_err());
        assert!(decode("%zz").is_err());
        assert!(decode("%ff").is_err());
    }
}
