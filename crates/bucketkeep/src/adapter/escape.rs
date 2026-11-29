//! Reversible file names for keys a host filesystem cannot store.
//!
//! S3 keys may hold characters Windows forbids in file names (`<>:"|?*`, control characters),
//! end in a dot or a space, or spell a device name (`CON`, `NUL.txt`, `COM1`). A folder written
//! on one system must be readable on another, so [`DirBackend`](super::DirBackend) escapes
//! those names the same way on every platform, with a `%XX` (uppercase hex) escape:
//!
//! - each forbidden character becomes its escape (`d<e>` is stored as `d%3Ce%3E`);
//! - a trailing `.` or space becomes `%2E` or `%20` (only the last character of a segment);
//! - the first letter of a device name becomes its escape (`con` is stored as `%63on`);
//! - a `%` that would read back as one of the escapes above becomes `%25`, so no key and no
//!   escaped key can share a file name. Every other `%` (as in `a%20b`) is left alone, which
//!   keeps URL-encoded keys byte for byte.
//!
//! Everything else is untouched: a key with none of these keeps its name exactly.

use crate::fs::windows_device_name;

/// Bytes Windows forbids in a file name: escaped wherever they stand in a segment.
fn forbidden(byte: u8) -> bool {
    matches!(
        byte,
        0x01..=0x1F | b'<' | b'>' | b':' | b'"' | b'|' | b'?' | b'*'
    )
}

/// Whether `%XX` for this byte is an escape wherever it stands in a segment.
fn always_escaped(byte: u8) -> bool {
    forbidden(byte) || byte == b'%'
}

/// Whether `%XX` for this byte is an escape when it is the last three characters of a segment.
fn escaped_at_end(byte: u8) -> bool {
    matches!(byte, b' ' | b'.')
}

fn hex_value(c: char) -> Option<u8> {
    match c {
        '0'..='9' => Some(c as u8 - b'0'),
        'A'..='F' => Some(c as u8 - b'A' + 10),
        _ => None,
    }
}

/// The byte two uppercase hex digits spell.
fn pair(hi: Option<&char>, lo: Option<&char>) -> Option<u8> {
    Some(hex_value(*hi?)? << 4 | hex_value(*lo?)?)
}

fn push_escape(out: &mut String, byte: u8) {
    out.push_str(&format!("%{byte:02X}"));
}

/// The file name that stores the key segment `seg`.
pub(super) fn escape_segment(seg: &str) -> String {
    let chars: Vec<char> = seg.chars().collect();
    let mut out = String::with_capacity(seg.len());
    for (i, &c) in chars.iter().enumerate() {
        let last = i + 1 == chars.len();
        if c.is_ascii() && (forbidden(c as u8) || (last && escaped_at_end(c as u8))) {
            push_escape(&mut out, c as u8);
        } else if c == '%' {
            let reads_as_escape = pair(chars.get(i + 1), chars.get(i + 2))
                .is_some_and(|b| always_escaped(b) || (i + 3 == chars.len() && escaped_at_end(b)));
            out.push_str(if reads_as_escape { "%25" } else { "%" });
        } else {
            out.push(c);
        }
    }
    if windows_device_name(seg) {
        // Device names start with an ASCII letter, which no other rule has touched.
        let mut head = String::new();
        push_escape(&mut head, chars[0] as u8);
        out.replace_range(0..1, &head);
    }
    if out.starts_with('%') && !out.starts_with("%25") && unescape_segment(&out) != seg {
        // A literal `%63on`, which would otherwise read back as the device name `con`.
        out.replace_range(0..1, "%25");
    }
    out
}

/// The key segment that the file name `name` stands for.
pub(super) fn unescape_segment(name: &str) -> String {
    let chars: Vec<char> = name.chars().collect();
    // A device name keeps its first letter escaped: `%63on` is `con`, but only when the
    // result is a device name, so a literal `%63` elsewhere is never rewritten.
    if let Some(letter) = pair(chars.get(1), chars.get(2))
        .filter(|b| chars.first() == Some(&'%') && b.is_ascii_alphabetic())
    {
        let mut head = vec![letter as char];
        head.extend_from_slice(&chars[3..]);
        let decoded = decode(&head);
        if windows_device_name(&decoded) {
            return decoded;
        }
    }
    decode(&chars)
}

fn decode(chars: &[char]) -> String {
    let mut out = String::with_capacity(chars.len());
    let mut i = 0;
    while i < chars.len() {
        if chars[i] == '%'
            && let Some(byte) = pair(chars.get(i + 1), chars.get(i + 2))
            && (always_escaped(byte) || (i + 3 == chars.len() && escaped_at_end(byte)))
        {
            out.push(byte as char);
            i += 3;
        } else {
            out.push(chars[i]);
            i += 1;
        }
    }
    out
}

#[cfg(test)]
#[path = "escape_test.rs"]
mod tests;
