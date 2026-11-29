//! Hybrid logical clocks: wall time that never runs backwards, with a counter for ties.

use std::fmt;

use crate::{Error, Result};

/// Largest logical counter (six base-36 digits); one more carries into the physical part.
pub const MAX_LOGICAL: u32 = 2_176_782_335;
/// How far ahead of the server's clock an observed HLC may be before it is ignored: 24 h.
pub const MAX_FUTURE_MS: u64 = 86_400_000;

const DIGITS: &[u8; 36] = b"0123456789abcdefghijklmnopqrstuvwxyz";

/// A hybrid logical clock reading. Ordered by physical time, then the counter.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct Hlc {
    /// Milliseconds since the Unix epoch.
    pub physical_ms: u64,
    /// Tie-breaking counter within one millisecond.
    pub logical: u32,
}

fn push_base36(out: &mut String, mut v: u64, width: usize) {
    let mut buf = vec![b'0'; width];
    for slot in buf.iter_mut().rev() {
        *slot = DIGITS[(v % 36) as usize];
        v /= 36;
    }
    out.push_str(&String::from_utf8_lossy(&buf));
}

fn parse_base36(text: &str) -> Option<u64> {
    let mut v: u128 = 0;
    for b in text.bytes() {
        let d = match b {
            b'0'..=b'9' => b - b'0',
            b'a'..=b'z' => b - b'a' + 10,
            _ => return None,
        };
        v = v * 36 + u128::from(d);
    }
    u64::try_from(v).ok()
}

impl Hlc {
    /// The zero reading.
    pub const ZERO: Self = Self {
        physical_ms: 0,
        logical: 0,
    };

    fn bump(self) -> Self {
        if self.logical >= MAX_LOGICAL {
            Self {
                physical_ms: self.physical_ms.saturating_add(1),
                logical: 0,
            }
        } else {
            Self {
                physical_ms: self.physical_ms,
                logical: self.logical + 1,
            }
        }
    }

    /// The next reading after this one, at wall time `now_ms`.
    #[must_use]
    pub fn tick(self, now_ms: u64) -> Self {
        if now_ms > self.physical_ms {
            Self {
                physical_ms: now_ms,
                logical: 0,
            }
        } else {
            self.bump()
        }
    }

    /// The next reading after both this one and `other` (a clock seen elsewhere).
    #[must_use]
    pub fn observe(self, other: Self, now_ms: u64) -> Self {
        self.max(other).tick(now_ms)
    }

    /// Whether this reading is more than [`MAX_FUTURE_MS`] ahead of `server_ms`.
    pub fn is_too_far_ahead_of(self, server_ms: u64) -> bool {
        self.physical_ms > server_ms.saturating_add(MAX_FUTURE_MS)
    }

    /// 19 characters: 13 base-36 digits of physical time, 6 of the counter. Lexicographic
    /// order of the text is the order of the clocks.
    pub fn encode(self) -> String {
        let mut out = String::with_capacity(19);
        push_base36(&mut out, self.physical_ms, 13);
        push_base36(&mut out, u64::from(self.logical), 6);
        out
    }

    /// Parse [`Hlc::encode`] output.
    pub fn decode(text: &str) -> Result<Self> {
        let bad = || {
            Error::parse(
                "hlc",
                format!("`{text}` is not 19 lowercase base-36 digits"),
            )
        };
        if text.len() != 19 || !text.is_ascii() {
            return Err(bad());
        }
        let physical_ms = parse_base36(&text[..13]).ok_or_else(bad)?;
        let logical = parse_base36(&text[13..])
            .and_then(|l| u32::try_from(l).ok())
            .filter(|l| *l <= MAX_LOGICAL)
            .ok_or_else(bad)?;
        Ok(Self {
            physical_ms,
            logical,
        })
    }
}

impl fmt::Display for Hlc {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.encode())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stays_monotonic_when_wall_clock_goes_backwards() {
        // Arrange
        let mut h = Hlc::ZERO;
        // Act
        let a = h.tick(1_000);
        h = a;
        let b = h.tick(500);
        h = b;
        let c = h.tick(500);
        // Assert
        assert!(a < b && b < c);
        assert_eq!(
            b,
            Hlc {
                physical_ms: 1_000,
                logical: 1
            }
        );
        assert_eq!(
            c,
            Hlc {
                physical_ms: 1_000,
                logical: 2
            }
        );
    }

    #[test]
    fn resets_logical_when_wall_clock_advances() {
        // Arrange
        let h = Hlc {
            physical_ms: 1_000,
            logical: 9,
        };
        // Act
        let next = h.tick(2_000);
        // Assert
        assert_eq!(
            next,
            Hlc {
                physical_ms: 2_000,
                logical: 0
            }
        );
    }

    #[test]
    fn moves_past_remote_when_observing_a_later_clock() {
        // Arrange
        let local = Hlc {
            physical_ms: 1_000,
            logical: 0,
        };
        let remote = Hlc {
            physical_ms: 5_000,
            logical: 3,
        };
        // Act
        let merged = local.observe(remote, 2_000);
        // Assert
        assert!(merged > remote);
        assert_eq!(
            merged,
            Hlc {
                physical_ms: 5_000,
                logical: 4
            }
        );
    }

    #[test]
    fn sorts_like_numbers_when_encoded() {
        // Arrange
        let mut g = crate::rand::SplitMix64::new(42);
        let mut pairs = Vec::new();
        for _ in 0..10_000 {
            let a = Hlc {
                physical_ms: g.next_u64() >> (g.next_u64() % 64),
                logical: (g.next_u64() % 3_000) as u32,
            };
            let b = Hlc {
                physical_ms: g.next_u64() >> (g.next_u64() % 64),
                logical: (g.next_u64() % 3_000) as u32,
            };
            pairs.push((a, b));
        }
        // Act / Assert
        for (a, b) in pairs {
            assert_eq!(a.cmp(&b), a.encode().cmp(&b.encode()), "{a:?} {b:?}");
        }
    }

    #[test]
    fn round_trips_when_encoded_then_decoded() {
        // Arrange
        let h = Hlc {
            physical_ms: u64::MAX,
            logical: MAX_LOGICAL,
        };
        // Act
        let text = h.encode();
        // Assert
        assert_eq!(text.len(), 19);
        assert_eq!(Hlc::decode(&text).unwrap(), h);
    }

    #[test]
    fn rejects_text_when_it_is_not_an_hlc() {
        // Arrange
        let bad = [
            "",
            "zz",
            "0000000000000000000!",
            "000000000000A000000",
            "0000000000000000000x",
        ];
        // Act / Assert
        for b in bad {
            assert!(Hlc::decode(b).is_err(), "{b:?}");
        }
    }

    #[test]
    fn carries_into_physical_when_logical_overflows() {
        // Arrange
        let h = Hlc {
            physical_ms: 10,
            logical: MAX_LOGICAL,
        };
        // Act
        let next = h.tick(0);
        // Assert
        assert_eq!(
            next,
            Hlc {
                physical_ms: 11,
                logical: 0
            }
        );
    }

    #[test]
    fn flags_clock_when_it_is_more_than_a_day_ahead_of_server() {
        // Arrange
        let server = 1_000_000_000_000;
        let near = Hlc {
            physical_ms: server + MAX_FUTURE_MS,
            logical: 0,
        };
        let far = Hlc {
            physical_ms: server + MAX_FUTURE_MS + 1,
            logical: 0,
        };
        // Act / Assert
        assert!(!near.is_too_far_ahead_of(server));
        assert!(far.is_too_far_ahead_of(server));
    }
}
