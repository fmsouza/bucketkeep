//! Client and revision identifiers.

use std::fmt;

use crate::s3::valid_client_id;
use crate::{Error, Result};

use super::Hlc;

/// A replica's identity: 1-64 of `A-Z a-z 0-9 _ -`. It names the replica's journal folder.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ClientId(String);

impl ClientId {
    /// Validate a client id.
    pub fn new(id: &str) -> Result<Self> {
        if valid_client_id(id) {
            Ok(Self(id.to_string()))
        } else {
            Err(Error::invalid(
                "client id",
                format!("`{id}`: must be 1-64 characters of A-Z a-z 0-9 _ -"),
            ))
        }
    }

    /// The id.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ClientId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Revision numbers at or above this belong to imported history (see `Replica::import`): the
/// number is derived from the entry, not counted, and must not move a replica's own counter.
pub(super) const IMPORTED_REV_BASE: u64 = 1 << 52;

/// A revision id, `<hlc>-<client>-<n>`: unique without randomness, because each client numbers
/// its own revisions.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RevId(String);

impl RevId {
    /// The id of `client`'s `n`th revision, written at `hlc`.
    pub fn new(hlc: Hlc, client: &ClientId, n: u64) -> Self {
        Self(format!("{}-{}-{n}", hlc.encode(), client.as_str()))
    }

    /// Validate a revision id.
    pub fn parse(text: &str) -> Result<Self> {
        let id = Self(text.to_string());
        id.parts()?;
        Ok(id)
    }

    /// Split into clock, client and number.
    pub fn parts(&self) -> Result<(Hlc, ClientId, u64)> {
        let bad = || Error::parse("revision id", format!("`{}`", self.0));
        let (hlc, rest) = (
            self.0.get(..19).ok_or_else(bad)?,
            self.0.get(19..).ok_or_else(bad)?,
        );
        let rest = rest.strip_prefix('-').ok_or_else(bad)?;
        let (client, n) = rest.rsplit_once('-').ok_or_else(bad)?;
        if n.is_empty() || !n.bytes().all(|b| b.is_ascii_digit()) {
            return Err(bad());
        }
        Ok((
            Hlc::decode(hlc)?,
            ClientId::new(client).map_err(|_| bad())?,
            n.parse()
                .ok()
                .filter(|n| *n <= super::MAX_SEQ)
                .ok_or_else(bad)?,
        ))
    }

    /// The id.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for RevId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sync::Hlc;

    #[test]
    fn rejects_client_id_when_it_could_escape_a_key_segment() {
        // Arrange
        let bad = ["", "a/b", "a.b", "..", "sp ace", &"x".repeat(65)];
        // Act / Assert
        for b in bad {
            assert!(ClientId::new(b).is_err(), "{b:?}");
        }
        assert_eq!(ClientId::new("phone_1-A").unwrap().as_str(), "phone_1-A");
    }

    #[test]
    fn rejects_revision_id_when_counter_exceeds_sixteen_digits() {
        // Arrange
        let hlc = Hlc {
            physical_ms: 1_700_000_000_000,
            logical: 0,
        }
        .encode();
        // Act
        let too_big = RevId::parse(&format!("{hlc}-c-18446744073709551615"));
        let largest = RevId::parse(&format!("{hlc}-c-9999999999999999"));
        // Assert
        assert!(too_big.is_err());
        assert!(largest.is_ok());
    }

    #[test]
    fn round_trips_revision_id_when_parsed() {
        // Arrange
        let hlc = Hlc {
            physical_ms: 1_700_000_000_000,
            logical: 2,
        };
        let client = ClientId::new("c-1").unwrap();
        // Act
        let rev = RevId::new(hlc, &client, 7);
        let (h, c, n) = rev.parts().unwrap();
        // Assert
        assert_eq!(rev.as_str(), format!("{}-c-1-7", hlc.encode()));
        assert_eq!((h, c.as_str(), n), (hlc, "c-1", 7));
    }

    #[test]
    fn rejects_revision_id_when_malformed() {
        // Arrange
        let bad = [
            "",
            "nohlc-c-1",
            "0000000000000000000-c",
            "0000000000000000000--1",
            "0000000000000000000-c-x",
        ];
        // Act / Assert
        for b in bad {
            assert!(RevId::parse(b).is_err(), "{b:?}");
        }
    }
}
