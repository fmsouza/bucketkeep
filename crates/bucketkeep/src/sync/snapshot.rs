//! Snapshots: the folded state plus every client's journal cursor, so new replicas start fast
//! and old journal entries can be deleted.

use std::collections::{BTreeMap, BTreeSet};

use crate::json::{self, Value};
use crate::{Error, Result};

use super::{ClientId, Hlc, RevId, Revision, State};

/// Which old revisions compaction keeps. The heads of every path are always kept.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Retention {
    /// Keep the newest N revisions of each path.
    pub keep_last: Option<usize>,
    /// Keep revisions written at or after this time (ms).
    pub keep_newer_than_ms: Option<u64>,
}

/// The folded state at one moment, with the journal cursors it covers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Snapshot {
    /// Writer.
    pub client: ClientId,
    /// Writer's clock.
    pub hlc: Hlc,
    /// Per client, the last journal seq folded in.
    pub cursors: BTreeMap<ClientId, u64>,
    /// Every revision kept.
    pub revisions: Vec<Revision>,
}

/// The state with old revisions dropped per `retention`.
pub fn retain(state: &State, retention: &Retention) -> State {
    if retention.keep_last.is_none() && retention.keep_newer_than_ms.is_none() {
        return state.clone();
    }
    let mut keep: BTreeSet<RevId> = BTreeSet::new();
    let paths: Vec<_> = state
        .revisions()
        .map(|r| r.path.clone())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    for path in paths {
        for h in state.heads(&path) {
            keep.insert(h.rev.clone());
        }
        for (i, r) in state.history(&path).into_iter().enumerate() {
            let recent = retention.keep_last.is_some_and(|n| i < n);
            let young = retention
                .keep_newer_than_ms
                .is_some_and(|t| r.hlc.physical_ms >= t);
            if recent || young {
                keep.insert(r.rev.clone());
            }
        }
    }
    let mut out = State::default();
    for r in state.revisions().filter(|r| keep.contains(&r.rev)) {
        out.insert(r.clone());
    }
    out
}

impl Snapshot {
    /// A snapshot of `state`.
    pub fn of(state: &State, cursors: BTreeMap<ClientId, u64>, hlc: Hlc, client: ClientId) -> Self {
        Self {
            client,
            hlc,
            cursors,
            revisions: state.revisions().cloned().collect(),
        }
    }

    /// The JSON stored in the bucket.
    pub fn to_json(&self) -> String {
        Value::object([
            ("v", Value::from(1u64)),
            ("client", Value::from(self.client.as_str())),
            ("hlc", Value::from(self.hlc.encode())),
            (
                "cursors",
                Value::object(
                    self.cursors
                        .iter()
                        .map(|(c, s)| (c.to_string(), Value::from(*s))),
                ),
            ),
            (
                "revisions",
                Value::Array(self.revisions.iter().map(Revision::to_value).collect()),
            ),
        ])
        .to_json()
    }

    /// Parse and validate a snapshot.
    pub fn from_json(text: &str) -> Result<Self> {
        let v = json::parse(text)?;
        let bad = |why: &str| Error::parse("snapshot", why.to_string());
        if v.get("v").and_then(Value::as_u64) != Some(1) {
            return Err(bad("unsupported version"));
        }
        let client = ClientId::new(
            v.get("client")
                .and_then(Value::as_str)
                .ok_or_else(|| bad("client"))?,
        )?;
        let hlc = Hlc::decode(
            v.get("hlc")
                .and_then(Value::as_str)
                .ok_or_else(|| bad("hlc"))?,
        )?;
        let mut cursors = BTreeMap::new();
        for (c, s) in v
            .get("cursors")
            .and_then(Value::as_object)
            .ok_or_else(|| bad("cursors"))?
        {
            cursors.insert(
                ClientId::new(c)?,
                s.as_u64()
                    .filter(|n| *n <= super::MAX_SEQ)
                    .ok_or_else(|| bad("cursor"))?,
            );
        }
        let revisions = v
            .get("revisions")
            .and_then(Value::as_array)
            .ok_or_else(|| bad("revisions"))?
            .iter()
            .map(Revision::from_value)
            .collect::<Result<_>>()?;
        Ok(Self {
            client,
            hlc,
            cursors,
            revisions,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sync::testkit::{commit, file};

    #[test]
    fn round_trips_when_serialized() {
        // Arrange
        let a = file("c1", 1, "p", b"1", &[]);
        let b = file("c2", 2, "q", b"2", &[]);
        let mut state = crate::sync::State::default();
        state.apply(&commit("c1", 1, vec![a]));
        state.apply(&commit("c2", 1, vec![b]));
        let snap = Snapshot::of(
            &state,
            [
                (ClientId::new("c1").unwrap(), 4),
                (ClientId::new("c2").unwrap(), 9),
            ]
            .into_iter()
            .collect(),
            Hlc {
                physical_ms: 5,
                logical: 0,
            },
            ClientId::new("c1").unwrap(),
        );
        // Act
        let back = Snapshot::from_json(&snap.to_json()).unwrap();
        // Assert
        assert_eq!(back, snap);
        assert_eq!(back.revisions.len(), 2);
    }

    #[test]
    fn rejects_snapshot_when_a_cursor_exceeds_sixteen_digits() {
        // Arrange
        let hlc = Hlc {
            physical_ms: 5,
            logical: 0,
        }
        .encode();
        let text = format!(
            r#"{{"v":1,"client":"x","hlc":"{hlc}","cursors":{{"x":18446744073709551615}},"revisions":[]}}"#
        );
        // Act
        let parsed = Snapshot::from_json(&text);
        // Assert
        assert!(parsed.is_err());
    }

    #[test]
    fn rejects_snapshot_when_json_is_hostile() {
        // Arrange
        let bad = [
            "",
            "{}",
            r#"{"v":1,"client":"c","hlc":"0000000000000000000","cursors":{"bad id":1},"revisions":[]}"#,
        ];
        // Act / Assert
        for b in bad {
            assert!(Snapshot::from_json(b).is_err(), "{b:?}");
        }
    }

    #[test]
    fn keeps_heads_when_retention_drops_old_revisions() {
        // Arrange
        let a = file("c1", 1, "p", b"1", &[]);
        let b = file("c1", 2, "p", b"2", &[&a]);
        let c = file("c1", 3, "p", b"3", &[&b]);
        let lone = file("c1", 4, "q", b"q", &[]);
        let mut state = crate::sync::State::default();
        state.apply(&commit("c1", 1, vec![a, b, c.clone(), lone.clone()]));
        // Act
        let kept = retain(
            &state,
            &Retention {
                keep_last: Some(1),
                keep_newer_than_ms: None,
            },
        );
        // Assert
        let p = crate::sync::LogicalPath::new("p").unwrap();
        assert_eq!(kept.history(&p).len(), 1);
        assert_eq!(kept.current(&p).map(|r| &r.rev), Some(&c.rev));
        assert_eq!(kept.history(&lone.path).len(), 1);
    }

    #[test]
    fn keeps_recent_revisions_when_retention_is_by_age() {
        // Arrange
        let a = file("c1", 1, "p", b"1", &[]);
        let b = file("c1", 50, "p", b"2", &[&a]);
        let c = file("c1", 100, "p", b"3", &[&b]);
        let mut state = crate::sync::State::default();
        state.apply(&commit("c1", 1, vec![a, b, c]));
        // Act
        let kept = retain(
            &state,
            &Retention {
                keep_last: None,
                keep_newer_than_ms: Some(1_700_000_000_040),
            },
        );
        // Assert
        let p = crate::sync::LogicalPath::new("p").unwrap();
        assert_eq!(kept.history(&p).len(), 2);
    }
}
