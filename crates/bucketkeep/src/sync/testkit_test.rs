//! Builders for sync tests.

use crate::crypto::sha256;
use crate::encoding::hex;
use crate::time::{Civil, Timestamp};

use super::{ClientId, Commit, Hlc, Kind, LogicalPath, RevId, Revision};

const BASE_MS: u64 = 1_700_000_000_000;

/// ms of a UTC civil time.
pub(crate) fn at(year: i64, month: u32, day: u32, hour: u32, minute: u32, second: u32) -> u64 {
    Timestamp::from_civil(Civil {
        year,
        month,
        day,
        hour,
        minute,
        second,
        millis: 0,
    })
    .unwrap()
    .as_ms()
}

fn client(id: &str) -> ClientId {
    ClientId::new(id).unwrap()
}

fn path(p: &str) -> LogicalPath {
    LogicalPath::new(p).unwrap()
}

fn base(id: &str, tick: u64, p: &str, kind: Kind, parents: &[&Revision]) -> Revision {
    let c = client(id);
    let hlc = Hlc {
        physical_ms: BASE_MS + tick,
        logical: 0,
    };
    Revision {
        rev: RevId::new(hlc, &c, tick),
        path: path(p),
        parents: parents.iter().map(|r| r.rev.clone()).collect(),
        kind,
        size: 0,
        chunks: Vec::new(),
        inline: None,
        content_hash: None,
        mtime_ms: BASE_MS + tick,
        mode: None,
        target: None,
        meta: Vec::new(),
        moved_from: None,
        client: c,
        hlc,
    }
}

/// A file revision at clock tick `tick` with inline content.
pub(crate) fn file(
    id: &str,
    tick: u64,
    p: &str,
    content: &[u8],
    parents: &[&Revision],
) -> Revision {
    let mut r = base(id, tick, p, Kind::File, parents);
    r.size = content.len() as u64;
    r.inline = Some(content.to_vec());
    r.content_hash = Some(hex::encode(&sha256(content)));
    r
}

/// A tombstone at clock tick `tick`.
pub(crate) fn tomb(id: &str, tick: u64, p: &str, parents: &[&Revision]) -> Revision {
    base(id, tick, p, Kind::Tombstone, parents)
}

/// A commit holding `revisions`.
pub(crate) fn commit(id: &str, seq: u64, revisions: Vec<Revision>) -> Commit {
    let hlc = revisions.iter().map(|r| r.hlc).max().unwrap_or(Hlc::ZERO);
    Commit {
        client: client(id),
        seq,
        hlc,
        revisions,
    }
}
