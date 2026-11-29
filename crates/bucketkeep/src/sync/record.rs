//! Revision records and commits, and their JSON form on the bucket.

use crate::encoding::base64;
use crate::json::{self, Value};
use crate::{Error, Result};

use super::{ClientId, Hlc, LogicalPath, RevId};

/// Most revisions one commit may carry.
pub const MAX_REVISIONS_PER_COMMIT: usize = 10_000;
/// Version of the journal record format.
pub const RECORD_FORMAT: u64 = 1;
/// The largest journal sequence or revision counter accepted from the bucket (journal keys hold
/// 16 digits), so arithmetic on values read from the bucket cannot overflow.
pub const MAX_SEQ: u64 = 9_999_999_999_999_999;

/// What a revision says about its path.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Kind {
    /// A file with content.
    File,
    /// A directory (exists even when empty).
    Dir,
    /// A symbolic link.
    Symlink,
    /// The path was deleted.
    Tombstone,
}

impl Kind {
    /// The JSON name.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::File => "file",
            Self::Dir => "dir",
            Self::Symlink => "symlink",
            Self::Tombstone => "tombstone",
        }
    }

    pub(crate) fn parse(s: &str) -> Result<Self> {
        Ok(match s {
            "file" => Self::File,
            "dir" => Self::Dir,
            "symlink" => Self::Symlink,
            "tombstone" => Self::Tombstone,
            other => return Err(Error::parse("revision", format!("unknown kind `{other}`"))),
        })
    }
}

/// One version of one path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Revision {
    /// Id.
    pub rev: RevId,
    /// Path.
    pub path: LogicalPath,
    /// The heads the writer had seen for this path (several for a merge).
    pub parents: Vec<RevId>,
    /// What the path is.
    pub kind: Kind,
    /// Content size in bytes.
    pub size: u64,
    /// Blob hashes of the content's chunks, in order.
    pub chunks: Vec<String>,
    /// Content carried in the record itself (small files).
    pub inline: Option<Vec<u8>>,
    /// Hex SHA-256 of the whole content (keyed hash when encrypted).
    pub content_hash: Option<String>,
    /// Modification time, ms since the epoch.
    pub mtime_ms: u64,
    /// Unix permission bits.
    pub mode: Option<u32>,
    /// Symlink target.
    pub target: Option<String>,
    /// App metadata.
    pub meta: Vec<(String, String)>,
    /// The path this one was renamed from.
    pub moved_from: Option<LogicalPath>,
    /// Writer.
    pub client: ClientId,
    /// Writer's clock.
    pub hlc: Hlc,
}

/// One journal entry: revisions a client wrote together, numbered `seq` in its journal.
///
/// Every revision belongs to the writer, except in an *imported* commit (`Replica::import`),
/// which carries revisions of the clients whose history was imported. Such a commit is marked
/// `"imported":true` on the bucket (written automatically whenever a revision has another
/// client than the commit), and only a marked commit may hold foreign revisions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Commit {
    /// Writer.
    pub client: ClientId,
    /// Position in the writer's journal, from 1, without gaps.
    pub seq: u64,
    /// Writer's clock at commit time.
    pub hlc: Hlc,
    /// The revisions.
    pub revisions: Vec<Revision>,
}

fn opt_str(v: Option<&str>) -> Value {
    v.map_or(Value::Null, Value::from)
}

pub(crate) fn is_hash(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

impl Revision {
    pub(crate) fn to_value(&self) -> Value {
        Value::object([
            ("rev", Value::from(self.rev.as_str())),
            ("path", Value::from(self.path.as_str())),
            (
                "parents",
                Value::Array(
                    self.parents
                        .iter()
                        .map(|p| Value::from(p.as_str()))
                        .collect(),
                ),
            ),
            ("kind", Value::from(self.kind.as_str())),
            ("size", Value::from(self.size)),
            (
                "chunks",
                Value::Array(
                    self.chunks
                        .iter()
                        .map(|c| Value::from(c.as_str()))
                        .collect(),
                ),
            ),
            (
                "inline",
                self.inline
                    .as_ref()
                    .map_or(Value::Null, |b| Value::from(base64::encode(b))),
            ),
            ("content_hash", opt_str(self.content_hash.as_deref())),
            ("mtime_ms", Value::from(self.mtime_ms)),
            ("mode", self.mode.map_or(Value::Null, Value::from)),
            ("target", opt_str(self.target.as_deref())),
            (
                "meta",
                Value::object(
                    self.meta
                        .iter()
                        .map(|(k, v)| (k.clone(), Value::from(v.as_str()))),
                ),
            ),
            (
                "moved_from",
                opt_str(self.moved_from.as_ref().map(LogicalPath::as_str)),
            ),
            ("client", Value::from(self.client.as_str())),
            ("hlc", Value::from(self.hlc.encode())),
        ])
    }

    pub(crate) fn from_value(v: &Value) -> Result<Self> {
        let bad = |why: &str| Error::parse("revision", why.to_string());
        let s = |k: &str| v.get(k).and_then(Value::as_str).ok_or_else(|| bad(k));
        let opt = |k: &str| -> Result<Option<String>> {
            match v.get(k) {
                None | Some(Value::Null) => Ok(None),
                Some(Value::String(s)) => Ok(Some(s.clone())),
                Some(_) => Err(bad(k)),
            }
        };
        let strings = |k: &str| -> Result<Vec<String>> {
            v.get(k)
                .and_then(Value::as_array)
                .ok_or_else(|| bad(k))?
                .iter()
                .map(|x| x.as_str().map(str::to_string).ok_or_else(|| bad(k)))
                .collect()
        };
        let rev = RevId::parse(s("rev")?)?;
        let client = ClientId::new(s("client")?)?;
        let hlc = Hlc::decode(s("hlc")?)?;
        let (rev_hlc, rev_client, _) = rev.parts()?;
        if rev_hlc != hlc || rev_client != client {
            return Err(bad("rev does not match its client and hlc"));
        }
        let kind = Kind::parse(s("kind")?)?;
        let size = v
            .get("size")
            .and_then(Value::as_u64)
            .ok_or_else(|| bad("size"))?;
        let chunks = strings("chunks")?;
        if !chunks.iter().all(|c| is_hash(c)) {
            return Err(bad("chunk hashes must be 64 lowercase hex digits"));
        }
        let inline = opt("inline")?.map(|b| base64::decode(&b)).transpose()?;
        let content_hash = opt("content_hash")?;
        if content_hash.as_deref().is_some_and(|h| !is_hash(h)) {
            return Err(bad("content_hash must be 64 lowercase hex digits"));
        }
        let mode = match v.get("mode") {
            None | Some(Value::Null) => None,
            Some(m) => Some(
                m.as_u64()
                    .and_then(|m| u32::try_from(m).ok())
                    .ok_or_else(|| bad("mode"))?,
            ),
        };
        let target = opt("target")?;
        let meta = match v.get("meta") {
            None => Vec::new(),
            Some(m) => m
                .as_object()
                .ok_or_else(|| bad("meta"))?
                .iter()
                .map(|(k, x)| {
                    x.as_str()
                        .map(|x| (k.clone(), x.to_string()))
                        .ok_or_else(|| bad("meta"))
                })
                .collect::<Result<_>>()?,
        };
        let has_content = inline.is_some() || !chunks.is_empty();
        match kind {
            Kind::File => {
                if !has_content {
                    return Err(bad("a file needs inline content or chunks"));
                }
                if inline.is_some() && !chunks.is_empty() {
                    return Err(bad("a file has inline content or chunks, not both"));
                }
                if inline.as_ref().is_some_and(|b| b.len() as u64 != size) {
                    return Err(bad("inline content does not match size"));
                }
            }
            Kind::Symlink => {
                if target.is_none() || has_content {
                    return Err(bad("a symlink has a target and no content"));
                }
            }
            Kind::Dir | Kind::Tombstone => {
                if has_content || target.is_some() {
                    return Err(bad("dirs and tombstones carry no content"));
                }
            }
        }
        Ok(Self {
            rev,
            path: LogicalPath::new(s("path")?)?,
            parents: strings("parents")?
                .iter()
                .map(|p| RevId::parse(p))
                .collect::<Result<_>>()?,
            kind,
            size,
            chunks,
            inline,
            content_hash,
            mtime_ms: v
                .get("mtime_ms")
                .and_then(Value::as_u64)
                .ok_or_else(|| bad("mtime_ms"))?,
            mode,
            target,
            meta,
            moved_from: opt("moved_from")?
                .map(|p| LogicalPath::new(&p))
                .transpose()?,
            client,
            hlc,
        })
    }
}

impl Commit {
    /// The JSON stored in the journal.
    pub fn to_json(&self) -> String {
        let mut pairs = vec![
            ("v", Value::from(RECORD_FORMAT)),
            ("client", Value::from(self.client.as_str())),
            ("seq", Value::from(self.seq)),
            ("hlc", Value::from(self.hlc.encode())),
        ];
        if self.revisions.iter().any(|r| r.client != self.client) {
            pairs.push(("imported", Value::from(true)));
        }
        pairs.push((
            "revisions",
            Value::Array(self.revisions.iter().map(Revision::to_value).collect()),
        ));
        Value::object(pairs).to_json()
    }

    /// Parse and validate a journal entry. Every revision must belong to the commit's client,
    /// unless the commit is marked as imported.
    pub fn from_json(text: &str) -> Result<Self> {
        let v = json::parse(text)?;
        let bad = |why: &str| Error::parse("commit", why.to_string());
        if v.get("v").and_then(Value::as_u64) != Some(RECORD_FORMAT) {
            return Err(bad("unsupported format version"));
        }
        let client = ClientId::new(
            v.get("client")
                .and_then(Value::as_str)
                .ok_or_else(|| bad("client"))?,
        )?;
        let seq = v
            .get("seq")
            .and_then(Value::as_u64)
            .ok_or_else(|| bad("seq"))?;
        let hlc = Hlc::decode(
            v.get("hlc")
                .and_then(Value::as_str)
                .ok_or_else(|| bad("hlc"))?,
        )?;
        let list = v
            .get("revisions")
            .and_then(Value::as_array)
            .ok_or_else(|| bad("revisions"))?;
        if list.len() > MAX_REVISIONS_PER_COMMIT {
            return Err(bad("too many revisions"));
        }
        let revisions: Vec<Revision> = list
            .iter()
            .map(Revision::from_value)
            .collect::<Result<_>>()?;
        let imported = v.get("imported").and_then(Value::as_bool).unwrap_or(false);
        if !imported && revisions.iter().any(|r| r.client != client) {
            return Err(bad("a revision belongs to another client"));
        }
        if revisions.iter().any(|r| r.hlc > hlc) {
            return Err(bad("the commit clock is behind one of its revisions"));
        }
        Ok(Self {
            client,
            seq,
            hlc,
            revisions,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sync::{ClientId, Hlc, LogicalPath, RevId};

    fn rev(n: u64, kind: Kind) -> Revision {
        let client = ClientId::new("c1").unwrap();
        let hlc = Hlc {
            physical_ms: 1_700_000_000_000 + n,
            logical: 0,
        };
        Revision {
            rev: RevId::new(hlc, &client, n),
            path: LogicalPath::new("notes/a.md").unwrap(),
            parents: Vec::new(),
            kind,
            size: 0,
            chunks: Vec::new(),
            inline: None,
            content_hash: None,
            mtime_ms: 5,
            mode: None,
            target: None,
            meta: Vec::new(),
            moved_from: None,
            client,
            hlc,
        }
    }

    #[test]
    fn round_trips_commit_when_serialized() {
        // Arrange
        let mut a = rev(1, Kind::File);
        a.inline = Some(b"hi \x00 there".to_vec());
        a.size = 10;
        a.content_hash = Some(crate::encoding::hex::encode(&crate::crypto::sha256(
            b"hi \x00 there",
        )));
        a.meta = vec![("k".into(), "v".into())];
        a.mode = Some(0o644);
        let mut b = rev(2, Kind::Symlink);
        b.target = Some("../x".into());
        b.parents = vec![a.rev.clone()];
        b.moved_from = Some(LogicalPath::new("old/a.md").unwrap());
        let mut c = rev(3, Kind::File);
        c.size = 2_000_000;
        c.chunks = vec!["ab".repeat(32), "cd".repeat(32)];
        c.content_hash = Some("ef".repeat(32));
        let last = rev(5, Kind::Dir);
        let commit = Commit {
            client: ClientId::new("c1").unwrap(),
            seq: 42,
            hlc: last.hlc,
            revisions: vec![a, b, c, rev(4, Kind::Tombstone), last],
        };
        // Act
        let text = commit.to_json();
        let back = Commit::from_json(&text).unwrap();
        // Assert
        assert_eq!(back, commit);
    }

    #[test]
    fn rejects_commit_when_revision_belongs_to_another_client_without_the_imported_mark() {
        // Arrange
        let mut r = rev(1, Kind::Tombstone);
        let other = ClientId::new("c2").unwrap();
        r.rev = RevId::new(r.hlc, &other, 1);
        r.client = other;
        let commit = Commit {
            client: ClientId::new("c1").unwrap(),
            seq: 1,
            hlc: r.hlc,
            revisions: vec![r],
        };
        let unmarked = commit.to_json().replace("\"imported\":true,", "");
        // Act
        let out = Commit::from_json(&unmarked);
        // Assert
        assert!(out.is_err());
    }

    #[test]
    fn round_trips_commit_when_revisions_are_imported_from_another_client() {
        // Arrange
        let mut r = rev(1, Kind::Tombstone);
        let other = ClientId::new("c2").unwrap();
        r.rev = RevId::new(r.hlc, &other, 1);
        r.client = other;
        let commit = Commit {
            client: ClientId::new("c1").unwrap(),
            seq: 1,
            hlc: r.hlc,
            revisions: vec![r],
        };
        // Act
        let text = commit.to_json();
        let back = Commit::from_json(&text).unwrap();
        // Assert
        assert!(text.contains("\"imported\":true"));
        assert_eq!(back, commit);
    }

    #[test]
    fn rejects_commit_when_its_clock_is_behind_a_revision() {
        // Arrange
        let r = rev(5, Kind::Tombstone);
        let commit = Commit {
            client: ClientId::new("c1").unwrap(),
            seq: 1,
            hlc: Hlc {
                physical_ms: r.hlc.physical_ms - 1,
                logical: 0,
            },
            revisions: vec![r],
        };
        // Act
        let out = Commit::from_json(&commit.to_json());
        // Assert
        assert!(out.is_err());
    }

    #[test]
    fn rejects_file_when_it_has_no_content_reference() {
        // Arrange
        let mut r = rev(1, Kind::File);
        r.size = 3;
        let commit = Commit {
            client: ClientId::new("c1").unwrap(),
            seq: 1,
            hlc: r.hlc,
            revisions: vec![r],
        };
        // Act
        let out = Commit::from_json(&commit.to_json());
        // Assert
        assert!(out.is_err());
    }

    #[test]
    fn rejects_commit_when_json_is_hostile() {
        // Arrange
        let bad = [
            "",
            "{}",
            "[]",
            r#"{"v":1}"#,
            r#"{"v":2,"client":"c1","seq":1,"hlc":"0000000000000000000","revisions":[]}"#,
        ];
        // Act / Assert
        for b in bad {
            assert!(Commit::from_json(b).is_err(), "{b:?}");
        }
    }

    #[test]
    fn rejects_blob_hash_when_it_is_not_hex_sha256() {
        // Arrange
        let mut r = rev(1, Kind::File);
        r.size = 1;
        r.chunks = vec!["../../etc/passwd".into()];
        r.content_hash = Some("ab".repeat(32));
        let commit = Commit {
            client: ClientId::new("c1").unwrap(),
            seq: 1,
            hlc: r.hlc,
            revisions: vec![r],
        };
        // Act
        let out = Commit::from_json(&commit.to_json());
        // Assert
        assert!(out.is_err());
    }
}
