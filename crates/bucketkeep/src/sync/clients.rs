//! Shared client metadata: each replica can publish a display name, platform and app version
//! under `.bucketkeep/clients/<client>.json`, stamped with the server time of its last push.
//!
//! The record is sealed like every other replica object, so an encrypted bucket holds no client
//! name in the clear. Compaction and garbage collection never touch `clients/`.

use crate::http::Transport;
use crate::json::{self, Value};
use crate::{Error, Phase, Result};

use super::{ClientId, Replica, StateStore};

/// What a replica says about itself.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ClientInfo {
    /// Display name ("iPad", "Fred's MacBook").
    pub name: String,
    /// Platform ("ios", "macos", "web", ...).
    pub platform: String,
    /// The app's version.
    pub app_version: String,
}

/// A client's published record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientRecord {
    /// The client's id (the name of its journal folder).
    pub id: ClientId,
    /// What it published.
    pub info: ClientInfo,
    /// Server time of its last record write (milliseconds since the Unix epoch).
    pub last_seen_ms: u64,
    /// Whether its engine reads compressed documents (0.4 and later say so in the record).
    pub reads_compressed: bool,
}

const RECORD_FORMAT: u64 = 1;
const CONTENT_TYPE: &str = "application/json";
/// What a record lists under `reads` when its engine reads compressed documents.
const READS_ZLIB: &str = "zlib";

fn encode(info: &ClientInfo, last_seen_ms: u64) -> String {
    Value::object([
        ("v", Value::from(RECORD_FORMAT)),
        ("name", Value::from(info.name.as_str())),
        ("platform", Value::from(info.platform.as_str())),
        ("app_version", Value::from(info.app_version.as_str())),
        ("last_seen_ms", Value::from(last_seen_ms)),
        ("reads", Value::Array(vec![Value::from(READS_ZLIB)])),
    ])
    .to_json()
}

fn decode(id: ClientId, text: &str) -> Option<ClientRecord> {
    let v = json::parse(text).ok()?;
    if v.get("v").and_then(Value::as_u64) != Some(RECORD_FORMAT) {
        return None;
    }
    let field = |k: &str| v.get(k).and_then(Value::as_str).map(str::to_string);
    Some(ClientRecord {
        id,
        info: ClientInfo {
            name: field("name")?,
            platform: field("platform")?,
            app_version: field("app_version")?,
        },
        last_seen_ms: v.get("last_seen_ms").and_then(Value::as_u64)?,
        reads_compressed: v
            .get("reads")
            .and_then(Value::as_array)
            .is_some_and(|r| r.iter().any(|x| x.as_str() == Some(READS_ZLIB))),
    })
}

impl<T: Transport, S: StateStore> Replica<T, S> {
    fn client_key(&self, id: &ClientId) -> String {
        self.key(&format!("clients/{id}.json"))
    }

    /// Publish this replica's record if [`ReplicaOptions::client_info`](super::ReplicaOptions)
    /// is set and either `pushed` something or the info differs from what this session last
    /// wrote. Called after a successful push.
    pub(super) fn publish_client(&mut self, pushed: bool) -> Result<()> {
        let Some(info) = self.opts.client_info.clone() else {
            return Ok(());
        };
        if !pushed && self.client_written.as_ref() == Some(&info) {
            return Ok(());
        }
        let key = self.client_key(&self.client.clone());
        let body = encode(&info, self.now_ms());
        self.put_body(&key, body.as_bytes(), CONTENT_TYPE)?;
        self.client_written = Some(info);
        Ok(())
    }

    /// Every client's published record (including this replica's own), in client id order.
    /// A record that cannot be opened or parsed is left out.
    pub fn clients(&mut self) -> Result<Vec<ClientRecord>> {
        self.operation("clients", "", Phase::Request, Self::clients_inner)
    }

    fn clients_inner(&mut self) -> Result<Vec<ClientRecord>> {
        let prefix = self.key("clients/");
        let mut out = Vec::new();
        for o in self.s3.list_all(&prefix, None)? {
            let Some(id) = o
                .key
                .strip_prefix(&prefix)
                .and_then(|n| n.strip_suffix(".json"))
                .and_then(|n| ClientId::new(n).ok())
            else {
                continue;
            };
            let body = match self.get_body(&o.key) {
                Ok(Some(b)) => b,
                Ok(None) | Err(Error::Crypto(_)) => continue,
                Err(e) => return Err(e),
            };
            if let Some(rec) = String::from_utf8(body).ok().and_then(|t| decode(id, &t)) {
                out.push(rec);
            }
        }
        Ok(out)
    }

    /// Before a document is written with [`ReplicaOptions::compress`](super::ReplicaOptions) on:
    /// find out whether every other client's record says its engine reads compressed documents.
    /// An engine older than 0.4 would take one for damaged and, with `skip_damaged`, step over it
    /// for good, so documents stay plain until then. Checked again before each write until every
    /// client reads them, then trusted for the rest of this replica's life. A client that publishes
    /// no record is not counted. A failed check writes plain documents this time.
    pub(super) fn check_packing(&mut self) {
        if !self.opts.compress || self.peers_read_packed {
            return;
        }
        let me = self.client.clone();
        self.peers_read_packed = self
            .clients_inner()
            .is_ok_and(|records| records.iter().all(|r| r.id == me || r.reads_compressed));
    }

    /// Remove this replica's own record. A later push writes it again while
    /// [`ReplicaOptions::client_info`](super::ReplicaOptions) is set.
    pub fn forget_client(&mut self) -> Result<()> {
        self.operation(
            "forget_client",
            "",
            Phase::Request,
            Self::forget_client_inner,
        )
    }

    fn forget_client_inner(&mut self) -> Result<()> {
        let key = self.client_key(&self.client.clone());
        self.s3.delete_object(&key, None)?;
        self.client_written = None;
        Ok(())
    }
}

#[cfg(test)]
#[path = "clients_suites_test.rs"]
mod tests;
