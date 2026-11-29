//! Advisory leases for maintenance (compaction, GC), using conditional writes when the store has
//! them.

use crate::http::Transport;
use crate::json::{self, Value};
use crate::s3::{GetObject, PutObject, S3Client};
use crate::{Error, Result};

/// A held lease.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Lease {
    /// Object key.
    pub key: String,
    /// Who holds it.
    pub holder: String,
    /// Proof of this particular acquisition (public; it only names the acquisition).
    pub lease_token: String,
    /// When it lapses (server clock).
    pub expires_ms: u64,
    etag: Option<String>,
    conditional: bool,
}

struct Current {
    holder: String,
    lease_token: String,
    expires_ms: u64,
    etag: String,
}

fn now<T: Transport>(s3: &S3Client<T>) -> u64 {
    s3.clock().now_ms().max(s3.server_time_ms().unwrap_or(0))
}

fn read<T: Transport>(s3: &mut S3Client<T>, key: &str) -> Result<Option<Current>> {
    let out = match s3.get_object(GetObject::new(key)) {
        Ok(o) => o,
        Err(Error::NotFound(_)) => return Ok(None),
        Err(e) => return Err(e),
    };
    let text = String::from_utf8(out.body).map_err(|_| Error::parse("lease", "not UTF-8"))?;
    let v = json::parse(&text)?;
    let s = |k: &str| {
        v.get(k)
            .and_then(Value::as_str)
            .map(str::to_string)
            .ok_or_else(|| Error::parse("lease", k.to_string()))
    };
    Ok(Some(Current {
        holder: s("holder")?,
        lease_token: s("lease_token")?,
        expires_ms: v
            .get("expires_ms")
            .and_then(Value::as_u64)
            .ok_or_else(|| Error::parse("lease", "expires_ms"))?,
        etag: out.etag,
    }))
}

fn doc(holder: &str, token: &str, expires_ms: u64) -> Vec<u8> {
    Value::object([
        ("holder", Value::from(holder)),
        ("lease_token", Value::from(token)),
        ("expires_ms", Value::from(expires_ms)),
    ])
    .to_json()
    .into_bytes()
}

impl Lease {
    /// Take the lease at `key` for `ttl_ms`, if it is free, expired or already ours.
    /// With `conditional`, the store arbitrates races; without, the lease is best effort.
    pub fn acquire<T: Transport>(
        s3: &mut S3Client<T>,
        key: &str,
        holder: &str,
        ttl_ms: u64,
        conditional: bool,
    ) -> Result<Self> {
        let t = now(s3);
        let token = format!("{holder}-{t}");
        let current = read(s3, key)?;
        let mut put = PutObject::new(key, doc(holder, &token, t.saturating_add(ttl_ms)));
        put.content_type = Some("application/json".into());
        match &current {
            None => {
                if conditional {
                    put.if_none_match = Some("*".into());
                }
            }
            Some(c) if c.holder == holder || c.expires_ms < t => {
                if conditional {
                    put.if_match = Some(c.etag.clone());
                }
            }
            Some(c) => {
                return Err(Error::Conflict(format!(
                    "lease {key} is held by {} until {}",
                    c.holder, c.expires_ms
                )));
            }
        }
        let written = match s3.put_object(put) {
            Ok(w) => w,
            Err(Error::Precondition) => {
                return Err(Error::Conflict(format!(
                    "lease {key} was taken concurrently"
                )));
            }
            Err(e) => return Err(e),
        };
        if !conditional {
            match read(s3, key)? {
                Some(c) if c.lease_token == token => {}
                _ => {
                    return Err(Error::Conflict(format!(
                        "lease {key} was taken concurrently"
                    )));
                }
            }
        }
        Ok(Self {
            key: key.to_string(),
            holder: holder.to_string(),
            lease_token: token,
            expires_ms: t.saturating_add(ttl_ms),
            etag: Some(written.etag),
            conditional,
        })
    }

    /// Extend the lease by `ttl_ms` from now, if it is still ours.
    pub fn renew<T: Transport>(&mut self, s3: &mut S3Client<T>, ttl_ms: u64) -> Result<()> {
        let current = read(s3, &self.key)?;
        let Some(c) = current.filter(|c| c.lease_token == self.lease_token) else {
            return Err(Error::Conflict(format!(
                "lease {} is no longer ours",
                self.key
            )));
        };
        let t = now(s3);
        let mut put = PutObject::new(
            self.key.as_str(),
            doc(&self.holder, &self.lease_token, t.saturating_add(ttl_ms)),
        );
        put.content_type = Some("application/json".into());
        if self.conditional {
            put.if_match = Some(c.etag);
        }
        match s3.put_object(put) {
            Ok(w) => {
                self.etag = Some(w.etag);
                self.expires_ms = t.saturating_add(ttl_ms);
                Ok(())
            }
            Err(Error::Precondition) => Err(Error::Conflict(format!(
                "lease {} is no longer ours",
                self.key
            ))),
            Err(e) => Err(e),
        }
    }

    /// Give the lease up (a no-op if someone else holds it now).
    pub fn release<T: Transport>(self, s3: &mut S3Client<T>) -> Result<()> {
        match read(s3, &self.key)? {
            Some(c) if c.lease_token == self.lease_token => {
                s3.delete_object(&self.key, None)?;
                Ok(())
            }
            _ => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::s3::{Config, Credentials, S3Client};
    use crate::testing::MemoryS3;
    use crate::time::FixedClock;

    fn pair() -> (S3Client<MemoryS3>, S3Client<MemoryS3>, Arc<FixedClock>) {
        let clock = Arc::new(FixedClock::new(1_700_000_000_000));
        let server = MemoryS3::new(clock.clone());
        server.add_credentials("ak", "sk");
        server.create_bucket("bkt");
        let mk = |id: &str| {
            let cfg = Config::new(
                id,
                "http://127.0.0.1:9000",
                "bkt",
                Credentials::new("ak", "sk"),
            )
            .unwrap();
            S3Client::with_clock(cfg, server.clone(), clock.clone())
        };
        (mk("a"), mk("b"), clock)
    }

    #[test]
    fn excludes_others_when_lease_is_held() {
        // Arrange
        let (mut a, mut b, _) = pair();
        // Act
        let held = Lease::acquire(&mut a, "l.json", "a", 60_000, true).unwrap();
        let other = Lease::acquire(&mut b, "l.json", "b", 60_000, true);
        // Assert
        assert_eq!(held.holder, "a");
        assert!(matches!(other, Err(crate::Error::Conflict(_))));
    }

    #[test]
    fn takes_over_when_lease_has_expired() {
        // Arrange
        let (mut a, mut b, clock) = pair();
        Lease::acquire(&mut a, "l.json", "a", 60_000, true).unwrap();
        clock.advance(61_000);
        // Act
        let taken = Lease::acquire(&mut b, "l.json", "b", 60_000, true).unwrap();
        // Assert
        assert_eq!(taken.holder, "b");
    }

    #[test]
    fn frees_lease_when_released() {
        // Arrange
        let (mut a, mut b, _) = pair();
        let held = Lease::acquire(&mut a, "l.json", "a", 60_000, true).unwrap();
        // Act
        held.release(&mut a).unwrap();
        let next = Lease::acquire(&mut b, "l.json", "b", 60_000, true);
        // Assert
        assert!(next.is_ok());
    }

    #[test]
    fn extends_expiry_when_renewed() {
        // Arrange
        let (mut a, _, clock) = pair();
        let mut held = Lease::acquire(&mut a, "l.json", "a", 60_000, true).unwrap();
        let first = held.expires_ms;
        clock.advance(30_000);
        // Act
        held.renew(&mut a, 60_000).unwrap();
        // Assert
        assert_eq!(held.expires_ms, first + 30_000);
    }

    #[test]
    fn refuses_renewal_when_another_holder_took_over() {
        // Arrange
        let (mut a, mut b, clock) = pair();
        let mut held = Lease::acquire(&mut a, "l.json", "a", 60_000, true).unwrap();
        clock.advance(61_000);
        Lease::acquire(&mut b, "l.json", "b", 60_000, true).unwrap();
        // Act
        let out = held.renew(&mut a, 60_000);
        // Assert
        assert!(matches!(out, Err(crate::Error::Conflict(_))));
    }
}
