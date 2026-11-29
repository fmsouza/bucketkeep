//! Absolute http(s) URLs. The path is held decoded and encoded on output the way SigV4 wants.

use std::fmt;

use crate::encoding::percent;
use crate::{Error, Result};

/// `http` or `https`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Scheme {
    /// Plain HTTP.
    Http,
    /// HTTP over TLS.
    Https,
}

impl Scheme {
    /// Default port.
    pub fn default_port(self) -> u16 {
        match self {
            Self::Http => 80,
            Self::Https => 443,
        }
    }

    /// `"http"` / `"https"`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Http => "http",
            Self::Https => "https",
        }
    }
}

/// An absolute URL. `path` is decoded (it may hold any S3 key byte); `query` pairs are decoded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Url {
    /// Scheme.
    pub scheme: Scheme,
    /// Host name or IP literal, without brackets.
    pub host: String,
    /// Explicit port, if not the scheme default.
    pub port: Option<u16>,
    /// Decoded path, always starting with `/`.
    pub path: String,
    /// Decoded query pairs, in order. A bare `?uploads` is `("uploads", "")`.
    pub query: Vec<(String, String)>,
}

impl Url {
    /// Parse an absolute `http(s)://host[:port][/path][?query]` URL. Userinfo and fragments are
    /// rejected: credentials never travel in URLs, and fragments have no meaning to S3.
    pub fn parse(text: &str) -> Result<Self> {
        let bad = |why: &str| Error::invalid("url", format!("`{text}`: {why}"));
        let (scheme, rest) = if let Some(r) = text.strip_prefix("https://") {
            (Scheme::Https, r)
        } else if let Some(r) = text.strip_prefix("http://") {
            (Scheme::Http, r)
        } else {
            return Err(bad("scheme must be http or https"));
        };
        if rest.contains('#') {
            return Err(bad("fragments are not allowed"));
        }
        let split = rest.find(['/', '?']).unwrap_or(rest.len());
        let (authority, tail) = rest.split_at(split);
        if authority.contains('@') {
            return Err(bad("credentials in the URL are not allowed"));
        }
        let (host, port) = if let Some(v6) = authority.strip_prefix('[') {
            let (h, after) = v6.split_once(']').ok_or_else(|| bad("unclosed ["))?;
            let port = match after.strip_prefix(':') {
                Some(p) => Some(p),
                None if after.is_empty() => None,
                None => return Err(bad("junk after ]")),
            };
            (h.to_string(), port)
        } else {
            match authority.rsplit_once(':') {
                Some((h, p)) => (h.to_string(), Some(p)),
                None => (authority.to_string(), None),
            }
        };
        if host.is_empty()
            || !host
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | ':' | '_'))
        {
            return Err(bad("bad host"));
        }
        let port = match port {
            None => None,
            Some(p) => {
                let n: u16 = p.parse().map_err(|_| bad("bad port"))?;
                (n != scheme.default_port()).then_some(n)
            }
        };
        let (raw_path, raw_query) = tail
            .split_once('?')
            .map_or((tail, None), |(a, b)| (a, Some(b)));
        let path = if raw_path.is_empty() {
            "/".to_string()
        } else {
            percent::decode(raw_path)?
        };
        let mut query = Vec::new();
        if let Some(q) = raw_query {
            for pair in q.split('&').filter(|p| !p.is_empty()) {
                let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
                query.push((percent::decode(k)?, percent::decode(v)?));
            }
        }
        Ok(Self {
            scheme,
            host: host.to_ascii_lowercase(),
            port,
            path,
            query,
        })
    }

    /// The port to connect to.
    pub fn effective_port(&self) -> u16 {
        self.port.unwrap_or_else(|| self.scheme.default_port())
    }

    /// The `Host` header value: host, bracketed if IPv6, plus a non-default port.
    pub fn host_header(&self) -> String {
        let host = if self.host.contains(':') {
            format!("[{}]", self.host)
        } else {
            self.host.clone()
        };
        match self.port {
            Some(p) => format!("{host}:{p}"),
            None => host,
        }
    }

    /// Encoded path plus query, as sent on the request line.
    pub fn request_target(&self) -> String {
        let mut out = percent::encode(&self.path, true);
        if !self.query.is_empty() {
            out.push('?');
            out.push_str(&self.encoded_query());
        }
        out
    }

    /// The query string, encoded, in the order held.
    pub fn encoded_query(&self) -> String {
        self.query
            .iter()
            .map(|(k, v)| {
                if v.is_empty() && !k.is_empty() && self.bare_key(k) {
                    percent::encode(k, false)
                } else {
                    format!(
                        "{}={}",
                        percent::encode(k, false),
                        percent::encode(v, false)
                    )
                }
            })
            .collect::<Vec<_>>()
            .join("&")
    }

    fn bare_key(&self, k: &str) -> bool {
        // Sub-resource flags S3 expects without `=`; everything else gets `k=` when empty.
        matches!(
            k,
            "uploads"
                | "delete"
                | "tagging"
                | "versioning"
                | "versions"
                | "location"
                | "acl"
                | "policy"
                | "cors"
                | "lifecycle"
                | "encryption"
                | "attributes"
        )
    }

    /// Whether the host is the local machine (`localhost`, `127.0.0.0/8`, `::1`).
    pub fn is_loopback(&self) -> bool {
        if self.host == "localhost" || self.host == "::1" {
            return true;
        }
        match self.host.parse::<std::net::Ipv4Addr>() {
            Ok(ip) => ip.is_loopback(),
            Err(_) => false,
        }
    }
}

impl fmt::Display for Url {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}://{}{}",
            self.scheme.as_str(),
            self.host_header(),
            self.request_target()
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_parts_when_url_has_port_path_and_query() {
        // Arrange / Act
        let u = Url::parse("http://127.0.0.1:9000/bucket/a%20b.txt?uploads&x=1%2B2").unwrap();
        // Assert
        assert_eq!(u.scheme, Scheme::Http);
        assert_eq!(u.host, "127.0.0.1");
        assert_eq!(u.port, Some(9000));
        assert_eq!(u.path, "/bucket/a b.txt");
        assert_eq!(
            u.query,
            vec![
                ("uploads".into(), String::new()),
                ("x".into(), "1+2".into())
            ]
        );
    }

    #[test]
    fn parses_ipv6_when_host_is_bracketed() {
        // Arrange / Act
        let u = Url::parse("http://[::1]:9000/").unwrap();
        // Assert
        assert_eq!(u.host, "::1");
        assert_eq!(u.host_header(), "[::1]:9000");
    }

    #[test]
    fn omits_default_port_when_building_host_header() {
        // Arrange / Act
        let u = Url::parse("https://s3.eu-west-1.amazonaws.com:443").unwrap();
        // Assert
        assert_eq!(u.host_header(), "s3.eu-west-1.amazonaws.com");
        assert_eq!(u.path, "/");
    }

    #[test]
    fn encodes_path_and_query_when_they_hold_reserved_chars() {
        // Arrange
        let mut u = Url::parse("https://h/b").unwrap();
        u.path = "/b/ü +.txt".into();
        u.query = vec![
            ("prefix".into(), "a/b c".into()),
            ("list-type".into(), "2".into()),
        ];
        // Act
        let text = u.to_string();
        // Assert
        assert_eq!(
            text,
            "https://h/b/%C3%BC%20%2B.txt?prefix=a%2Fb%20c&list-type=2"
        );
    }

    #[test]
    fn rejects_url_when_scheme_or_host_is_bad() {
        // Arrange / Act / Assert
        assert!(Url::parse("ftp://h/").is_err());
        assert!(Url::parse("http:///x").is_err());
        assert!(Url::parse("http://user:pw@h/").is_err());
        assert!(Url::parse("http://h:99999/").is_err());
        assert!(Url::parse("http://h/#frag").is_err());
    }

    #[test]
    fn detects_loopback_when_host_is_local() {
        // Arrange / Act / Assert
        for h in [
            "http://localhost/",
            "http://127.0.0.1/",
            "http://127.9.9.9/",
            "http://[::1]/",
        ] {
            assert!(Url::parse(h).unwrap().is_loopback(), "{h}");
        }
        assert!(!Url::parse("http://10.0.0.1/").unwrap().is_loopback());
        assert!(
            !Url::parse("http://localhost.evil.com/")
                .unwrap()
                .is_loopback()
        );
    }
}
