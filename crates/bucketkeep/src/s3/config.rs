//! Connection settings: who the client is, where the bucket lives, and how to sign.

use crate::http::{Scheme, Url};
use crate::{Error, Result, Secret};

use super::RetryPolicy;

/// How bucket names appear in request URLs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Addressing {
    /// `https://endpoint/bucket/key`: works everywhere, required for dotted buckets over TLS.
    Path,
    /// `https://bucket.endpoint/key`: what AWS prefers.
    VirtualHost,
}

/// An access key pair, plus a session token for temporary credentials.
#[derive(Debug, Clone)]
pub struct Credentials {
    /// Access key id (public: it names the key, it does not prove anything).
    pub access_key_id: String,
    /// Secret access key.
    pub secret_access_key: Secret,
    /// Session token, for STS temporary credentials.
    pub session_token: Option<Secret>,
}

impl Credentials {
    /// A long-lived key pair.
    pub fn new(access_key_id: impl Into<String>, secret_access_key: impl Into<Secret>) -> Self {
        Self {
            access_key_id: access_key_id.into(),
            secret_access_key: secret_access_key.into(),
            session_token: None,
        }
    }

    /// Builder: attach a session token.
    #[must_use]
    pub fn with_session_token(mut self, token: impl Into<Secret>) -> Self {
        self.session_token = Some(token.into());
        self
    }
}

/// Everything needed to reach one bucket as one client.
#[derive(Debug, Clone)]
pub struct Config {
    client_id: String,
    endpoint: Url,
    bucket: String,
    region: String,
    addressing: Addressing,
    credentials: Credentials,
    retry: RetryPolicy,
    insecure_http: bool,
}

/// Whether `id` is a safe client id: 1 to 64 of `A-Z a-z 0-9 _ -`. Client ids become key
/// segments, so anything that could traverse or collide (`/`, `.`, spaces) is refused.
pub(crate) fn valid_client_id(id: &str) -> bool {
    (1..=64).contains(&id.len())
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

/// S3 bucket naming rules: 3 to 63 of lowercase letters, digits, `.` and `-`, starting and
/// ending with a letter or digit, with no `..`.
pub(crate) fn validate_bucket(name: &str) -> Result<()> {
    let ok = (3..=63).contains(&name.len())
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'.' || b == b'-')
        && name
            .as_bytes()
            .first()
            .is_some_and(u8::is_ascii_alphanumeric)
        && name
            .as_bytes()
            .last()
            .is_some_and(u8::is_ascii_alphanumeric)
        && !name.contains("..");
    if ok {
        Ok(())
    } else {
        Err(Error::invalid(
            "bucket name",
            format!("`{name}` breaks the S3 naming rules"),
        ))
    }
}

impl Config {
    /// Validate and build a config. Defaults: region `us-east-1`, virtual-host addressing for
    /// AWS endpoints with dotless buckets and path style everywhere else, default retries.
    pub fn new(
        client_id: &str,
        endpoint: &str,
        bucket: &str,
        credentials: Credentials,
    ) -> Result<Self> {
        if !valid_client_id(client_id) {
            return Err(Error::invalid(
                "client id",
                "must be 1-64 characters of A-Z a-z 0-9 _ -",
            ));
        }
        validate_bucket(bucket)?;
        let mut url = Url::parse(endpoint)?;
        if !url.query.is_empty() {
            return Err(Error::invalid("endpoint", "must not carry a query"));
        }
        while url.path.len() > 1 && url.path.ends_with('/') {
            url.path.pop();
        }
        if url.path == "/" {
            url.path.clear();
        }
        if credentials.access_key_id.is_empty() || credentials.secret_access_key.is_empty() {
            return Err(Error::invalid(
                "credentials",
                "access key id and secret are required",
            ));
        }
        let aws = url.host.ends_with(".amazonaws.com") || url.host == "amazonaws.com";
        let addressing = if aws && !bucket.contains('.') && url.path.is_empty() {
            Addressing::VirtualHost
        } else {
            Addressing::Path
        };
        Ok(Self {
            client_id: client_id.to_string(),
            endpoint: url,
            bucket: bucket.to_string(),
            region: "us-east-1".to_string(),
            addressing,
            credentials,
            retry: RetryPolicy::default(),
            insecure_http: false,
        })
    }

    /// Builder: the signing region.
    #[must_use]
    pub fn with_region(mut self, region: impl Into<String>) -> Self {
        self.region = region.into();
        self
    }

    /// Builder: force an addressing style. Virtual-host with a dotted bucket over https fails
    /// certificate checks, so that combination falls back to path style.
    #[must_use]
    pub fn with_addressing(mut self, addressing: Addressing) -> Self {
        self.addressing = if addressing == Addressing::VirtualHost
            && self.bucket.contains('.')
            && self.endpoint.scheme == Scheme::Https
        {
            Addressing::Path
        } else {
            addressing
        };
        self
    }

    /// Builder: allow plain `http://` to a host other than loopback. Off by default: SigV4 signs
    /// but does not encrypt, so content, keys and any session token would cross the network in
    /// the clear. For test servers on a private network only.
    #[must_use]
    pub fn with_insecure_http(mut self) -> Self {
        self.insecure_http = true;
        self
    }

    /// Whether plain HTTP to a non-loopback host was allowed.
    pub fn allows_insecure_http(&self) -> bool {
        self.insecure_http
    }

    /// Builder: the retry policy.
    #[must_use]
    pub fn with_retry(mut self, retry: RetryPolicy) -> Self {
        self.retry = retry;
        self
    }

    /// Who this client is.
    pub fn client_id(&self) -> &str {
        &self.client_id
    }

    /// The bucket.
    pub fn bucket(&self) -> &str {
        &self.bucket
    }

    /// The signing region.
    pub fn region(&self) -> &str {
        &self.region
    }

    /// The addressing style in use.
    pub fn addressing(&self) -> Addressing {
        self.addressing
    }

    /// The endpoint, without a trailing slash.
    pub fn endpoint(&self) -> &Url {
        &self.endpoint
    }

    /// The credentials.
    pub fn credentials(&self) -> &Credentials {
        &self.credentials
    }

    /// The retry policy.
    pub fn retry(&self) -> RetryPolicy {
        self.retry
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_config_when_values_are_valid() {
        // Arrange / Act
        let c = Config::new(
            "phone-1",
            "https://s3.eu-west-1.amazonaws.com",
            "my.bucket",
            Credentials::new("AK", "SK"),
        )
        .unwrap();
        // Assert
        assert_eq!(c.client_id(), "phone-1");
        assert_eq!(c.bucket(), "my.bucket");
        assert_eq!(c.region(), "us-east-1");
        assert_eq!(
            c.addressing(),
            Addressing::Path,
            "dotted bucket over https needs path style"
        );
    }

    #[test]
    fn defaults_to_virtual_host_when_endpoint_is_aws_and_bucket_has_no_dots() {
        // Arrange / Act
        let c = Config::new(
            "c",
            "https://s3.amazonaws.com",
            "plain-bucket",
            Credentials::new("AK", "SK"),
        )
        .unwrap();
        // Assert
        assert_eq!(c.addressing(), Addressing::VirtualHost);
    }

    #[test]
    fn rejects_config_when_client_id_is_unsafe() {
        // Arrange
        let bad = ["", "has space", "slash/es", &"x".repeat(65), "dots.too"];
        // Act / Assert
        for id in bad {
            assert!(
                Config::new(
                    id,
                    "http://localhost:9000",
                    "bkt",
                    Credentials::new("a", "b")
                )
                .is_err(),
                "{id:?}"
            );
        }
    }

    #[test]
    fn rejects_config_when_bucket_name_is_invalid() {
        // Arrange
        let bad = [
            "ab",
            "UPPER",
            "-start",
            "end-",
            &"a".repeat(64),
            "has/slash",
        ];
        // Act / Assert
        for b in bad {
            assert!(
                Config::new("c", "http://localhost:9000", b, Credentials::new("a", "b")).is_err(),
                "{b:?}"
            );
        }
    }

    #[test]
    fn rejects_config_when_endpoint_has_query() {
        // Arrange / Act
        let result = Config::new(
            "c",
            "http://localhost:9000/?x=1",
            "bkt",
            Credentials::new("a", "b"),
        );
        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn hides_secret_when_credentials_hold_session_token() {
        // Arrange
        let c = Config::new(
            "c",
            "http://localhost:9000",
            "bkt",
            Credentials::new("AKIAEXAMPLE", "super-secret").with_session_token("tok-secret"),
        )
        .unwrap();
        // Act
        let text = format!("{c:?}");
        // Assert
        assert!(!text.contains("super-secret"));
        assert!(!text.contains("tok-secret"));
        assert!(text.contains("AKIA"));
    }
}
