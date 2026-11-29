//! The crate's one error type.

use std::fmt;

/// Result alias used throughout bucketkeep.
pub type Result<T> = core::result::Result<T, Error>;

/// An error answered by the S3 service itself (an `<Error>` document or a bare status).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServiceError {
    /// HTTP status of the response.
    pub status: u16,
    /// S3 error code, e.g. `NoSuchKey`, `SignatureDoesNotMatch`. Empty when the body had none.
    pub code: String,
    /// Human-readable message from the service.
    pub message: String,
    /// `x-amz-request-id`, when present.
    pub request_id: Option<String>,
    /// The resource the error is about, when the service names it.
    pub resource: Option<String>,
}

/// Everything that can go wrong in bucketkeep.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Error {
    /// A caller-supplied value broke a rule.
    InvalidInput {
        /// What the value is.
        what: &'static str,
        /// Which rule it broke.
        detail: String,
    },
    /// A document or wire message could not be parsed.
    Parse {
        /// The format being parsed.
        what: &'static str,
        /// Where and why.
        detail: String,
    },
    /// The service answered with an error.
    Service(Box<ServiceError>),
    /// The object or bucket does not exist.
    NotFound(String),
    /// A conditional request's precondition failed (HTTP 412) or a conditional write lost a race.
    Precondition,
    /// A conditional GET found the object unchanged (HTTP 304).
    NotModified,
    /// Moving bytes failed: connection refused or reset, timeout, truncated response.
    Transport(String),
    /// Data read back does not match its hash or authentication tag.
    Integrity(String),
    /// Decryption or key derivation failed.
    Crypto(&'static str),
    /// Two machines write with the same client id (e.g. a copied state folder).
    ClientIdClash(String),
    /// The local state store failed or holds something unusable.
    State(String),
    /// The local state was saved for one namespace but the bucket holds another at this prefix.
    NamespaceMismatch {
        /// The namespace id the local state belongs to.
        expected: String,
        /// The namespace id found in the bucket.
        found: String,
    },
    /// The store or the bucket layout lacks something this operation needs.
    Unsupported(String),
    /// A sync conflict left to the caller, or maintenance blocked by another replica.
    Conflict(String),
    /// A local filesystem operation failed.
    Io(String),
}

impl Error {
    /// Shorthand for [`Error::InvalidInput`].
    pub fn invalid(what: &'static str, detail: impl Into<String>) -> Self {
        Self::InvalidInput {
            what,
            detail: detail.into(),
        }
    }

    /// Shorthand for [`Error::Parse`].
    pub fn parse(what: &'static str, detail: impl Into<String>) -> Self {
        Self::Parse {
            what,
            detail: detail.into(),
        }
    }

    /// Whether retrying the same request may succeed: transport failures, throttling and 5xx.
    pub fn is_retryable(&self) -> bool {
        match self {
            Self::Transport(_) => true,
            Self::Service(e) => {
                e.status == 429
                    || e.status >= 500
                    || matches!(
                        e.code.as_str(),
                        "SlowDown" | "RequestTimeout" | "InternalError" | "RequestTimeTooSkewed"
                    )
            }
            _ => false,
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidInput { what, detail } => write!(f, "invalid {what}: {detail}"),
            Self::Parse { what, detail } => write!(f, "could not parse {what}: {detail}"),
            Self::Service(e) => {
                write!(f, "s3 answered {}", e.status)?;
                if !e.code.is_empty() {
                    write!(f, " {}", e.code)?;
                }
                if !e.message.is_empty() {
                    write!(f, ": {}", e.message)?;
                }
                Ok(())
            }
            Self::NotFound(what) => write!(f, "not found: {what}"),
            Self::Precondition => f.write_str("precondition failed"),
            Self::NotModified => f.write_str("not modified"),
            Self::Transport(why) => write!(f, "transport failed: {why}"),
            Self::Integrity(why) => write!(f, "integrity check failed: {why}"),
            Self::Crypto(why) => write!(f, "crypto failed: {why}"),
            Self::ClientIdClash(id) => write!(
                f,
                "client id `{id}` is already writing to this bucket from another machine"
            ),
            Self::State(why) => write!(f, "local state: {why}"),
            Self::NamespaceMismatch { expected, found } => write!(
                f,
                "the local state belongs to namespace `{expected}` but the bucket holds namespace `{found}` here"
            ),
            Self::Unsupported(why) => write!(f, "unsupported: {why}"),
            Self::Conflict(why) => write!(f, "conflict: {why}"),
            Self::Io(why) => write!(f, "local filesystem: {why}"),
        }
    }
}

impl std::error::Error for Error {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_the_field_when_input_is_invalid() {
        // Arrange
        let err = Error::invalid("client id", "must not be empty");
        // Act
        let text = err.to_string();
        // Assert
        assert_eq!(text, "invalid client id: must not be empty");
    }

    #[test]
    fn says_what_failed_to_parse_when_parse_error() {
        // Arrange
        let err = Error::parse("xml", "unexpected end at byte 12");
        // Act
        let text = err.to_string();
        // Assert
        assert_eq!(text, "could not parse xml: unexpected end at byte 12");
    }

    #[test]
    fn reports_retryable_when_transport_error() {
        // Arrange
        let err = Error::Transport("connection reset".into());
        // Act
        let retryable = err.is_retryable();
        // Assert
        assert!(retryable);
    }

    #[test]
    fn reports_not_retryable_when_precondition_failed() {
        // Arrange
        let err = Error::Precondition;
        // Act
        let retryable = err.is_retryable();
        // Assert
        assert!(!retryable);
    }

    #[test]
    fn reports_retryable_when_service_throttles() {
        // Arrange
        let err = Error::Service(Box::new(ServiceError {
            status: 503,
            code: "SlowDown".into(),
            message: "Please reduce your request rate.".into(),
            request_id: None,
            resource: None,
        }));
        // Act
        let text = err.to_string();
        // Assert
        assert!(err.is_retryable());
        assert_eq!(
            text,
            "s3 answered 503 SlowDown: Please reduce your request rate."
        );
    }
}
