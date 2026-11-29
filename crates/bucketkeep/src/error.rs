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

/// Why moving bytes failed, so callers can react (offer "check your connection", fix a
/// certificate, stop retrying) without parsing messages.
///
/// A transport that cannot tell uses [`TransportKind::Other`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum TransportKind {
    /// No route to the network (offline, network or host unreachable).
    NoNetwork,
    /// The host name did not resolve.
    Lookup,
    /// The server actively refused the connection.
    Refused,
    /// A connect, read or write deadline passed.
    TimedOut,
    /// The connection broke mid-exchange: reset, closed early, truncated body.
    Interrupted,
    /// The TLS handshake or certificate validation failed.
    Tls,
    /// The response exceeded the size limit.
    TooLarge,
    /// The caller abandoned the request.
    Cancelled,
    /// Anything else, or a transport that does not classify its failures.
    Other,
}

impl TransportKind {
    /// A stable snake_case name, as the WASM API reports it.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::NoNetwork => "no_network",
            Self::Lookup => "lookup",
            Self::Refused => "refused",
            Self::TimedOut => "timed_out",
            Self::Interrupted => "interrupted",
            Self::Tls => "tls",
            Self::TooLarge => "too_large",
            Self::Cancelled => "cancelled",
            Self::Other => "other",
        }
    }

    /// The kind named by [`TransportKind::as_str`]; unknown names give [`TransportKind::Other`].
    pub fn from_name(name: &str) -> Self {
        [
            Self::NoNetwork,
            Self::Lookup,
            Self::Refused,
            Self::TimedOut,
            Self::Interrupted,
            Self::Tls,
            Self::TooLarge,
            Self::Cancelled,
        ]
        .into_iter()
        .find(|k| k.as_str() == name)
        .unwrap_or(Self::Other)
    }

    /// Whether the same request may succeed if sent again. Certificate failures, oversize
    /// responses and cancellations will not fix themselves.
    pub fn is_retryable(self) -> bool {
        !matches!(self, Self::Tls | Self::TooLarge | Self::Cancelled)
    }
}

impl fmt::Display for TransportKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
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
    Transport {
        /// What kind of failure, for programmatic handling.
        kind: TransportKind,
        /// The transport's own description.
        detail: String,
    },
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
    /// The change feed cannot continue from a cursor: it was trimmed past it, or the cursor
    /// belongs to other state. The caller rescans and takes a new cursor.
    CursorExpired,
    /// The caller raised the [`CancelToken`](crate::CancelToken) and the operation stopped. Not
    /// retryable; staged and outbox state is left as it was, so the next call carries on.
    Cancelled,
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

    /// Shorthand for [`Error::Transport`].
    pub fn transport(kind: TransportKind, detail: impl Into<String>) -> Self {
        Self::Transport {
            kind,
            detail: detail.into(),
        }
    }

    /// The failure kind when this is a transport error ([`TransportKind::Cancelled`] for
    /// [`Error::Cancelled`] too, so both ways a cancellation surfaces read alike).
    pub fn transport_kind(&self) -> Option<TransportKind> {
        match self {
            Self::Transport { kind, .. } => Some(*kind),
            Self::Cancelled => Some(TransportKind::Cancelled),
            _ => None,
        }
    }

    /// Whether the operation was stopped by its cancel token: [`Error::Cancelled`], or a
    /// transport that reports [`TransportKind::Cancelled`].
    pub fn is_cancelled(&self) -> bool {
        self.transport_kind() == Some(TransportKind::Cancelled)
    }

    /// [`Error::Cancelled`] for a transport's cancellation, the error itself otherwise.
    #[must_use]
    pub fn normalize_cancelled(self) -> Self {
        if self.is_cancelled() {
            Self::Cancelled
        } else {
            self
        }
    }

    /// Whether retrying the same request may succeed: transport failures, throttling and 5xx.
    pub fn is_retryable(&self) -> bool {
        match self {
            Self::Transport { kind, .. } => kind.is_retryable(),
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
            Self::Transport { kind, detail } => write!(f, "transport failed ({kind}): {detail}"),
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
            Self::CursorExpired => f.write_str(
                "the change feed no longer reaches back to that cursor; rescan and take a new one",
            ),
            Self::Cancelled => f.write_str("cancelled"),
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
        let err = Error::transport(TransportKind::Interrupted, "connection reset");
        // Act
        let retryable = err.is_retryable();
        // Assert
        assert!(retryable);
    }

    #[test]
    fn reports_not_retryable_when_transport_failure_cannot_resolve_itself() {
        // Arrange
        let kinds = [
            TransportKind::Tls,
            TransportKind::TooLarge,
            TransportKind::Cancelled,
        ];
        // Act
        let retryable: Vec<bool> = kinds
            .iter()
            .map(|k| Error::transport(*k, "x").is_retryable())
            .collect();
        // Assert
        assert_eq!(retryable, [false, false, false]);
    }

    #[test]
    fn exposes_kind_when_error_is_transport() {
        // Arrange
        let err = Error::transport(TransportKind::Lookup, "no such host");
        // Act
        let (kind, other, text) = (
            err.transport_kind(),
            Error::Precondition.transport_kind(),
            err.to_string(),
        );
        // Assert
        assert_eq!(kind, Some(TransportKind::Lookup));
        assert_eq!(other, None);
        assert_eq!(text, "transport failed (lookup): no such host");
    }

    #[test]
    fn round_trips_name_when_kind_is_converted() {
        // Arrange
        let kind = TransportKind::TimedOut;
        // Act
        let back = TransportKind::from_name(kind.as_str());
        let unknown = TransportKind::from_name("bogus");
        // Assert
        assert_eq!(back, kind);
        assert_eq!(unknown, TransportKind::Other);
    }

    #[test]
    fn reads_as_cancelled_when_transport_reports_cancellation() {
        // Arrange
        let from_transport = Error::transport(TransportKind::Cancelled, "stopped");
        // Act
        let normalized = from_transport.clone().normalize_cancelled();
        // Assert
        assert!(from_transport.is_cancelled());
        assert_eq!(normalized, Error::Cancelled);
        assert!(!Error::Cancelled.is_retryable());
        assert_eq!(
            Error::Cancelled.transport_kind(),
            Some(TransportKind::Cancelled)
        );
        assert_eq!(Error::Cancelled.to_string(), "cancelled");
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
