//! Requests, responses, and the trait that carries one to the other.

use super::{Headers, Url};
use crate::{CancelToken, Result};

/// HTTP methods S3 uses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Method {
    /// GET
    Get,
    /// PUT
    Put,
    /// POST
    Post,
    /// DELETE
    Delete,
    /// HEAD
    Head,
}

impl Method {
    /// The method token.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Get => "GET",
            Self::Put => "PUT",
            Self::Post => "POST",
            Self::Delete => "DELETE",
            Self::Head => "HEAD",
        }
    }

    /// Parse a method token.
    pub fn parse(s: &str) -> Option<Self> {
        Some(match s {
            "GET" => Self::Get,
            "PUT" => Self::Put,
            "POST" => Self::Post,
            "DELETE" => Self::Delete,
            "HEAD" => Self::Head,
            _ => return None,
        })
    }

    /// Whether repeating the request has the same effect as sending it once.
    pub fn is_idempotent(self) -> bool {
        !matches!(self, Self::Post)
    }
}

/// An HTTP request, fully formed (signed requests carry their `Authorization` header).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HttpRequest {
    /// Method.
    pub method: Method,
    /// Target.
    pub url: Url,
    /// Headers (the transport adds `Host` and `Content-Length` if absent).
    pub headers: Headers,
    /// Body.
    pub body: Vec<u8>,
}

impl HttpRequest {
    /// A request with no headers or body.
    pub fn new(method: Method, url: Url) -> Self {
        Self {
            method,
            url,
            headers: Headers::new(),
            body: Vec::new(),
        }
    }

    /// Builder: set the body.
    #[must_use]
    pub fn with_body(mut self, body: Vec<u8>) -> Self {
        self.body = body;
        self
    }

    /// Builder: set a header.
    #[must_use]
    pub fn with_header(mut self, name: &str, value: impl Into<String>) -> Self {
        self.headers.set(name, value);
        self
    }
}

/// An HTTP response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HttpResponse {
    /// Status code.
    pub status: u16,
    /// Headers.
    pub headers: Headers,
    /// Body (empty for HEAD).
    pub body: Vec<u8>,
}

impl HttpResponse {
    /// Whether the status is 2xx.
    pub fn is_success(&self) -> bool {
        (200..300).contains(&self.status)
    }
}

/// Moves one request to the server and brings back its response.
///
/// Implementations do not retry and do not interpret status codes; a non-2xx answer is an
/// `Ok(HttpResponse)`. Only failures to exchange bytes (refused, reset, timed out, truncated) are
/// `Err(Error::Transport { .. })`, built with [`Error::transport`](crate::Error::transport) and the [`TransportKind`](crate::TransportKind)
/// that fits (`Other` when unsure); the client does not retry `Tls`, `TooLarge` or `Cancelled`.
///
/// The client calls [`Transport::send_cancellable`], which by default checks the token once and
/// then calls [`Transport::send`], so a transport written before cancellation existed keeps
/// compiling and still stops between requests. A transport that can stop while bytes move
/// overrides it.
pub trait Transport {
    /// Send `req` and return the full response.
    fn send(&mut self, req: &HttpRequest) -> Result<HttpResponse>;

    /// Send `req`, giving up with [`Error::Cancelled`](crate::Error::Cancelled) (or a
    /// [`TransportKind::Cancelled`](crate::TransportKind::Cancelled) transport error) once
    /// `cancel` is raised. Override it to check the token while the body goes out and the
    /// response comes in; the default only checks before sending.
    fn send_cancellable(
        &mut self,
        req: &HttpRequest,
        cancel: &CancelToken,
    ) -> Result<HttpResponse> {
        cancel.check()?;
        self.send(req)
    }
}

impl<T: Transport + ?Sized> Transport for Box<T> {
    fn send(&mut self, req: &HttpRequest) -> Result<HttpResponse> {
        (**self).send(req)
    }

    fn send_cancellable(
        &mut self,
        req: &HttpRequest,
        cancel: &CancelToken,
    ) -> Result<HttpResponse> {
        (**self).send_cancellable(req, cancel)
    }
}

impl<T: Transport + ?Sized> Transport for &mut T {
    fn send(&mut self, req: &HttpRequest) -> Result<HttpResponse> {
        (**self).send(req)
    }

    fn send_cancellable(
        &mut self,
        req: &HttpRequest,
        cancel: &CancelToken,
    ) -> Result<HttpResponse> {
        (**self).send_cancellable(req, cancel)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Echo;

    impl Transport for Echo {
        fn send(&mut self, req: &HttpRequest) -> crate::Result<HttpResponse> {
            Ok(HttpResponse {
                status: 200,
                headers: Headers::new(),
                body: req.body.clone(),
            })
        }
    }

    #[test]
    fn sends_through_box_when_transport_is_boxed() {
        // Arrange
        let mut t: Box<dyn Transport> = Box::new(Echo);
        let req = HttpRequest::new(Method::Put, Url::parse("http://h/").unwrap())
            .with_body(b"x".to_vec());
        // Act
        let resp = t.send(&req).unwrap();
        // Assert
        assert_eq!(resp.body, b"x");
    }

    #[test]
    fn refuses_to_send_when_token_is_raised_and_transport_has_no_cancel_support() {
        // Arrange
        let mut t: Box<dyn Transport> = Box::new(Echo);
        let req = HttpRequest::new(Method::Get, Url::parse("http://h/").unwrap());
        let cancel = CancelToken::new();
        cancel.cancel();
        // Act
        let out = t.send_cancellable(&req, &cancel);
        // Assert
        assert_eq!(out, Err(crate::Error::Cancelled));
    }

    #[test]
    fn reports_success_when_status_is_2xx() {
        // Arrange
        let ok = HttpResponse {
            status: 204,
            headers: Headers::new(),
            body: Vec::new(),
        };
        let bad = HttpResponse {
            status: 404,
            headers: Headers::new(),
            body: Vec::new(),
        };
        // Act / Assert
        assert!(ok.is_success());
        assert!(!bad.is_success());
    }
}
