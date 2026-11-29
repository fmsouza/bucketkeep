//! A blocking HTTP/1.1 client built on `ureq`, with TLS from `rustls` and the Mozilla root
//! certificates (`webpki-roots`).
//!
//! Plain HTTP to anything but loopback is refused unless
//! [`StdTransportOptions::allow_insecure_http`] is set, because SigV4 signs but does not encrypt:
//! the payload and the request metadata would cross the network in the clear. Redirects are not
//! followed (a signature is bound to its host) and response bodies are never decompressed.

use std::time::Duration;

use ureq::Agent;
use ureq::http;

use super::{Headers, HttpRequest, HttpResponse, Method, Scheme, Transport};
use crate::{Error, Result};

/// Limits and policy for [`StdTransport`].
#[derive(Debug, Clone)]
pub struct StdTransportOptions {
    /// Connect timeout.
    pub connect_timeout: Duration,
    /// Longest the transport waits for the next read or write (a stall, not a total deadline).
    pub io_timeout: Duration,
    /// Largest response body accepted, in bytes.
    pub max_body: usize,
    /// Allow plain HTTP to hosts other than loopback. Off by default: see the module docs.
    pub allow_insecure_http: bool,
}

impl Default for StdTransportOptions {
    fn default() -> Self {
        Self {
            connect_timeout: Duration::from_secs(10),
            io_timeout: Duration::from_secs(30),
            max_body: 5 * 1024 * 1024 * 1024,
            allow_insecure_http: false,
        }
    }
}

const MAX_HEAD: usize = 64 * 1024;

/// Blocking HTTP/1.1 and HTTPS over `ureq`, pooling connections for reuse.
#[derive(Debug)]
pub struct StdTransport {
    options: StdTransportOptions,
    agent: Agent,
}

impl StdTransport {
    /// A transport with `options`.
    pub fn new(options: StdTransportOptions) -> Self {
        let agent = Agent::config_builder()
            .http_status_as_error(false)
            .max_redirects(0)
            .max_response_header_size(MAX_HEAD)
            .timeout_connect(Some(options.connect_timeout))
            .timeout_per_read(Some(options.io_timeout))
            .timeout_per_write(Some(options.io_timeout))
            .build()
            .into();
        Self { options, agent }
    }
}

fn transport(e: impl std::fmt::Display) -> Error {
    Error::Transport(e.to_string())
}

impl Transport for StdTransport {
    fn send(&mut self, req: &HttpRequest) -> Result<HttpResponse> {
        if req.url.scheme == Scheme::Http
            && !req.url.is_loopback()
            && !self.options.allow_insecure_http
        {
            return Err(Error::Unsupported(format!(
                "refusing plain HTTP to non-loopback host {}; set allow_insecure_http to override",
                req.url.host
            )));
        }
        let mut builder = http::Request::builder()
            .method(req.method.as_str())
            .uri(req.url.to_string());
        for (k, v) in req.headers.iter() {
            builder = builder.header(k, v);
        }
        if !req.headers.contains("content-length")
            && (!req.body.is_empty() || matches!(req.method, Method::Put | Method::Post))
        {
            builder = builder.header("content-length", req.body.len());
        }
        let request = builder
            .body(req.body.as_slice())
            .map_err(|e| Error::invalid("http request", e.to_string()))?;
        let mut response = self.agent.run(request).map_err(transport)?;
        let mut headers = Headers::default();
        for (name, value) in response.headers() {
            headers.append(
                name.as_str(),
                String::from_utf8_lossy(value.as_bytes()).into_owned(),
            );
        }
        let body = if req.method == Method::Head {
            Vec::new()
        } else {
            let limit = u64::try_from(self.options.max_body).unwrap_or(u64::MAX);
            response
                .body_mut()
                .with_config()
                .limit(limit)
                .read_to_vec()
                .map_err(transport)?
        };
        Ok(HttpResponse {
            status: response.status().as_u16(),
            headers,
            body,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::http::{HttpRequest, Method, Transport, Url};
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::TcpListener;
    use std::sync::mpsc;
    use std::thread;

    /// Serve `responses` (one per connection, raw bytes) and return the address and the requests seen.
    fn serve(responses: Vec<Vec<u8>>) -> (String, thread::JoinHandle<Vec<String>>) {
        serve_notifying(responses, None)
    }

    /// Like [`serve`], and sends on `closed` once each connection has been closed by the server.
    fn serve_notifying(
        responses: Vec<Vec<u8>>,
        closed: Option<mpsc::Sender<()>>,
    ) -> (String, thread::JoinHandle<Vec<String>>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let handle = thread::spawn(move || {
            let mut seen = Vec::new();
            for resp in responses {
                let (mut stream, _) = listener.accept().unwrap();
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut head = String::new();
                let mut len = 0usize;
                loop {
                    let mut line = String::new();
                    reader.read_line(&mut line).unwrap();
                    if let Some(v) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                        len = v.trim().parse().unwrap();
                    }
                    head.push_str(&line);
                    if line == "\r\n" || line.is_empty() {
                        break;
                    }
                }
                let mut body = vec![0; len];
                reader.read_exact(&mut body).unwrap();
                head.push_str(&String::from_utf8_lossy(&body));
                seen.push(head);
                stream.write_all(&resp).unwrap();
                drop(reader);
                drop(stream);
                if let Some(closed) = &closed {
                    closed.send(()).unwrap();
                }
            }
            seen
        });
        (addr, handle)
    }

    fn get(addr: &str, path: &str) -> HttpRequest {
        HttpRequest::new(
            Method::Get,
            Url::parse(&format!("http://{addr}{path}")).unwrap(),
        )
    }

    #[test]
    fn reads_body_when_response_has_content_length() {
        // Arrange
        let (addr, server) = serve(vec![
            b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\nETag: \"e\"\r\n\r\nhello".to_vec(),
        ]);
        let mut t = StdTransport::new(StdTransportOptions::default());
        // Act
        let resp = t.send(&get(&addr, "/b/k")).unwrap();
        // Assert
        assert_eq!(resp.status, 200);
        assert_eq!(resp.body, b"hello");
        assert_eq!(resp.headers.get("etag"), Some("\"e\""));
        let seen = server.join().unwrap();
        assert!(seen[0].starts_with("GET /b/k HTTP/1.1\r\n"));
        assert!(
            seen[0]
                .to_ascii_lowercase()
                .contains(&format!("host: {addr}\r\n"))
        );
    }

    #[test]
    fn decodes_body_when_response_is_chunked() {
        // Arrange
        let raw = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n4\r\nWiki\r\n5;ext=1\r\npedia\r\n0\r\nX-Trailer: t\r\n\r\n";
        let (addr, server) = serve(vec![raw.to_vec()]);
        let mut t = StdTransport::new(StdTransportOptions::default());
        // Act
        let resp = t.send(&get(&addr, "/")).unwrap();
        // Assert
        assert_eq!(resp.body, b"Wikipedia");
        server.join().unwrap();
    }

    #[test]
    fn sends_body_with_length_when_request_has_payload() {
        // Arrange
        let (addr, server) = serve(vec![
            b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n".to_vec(),
        ]);
        let mut t = StdTransport::new(StdTransportOptions::default());
        let req = HttpRequest::new(
            Method::Put,
            Url::parse(&format!("http://{addr}/k")).unwrap(),
        )
        .with_body(b"payload".to_vec());
        // Act
        t.send(&req).unwrap();
        // Assert
        let seen = server.join().unwrap();
        assert!(
            seen[0]
                .to_ascii_lowercase()
                .contains("content-length: 7\r\n")
        );
        assert!(seen[0].ends_with("\r\n\r\npayload"));
    }

    #[test]
    fn skips_body_when_request_is_head() {
        // Arrange
        let (addr, server) = serve(vec![
            b"HTTP/1.1 200 OK\r\nContent-Length: 1234\r\n\r\n".to_vec(),
        ]);
        let mut t = StdTransport::new(StdTransportOptions::default());
        let req = HttpRequest::new(
            Method::Head,
            Url::parse(&format!("http://{addr}/k")).unwrap(),
        );
        // Act
        let resp = t.send(&req).unwrap();
        // Assert
        assert_eq!(resp.headers.get("content-length"), Some("1234"));
        assert!(resp.body.is_empty());
        server.join().unwrap();
    }

    #[test]
    fn refuses_request_when_plain_http_targets_remote_host() {
        // Arrange
        let mut t = StdTransport::new(StdTransportOptions::default());
        let req = HttpRequest::new(Method::Get, Url::parse("http://s3.example.com/").unwrap());
        // Act
        let result = t.send(&req);
        // Assert
        assert!(matches!(result, Err(crate::Error::Unsupported(_))));
    }

    #[test]
    fn speaks_tls_when_scheme_is_https() {
        // Arrange
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut first = [0u8; 1];
            stream.read_exact(&mut first).unwrap();
            first[0]
        });
        let mut t = StdTransport::new(StdTransportOptions::default());
        let req = HttpRequest::new(
            Method::Get,
            Url::parse(&format!("https://{addr}/")).unwrap(),
        );
        // Act
        let result = t.send(&req);
        // Assert
        assert!(matches!(result, Err(crate::Error::Transport(_))));
        assert_eq!(
            server.join().unwrap(),
            0x16,
            "expected a TLS handshake record"
        );
    }

    #[test]
    fn rejects_response_when_body_exceeds_limit() {
        // Arrange
        let (addr, server) = serve(vec![
            b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\n0123456789".to_vec(),
        ]);
        let mut t = StdTransport::new(StdTransportOptions {
            max_body: 4,
            ..Default::default()
        });
        // Act
        let result = t.send(&get(&addr, "/"));
        // Assert
        assert!(matches!(result, Err(crate::Error::Transport(_))));
        server.join().unwrap();
    }

    #[test]
    fn rejects_response_when_status_line_is_malformed() {
        // Arrange
        let (addr, server) = serve(vec![b"HTTX/1.1 200 OK\r\n\r\n".to_vec()]);
        let mut t = StdTransport::new(StdTransportOptions::default());
        // Act
        let result = t.send(&get(&addr, "/"));
        // Assert
        assert!(matches!(result, Err(crate::Error::Transport(_))));
        server.join().unwrap();
    }

    #[test]
    fn reports_transport_error_when_connection_is_refused() {
        // Arrange
        let addr = {
            let l = TcpListener::bind("127.0.0.1:0").unwrap();
            l.local_addr().unwrap().to_string()
        };
        let mut t = StdTransport::new(StdTransportOptions::default());
        // Act
        let result = t.send(&get(&addr, "/"));
        // Assert
        assert!(matches!(result, Err(crate::Error::Transport(_))));
    }

    #[test]
    fn reports_transport_error_when_body_is_cut_short() {
        // Arrange
        let (addr, server) = serve(vec![
            b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\nabc".to_vec(),
        ]);
        let mut t = StdTransport::new(StdTransportOptions::default());
        // Act
        let result = t.send(&get(&addr, "/"));
        // Assert
        assert!(matches!(result, Err(crate::Error::Transport(_))));
        server.join().unwrap();
    }

    #[test]
    fn reconnects_when_pooled_connection_was_closed_by_server() {
        // Arrange
        let ok = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok".to_vec();
        let (closed, was_closed) = mpsc::channel();
        let (addr, server) = serve_notifying(vec![ok.clone(), ok], Some(closed));
        let mut t = StdTransport::new(StdTransportOptions::default());
        t.send(&get(&addr, "/1")).unwrap();
        // The pool only notices a dead connection once the server has really closed it; without
        // waiting, a slow server thread lets the second request race the close and get a reset.
        was_closed.recv().unwrap();
        // Act
        let second = t.send(&get(&addr, "/2")).unwrap();
        // Assert
        assert_eq!(second.body, b"ok");
        assert_eq!(server.join().unwrap().len(), 2);
    }
}
