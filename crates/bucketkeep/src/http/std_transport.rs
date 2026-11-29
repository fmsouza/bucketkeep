//! A blocking HTTP/1.1 client built on `ureq`, with TLS from `rustls` and the Mozilla root
//! certificates (`webpki-roots`).
//!
//! Plain HTTP to anything but loopback is refused unless
//! [`StdTransportOptions::allow_insecure_http`] is set, because SigV4 signs but does not encrypt:
//! the payload and the request metadata would cross the network in the clear. Redirects are not
//! followed (a signature is bound to its host) and response bodies are never decompressed.
//!
//! [`Transport::send_cancellable`] stops while bytes move: the request body goes out and the
//! response comes in through readers that look at the token every 16 KiB, and a raised
//! token ends the exchange with [`Error::Cancelled`] (the connection is dropped, not reused).
//! A read or write that is already blocked on a stalled socket cannot be interrupted; it ends
//! at the latest after [`StdTransportOptions::io_timeout`].

use std::io::Read;
use std::time::Duration;

use ureq::http;
use ureq::{Agent, SendBody};

use super::{Headers, HttpRequest, HttpResponse, Method, Scheme, Transport};
use crate::{CancelToken, Error, Result, TransportKind};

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

/// Bytes moved between looks at the cancel token.
const SLICE: usize = 16 * 1024;

/// A request body that checks the cancel token before every slice it hands out.
struct CancelRead<'a> {
    data: &'a [u8],
    cancel: &'a CancelToken,
}

impl Read for CancelRead<'_> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if self.cancel.is_cancelled() {
            return Err(std::io::Error::other("cancelled"));
        }
        let n = self.data.len().min(buf.len()).min(SLICE);
        buf[..n].copy_from_slice(&self.data[..n]);
        self.data = &self.data[n..];
        Ok(n)
    }
}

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

/// Classify a `ureq` failure. This is the only place that knows `ureq`'s error type.
fn transport(e: ureq::Error, https: bool) -> Error {
    let kind = match &e {
        ureq::Error::Timeout(_) | ureq::Error::BodyStalled => TransportKind::TimedOut,
        ureq::Error::HostNotFound => TransportKind::Lookup,
        ureq::Error::BodyExceedsLimit(_) => TransportKind::TooLarge,
        ureq::Error::Tls(_)
        | ureq::Error::Rustls(_)
        | ureq::Error::Pem(_)
        | ureq::Error::TlsRequired => TransportKind::Tls,
        ureq::Error::Io(io) => io_kind(io, https),
        _ => TransportKind::Other,
    };
    Error::transport(kind, e.to_string())
}

fn io_kind(e: &std::io::Error, https: bool) -> TransportKind {
    use std::io::ErrorKind as K;
    match e.kind() {
        K::ConnectionRefused => TransportKind::Refused,
        K::TimedOut | K::WouldBlock => TransportKind::TimedOut,
        K::UnexpectedEof | K::ConnectionReset | K::ConnectionAborted | K::BrokenPipe => {
            TransportKind::Interrupted
        }
        K::NetworkUnreachable | K::HostUnreachable | K::NetworkDown => TransportKind::NoNetwork,
        // `rustls` reports handshake and certificate failures as `InvalidData` I/O errors; `ureq`
        // reports its own parse failures as `Protocol`, so this kind is TLS here.
        K::InvalidData if https => TransportKind::Tls,
        _ if is_lookup_failure(e, cfg!(windows)) => TransportKind::Lookup,
        _ => TransportKind::Other,
    }
}

/// Winsock codes for a name that does not resolve: `WSAHOST_NOT_FOUND`, `WSATRY_AGAIN`,
/// `WSANO_RECOVERY` and `WSANO_DATA`.
const WINSOCK_LOOKUP_CODES: [i32; 4] = [11001, 11002, 11003, 11004];

/// Whether `e` came from resolving a host name. Resolver failures have no stable `ErrorKind`.
/// On Windows `std` keeps the Winsock code as the raw OS error; elsewhere it wraps the
/// `getaddrinfo` failure in a message, which is the last resort.
fn is_lookup_failure(e: &std::io::Error, windows: bool) -> bool {
    if windows
        && e.raw_os_error()
            .is_some_and(|c| WINSOCK_LOOKUP_CODES.contains(&c))
    {
        return true;
    }
    e.to_string()
        .starts_with("failed to lookup address information")
}

impl StdTransport {
    fn exchange(&mut self, req: &HttpRequest, cancel: &CancelToken) -> Result<HttpResponse> {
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
        let https = req.url.scheme == Scheme::Https;
        let failed = |e: ureq::Error| {
            if cancel.is_cancelled() {
                Error::Cancelled
            } else {
                transport(e, https)
            }
        };
        let invalid = |e: http::Error| Error::invalid("http request", e.to_string());
        let mut response = if req.body.is_empty() {
            let request = builder.body(req.body.as_slice()).map_err(invalid)?;
            self.agent.run(request).map_err(failed)?
        } else {
            let mut upload = CancelRead {
                data: req.body.as_slice(),
                cancel,
            };
            let request = builder
                .body(SendBody::from_reader(&mut upload))
                .map_err(invalid)?;
            self.agent.run(request).map_err(failed)?
        };
        let mut headers = Headers::default();
        for (name, value) in response.headers() {
            headers.append(
                name.as_str(),
                String::from_utf8_lossy(value.as_bytes()).into_owned(),
            );
        }
        let mut body = Vec::new();
        if req.method != Method::Head {
            let limit = u64::try_from(self.options.max_body).unwrap_or(u64::MAX);
            let mut reader = response.body_mut().with_config().limit(limit).reader();
            let mut buf = vec![0; SLICE];
            loop {
                cancel.check()?;
                match reader.read(&mut buf) {
                    Ok(0) => break,
                    Ok(n) => body.extend_from_slice(&buf[..n]),
                    Err(e) => return Err(failed(ureq::Error::from(e))),
                }
            }
        }
        Ok(HttpResponse {
            status: response.status().as_u16(),
            headers,
            body,
        })
    }
}

impl Transport for StdTransport {
    fn send(&mut self, req: &HttpRequest) -> Result<HttpResponse> {
        self.exchange(req, &CancelToken::new())
    }

    fn send_cancellable(
        &mut self,
        req: &HttpRequest,
        cancel: &CancelToken,
    ) -> Result<HttpResponse> {
        cancel.check()?;
        self.exchange(req, cancel)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::http::{HttpRequest, Method, Transport, Url};
    use crate::s3::{Sleeper, ThreadSleeper};
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::TcpListener;
    use std::sync::mpsc;
    use std::thread;
    use std::time::Duration;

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
    fn stops_reading_when_token_is_raised_while_the_response_arrives() {
        // Arrange: a server that dribbles a 100 KiB body over about half a second.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                if line == "\r\n" || line.is_empty() {
                    break;
                }
            }
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 102400\r\n\r\n")
                .unwrap();
            for _ in 0..100 {
                if stream.write_all(&[7; 1024]).is_err() {
                    break;
                }
                ThreadSleeper.sleep_ms(5);
            }
        });
        let cancel = CancelToken::new();
        let raiser = {
            let cancel = cancel.clone();
            thread::spawn(move || {
                ThreadSleeper.sleep_ms(50);
                cancel.cancel();
            })
        };
        let mut t = StdTransport::new(StdTransportOptions::default());
        let clock = crate::time::SystemClock;
        let started = crate::time::Clock::now_ms(&clock);
        // Act
        let out = t.send_cancellable(&get(&addr, "/big"), &cancel);
        let elapsed = crate::time::Clock::now_ms(&clock) - started;
        // Assert
        assert_eq!(out, Err(Error::Cancelled));
        assert!(elapsed < 400, "took {elapsed} ms");
        raiser.join().unwrap();
        server.join().unwrap();
    }

    #[test]
    fn sends_nothing_when_token_is_raised_before_the_request() {
        // Arrange
        let mut t = StdTransport::new(StdTransportOptions::default());
        let cancel = CancelToken::new();
        cancel.cancel();
        // Act
        let out = t.send_cancellable(&get("127.0.0.1:1", "/"), &cancel);
        // Assert
        assert_eq!(out, Err(Error::Cancelled));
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
        assert!(kind_of(result).is_some());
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
        assert_eq!(kind_of(result), Some(TransportKind::TooLarge));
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
        assert_eq!(kind_of(result), Some(TransportKind::Other));
        server.join().unwrap();
    }

    fn kind_of(result: Result<HttpResponse>) -> Option<TransportKind> {
        result.unwrap_err().transport_kind()
    }

    #[test]
    fn reports_refused_when_connection_is_refused() {
        // Arrange
        let addr = {
            let l = TcpListener::bind("127.0.0.1:0").unwrap();
            l.local_addr().unwrap().to_string()
        };
        let mut t = StdTransport::new(StdTransportOptions::default());
        // Act
        let result = t.send(&get(&addr, "/"));
        // Assert
        assert_eq!(kind_of(result), Some(TransportKind::Refused));
    }

    #[test]
    fn recognises_lookup_when_windows_reports_host_not_found() {
        // Arrange
        let e = std::io::Error::from_raw_os_error(11001);
        // Act
        let on_windows = is_lookup_failure(&e, true);
        let elsewhere = is_lookup_failure(&e, false);
        // Assert
        assert!(on_windows);
        assert!(!elsewhere);
    }

    #[test]
    fn recognises_lookup_when_getaddrinfo_message_is_wrapped() {
        // Arrange
        let e = std::io::Error::other(
            "failed to lookup address information: Name or service not known",
        );
        // Act
        let found = is_lookup_failure(&e, false);
        // Assert
        assert!(found);
    }

    #[test]
    fn reports_lookup_when_host_does_not_resolve() {
        // Arrange
        let mut t = StdTransport::new(StdTransportOptions::default());
        let req = HttpRequest::new(
            Method::Get,
            Url::parse("https://bucketkeep-test.invalid/").unwrap(),
        );
        // Act
        let result = t.send(&req);
        // Assert
        assert_eq!(kind_of(result), Some(TransportKind::Lookup));
    }

    #[test]
    fn reports_interrupted_when_body_is_cut_short() {
        // Arrange
        let (addr, server) = serve(vec![
            b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\nabc".to_vec(),
        ]);
        let mut t = StdTransport::new(StdTransportOptions::default());
        // Act
        let result = t.send(&get(&addr, "/"));
        // Assert
        assert_eq!(kind_of(result), Some(TransportKind::Interrupted));
        server.join().unwrap();
    }

    #[test]
    fn reports_interrupted_when_server_closes_before_answering() {
        // Arrange
        let (addr, server) = serve(vec![Vec::new()]);
        let mut t = StdTransport::new(StdTransportOptions::default());
        // Act
        let result = t.send(&get(&addr, "/"));
        // Assert
        assert_eq!(kind_of(result), Some(TransportKind::Interrupted));
        server.join().unwrap();
    }

    #[test]
    fn reports_timed_out_when_server_never_answers() {
        // Arrange
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();
        let server = thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            // Hold the connection open, silent, until the client has given up.
            let _ = done_rx.recv();
            drop(stream);
        });
        let mut t = StdTransport::new(StdTransportOptions {
            io_timeout: Duration::from_millis(200),
            ..Default::default()
        });
        // Act
        let result = t.send(&get(&addr, "/"));
        done_tx.send(()).unwrap();
        // Assert
        assert_eq!(kind_of(result), Some(TransportKind::TimedOut));
        server.join().unwrap();
    }

    #[test]
    fn reports_tls_when_server_answers_handshake_with_plain_text() {
        // Arrange
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut hello = [0u8; 5];
            stream.read_exact(&mut hello).unwrap();
            stream
                .write_all(b"HTTP/1.1 400 Bad Request\r\n\r\n")
                .unwrap();
            // Closing with unread ClientHello bytes makes Windows send an RST, which can discard the
            // reply and turn the client's TLS error into a reset. Drain until the client hangs up.
            let mut rest = Vec::new();
            let _ = stream.read_to_end(&mut rest);
        });
        let mut t = StdTransport::new(StdTransportOptions::default());
        let req = HttpRequest::new(
            Method::Get,
            Url::parse(&format!("https://{addr}/")).unwrap(),
        );
        // Act
        let result = t.send(&req);
        // Assert
        assert_eq!(kind_of(result), Some(TransportKind::Tls));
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

    #[test]
    fn sends_body_with_length_when_put_reuses_a_connection_the_server_closed() {
        // Arrange
        let ok = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok".to_vec();
        let (closed, was_closed) = mpsc::channel();
        let (addr, server) = serve_notifying(vec![ok.clone(), ok], Some(closed));
        let mut t = StdTransport::new(StdTransportOptions::default());
        t.send(&get(&addr, "/1")).unwrap();
        was_closed.recv().unwrap();
        let put = HttpRequest::new(
            Method::Put,
            Url::parse(&format!("http://{addr}/2")).unwrap(),
        )
        .with_body(vec![5; 100_000]);
        // Act
        let second = t.send_cancellable(&put, &CancelToken::new()).unwrap();
        // Assert
        assert_eq!(second.body, b"ok");
        let seen = server.join().unwrap();
        let head = seen[1].to_ascii_lowercase();
        assert!(head.contains("content-length: 100000\r\n"), "{head:.200}");
        assert!(!head.contains("transfer-encoding"), "{head:.200}");
    }
}
