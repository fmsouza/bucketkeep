//! A blocking HTTP/1.1 client over `std::net`, for loopback S3 servers (MinIO in development and
//! CI) and for endpoints reached through a local TLS-terminating proxy or sidecar.
//!
//! It deliberately does not speak TLS: a hand-written TLS stack would be the weakest part of a
//! security-first library. For HTTPS, implement [`Transport`](super::Transport) over the HTTP
//! client your application already trusts (see the README). Plain HTTP to anything but loopback
//! is refused unless [`StdTransportOptions::allow_insecure_http`] is set, because SigV4 signs but
//! does not encrypt: the payload and the request metadata would cross the network in the clear.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream, ToSocketAddrs};
use std::time::Duration;

use super::{Headers, HttpRequest, HttpResponse, Method, Scheme, Transport};
use crate::{Error, Result};

/// Limits and policy for [`StdTransport`].
#[derive(Debug, Clone)]
pub struct StdTransportOptions {
    /// Connect timeout.
    pub connect_timeout: Duration,
    /// Longest the transport waits for the next byte (a stall, not a total deadline).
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
const MAX_HEADERS: usize = 200;

/// Blocking HTTP/1.1 over `std::net`, keeping one idle connection for reuse.
#[derive(Debug)]
pub struct StdTransport {
    options: StdTransportOptions,
    idle: Option<(String, BufReader<TcpStream>)>,
}

impl StdTransport {
    /// A transport with `options`.
    pub fn new(options: StdTransportOptions) -> Self {
        Self {
            options,
            idle: None,
        }
    }

    fn connect(&self, host: &str, port: u16) -> Result<BufReader<TcpStream>> {
        let addrs: Vec<SocketAddr> = (host, port)
            .to_socket_addrs()
            .map_err(|e| Error::Transport(format!("cannot resolve {host}: {e}")))?
            .collect();
        let mut last = None;
        for addr in addrs {
            match TcpStream::connect_timeout(&addr, self.options.connect_timeout) {
                Ok(stream) => {
                    stream
                        .set_read_timeout(Some(self.options.io_timeout))
                        .and_then(|()| stream.set_write_timeout(Some(self.options.io_timeout)))
                        .and_then(|()| stream.set_nodelay(true))
                        .map_err(|e| Error::Transport(e.to_string()))?;
                    return Ok(BufReader::new(stream));
                }
                Err(e) => last = Some(e),
            }
        }
        Err(Error::Transport(match last {
            Some(e) => format!("cannot connect to {host}:{port}: {e}"),
            None => format!("{host} resolved to no address"),
        }))
    }

    fn exchange(
        &self,
        conn: &mut BufReader<TcpStream>,
        req: &HttpRequest,
    ) -> Result<(HttpResponse, bool)> {
        let mut head = format!(
            "{} {} HTTP/1.1\r\n",
            req.method.as_str(),
            req.url.request_target()
        );
        if !req.headers.contains("host") {
            head.push_str(&format!("Host: {}\r\n", req.url.host_header()));
        }
        for (k, v) in req.headers.iter() {
            if k.contains(['\r', '\n', ':']) || v.contains(['\r', '\n']) {
                return Err(Error::invalid(
                    "header",
                    format!("`{k}` contains a line break"),
                ));
            }
            head.push_str(&format!("{k}: {v}\r\n"));
        }
        if !req.headers.contains("content-length")
            && (!req.body.is_empty() || matches!(req.method, Method::Put | Method::Post))
        {
            head.push_str(&format!("Content-Length: {}\r\n", req.body.len()));
        }
        head.push_str("\r\n");
        let io = |e: std::io::Error| Error::Transport(e.to_string());
        let stream = conn.get_mut();
        stream.write_all(head.as_bytes()).map_err(io)?;
        stream.write_all(&req.body).map_err(io)?;
        stream.flush().map_err(io)?;
        read_response(conn, req.method == Method::Head, self.options.max_body)
    }
}

impl Transport for StdTransport {
    fn send(&mut self, req: &HttpRequest) -> Result<HttpResponse> {
        if req.url.scheme == Scheme::Https {
            return Err(Error::Unsupported(
                "StdTransport speaks plain HTTP only; supply a TLS-capable Transport for https"
                    .into(),
            ));
        }
        if !req.url.is_loopback() && !self.options.allow_insecure_http {
            return Err(Error::Unsupported(format!(
                "refusing plain HTTP to non-loopback host {}; set allow_insecure_http to override",
                req.url.host
            )));
        }
        let key = format!("{}:{}", req.url.host, req.url.effective_port());
        if let Some((idle_key, mut conn)) = self.idle.take()
            && idle_key == key
        {
            // A pooled connection the server closed fails before any response byte; only then
            // is a resend safe, and only for idempotent methods.
            match self.exchange(&mut conn, req) {
                Ok((resp, reusable)) => {
                    if reusable {
                        self.idle = Some((key, conn));
                    }
                    return Ok(resp);
                }
                Err(Error::Transport(_)) if req.method.is_idempotent() => {}
                Err(e) => return Err(e),
            }
        }
        let mut conn = self.connect(&req.url.host, req.url.effective_port())?;
        let (resp, reusable) = self.exchange(&mut conn, req)?;
        if reusable {
            self.idle = Some((key, conn));
        }
        Ok(resp)
    }
}

fn read_line<R: BufRead>(r: &mut R, budget: &mut usize) -> Result<String> {
    let mut line = Vec::new();
    let n = r
        .by_ref()
        .take(*budget as u64 + 1)
        .read_until(b'\n', &mut line)
        .map_err(|e| Error::Transport(e.to_string()))?;
    if n == 0 {
        return Err(Error::Transport(
            "connection closed before the response".into(),
        ));
    }
    if n > *budget {
        return Err(Error::Transport("response head too large".into()));
    }
    *budget -= n;
    if !line.ends_with(b"\r\n") {
        return Err(Error::Transport(
            "response line not terminated by CRLF".into(),
        ));
    }
    line.truncate(line.len() - 2);
    String::from_utf8(line).map_err(|_| Error::Transport("response head is not utf-8".into()))
}

fn read_exact_body<R: Read>(r: &mut R, len: usize, out: &mut Vec<u8>) -> Result<()> {
    let start = out.len();
    out.resize(start + len, 0);
    r.read_exact(&mut out[start..])
        .map_err(|e| Error::Transport(format!("body cut short: {e}")))
}

/// Read one response; returns it and whether the connection can carry another request.
fn read_response<R: BufRead>(
    r: &mut R,
    head_only: bool,
    max_body: usize,
) -> Result<(HttpResponse, bool)> {
    let mut budget = MAX_HEAD;
    let status_line = read_line(r, &mut budget)?;
    let mut parts = status_line.splitn(3, ' ');
    let version = parts.next().unwrap_or("");
    if version != "HTTP/1.1" && version != "HTTP/1.0" {
        return Err(Error::Transport(format!(
            "not an HTTP response: `{status_line}`"
        )));
    }
    let status: u16 = parts
        .next()
        .filter(|s| s.len() == 3)
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| Error::Transport(format!("bad status line `{status_line}`")))?;
    let mut headers = Headers::new();
    loop {
        let line = read_line(r, &mut budget)?;
        if line.is_empty() {
            break;
        }
        if headers.len() >= MAX_HEADERS {
            return Err(Error::Transport("too many response headers".into()));
        }
        let (k, v) = line
            .split_once(':')
            .ok_or_else(|| Error::Transport(format!("bad header line `{line}`")))?;
        headers.append(k.trim(), v.trim());
    }
    let mut keep_alive = version == "HTTP/1.1"
        && !headers
            .get("connection")
            .is_some_and(|c| c.eq_ignore_ascii_case("close"));
    let mut body = Vec::new();
    let no_body = head_only || status == 204 || status == 304 || (100..200).contains(&status);
    if !no_body {
        let chunked = headers
            .get("transfer-encoding")
            .is_some_and(|te| te.to_ascii_lowercase().contains("chunked"));
        if chunked {
            loop {
                let mut budget = MAX_HEAD;
                let size_line = read_line(r, &mut budget)?;
                let size_hex = size_line.split(';').next().unwrap_or("").trim();
                let size = usize::from_str_radix(size_hex, 16)
                    .map_err(|_| Error::Transport(format!("bad chunk size `{size_line}`")))?;
                if size == 0 {
                    while !read_line(r, &mut budget)?.is_empty() {}
                    break;
                }
                if body.len().saturating_add(size) > max_body {
                    return Err(Error::Transport(format!(
                        "response body over {max_body} bytes"
                    )));
                }
                read_exact_body(r, size, &mut body)?;
                if !read_line(r, &mut budget)?.is_empty() {
                    return Err(Error::Transport("chunk not followed by CRLF".into()));
                }
            }
        } else if let Some(len) = headers.get("content-length") {
            let len: usize = len
                .parse()
                .map_err(|_| Error::Transport(format!("bad content-length `{len}`")))?;
            if len > max_body {
                return Err(Error::Transport(format!(
                    "response body over {max_body} bytes"
                )));
            }
            read_exact_body(r, len, &mut body)?;
        } else {
            keep_alive = false;
            r.take(max_body as u64 + 1)
                .read_to_end(&mut body)
                .map_err(|e| Error::Transport(e.to_string()))?;
            if body.len() > max_body {
                return Err(Error::Transport(format!(
                    "response body over {max_body} bytes"
                )));
            }
        }
    }
    Ok((
        HttpResponse {
            status,
            headers,
            body,
        },
        keep_alive,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::http::{HttpRequest, Method, Transport, Url};
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::TcpListener;
    use std::thread;

    /// Serve `responses` (one per connection, raw bytes) and return the address and the requests seen.
    fn serve(responses: Vec<Vec<u8>>) -> (String, thread::JoinHandle<Vec<String>>) {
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
        assert!(seen[0].contains(&format!("Host: {addr}\r\n")));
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
        assert!(seen[0].contains("Content-Length: 7\r\n"));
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
    fn refuses_request_when_scheme_is_https() {
        // Arrange
        let mut t = StdTransport::new(StdTransportOptions::default());
        let req = HttpRequest::new(Method::Get, Url::parse("https://127.0.0.1/").unwrap());
        // Act
        let result = t.send(&req);
        // Assert
        assert!(matches!(result, Err(crate::Error::Unsupported(_))));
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
        let (addr, server) = serve(vec![ok.clone(), ok]);
        let mut t = StdTransport::new(StdTransportOptions::default());
        t.send(&get(&addr, "/1")).unwrap();
        // Act
        let second = t.send(&get(&addr, "/2")).unwrap();
        // Assert
        assert_eq!(second.body, b"ok");
        assert_eq!(server.join().unwrap().len(), 2);
    }
}
