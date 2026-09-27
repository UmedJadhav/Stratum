use crate::Demo;
use std::{
    io::{self, Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    time::{Duration, Instant},
};

pub const MAX_BODY: usize = 65536;
const MAX_HEADER: usize = 8192;
const DEADLINE: Duration = Duration::from_secs(3);

/// One exact optional frontend origin; no wildcard browser access.
pub struct Config {
    pub bind: SocketAddr,
    pub allow_origin: Option<String>,
}
impl Config {
    pub fn validate(&self) -> io::Result<()> {
        if self.bind.ip() != std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST) {
            return Err(io::Error::other("bind must be 127.0.0.1"));
        }
        if let Some(origin) = &self.allow_origin {
            let authority = origin
                .strip_prefix("http://")
                .ok_or_else(|| io::Error::other("origin must be local http origin"))?;
            let (host, port) = authority
                .split_once(':')
                .ok_or_else(|| io::Error::other("origin requires explicit port"))?;
            if !matches!(host, "localhost" | "127.0.0.1")
                || port.parse::<u16>().ok().filter(|p| *p > 0).is_none()
                || !port.bytes().all(|b| b.is_ascii_digit())
            {
                return Err(io::Error::other(
                    "origin must be http://localhost:PORT or http://127.0.0.1:PORT",
                ));
            }
        }
        Ok(())
    }
}
pub(crate) struct Request {
    pub deadline: Instant,
    pub method: String,
    pub path: String,
    pub body: Vec<u8>,
}
pub(crate) struct Response {
    pub code: u16,
    pub body: String,
}
impl Response {
    pub fn ok(fields: String) -> Self {
        Self {
            code: 200,
            body: format!("{{\"status\":\"Success\",{fields}}}"),
        }
    }
    pub fn error(code: u16, status: &str, reason: &str) -> Self {
        Self {
            code,
            body: format!("{{\"status\":{},\"error\":{}}}", json(status), json(reason)),
        }
    }
}
pub(crate) fn json(s: &str) -> String {
    let mut out = String::from("\"");
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c < ' ' => {
                use std::fmt::Write;
                let _ = write!(out, "\\u{:04x}", u32::from(c));
            }
            c => out.push(c),
        }
    }
    out.push('"');
    out
}
fn bad(reason: &str) -> Response {
    Response::error(400, "Rejected", reason)
}
fn io_response(e: io::Error) -> Response {
    if matches!(
        e.kind(),
        io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock
    ) {
        Response::error(408, "Rejected", "request read deadline exceeded")
    } else {
        bad("incomplete request")
    }
}
fn remaining(start: Instant) -> io::Result<Duration> {
    DEADLINE
        .checked_sub(start.elapsed())
        .filter(|d| !d.is_zero())
        .ok_or_else(|| io::Error::new(io::ErrorKind::TimedOut, "deadline"))
}
fn token(s: &str) -> bool {
    !s.is_empty()
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b))
}
fn read_request(stream: &mut TcpStream, config: &Config, port: u16) -> Result<Request, Response> {
    let start = Instant::now();
    let mut bytes = Vec::with_capacity(1024);
    // Deliberately simple bounded parser: one-byte header reads cannot over-read body.
    while !bytes.ends_with(b"\r\n\r\n") {
        if bytes.len() >= MAX_HEADER {
            return Err(Response::error(431, "Rejected", "header ceiling exceeded"));
        }
        stream
            .set_read_timeout(Some(remaining(start).map_err(io_response)?))
            .map_err(io_response)?;
        let mut one = [0];
        stream.read_exact(&mut one).map_err(io_response)?;
        bytes.push(one[0]);
    }
    let text = std::str::from_utf8(&bytes).map_err(|_| bad("headers must be ASCII"))?;
    if !text.is_ascii() {
        return Err(bad("headers must be ASCII"));
    }
    let mut lines = text[..text.len() - 4].split("\r\n");
    let mut parts = lines
        .next()
        .ok_or_else(|| bad("missing request line"))?
        .split(' ');
    let method = parts.next().unwrap_or("");
    let path = parts.next().unwrap_or("");
    let version = parts.next().unwrap_or("");
    if parts.next().is_some()
        || version != "HTTP/1.1"
        || !token(method)
        || path.len() > 1024
        || !path.starts_with('/')
        || path
            .bytes()
            .any(|b| b <= b' ' || b >= 127 || b"?#%\\".contains(&b))
    {
        return Err(bad("invalid method, target or HTTP version"));
    }
    if !matches!(method, "GET" | "PUT" | "DELETE" | "POST") {
        return Err(Response::error(405, "UnknownCommand", "method unsupported"));
    }
    let mut fields = std::collections::BTreeMap::new();
    for line in lines {
        if fields.len() >= 32 {
            return Err(Response::error(431, "Rejected", "too many header fields"));
        }
        let (name, value) = line
            .split_once(':')
            .ok_or_else(|| bad("malformed header"))?;
        if !token(name) || value.bytes().any(|b| b < 32 && b != b'\t' || b == 127) {
            return Err(bad("invalid header bytes"));
        }
        if fields
            .insert(name.to_ascii_lowercase(), value.trim())
            .is_some()
        {
            return Err(bad("duplicate header field"));
        }
    }
    let host = fields
        .get("host")
        .copied()
        .ok_or_else(|| bad("Host required"))?;
    if host != format!("127.0.0.1:{port}") && host != format!("localhost:{port}") {
        return Err(Response::error(
            403,
            "Rejected",
            "Host is not this local service",
        ));
    }
    if fields.contains_key("transfer-encoding")
        || fields.contains_key("expect")
        || fields
            .get("content-encoding")
            .is_some_and(|v| *v != "identity")
    {
        return Err(bad("transfer/expect/content encoding unsupported"));
    }
    if fields
        .get("sec-fetch-site")
        .is_some_and(|v| *v == "cross-site")
    {
        return Err(Response::error(
            403,
            "Rejected",
            "cross-site request refused",
        ));
    }
    if let Some(origin) = fields.get("origin")
        && **origin != format!("http://127.0.0.1:{port}")
        && **origin != format!("http://localhost:{port}")
        && config.allow_origin.as_deref() != Some(*origin)
    {
        return Err(Response::error(403, "Rejected", "Origin not allowed"));
    }
    if method != "GET" && fields.get("x-stratum-demo").copied() != Some("1") {
        return Err(Response::error(
            403,
            "Rejected",
            "mutations require X-Stratum-Demo: 1",
        ));
    }
    let length = match fields.get("content-length") {
        Some(s) if !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()) => s
            .parse::<usize>()
            .map_err(|_| bad("invalid Content-Length"))?,
        Some(_) => return Err(bad("invalid Content-Length")),
        None if method == "PUT" => return Err(bad("PUT requires Content-Length")),
        None => 0,
    };
    if length > MAX_BODY {
        return Err(Response::error(413, "Rejected", "body ceiling exceeded"));
    }
    if length != 0 && method != "PUT" {
        return Err(bad("only PUT accepts a body"));
    }
    let mut body = vec![0; length];
    let mut read = 0;
    while read < length {
        stream
            .set_read_timeout(Some(remaining(start).map_err(io_response)?))
            .map_err(io_response)?;
        let n = stream.read(&mut body[read..]).map_err(io_response)?;
        if n == 0 {
            return Err(bad("incomplete body"));
        }
        read += n;
    }
    Ok(Request {
        deadline: start + DEADLINE,
        method: method.into(),
        path: path.into(),
        body,
    })
}
fn write_response(stream: &mut TcpStream, response: Response) -> io::Result<()> {
    let reason = match response.code {
        200 => "OK",
        400 => "Bad Request",
        403 => "Forbidden",
        404 => "Not Found",
        405 => "Method Not Allowed",
        408 => "Request Timeout",
        413 => "Content Too Large",
        431 => "Request Header Fields Too Large",
        503 => "Service Unavailable",
        _ => "Internal Server Error",
    };
    let bytes = format!("HTTP/1.1 {} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\nCache-Control: no-store\r\nX-Content-Type-Options: nosniff\r\n\r\n{}", response.code, response.body.len(), response.body).into_bytes();
    let start = Instant::now();
    let mut sent = 0;
    while sent < bytes.len() {
        stream.set_write_timeout(Some(remaining(start)?))?;
        let n = stream.write(&bytes[sent..])?;
        if n == 0 {
            return Err(io::Error::new(io::ErrorKind::WriteZero, "reply"));
        }
        sent += n;
    }
    Ok(())
}
/// Shared success/failure cleanup; storage has returned before this is called.
pub(crate) fn finish_response(
    mut stream: TcpStream,
    response: Response,
    demo: &mut Demo,
) -> io::Result<bool> {
    let delivered = write_response(&mut stream, response).is_ok();
    drop(stream);
    if !delivered {
        demo.reply_failure();
    }
    demo.response_finished(delivered)?;
    Ok(delivered)
}
/// Serve one request at a time until explicit shutdown. Listener must match config.
/// Storage work is not cancelled on socket timeout; the client outcome may be unknown.
pub fn serve(listener: TcpListener, config: Config, mut demo: Demo) -> io::Result<()> {
    config.validate()?;
    let local = listener.local_addr()?;
    if local.ip() != config.bind.ip()
        || (config.bind.port() != 0 && local.port() != config.bind.port())
    {
        return Err(io::Error::other("listener/config mismatch"));
    }
    for incoming in listener.incoming() {
        let mut stream = incoming?;
        let response = match read_request(&mut stream, &config, local.port()) {
            Ok(request) => demo.handle(request),
            Err(response) => {
                demo.http_rejection();
                response
            }
        };
        finish_response(stream, response, &mut demo)?;
        if demo.stopped() {
            return Ok(());
        }
    }
    Ok(())
}
