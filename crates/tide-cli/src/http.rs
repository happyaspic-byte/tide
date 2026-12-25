//! Minimal HTTP/1.1 JSON client for talking to the local tide REST API.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::Duration;

use anyhow::{anyhow, bail, Context, Result};
use serde_json::Value;

struct Endpoint {
    host_port: String,
    base: String,
}

fn parse_api(api: &str) -> Result<Endpoint> {
    let rest = api.trim().trim_end_matches('/');
    let rest = rest.strip_prefix("http://").unwrap_or(rest);
    let (host, base) = match rest.find('/') {
        Some(i) => (&rest[..i], rest[i..].to_string()),
        None => (rest, String::new()),
    };
    if !host.contains(':') {
        return Ok(Endpoint {
            host_port: format!("{host}:80"),
            base,
        });
    }
    Ok(Endpoint {
        host_port: host.to_string(),
        base,
    })
}

#[test]
fn registration_waits_for_initial_scan_but_listing_is_bounded() {
    assert_eq!(read_timeout("POST", "/folders"), None);
    assert_eq!(read_timeout("POST", "/folders/id/integrity"), None);
    assert_eq!(
        read_timeout("GET", "/folders"),
        Some(Duration::from_secs(120))
    );
    assert!(read_timeout("POST", "/folders/id/invite").is_some());
}

fn read_timeout(method: &str, path: &str) -> Option<Duration> {
    // Registration and integrity checks can scan an entire volume before headers.
    if method == "POST" && (path == "/folders" || path.ends_with("/integrity")) {
        None
    } else {
        Some(Duration::from_secs(120))
    }
}

pub fn request(
    api: &str,
    token: Option<&str>,
    method: &str,
    path: &str,
    body: Option<&Value>,
) -> Result<Value> {
    let ep = parse_api(api)?;
    let mut stream = TcpStream::connect(&ep.host_port).with_context(|| {
        format!(
            "API 서버({})에 연결할 수 없습니다. `tide serve`가 실행 중인지 확인하세요.",
            ep.host_port
        )
    })?;
    stream.set_read_timeout(read_timeout(method, path))?;
    stream.set_write_timeout(Some(Duration::from_secs(30)))?;

    let body_bytes = match body {
        Some(v) => serde_json::to_vec(v)?,
        None => Vec::new(),
    };
    let full_path = format!("{}/api{}", ep.base, path);
    let mut req = format!(
        "{method} {full_path} HTTP/1.1\r\nHost: {}\r\nConnection: close\r\nAccept: application/json\r\nContent-Type: application/json\r\nContent-Length: {}\r\n",
        ep.host_port,
        body_bytes.len()
    );
    if let Some(t) = token.filter(|t| !t.is_empty()) {
        req.push_str(&format!("Authorization: Bearer {t}\r\n"));
    }
    req.push_str("\r\n");
    stream.write_all(req.as_bytes())?;
    if !body_bytes.is_empty() {
        stream.write_all(&body_bytes)?;
    }
    stream.flush()?;

    let mut buf = Vec::new();
    stream.read_to_end(&mut buf)?;
    parse_response(&buf)
}

fn split_at_marker<'a>(bytes: &'a [u8], marker: &[u8]) -> Result<(&'a [u8], &'a [u8])> {
    let index = bytes
        .windows(marker.len())
        .position(|s| s == marker)
        .ok_or_else(|| anyhow!("불완전한 HTTP 응답"))?;
    Ok((&bytes[..index], &bytes[index + marker.len()..]))
}

fn parse_response(buf: &[u8]) -> Result<Value> {
    let (head, body) = split_at_marker(buf, b"\r\n\r\n")?;
    let head = std::str::from_utf8(head).context("잘못된 HTTP 헤더")?;
    let status = head
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|c| c.parse::<u16>().ok())
        .ok_or_else(|| anyhow!("HTTP 상태 코드를 읽을 수 없습니다"))?;
    let header = |name: &str| {
        head.lines()
            .filter_map(|l| l.split_once(':'))
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.trim())
    };
    // Chunk lengths count octets. A Korean character can cross a boundary;
    // decoding must happen after reassembly.
    let decoded;
    let body = if header("transfer-encoding").is_some_and(|s| {
        s.split(',')
            .any(|v| v.trim().eq_ignore_ascii_case("chunked"))
    }) {
        decoded = decode_chunked(body)?;
        decoded.as_slice()
    } else {
        if let Some(length) = header("content-length") {
            if length.parse::<usize>()? != body.len() {
                bail!("HTTP 응답 길이가 일치하지 않습니다");
            }
        }
        body
    };
    if !(200..300).contains(&status) {
        let json = serde_json::from_slice::<Value>(body).ok();
        let msg = json
            .as_ref()
            .and_then(|v| v["error"]["message"].as_str())
            .map(str::to_owned)
            .unwrap_or_else(|| String::from_utf8_lossy(body).into_owned());
        bail!("API 오류 (HTTP {status}): {msg}");
    }
    if status == 204 && body.is_empty() {
        return Ok(Value::Null);
    }
    serde_json::from_slice(body).context("API 응답이 올바른 JSON이 아닙니다")
}

fn decode_chunked(mut rest: &[u8]) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    loop {
        let (line, after) = split_at_marker(rest, b"\r\n")?;
        let size = std::str::from_utf8(line)?
            .split(';')
            .next()
            .unwrap_or("")
            .trim();
        let len = usize::from_str_radix(size, 16).context("잘못된 HTTP 청크 길이")?;
        if len == 0 {
            // A zero chunk is followed by optional trailers and an empty line.
            let mut trailers = after;
            loop {
                let (line, more) = split_at_marker(trailers, b"\r\n")?;
                if line.is_empty() {
                    return Ok(out);
                }
                trailers = more;
            }
        }
        let (data, tail) = after
            .split_at_checked(len)
            .ok_or_else(|| anyhow!("불완전한 HTTP 청크"))?;
        rest = tail
            .strip_prefix(b"\r\n")
            .ok_or_else(|| anyhow!("HTTP 청크 구분자가 없습니다"))?;
        out.extend_from_slice(data);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unicode_can_span_http_chunks() {
        let bytes = r#"{"name":"문서"}"#.as_bytes();
        let mut wire = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n".to_vec();
        for part in bytes.chunks(5) {
            wire.extend_from_slice(format!("{:x}\r\n", part.len()).as_bytes());
            wire.extend_from_slice(part);
            wire.extend_from_slice(b"\r\n");
        }
        wire.extend_from_slice(b"0\r\n\r\n");
        assert_eq!(parse_response(&wire).unwrap()["name"], "문서");
    }

    #[test]
    fn incomplete_api_responses_are_errors() {
        for body in [
            "Transfer-Encoding: chunked\r\n\r\n4\r\n{}",
            "Content-Length: 8\r\n\r\n{}",
            "Content-Length: 3\r\n\r\n{..",
        ] {
            assert!(parse_response(format!("HTTP/1.1 200 OK\r\n{body}").as_bytes()).is_err());
        }
    }
}
