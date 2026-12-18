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
    stream.set_read_timeout(Some(Duration::from_secs(120)))?;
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

fn parse_response(buf: &[u8]) -> Result<Value> {
    let text = String::from_utf8_lossy(buf);
    let (head, body) = text
        .split_once("\r\n\r\n")
        .ok_or_else(|| anyhow!("잘못된 HTTP 응답"))?;
    let status = head
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|c| c.parse::<u16>().ok())
        .ok_or_else(|| anyhow!("HTTP 상태 코드를 읽을 수 없습니다"))?;
    let is_chunked = head.lines().any(|l| {
        l.to_ascii_lowercase().starts_with("transfer-encoding:")
            && l.to_ascii_lowercase().contains("chunked")
    });
    let body = if is_chunked {
        decode_chunked(body)?
    } else {
        body.to_string()
    };
    let json: Value = serde_json::from_str(&body).unwrap_or(Value::String(body));
    if status >= 400 {
        let msg = json
            .get("error")
            .and_then(|e| e.get("message"))
            .and_then(|m| m.as_str())
            .map(|s| s.to_string())
            .unwrap_or_else(|| json.to_string());
        bail!("API 오류 (HTTP {status}): {msg}");
    }
    Ok(json)
}

fn decode_chunked(body: &str) -> Result<String> {
    let mut out = String::new();
    let mut rest = body;
    while let Some((len_line, after)) = rest.split_once("\r\n") {
        let len = usize::from_str_radix(len_line.trim().split(';').next().unwrap_or("0"), 16)
            .map_err(|_| anyhow!("chunked 응답 해석 실패"))?;
        if len == 0 {
            break;
        }
        if after.len() < len {
            out.push_str(after);
            break;
        }
        out.push_str(&after[..len]);
        rest = after[len..].strip_prefix("\r\n").unwrap_or(&after[len..]);
    }
    Ok(out)
}
