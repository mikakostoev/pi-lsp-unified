//! LSP base-protocol framing: `Content-Length: N\r\n\r\n<body>`.
//! Reads work on any chunk boundaries (byte-at-a-time header scan).
//!
//! Hardening (audit): accept `\n\n`-terminated headers from sloppy servers;
//! a duplicate Content-Length is a protocol error; once a frame has started,
//! each subsequent read/header byte has a deadline and the whole frame has
//! an overall deadline, so a trickling server cannot pin the reader forever.
//! EOF at a frame boundary is clean; EOF mid-frame is an error.

use crate::error::{LspError, LspResult};
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncReadExt};

pub const MAX_FRAME_BYTES: usize = 16 * 1024 * 1024;
const MAX_HEADER_BYTES: usize = 8 * 1024;
/// Deadline for each read once a frame has started (header or body).
pub const FRAME_CHUNK_TIMEOUT: Duration = Duration::from_secs(30);
/// Overall deadline for one frame once its first byte arrived.
pub const FRAME_TOTAL_TIMEOUT: Duration = Duration::from_secs(120);

pub fn encode_frame(body: &[u8]) -> Vec<u8> {
    let mut out = format!("Content-Length: {}\r\n\r\n", body.len()).into_bytes();
    out.extend_from_slice(body);
    out
}

fn header_terminator_len(header: &[u8]) -> Option<usize> {
    if header.ends_with(b"\r\n\r\n") {
        Some(4)
    } else if header.ends_with(b"\n\n") {
        Some(2)
    } else {
        None
    }
}

/// Read one framed message. Returns Ok(None) on clean EOF at a frame boundary.
pub async fn read_frame<R: AsyncRead + Unpin>(r: &mut R) -> LspResult<Option<Vec<u8>>> {
    let mut header = Vec::with_capacity(128);
    let mut byte = [0u8; 1];
    let mut frame_started: Option<Instant> = None;
    loop {
        // First byte of a frame may block indefinitely (idle server);
        // everything after that is deadline-bound.
        let read = if frame_started.is_some() {
            match tokio::time::timeout(FRAME_CHUNK_TIMEOUT, r.read(&mut byte)).await {
                Ok(r) => r,
                Err(_) => return Err(LspError::protocol("timeout reading LSP frame header (trickling server?)")),
            }
        } else {
            r.read(&mut byte).await
        }?;
        if read == 0 {
            if header.is_empty() {
                return Ok(None);
            }
            return Err(LspError::protocol("EOF inside LSP frame header"));
        }
        if frame_started.is_none() {
            frame_started = Some(Instant::now());
        }
        if frame_started.map(|t| t.elapsed() > FRAME_TOTAL_TIMEOUT).unwrap_or(false) {
            return Err(LspError::protocol("LSP frame exceeded total deadline"));
        }
        header.push(byte[0]);
        if header.len() > MAX_HEADER_BYTES {
            return Err(LspError::protocol("LSP frame header too large"));
        }
        if header_terminator_len(&header).is_some() {
            break;
        }
    }
    let header_str = String::from_utf8_lossy(&header);
    let mut len: Option<usize> = None;
    for line in header_str.split(['\r', '\n']).filter(|l| !l.is_empty()) {
        let mut parts = line.splitn(2, ':');
        let key = parts.next().unwrap_or("").trim().to_ascii_lowercase();
        if key == "content-length" {
            if len.is_some() {
                return Err(LspError::protocol("duplicate Content-Length header"));
            }
            let val = parts.next().unwrap_or("").trim();
            len = val.parse::<usize>().ok();
        }
    }
    let len = len.ok_or_else(|| LspError::protocol("missing/invalid Content-Length"))?;
    if len > MAX_FRAME_BYTES {
        return Err(LspError::protocol(format!("LSP frame too large: {len} bytes")));
    }
    if len == 0 {
        return Ok(Some(Vec::new()));
    }
    let mut body = vec![0u8; len];
    // chunked read with per-chunk deadline (read_exact has none)
    let started = frame_started.unwrap_or_else(Instant::now);
    let mut filled = 0usize;
    while filled < len {
        if started.elapsed() > FRAME_TOTAL_TIMEOUT {
            return Err(LspError::protocol("LSP frame body exceeded total deadline"));
        }
        match tokio::time::timeout(FRAME_CHUNK_TIMEOUT, r.read(&mut body[filled..])).await {
            Ok(Ok(0)) => return Err(LspError::protocol("EOF inside LSP frame body")),
            Ok(Ok(n)) => filled += n,
            Ok(Err(e)) => return Err(LspError::from(e)),
            Err(_) => return Err(LspError::protocol("timeout reading LSP frame body (trickling server?)")),
        }
    }
    Ok(Some(body))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::BufReader;

    #[tokio::test]
    async fn roundtrip_unicode() {
        let body = "{\"text\":\"привет 😀\"}".as_bytes();
        let framed = encode_frame(body);
        let mut r = BufReader::new(&framed[..]);
        let got = read_frame(&mut r).await.unwrap().unwrap();
        assert_eq!(got, body);
    }

    #[tokio::test]
    async fn coalesced_frames() {
        let mut data = encode_frame(b"{\"a\":1}");
        data.extend(encode_frame(b"{\"b\":2}"));
        let mut r = BufReader::new(&data[..]);
        assert_eq!(read_frame(&mut r).await.unwrap().unwrap(), b"{\"a\":1}");
        assert_eq!(read_frame(&mut r).await.unwrap().unwrap(), b"{\"b\":2}");
        assert!(read_frame(&mut r).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn missing_length_errors() {
        let data = b"Content-Type: x\r\n\r\n{}";
        let mut r = BufReader::new(&data[..]);
        assert!(read_frame(&mut r).await.is_err());
    }

    #[tokio::test]
    async fn case_insensitive_header() {
        let data = b"content-LENGTH: 2\r\n\r\n{}";
        let mut r = BufReader::new(&data[..]);
        assert_eq!(read_frame(&mut r).await.unwrap().unwrap(), b"{}");
    }

    #[tokio::test]
    async fn lf_only_header_accepted() {
        let data = b"Content-Length: 2\n\n{}";
        let mut r = BufReader::new(&data[..]);
        assert_eq!(read_frame(&mut r).await.unwrap().unwrap(), b"{}");
    }

    #[tokio::test]
    async fn duplicate_content_length_rejected() {
        let data = b"Content-Length: 2\r\nContent-Length: 2\r\n\r\n{}";
        let mut r = BufReader::new(&data[..]);
        assert!(read_frame(&mut r).await.is_err());
    }

    #[tokio::test]
    async fn oversize_rejected() {
        let data = format!("Content-Length: {}\r\n\r\n", MAX_FRAME_BYTES + 1).into_bytes();
        let mut r = BufReader::new(&data[..]);
        assert!(read_frame(&mut r).await.is_err());
    }
}
