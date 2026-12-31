use std::error::Error;
use std::fmt;
use std::future::Future;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::task::JoinHandle;

use crate::storage::{ObjectChunkStream, StorageError};

pub const MAX_INSTREAM_CHUNK_BYTES: usize = 64 * 1024;
pub const MAGIC_HEADER_CAPTURE_BYTES: usize = 12;
const MAX_CLAMD_RESPONSE_BYTES: usize = 4096;
const EARLY_REPLY_WAIT: Duration = Duration::from_millis(500);

struct AbortOnDrop(JoinHandle<Result<String, ClamdError>>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StreamScanOutcome {
    Clean {
        size_bytes: u64,
        header_bytes: Vec<u8>,
    },
    Infected {
        signature: String,
        size_bytes: u64,
        header_bytes: Vec<u8>,
    },
    ClamdSizeLimitExceeded {
        raw_response: String,
    },
    SizeOutOfRange {
        observed_bytes: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClamdError {
    Transient(String),
    PermanentStream(String),
}

impl fmt::Display for ClamdError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Transient(msg) => write!(f, "transient clamd scan error: {msg}"),
            Self::PermanentStream(msg) => write!(f, "permanent stream read error: {msg}"),
        }
    }
}

impl Error for ClamdError {}

pub trait ClamdScanner: Send + Sync {
    fn scan_stream<S: ObjectChunkStream>(
        &self,
        stream: S,
        max_scan_size_bytes: u64,
    ) -> impl Future<Output = Result<StreamScanOutcome, ClamdError>> + Send;
}

#[derive(Debug, Clone)]
pub struct TcpClamdScanner {
    host: String,
    port: u16,
    timeout: Duration,
}

impl TcpClamdScanner {
    pub fn new(host: impl Into<String>, port: u16, timeout: Duration) -> Self {
        Self {
            host: host.into(),
            port,
            timeout,
        }
    }
}

impl ClamdScanner for TcpClamdScanner {
    async fn scan_stream<S: ObjectChunkStream>(
        &self,
        mut stream: S,
        max_scan_size_bytes: u64,
    ) -> Result<StreamScanOutcome, ClamdError> {
        if let Some(content_len) = stream.content_length()
            && (content_len == 0 || content_len > max_scan_size_bytes)
        {
            return Ok(StreamScanOutcome::SizeOutOfRange {
                observed_bytes: content_len,
            });
        }

        let host = self.host.clone();
        let port = self.port;
        tokio::time::timeout(self.timeout, async move {
            let mut tcp = TcpStream::connect((host.as_str(), port))
                .await
                .map_err(|err| {
                    ClamdError::Transient(format!(
                        "failed to connect to clamd at {host}:{port}: {err}"
                    ))
                })?;
            let _ = tcp.set_nodelay(true);

            tcp.write_all(b"zINSTREAM\0")
                .await
                .map_err(|err| ClamdError::Transient(format!("failed to send zINSTREAM: {err}")))?;

            let (mut reader, mut writer) = tcp.into_split();
            let mut reply_guard =
                AbortOnDrop(tokio::spawn(async move { read_clamd_reply(&mut reader).await }));

            let mut total_bytes: u64 = 0;
            let mut header_bytes = Vec::with_capacity(MAGIC_HEADER_CAPTURE_BYTES);

            while let Some(chunk) = stream.next_chunk().await.map_err(map_stream_error)? {
                if chunk.is_empty() {
                    continue;
                }
                if header_bytes.len() < MAGIC_HEADER_CAPTURE_BYTES {
                    let remaining = MAGIC_HEADER_CAPTURE_BYTES - header_bytes.len();
                    let take = remaining.min(chunk.len());
                    header_bytes.extend_from_slice(&chunk[..take]);
                }

                total_bytes = total_bytes.saturating_add(chunk.len() as u64);
                if total_bytes > max_scan_size_bytes {
                    return Ok(StreamScanOutcome::SizeOutOfRange {
                        observed_bytes: total_bytes,
                    });
                }

                for frame in chunk.chunks(MAX_INSTREAM_CHUNK_BYTES) {
                    let frame_len = u32::try_from(frame.len()).unwrap_or(u32::MAX);
                    tokio::select! {
                        biased;
                        join_res = &mut reply_guard.0 => {
                            let early_reply = join_res.map_err(|err| {
                                ClamdError::Transient(format!("clamd reader task failed: {err}"))
                            })??;
                            return parse_early_clamd_reply(&early_reply, total_bytes, &header_bytes);
                        }
                        write_res = write_instream_frame(&mut writer, frame_len, frame) => {
                            if let Err(write_err) = write_res {
                                if let Ok(Ok(Ok(early_reply))) =
                                    tokio::time::timeout(EARLY_REPLY_WAIT, &mut reply_guard.0).await
                                {
                                    return parse_early_clamd_reply(
                                        &early_reply,
                                        total_bytes,
                                        &header_bytes,
                                    );
                                }
                                return Err(ClamdError::Transient(format!(
                                    "failed to write INSTREAM chunk to clamd: {write_err}"
                                )));
                            }
                        }
                    }
                }
            }

            if total_bytes == 0 {
                return Ok(StreamScanOutcome::SizeOutOfRange { observed_bytes: 0 });
            }

            if let Err(eof_err) = write_eof_and_flush(&mut writer).await {
                if let Ok(Ok(Ok(early_reply))) =
                    tokio::time::timeout(EARLY_REPLY_WAIT, &mut reply_guard.0).await
                {
                    return parse_early_clamd_reply(&early_reply, total_bytes, &header_bytes);
                }
                return Err(ClamdError::Transient(format!(
                    "failed to send INSTREAM EOF frame to clamd: {eof_err}"
                )));
            }

            let reply = (&mut reply_guard.0).await.map_err(|err| {
                ClamdError::Transient(format!("clamd reader task failed: {err}"))
            })??;
            parse_clamd_reply(&reply, total_bytes, &header_bytes)
        })
        .await
        .map_err(|_| {
            ClamdError::Transient(format!(
                "clamd scan timed out after {}s",
                self.timeout.as_secs()
            ))
        })?
    }
}

fn map_stream_error(err: StorageError) -> ClamdError {
    if err.is_permanent() {
        ClamdError::PermanentStream(err.to_string())
    } else {
        ClamdError::Transient(err.to_string())
    }
}

async fn write_instream_frame(
    tcp: &mut OwnedWriteHalf,
    frame_len: u32,
    frame: &[u8],
) -> std::io::Result<()> {
    tcp.write_all(&frame_len.to_be_bytes()).await?;
    tcp.write_all(frame).await
}

async fn write_eof_and_flush(tcp: &mut OwnedWriteHalf) -> std::io::Result<()> {
    tcp.write_all(&0u32.to_be_bytes()).await?;
    tcp.flush().await
}

async fn read_clamd_reply(tcp: &mut OwnedReadHalf) -> Result<String, ClamdError> {
    let mut buf = Vec::with_capacity(128);
    let mut byte = [0u8; 1];

    while buf.len() < MAX_CLAMD_RESPONSE_BYTES {
        let n = tcp
            .read(&mut byte)
            .await
            .map_err(|err| ClamdError::Transient(format!("failed to read clamd reply: {err}")))?;
        if n == 0 {
            break;
        }
        if byte[0] == 0 || byte[0] == b'\n' {
            break;
        }
        buf.push(byte[0]);
    }

    let text = String::from_utf8(buf)
        .map_err(|err| ClamdError::Transient(format!("invalid UTF-8 from clamd: {err}")))?;
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Err(ClamdError::Transient(
            "clamd closed connection with empty reply".to_owned(),
        ));
    }
    Ok(trimmed.to_owned())
}

fn parse_early_clamd_reply(
    reply: &str,
    size_bytes: u64,
    header_bytes: &[u8],
) -> Result<StreamScanOutcome, ClamdError> {
    let verdict = parse_clamd_reply(reply, size_bytes, header_bytes)?;
    match verdict {
        StreamScanOutcome::Infected { .. } | StreamScanOutcome::ClamdSizeLimitExceeded { .. } => {
            Ok(verdict)
        }
        StreamScanOutcome::Clean { .. } | StreamScanOutcome::SizeOutOfRange { .. } => {
            Err(ClamdError::Transient(format!(
                "unexpected premature response from clamd before EOF: '{reply}'"
            )))
        }
    }
}

pub fn parse_clamd_reply(
    reply: &str,
    size_bytes: u64,
    header_bytes: &[u8],
) -> Result<StreamScanOutcome, ClamdError> {
    let trimmed = reply.trim().trim_end_matches('\0').trim();
    if trimmed == "stream: OK" {
        return Ok(StreamScanOutcome::Clean {
            size_bytes,
            header_bytes: header_bytes.to_vec(),
        });
    }
    if trimmed.contains("INSTREAM size limit exceeded") {
        return Ok(StreamScanOutcome::ClamdSizeLimitExceeded {
            raw_response: trimmed.to_owned(),
        });
    }
    if let Some(after_prefix) = trimmed.strip_prefix("stream:")
        && let Some(raw_sig) = after_prefix.trim().strip_suffix("FOUND")
    {
        let signature = raw_sig.trim();
        if !signature.is_empty() && !signature.ends_with("ERROR") {
            return Ok(StreamScanOutcome::Infected {
                signature: signature.to_owned(),
                size_bytes,
                header_bytes: header_bytes.to_vec(),
            });
        }
    }

    Err(ClamdError::Transient(format!(
        "unexpected or error response from clamd: '{trimmed}'"
    )))
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::{
        ClamdError, ClamdScanner, MAX_INSTREAM_CHUNK_BYTES, StreamScanOutcome, TcpClamdScanner,
    };
    use crate::storage::VecChunkStream;

    /// Dynamically assembles the 68-byte EICAR test payload in memory without storing
    /// a plain literal or touching disk so Windows Defender never quarantines workspace files.
    pub(crate) fn build_dynamic_eicar_bytes() -> Vec<u8> {
        let parts: [&[u8]; 4] = [
            b"X5O!P%@AP[4\\PZX54(P^)7CC)7}",
            b"$EICAR",
            b"-STANDARD-ANTIVIRUS-TEST-FILE!",
            b"$H+H*",
        ];
        let assembled = parts.concat();
        assert_eq!(assembled.len(), 68);
        assembled
    }

    async fn spawn_mock_clamd(mode: &'static str) -> u16 {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind clamd");
        let port = listener.local_addr().expect("addr").port();

        tokio::spawn(async move {
            let Ok((mut sock, _)) = listener.accept().await else {
                return;
            };
            let mut cmd = [0u8; 10];
            if sock.read_exact(&mut cmd).await.is_err() {
                return;
            }
            assert_eq!(&cmd, b"zINSTREAM\0");

            if mode == "early_limit" {
                // Mirror real clamd: read the overflowing frame header/body before replying so
                // OS TCP stacks (especially Windows) do not RST the reply due to unread bytes.
                let mut len_buf = [0u8; 4];
                if sock.read_exact(&mut len_buf).await.is_ok() {
                    let frame_len = u32::from_be_bytes(len_buf) as usize;
                    if frame_len > 0 && frame_len <= MAX_INSTREAM_CHUNK_BYTES {
                        let mut frame = vec![0u8; frame_len];
                        let _ = sock.read_exact(&mut frame).await;
                    }
                }
                let _ = sock
                    .write_all(b"INSTREAM size limit exceeded. ERROR\0")
                    .await;
                let _ = sock.flush().await;
                let _ = sock.shutdown().await;
                // Drain incoming bytes until EOF so Windows loopback does not send TCP RST
                // before the client finishes reading the early size-limit reply.
                let mut drain = [0u8; 4096];
                let _ = tokio::time::timeout(Duration::from_millis(500), async {
                    while sock.read(&mut drain).await.is_ok_and(|n| n > 0) {}
                })
                .await;
                return;
            }
            if mode == "hang" {
                tokio::time::sleep(Duration::from_secs(5)).await;
                return;
            }
            if mode == "disconnect" {
                return;
            }

            let mut received = Vec::new();
            loop {
                let mut len_buf = [0u8; 4];
                if sock.read_exact(&mut len_buf).await.is_err() {
                    return;
                }
                let frame_len = u32::from_be_bytes(len_buf) as usize;
                if frame_len == 0 {
                    break;
                }
                assert!(
                    frame_len <= MAX_INSTREAM_CHUNK_BYTES,
                    "frame exceeded 64 KiB"
                );
                let mut chunk = vec![0u8; frame_len];
                if sock.read_exact(&mut chunk).await.is_err() {
                    return;
                }
                received.extend_from_slice(&chunk);
            }

            let eicar = build_dynamic_eicar_bytes();
            let reply: &[u8] = if mode == "error" {
                b"stream: internal scanner failure ERROR\0"
            } else if received == eicar {
                b"stream: Win.Test.EICAR_HDB-1 FOUND\0"
            } else {
                b"stream: OK\0"
            };
            let _ = sock.write_all(reply).await;
        });

        port
    }

    #[tokio::test]
    async fn scans_multi_chunk_clean_payload_and_captures_magic_header() {
        let port = spawn_mock_clamd("normal").await;
        let scanner = TcpClamdScanner::new("127.0.0.1", port, Duration::from_secs(5));

        let mut payload = b"\x89PNG\r\n\x1a\n".to_vec();
        payload.resize(150_000, 0xAB);
        let stream = VecChunkStream::from_bytes(&payload, 150_000);

        let outcome = scanner
            .scan_stream(stream, 10 * 1024 * 1024)
            .await
            .expect("clean scan");
        assert_eq!(
            outcome,
            StreamScanOutcome::Clean {
                size_bytes: 150_000,
                header_bytes: b"\x89PNG\r\n\x1a\n\xAB\xAB\xAB\xAB".to_vec(),
            }
        );
    }

    #[tokio::test]
    async fn detects_dynamic_in_memory_eicar_signature() {
        let port = spawn_mock_clamd("normal").await;
        let scanner = TcpClamdScanner::new("127.0.0.1", port, Duration::from_secs(5));
        let eicar = build_dynamic_eicar_bytes();
        let stream = VecChunkStream::from_bytes(&eicar, 16);

        let outcome = scanner
            .scan_stream(stream, 1024)
            .await
            .expect("infected scan");
        match outcome {
            StreamScanOutcome::Infected {
                signature,
                size_bytes,
                header_bytes,
            } => {
                assert_eq!(signature, "Win.Test.EICAR_HDB-1");
                assert_eq!(size_bytes, 68);
                assert_eq!(header_bytes.len(), 12);
            }
            other => panic!("expected Infected outcome, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn handles_early_clamd_size_limit_and_local_size_bounds_and_transient_errors() {
        let port_limit = spawn_mock_clamd("early_limit").await;
        let scanner_limit = TcpClamdScanner::new("127.0.0.1", port_limit, Duration::from_secs(5));
        let big = vec![b'A'; 512 * 1024];
        let outcome = scanner_limit
            .scan_stream(VecChunkStream::from_bytes(&big, 128 * 1024), 1024 * 1024)
            .await
            .expect("early size limit verdict");
        assert!(matches!(
            outcome,
            StreamScanOutcome::ClamdSizeLimitExceeded { .. }
        ));

        let port_zero = spawn_mock_clamd("normal").await;
        let scanner_zero = TcpClamdScanner::new("127.0.0.1", port_zero, Duration::from_secs(5));
        let empty_unknown_len = VecChunkStream::from_results(None, vec![]);
        assert_eq!(
            scanner_zero
                .scan_stream(empty_unknown_len, 1024)
                .await
                .expect("zero size"),
            StreamScanOutcome::SizeOutOfRange { observed_bytes: 0 }
        );

        let port_overflow = spawn_mock_clamd("normal").await;
        let scanner_overflow =
            TcpClamdScanner::new("127.0.0.1", port_overflow, Duration::from_secs(5));
        let unknown_overflow =
            VecChunkStream::from_results(None, vec![Ok(vec![1u8; 60]), Ok(vec![2u8; 60])]);
        assert_eq!(
            scanner_overflow
                .scan_stream(unknown_overflow, 100)
                .await
                .expect("mid-stream size overflow"),
            StreamScanOutcome::SizeOutOfRange {
                observed_bytes: 120
            }
        );

        let port_err = spawn_mock_clamd("error").await;
        let scanner_err = TcpClamdScanner::new("127.0.0.1", port_err, Duration::from_secs(5));
        let err = scanner_err
            .scan_stream(VecChunkStream::from_bytes(b"hello", 5), 1024)
            .await;
        assert!(matches!(err, Err(ClamdError::Transient(_))));

        let port_hang = spawn_mock_clamd("hang").await;
        let scanner_hang = TcpClamdScanner::new("127.0.0.1", port_hang, Duration::from_millis(80));
        let hang_err = scanner_hang
            .scan_stream(VecChunkStream::from_bytes(b"hello", 5), 1024)
            .await;
        assert!(matches!(hang_err, Err(ClamdError::Transient(_))));
    }
}
