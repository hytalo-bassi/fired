//! Control socket client used by `firedctl`.

use std::path::{Path, PathBuf};
use std::time::Duration;

use thiserror::Error;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixStream;

use super::protocol::{ControlRequest, ControlResponse, CONTROL_VERSION};

/// Control client failure.
#[derive(Debug, Error)]
pub enum ClientError {
    /// The socket could not be reached.
    #[error("cannot connect to the fired control socket at {path}: {source}")]
    Connect {
        /// Socket path.
        path: PathBuf,
        /// Underlying error.
        #[source]
        source: std::io::Error,
    },
    /// Protocol I/O failed.
    #[error("control socket I/O failed: {0}")]
    Io(#[from] std::io::Error),
    /// The frame exceeded the configured limit.
    #[error("control response is {actual} bytes, exceeding the {maximum}-byte limit")]
    FrameTooLarge {
        /// Observed length.
        actual: usize,
        /// Maximum accepted length.
        maximum: usize,
    },
    /// JSON encoding or decoding failed.
    #[error("control protocol JSON error: {0}")]
    Json(#[from] serde_json::Error),
    /// The response was not a valid envelope.
    #[error("control response used protocol version {actual}, expected {expected}")]
    Version {
        /// Observed version.
        actual: u32,
        /// Expected version.
        expected: u32,
    },
    /// The daemon returned a structured error.
    #[error("{code}: {message}")]
    Remote {
        /// Stable error code.
        code: String,
        /// Human-readable message.
        message: String,
    },
    /// The daemon did not answer in time.
    #[error("control request timed out")]
    Timeout,
}

/// A connected control client.
#[derive(Debug)]
pub struct ControlClient {
    stream: UnixStream,
    next_id: u64,
    maximum_frame: usize,
}

impl ControlClient {
    /// Connect to a daemon control socket.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::Connect`] when the socket is unavailable.
    pub async fn connect(path: &Path, maximum_frame: usize) -> Result<Self, ClientError> {
        let stream = UnixStream::connect(path)
            .await
            .map_err(|source| ClientError::Connect {
                path: path.to_path_buf(),
                source,
            })?;
        Ok(Self {
            stream,
            next_id: 1,
            maximum_frame,
        })
    }

    /// Send one request and wait for its response.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] for transport, framing, protocol, timeout, or
    /// remote errors.
    pub async fn call(
        &mut self,
        method: &str,
        params: serde_json::Value,
        timeout: Duration,
    ) -> Result<serde_json::Value, ClientError> {
        let id = self.next_id;
        self.next_id = self.next_id.saturating_add(1);
        let request = ControlRequest {
            version: CONTROL_VERSION,
            id,
            method: method.to_string(),
            params,
        };
        let encoded = serde_json::to_vec(&request)?;
        let length = match u32::try_from(encoded.len()) {
            Ok(length) => length,
            Err(_) => {
                return Err(ClientError::FrameTooLarge {
                    actual: encoded.len(),
                    maximum: u32::MAX as usize,
                })
            }
        };
        let write = tokio::time::timeout(timeout, async {
            self.stream.write_all(&length.to_be_bytes()).await?;
            self.stream.write_all(&encoded).await?;
            self.stream.flush().await
        });
        match write.await {
            Ok(result) => result?,
            Err(_) => return Err(ClientError::Timeout),
        }

        let read =
            tokio::time::timeout(timeout, read_response(&mut self.stream, self.maximum_frame));
        let response = match read.await {
            Ok(result) => result?,
            Err(_) => return Err(ClientError::Timeout),
        };
        if response.version != CONTROL_VERSION {
            return Err(ClientError::Version {
                actual: response.version,
                expected: CONTROL_VERSION,
            });
        }
        if response.id != id {
            return Err(ClientError::Remote {
                code: "id_mismatch".to_string(),
                message: format!("response id {} does not match request id {id}", response.id),
            });
        }
        if response.ok {
            Ok(response.result.unwrap_or(serde_json::Value::Null))
        } else {
            let error = response.error.unwrap_or(super::protocol::ControlErrorBody {
                code: "unknown".to_string(),
                message: "daemon returned an unspecified error".to_string(),
            });
            Err(ClientError::Remote {
                code: error.code,
                message: error.message,
            })
        }
    }
}

async fn read_response(
    stream: &mut UnixStream,
    maximum: usize,
) -> Result<ControlResponse, ClientError> {
    let mut length = [0_u8; 4];
    stream.read_exact(&mut length).await?;
    let length = u32::from_be_bytes(length) as usize;
    if length == 0 || length > maximum {
        return Err(ClientError::FrameTooLarge {
            actual: length,
            maximum,
        });
    }
    let mut frame = vec![0_u8; length];
    stream.read_exact(&mut frame).await?;
    Ok(serde_json::from_slice(&frame)?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::ControlSettings;
    use crate::control::protocol::{PendingRequest, CONTROL_VERSION};
    use crate::control::server::ControlServer;
    use tokio::sync::mpsc;

    fn settings() -> ControlSettings {
        ControlSettings {
            max_connections: 2,
            max_frame_bytes: 1024,
            read_timeout_ms: 2000,
        }
    }

    #[tokio::test]
    async fn client_round_trips_success_and_remote_errors() {
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("control.sock");
        let (sender, mut receiver) = mpsc::channel(8);
        let server = ControlServer::bind(&path, settings(), sender).expect("bind");
        let runtime = tokio::spawn(async move {
            while let Some(PendingRequest { request, reply }) = receiver.recv().await {
                let response = if request.method == "status" {
                    ControlResponse::success(request.id, serde_json::json!({"running": true}))
                } else {
                    ControlResponse::failure(request.id, "invalid_request", "unknown")
                };
                let _ = reply.send(response);
            }
        });
        let mut client = ControlClient::connect(&path, 1024).await.expect("connect");
        let result = client
            .call("status", serde_json::json!({}), Duration::from_secs(1))
            .await
            .expect("status");
        assert_eq!(result, serde_json::json!({"running": true}));
        let error = client
            .call("nope", serde_json::Value::Null, Duration::from_secs(1))
            .await
            .expect_err("remote error");
        assert!(matches!(error, ClientError::Remote { .. }));
        runtime.abort();
        server.shutdown();
    }

    #[tokio::test]
    async fn connect_failure_is_explicit() {
        let error = ControlClient::connect(Path::new("/nonexistent/fired.sock"), 1024)
            .await
            .expect_err("missing");
        assert!(matches!(error, ClientError::Connect { .. }));
    }

    #[test]
    fn error_messages_are_useful() {
        let errors = [
            ClientError::FrameTooLarge {
                actual: 4,
                maximum: 2,
            },
            ClientError::Version {
                actual: 2,
                expected: CONTROL_VERSION,
            },
            ClientError::Timeout,
            ClientError::Remote {
                code: "x".into(),
                message: "y".into(),
            },
        ];
        for error in errors {
            assert!(!error.to_string().is_empty());
        }
    }

    async fn connect_to_fake(path: &Path) -> ControlClient {
        ControlClient::connect(path, 1024).await.expect("connect")
    }

    fn write_frame(stream: &UnixStream, body: &[u8]) {
        let mut frame = Vec::with_capacity(4 + body.len());
        frame.extend_from_slice(&u32::try_from(body.len()).expect("length").to_be_bytes());
        frame.extend_from_slice(body);
        // The test server writes synchronously via std to avoid another await
        // point; the socket is already connected.
        let _ = stream.try_write(&frame);
    }

    #[tokio::test]
    async fn client_rejects_version_and_identifier_mismatches() {
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("control.sock");
        let listener = tokio::net::UnixListener::bind(&path).expect("bind");
        let server = tokio::spawn(async move {
            if let Ok((stream, _)) = listener.accept().await {
                let response = serde_json::json!({
                    "version": CONTROL_VERSION + 1,
                    "id": 1,
                    "ok": true
                });
                write_frame(&stream, &serde_json::to_vec(&response).expect("encode"));
            }
        });
        let mut client = connect_to_fake(&path).await;
        let error = client
            .call("status", serde_json::json!({}), Duration::from_secs(1))
            .await
            .expect_err("version mismatch");
        assert!(matches!(error, ClientError::Version { .. }));
        server.abort();

        let path = temp.path().join("control2.sock");
        let listener = tokio::net::UnixListener::bind(&path).expect("bind");
        let server = tokio::spawn(async move {
            if let Ok((stream, _)) = listener.accept().await {
                let response = serde_json::json!({
                    "version": CONTROL_VERSION,
                    "id": 999,
                    "ok": true
                });
                write_frame(&stream, &serde_json::to_vec(&response).expect("encode"));
            }
        });
        let mut client = connect_to_fake(&path).await;
        let error = client
            .call("status", serde_json::json!({}), Duration::from_secs(1))
            .await
            .expect_err("id mismatch");
        assert!(matches!(error, ClientError::Remote { .. }));
        server.abort();
    }

    #[tokio::test]
    async fn client_enforces_frames_and_timeouts() {
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("control.sock");
        let listener = tokio::net::UnixListener::bind(&path).expect("bind");
        let server = tokio::spawn(async move {
            if let Ok((stream, _)) = listener.accept().await {
                // Zero length is never a valid frame.
                let _ = stream.try_write(&0_u32.to_be_bytes());
            }
        });
        let mut client = connect_to_fake(&path).await;
        let error = client
            .call("status", serde_json::json!({}), Duration::from_secs(1))
            .await
            .expect_err("empty frame");
        assert!(matches!(error, ClientError::FrameTooLarge { .. }));
        server.abort();

        let path = temp.path().join("control2.sock");
        let listener = tokio::net::UnixListener::bind(&path).expect("bind");
        let server = tokio::spawn(async move {
            if let Ok((_stream, _)) = listener.accept().await {
                tokio::time::sleep(Duration::from_secs(5)).await;
            }
        });
        let mut client = connect_to_fake(&path).await;
        let error = client
            .call("status", serde_json::json!({}), Duration::from_millis(50))
            .await
            .expect_err("timeout");
        assert!(matches!(error, ClientError::Timeout));
        server.abort();
    }
}
