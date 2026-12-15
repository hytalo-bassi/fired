//! Private Unix control socket server.

use std::path::{Path, PathBuf};
use std::time::Duration;

use nix::unistd::geteuid;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{mpsc, Semaphore};

use crate::config::ControlSettings;

use super::protocol::{ControlRequest, ControlResponse, PendingRequest, CONTROL_VERSION};

/// Maximum accepted control frame length from configuration.
pub const ABSOLUTE_MAX_FRAME_BYTES: usize = 16 * 1024 * 1024;

/// A running control server.
#[derive(Debug)]
pub struct ControlServer {
    path: PathBuf,
    task: tokio::task::JoinHandle<()>,
}

impl ControlServer {
    /// Bind the control socket and start accepting connections.
    ///
    /// The parent directory and socket are private to the owning user. An
    /// existing socket is removed only at this point, after the daemon has
    /// acquired its instance lock.
    ///
    /// # Errors
    ///
    /// Returns I/O errors from creating the directory, removing a stale
    /// socket, binding, or setting permissions.
    pub fn bind(
        path: &Path,
        settings: ControlSettings,
        sender: mpsc::Sender<PendingRequest>,
    ) -> std::io::Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
            crate::execution::environment::set_private_directory_permissions(parent)?;
        }
        match std::fs::remove_file(path) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        let listener = UnixListener::bind(path)?;
        crate::execution::environment::set_private_file_permissions(path)?;
        let path = path.to_path_buf();
        let task_path = path.clone();
        let task = tokio::spawn(async move {
            accept_loop(listener, settings, sender, task_path).await;
        });
        Ok(Self { path, task })
    }

    /// Return the socket path.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Stop accepting connections and remove the socket.
    pub fn shutdown(self) {
        self.task.abort();
        let _ = std::fs::remove_file(&self.path);
    }
}

async fn accept_loop(
    listener: UnixListener,
    settings: ControlSettings,
    sender: mpsc::Sender<PendingRequest>,
    _path: PathBuf,
) {
    let semaphore = std::sync::Arc::new(Semaphore::new(settings.max_connections.max(1)));
    loop {
        let Ok((stream, _)) = listener.accept().await else {
            break;
        };
        let Ok(permit) = semaphore.clone().try_acquire_owned() else {
            // Over the connection bound: close immediately rather than
            // queueing unbounded connection state.
            drop(stream);
            continue;
        };
        let sender = sender.clone();
        tokio::spawn(async move {
            let _permit = permit;
            let _ = serve_connection(stream, settings, sender).await;
        });
    }
}

async fn serve_connection(
    mut stream: UnixStream,
    settings: ControlSettings,
    sender: mpsc::Sender<PendingRequest>,
) -> std::io::Result<()> {
    let credentials = stream.peer_cred()?;
    if credentials.uid() != geteuid().as_raw() {
        let response = ControlResponse::failure(0, "forbidden", "peer UID is not authorized");
        write_response(&mut stream, &response, settings.max_frame_bytes).await?;
        return Ok(());
    }
    let timeout = Duration::from_millis(settings.read_timeout_ms.max(1));
    loop {
        let frame =
            match tokio::time::timeout(timeout, read_frame(&mut stream, settings.max_frame_bytes))
                .await
            {
                Ok(Ok(Some(frame))) => frame,
                Ok(Ok(None)) => return Ok(()),
                Ok(Err(message)) => {
                    let response = ControlResponse::failure(0, "invalid_frame", message);
                    let _ = write_response(&mut stream, &response, settings.max_frame_bytes).await;
                    return Ok(());
                }
                Err(_) => return Ok(()),
            };
        let request: ControlRequest = match serde_json::from_slice(&frame) {
            Ok(request) => request,
            Err(error) => {
                let response = ControlResponse::failure(
                    0,
                    "invalid_request",
                    format!("request is not valid JSON: {error}"),
                );
                let _ = write_response(&mut stream, &response, settings.max_frame_bytes).await;
                continue;
            }
        };
        if request.version != CONTROL_VERSION {
            let response = ControlResponse::failure(
                request.id,
                "version_mismatch",
                format!(
                    "unsupported control protocol version {} (expected {CONTROL_VERSION})",
                    request.version
                ),
            );
            write_response(&mut stream, &response, settings.max_frame_bytes).await?;
            continue;
        }
        let (reply_sender, reply_receiver) = tokio::sync::oneshot::channel();
        if sender
            .send(PendingRequest {
                request: request.clone(),
                reply: reply_sender,
            })
            .await
            .is_err()
        {
            let response =
                ControlResponse::failure(request.id, "unavailable", "runtime is shutting down");
            write_response(&mut stream, &response, settings.max_frame_bytes).await?;
            return Ok(());
        }
        let response = match tokio::time::timeout(timeout, reply_receiver).await {
            Ok(Ok(response)) => response,
            Ok(Err(_)) => ControlResponse::failure(
                request.id,
                "unavailable",
                "runtime control handler stopped",
            ),
            Err(_) => ControlResponse::failure(
                request.id,
                "timeout",
                "runtime did not answer the control request",
            ),
        };
        write_response(&mut stream, &response, settings.max_frame_bytes).await?;
    }
}

async fn read_frame(stream: &mut UnixStream, maximum: usize) -> Result<Option<Vec<u8>>, String> {
    let mut length = [0_u8; 4];
    match stream.read_exact(&mut length).await {
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(error) if error.kind() == std::io::ErrorKind::ConnectionReset => return Ok(None),
        Err(error) => return Err(format!("failed to read frame length: {error}")),
    }
    let length = u32::from_be_bytes(length) as usize;
    if length == 0 {
        return Err("empty control frame".to_string());
    }
    let maximum = maximum.min(ABSOLUTE_MAX_FRAME_BYTES);
    if length > maximum {
        return Err(format!(
            "control frame is {length} bytes, exceeding the {maximum}-byte limit"
        ));
    }
    let mut frame = vec![0_u8; length];
    if let Err(error) = stream.read_exact(&mut frame).await {
        return Err(format!("failed to read control frame: {error}"));
    }
    Ok(Some(frame))
}

async fn write_response(
    stream: &mut UnixStream,
    response: &ControlResponse,
    maximum: usize,
) -> std::io::Result<()> {
    let encoded = match serde_json::to_vec(response) {
        Ok(encoded) => encoded,
        Err(error) => return Err(std::io::Error::new(std::io::ErrorKind::InvalidData, error)),
    };
    let maximum = maximum.min(ABSOLUTE_MAX_FRAME_BYTES);
    if encoded.len() > maximum {
        let fallback = ControlResponse::failure(
            response.id,
            "response_too_large",
            "control response exceeded the frame limit",
        );
        let encoded = match serde_json::to_vec(&fallback) {
            Ok(encoded) => encoded,
            Err(error) => return Err(std::io::Error::new(std::io::ErrorKind::InvalidData, error)),
        };
        return write_frame(stream, &encoded).await;
    }
    write_frame(stream, &encoded).await
}

async fn write_frame(stream: &mut UnixStream, frame: &[u8]) -> std::io::Result<()> {
    let Ok(length) = u32::try_from(frame.len()) else {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "frame too large",
        ));
    };
    stream.write_all(&length.to_be_bytes()).await?;
    stream.write_all(frame).await?;
    stream.flush().await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn settings(max_frame_bytes: usize) -> ControlSettings {
        ControlSettings {
            max_connections: 2,
            max_frame_bytes,
            read_timeout_ms: 2000,
        }
    }

    #[tokio::test]
    async fn frames_round_trip_and_errors_are_typed() {
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("control.sock");
        let (sender, mut receiver) = mpsc::channel(8);
        let server = ControlServer::bind(&path, settings(1024), sender).expect("bind");
        assert_eq!(server.path(), path.as_path());
        let runtime = tokio::spawn(async move {
            while let Some(pending) = receiver.recv().await {
                let response = match pending.request.method.as_str() {
                    "status" => ControlResponse::success(
                        pending.request.id,
                        serde_json::json!({"status": "running"}),
                    ),
                    _ => ControlResponse::failure(
                        pending.request.id,
                        "invalid_request",
                        "unknown method",
                    ),
                };
                let _ = pending.reply.send(response);
            }
        });
        let mut stream = UnixStream::connect(&path).await.expect("connect");
        let request = ControlRequest {
            version: CONTROL_VERSION,
            id: 1,
            method: "status".into(),
            params: serde_json::json!({}),
        };
        let bytes = serde_json::to_vec(&request).expect("encode");
        write_frame(&mut stream, &bytes).await.expect("write");
        let frame = read_frame(&mut stream, 1024)
            .await
            .expect("read")
            .expect("frame");
        let response: ControlResponse = serde_json::from_slice(&frame).expect("decode");
        assert!(response.ok);
        assert_eq!(response.id, 1);

        let unknown = ControlRequest {
            version: CONTROL_VERSION,
            id: 2,
            method: "nope".into(),
            params: serde_json::Value::Null,
        };
        write_frame(&mut stream, &serde_json::to_vec(&unknown).expect("encode"))
            .await
            .expect("write");
        let frame = read_frame(&mut stream, 1024)
            .await
            .expect("read")
            .expect("frame");
        let response: ControlResponse = serde_json::from_slice(&frame).expect("decode");
        assert!(!response.ok);
        assert_eq!(
            response.error.as_ref().map(|error| error.code.as_str()),
            Some("invalid_request")
        );

        let mismatch = ControlRequest {
            version: 99,
            id: 3,
            method: "status".into(),
            params: serde_json::json!({}),
        };
        write_frame(&mut stream, &serde_json::to_vec(&mismatch).expect("encode"))
            .await
            .expect("write");
        let frame = read_frame(&mut stream, 1024)
            .await
            .expect("read")
            .expect("frame");
        let response: ControlResponse = serde_json::from_slice(&frame).expect("decode");
        assert!(!response.ok);
        assert_eq!(
            response.error.as_ref().map(|error| error.code.as_str()),
            Some("version_mismatch")
        );
        drop(stream);
        runtime.abort();
        server.shutdown();
        assert!(!path.exists());
    }

    #[tokio::test]
    async fn invalid_and_oversized_frames_are_rejected() {
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("control.sock");
        let (sender, mut receiver) = mpsc::channel(8);
        let server = ControlServer::bind(&path, settings(256), sender).expect("bind");
        tokio::spawn(async move {
            while let Some(pending) = receiver.recv().await {
                let _ = pending.reply.send(ControlResponse::success(
                    pending.request.id,
                    serde_json::json!({}),
                ));
            }
        });
        let mut stream = UnixStream::connect(&path).await.expect("connect");
        stream
            .write_all(&300_u32.to_be_bytes())
            .await
            .expect("write");
        let frame = read_frame(&mut stream, 1024)
            .await
            .expect("read")
            .expect("frame");
        let response: ControlResponse = serde_json::from_slice(&frame).expect("decode");
        assert_eq!(
            response.error.as_ref().map(|error| error.code.as_str()),
            Some("invalid_frame")
        );
        drop(stream);

        let mut stream = UnixStream::connect(&path).await.expect("connect");
        stream
            .write_all(&[0, 0, 0, 2, b'{', b'}'])
            .await
            .expect("write");
        let mut length = [0_u8; 4];
        stream.read_exact(&mut length).await.expect("length");
        let mut body = vec![0_u8; u32::from_be_bytes(length) as usize];
        stream.read_exact(&mut body).await.expect("body");
        let response: ControlResponse = serde_json::from_slice(&body).expect("decode");
        assert_eq!(
            response.error.as_ref().map(|error| error.code.as_str()),
            Some("invalid_request")
        );
        server.shutdown();
    }

    #[tokio::test]
    async fn response_oversize_is_replaced() {
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("control.sock");
        let (sender, mut receiver) = mpsc::channel(8);
        let server = ControlServer::bind(&path, settings(64), sender).expect("bind");
        tokio::spawn(async move {
            while let Some(pending) = receiver.recv().await {
                let _ = pending.reply.send(ControlResponse::success(
                    pending.request.id,
                    serde_json::json!({"data": "x".repeat(1000)}),
                ));
            }
        });
        let mut stream = UnixStream::connect(&path).await.expect("connect");
        let request = ControlRequest {
            version: CONTROL_VERSION,
            id: 5,
            method: "status".into(),
            params: serde_json::json!({}),
        };
        write_frame(&mut stream, &serde_json::to_vec(&request).expect("encode"))
            .await
            .expect("write");
        let frame = read_frame(&mut stream, 1024)
            .await
            .expect("read")
            .expect("frame");
        let response: ControlResponse = serde_json::from_slice(&frame).expect("decode");
        assert!(!response.ok);
        assert_eq!(
            response.error.as_ref().map(|error| error.code.as_str()),
            Some("response_too_large")
        );
        server.shutdown();
    }

    #[tokio::test]
    async fn truncated_frames_are_reported() {
        let (mut stream, mut peer) = UnixStream::pair().expect("pair");
        peer.write_all(&8_u32.to_be_bytes())
            .await
            .expect("write length");
        drop(peer);
        assert!(read_frame(&mut stream, 1024).await.is_err());
    }
}
