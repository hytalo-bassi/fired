//! Custom JSON Lines process producer adapter.
//!
//! A producer is started by fired, publishes a readiness message and then
//! Events on stdout. stderr is continuously drained. All input is bounded, and
//! the producer is terminated through its process group.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::Arc;
use std::time::{Duration, Instant};

use nix::sys::signal::{killpg, Signal};
use nix::unistd::Pid;
use serde::Deserialize;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, BufReader};
use tokio::process::Command;
use tokio::sync::mpsc;

use crate::config::{BeaconConfig, BeaconDefinition, ProcessConfig};
use crate::event::{
    Event, EventData, EventEnvelope, EventKind, EventName, FieldValue, ObjectId, SourceId,
};
use crate::runtime::ingress::IngressHandle;

use super::lifecycle::{LifecycleState, StatusRegistry};

/// Consecutive read errors before the producer is restarted.
const MAX_READ_FAILURES: u32 = 3;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct WireReady {
    version: u32,
    #[serde(rename = "type")]
    _message_type: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct WireEvent {
    version: u32,
    #[serde(rename = "type")]
    _message_type: String,
    kind: String,
    name: String,
    #[serde(default)]
    object: Option<String>,
    #[serde(default)]
    data: BTreeMap<String, FieldValue>,
}

/// Run one process producer until shutdown.
pub async fn run(
    definition: Arc<BeaconDefinition>,
    ingress: IngressHandle,
    statuses: Arc<StatusRegistry>,
    mut shutdown: mpsc::Receiver<()>,
) {
    statuses.ensure(&definition, true);
    let BeaconConfig::Process(config) = &definition.config else {
        statuses.mark_degraded(
            &definition.name,
            "process adapter received a non-process Beacon",
        );
        return;
    };
    statuses.set_connection(
        &definition.name,
        LifecycleState::Starting,
        format!("process: {}", config.command),
    );
    let mut backoff = Duration::from_millis(config.restart_backoff_ms.max(50));
    let maximum_backoff = Duration::from_millis(
        config
            .max_restart_backoff_ms
            .max(config.restart_backoff_ms)
            .max(50),
    );
    let mut ever_ready = false;
    loop {
        let attempt = run_once(
            &definition,
            config,
            &ingress,
            &statuses,
            &mut shutdown,
            &mut backoff,
        )
        .await;
        match attempt {
            RunOutcome::Shutdown => {
                statuses.set_state(&definition.name, LifecycleState::Stopped);
                return;
            }
            RunOutcome::Restart { was_ready } => {
                if was_ready {
                    ever_ready = true;
                    backoff = Duration::from_millis(config.restart_backoff_ms.max(50));
                }
            }
        }
        statuses.mark_degraded(
            &definition.name,
            if ever_ready {
                "producer exited; restarting"
            } else {
                "producer did not become ready"
            },
        );
        tokio::select! {
            () = tokio::time::sleep(backoff) => {}
            _ = shutdown.recv() => {
                statuses.set_state(&definition.name, LifecycleState::Stopped);
                return;
            }
        }
        backoff = (backoff * 2).min(maximum_backoff);
    }
}

#[derive(Debug, Clone, Copy)]
enum RunOutcome {
    Shutdown,
    Restart { was_ready: bool },
}

async fn run_once(
    definition: &Arc<BeaconDefinition>,
    config: &ProcessConfig,
    ingress: &IngressHandle,
    statuses: &Arc<StatusRegistry>,
    shutdown: &mut mpsc::Receiver<()>,
    backoff: &mut Duration,
) -> RunOutcome {
    let mut command = Command::new(&config.executable);
    command
        .args(&config.args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .process_group(0)
        .kill_on_drop(true)
        .env_clear();
    for (key, value) in &config.env {
        command.env(key, value);
    }
    let mut child = match command.spawn() {
        Ok(child) => child,
        Err(error) => {
            tracing::warn!(
                beacon = %definition.name,
                command = %config.command,
                %error,
                "custom producer could not be started"
            );
            statuses.mark_degraded(&definition.name, format!("cannot start producer: {error}"));
            return RunOutcome::Restart { was_ready: false };
        }
    };
    let pid = child
        .id()
        .and_then(|pid| i32::try_from(pid).ok())
        .unwrap_or_default();
    let stdout = child.stdout.take().map(BufReader::new);
    let stderr = child.stderr.take();
    let stderr_task = stderr.map(|stream| tokio::spawn(drain_stderr(stream)));

    let mut ready = false;
    let mut failures = 0_u32;
    let mut window = MessageWindow::new(config.max_messages_per_second);
    let mut line = Vec::new();
    let outcome = if let Some(mut stdout) = stdout {
        loop {
            let read = tokio::select! {
                _ = shutdown.recv() => {
                    terminate(pid, &mut child).await;
                    if let Some(task) = stderr_task {
                        let _ = task.await;
                    }
                    return RunOutcome::Shutdown;
                }
                result = tokio::time::timeout(
                    Duration::from_millis(if ready { 3_600_000 } else { config.readiness_timeout_ms.max(1) }),
                    read_limited_line(&mut stdout, config.max_line_bytes, &mut line),
                ) => result,
            };
            let line_result = match read {
                Ok(Ok(result)) => {
                    failures = 0;
                    result
                }
                Ok(Err(error)) => {
                    failures = failures.saturating_add(1);
                    tracing::warn!(beacon = %definition.name, %error, "producer stdout read failed");
                    if failures >= MAX_READ_FAILURES {
                        break RunOutcome::Restart { was_ready: ready };
                    }
                    continue;
                }
                Err(_) if !ready => {
                    tracing::warn!(
                        beacon = %definition.name,
                        "custom producer readiness timed out"
                    );
                    break RunOutcome::Restart { was_ready: false };
                }
                Err(_) => {
                    // The long idle timeout only exists to observe shutdown
                    // without polling; loop again unless the child exited.
                    if child.try_wait().ok().flatten().is_some() {
                        break RunOutcome::Restart { was_ready: ready };
                    }
                    continue;
                }
            };
            let Some(bytes) = line_result else {
                break RunOutcome::Restart { was_ready: ready };
            };
            if bytes.is_empty() {
                continue;
            }
            if !window.allow(Instant::now()) {
                tracing::warn!(beacon = %definition.name, "producer exceeded its message rate");
                continue;
            }
            match parse_message(&bytes, definition, ready) {
                Ok(Message::Ready) => {
                    ready = true;
                    *backoff = Duration::from_millis(config.restart_backoff_ms.max(50));
                    statuses.mark_synchronized(
                        &definition.name,
                        format!("process: {}", config.command),
                    );
                    tracing::info!(beacon = %definition.name, "custom producer is ready");
                }
                Ok(Message::Event(envelope)) => {
                    if !ingress.try_event(envelope) {
                        tracing::warn!(beacon = %definition.name, "producer Event was dropped");
                    }
                }
                Err(reason) => {
                    tracing::warn!(
                        beacon = %definition.name,
                        reason = %reason,
                        "producer message was rejected"
                    );
                }
            }
        }
    } else {
        RunOutcome::Restart { was_ready: false }
    };

    terminate(pid, &mut child).await;
    if let Some(task) = stderr_task {
        let _ = task.await;
    }
    outcome
}

async fn terminate(pid: i32, child: &mut tokio::process::Child) {
    if pid > 0 {
        let _ = killpg(Pid::from_raw(pid), Signal::SIGTERM);
    }
    if tokio::time::timeout(Duration::from_secs(2), child.wait())
        .await
        .is_err()
    {
        if pid > 0 {
            let _ = killpg(Pid::from_raw(pid), Signal::SIGKILL);
        }
        let _ = child.wait().await;
    }
}

async fn drain_stderr<R: AsyncRead + Unpin>(mut stream: R) {
    let mut buffer = [0_u8; 4096];
    loop {
        match stream.read(&mut buffer).await {
            Ok(0) | Err(_) => break,
            Ok(_) => {}
        }
    }
}

enum Message {
    Ready,
    Event(EventEnvelope),
}

fn parse_message(
    bytes: &[u8],
    definition: &BeaconDefinition,
    ready: bool,
) -> Result<Message, String> {
    let value: serde_json::Value =
        serde_json::from_slice(bytes).map_err(|error| format!("invalid JSON: {error}"))?;
    let message_type = value
        .get("type")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| "message has no string `type`".to_string())?;
    match message_type {
        "ready" => {
            let parsed: WireReady = serde_json::from_value(value)
                .map_err(|error| format!("invalid ready message: {error}"))?;
            if parsed.version != crate::PRODUCER_PROTOCOL_VERSION {
                return Err(format!(
                    "unsupported producer protocol version {}",
                    parsed.version
                ));
            }
            Ok(Message::Ready)
        }
        "event" => {
            if !ready {
                return Err("Event received before producer readiness".to_string());
            }
            let parsed: WireEvent = serde_json::from_value(value)
                .map_err(|error| format!("invalid event message: {error}"))?;
            if parsed.version != crate::PRODUCER_PROTOCOL_VERSION {
                return Err(format!(
                    "unsupported producer protocol version {}",
                    parsed.version
                ));
            }
            let kind = EventKind::parse(&parsed.kind)
                .map_err(|error| format!("invalid event kind: {error}"))?;
            if kind.is_lifecycle() {
                return Err("snapshot and resync are reserved for state-capable adapters".into());
            }
            let name = EventName::new(parsed.name)
                .map_err(|error| format!("invalid event name: {error}"))?;
            let object = parsed
                .object
                .map(ObjectId::new)
                .transpose()
                .map_err(|error| format!("invalid object identity: {error}"))?;
            let event = Event::new(
                definition.name.clone(),
                name,
                object,
                None,
                kind,
                parsed.data,
                Instant::now(),
            );
            definition
                .descriptor
                .validate_event(&event)
                .map_err(|error| {
                    format!("event does not match the configured catalogue: {error}")
                })?;
            Ok(Message::Event(EventEnvelope::new(
                event,
                definition.generation,
            )))
        }
        other => Err(format!("unknown message type `{other}`")),
    }
}

async fn read_limited_line<R: AsyncBufReadExt + Unpin>(
    reader: &mut R,
    maximum: usize,
    buffer: &mut Vec<u8>,
) -> std::io::Result<Option<Vec<u8>>> {
    buffer.clear();
    let mut overflow = false;
    loop {
        let available = reader.fill_buf().await?;
        if available.is_empty() {
            return Ok(if buffer.is_empty() && !overflow {
                None
            } else {
                Some(std::mem::take(buffer))
            });
        }
        let newline = available.iter().position(|byte| *byte == b'\n');
        let take = newline.unwrap_or(available.len());
        if !overflow {
            if buffer.len().saturating_add(take) > maximum {
                overflow = true;
                buffer.clear();
            } else {
                buffer.extend_from_slice(&available[..take]);
            }
        }
        let consumed = newline.map_or(available.len(), |position| position + 1);
        reader.consume(consumed);
        if newline.is_some() {
            if overflow {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("producer line exceeds {maximum} bytes"),
                ));
            }
            return Ok(Some(std::mem::take(buffer)));
        }
    }
}

struct MessageWindow {
    maximum: u32,
    window_start: Instant,
    count: u32,
}

impl MessageWindow {
    fn new(maximum: u32) -> Self {
        Self {
            maximum: maximum.max(1),
            window_start: Instant::now(),
            count: 0,
        }
    }

    fn allow(&mut self, now: Instant) -> bool {
        if now.saturating_duration_since(self.window_start) >= Duration::from_secs(1) {
            self.window_start = now;
            self.count = 0;
        }
        if self.count >= self.maximum {
            return false;
        }
        self.count = self.count.saturating_add(1);
        true
    }
}

/// Start a process producer task and return its join handle.
pub fn spawn(
    definition: Arc<BeaconDefinition>,
    ingress: IngressHandle,
    statuses: Arc<StatusRegistry>,
    shutdown: mpsc::Receiver<()>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(run(definition, ingress, statuses, shutdown))
}

/// Validate the source identity of a process producer configuration.
#[must_use]
pub fn is_process(beacon: &BeaconDefinition) -> bool {
    matches!(beacon.config, BeaconConfig::Process(_))
}

/// Return the resolved producer path for diagnostics.
#[must_use]
pub fn executable(config: &ProcessConfig) -> PathBuf {
    config.executable.clone()
}

/// Build an Event from a process protocol payload for offline tests.
///
/// # Errors
///
/// Returns a human-readable reason when the message is malformed or does not
/// match the configured catalogue.
pub fn decode_for_test(
    definition: &BeaconDefinition,
    bytes: &[u8],
    ready: bool,
) -> Result<EventEnvelope, String> {
    match parse_message(bytes, definition, ready)? {
        Message::Event(event) => Ok(event),
        Message::Ready => Err("readiness is not an Event".to_string()),
    }
}

/// Return the configured source identifier.
#[must_use]
pub fn source(definition: &BeaconDefinition) -> SourceId {
    definition.name.clone()
}

/// Return an empty Event payload, used by tests that only need message shape.
#[must_use]
pub fn empty_data() -> EventData {
    EventData::new()
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;
    use crate::config::{BeaconConfig, ProcessConfig};
    use crate::event::catalogue::process_descriptor;
    use crate::event::{FieldType, SourceId};
    use crate::runtime::ingress::SourceNotice;

    fn definition() -> Arc<BeaconDefinition> {
        let events = BTreeMap::from([(
            EventName::new("window-focused").expect("name"),
            (
                EventKind::Signal,
                BTreeMap::from([
                    ("app_id".to_string(), FieldType::String),
                    ("score".to_string(), FieldType::F64),
                ]),
            ),
        )]);
        Arc::new(BeaconDefinition {
            name: SourceId::new("desktop").expect("source"),
            description: String::new(),
            enabled: true,
            beacon_type: "process".into(),
            descriptor: Arc::new(process_descriptor(events).expect("descriptor")),
            config: BeaconConfig::Process(ProcessConfig {
                command: "/bin/true".into(),
                executable: PathBuf::from("/bin/true"),
                args: Vec::new(),
                env: BTreeMap::new(),
                readiness_timeout_ms: 100,
                max_line_bytes: 1024,
                max_messages_per_second: 10,
                restart_backoff_ms: 50,
                max_restart_backoff_ms: 400,
            }),
            generation: 7,
        })
    }

    #[test]
    fn readiness_and_events_are_strictly_parsed() {
        let definition = definition();
        assert!(matches!(
            parse_message(br#"{"version":1,"type":"ready"}"#, &definition, false),
            Ok(Message::Ready)
        ));
        let event = parse_message(
            br#"{"version":1,"type":"event","kind":"signal","name":"window-focused","object":"/w/1","data":{"app_id":"firefox","score":1.5}}"#,
            &definition,
            true,
        )
        .expect("event");
        match event {
            Message::Event(event) => {
                assert_eq!(event.generation, 7);
                assert_eq!(
                    event.event.object.as_ref().map(ToString::to_string),
                    Some("/w/1".into())
                );
                assert_eq!(
                    event.event.field("app_id"),
                    Some(&FieldValue::String("firefox".into()))
                );
            }
            Message::Ready => panic!("expected event"),
        }
    }

    #[test]
    fn malformed_messages_are_rejected() {
        let definition = definition();
        for bad in [
            "not json",
            r#"{}"#,
            r#"{"type":4}"#,
            r#"{"type":"ready"}"#,
            r#"{"version":2,"type":"ready"}"#,
            r#"{"version":1,"type":"other"}"#,
            r#"{"version":1,"type":"event","kind":"signal"}"#,
            r#"{"version":1,"type":"event","kind":"nope","name":"window-focused","data":{}}"#,
            r#"{"version":1,"type":"event","kind":"signal","name":"bad\u0001","data":{}}"#,
            r#"{"version":1,"type":"event","kind":"signal","name":"unknown","data":{}}"#,
            r#"{"version":1,"type":"event","kind":"snapshot","name":"window-focused","data":{}}"#,
            r#"{"version":1,"type":"event","kind":"signal","name":"window-focused","data":{"app_id":4}}"#,
            r#"{"version":1,"type":"event","kind":"signal","name":"window-focused","object":"bad\nobject","data":{}}"#,
        ] {
            assert!(
                parse_message(bad.as_bytes(), &definition, true).is_err(),
                "accepted {bad}"
            );
        }
        assert!(parse_message(
            br#"{"version":1,"type":"event","kind":"signal","name":"window-focused","data":{}}"#,
            &definition,
            false
        )
        .is_err());
    }

    #[tokio::test]
    async fn limited_line_reader_handles_eof_and_overflow() {
        let data = b"one\ntwo\n".to_vec();
        let mut reader = BufReader::new(std::io::Cursor::new(data));
        let mut buffer = Vec::new();
        assert_eq!(
            read_limited_line(&mut reader, 4, &mut buffer)
                .await
                .expect("read"),
            Some(b"one".to_vec())
        );
        assert_eq!(
            read_limited_line(&mut reader, 4, &mut buffer)
                .await
                .expect("read"),
            Some(b"two".to_vec())
        );
        assert!(read_limited_line(&mut reader, 4, &mut buffer)
            .await
            .expect("eof")
            .is_none());

        let mut reader = BufReader::new(std::io::Cursor::new(b"12345\n".to_vec()));
        assert!(read_limited_line(&mut reader, 4, &mut buffer)
            .await
            .is_err());
    }

    #[test]
    fn message_window_is_rate_limited() {
        let mut window = MessageWindow::new(2);
        let now = Instant::now();
        assert!(window.allow(now));
        assert!(window.allow(now));
        assert!(!window.allow(now));
        assert!(window.allow(now + Duration::from_secs(1)));
    }

    #[test]
    fn helpers_report_identity_and_validation() {
        let definition = definition();
        assert!(is_process(&definition));
        assert_eq!(source(&definition).as_str(), "desktop");
        assert!(empty_data().is_empty());
        match &definition.config {
            BeaconConfig::Process(config) => {
                assert_eq!(executable(config), PathBuf::from("/bin/true"));
            }
            _ => panic!("expected process"),
        }
        assert!(decode_for_test(&definition, br#"{"version":1,"type":"ready"}"#, true).is_err());
        assert!(decode_for_test(
            &definition,
            br#"{"version":1,"type":"event","kind":"signal","name":"window-focused","data":{}}"#,
            true
        )
        .is_ok());
    }

    #[tokio::test]
    async fn child_process_protocol_and_shutdown_work() {
        let statuses = StatusRegistry::new();
        let (mut ingress, handle) = crate::runtime::ingress::Ingress::new(
            crate::config::IngressSettings {
                max_events_per_beacon: 8,
                max_bytes_per_beacon: 1_000_000,
            },
            8,
        );
        let script = "/bin/sh -c 'printf \"{\\\"version\\\":1,\\\"type\\\":\\\"ready\\\"}\\n\"; printf \"{\\\"version\\\":1,\\\"type\\\":\\\"event\\\",\\\"kind\\\":\\\"signal\\\",\\\"name\\\":\\\"window-focused\\\",\\\"data\\\":{\\\"app_id\\\":\\\"firefox\\\",\\\"score\\\":1.0}}\\n\"; sleep 5'";
        let mut updated = (*definition()).clone();
        updated.config = BeaconConfig::Process(ProcessConfig {
            command: "/bin/bash".into(),
            executable: PathBuf::from("/bin/bash"),
            args: vec!["-c".into(), script.into()],
            env: BTreeMap::new(),
            readiness_timeout_ms: 3000,
            max_line_bytes: 4096,
            max_messages_per_second: 100,
            restart_backoff_ms: 50,
            max_restart_backoff_ms: 100,
        });
        let updated = Arc::new(updated);
        let (shutdown_tx, shutdown_rx) = mpsc::channel(1);
        let task = spawn(
            Arc::clone(&updated),
            handle.clone(),
            Arc::clone(&statuses),
            shutdown_rx,
        );
        let first = tokio::time::timeout(Duration::from_secs(5), ingress.recv())
            .await
            .expect("event timeout")
            .expect("event");
        match first {
            SourceNotice::Event(event) => {
                assert_eq!(event.event.source.as_str(), "desktop");
                assert_eq!(
                    event.event.field("app_id"),
                    Some(&FieldValue::String("firefox".into()))
                );
                ingress.release(&event.event.source, event.bytes);
            }
            _ => panic!("expected Event"),
        }
        assert_eq!(
            statuses.get("desktop").map(|status| status.state),
            Some(LifecycleState::Ready)
        );
        shutdown_tx.send(()).await.expect("shutdown");
        tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("task timeout")
            .expect("task");
        assert_eq!(
            statuses.get("desktop").map(|status| status.state),
            Some(LifecycleState::Stopped)
        );
        let _ = handle;
    }
}
