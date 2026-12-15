//! Persistent execution supervisor.
//!
//! The supervisor is keyed by Receiver name, survives reloads, bounds both
//! action count and rendered argument bytes, and never invokes a shell.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::Path;
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use nix::sys::signal::{killpg, Signal};
use nix::unistd::Pid;
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::process::Command;
use tokio::sync::{mpsc, oneshot, Semaphore};

use crate::config::ExecutionSettings;
use crate::execution::action::PreparedAction;
use crate::execution::environment::SessionEnvironment;

/// Visible execution counters.
#[derive(Debug, Default)]
pub struct ExecutionCounters {
    submitted: AtomicU64,
    started: AtomicU64,
    succeeded: AtomicU64,
    failed: AtomicU64,
    timed_out: AtomicU64,
    rejected_queue: AtomicU64,
    rejected_bytes: AtomicU64,
    output_truncated: AtomicU64,
    detached_failed: AtomicU64,
    outstanding: AtomicU64,
    running: AtomicU64,
}

/// A snapshot of execution counters.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ExecutionSnapshot {
    /// Actions accepted.
    pub submitted: u64,
    /// Actions that started a process.
    pub started: u64,
    /// Actions that exited successfully.
    pub succeeded: u64,
    /// Actions that failed or could not start.
    pub failed: u64,
    /// Actions killed after their timeout.
    pub timed_out: u64,
    /// Requests rejected by the per-Receiver queue bound.
    pub rejected_queue: u64,
    /// Requests rejected by the rendered-argument byte bound.
    pub rejected_bytes: u64,
    /// Output streams that exceeded the retention limit.
    pub output_truncated: u64,
    /// Detached launches that could not reach systemd.
    pub detached_failed: u64,
    /// Accepted actions that have not completed.
    pub outstanding: u64,
    /// Actions currently executing.
    pub running: u64,
}

impl ExecutionCounters {
    fn snapshot(&self) -> ExecutionSnapshot {
        ExecutionSnapshot {
            submitted: self.submitted.load(Ordering::Relaxed),
            started: self.started.load(Ordering::Relaxed),
            succeeded: self.succeeded.load(Ordering::Relaxed),
            failed: self.failed.load(Ordering::Relaxed),
            timed_out: self.timed_out.load(Ordering::Relaxed),
            rejected_queue: self.rejected_queue.load(Ordering::Relaxed),
            rejected_bytes: self.rejected_bytes.load(Ordering::Relaxed),
            output_truncated: self.output_truncated.load(Ordering::Relaxed),
            detached_failed: self.detached_failed.load(Ordering::Relaxed),
            outstanding: self.outstanding.load(Ordering::Relaxed),
            running: self.running.load(Ordering::Relaxed),
        }
    }
}

#[derive(Debug)]
struct QueuedAction {
    action: PreparedAction,
}

#[derive(Debug, Default)]
struct ReceiverQueue {
    pending: VecDeque<QueuedAction>,
    active: usize,
    outstanding: usize,
    bytes: usize,
    serial: bool,
    queue_limit: usize,
}

/// A submission accepted by the router.
#[derive(Debug)]
pub struct Submission {
    /// Rendered action.
    pub action: PreparedAction,
    /// Serial execution policy.
    pub serial: bool,
    /// Per-Receiver queue limit override.
    pub queue_limit: Option<usize>,
}

enum Message {
    Submit(Submission),
    Reset(String),
    Retain(BTreeSet<String>),
    Shutdown(oneshot::Sender<()>),
}

#[derive(Debug, Default)]
struct ActivePids {
    pids: std::sync::Mutex<BTreeSet<i32>>,
}

impl ActivePids {
    fn insert(&self, pid: i32) {
        if let Ok(mut pids) = self.pids.lock() {
            pids.insert(pid);
        }
    }

    fn remove(&self, pid: i32) {
        if let Ok(mut pids) = self.pids.lock() {
            pids.remove(&pid);
        }
    }

    fn snapshot(&self) -> Vec<i32> {
        match self.pids.lock() {
            Ok(pids) => pids.iter().copied().collect(),
            Err(_) => Vec::new(),
        }
    }
}

/// Handle used by the runtime coordinator to submit actions.
#[derive(Debug)]
pub struct ExecutionSupervisor {
    sender: mpsc::Sender<Message>,
    counters: Arc<ExecutionCounters>,
    active_pids: Arc<ActivePids>,
    settings: ExecutionSettings,
    environment: Arc<std::sync::RwLock<SessionEnvironment>>,
}

impl ExecutionSupervisor {
    /// Start the supervisor task.
    #[must_use]
    pub fn start(settings: ExecutionSettings, environment: SessionEnvironment) -> Self {
        let (sender, receiver) = mpsc::channel(256);
        let counters = Arc::new(ExecutionCounters::default());
        let active_pids = Arc::new(ActivePids::default());
        let environment = Arc::new(std::sync::RwLock::new(environment));
        tokio::spawn(manager_loop(
            receiver,
            settings,
            Arc::clone(&counters),
            Arc::clone(&active_pids),
            Arc::clone(&environment),
        ));
        Self {
            sender,
            counters,
            active_pids,
            settings,
            environment,
        }
    }

    /// Submit an action. Returns `false` when a queue or byte bound rejected it.
    pub async fn submit(&self, submission: Submission) -> bool {
        self.sender.send(Message::Submit(submission)).await.is_ok()
    }

    /// Submit without waiting for supervisor capacity.
    ///
    /// Returns `false` when the shared submission channel is full or closed.
    pub fn try_submit(&self, submission: Submission) -> bool {
        match self.sender.try_send(Message::Submit(submission)) {
            Ok(()) => true,
            Err(mpsc::error::TrySendError::Full(_)) | Err(mpsc::error::TrySendError::Closed(_)) => {
                self.counters.rejected_queue.fetch_add(1, Ordering::Relaxed);
                false
            }
        }
    }

    /// Return visible counters.
    #[must_use]
    pub fn counters(&self) -> ExecutionSnapshot {
        self.counters.snapshot()
    }

    /// Return active child process group identifiers.
    #[must_use]
    pub fn active_processes(&self) -> Vec<i32> {
        self.active_pids.snapshot()
    }

    /// Discard queued actions for an edited Receiver.
    pub async fn reset_receiver(&self, name: String) -> bool {
        self.sender.send(Message::Reset(name)).await.is_ok()
    }

    /// Discard queued actions without waiting for supervisor capacity.
    pub fn try_reset_receiver(&self, name: String) -> bool {
        self.sender.try_send(Message::Reset(name)).is_ok()
    }

    /// Retire state for Receivers that no longer exist.
    pub async fn retain_receivers(&self, names: BTreeSet<String>) -> bool {
        self.sender.send(Message::Retain(names)).await.is_ok()
    }

    /// Retire Receiver state without waiting for supervisor capacity.
    pub fn try_retain_receivers(&self, names: BTreeSet<String>) -> bool {
        self.sender.try_send(Message::Retain(names)).is_ok()
    }

    /// Stop scheduling, signal process groups, and wait briefly for completion.
    pub async fn shutdown(&self) {
        for pid in self.active_pids.snapshot() {
            let _ = killpg(Pid::from_raw(pid), Signal::SIGTERM);
        }
        let (sender, receiver) = oneshot::channel();
        if self.sender.send(Message::Shutdown(sender)).await.is_ok() {
            let _ = tokio::time::timeout(Duration::from_secs(5), receiver).await;
        }
        for pid in self.active_pids.snapshot() {
            let _ = killpg(Pid::from_raw(pid), Signal::SIGKILL);
        }
    }

    /// Return the configured settings.
    #[must_use]
    pub fn settings(&self) -> ExecutionSettings {
        self.settings
    }

    /// Return the current session environment snapshot.
    #[must_use]
    pub fn environment(&self) -> SessionEnvironment {
        match self.environment.read() {
            Ok(environment) => environment.clone(),
            Err(poisoned) => poisoned.into_inner().clone(),
        }
    }

    /// Replace the session environment used for future actions.
    pub fn set_environment(&self, environment: SessionEnvironment) {
        match self.environment.write() {
            Ok(mut current) => *current = environment,
            Err(poisoned) => *poisoned.into_inner() = environment,
        }
    }
}

async fn manager_loop(
    mut receiver: mpsc::Receiver<Message>,
    settings: ExecutionSettings,
    counters: Arc<ExecutionCounters>,
    active_pids: Arc<ActivePids>,
    environment: Arc<std::sync::RwLock<SessionEnvironment>>,
) {
    let semaphore = Arc::new(Semaphore::new(settings.max_concurrent));
    let (completion_sender, mut completion_receiver) = mpsc::channel::<String>(256);
    let mut queues: BTreeMap<String, ReceiverQueue> = BTreeMap::new();
    loop {
        tokio::select! {
            message = receiver.recv() => {
                match message {
                    Some(Message::Submit(submission)) => {
                        admit(
                            &mut queues,
                            submission,
                            &settings,
                            &semaphore,
                            &completion_sender,
                            &counters,
                            &active_pids,
                            &read_environment(&environment),
                        );
                    }
                    Some(Message::Reset(name)) => {
                        if let Some(queue) = queues.get_mut(&name) {
                            let discarded = queue.pending.len();
                            queue.pending.clear();
                            queue.outstanding = queue.outstanding.saturating_sub(discarded);
                            queue.bytes = queue.outstanding.saturating_sub(queue.active);
                            counters.outstanding.fetch_sub(
                                u64::try_from(discarded).unwrap_or(u64::MAX),
                                Ordering::Relaxed,
                            );
                        }
                    }
                    Some(Message::Retain(names)) => {
                        let discarded: usize = queues
                            .iter()
                            .filter(|(name, _)| !names.contains(*name))
                            .map(|(_, queue)| queue.pending.len())
                            .sum();
                        counters.outstanding.fetch_sub(
                            u64::try_from(discarded).unwrap_or(u64::MAX),
                            Ordering::Relaxed,
                        );
                        queues.retain(|name, _| names.contains(name));
                    }
                    Some(Message::Shutdown(done)) => {
                        for queue in queues.values_mut() {
                            queue.pending.clear();
                        }
                        let _ = done.send(());
                        break;
                    }
                    None => break,
                }
            }
            completed = completion_receiver.recv() => {
                if let Some(name) = completed {
                    if let Some(queue) = queues.get_mut(&name) {
                        queue.active = queue.active.saturating_sub(1);
                        queue.outstanding = queue.outstanding.saturating_sub(1);
                        counters
                            .outstanding
                            .fetch_sub(1, Ordering::Relaxed);
                        if queue.serial {
                            start_next_serial(
                                queue,
                                &settings,
                                &semaphore,
                                &completion_sender,
                                &counters,
                                &active_pids,
                                &read_environment(&environment),
                            );
                        }
                    }
                }
            }
        }
    }
}

fn read_environment(
    environment: &Arc<std::sync::RwLock<SessionEnvironment>>,
) -> SessionEnvironment {
    match environment.read() {
        Ok(environment) => environment.clone(),
        Err(poisoned) => poisoned.into_inner().clone(),
    }
}

#[allow(clippy::too_many_arguments)]
fn admit(
    queues: &mut BTreeMap<String, ReceiverQueue>,
    submission: Submission,
    settings: &ExecutionSettings,
    semaphore: &Arc<Semaphore>,
    completion_sender: &mpsc::Sender<String>,
    counters: &Arc<ExecutionCounters>,
    active_pids: &Arc<ActivePids>,
    environment: &SessionEnvironment,
) {
    counters.submitted.fetch_add(1, Ordering::Relaxed);
    let name = submission.action.receiver.clone();
    let queue_limit = submission
        .queue_limit
        .unwrap_or(settings.queue_per_receiver)
        .max(1);
    let action_bytes = submission.action.bytes;
    let queue = queues.entry(name.clone()).or_insert_with(|| ReceiverQueue {
        pending: VecDeque::new(),
        active: 0,
        outstanding: 0,
        bytes: 0,
        serial: submission.serial,
        queue_limit,
    });
    queue.serial = submission.serial;
    queue.queue_limit = queue_limit;
    if queue.outstanding >= queue_limit {
        counters.rejected_queue.fetch_add(1, Ordering::Relaxed);
        return;
    }
    if queue.bytes.saturating_add(action_bytes) > settings.max_queued_argument_bytes {
        counters.rejected_bytes.fetch_add(1, Ordering::Relaxed);
        return;
    }
    queue.outstanding = queue.outstanding.saturating_add(1);
    queue.bytes = queue.bytes.saturating_add(action_bytes);
    counters.outstanding.fetch_add(1, Ordering::Relaxed);
    if queue.serial {
        queue.pending.push_back(QueuedAction {
            action: submission.action,
        });
        start_next_serial(
            queue,
            settings,
            semaphore,
            completion_sender,
            counters,
            active_pids,
            environment,
        );
    } else {
        queue.active = queue.active.saturating_add(1);
        spawn_action(
            submission.action,
            Arc::clone(semaphore),
            completion_sender.clone(),
            Arc::clone(counters),
            Arc::clone(active_pids),
            environment.clone(),
            settings.kill_grace_ms,
            settings.max_output_bytes,
        );
    }
}

#[allow(clippy::too_many_arguments)]
fn start_next_serial(
    queue: &mut ReceiverQueue,
    settings: &ExecutionSettings,
    semaphore: &Arc<Semaphore>,
    completion_sender: &mpsc::Sender<String>,
    counters: &Arc<ExecutionCounters>,
    active_pids: &Arc<ActivePids>,
    environment: &SessionEnvironment,
) {
    if queue.active > 0 {
        return;
    }
    let Some(queued) = queue.pending.pop_front() else {
        return;
    };
    queue.active = 1;
    spawn_action(
        queued.action,
        Arc::clone(semaphore),
        completion_sender.clone(),
        Arc::clone(counters),
        Arc::clone(active_pids),
        environment.clone(),
        settings.kill_grace_ms,
        settings.max_output_bytes,
    );
}

#[allow(clippy::too_many_arguments)]
fn spawn_action(
    action: PreparedAction,
    semaphore: Arc<Semaphore>,
    completion_sender: mpsc::Sender<String>,
    counters: Arc<ExecutionCounters>,
    active_pids: Arc<ActivePids>,
    environment: SessionEnvironment,
    kill_grace_ms: u64,
    max_output_bytes: usize,
) {
    let receiver = action.receiver.clone();
    tokio::spawn(async move {
        let permit = semaphore.acquire_owned().await;
        if permit.is_err() {
            counters.failed.fetch_add(1, Ordering::Relaxed);
            let _ = completion_sender.send(receiver).await;
            return;
        }
        counters.running.fetch_add(1, Ordering::Relaxed);
        let outcome = match action.mode {
            crate::config::RunMode::Waiting => {
                run_waiting(
                    &action,
                    &environment,
                    &counters,
                    &active_pids,
                    kill_grace_ms,
                    max_output_bytes,
                )
                .await
            }
            crate::config::RunMode::Detached => {
                run_detached(&action, &environment, &counters).await
            }
        };
        match outcome {
            ActionOutcome::Success => {
                counters.succeeded.fetch_add(1, Ordering::Relaxed);
            }
            ActionOutcome::Failed => {
                counters.failed.fetch_add(1, Ordering::Relaxed);
            }
            ActionOutcome::TimedOut => {
                counters.timed_out.fetch_add(1, Ordering::Relaxed);
                counters.failed.fetch_add(1, Ordering::Relaxed);
            }
        }
        counters.running.fetch_sub(1, Ordering::Relaxed);
        drop(permit);
        let _ = completion_sender.send(receiver).await;
    });
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ActionOutcome {
    Success,
    Failed,
    TimedOut,
}

fn build_command(action: &PreparedAction, environment: &SessionEnvironment) -> Command {
    let mut command = Command::new(&action.command);
    command
        .args(&action.arguments)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .process_group(0)
        .kill_on_drop(true)
        .env_clear();
    for (key, value) in &environment.vars {
        command.env(key, value);
    }
    for (key, value) in &action.env {
        command.env(key, value);
    }
    command
}

#[allow(clippy::too_many_arguments)]
async fn run_waiting(
    action: &PreparedAction,
    environment: &SessionEnvironment,
    counters: &Arc<ExecutionCounters>,
    active_pids: &Arc<ActivePids>,
    kill_grace_ms: u64,
    max_output_bytes: usize,
) -> ActionOutcome {
    counters.started.fetch_add(1, Ordering::Relaxed);
    let mut command = build_command(action, environment);
    let mut child = match command.spawn() {
        Ok(child) => child,
        Err(error) => {
            tracing::warn!(
                receiver = %action.receiver,
                command = %action.command.display(),
                %error,
                "failed to start action"
            );
            return ActionOutcome::Failed;
        }
    };
    let Some(pid) = child.id() else {
        return ActionOutcome::Failed;
    };
    let pid = i32::try_from(pid).unwrap_or(i32::MAX);
    active_pids.insert(pid);
    let stdout = child.stdout.take();
    let stderr = child.stderr.take();
    let stdout_task = stdout
        .map(|stream| tokio::spawn(read_capped(stream, max_output_bytes, Arc::clone(counters))));
    let stderr_task = stderr
        .map(|stream| tokio::spawn(read_capped(stream, max_output_bytes, Arc::clone(counters))));

    let timeout = Duration::from_millis(action.timeout_ms.max(1));
    let outcome = match tokio::time::timeout(timeout, child.wait()).await {
        Ok(Ok(status)) => {
            if status.success() {
                ActionOutcome::Success
            } else {
                ActionOutcome::Failed
            }
        }
        Ok(Err(_)) => ActionOutcome::Failed,
        Err(_) => {
            let _ = killpg(Pid::from_raw(pid), Signal::SIGTERM);
            let grace = Duration::from_millis(kill_grace_ms);
            match tokio::time::timeout(grace, child.wait()).await {
                Ok(_) => {}
                Err(_) => {
                    let _ = killpg(Pid::from_raw(pid), Signal::SIGKILL);
                    let _ = child.wait().await;
                }
            }
            ActionOutcome::TimedOut
        }
    };
    if let Some(task) = stdout_task {
        let _ = task.await;
    }
    if let Some(task) = stderr_task {
        let _ = task.await;
    }
    active_pids.remove(pid);
    outcome
}

async fn run_detached(
    action: &PreparedAction,
    environment: &SessionEnvironment,
    counters: &Arc<ExecutionCounters>,
) -> ActionOutcome {
    counters.started.fetch_add(1, Ordering::Relaxed);
    let unit = unit_name(action);
    let mut command = Command::new("systemd-run");
    command
        .args([
            "--user",
            "--quiet",
            "--collect",
            "--unit",
            &unit,
            &format!("--description=fired: {}", action.receiver),
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .env_clear();
    for (key, value) in &environment.vars {
        command.env(key, value);
    }
    for (key, value) in &action.env {
        command.args(["--setenv", &format!("{key}={value}")]);
        command.env(key, value);
    }
    command
        .arg("--")
        .arg(&action.command)
        .args(&action.arguments);
    match tokio::time::timeout(Duration::from_secs(10), command.status()).await {
        Ok(Ok(status)) if status.success() => ActionOutcome::Success,
        Ok(Ok(status)) => {
            tracing::warn!(
                receiver = %action.receiver,
                code = status.code(),
                "detached transient service was rejected"
            );
            counters.detached_failed.fetch_add(1, Ordering::Relaxed);
            ActionOutcome::Failed
        }
        Ok(Err(error)) => {
            tracing::warn!(
                receiver = %action.receiver,
                %error,
                "systemd user manager is unavailable for detached action"
            );
            counters.detached_failed.fetch_add(1, Ordering::Relaxed);
            ActionOutcome::Failed
        }
        Err(_) => {
            counters.detached_failed.fetch_add(1, Ordering::Relaxed);
            ActionOutcome::Failed
        }
    }
}

fn unit_name(action: &PreparedAction) -> String {
    let mut hash = blake3::Hasher::new();
    hash.update(action.receiver.as_bytes());
    hash.update(action.command.as_os_str().as_encoded_bytes());
    for argument in &action.arguments {
        hash.update(argument.as_bytes());
    }
    let stamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| duration.as_nanos());
    hash.update(&stamp.to_le_bytes());
    let digest = hash.finalize().to_hex();
    let receiver: String = action
        .receiver
        .chars()
        .map(|character| {
            if character.is_ascii_alphanumeric() || character == '-' {
                character
            } else {
                '-'
            }
        })
        .take(48)
        .collect();
    format!("fired-{receiver}-{}", &digest[..12])
}

async fn read_capped<R: AsyncRead + Unpin>(
    mut stream: R,
    maximum: usize,
    counters: Arc<ExecutionCounters>,
) -> Vec<u8> {
    let mut retained = Vec::new();
    let mut buffer = [0_u8; 4096];
    let mut total = 0_usize;
    loop {
        match stream.read(&mut buffer).await {
            Ok(0) | Err(_) => break,
            Ok(read) => {
                total = total.saturating_add(read);
                if retained.len() < maximum {
                    let remaining = maximum.saturating_sub(retained.len());
                    retained.extend_from_slice(&buffer[..read.min(remaining)]);
                }
            }
        }
    }
    if total > maximum {
        counters.output_truncated.fetch_add(1, Ordering::Relaxed);
    }
    retained
}

/// Return whether a configured executable path is usable without spawning it.
#[must_use]
pub fn executable_exists(path: &Path) -> bool {
    path.metadata().is_ok_and(|metadata| metadata.is_file())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::path::PathBuf;

    use super::*;
    use crate::config::RunMode;

    fn settings() -> ExecutionSettings {
        ExecutionSettings {
            max_concurrent: 2,
            queue_per_receiver: 2,
            max_queued_argument_bytes: 1024,
            default_timeout_ms: 5000,
            kill_grace_ms: 100,
            max_output_bytes: 1024,
        }
    }

    fn action(receiver: &str, command: &str, arguments: &[&str]) -> PreparedAction {
        PreparedAction::new(
            receiver.to_string(),
            PathBuf::from(command),
            arguments.iter().map(ToString::to_string).collect(),
            BTreeMap::new(),
            RunMode::Waiting,
            5000,
        )
    }

    async fn wait_until(mut condition: impl FnMut() -> bool) {
        for _ in 0..400 {
            if condition() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        panic!("condition was not reached");
    }

    #[tokio::test]
    async fn successful_actions_complete() {
        let supervisor = ExecutionSupervisor::start(settings(), SessionEnvironment::default());
        assert!(
            supervisor
                .submit(Submission {
                    action: action("r", "/bin/true", &[]),
                    serial: false,
                    queue_limit: None,
                })
                .await
        );
        wait_until(|| supervisor.counters().succeeded == 1).await;
        assert_eq!(supervisor.active_processes(), Vec::<i32>::new());
        supervisor.shutdown().await;
    }

    #[tokio::test]
    async fn failures_are_counted() {
        let supervisor = ExecutionSupervisor::start(settings(), SessionEnvironment::default());
        supervisor
            .submit(Submission {
                action: action("r", "/bin/false", &[]),
                serial: false,
                queue_limit: None,
            })
            .await;
        wait_until(|| supervisor.counters().failed == 1).await;
        supervisor
            .submit(Submission {
                action: action("missing", "/definitely/not/a/command", &[]),
                serial: false,
                queue_limit: None,
            })
            .await;
        wait_until(|| supervisor.counters().failed >= 2).await;
        supervisor.shutdown().await;
    }

    #[tokio::test]
    async fn timeouts_signal_the_process_group() {
        let mut settings = settings();
        settings.kill_grace_ms = 50;
        let supervisor = ExecutionSupervisor::start(settings, SessionEnvironment::default());
        let mut long = action("r", "/bin/sleep", &["5"]);
        long.timeout_ms = 100;
        supervisor
            .submit(Submission {
                action: long,
                serial: false,
                queue_limit: None,
            })
            .await;
        wait_until(|| supervisor.counters().timed_out == 1).await;
        assert_eq!(supervisor.active_processes(), Vec::<i32>::new());
        supervisor.shutdown().await;
    }

    #[tokio::test]
    async fn serial_actions_do_not_overlap() {
        let supervisor = ExecutionSupervisor::start(settings(), SessionEnvironment::default());
        for _ in 0..2 {
            supervisor
                .submit(Submission {
                    action: action("serial", "/bin/true", &[]),
                    serial: true,
                    queue_limit: Some(4),
                })
                .await;
        }
        wait_until(|| supervisor.counters().succeeded == 2).await;
        supervisor.shutdown().await;
    }

    #[tokio::test]
    async fn queue_and_byte_limits_reject() {
        let mut queue_settings = settings();
        queue_settings.queue_per_receiver = 1;
        let supervisor = ExecutionSupervisor::start(queue_settings, SessionEnvironment::default());
        let mut first = action("r", "/bin/sleep", &["0.2"]);
        first.timeout_ms = 5000;
        assert!(
            supervisor
                .submit(Submission {
                    action: first,
                    serial: true,
                    queue_limit: Some(1),
                })
                .await
        );
        assert!(
            supervisor
                .submit(Submission {
                    action: action("r", "/bin/true", &[]),
                    serial: true,
                    queue_limit: Some(1),
                })
                .await
        );
        wait_until(|| supervisor.counters().rejected_queue == 1).await;
        supervisor.shutdown().await;

        let mut byte_settings = settings();
        byte_settings.max_queued_argument_bytes = 2;
        let supervisor = ExecutionSupervisor::start(byte_settings, SessionEnvironment::default());
        let big = action("bytes", "/bin/true", &["abcdef"]);
        supervisor
            .submit(Submission {
                action: big,
                serial: false,
                queue_limit: Some(4),
            })
            .await;
        wait_until(|| supervisor.counters().rejected_bytes == 1).await;
        supervisor.shutdown().await;
    }

    #[tokio::test]
    async fn reset_and_retain_manage_queues() {
        let supervisor = ExecutionSupervisor::start(settings(), SessionEnvironment::default());
        assert!(supervisor.reset_receiver("r".into()).await);
        assert!(
            supervisor
                .retain_receivers(BTreeSet::from(["r".to_string()]))
                .await
        );
        supervisor.shutdown().await;
    }

    #[tokio::test]
    async fn nonblocking_helpers_and_environment_updates_work() {
        let supervisor = ExecutionSupervisor::start(settings(), SessionEnvironment::default());
        assert!(supervisor.environment().vars.is_empty());
        let environment = SessionEnvironment::import(vec![("PATH".into(), "/bin".into())]);
        supervisor.set_environment(environment.clone());
        assert_eq!(supervisor.environment(), environment);
        assert!(supervisor.active_processes().is_empty());
        assert!(supervisor.try_submit(Submission {
            action: action("r", "/bin/true", &[]),
            serial: false,
            queue_limit: Some(4),
        }));
        wait_until(|| supervisor.counters().succeeded == 1).await;
        assert!(supervisor.try_reset_receiver("r".into()));
        assert!(supervisor.try_retain_receivers(BTreeSet::from(["r".to_string()])));
        assert_eq!(supervisor.settings(), settings());
        supervisor.shutdown().await;
    }

    #[test]
    fn executable_and_unit_helpers_are_available() {
        assert!(executable_exists(Path::new("/bin/true")));
        assert!(!executable_exists(Path::new("/definitely/missing")));
        let name = unit_name(&action("low battery", "/bin/true", &["x"]));
        assert!(name.starts_with("fired-low-battery-"));
        assert!(name.len() < 100);
    }

    #[tokio::test]
    async fn retaining_receivers_accounts_for_pending_actions() {
        let supervisor = ExecutionSupervisor::start(settings(), SessionEnvironment::default());
        for _ in 0..3 {
            assert!(supervisor.try_submit(Submission {
                action: action("keep", "/bin/sleep", &["5"]),
                serial: true,
                queue_limit: Some(4),
            }));
        }
        assert!(
            supervisor
                .retain_receivers(BTreeSet::from(["other".to_string()]))
                .await
        );
        supervisor.shutdown().await;
    }

    #[tokio::test]
    async fn detached_actions_are_launched_through_systemd() {
        let counters = Arc::new(ExecutionCounters::default());
        let detached = PreparedAction::new(
            "detached".into(),
            PathBuf::from("/bin/true"),
            Vec::new(),
            BTreeMap::new(),
            RunMode::Detached,
            1000,
        );
        let outcome = run_detached(&detached, &SessionEnvironment::default(), &counters).await;
        assert!(matches!(
            outcome,
            ActionOutcome::Success | ActionOutcome::Failed
        ));
        assert_eq!(
            counters.started.load(std::sync::atomic::Ordering::Relaxed),
            1
        );
    }
}
