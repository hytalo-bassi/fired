//! Command-line interfaces for the daemon and `firedctl`.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::{Duration, Instant};

use clap::{Parser, Subcommand};

use crate::beacon::lifecycle::StatusRegistry;
use crate::config::compiler::compile_candidate;
use crate::config::fingerprint::{ConfigKey, Fingerprint};
use crate::config::loader::{load_raw, RawConfiguration, RawFile};
use crate::control::client::ControlClient;
use crate::control::server::ControlServer;
use crate::event::{Event, EventData, EventKind, FieldValue, ObjectId};
use crate::execution::environment::SessionEnvironment;
use crate::execution::supervisor::ExecutionSupervisor;
use crate::runtime::coordinator::{
    default_config_directory, default_control_path, Coordinator, CoordinatorParts,
};
use crate::runtime::ingress::Ingress;
use crate::runtime::instance::InstanceLock;
use crate::runtime::router::trigger_fires;
use crate::state::schema::StateRequirements;
use crate::state::store::StateStore;

const CONTROL_CALL_TIMEOUT: Duration = Duration::from_secs(10);
const CONTROL_MAX_FRAME: usize = 16 * 1024 * 1024;

/// Daemon command-line arguments.
#[derive(Debug, Parser)]
#[command(name = "fired", version, about = "Linux event-to-action dispatcher")]
struct DaemonCli {
    /// Configuration directory.
    #[arg(long)]
    config: Option<PathBuf>,
    /// Control socket path.
    #[arg(long)]
    control: Option<PathBuf>,
    /// Log filter used when RUST_LOG is unset.
    #[arg(long, default_value = "info")]
    log_level: String,
}

/// `firedctl` command-line arguments.
#[derive(Debug, Parser)]
#[command(name = "firedctl", version, about = "Control a running fired daemon")]
struct CtlCli {
    /// Control socket path.
    #[arg(long, global = true)]
    control: Option<PathBuf>,
    /// Configuration directory used by offline commands.
    #[arg(long, global = true)]
    config: Option<PathBuf>,
    #[command(subcommand)]
    command: CtlCommand,
}

#[derive(Debug, Subcommand)]
enum CtlCommand {
    /// Show daemon health and counters.
    Status {
        /// Print the complete JSON result.
        #[arg(long)]
        json: bool,
    },
    /// List configured Beacons or show one.
    Beacons {
        /// Beacon source name.
        name: Option<String>,
        /// Print the complete JSON result.
        #[arg(long)]
        json: bool,
    },
    /// List configured Receivers or show one.
    Receivers {
        /// Receiver name.
        name: Option<String>,
        /// Print the complete JSON result.
        #[arg(long)]
        json: bool,
    },
    /// Publish a manual Event into the dispatch pipeline.
    Emit {
        /// Event source.
        #[arg(long)]
        source: String,
        /// Event name.
        #[arg(long)]
        event: String,
        /// Canonical object identity.
        #[arg(long)]
        object: Option<String>,
        /// Object type selector.
        #[arg(long)]
        object_type: Option<String>,
        /// Event kind: signal, change, added, removed, snapshot, or resync.
        #[arg(long, default_value = "change")]
        kind: String,
        /// JSON object of typed Event fields.
        #[arg(long, default_value = "{}")]
        data: String,
        /// Update the live StateStore before dispatch.
        #[arg(long)]
        update_state: bool,
    },
    /// Perform an incremental transactional reload.
    Reload {
        /// Print the complete JSON result.
        #[arg(long)]
        json: bool,
    },
    /// Validate the on-disk configuration without changing the runtime.
    Validate {
        /// Print the complete JSON result.
        #[arg(long)]
        json: bool,
    },
    /// Show built-in Beacon types and catalogues.
    BeaconTypes {
        /// Print the complete JSON result.
        #[arg(long)]
        json: bool,
    },
    /// Show configured sources and available event names.
    Sources {
        /// Print the complete JSON result.
        #[arg(long)]
        json: bool,
    },
    /// Evaluate one Receiver offline without executing its command.
    Test {
        /// Receiver name.
        receiver: String,
        /// Event kind to evaluate.
        #[arg(long, default_value = "change")]
        kind: String,
        /// Canonical object identity.
        #[arg(long)]
        object: Option<String>,
        /// State fields before the Event, as JSON.
        #[arg(long, default_value = "{}")]
        state_before: String,
        /// State fields after the Event, as JSON.
        #[arg(long, default_value = "{}")]
        state_after: String,
        /// Event fields, as JSON.
        #[arg(long, default_value = "{}")]
        event_data: String,
        /// Print the complete JSON result.
        #[arg(long)]
        json: bool,
    },
    /// Import the active desktop session environment.
    SessionEnv {
        #[command(subcommand)]
        command: SessionEnvCommand,
    },
    /// Read fired logs from journald.
    Logs {
        /// Follow new entries.
        #[arg(long)]
        follow: bool,
        /// Filter entries mentioning a Receiver.
        #[arg(long)]
        receiver: Option<String>,
        /// Filter entries mentioning a Beacon.
        #[arg(long)]
        beacon: Option<String>,
    },
    /// Ask the daemon to drain and stop.
    Shutdown,
}

#[derive(Debug, Subcommand)]
enum SessionEnvCommand {
    /// Import allowlisted variables and re-resolve executables.
    Import,
}

/// Run the daemon.
pub async fn daemon_main() -> ExitCode {
    let cli = DaemonCli::parse();
    crate::logging::init(&cli.log_level);
    match run_daemon(cli).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("fired: {error}");
            ExitCode::FAILURE
        }
    }
}

/// Run `firedctl`.
pub async fn ctl_main() -> ExitCode {
    let cli = CtlCli::parse();
    match run_ctl(cli).await {
        Ok(code) => code,
        Err(error) => {
            eprintln!("firedctl: {error}");
            ExitCode::FAILURE
        }
    }
}

async fn run_daemon(cli: DaemonCli) -> crate::error::Result<()> {
    let control_path = cli.control.unwrap_or_else(default_control_path);
    let config_directory = cli.config.unwrap_or_else(default_config_directory);
    let lock_path = control_path.with_file_name("instance.lock");
    let lock = InstanceLock::acquire(&lock_path)?;

    let environment = session_environment();
    let (raw, mut load_errors) = match load_raw(&config_directory) {
        Ok(raw) => (raw, Vec::new()),
        Err(errors) => (empty_configuration(&config_directory), errors),
    };
    let mut configuration = crate::config::compiler::compile_initial(&raw, &environment);
    configuration.errors.append(&mut load_errors);
    if !configuration.errors.is_empty() {
        configuration.degraded = true;
    }
    for error in &configuration.errors {
        tracing::warn!(%error, "configuration diagnostic");
    }
    let settings = configuration.settings.clone();

    let capacity = settings
        .ingress
        .max_events_per_beacon
        .saturating_mul(configuration.beacons.len().saturating_add(1))
        .clamp(64, 65_536);
    let (ingress, ingress_handle) = Ingress::new(settings.ingress, capacity);
    let statuses = StatusRegistry::new();
    let supervisor = ExecutionSupervisor::start(settings.execution, environment.clone());
    let (control_sender, control) = tokio::sync::mpsc::channel(64);
    let server = ControlServer::bind(&control_path, settings.control, control_sender)?;

    let parts = CoordinatorParts {
        configuration,
        settings,
        config_directory: config_directory.clone(),
        environment,
        ingress,
        ingress_handle,
        supervisor,
        statuses,
        control,
    };
    let mut coordinator = Coordinator::new(parts);

    tracing::info!(
        pid = std::process::id(),
        version = crate::VERSION,
        config = %config_directory.display(),
        control = %control_path.display(),
        "fired started"
    );

    let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let mut sigint = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;
    tokio::select! {
        reason = coordinator.run() => {
            tracing::info!(?reason, "coordinator stopped");
        }
        _ = sigterm.recv() => {
            tracing::info!("received SIGTERM");
        }
        _ = sigint.recv() => {
            tracing::info!("received SIGINT");
        }
    }
    if tokio::time::timeout(Duration::from_secs(10), coordinator.shutdown())
        .await
        .is_err()
    {
        tracing::warn!("shutdown exceeded the overall 10 second deadline");
    }
    server.shutdown();
    drop(lock);
    Ok(())
}

async fn run_ctl(cli: CtlCli) -> Result<ExitCode, String> {
    let control_path = cli.control.unwrap_or_else(default_control_path);
    let config_directory = cli.config.unwrap_or_else(default_config_directory);
    match cli.command {
        CtlCommand::Status { json } => {
            let value = call(&control_path, "status", serde_json::json!({})).await?;
            if json {
                print_json(&value);
            } else {
                print_status(&value);
            }
            Ok(ExitCode::SUCCESS)
        }
        CtlCommand::Beacons { name, json } => {
            let mut params = serde_json::Map::new();
            if let Some(name) = &name {
                params.insert("name".into(), serde_json::Value::String(name.clone()));
            }
            let value = call(&control_path, "beacons", params.into()).await?;
            if json {
                print_json(&value);
            } else {
                print_beacons(&value);
            }
            Ok(ExitCode::SUCCESS)
        }
        CtlCommand::Receivers { name, json } => {
            let mut params = serde_json::Map::new();
            if let Some(name) = &name {
                params.insert("name".into(), serde_json::Value::String(name.clone()));
            }
            let value = call(&control_path, "receivers", params.into()).await?;
            if json {
                print_json(&value);
            } else {
                print_receivers(&value);
            }
            Ok(ExitCode::SUCCESS)
        }
        CtlCommand::Emit {
            source,
            event,
            object,
            object_type,
            kind,
            data,
            update_state,
        } => {
            let data: BTreeMap<String, FieldValue> =
                serde_json::from_str(&data).map_err(|error| format!("invalid --data: {error}"))?;
            let value = call(
                &control_path,
                "emit",
                serde_json::json!({
                    "source": source,
                    "event": event,
                    "object": object,
                    "object_type": object_type,
                    "kind": kind,
                    "data": data,
                    "update_state": update_state,
                }),
            )
            .await?;
            if value.get("accepted").and_then(serde_json::Value::as_bool) == Some(true) {
                println!(
                    "Event accepted; {} action(s) submitted",
                    value
                        .get("actions_submitted")
                        .and_then(serde_json::Value::as_u64)
                        .unwrap_or(0)
                );
                Ok(ExitCode::SUCCESS)
            } else {
                Err("daemon rejected the Event".to_string())
            }
        }
        CtlCommand::Reload { json } => {
            let value = call(&control_path, "reload", serde_json::json!({})).await?;
            if json {
                print_json(&value);
            } else {
                print_reload(&value);
            }
            Ok(ExitCode::SUCCESS)
        }
        CtlCommand::Validate { json } => {
            let result = validate_offline(&config_directory).await;
            if json {
                print_json(&result);
            } else if result.get("valid").and_then(serde_json::Value::as_bool) == Some(true) {
                println!("Configuration is valid.");
            } else {
                println!("Configuration is invalid:");
                if let Some(errors) = result.get("errors").and_then(serde_json::Value::as_array) {
                    for error in errors {
                        println!("  - {}", error.as_str().unwrap_or("unknown error"));
                    }
                }
            }
            Ok(
                if result.get("valid").and_then(serde_json::Value::as_bool) == Some(true) {
                    ExitCode::SUCCESS
                } else {
                    ExitCode::FAILURE
                },
            )
        }
        CtlCommand::BeaconTypes { json } => {
            let value = beacon_types_json();
            if json {
                print_json(&value);
            } else {
                print_beacon_types(&value);
            }
            Ok(ExitCode::SUCCESS)
        }
        CtlCommand::Sources { json } => {
            let value = call(&control_path, "sources", serde_json::json!({})).await?;
            if json {
                print_json(&value);
            } else if let Some(sources) = value.get("sources").and_then(serde_json::Value::as_array)
            {
                for source in sources {
                    let name = source
                        .get("name")
                        .and_then(serde_json::Value::as_str)
                        .unwrap_or("?");
                    let kind = source
                        .get("type")
                        .and_then(serde_json::Value::as_str)
                        .unwrap_or("?");
                    let enabled = source
                        .get("enabled")
                        .and_then(serde_json::Value::as_bool)
                        .unwrap_or(false);
                    let events = source
                        .get("events")
                        .and_then(serde_json::Value::as_array)
                        .map(|events| {
                            events
                                .iter()
                                .filter_map(serde_json::Value::as_str)
                                .collect::<Vec<_>>()
                                .join(", ")
                        })
                        .unwrap_or_default();
                    println!(
                        "{name} ({kind}, {}): {events}",
                        if enabled { "enabled" } else { "disabled" }
                    );
                }
            }
            Ok(ExitCode::SUCCESS)
        }
        CtlCommand::Test {
            receiver,
            kind,
            object,
            state_before,
            state_after,
            event_data,
            json,
        } => {
            let result = test_receiver(
                &config_directory,
                &receiver,
                &kind,
                object.as_deref(),
                &state_before,
                &state_after,
                &event_data,
            )
            .await
            .map_err(|error| error.join("; "))?;
            if json {
                print_json(&result);
            } else {
                print_test(&result);
            }
            Ok(ExitCode::SUCCESS)
        }
        CtlCommand::SessionEnv {
            command: SessionEnvCommand::Import,
        } => {
            let value = call(&control_path, "session-env", serde_json::json!({})).await?;
            println!(
                "Imported {} session variables; {} Receivers and {} Beacons updated.",
                value
                    .get("variables")
                    .and_then(serde_json::Value::as_u64)
                    .unwrap_or(0),
                value
                    .get("receivers_updated")
                    .and_then(serde_json::Value::as_u64)
                    .unwrap_or(0),
                value
                    .get("beacons_restarted")
                    .and_then(serde_json::Value::as_u64)
                    .unwrap_or(0),
            );
            Ok(ExitCode::SUCCESS)
        }
        CtlCommand::Logs {
            follow,
            receiver,
            beacon,
        } => {
            let mut command = std::process::Command::new("journalctl");
            command.args(["--user-unit", "fired.service", "--no-pager"]);
            if follow {
                command.args(["--follow", "--output=short-iso"]);
            }
            if let Some(receiver) = receiver {
                command.args(["--grep", &format!("receiver={receiver}")]);
            } else if let Some(beacon) = beacon {
                command.args(["--grep", &format!("beacon={beacon}")]);
            }
            let status = match command.status() {
                Ok(status) => status,
                Err(error) => return Err(format!("cannot run journalctl: {error}")),
            };
            Ok(if status.success() {
                ExitCode::SUCCESS
            } else {
                ExitCode::FAILURE
            })
        }
        CtlCommand::Shutdown => {
            let _ = call(&control_path, "shutdown", serde_json::json!({})).await?;
            println!("Shutdown requested.");
            Ok(ExitCode::SUCCESS)
        }
    }
}

async fn call(
    path: &Path,
    method: &str,
    params: serde_json::Value,
) -> Result<serde_json::Value, String> {
    let mut client = match ControlClient::connect(path, CONTROL_MAX_FRAME).await {
        Ok(client) => client,
        Err(error) => return Err(error.to_string()),
    };
    match client.call(method, params, CONTROL_CALL_TIMEOUT).await {
        Ok(value) => Ok(value),
        Err(error) => Err(error.to_string()),
    }
}

fn empty_configuration(directory: &Path) -> RawConfiguration {
    RawConfiguration {
        directory: directory.to_path_buf(),
        main: RawFile {
            key: ConfigKey::new(crate::config::fingerprint::ConfigKind::Main, "fired"),
            path: directory.join("fired.yaml"),
            bytes: Vec::new(),
            fingerprint: Fingerprint::of(&[]),
        },
        beacons: BTreeMap::new(),
        receivers: BTreeMap::new(),
    }
}

fn session_environment() -> SessionEnvironment {
    SessionEnvironment::import_active_session()
}

async fn validate_offline(directory: &Path) -> serde_json::Value {
    let environment = session_environment();
    let errors = match load_raw(directory) {
        Ok(raw) => compile_candidate(&raw, None, &environment)
            .err()
            .map(|errors| errors.iter().map(ToString::to_string).collect::<Vec<_>>())
            .unwrap_or_default(),
        Err(errors) => errors.iter().map(ToString::to_string).collect(),
    };
    serde_json::json!({"valid": errors.is_empty(), "errors": errors})
}

fn beacon_types_json() -> serde_json::Value {
    let types: Vec<_> = crate::event::catalogue::builtin_beacon_types()
        .into_iter()
        .map(|info| {
            serde_json::json!({
                "name": info.name,
                "description": info.description,
                "events": info.descriptor.events.iter().map(|(name, descriptor)| {
                    serde_json::json!({
                        "name": name.as_str(),
                        "kinds": descriptor.kinds.iter().map(|kind| kind.as_str()).collect::<Vec<_>>(),
                        "fields": descriptor.fields.iter().map(|(field, field_type)| (field.clone(), field_type.to_string())).collect::<BTreeMap<_, _>>(),
                    })
                }).collect::<Vec<_>>(),
                "state": if info.descriptor.state.is_stateful() { "snapshot" } else { "stateless" },
            })
        })
        .collect();
    serde_json::json!({"beacon_types": types})
}

async fn test_receiver(
    directory: &Path,
    receiver_name: &str,
    kind: &str,
    object: Option<&str>,
    state_before: &str,
    state_after: &str,
    event_data: &str,
) -> Result<serde_json::Value, Vec<String>> {
    let environment = session_environment();
    let raw = load_raw(directory)
        .map_err(|errors| errors.iter().map(ToString::to_string).collect::<Vec<_>>())?;
    let configuration = compile_candidate(&raw, None, &environment)
        .map_err(|errors| errors.iter().map(ToString::to_string).collect::<Vec<_>>())?;
    let Some(receiver) = configuration.receivers.get(receiver_name) else {
        return Err(vec![format!(
            "Receiver `{receiver_name}` is not configured"
        )]);
    };
    if !receiver.enabled {
        return Err(vec![format!("Receiver `{receiver_name}` is disabled")]);
    }
    let before: BTreeMap<String, FieldValue> = serde_json::from_str(state_before)
        .map_err(|error| vec![format!("invalid --state-before: {error}")])?;
    let after: BTreeMap<String, FieldValue> = serde_json::from_str(state_after)
        .map_err(|error| vec![format!("invalid --state-after: {error}")])?;
    let data: BTreeMap<String, FieldValue> = serde_json::from_str(event_data)
        .map_err(|error| vec![format!("invalid --event-data: {error}")])?;
    let kind = EventKind::parse(kind).map_err(|error| vec![error.to_string()])?;
    let object = object
        .map(|value| ObjectId::new(value.to_string()))
        .transpose()
        .map_err(|error| vec![error.to_string()])?;

    let source = receiver.selector.source.clone();
    let mut requirements = StateRequirements::default();
    for (field, field_type) in &receiver.state_requirements {
        requirements.insert(source.clone(), field.clone(), field_type.clone());
    }
    let mut store = StateStore::new(
        crate::config::compiler::RuntimeSettings::defaults().state,
        requirements,
    );
    let state_event = |bytes: &BTreeMap<String, FieldValue>, kind: EventKind| {
        Event::new(
            source.clone(),
            receiver.selector.event.clone(),
            object.clone(),
            receiver.selector.object_type.clone(),
            kind,
            EventData::from(bytes.clone()),
            Instant::now(),
        )
    };
    let _ = store.apply_event(&state_event(&before, EventKind::Snapshot), true);
    let event = Event::new(
        source.clone(),
        receiver.selector.event.clone(),
        object.clone(),
        receiver.selector.object_type.clone(),
        kind,
        EventData::from(data),
        Instant::now(),
    );
    let before_result = crate::runtime::filter::evaluate(
        &receiver.conditions,
        &state_event(&before, EventKind::Snapshot),
        &store,
        &source,
        object.as_ref(),
    );
    let _ = store.apply_event(&state_event(&after, EventKind::Snapshot), true);
    let after_result = crate::runtime::filter::evaluate(
        &receiver.conditions,
        &event,
        &store,
        &source,
        object.as_ref(),
    );
    let fire = match receiver.trigger {
        crate::config::Trigger::EachEvent => after_result.is_match(),
        trigger if kind == EventKind::Snapshot => {
            let target = matches!(trigger, crate::config::Trigger::BecomesTrue);
            receiver.include_initial
                && after_result.as_known() == Some(target)
                && after_result != crate::runtime::filter::FilterResult::Unknown
        }
        trigger if kind == EventKind::Resync => {
            receiver.include_resync
                && trigger_fires(trigger, before_result.as_known(), after_result.as_known())
        }
        trigger => trigger_fires(trigger, before_result.as_known(), after_result.as_known()),
    };
    let rendered = if fire {
        receiver
            .action
            .render(&event.data, |field| {
                store.value(&source, object.as_ref(), field)
            })
            .ok()
    } else {
        None
    };
    Ok(serde_json::json!({
        "receiver": receiver.name,
        "before": result_name(before_result),
        "after": result_name(after_result),
        "fires": fire,
        "trigger": match receiver.trigger {
            crate::config::Trigger::EachEvent => "each_event",
            crate::config::Trigger::BecomesTrue => "becomes_true",
            crate::config::Trigger::BecomesFalse => "becomes_false",
        },
        "include_initial": receiver.include_initial,
        "include_resync": receiver.include_resync,
        "executable": receiver.action.command.resolved.as_ref().map(|path| path.display().to_string()),
        "arguments": rendered,
        "command_not_executed": true,
    }))
}

fn result_name(result: crate::runtime::filter::FilterResult) -> &'static str {
    match result {
        crate::runtime::filter::FilterResult::Match => "match",
        crate::runtime::filter::FilterResult::NoMatch => "no_match",
        crate::runtime::filter::FilterResult::Unknown => "unknown",
    }
}

fn print_json(value: &serde_json::Value) {
    match serde_json::to_string_pretty(value) {
        Ok(text) => println!("{text}"),
        Err(error) => eprintln!("firedctl: cannot render JSON: {error}"),
    }
}

fn print_status(value: &serde_json::Value) {
    let get = |pointer: &str| value.pointer(pointer);
    let health = value
        .get("health")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("unknown");
    let pid = value
        .get("pid")
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(0);
    let uptime = value
        .get("uptime_ms")
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(0);
    let beacons_ready = get("/beacons/ready")
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(0);
    let beacons_degraded = get("/beacons/degraded")
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(0);
    let receivers = get("/receivers/enabled")
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(0);
    let running = get("/actions/running")
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(0);
    let outstanding = get("/actions/outstanding")
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(0);
    let objects = get("/state/objects")
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(0);
    let fields = get("/state/fields")
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(0);
    let dropped = get("/ingress/dropped_count")
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(0);
    let resyncs = get("/state/resynchronizations")
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(0);
    let rate = get("/router/rate_suppressed")
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(0);
    let cooldown = get("/router/cooldown_suppressed")
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(0);
    println!("fired {health}");
    println!("  pid {pid}, uptime {:.1}s", uptime as f64 / 1000.0);
    println!("  Beacons: {beacons_ready} ready, {beacons_degraded} degraded");
    println!("  Receivers enabled: {receivers}");
    println!("  Actions: {running} running, {outstanding} outstanding");
    println!("  State: {objects} objects, {fields} fields, {resyncs} resynchronizations");
    println!(
        "  Queue drops: {dropped}; rate suppressions: {rate}; cooldown suppressions: {cooldown}"
    );
    if let Some(errors) = get("/configuration/errors").and_then(serde_json::Value::as_array) {
        if !errors.is_empty() {
            println!("  Configuration errors:");
            for error in errors {
                println!("    - {}", error.as_str().unwrap_or("unknown"));
            }
        }
    }
}

fn print_beacons(value: &serde_json::Value) {
    let Some(items) = value.as_array() else {
        print_json(value);
        return;
    };
    for item in items {
        let name = item
            .get("name")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("?");
        let kind = item
            .get("beacon_type")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("?");
        let state = item
            .get("state")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("?");
        let referenced = item
            .get("referenced")
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false);
        let enabled = item
            .get("enabled")
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false);
        let events = item
            .get("events")
            .and_then(serde_json::Value::as_array)
            .map(|events| {
                events
                    .iter()
                    .filter_map(serde_json::Value::as_str)
                    .collect::<Vec<_>>()
                    .join(", ")
            })
            .unwrap_or_default();
        println!(
            "{name} ({kind}): {state}{}",
            if referenced { ", referenced" } else { ", idle" }
        );
        println!("  enabled: {enabled}; events: {events}");
        if let Some(connection) = item.get("connection").and_then(serde_json::Value::as_str) {
            println!("  connection: {connection}");
        }
        if let Some(error) = item.get("last_error").and_then(serde_json::Value::as_str) {
            println!("  last error: {error}");
        }
    }
}

fn print_receivers(value: &serde_json::Value) {
    let Some(items) = value
        .get("receivers")
        .and_then(serde_json::Value::as_array)
        .or_else(|| value.as_array())
    else {
        print_json(value);
        return;
    };
    for item in items {
        let name = item
            .get("name")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("?");
        let enabled = item
            .get("enabled")
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false);
        let source = item
            .get("source")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("?");
        let event = item
            .get("event")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("?");
        let trigger = item
            .get("trigger")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("?");
        println!(
            "{name}: {source}.{event}, {trigger}{}",
            if enabled { "" } else { " (disabled)" }
        );
        if let Some(description) = item.get("description").and_then(serde_json::Value::as_str) {
            if !description.is_empty() {
                println!("  {description}");
            }
        }
        if let Some(conditions) = item.get("conditions").and_then(serde_json::Value::as_array) {
            for condition in conditions {
                println!(
                    "  condition: {}",
                    serde_json::to_string(condition).unwrap_or_default()
                );
            }
        }
        if let Some(command) = item.get("executable").and_then(serde_json::Value::as_str) {
            let args = item
                .get("arguments")
                .and_then(serde_json::Value::as_array)
                .map(|args| {
                    args.iter()
                        .filter_map(serde_json::Value::as_str)
                        .collect::<Vec<_>>()
                        .join(" ")
                })
                .unwrap_or_default();
            println!("  command: {command} {args}");
        }
        if let Some(reason) = item
            .get("blocked_reason")
            .and_then(serde_json::Value::as_str)
        {
            println!("  blocked: {reason}");
        }
    }
}

fn print_reload(value: &serde_json::Value) {
    let count = |path: &str| {
        value
            .pointer(path)
            .and_then(serde_json::Value::as_u64)
            .unwrap_or(0)
    };
    println!("Reload completed in {} ms", count("/duration_ms"));
    for kind in ["beacons", "receivers"] {
        println!("{kind}:");
        for field in ["unchanged", "added", "changed", "removed"] {
            println!("  {field}: {}", count(&format!("/{kind}/{field}")));
        }
    }
    println!("Runtime objects:");
    println!("  reused: {}", count("/reused"));
    println!("  created: {}", count("/created"));
    println!("  retired: {}", count("/retired"));
    println!("State:");
    println!("  retained fields: {}", count("/retained_fields"));
    println!("  added fields: {}", count("/added_fields"));
    println!("  removed fields: {}", count("/removed_fields"));
    println!(
        "Dispatch router: {}",
        if value
            .get("router_rebuilt")
            .and_then(serde_json::Value::as_bool)
            == Some(true)
        {
            "rebuilt"
        } else {
            "retained"
        }
    );
}

fn print_beacon_types(value: &serde_json::Value) {
    let Some(types) = value
        .get("beacon_types")
        .and_then(serde_json::Value::as_array)
    else {
        print_json(value);
        return;
    };
    for item in types {
        let name = item
            .get("name")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("?");
        let state = item
            .get("state")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("?");
        println!("{name} ({state})");
        if let Some(description) = item.get("description").and_then(serde_json::Value::as_str) {
            println!("  {description}");
        }
        if let Some(events) = item.get("events").and_then(serde_json::Value::as_array) {
            for event in events {
                let event_name = event
                    .get("name")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or("?");
                let fields = event
                    .get("fields")
                    .and_then(serde_json::Value::as_object)
                    .map(|fields| {
                        fields
                            .iter()
                            .map(|(field, field_type)| {
                                format!("{field}: {}", field_type.as_str().unwrap_or("?"))
                            })
                            .collect::<Vec<_>>()
                            .join(", ")
                    })
                    .unwrap_or_default();
                println!("  {event_name}: {fields}");
            }
        }
    }
}

fn print_test(value: &serde_json::Value) {
    let receiver = value
        .get("receiver")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("?");
    let before = value
        .get("before")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("?");
    let after = value
        .get("after")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("?");
    let fires = value
        .get("fires")
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false);
    println!("Receiver {receiver}");
    println!("  before: {before}");
    println!("  after:  {after}");
    println!("  fires:  {fires}");
    if fires {
        if let Some(command) = value.get("executable").and_then(serde_json::Value::as_str) {
            println!("  command: {command}");
        }
        if let Some(arguments) = value.get("arguments").and_then(serde_json::Value::as_array) {
            println!(
                "  arguments: {:?}",
                arguments
                    .iter()
                    .filter_map(serde_json::Value::as_str)
                    .collect::<Vec<_>>()
            );
        }
    }
    println!("  command not executed");
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::{FieldScope, SourceId};
    use tokio::net::UnixListener;

    fn write_tree() -> tempfile::TempDir {
        let temp = tempfile::tempdir().expect("tempdir");
        std::fs::create_dir_all(temp.path().join("beacons")).expect("mkdir");
        std::fs::create_dir_all(temp.path().join("receivers")).expect("mkdir");
        std::fs::write(
            temp.path().join("beacons/upower.yaml"),
            "name: upower\ntype: upower\n",
        )
        .expect("write");
        std::fs::write(
            temp.path().join("receivers/low.yaml"),
            "name: low\non:\n  source: upower\n  event: display-state-changed\n  object_type: display-device\nwhen:\n  all:\n    - field: state.Percentage\n      operator: less_than\n      value: 15\ntrigger: becomes_true\ninclude_initial: true\ninclude_resync: true\nrun:\n  command: /bin/true\n  args:\n    - template: \"{{ state.Percentage | fixed(1) }}\"\n",
        )
        .expect("write");
        temp
    }

    #[test]
    fn empty_configuration_has_stable_main_key() {
        let raw = empty_configuration(Path::new("/nonexistent"));
        assert_eq!(raw.main.key.name, "fired");
        assert!(raw.beacons.is_empty());
        assert!(raw.receivers.is_empty());
    }

    #[test]
    fn result_names_cover_the_filter_tristate() {
        assert_eq!(
            result_name(crate::runtime::filter::FilterResult::Match),
            "match"
        );
        assert_eq!(
            result_name(crate::runtime::filter::FilterResult::NoMatch),
            "no_match"
        );
        assert_eq!(
            result_name(crate::runtime::filter::FilterResult::Unknown),
            "unknown"
        );
        let _ = (FieldScope::Event, SourceId::new("s").expect("source"));
    }

    #[test]
    fn offline_validation_reports_valid_and_invalid_trees() {
        let temp = write_tree();
        let valid = tokio::runtime::Runtime::new()
            .expect("runtime")
            .block_on(validate_offline(temp.path()));
        assert_eq!(valid["valid"], true);
        std::fs::write(
            temp.path().join("receivers/broken.yaml"),
            "name: broken\non:\n  source: missing\n  event: x\ntrigger: each_event\nrun:\n  command: /bin/true\n",
        )
        .expect("write");
        let invalid = tokio::runtime::Runtime::new()
            .expect("runtime")
            .block_on(validate_offline(temp.path()));
        assert_eq!(invalid["valid"], false);
        assert!(invalid["errors"]
            .as_array()
            .is_some_and(|errors| !errors.is_empty()));
    }

    #[tokio::test]
    async fn offline_receiver_tests_cover_initial_resync_and_errors() {
        let temp = write_tree();
        let initial = test_receiver(
            temp.path(),
            "low",
            "snapshot",
            Some("/org/freedesktop/UPower/devices/DisplayDevice"),
            "{}",
            "{\"Percentage\":10.0,\"State\":\"discharging\"}",
            "{\"Percentage\":10.0,\"State\":\"discharging\"}",
        )
        .await
        .expect("initial");
        assert_eq!(initial["before"], "unknown");
        assert_eq!(initial["fires"], true);
        assert!(initial["arguments"].is_array());

        let resync = test_receiver(
            temp.path(),
            "low",
            "resync",
            Some("/org/freedesktop/UPower/devices/DisplayDevice"),
            "{\"Percentage\":20.0,\"State\":\"discharging\"}",
            "{\"Percentage\":10.0,\"State\":\"discharging\"}",
            "{\"Percentage\":10.0,\"State\":\"discharging\"}",
        )
        .await
        .expect("resync");
        assert_eq!(resync["fires"], true);

        let error = test_receiver(temp.path(), "missing", "change", None, "{}", "{}", "{}")
            .await
            .expect_err("missing receiver");
        assert!(error[0].contains("not configured"));
        assert!(
            test_receiver(temp.path(), "low", "not-a-kind", None, "{}", "{}", "{}")
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn offline_receiver_rejects_bad_inputs_and_missing_trees() {
        let temp = write_tree();
        for (before, after, data) in [("{", "{}", "{}"), ("{}", "{", "{}"), ("{}", "{}", "{")] {
            assert!(
                test_receiver(temp.path(), "low", "change", None, before, after, data)
                    .await
                    .is_err()
            );
        }
        assert!(test_receiver(
            temp.path(),
            "low",
            "change",
            Some("bad\nobject"),
            "{}",
            "{}",
            "{}"
        )
        .await
        .is_err());
        let missing = temp.path().join("missing");
        assert!(
            test_receiver(&missing, "low", "change", None, "{}", "{}", "{}")
                .await
                .is_err()
        );

        std::fs::write(
            temp.path().join("receivers/broken.yaml"),
            "name: broken\non:\n  source: absent\n  event: display-state-changed\nrun:\n  command: /bin/true\n",
        )
        .expect("write broken receiver");
        assert!(
            test_receiver(temp.path(), "broken", "change", None, "{}", "{}", "{}")
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn control_calls_report_connection_and_protocol_errors() {
        let temp = tempfile::tempdir().expect("tempdir");
        let missing = temp.path().join("missing.sock");
        let error = call(&missing, "ping", serde_json::json!({}))
            .await
            .expect_err("missing socket");
        assert!(!error.is_empty());

        let path = temp.path().join("control.sock");
        let listener = UnixListener::bind(&path).expect("bind");
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("accept");
            drop(stream);
        });
        let error = call(&path, "ping", serde_json::json!({}))
            .await
            .expect_err("closed connection");
        assert!(!error.is_empty());
        server.await.expect("server");
    }

    #[test]
    fn printers_accept_complete_and_minimal_payloads() {
        print_json(&serde_json::json!({"answer": 42}));
        print_status(&serde_json::json!({
            "health": "ok",
            "pid": 1,
            "uptime_ms": 1000,
            "beacons": {"ready": 1, "degraded": 0},
            "receivers": {"enabled": 1},
            "actions": {"running": 0, "outstanding": 0},
            "state": {"objects": 1, "fields": 2, "resynchronizations": 0},
            "ingress": {"dropped_count": 0},
            "router": {"rate_suppressed": 0, "cooldown_suppressed": 0},
            "configuration": {"errors": []}
        }));
        print_status(&serde_json::json!({
            "health": "degraded",
            "configuration": {"errors": ["bad"]}
        }));
        print_beacons(&serde_json::json!([{
            "name": "upower",
            "beacon_type": "upower",
            "state": "ready",
            "referenced": true,
            "enabled": true,
            "events": ["display-state-changed"],
            "connection": "system bus",
            "last_error": "none"
        }]));
        print_beacons(&serde_json::json!({"not": "an array"}));
        print_receivers(&serde_json::json!({"receivers": [{
            "name": "low",
            "enabled": true,
            "source": "upower",
            "event": "display-state-changed",
            "trigger": "becomes_true",
            "description": "low battery",
            "conditions": [{"field": "state.Percentage", "operator": "less_than", "value": 15.0}],
            "executable": "/bin/true",
            "arguments": ["--id", "x"],
            "blocked_reason": "none"
        }]}));
        print_receivers(&serde_json::json!([{"name": "raw"}]));
        print_reload(&serde_json::json!({
            "duration_ms": 4,
            "beacons": {"unchanged": 1, "added": 0, "changed": 1, "removed": 0},
            "receivers": {"unchanged": 2, "added": 1, "changed": 0, "removed": 0},
            "reused": 3, "created": 2, "retired": 1,
            "retained_fields": 1, "added_fields": 1, "removed_fields": 0,
            "router_rebuilt": true
        }));
        print_beacon_types(&beacon_types_json());
        print_beacon_types(&serde_json::json!({"beacon_types": "bad"}));
        print_test(&serde_json::json!({
            "receiver": "low",
            "before": "match",
            "after": "match",
            "fires": true,
            "executable": "/bin/true",
            "arguments": ["--x"]
        }));
        print_test(
            &serde_json::json!({"receiver": "low", "before": "unknown", "after": "no_match", "fires": false}),
        );
    }

    async fn mock_daemon(path: &Path) -> (ControlServer, tokio::task::JoinHandle<()>) {
        let (sender, mut receiver) = tokio::sync::mpsc::channel(8);
        let server = ControlServer::bind(
            path,
            crate::config::ControlSettings {
                max_connections: 8,
                max_frame_bytes: 1_048_576,
                read_timeout_ms: 2_000,
            },
            sender,
        )
        .expect("bind control server");
        let responder = tokio::spawn(async move {
            while let Some(pending) = receiver.recv().await {
                let result = match pending.request.method.as_str() {
                    "status" => serde_json::json!({
                        "health": "ok",
                        "pid": 1,
                        "uptime_ms": 1,
                        "beacons": {"ready": 1, "degraded": 0},
                        "receivers": {"enabled": 1},
                        "actions": {"running": 0, "outstanding": 0},
                        "state": {"objects": 0, "fields": 0, "resynchronizations": 0},
                        "ingress": {"dropped_count": 0},
                        "router": {"rate_suppressed": 0, "cooldown_suppressed": 0},
                        "configuration": {"errors": []}
                    }),
                    "beacons" => serde_json::json!([{
                        "name": "upower",
                        "beacon_type": "upower",
                        "state": "ready",
                        "referenced": true,
                        "enabled": true,
                        "events": ["display-state-changed"],
                        "connection": "system bus",
                        "last_error": null
                    }]),
                    "receivers" => serde_json::json!({"receivers": [{
                        "name": "low",
                        "enabled": true,
                        "source": "upower",
                        "event": "display-state-changed",
                        "trigger": "becomes_true",
                        "description": "",
                        "conditions": [],
                        "executable": "/bin/true",
                        "arguments": [],
                        "blocked_reason": null
                    }]}),
                    "emit" => serde_json::json!({"accepted": true, "actions_submitted": 1}),
                    "reload" => serde_json::json!({
                        "duration_ms": 1,
                        "beacons": {"unchanged": 1, "added": 0, "changed": 0, "removed": 0},
                        "receivers": {"unchanged": 1, "added": 0, "changed": 0, "removed": 0},
                        "reused": 1,
                        "created": 0,
                        "retired": 0,
                        "retained_fields": 1,
                        "added_fields": 0,
                        "removed_fields": 0,
                        "router_rebuilt": false
                    }),
                    "sources" => serde_json::json!({"sources": [{
                        "name": "upower",
                        "type": "upower",
                        "enabled": true,
                        "events": ["display-state-changed"]
                    }]}),
                    "session-env" => serde_json::json!({
                        "imported": true,
                        "variables": 4,
                        "receivers_updated": 1,
                        "beacons_restarted": 0
                    }),
                    "shutdown" => serde_json::json!({"draining": true}),
                    other => serde_json::json!({"unknown": other}),
                };
                let _ = pending
                    .reply
                    .send(crate::control::protocol::ControlResponse::success(
                        pending.request.id,
                        result,
                    ));
            }
        });
        (server, responder)
    }

    async fn run(path: &Path, config: &Path, command: CtlCommand) -> Result<ExitCode, String> {
        run_ctl(CtlCli {
            control: Some(path.to_path_buf()),
            config: Some(config.to_path_buf()),
            command,
        })
        .await
    }

    #[tokio::test]
    async fn every_control_command_executes_against_a_mock_daemon() {
        let tree = write_tree();
        let path = tree.path().join("runtime/control.sock");
        let (server, responder) = mock_daemon(&path).await;
        let commands = vec![
            CtlCommand::Status { json: false },
            CtlCommand::Status { json: true },
            CtlCommand::Beacons {
                name: Some("upower".into()),
                json: false,
            },
            CtlCommand::Beacons {
                name: None,
                json: true,
            },
            CtlCommand::Receivers {
                name: Some("low".into()),
                json: false,
            },
            CtlCommand::Receivers {
                name: None,
                json: true,
            },
            CtlCommand::Emit {
                source: "upower".into(),
                event: "display-state-changed".into(),
                object: Some("/org/freedesktop/UPower/devices/DisplayDevice".into()),
                object_type: None,
                kind: "snapshot".into(),
                data: "{\"Percentage\":10.0}".into(),
                update_state: true,
            },
            CtlCommand::Reload { json: false },
            CtlCommand::Reload { json: true },
            CtlCommand::Validate { json: false },
            CtlCommand::Validate { json: true },
            CtlCommand::BeaconTypes { json: false },
            CtlCommand::BeaconTypes { json: true },
            CtlCommand::Sources { json: false },
            CtlCommand::Sources { json: true },
            CtlCommand::Test {
                receiver: "low".into(),
                kind: "snapshot".into(),
                object: Some("/org/freedesktop/UPower/devices/DisplayDevice".into()),
                state_before: "{}".into(),
                state_after: "{\"Percentage\":10.0}".into(),
                event_data: "{\"Percentage\":10.0}".into(),
                json: false,
            },
            CtlCommand::Test {
                receiver: "low".into(),
                kind: "resync".into(),
                object: None,
                state_before: "{\"Percentage\":20.0}".into(),
                state_after: "{\"Percentage\":10.0}".into(),
                event_data: "{\"Percentage\":10.0}".into(),
                json: true,
            },
            CtlCommand::SessionEnv {
                command: SessionEnvCommand::Import,
            },
            CtlCommand::Shutdown,
        ];
        for command in commands {
            assert_eq!(
                run(&path, tree.path(), command).await.expect("command"),
                ExitCode::SUCCESS
            );
        }
        let error = run(
            &path,
            tree.path(),
            CtlCommand::Emit {
                source: "upower".into(),
                event: "display-state-changed".into(),
                object: None,
                object_type: None,
                kind: "change".into(),
                data: "{".into(),
                update_state: false,
            },
        )
        .await
        .expect_err("invalid data");
        assert!(error.contains("invalid --data"));
        let error = run(
            &path,
            tree.path(),
            CtlCommand::Test {
                receiver: "missing".into(),
                kind: "change".into(),
                object: None,
                state_before: "{}".into(),
                state_after: "{}".into(),
                event_data: "{}".into(),
                json: false,
            },
        )
        .await
        .expect_err("missing receiver");
        assert!(error.contains("not configured"));

        std::fs::write(
            tree.path().join("receivers/broken.yaml"),
            "name: broken\non: [\n",
        )
        .expect("write");
        assert_eq!(
            run(&path, tree.path(), CtlCommand::Validate { json: false })
                .await
                .expect("invalid config"),
            ExitCode::FAILURE
        );
        responder.abort();
        server.shutdown();
    }

    #[tokio::test]
    async fn the_daemon_starts_serves_control_and_shuts_down() {
        let temp = tempfile::tempdir().expect("tempdir");
        let control = temp.path().join("runtime/control.sock");
        let config = temp.path().to_path_buf();
        let handle = tokio::spawn(run_daemon(DaemonCli {
            config: Some(config),
            control: Some(control.clone()),
            log_level: "warn".into(),
        }));
        let deadline = Instant::now() + Duration::from_secs(10);
        while !control.exists() {
            assert!(Instant::now() < deadline, "daemon did not bind");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let mut client = ControlClient::connect(&control, 4_096)
            .await
            .expect("connect");
        let status = client
            .call("status", serde_json::json!({}), Duration::from_secs(3))
            .await
            .expect("status");
        assert_eq!(status["health"], "ok");
        client
            .call("shutdown", serde_json::json!({}), Duration::from_secs(3))
            .await
            .expect("shutdown");
        tokio::time::timeout(Duration::from_secs(15), handle)
            .await
            .expect("daemon stopped")
            .expect("join")
            .expect("daemon result");
        assert!(!control.exists());
    }

    #[tokio::test]
    async fn ctl_logs_and_session_env_import() {
        let tree = write_tree();
        let path = tree.path().join("runtime/control.sock");
        let (server, responder) = mock_daemon(&path).await;

        let res = run(
            &path,
            tree.path(),
            CtlCommand::SessionEnv {
                command: SessionEnvCommand::Import,
            },
        )
        .await;
        assert_eq!(res.unwrap(), ExitCode::SUCCESS);

        responder.abort();
        server.shutdown();
    }

    #[test]
    fn beacon_type_catalogue_is_not_empty() {
        let value = beacon_types_json();
        let types = value["beacon_types"].as_array().expect("array");
        assert!(types.iter().any(|item| item["name"] == "upower"));
        assert!(types.iter().all(|item| item["events"].is_array()));
    }
}
