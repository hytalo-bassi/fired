//! Compilation of validated configuration into runtime objects.
//!
//! Compilation is the only place that parses templates, compiles filters, and
//! resolves executables. Nothing in this module runs during Event dispatch.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use regex::Regex;

use crate::error::ConfigError;
use crate::event::catalogue::{
    dbus_signal_descriptor, process_descriptor, upower_descriptor, BeaconDescriptor,
    EventDescriptor,
};
use crate::event::ids::{EventName, ObjectId, ObjectType, SourceId};
use crate::event::value::{FieldType, FieldValue};
use crate::event::{EventData, EventKind, FieldScope};
use crate::execution::argument::{
    render_arguments as render_compiled_arguments, CompiledArgument, Template, TemplateError,
};
use crate::execution::environment::{
    looks_like_shell_execution, resolve_command, CommandSpec, SessionEnvironment,
};
use crate::state::schema::{StateLimits, StateRequirements};

use super::fingerprint::{ConfigKey, ConfigKind, Manifest};
use super::loader::{RawConfiguration, RawFile};
use super::schema::{
    ArgumentFile, BeaconTypeName, BusNameFile, CooldownScopeFile, ExecutionPolicyFile,
    MainConfigFile, OperatorName, RateLimitFile, ReceiverFile, RunModeFile, TriggerFile,
};
use super::validation::{validate_beacon, validate_main, validate_receiver};

/// Runtime mirror of a validated D-Bus bus selector.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BusName {
    /// System bus.
    System,
    /// Session bus.
    Session,
}

/// One typed generic-signal argument mapping.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SignalFieldMapping {
    /// Event field name.
    pub name: String,
    /// Zero-based D-Bus argument index.
    pub argument: usize,
    /// Expected declared type.
    pub field_type: FieldType,
}

/// Compiled generic D-Bus signal source.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SignalSource {
    /// Bus.
    pub bus: BusName,
    /// Well-known service name.
    pub service: String,
    /// Object path.
    pub path: String,
    /// Interface.
    pub interface: String,
    /// Signal member.
    pub member: String,
    /// Typed argument mappings.
    pub fields: Vec<SignalFieldMapping>,
}

/// Compiled process producer settings.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProcessConfig {
    /// Producer executable as configured.
    pub command: String,
    /// Resolved absolute executable used to spawn the producer.
    pub executable: std::path::PathBuf,
    /// Static arguments.
    pub args: Vec<String>,
    /// Static environment.
    pub env: BTreeMap<String, String>,
    /// Readiness deadline.
    pub readiness_timeout_ms: u64,
    /// Maximum line bytes.
    pub max_line_bytes: usize,
    /// Maximum messages per second.
    pub max_messages_per_second: u32,
    /// Initial restart backoff.
    pub restart_backoff_ms: u64,
    /// Maximum restart backoff.
    pub max_restart_backoff_ms: u64,
}

/// Type-specific compiled source configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BeaconConfig {
    /// UPower system-bus adapter.
    Upower,
    /// Generic D-Bus signal.
    DbusSignal(SignalSource),
    /// Custom JSONL producer.
    Process(ProcessConfig),
}

/// A reusable Beacon runtime definition.
#[derive(Debug, Clone)]
pub struct BeaconDefinition {
    /// Logical source name.
    pub name: SourceId,
    /// Human-readable description.
    pub description: String,
    /// Whether activation is permitted.
    pub enabled: bool,
    /// Beacon type name.
    pub beacon_type: String,
    /// Event catalogue and state capability.
    pub descriptor: Arc<BeaconDescriptor>,
    /// Type-specific connection details.
    pub config: BeaconConfig,
    /// Generation used to reject Events from retired adapter instances.
    pub generation: u64,
}

impl BeaconDefinition {
    /// Return whether the source requires retained state.
    #[must_use]
    pub fn is_stateful(&self) -> bool {
        self.descriptor.state.is_stateful()
    }
}

/// Receiver trigger policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Trigger {
    /// Fire for every matching Event.
    EachEvent,
    /// Fire on a false-to-true transition.
    BecomesTrue,
    /// Fire on a true-to-false transition.
    BecomesFalse,
}

impl Trigger {
    /// Return whether the trigger is edge-based.
    #[must_use]
    pub fn is_edge(self) -> bool {
        matches!(self, Self::BecomesTrue | Self::BecomesFalse)
    }
}

/// Compiled condition operator.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Operator {
    /// Equality.
    Equals,
    /// Inequality.
    NotEquals,
    /// Greater than.
    GreaterThan,
    /// Greater than or equal.
    GreaterThanOrEqual,
    /// Less than.
    LessThan,
    /// Less than or equal.
    LessThanOrEqual,
    /// String/subarray containment.
    Contains,
    /// Presence.
    Exists,
    /// Absence.
    NotExists,
    /// Membership in an array.
    In,
}

/// One field reference in a condition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FieldRef {
    /// Namespace.
    pub scope: FieldScope,
    /// Field name.
    pub name: String,
}

/// One compiled condition.
#[derive(Debug, Clone, PartialEq)]
pub struct CompiledCondition {
    /// Referenced field.
    pub field: FieldRef,
    /// Operator.
    pub operator: Operator,
    /// Typed operand, where required.
    pub expected: Option<FieldValue>,
}

/// Debounce policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DebouncePolicy {
    /// Quiet period.
    pub window_ms: u64,
    /// Deadline measured from the first pending match.
    pub max_wait_ms: Option<u64>,
}

/// Cooldown scope.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CooldownScope {
    /// One cooldown per Receiver.
    Receiver,
    /// One bounded cooldown per object.
    Object,
}

/// Cooldown policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CooldownPolicy {
    /// Duration.
    pub duration_ms: u64,
    /// Scope.
    pub scope: CooldownScope,
    /// Maximum object entries.
    pub max_entries: usize,
    /// Object entry lifetime.
    pub entry_ttl_ms: u64,
}

/// Configured rate limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RateLimitPolicy {
    /// Maximum actions, or `None` when disabled.
    pub max_actions: Option<usize>,
    /// Window duration.
    pub window_ms: u64,
}

impl RateLimitPolicy {
    /// Default self-triggering protection.
    #[must_use]
    pub fn default_limit() -> Self {
        Self {
            max_actions: Some(30),
            window_ms: 60_000,
        }
    }

    /// Explicitly disabled.
    #[must_use]
    pub fn disabled() -> Self {
        Self {
            max_actions: None,
            window_ms: 60_000,
        }
    }
}

/// Receiver execution policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExecutionPolicy {
    /// Actions may overlap subject to limits.
    Parallel,
    /// One active action per Receiver.
    Serial,
}

/// Waiting or detached execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunMode {
    /// Managed waiting process.
    Waiting,
    /// Transient systemd user service.
    Detached,
}

/// Compiled action definition.
#[derive(Debug, Clone)]
pub struct ActionPlan {
    /// Command resolution result.
    pub command: CommandSpec,
    /// Compiled arguments.
    pub arguments: Vec<CompiledArgument>,
    /// Static environment overrides.
    pub env: BTreeMap<String, String>,
    /// Waiting or detached.
    pub mode: RunMode,
    /// Receiver-specific timeout.
    pub timeout_ms: Option<u64>,
}

impl ActionPlan {
    /// Render the argument array for one Event and object state.
    ///
    /// # Errors
    ///
    /// Returns [`TemplateError`] when rendering or validation fails.
    pub fn render<F>(&self, event: &EventData, state: F) -> Result<Vec<String>, TemplateError>
    where
        F: Fn(&str) -> Option<crate::event::ScalarValue>,
    {
        render_compiled_arguments(&self.arguments, event, state)
    }
}

/// Compiled Receiver selection.
#[derive(Debug, Clone)]
pub struct ReceiverSelector {
    /// Source name.
    pub source: SourceId,
    /// Event name.
    pub event: EventName,
    /// Exact object identity.
    pub object: Option<ObjectId>,
    /// Object type selector.
    pub object_type: Option<ObjectType>,
}

impl ReceiverSelector {
    /// Return whether an Event matches source, event, and object selection.
    #[must_use]
    pub fn matches(&self, event: &crate::event::Event) -> bool {
        if event.source != self.source || event.name != self.event {
            return false;
        }
        if let Some(object) = &self.object {
            if event.object.as_ref() != Some(object) {
                return false;
            }
        }
        if let Some(object_type) = &self.object_type {
            if event.object_type.as_ref() != Some(object_type) {
                return false;
            }
        }
        true
    }
}

/// A reusable Receiver runtime definition.
#[derive(Debug, Clone)]
pub struct ReceiverRuntime {
    /// Stable Receiver name.
    pub name: String,
    /// Human-readable description.
    pub description: String,
    /// Whether the Receiver is enabled.
    pub enabled: bool,
    /// Source/event/object selection.
    pub selector: ReceiverSelector,
    /// Conditions combined with AND.
    pub conditions: Vec<CompiledCondition>,
    /// Trigger policy.
    pub trigger: Trigger,
    /// Include initial synchronization.
    pub include_initial: bool,
    /// Include resynchronization transitions.
    pub include_resync: bool,
    /// Optional debounce.
    pub debounce: Option<DebouncePolicy>,
    /// Optional cooldown.
    pub cooldown: Option<CooldownPolicy>,
    /// Rate limit.
    pub rate_limit: RateLimitPolicy,
    /// Action definition.
    pub action: ActionPlan,
    /// Execution policy.
    pub execution: ExecutionPolicy,
    /// Receiver queue-limit override.
    pub queue_limit: Option<usize>,
    /// Event fields used by conditions and templates.
    pub event_requirements: BTreeMap<String, FieldType>,
    /// State fields used by conditions and templates.
    pub state_requirements: BTreeMap<String, FieldType>,
    /// Non-fatal reason the Receiver cannot execute actions.
    pub blocked_reason: Option<String>,
}

impl ReceiverRuntime {
    /// Return whether the Receiver references retained state.
    #[must_use]
    pub fn requires_state(&self) -> bool {
        !self.state_requirements.is_empty()
    }

    /// Return whether the trigger is edge-based.
    #[must_use]
    pub fn is_edge(&self) -> bool {
        self.trigger.is_edge()
    }

    /// Return whether the Receiver can submit actions.
    #[must_use]
    pub fn executable(&self) -> bool {
        self.enabled && self.action.command.resolved.is_some()
    }
}

/// Compiled execution settings.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExecutionSettings {
    /// Maximum concurrent waiting actions.
    pub max_concurrent: usize,
    /// Default queue limit per Receiver.
    pub queue_per_receiver: usize,
    /// Maximum queued argument bytes.
    pub max_queued_argument_bytes: usize,
    /// Default action timeout.
    pub default_timeout_ms: u64,
    /// SIGTERM-to-SIGKILL grace.
    pub kill_grace_ms: u64,
    /// Maximum retained output bytes.
    pub max_output_bytes: usize,
}

/// Compiled ingress settings.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IngressSettings {
    /// Maximum queued Events per Beacon.
    pub max_events_per_beacon: usize,
    /// Maximum queued bytes per Beacon.
    pub max_bytes_per_beacon: usize,
}

/// Compiled control settings.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ControlSettings {
    /// Maximum concurrent connections.
    pub max_connections: usize,
    /// Maximum frame bytes.
    pub max_frame_bytes: usize,
    /// Read timeout.
    pub read_timeout_ms: u64,
}

/// Complete active runtime settings.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuntimeSettings {
    /// Execution defaults.
    pub execution: ExecutionSettings,
    /// Ingress limits.
    pub ingress: IngressSettings,
    /// State limits.
    pub state: StateLimits,
    /// Control limits.
    pub control: ControlSettings,
    /// Logging level.
    pub log_level: String,
}

impl RuntimeSettings {
    /// Safe defaults used when the main configuration cannot be parsed.
    #[must_use]
    pub fn defaults() -> Self {
        Self::from_main(&MainConfigFile::default())
    }

    /// Convert a validated main configuration into runtime settings.
    #[must_use]
    pub fn from_main(config: &MainConfigFile) -> Self {
        let daemon = &config.daemon;
        Self {
            execution: ExecutionSettings {
                max_concurrent: daemon.execution.max_concurrent,
                queue_per_receiver: daemon.execution.queue_per_receiver,
                max_queued_argument_bytes: daemon.execution.max_queued_argument_bytes,
                default_timeout_ms: daemon.execution.default_timeout_ms,
                kill_grace_ms: daemon.execution.kill_grace_ms,
                max_output_bytes: daemon.execution.max_output_bytes,
            },
            ingress: IngressSettings {
                max_events_per_beacon: daemon.ingress.max_events_per_beacon,
                max_bytes_per_beacon: daemon.ingress.max_bytes_per_beacon,
            },
            state: StateLimits {
                max_objects_total: daemon.state.max_objects_total,
                max_objects_per_beacon: daemon.state.max_objects_per_beacon,
                max_fields_per_object: daemon.state.max_fields_per_object,
                max_object_id_bytes: daemon.state.max_object_id_bytes,
                max_string_value_bytes: daemon.state.max_string_value_bytes,
            },
            control: ControlSettings {
                max_connections: daemon.control.max_connections,
                max_frame_bytes: daemon.control.max_frame_bytes,
                read_timeout_ms: daemon.control.read_timeout_ms,
            },
            log_level: daemon.logging.level.clone(),
        }
    }
}

/// Complete compiled configuration candidate.
#[derive(Debug)]
pub struct CompiledConfiguration {
    /// Runtime settings.
    pub settings: RuntimeSettings,
    /// Beacon definitions keyed by source name.
    pub beacons: BTreeMap<SourceId, Arc<BeaconDefinition>>,
    /// Receiver definitions keyed by stable name.
    pub receivers: BTreeMap<String, Arc<ReceiverRuntime>>,
    /// Union of state dependencies from enabled Receivers.
    pub state_requirements: StateRequirements,
    /// Manifest of source fingerprints.
    pub manifest: Manifest,
    /// Non-fatal initial-load errors.
    pub errors: Vec<ConfigError>,
    /// Number of files parsed during this compilation.
    pub parsed_files: usize,
    /// Whether this is a degraded partial initial configuration.
    pub degraded: bool,
}

impl CompiledConfiguration {
    /// Return enabled Receivers referencing a source.
    #[must_use]
    pub fn enabled_receivers_for(&self, source: &SourceId) -> Vec<&Arc<ReceiverRuntime>> {
        self.receivers
            .values()
            .filter(|receiver| receiver.enabled && &receiver.selector.source == source)
            .collect()
    }

    /// Count active beacons and receivers.
    #[must_use]
    pub fn active_counts(&self) -> (usize, usize) {
        (
            self.beacons
                .values()
                .filter(|beacon| beacon.enabled)
                .count(),
            self.receivers
                .values()
                .filter(|receiver| receiver.enabled)
                .count(),
        )
    }
}

/// Compile a strict transactional candidate.
///
/// Every error is collected before returning failure. When `previous` is
/// supplied, unchanged entries reuse the exact `Arc` instances and are not
/// reparsed.
///
/// # Errors
///
/// Returns all parse, validation, catalogue, template, and command errors.
pub fn compile_candidate(
    raw: &RawConfiguration,
    previous: Option<&CompiledConfiguration>,
    environment: &SessionEnvironment,
) -> Result<CompiledConfiguration, Vec<ConfigError>> {
    compile(raw, previous, environment, false)
}

/// Compile an initial configuration with independent-file recovery.
///
/// Invalid main configuration yields control-only safe defaults. Invalid
/// Beacon and Receiver files are skipped and reported; valid independent
/// definitions are retained.
#[must_use]
pub fn compile_initial(
    raw: &RawConfiguration,
    environment: &SessionEnvironment,
) -> CompiledConfiguration {
    match compile(raw, None, environment, true) {
        Ok(configuration) => configuration,
        Err(errors) => {
            let mut configuration = empty_configuration(raw.manifest());
            configuration.errors = errors;
            configuration.degraded = true;
            configuration
        }
    }
}

fn empty_configuration(manifest: Manifest) -> CompiledConfiguration {
    CompiledConfiguration {
        settings: RuntimeSettings::defaults(),
        beacons: BTreeMap::new(),
        receivers: BTreeMap::new(),
        state_requirements: StateRequirements::default(),
        manifest,
        errors: Vec::new(),
        parsed_files: 0,
        degraded: false,
    }
}

fn compile(
    raw: &RawConfiguration,
    previous: Option<&CompiledConfiguration>,
    environment: &SessionEnvironment,
    partial: bool,
) -> Result<CompiledConfiguration, Vec<ConfigError>> {
    let mut errors = Vec::new();
    let mut parsed_files = 0usize;
    let mut configuration = empty_configuration(raw.manifest());

    let main_unchanged = previous.is_some_and(|previous| {
        previous.manifest.get(&raw.main.key) == Some(&raw.main.fingerprint)
    });
    let main_config = if main_unchanged {
        previous.map(|previous| previous.settings.clone())
    } else {
        match raw.main.parse_main() {
            Ok(main) => {
                parsed_files += 1;
                validate_main(&raw.main.path, &main, &mut errors);
                Some(RuntimeSettings::from_main(&main))
            }
            Err(error) => {
                errors.push(error);
                None
            }
        }
    };
    if let Some(settings) = main_config {
        configuration.settings = settings;
    } else if !partial {
        return Err(errors);
    } else {
        errors.push(ConfigError::Invalid {
            path: raw.main.path.clone(),
            message: "using safe default settings because fired.yaml is invalid".to_string(),
        });
    }

    if !partial && !errors.is_empty() {
        return Err(errors);
    }
    let main_is_valid = errors.is_empty();
    if main_is_valid || !partial {
        compile_beacons_and_receivers(
            raw,
            previous,
            environment,
            partial,
            &mut configuration,
            &mut errors,
            &mut parsed_files,
        );
    }
    if !errors.is_empty() && !partial {
        return Err(errors);
    }
    configuration.state_requirements = compute_state_requirements(&configuration.receivers);
    configuration.errors = errors;
    configuration.parsed_files = parsed_files;
    configuration.degraded = !configuration.errors.is_empty();
    Ok(configuration)
}

fn compile_beacons_and_receivers(
    raw: &RawConfiguration,
    previous: Option<&CompiledConfiguration>,
    environment: &SessionEnvironment,
    partial: bool,
    configuration: &mut CompiledConfiguration,
    errors: &mut Vec<ConfigError>,
    parsed_files: &mut usize,
) {
    let previous_beacons = previous.map(|previous| &previous.beacons);
    for (name, file) in &raw.beacons {
        let key = ConfigKey::new(ConfigKind::Beacon, name.clone());
        if let Some(previous) = previous {
            if previous.manifest.get(&key) == Some(&file.fingerprint) {
                if let Ok(source) = SourceId::new(name.clone()) {
                    if let Some(beacon) = previous_beacons.and_then(|beacons| beacons.get(&source))
                    {
                        configuration
                            .beacons
                            .insert(source.clone(), Arc::clone(beacon));
                        continue;
                    }
                }
            }
        }
        *parsed_files += 1;
        match compile_beacon_file(file, name, environment) {
            Ok(mut beacon) => {
                if let Some(previous_beacon) =
                    previous.and_then(|previous| previous.beacons.get(&beacon.name))
                {
                    beacon.generation = previous_beacon.generation.saturating_add(1);
                }
                configuration
                    .beacons
                    .insert(beacon.name.clone(), Arc::new(beacon));
            }
            Err(beacon_errors) => errors.extend(beacon_errors),
        }
    }

    let mut receiver_files = Vec::new();
    for (name, file) in &raw.receivers {
        let key = ConfigKey::new(ConfigKind::Receiver, name.clone());
        if let Some(previous) = previous {
            if previous.manifest.get(&key) == Some(&file.fingerprint) {
                if let Some(receiver) = previous.receivers.get(name) {
                    receiver_files.push((name.clone(), Ok(Arc::clone(receiver))));
                    continue;
                }
            }
        }
        *parsed_files += 1;
        match compile_receiver_file(file, name, &configuration.beacons, environment) {
            Ok(receiver) => receiver_files.push((name.clone(), Ok(Arc::new(receiver)))),
            Err(receiver_errors) => receiver_files.push((name.clone(), Err(receiver_errors))),
        }
    }

    for (name, receiver) in receiver_files {
        match receiver {
            Ok(receiver) => {
                let mut cross_errors = Vec::new();
                validate_receiver_requirements(
                    &receiver,
                    &configuration.beacons,
                    &mut cross_errors,
                );
                if cross_errors.is_empty() {
                    configuration.receivers.insert(name, receiver);
                } else {
                    errors.extend(cross_errors);
                }
            }
            Err(receiver_errors) => errors.extend(receiver_errors),
        }
    }

    // A partial load must not activate a Receiver whose source was skipped.
    if partial {
        configuration.receivers.retain(|_, receiver| {
            configuration
                .beacons
                .contains_key(&receiver.selector.source)
        });
    }
}

fn compile_beacon_file(
    file: &RawFile,
    file_stem: &str,
    environment: &SessionEnvironment,
) -> Result<BeaconDefinition, Vec<ConfigError>> {
    let beacon = file.parse_beacon().map_err(|error| vec![error])?;
    let mut errors = Vec::new();
    validate_beacon(&file.path, file_stem, &beacon, &mut errors);
    if !errors.is_empty() {
        return Err(errors);
    }
    let source = match SourceId::new(beacon.name.clone()) {
        Ok(source) => source,
        Err(error) => {
            return Err(vec![ConfigError::Invalid {
                path: file.path.clone(),
                message: error.to_string(),
            }])
        }
    };
    let (descriptor, config, beacon_type) = match beacon.beacon_type {
        BeaconTypeName::Upower => (
            upower_descriptor(),
            BeaconConfig::Upower,
            "upower".to_string(),
        ),
        BeaconTypeName::DbusSignal => {
            let Some(source_config) = beacon.source.as_ref() else {
                return Err(vec![ConfigError::Invalid {
                    path: file.path.clone(),
                    message: "missing source".to_string(),
                }]);
            };
            let Some(mapping) = beacon.mapping.as_ref() else {
                return Err(vec![ConfigError::Invalid {
                    path: file.path.clone(),
                    message: "missing mapping".to_string(),
                }]);
            };
            let mut fields = Vec::with_capacity(mapping.fields.len());
            let mut descriptor_fields = BTreeMap::new();
            for field in &mapping.fields {
                let field_type = match FieldType::parse(&field.field_type) {
                    Ok(field_type) => field_type,
                    Err(error) => {
                        return Err(vec![ConfigError::Invalid {
                            path: file.path.clone(),
                            message: format!("field `{}`: {error}", field.name),
                        }])
                    }
                };
                descriptor_fields.insert(field.name.clone(), field_type.clone());
                fields.push(SignalFieldMapping {
                    name: field.name.clone(),
                    argument: field.argument,
                    field_type,
                });
            }
            let event_name = match EventName::new(source_config.member.clone()) {
                Ok(event_name) => event_name,
                Err(error) => {
                    return Err(vec![ConfigError::Invalid {
                        path: file.path.clone(),
                        message: error.to_string(),
                    }])
                }
            };
            (
                dbus_signal_descriptor(&event_name, descriptor_fields),
                BeaconConfig::DbusSignal(SignalSource {
                    bus: match source_config.bus {
                        BusNameFile::System => BusName::System,
                        BusNameFile::Session => BusName::Session,
                    },
                    service: source_config.service.clone(),
                    path: source_config.path.clone(),
                    interface: source_config.interface.clone(),
                    member: source_config.member.clone(),
                    fields,
                }),
                "dbus_signal".to_string(),
            )
        }
        BeaconTypeName::Process => {
            let Some(producer) = beacon.producer.as_ref() else {
                return Err(vec![ConfigError::Invalid {
                    path: file.path.clone(),
                    message: "missing producer".to_string(),
                }]);
            };
            let Some(events) = beacon.events.as_ref() else {
                return Err(vec![ConfigError::Invalid {
                    path: file.path.clone(),
                    message: "missing events".to_string(),
                }]);
            };
            let mut catalogue = BTreeMap::new();
            for (name, event) in events {
                let kind = match EventKind::parse(&event.kind) {
                    Ok(kind) => kind,
                    Err(error) => {
                        return Err(vec![ConfigError::Invalid {
                            path: file.path.clone(),
                            message: error.to_string(),
                        }])
                    }
                };
                let mut fields = BTreeMap::new();
                for (field, field_type) in &event.fields {
                    let field_type = match FieldType::parse(field_type) {
                        Ok(field_type) => field_type,
                        Err(error) => {
                            return Err(vec![ConfigError::Invalid {
                                path: file.path.clone(),
                                message: format!("event `{name}` field `{field}`: {error}"),
                            }])
                        }
                    };
                    fields.insert(field.clone(), field_type);
                }
                let event_name = match EventName::new(name.clone()) {
                    Ok(event_name) => event_name,
                    Err(error) => {
                        return Err(vec![ConfigError::Invalid {
                            path: file.path.clone(),
                            message: error.to_string(),
                        }])
                    }
                };
                catalogue.insert(event_name, (kind, fields));
            }
            let descriptor = match process_descriptor(catalogue) {
                Ok(descriptor) => descriptor,
                Err(error) => {
                    return Err(vec![ConfigError::Invalid {
                        path: file.path.clone(),
                        message: error.to_string(),
                    }])
                }
            };
            let command = resolve_command(&producer.command, environment.path());
            if command.is_blocked() {
                errors.push(ConfigError::Invalid {
                    path: file.path.clone(),
                    message: format!(
                        "producer executable `{}` is unavailable: {}",
                        producer.command,
                        command
                            .blocked_reason
                            .as_deref()
                            .unwrap_or("unknown reason")
                    ),
                });
            }
            if looks_like_shell_execution(&producer.command, &producer.args) {
                errors.push(ConfigError::Invalid {
                    path: file.path.clone(),
                    message: "explicit shell execution is not supported for producers".to_string(),
                });
            }
            if !errors.is_empty() {
                return Err(errors);
            }
            (
                descriptor,
                BeaconConfig::Process(ProcessConfig {
                    command: producer.command.clone(),
                    executable: match command.resolved.clone() {
                        Some(executable) => executable,
                        None => std::path::PathBuf::from(&producer.command),
                    },
                    args: producer.args.clone(),
                    env: producer.env.clone(),
                    readiness_timeout_ms: producer.readiness_timeout_ms,
                    max_line_bytes: producer.max_line_bytes,
                    max_messages_per_second: producer.max_messages_per_second,
                    restart_backoff_ms: producer.restart_backoff_ms,
                    max_restart_backoff_ms: producer.max_restart_backoff_ms,
                }),
                "process".to_string(),
            )
        }
    };
    Ok(BeaconDefinition {
        name: source,
        description: beacon.description,
        enabled: beacon.enabled,
        beacon_type,
        descriptor: Arc::new(descriptor),
        config,
        generation: 1,
    })
}

fn compile_receiver_file(
    file: &RawFile,
    file_stem: &str,
    beacons: &BTreeMap<SourceId, Arc<BeaconDefinition>>,
    environment: &SessionEnvironment,
) -> Result<ReceiverRuntime, Vec<ConfigError>> {
    let receiver = file.parse_receiver().map_err(|error| vec![error])?;
    let mut errors = Vec::new();
    validate_receiver(&file.path, file_stem, &receiver, &mut errors);
    if !errors.is_empty() {
        return Err(errors);
    }
    let source = SourceId::new(receiver.on.source.clone()).map_err(|error| {
        vec![ConfigError::Invalid {
            path: file.path.clone(),
            message: error.to_string(),
        }]
    })?;
    let event = EventName::new(receiver.on.event.clone()).map_err(|error| {
        vec![ConfigError::Invalid {
            path: file.path.clone(),
            message: error.to_string(),
        }]
    })?;
    let object = match receiver.on.object.as_ref().map(ObjectId::new).transpose() {
        Ok(object) => object,
        Err(error) => {
            return Err(vec![ConfigError::Invalid {
                path: file.path.clone(),
                message: error.to_string(),
            }])
        }
    };
    let object_type = receiver
        .on
        .object_type
        .as_ref()
        .map(ObjectType::new)
        .transpose()
        .map_err(|error| {
            vec![ConfigError::Invalid {
                path: file.path.clone(),
                message: error.to_string(),
            }]
        })?;
    let selector = ReceiverSelector {
        source: source.clone(),
        event: event.clone(),
        object,
        object_type,
    };
    let Some(beacon) = beacons.get(&source) else {
        return Err(vec![ConfigError::Invalid {
            path: file.path.clone(),
            message: format!("source `{source}` is not defined"),
        }]);
    };
    if !beacon.enabled {
        return Err(vec![ConfigError::Invalid {
            path: file.path.clone(),
            message: format!("source `{source}` is disabled"),
        }]);
    }
    let some_event = beacon.descriptor.event(&event).ok_or_else(|| {
        vec![ConfigError::Invalid {
            path: file.path.clone(),
            message: format!("source `{source}` does not publish event `{event}`"),
        }]
    })?;
    if let Some(object_type) = &selector.object_type {
        if !some_event.object_types.is_empty() && !some_event.object_types.contains(object_type) {
            return Err(vec![ConfigError::Invalid {
                path: file.path.clone(),
                message: format!("event `{event}` does not accept object type `{object_type}`"),
            }]);
        }
    }
    if matches!(
        receiver.trigger,
        TriggerFile::BecomesTrue | TriggerFile::BecomesFalse
    ) && !beacon.descriptor.state.is_stateful()
    {
        return Err(vec![ConfigError::Invalid {
            path: file.path.clone(),
            message: "edge triggers require a state-capable source".to_string(),
        }]);
    }

    let conditions = compile_conditions(
        &receiver,
        &file.path,
        beacon,
        some_event,
        selector.object_type.as_ref(),
    )?;
    if matches!(
        receiver.trigger,
        TriggerFile::BecomesTrue | TriggerFile::BecomesFalse
    ) && !conditions
        .iter()
        .any(|condition| condition.field.scope == FieldScope::State)
    {
        return Err(vec![ConfigError::Invalid {
            path: file.path.clone(),
            message: "edge triggers require at least one state condition".to_string(),
        }]);
    }

    let (action, event_requirements, state_requirements) = compile_action(
        &receiver,
        &file.path,
        environment,
        beacon,
        some_event,
        selector.object_type.as_ref(),
        matches!(
            receiver.trigger,
            TriggerFile::BecomesTrue | TriggerFile::BecomesFalse
        ),
    )?;

    let mut event_requirements_all = event_requirements;
    let mut state_requirements_all = state_requirements;
    for condition in &conditions {
        match condition.field.scope {
            FieldScope::Event => {
                let Some(field_type) = some_event.field_type(&condition.field.name) else {
                    continue;
                };
                event_requirements_all
                    .entry(condition.field.name.clone())
                    .or_insert_with(|| field_type.clone());
            }
            FieldScope::State => {
                let Some(field_type) = beacon
                    .descriptor
                    .state_field_type(selector.object_type.as_ref(), &condition.field.name)
                else {
                    continue;
                };
                state_requirements_all
                    .entry(condition.field.name.clone())
                    .or_insert_with(|| field_type.clone());
            }
        }
    }

    let blocked_reason = action.command.blocked_reason.clone();
    Ok(ReceiverRuntime {
        name: receiver.name,
        description: receiver.description,
        enabled: receiver.enabled,
        selector,
        conditions,
        trigger: match receiver.trigger {
            TriggerFile::EachEvent => Trigger::EachEvent,
            TriggerFile::BecomesTrue => Trigger::BecomesTrue,
            TriggerFile::BecomesFalse => Trigger::BecomesFalse,
        },
        include_initial: receiver.include_initial,
        include_resync: receiver.include_resync,
        debounce: receiver.debounce.map(|debounce| DebouncePolicy {
            window_ms: debounce.window_ms,
            max_wait_ms: debounce.max_wait_ms,
        }),
        cooldown: receiver.cooldown.map(|cooldown| CooldownPolicy {
            duration_ms: cooldown.duration_ms,
            scope: match cooldown.scope {
                CooldownScopeFile::Receiver => CooldownScope::Receiver,
                CooldownScopeFile::Object => CooldownScope::Object,
            },
            max_entries: cooldown.max_entries,
            entry_ttl_ms: cooldown.entry_ttl_ms,
        }),
        rate_limit: match receiver.rate_limit {
            RateLimitFile::Disabled(value) if value == "disabled" => RateLimitPolicy::disabled(),
            RateLimitFile::Disabled(_) => RateLimitPolicy::default_limit(),
            RateLimitFile::Config(config) => RateLimitPolicy {
                max_actions: Some(config.max_actions),
                window_ms: config.window_ms,
            },
        },
        action,
        execution: match receiver.execution.policy {
            ExecutionPolicyFile::Parallel => ExecutionPolicy::Parallel,
            ExecutionPolicyFile::Serial => ExecutionPolicy::Serial,
        },
        queue_limit: receiver.execution.queue_limit,
        event_requirements: event_requirements_all,
        state_requirements: state_requirements_all,
        blocked_reason,
    })
}

fn compile_conditions(
    receiver: &ReceiverFile,
    path: &Path,
    beacon: &BeaconDefinition,
    event: &EventDescriptor,
    object_type: Option<&ObjectType>,
) -> Result<Vec<CompiledCondition>, Vec<ConfigError>> {
    let mut conditions = Vec::with_capacity(receiver.when.all.len());
    let mut errors = Vec::new();
    let edge = matches!(
        receiver.trigger,
        TriggerFile::BecomesTrue | TriggerFile::BecomesFalse
    );
    for (index, condition) in receiver.when.all.iter().enumerate() {
        let Some((scope, field)) = condition.field.split_once('.') else {
            errors.push(ConfigError::Invalid {
                path: path.to_path_buf(),
                message: format!("condition {index}: invalid field reference"),
            });
            continue;
        };
        let scope = match scope {
            "event" => FieldScope::Event,
            "state" => FieldScope::State,
            _ => {
                errors.push(ConfigError::Invalid {
                    path: path.to_path_buf(),
                    message: format!("condition {index}: unknown field namespace `{scope}`"),
                });
                continue;
            }
        };
        if edge && scope == FieldScope::Event {
            errors.push(ConfigError::Invalid {
                path: path.to_path_buf(),
                message: format!("condition {index}: edge triggers may not reference event.*"),
            });
            continue;
        }
        let field_type = match scope {
            FieldScope::Event => event.field_type(field),
            FieldScope::State => {
                if !beacon.descriptor.state.is_stateful() {
                    errors.push(ConfigError::Invalid {
                        path: path.to_path_buf(),
                        message: format!(
                            "condition {index}: source `{}` has no state capability",
                            beacon.name
                        ),
                    });
                    continue;
                }
                beacon.descriptor.state_field_type(object_type, field)
            }
        };
        let Some(field_type) = field_type else {
            errors.push(ConfigError::Invalid {
                path: path.to_path_buf(),
                message: format!(
                    "condition {index}: field `{field}` is not declared by the source"
                ),
            });
            continue;
        };
        let operator = match condition.operator {
            OperatorName::Equals => Operator::Equals,
            OperatorName::NotEquals => Operator::NotEquals,
            OperatorName::GreaterThan => Operator::GreaterThan,
            OperatorName::GreaterThanOrEqual => Operator::GreaterThanOrEqual,
            OperatorName::LessThan => Operator::LessThan,
            OperatorName::LessThanOrEqual => Operator::LessThanOrEqual,
            OperatorName::Contains => Operator::Contains,
            OperatorName::Exists => Operator::Exists,
            OperatorName::NotExists => Operator::NotExists,
            OperatorName::In => Operator::In,
        };
        let expected = match operator {
            Operator::Exists | Operator::NotExists => None,
            Operator::Contains => match field_type {
                FieldType::String => {
                    let Some(value) = condition.value.clone() else {
                        errors.push(ConfigError::Invalid {
                            path: path.to_path_buf(),
                            message: format!("condition {index}: contains requires a string value"),
                        });
                        continue;
                    };
                    match value.coerce_config(&FieldType::String) {
                        Ok(value) => Some(value),
                        Err(error) => {
                            errors.push(ConfigError::Invalid {
                                path: path.to_path_buf(),
                                message: format!("condition {index}: {error}"),
                            });
                            continue;
                        }
                    }
                }
                FieldType::Array(element) => {
                    let Some(value) = condition.value.clone() else {
                        errors.push(ConfigError::Invalid {
                            path: path.to_path_buf(),
                            message: format!(
                                "condition {index}: contains requires an array element value"
                            ),
                        });
                        continue;
                    };
                    match value.coerce_config(element) {
                        Ok(value) => Some(value),
                        Err(error) => {
                            errors.push(ConfigError::Invalid {
                                path: path.to_path_buf(),
                                message: format!("condition {index}: {error}"),
                            });
                            continue;
                        }
                    }
                }
                _ => {
                    errors.push(ConfigError::Invalid {
                        path: path.to_path_buf(),
                        message: format!(
                            "condition {index}: contains requires a string or array field"
                        ),
                    });
                    continue;
                }
            },
            Operator::In => {
                let Some(FieldValue::Array(values)) = condition.value.clone() else {
                    errors.push(ConfigError::Invalid {
                        path: path.to_path_buf(),
                        message: format!("condition {index}: in requires an array"),
                    });
                    continue;
                };
                if values.is_empty() {
                    errors.push(ConfigError::Invalid {
                        path: path.to_path_buf(),
                        message: format!("condition {index}: in array must not be empty"),
                    });
                    continue;
                }
                let mut coerced = Vec::with_capacity(values.len());
                let mut failed = false;
                for value in values {
                    match value.coerce_config(field_type) {
                        Ok(value) => coerced.push(value),
                        Err(error) => {
                            errors.push(ConfigError::Invalid {
                                path: path.to_path_buf(),
                                message: format!("condition {index}: {error}"),
                            });
                            failed = true;
                            break;
                        }
                    }
                }
                if failed {
                    continue;
                }
                Some(FieldValue::Array(coerced))
            }
            _ => {
                if matches!(
                    operator,
                    Operator::GreaterThan
                        | Operator::GreaterThanOrEqual
                        | Operator::LessThan
                        | Operator::LessThanOrEqual
                ) && !field_type.is_numeric()
                {
                    errors.push(ConfigError::Invalid {
                        path: path.to_path_buf(),
                        message: format!(
                            "condition {index}: ordering operators require a numeric field"
                        ),
                    });
                    continue;
                }
                let Some(value) = condition.value.clone() else {
                    errors.push(ConfigError::Invalid {
                        path: path.to_path_buf(),
                        message: format!("condition {index}: operator requires a value"),
                    });
                    continue;
                };
                if value == FieldValue::Null {
                    errors.push(ConfigError::Invalid {
                        path: path.to_path_buf(),
                        message: format!("condition {index}: null is not a comparison operand"),
                    });
                    continue;
                }
                match value.coerce_config(field_type) {
                    Ok(value) => Some(value),
                    Err(error) => {
                        errors.push(ConfigError::Invalid {
                            path: path.to_path_buf(),
                            message: format!("condition {index}: {error}"),
                        });
                        continue;
                    }
                }
            }
        };
        conditions.push(CompiledCondition {
            field: FieldRef {
                scope,
                name: field.to_string(),
            },
            operator,
            expected,
        });
    }
    if errors.is_empty() {
        Ok(conditions)
    } else {
        Err(errors)
    }
}

#[allow(clippy::too_many_arguments)]
type CompiledAction = (
    ActionPlan,
    BTreeMap<String, FieldType>,
    BTreeMap<String, FieldType>,
);

fn compile_action(
    receiver: &ReceiverFile,
    path: &Path,
    environment: &SessionEnvironment,
    beacon: &BeaconDefinition,
    event: &EventDescriptor,
    object_type: Option<&ObjectType>,
    edge: bool,
) -> Result<CompiledAction, Vec<ConfigError>> {
    let mut errors = Vec::new();
    let mut event_requirements = BTreeMap::new();
    let mut state_requirements = BTreeMap::new();
    let mut arguments = Vec::with_capacity(receiver.run.args.len());
    for (index, argument) in receiver.run.args.iter().enumerate() {
        let (template, validation) = match argument {
            ArgumentFile::Literal(value) => (Template::literal(value), None),
            ArgumentFile::Template(argument) => {
                let template = match Template::parse(&argument.template) {
                    Ok(template) => template,
                    Err(error) => {
                        errors.push(ConfigError::Invalid {
                            path: path.to_path_buf(),
                            message: format!("run.args[{index}]: {error}"),
                        });
                        continue;
                    }
                };
                let validation = match &argument.validate {
                    Some(validation) => match Regex::new(&validation.regex) {
                        Ok(regex) => Some(regex),
                        Err(error) => {
                            errors.push(ConfigError::Invalid {
                                path: path.to_path_buf(),
                                message: format!("run.args[{index}]: invalid regex: {error}"),
                            });
                            None
                        }
                    },
                    None => None,
                };
                (template, validation)
            }
        };
        for (scope, field) in template.requirements() {
            if edge && scope == FieldScope::Event {
                errors.push(ConfigError::Invalid {
                    path: path.to_path_buf(),
                    message: format!("run.args[{index}]: edge triggers may not reference event.*"),
                });
                continue;
            }
            let field_type = match scope {
                FieldScope::Event => event.field_type(&field),
                FieldScope::State => {
                    if !beacon.descriptor.state.is_stateful() {
                        errors.push(ConfigError::Invalid {
                            path: path.to_path_buf(),
                            message: format!(
                                "run.args[{index}]: source `{}` has no state capability",
                                beacon.name
                            ),
                        });
                        continue;
                    }
                    beacon.descriptor.state_field_type(object_type, &field)
                }
            };
            let Some(field_type) = field_type else {
                errors.push(ConfigError::Invalid {
                    path: path.to_path_buf(),
                    message: format!(
                        "run.args[{index}]: field `{field}` is not declared by the source"
                    ),
                });
                continue;
            };
            match scope {
                FieldScope::Event => {
                    event_requirements
                        .entry(field.clone())
                        .or_insert_with(|| field_type.clone());
                }
                FieldScope::State => {
                    state_requirements
                        .entry(field.clone())
                        .or_insert_with(|| field_type.clone());
                }
            }
            if template
                .parts
                .iter()
                .any(|part| matches!(part, crate::execution::argument::TemplatePart::Field { field: candidate, fixed: Some(_), .. } if candidate == &field))
                && !field_type.is_numeric()
            {
                errors.push(ConfigError::Invalid {
                    path: path.to_path_buf(),
                    message: format!(
                        "run.args[{index}]: fixed formatting requires a numeric field `{field}`"
                    ),
                });
            }
        }
        arguments.push(CompiledArgument::new(template, validation));
    }

    let command = resolve_command(&receiver.run.command, environment.path());
    let literal_args = receiver
        .run
        .args
        .iter()
        .filter_map(|argument| match argument {
            ArgumentFile::Literal(value) => Some(value.clone()),
            ArgumentFile::Template(_) => None,
        })
        .collect::<Vec<_>>();
    let has_dynamic_args = receiver
        .run
        .args
        .iter()
        .any(|argument| matches!(argument, ArgumentFile::Template(_)));
    let shell_base_is_rejected = looks_like_shell_execution(&receiver.run.command, &literal_args)
        || (has_dynamic_args
            && looks_like_shell_execution(&receiver.run.command, &["-c".to_string()]));
    if shell_base_is_rejected {
        errors.push(ConfigError::Invalid {
            path: path.to_path_buf(),
            message: "explicit shell execution (`sh -c`-style) is not supported".to_string(),
        });
    }

    if !errors.is_empty() {
        return Err(errors);
    }
    Ok((
        ActionPlan {
            command,
            arguments,
            env: receiver.run.env.clone(),
            mode: match receiver.run.mode {
                RunModeFile::Waiting => RunMode::Waiting,
                RunModeFile::Detached => RunMode::Detached,
            },
            timeout_ms: receiver.run.timeout_ms,
        },
        event_requirements,
        state_requirements,
    ))
}

fn validate_receiver_requirements(
    receiver: &ReceiverRuntime,
    beacons: &BTreeMap<SourceId, Arc<BeaconDefinition>>,
    errors: &mut Vec<ConfigError>,
) {
    let path = std::path::PathBuf::from(format!("<receiver:{}>", receiver.name));
    let Some(beacon) = beacons.get(&receiver.selector.source) else {
        errors.push(ConfigError::Invalid {
            path,
            message: format!(
                "source `{}` is not defined in the candidate configuration",
                receiver.selector.source
            ),
        });
        return;
    };
    if !beacon.enabled && receiver.enabled {
        errors.push(ConfigError::Invalid {
            path,
            message: format!(
                "source `{}` is disabled but the Receiver is enabled",
                receiver.selector.source
            ),
        });
        return;
    }
    let Some(event) = beacon.descriptor.event(&receiver.selector.event) else {
        errors.push(ConfigError::Invalid {
            path: path.clone(),
            message: format!(
                "source `{}` no longer publishes event `{}`",
                receiver.selector.source, receiver.selector.event
            ),
        });
        return;
    };
    if let Some(object_type) = &receiver.selector.object_type {
        if !event.object_types.is_empty() && !event.object_types.contains(object_type) {
            errors.push(ConfigError::Invalid {
                path: path.clone(),
                message: format!(
                    "event `{}` no longer accepts object type `{object_type}`",
                    receiver.selector.event
                ),
            });
        }
    }
    for (field, expected_type) in &receiver.event_requirements {
        match event.field_type(field) {
            Some(field_type) if field_type == expected_type => {}
            Some(field_type) => errors.push(ConfigError::Invalid {
                path: path.clone(),
                message: format!(
                    "event field `{field}` changed type from {expected_type} to {field_type}"
                ),
            }),
            None => errors.push(ConfigError::Invalid {
                path: path.clone(),
                message: format!(
                    "event `{}` no longer declares field `{field}`",
                    receiver.selector.event
                ),
            }),
        }
    }
    for (field, expected_type) in &receiver.state_requirements {
        match beacon
            .descriptor
            .state_field_type(receiver.selector.object_type.as_ref(), field)
        {
            Some(field_type) if field_type == expected_type => {}
            Some(field_type) => errors.push(ConfigError::Invalid {
                path: path.clone(),
                message: format!(
                    "state field `{field}` changed type from {expected_type} to {field_type}"
                ),
            }),
            None => errors.push(ConfigError::Invalid {
                path: path.clone(),
                message: format!("source no longer declares state field `{field}`"),
            }),
        }
    }
    if receiver.is_edge() && !beacon.descriptor.state.is_stateful() {
        errors.push(ConfigError::Invalid {
            path: path.clone(),
            message: "edge trigger requires a state-capable source".to_string(),
        });
    }
}

fn compute_state_requirements(
    receivers: &BTreeMap<String, Arc<ReceiverRuntime>>,
) -> StateRequirements {
    let mut requirements = StateRequirements::default();
    for receiver in receivers.values().filter(|receiver| receiver.enabled) {
        for (field, field_type) in &receiver.state_requirements {
            requirements.insert(
                receiver.selector.source.clone(),
                field.clone(),
                field_type.clone(),
            );
        }
    }
    requirements
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;
    use crate::config::loader::load_raw;
    use crate::state::schema::StateLimits;

    fn environment() -> SessionEnvironment {
        SessionEnvironment::import(vec![("PATH".into(), "/bin:/usr/bin".into())])
    }

    fn write(path: &Path, content: &str) {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).expect("mkdir");
        }
        fs::write(path, content).expect("write");
    }

    fn basic_tree() -> tempfile::TempDir {
        let temp = tempfile::tempdir().expect("tempdir");
        write(
            &temp.path().join("fired.yaml"),
            "daemon:\n  execution:\n    max_concurrent: 4\n  state:\n    max_objects_total: 4\n    max_objects_per_beacon: 4\n",
        );
        write(
            &temp.path().join("beacons/upower.yaml"),
            "name: upower\ntype: upower\n",
        );
        write(
            &temp.path().join("receivers/low.yaml"),
            "name: low\non:\n  source: upower\n  event: display-state-changed\n  object_type: display-device\nwhen:\n  all:\n    - field: state.Percentage\n      operator: less_than\n      value: 15\ntrigger: becomes_true\ninclude_initial: true\nrun:\n  command: /bin/true\n",
        );
        temp
    }

    #[test]
    fn compiles_documented_low_battery_rule() {
        let temp = basic_tree();
        let raw = load_raw(temp.path()).expect("raw");
        let config = compile_candidate(&raw, None, &environment()).expect("config");
        assert_eq!(config.beacons.len(), 1);
        assert_eq!(config.receivers.len(), 1);
        assert_eq!(config.settings.execution.max_concurrent, 4);
        assert_eq!(config.state_requirements.field_count(), 1);
        let receiver = &config.receivers["low"];
        assert_eq!(receiver.trigger, Trigger::BecomesTrue);
        assert!(receiver.include_initial);
        assert!(!receiver.include_resync);
        assert_eq!(receiver.state_requirements["Percentage"], FieldType::F64);
        assert!(receiver.action.command.resolved.is_some());
        assert_eq!(receiver.conditions.len(), 1);
        assert_eq!(receiver.conditions[0].operator, Operator::LessThan);
    }

    #[test]
    fn compiler_rejects_catalogue_and_state_violations() {
        let temp = tempfile::tempdir().expect("tempdir");
        write(
            &temp.path().join("beacons/upower.yaml"),
            "name: upower\ntype: upower\n",
        );
        write(
            &temp.path().join("beacons/signal.yaml"),
            "name: signal\ntype: dbus_signal\nsource:\n  bus: session\n  service: a.b\n  path: /a\n  interface: a.b\n  member: Opened\nmapping:\n  fields:\n    - name: x\n      argument: 0\n      type: string\n",
        );
        write(
            &temp.path().join("receivers/bad.yaml"),
            "name: bad\non:\n  source: signal\n  event: Opened\n  object_type: nope\nwhen:\n  all:\n    - field: state.x\n      operator: equals\n      value: y\ntrigger: becomes_true\nrun:\n  command: /bin/true\n",
        );
        let raw = load_raw(temp.path()).expect("raw");
        let errors = compile_candidate(&raw, None, &environment()).expect_err("invalid");
        assert!(errors
            .iter()
            .any(|error| error.to_string().contains("state-capable")
                || error.to_string().contains("not declared")));
    }

    #[test]
    fn compiler_rejects_edge_event_references_and_bad_templates() {
        let temp = tempfile::tempdir().expect("tempdir");
        write(
            &temp.path().join("beacons/upower.yaml"),
            "name: upower\ntype: upower\n",
        );
        write(
            &temp.path().join("receivers/bad.yaml"),
            "name: bad\non:\n  source: upower\n  event: display-state-changed\nwhen:\n  all:\n    - field: state.Percentage\n      operator: less_than\n      value: 15\ntrigger: becomes_true\nrun:\n  command: /bin/true\n  args:\n    - template: \"{{ event.missing }}\"\n",
        );
        let raw = load_raw(temp.path()).expect("raw");
        let errors = compile_candidate(&raw, None, &environment()).expect_err("invalid");
        assert!(errors
            .iter()
            .any(|error| error.to_string().contains("event.*")));
    }

    #[test]
    fn compiler_rejects_operator_type_mismatches() {
        let temp = tempfile::tempdir().expect("tempdir");
        write(
            &temp.path().join("beacons/upower.yaml"),
            "name: upower\ntype: upower\n",
        );
        for (index, condition) in [
            "field: state.State\n      operator: greater_than\n      value: charging",
            "field: state.Percentage\n      operator: equals\n      value: high",
            "field: state.Percentage\n      operator: in\n      value: [1, \"x\"]",
            "field: state.Percentage\n      operator: equals\n      value: null",
            "field: state.State\n      operator: contains\n      value: 1",
            "field: state.missing\n      operator: equals\n      value: 1",
        ]
        .into_iter()
        .enumerate()
        {
            write(
                &temp.path().join(format!("receivers/bad{index}.yaml")),
                &format!("name: bad{index}\non:\n  source: upower\n  event: display-state-changed\nwhen:\n  all:\n    - {condition}\ntrigger: each_event\nrun:\n  command: /bin/true\n"),
            );
        }
        let raw = load_raw(temp.path()).expect("raw");
        let errors = compile_candidate(&raw, None, &environment()).expect_err("invalid");
        assert!(errors.len() >= 6, "{errors:?}");
    }

    #[test]
    fn unchanged_objects_are_reused_and_changed_objects_are_replaced() {
        let temp = basic_tree();
        let raw = load_raw(temp.path()).expect("raw");
        let first = compile_candidate(&raw, None, &environment()).expect("first");
        let beacon = Arc::clone(&first.beacons[&SourceId::new("upower").expect("source")]);
        let receiver = Arc::clone(&first.receivers["low"]);
        let second = compile_candidate(&raw, Some(&first), &environment()).expect("second");
        assert!(Arc::ptr_eq(
            &beacon,
            &second.beacons[&SourceId::new("upower").expect("source")]
        ));
        assert!(Arc::ptr_eq(&receiver, &second.receivers["low"]));
        assert_eq!(second.parsed_files, 0);
        assert_eq!(
            second.beacons[&SourceId::new("upower").expect("source")].generation,
            1
        );

        fs::write(
            temp.path().join("beacons/upower.yaml"),
            "name: upower\ntype: upower\ndescription: changed\n",
        )
        .expect("write");
        let raw = load_raw(temp.path()).expect("raw");
        let third = compile_candidate(&raw, Some(&second), &environment()).expect("third");
        assert_eq!(third.parsed_files, 1);
        assert!(!Arc::ptr_eq(
            &beacon,
            &third.beacons[&SourceId::new("upower").expect("source")]
        ));
        assert!(Arc::ptr_eq(&receiver, &third.receivers["low"]));
        assert_eq!(
            third.beacons[&SourceId::new("upower").expect("source")].generation,
            2
        );
    }

    #[test]
    fn changed_beacon_catalogue_invalidates_unchanged_receiver() {
        let temp = basic_tree();
        let raw = load_raw(temp.path()).expect("raw");
        let first = compile_candidate(&raw, None, &environment()).expect("first");
        fs::write(
            temp.path().join("beacons/upower.yaml"),
            "name: upower\ntype: upower\n",
        )
        .expect("same beacon");
        // Change the Receiver source event name instead: the unchanged Beacon
        // catalogue no longer publishes it.
        fs::write(
            temp.path().join("receivers/low.yaml"),
            "name: low\non:\n  source: upower\n  event: missing-event\n  object_type: display-device\ntrigger: each_event\nrun:\n  command: /bin/true\n",
        )
        .expect("write");
        let raw = load_raw(temp.path()).expect("raw");
        let errors = compile_candidate(&raw, Some(&first), &environment()).expect_err("invalid");
        assert!(errors
            .iter()
            .any(|error| error.to_string().contains("does not publish")));
    }

    #[test]
    fn initial_partial_load_skips_invalid_files() {
        let temp = basic_tree();
        write(
            &temp.path().join("receivers/broken.yaml"),
            "name: broken\non: [\n",
        );
        let raw = load_raw(temp.path()).expect("raw");
        let config = compile_initial(&raw, &environment());
        assert!(config.degraded);
        assert_eq!(config.receivers.len(), 1);
        assert_eq!(config.beacons.len(), 1);
        assert!(!config.errors.is_empty());
    }

    #[test]
    fn invalid_main_yields_control_only_defaults() {
        let temp = tempfile::tempdir().expect("tempdir");
        write(&temp.path().join("fired.yaml"), "daemon: [\n");
        let raw = load_raw(temp.path()).expect("raw");
        let config = compile_initial(&raw, &environment());
        assert!(config.degraded);
        assert!(config.receivers.is_empty());
        assert_eq!(config.settings.execution.max_concurrent, 16);
    }

    #[test]
    fn disabled_and_missing_sources_are_rejected() {
        let temp = tempfile::tempdir().expect("tempdir");
        write(
            &temp.path().join("beacons/upower.yaml"),
            "name: upower\ntype: upower\nenabled: false\n",
        );
        write(
            &temp.path().join("receivers/low.yaml"),
            "name: low\non:\n  source: upower\n  event: display-state-changed\ntrigger: each_event\nrun:\n  command: /bin/true\n",
        );
        let raw = load_raw(temp.path()).expect("raw");
        let errors = compile_candidate(&raw, None, &environment()).expect_err("invalid");
        assert!(errors
            .iter()
            .any(|error| error.to_string().contains("disabled")));
        fs::remove_file(temp.path().join("beacons/upower.yaml")).expect("remove");
        write(
            &temp.path().join("receivers/low.yaml"),
            "name: low\non:\n  source: missing\n  event: e\ntrigger: each_event\nrun:\n  command: /bin/true\n",
        );
        let raw = load_raw(temp.path()).expect("raw");
        let errors = compile_candidate(&raw, None, &environment()).expect_err("invalid");
        assert!(errors
            .iter()
            .any(|error| error.to_string().contains("not defined")));
    }

    #[test]
    fn default_limits_and_settings_helpers_work() {
        let limits = StateLimits {
            max_objects_total: 1,
            max_objects_per_beacon: 1,
            max_fields_per_object: 1,
            max_object_id_bytes: 1,
            max_string_value_bytes: 1,
        };
        assert_eq!(limits.max_objects_total, 1);
        let settings = RuntimeSettings::defaults();
        assert_eq!(settings.state.max_objects_total, 32);
        assert_eq!(settings.log_level, "info");
        assert_eq!(settings.control.max_connections, 16);
        assert_eq!(settings.ingress.max_events_per_beacon, 128);
        assert_eq!(RateLimitPolicy::default_limit().max_actions, Some(30));
        assert!(RateLimitPolicy::disabled().max_actions.is_none());
        assert_eq!(RateLimitPolicy::default_limit().window_ms, 60_000);
        assert!(!Trigger::EachEvent.is_edge());
        assert!(Trigger::BecomesTrue.is_edge());
    }

    #[test]
    fn signal_and_process_definitions_compile_all_settings() {
        let temp = tempfile::tempdir().expect("tempdir");
        write(
            &temp.path().join("beacons/signal.yaml"),
            "name: signal\ntype: dbus_signal\nsource:\n  bus: system\n  service: org.example\n  path: /org/example\n  interface: org.example\n  member: Changed\nmapping:\n  fields:\n    - name: Name\n      argument: 0\n      type: string\n    - name: Level\n      argument: 1\n      type: f64\n    - name: Tags\n      argument: 2\n      type: \"array<string>\"\n",
        );
        write(
            &temp.path().join("beacons/producer.yaml"),
            "name: producer\ntype: process\nproducer:\n  command: /bin/cat\nevents:\n  ping:\n    kind: change\n    fields:\n      Name: string\n      Count: u64\n",
        );
        write(
            &temp.path().join("receivers/signal.yaml"),
            "name: signal\non:\n  source: signal\n  event: Changed\nwhen:\n  all:\n    - field: event.Name\n      operator: exists\n    - field: event.Tags\n      operator: contains\n      value: a\n    - field: event.Level\n      operator: in\n      value: [1.0, 2.0]\ntrigger: each_event\nrun:\n  command: /bin/echo\n  args:\n    - literal\n    - template: \"{{ event.Name }}\"\n      validate:\n        regex: \"^[a-z]+$\"\n    - template: \"{{ event.Level | fixed(1) }}\"\n  env:\n    FIRED_TEST: \"1\"\n  mode: detached\nexecution:\n  policy: serial\n  queue_limit: 2\ndebounce:\n  window_ms: 10\n  max_wait_ms: 20\ncooldown:\n  duration_ms: 10\n  scope: object\n  max_entries: 2\n  entry_ttl_ms: 20\nrate_limit:\n  max_actions: 2\n  window_ms: 100\n",
        );
        write(
            &temp.path().join("receivers/producer.yaml"),
            "name: producer\non:\n  source: producer\n  event: ping\nwhen:\n  all:\n    - field: event.Count\n      operator: in\n      value: [1, 2]\ntrigger: each_event\nrate_limit: disabled\nrun:\n  command: /bin/true\n",
        );
        let raw = load_raw(temp.path()).expect("raw");
        let config = compile_candidate(&raw, None, &environment()).expect("valid");
        assert_eq!(config.beacons.len(), 2);
        assert_eq!(config.receivers.len(), 2);
        let signal = &config.beacons[&SourceId::new("signal").expect("source")];
        let BeaconConfig::DbusSignal(source) = &signal.config else {
            panic!("expected a signal Beacon");
        };
        assert_eq!(source.bus, BusName::System);
        assert_eq!(source.fields.len(), 3);
        let receiver = &config.receivers["signal"];
        assert_eq!(receiver.action.mode, RunMode::Detached);
        assert_eq!(receiver.execution, ExecutionPolicy::Serial);
        assert_eq!(receiver.queue_limit, Some(2));
        assert_eq!(receiver.debounce.expect("debounce").window_ms, 10);
        assert_eq!(
            receiver.cooldown.expect("cooldown").scope,
            CooldownScope::Object
        );
        assert_eq!(receiver.rate_limit.max_actions, Some(2));
        assert_eq!(receiver.action.arguments.len(), 3);
        assert_eq!(config.receivers["producer"].rate_limit.max_actions, None);
    }

    #[test]
    fn receiver_compilation_error_matrix_is_reachable() {
        let temp = tempfile::tempdir().expect("tempdir");
        write(
            &temp.path().join("beacons/upower.yaml"),
            "name: upower\ntype: upower\n",
        );
        write(
            &temp.path().join("beacons/signal.yaml"),
            "name: signal\ntype: dbus_signal\nsource:\n  bus: session\n  service: org.example\n  path: /org/example\n  interface: org.example\n  member: Changed\nmapping:\n  fields:\n    - name: Name\n      argument: 0\n      type: string\n",
        );
        write(
            &temp.path().join("beacons/producer.yaml"),
            "name: producer\ntype: process\nproducer:\n  command: /bin/cat\nevents:\n  ping:\n    kind: change\n    fields:\n      Tags: \"array<string>\"\n",
        );
        let cases = [
            (
                "ctrl_source",
                "on:\n  source: \"bad\\u0001\"\n  event: display-state-changed\ntrigger: each_event",
                "invalid character",
            ),
            (
                "ctrl_event",
                "on:\n  source: upower\n  event: \"bad\\u0001\"\ntrigger: each_event",
                "invalid character",
            ),
            (
                "ctrl_object",
                "on:\n  source: upower\n  event: display-state-changed\n  object: \"bad\\u0001\"\ntrigger: each_event",
                "object identifier",
            ),
            (
                "ctrl_type",
                "on:\n  source: upower\n  event: display-state-changed\n  object_type: \"bad\\u0001\"\ntrigger: each_event",
                "invalid character",
            ),
            (
                "edge_no_state",
                "on:\n  source: upower\n  event: display-state-changed\ntrigger: becomes_true",
                "at least one state condition",
            ),
            (
                "edge_event",
                "on:\n  source: upower\n  event: display-state-changed\n  object_type: display-device\nwhen:\n  all:\n    - field: event.IsPresent\n      operator: exists\ntrigger: becomes_true",
                "event.*",
            ),
            (
                "in_empty",
                "on:\n  source: upower\n  event: display-state-changed\n  object_type: display-device\nwhen:\n  all:\n    - field: state.Percentage\n      operator: in\n      value: []\ntrigger: each_event",
                "must not be empty",
            ),
            (
                "contains_numeric",
                "on:\n  source: upower\n  event: display-state-changed\n  object_type: display-device\nwhen:\n  all:\n    - field: state.Percentage\n      operator: contains\n      value: 1\ntrigger: each_event",
                "string or array field",
            ),
            (
                "bad_template",
                "on:\n  source: upower\n  event: display-state-changed\ntrigger: each_event\nrun:\n  command: /bin/true\n  args:\n    - template: \"{{ event.missing\"",
                "unterminated",
            ),
            (
                "shell",
                "on:\n  source: upower\n  event: display-state-changed\ntrigger: each_event\nrun:\n  command: /bin/sh\n  args: [\"-c\", \"true\"]",
                "shell execution",
            ),
            (
                "state_on_signal",
                "on:\n  source: signal\n  event: Changed\nwhen:\n  all:\n    - field: state.Name\n      operator: equals\n      value: x\ntrigger: each_event",
                "no state capability",
            ),
        ];
        for (name, body, _needle) in cases {
            let suffix = if body.contains("\nrun:") {
                ""
            } else {
                "\nrun:\n  command: /bin/true"
            };
            write(
                &temp.path().join(format!("receivers/{name}.yaml")),
                &format!("name: {name}\n{body}{suffix}\n"),
            );
        }
        let raw = load_raw(temp.path()).expect("raw");
        let errors = compile_candidate(&raw, None, &environment()).expect_err("invalid");
        for (_, _, needle) in cases {
            assert!(
                errors
                    .iter()
                    .any(|error| error.to_string().contains(needle)),
                "expected `{needle}` in {errors:?}"
            );
        }
    }

    #[test]
    fn unknown_selected_object_type_is_rejected() {
        let temp = basic_tree();
        write(
            &temp.path().join("receivers/low.yaml"),
            "name: low\non:\n  source: upower\n  event: display-state-changed\n  object_type: line-power\ntrigger: each_event\nrun:\n  command: /bin/true\n",
        );
        let raw = load_raw(temp.path()).expect("raw");
        let errors = compile_candidate(&raw, None, &environment()).expect_err("invalid");
        assert!(errors
            .iter()
            .any(|error| error.to_string().contains("object type")));
    }
}
