//! Strict serde schemas for `fired.yaml`, Beacon files, and Receiver files.
//!
//! Unknown YAML keys are rejected by every structure. Semantic checks that
//! need catalogues or cross-file knowledge live in [`super::compiler`] and
//! [`super::validation`].

use std::collections::BTreeMap;

use serde::Deserialize;

use crate::event::FieldValue;

/// Default maximum number of concurrent waiting actions.
pub const DEFAULT_MAX_CONCURRENT: usize = 16;
/// Default per-Receiver action queue limit.
pub const DEFAULT_QUEUE_PER_RECEIVER: usize = 32;
/// Default queued rendered-argument byte limit.
pub const DEFAULT_MAX_QUEUED_ARGUMENT_BYTES: usize = 65_536;
/// Default waiting-action timeout in milliseconds.
pub const DEFAULT_ACTION_TIMEOUT_MS: u64 = 60_000;
/// Default timeout grace before SIGKILL.
pub const DEFAULT_KILL_GRACE_MS: u64 = 3_000;
/// Default per-process output cap in bytes.
pub const DEFAULT_MAX_OUTPUT_BYTES: usize = 1_048_576;

/// Default per-Beacon Event count limit.
pub const DEFAULT_MAX_EVENTS_PER_BEACON: usize = 128;
/// Default per-Beacon Event byte limit.
pub const DEFAULT_MAX_BYTES_PER_BEACON: usize = 524_288;

/// Default state object limit across all sources.
pub const DEFAULT_MAX_OBJECTS_TOTAL: usize = 32;
/// Default state object limit per source.
pub const DEFAULT_MAX_OBJECTS_PER_BEACON: usize = 16;
/// Default state field limit per object.
pub const DEFAULT_MAX_FIELDS_PER_OBJECT: usize = 8;
/// Default object identifier byte limit.
pub const DEFAULT_MAX_OBJECT_ID_BYTES: usize = 128;
/// Default retained string byte limit.
pub const DEFAULT_MAX_STRING_VALUE_BYTES: usize = 64;

/// Default control connection limit.
pub const DEFAULT_MAX_CONNECTIONS: usize = 16;
/// Default control frame byte limit.
pub const DEFAULT_MAX_FRAME_BYTES: usize = 1_048_576;
/// Default control read timeout.
pub const DEFAULT_CONTROL_READ_TIMEOUT_MS: u64 = 5_000;

/// Default per-Receiver rate limit count.
pub const DEFAULT_RATE_MAX_ACTIONS: usize = 30;
/// Default per-Receiver rate limit window.
pub const DEFAULT_RATE_WINDOW_MS: u64 = 60_000;
/// Default debounce pending-entry limit per Receiver.
pub const DEFAULT_MAX_DEBOUNCE_ENTRIES: usize = 32;
/// Maximum accepted fixed-formatting precision.
pub const MAX_FIXED_PRECISION: u8 = 9;
/// Maximum accepted regular-expression source length.
pub const MAX_REGEX_BYTES: usize = 512;
/// Maximum accepted command argument count.
pub const MAX_ARGUMENTS: usize = 256;
/// Maximum accepted individual rendered argument bytes.
pub const MAX_ARGUMENT_BYTES: usize = 65_536;
/// Maximum process-producer line size.
pub const MAX_PRODUCER_LINE_BYTES: usize = 65_536;

fn default_true() -> bool {
    true
}

fn default_max_concurrent() -> usize {
    DEFAULT_MAX_CONCURRENT
}

fn default_queue_per_receiver() -> usize {
    DEFAULT_QUEUE_PER_RECEIVER
}

fn default_max_queued_argument_bytes() -> usize {
    DEFAULT_MAX_QUEUED_ARGUMENT_BYTES
}

fn default_action_timeout_ms() -> u64 {
    DEFAULT_ACTION_TIMEOUT_MS
}

fn default_kill_grace_ms() -> u64 {
    DEFAULT_KILL_GRACE_MS
}

fn default_max_output_bytes() -> usize {
    DEFAULT_MAX_OUTPUT_BYTES
}

fn default_max_events_per_beacon() -> usize {
    DEFAULT_MAX_EVENTS_PER_BEACON
}

fn default_max_bytes_per_beacon() -> usize {
    DEFAULT_MAX_BYTES_PER_BEACON
}

fn default_max_objects_total() -> usize {
    DEFAULT_MAX_OBJECTS_TOTAL
}

fn default_max_objects_per_beacon() -> usize {
    DEFAULT_MAX_OBJECTS_PER_BEACON
}

fn default_max_fields_per_object() -> usize {
    DEFAULT_MAX_FIELDS_PER_OBJECT
}

fn default_max_object_id_bytes() -> usize {
    DEFAULT_MAX_OBJECT_ID_BYTES
}

fn default_max_string_value_bytes() -> usize {
    DEFAULT_MAX_STRING_VALUE_BYTES
}

fn default_max_connections() -> usize {
    DEFAULT_MAX_CONNECTIONS
}

fn default_max_frame_bytes() -> usize {
    DEFAULT_MAX_FRAME_BYTES
}

fn default_read_timeout_ms() -> u64 {
    DEFAULT_CONTROL_READ_TIMEOUT_MS
}

fn default_max_debounce_entries() -> usize {
    DEFAULT_MAX_DEBOUNCE_ENTRIES
}

fn default_event_rate_limit() -> RateLimitFile {
    RateLimitFile::Config(RateLimitConfigFile {
        max_actions: DEFAULT_RATE_MAX_ACTIONS,
        window_ms: DEFAULT_RATE_WINDOW_MS,
    })
}

/// Top-level `fired.yaml`.
#[derive(Debug, Clone, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct MainConfigFile {
    /// Daemon-wide settings.
    #[serde(default)]
    pub daemon: DaemonFile,
}

/// Daemon-wide settings.
#[derive(Debug, Clone, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct DaemonFile {
    /// Execution defaults.
    #[serde(default)]
    pub execution: ExecutionDefaultsFile,
    /// Event ingress limits.
    #[serde(default)]
    pub ingress: IngressConfigFile,
    /// StateStore limits.
    #[serde(default)]
    pub state: StateConfigFile,
    /// Control socket limits.
    #[serde(default)]
    pub control: ControlConfigFile,
    /// Logging settings.
    #[serde(default)]
    pub logging: LoggingConfigFile,
}

/// Global execution defaults.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecutionDefaultsFile {
    /// Maximum concurrent waiting actions.
    #[serde(default = "default_max_concurrent")]
    pub max_concurrent: usize,
    /// Default per-Receiver queue limit.
    #[serde(default = "default_queue_per_receiver")]
    pub queue_per_receiver: usize,
    /// Maximum queued rendered-argument bytes.
    #[serde(default = "default_max_queued_argument_bytes")]
    pub max_queued_argument_bytes: usize,
    /// Default timeout for waiting actions.
    #[serde(default = "default_action_timeout_ms")]
    pub default_timeout_ms: u64,
    /// Grace period between SIGTERM and SIGKILL.
    #[serde(default = "default_kill_grace_ms")]
    pub kill_grace_ms: u64,
    /// Maximum retained stdout plus stderr bytes per action.
    #[serde(default = "default_max_output_bytes")]
    pub max_output_bytes: usize,
}

impl Default for ExecutionDefaultsFile {
    fn default() -> Self {
        Self {
            max_concurrent: default_max_concurrent(),
            queue_per_receiver: default_queue_per_receiver(),
            max_queued_argument_bytes: default_max_queued_argument_bytes(),
            default_timeout_ms: default_action_timeout_ms(),
            kill_grace_ms: default_kill_grace_ms(),
            max_output_bytes: default_max_output_bytes(),
        }
    }
}

/// Ingress limits.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IngressConfigFile {
    /// Maximum queued Events per Beacon.
    #[serde(default = "default_max_events_per_beacon")]
    pub max_events_per_beacon: usize,
    /// Maximum queued Event bytes per Beacon.
    #[serde(default = "default_max_bytes_per_beacon")]
    pub max_bytes_per_beacon: usize,
}

impl Default for IngressConfigFile {
    fn default() -> Self {
        Self {
            max_events_per_beacon: default_max_events_per_beacon(),
            max_bytes_per_beacon: default_max_bytes_per_beacon(),
        }
    }
}

/// StateStore limits.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StateConfigFile {
    /// Maximum retained objects across all sources.
    #[serde(default = "default_max_objects_total")]
    pub max_objects_total: usize,
    /// Maximum retained objects per source.
    #[serde(default = "default_max_objects_per_beacon")]
    pub max_objects_per_beacon: usize,
    /// Maximum tracked fields per object.
    #[serde(default = "default_max_fields_per_object")]
    pub max_fields_per_object: usize,
    /// Maximum object identifier bytes.
    #[serde(default = "default_max_object_id_bytes")]
    pub max_object_id_bytes: usize,
    /// Maximum retained string bytes.
    #[serde(default = "default_max_string_value_bytes")]
    pub max_string_value_bytes: usize,
}

impl Default for StateConfigFile {
    fn default() -> Self {
        Self {
            max_objects_total: default_max_objects_total(),
            max_objects_per_beacon: default_max_objects_per_beacon(),
            max_fields_per_object: default_max_fields_per_object(),
            max_object_id_bytes: default_max_object_id_bytes(),
            max_string_value_bytes: default_max_string_value_bytes(),
        }
    }
}

/// Control socket limits.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ControlConfigFile {
    /// Maximum concurrent control connections.
    #[serde(default = "default_max_connections")]
    pub max_connections: usize,
    /// Maximum length-prefixed frame bytes.
    #[serde(default = "default_max_frame_bytes")]
    pub max_frame_bytes: usize,
    /// Per-request read timeout.
    #[serde(default = "default_read_timeout_ms")]
    pub read_timeout_ms: u64,
}

impl Default for ControlConfigFile {
    fn default() -> Self {
        Self {
            max_connections: default_max_connections(),
            max_frame_bytes: default_max_frame_bytes(),
            read_timeout_ms: default_read_timeout_ms(),
        }
    }
}

/// Logging settings.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LoggingConfigFile {
    /// `trace`, `debug`, `info`, `warn`, or `error`.
    #[serde(default = "default_log_level")]
    pub level: String,
}

fn default_log_level() -> String {
    "info".to_string()
}

impl Default for LoggingConfigFile {
    fn default() -> Self {
        Self {
            level: default_log_level(),
        }
    }
}

/// Beacon implementation selector.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BeaconTypeName {
    /// UPower state-capable adapter.
    Upower,
    /// Generic stateless D-Bus signal.
    DbusSignal,
    /// External JSON Lines producer.
    Process,
}

impl BeaconTypeName {
    /// Return the configuration name of the type.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Upower => "upower",
            Self::DbusSignal => "dbus_signal",
            Self::Process => "process",
        }
    }
}

/// One Beacon configuration file.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BeaconFile {
    /// Logical name; must match the file stem.
    pub name: String,
    /// Human-readable description.
    #[serde(default)]
    pub description: String,
    /// Whether the Beacon may be activated.
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// Implementation type.
    #[serde(rename = "type")]
    pub beacon_type: BeaconTypeName,
    /// Required for `dbus_signal`.
    #[serde(default)]
    pub source: Option<SignalSourceFile>,
    /// Required for `dbus_signal`.
    #[serde(default)]
    pub mapping: Option<SignalMappingFile>,
    /// Required for `process`.
    #[serde(default)]
    pub producer: Option<ProducerFile>,
    /// Required for `process`.
    #[serde(default)]
    pub events: Option<BTreeMap<String, ProcessEventFile>>,
}

/// D-Bus bus selector.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BusNameFile {
    /// System bus.
    System,
    /// Session bus.
    Session,
}

/// Generic D-Bus signal source.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SignalSourceFile {
    /// Bus to connect to.
    pub bus: BusNameFile,
    /// Well-known service name.
    pub service: String,
    /// Object path.
    pub path: String,
    /// Interface name.
    pub interface: String,
    /// Signal member name.
    pub member: String,
}

/// Typed mapping of signal arguments.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SignalMappingFile {
    /// Field mapping entries.
    pub fields: Vec<SignalFieldFile>,
}

/// One signal argument mapping.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SignalFieldFile {
    /// Event field name.
    pub name: String,
    /// Zero-based D-Bus argument index.
    pub argument: usize,
    /// Declared field type name.
    #[serde(rename = "type")]
    pub field_type: String,
}

/// External process producer settings.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProducerFile {
    /// Explicit producer executable.
    pub command: String,
    /// Static producer arguments.
    #[serde(default)]
    pub args: Vec<String>,
    /// Static environment overrides.
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    /// Readiness deadline.
    #[serde(default = "default_readiness_timeout_ms")]
    pub readiness_timeout_ms: u64,
    /// Maximum accepted JSONL line bytes.
    #[serde(default = "default_producer_line_bytes")]
    pub max_line_bytes: usize,
    /// Maximum accepted messages per second.
    #[serde(default = "default_producer_rate")]
    pub max_messages_per_second: u32,
    /// Initial restart backoff.
    #[serde(default = "default_restart_backoff_ms")]
    pub restart_backoff_ms: u64,
    /// Maximum restart backoff.
    #[serde(default = "default_max_restart_backoff_ms")]
    pub max_restart_backoff_ms: u64,
}

fn default_readiness_timeout_ms() -> u64 {
    5_000
}

fn default_producer_line_bytes() -> usize {
    16_384
}

fn default_producer_rate() -> u32 {
    1_000
}

fn default_restart_backoff_ms() -> u64 {
    1_000
}

fn default_max_restart_backoff_ms() -> u64 {
    30_000
}

/// Process producer event catalogue entry.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProcessEventFile {
    /// Accepted event kind.
    pub kind: String,
    /// Field name to type name.
    #[serde(default)]
    pub fields: BTreeMap<String, String>,
}

/// Condition operator.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OperatorName {
    /// Equality.
    Equals,
    /// Inequality.
    NotEquals,
    /// Numeric greater-than.
    GreaterThan,
    /// Numeric greater-than-or-equal.
    GreaterThanOrEqual,
    /// Numeric less-than.
    LessThan,
    /// Numeric less-than-or-equal.
    LessThanOrEqual,
    /// String substring or typed array membership.
    Contains,
    /// Field presence.
    Exists,
    /// Field absence.
    NotExists,
    /// Membership in a configured array.
    In,
}

/// One declarative condition.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConditionFile {
    /// `event.field` or `state.field`.
    pub field: String,
    /// Comparison operator.
    pub operator: OperatorName,
    /// Operand for operators that require one.
    #[serde(default)]
    pub value: Option<FieldValue>,
}

/// `when` block.
#[derive(Debug, Clone, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct ConditionsFile {
    /// Conditions combined with logical AND.
    #[serde(default)]
    pub all: Vec<ConditionFile>,
}

/// Trigger policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TriggerFile {
    /// Fire for every matching Event.
    EachEvent,
    /// Fire on a false-to-true transition.
    BecomesTrue,
    /// Fire on a true-to-false transition.
    BecomesFalse,
}

/// Debounce configuration.
#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DebounceFile {
    /// Quiet period.
    pub window_ms: u64,
    /// Maximum delay from the first pending match.
    #[serde(default)]
    pub max_wait_ms: Option<u64>,
}

/// Cooldown scope.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CooldownScopeFile {
    /// One cooldown per Receiver.
    Receiver,
    /// One bounded cooldown per object.
    Object,
}

/// Cooldown configuration.
#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CooldownFile {
    /// Cooldown duration.
    pub duration_ms: u64,
    /// Cooldown scope.
    #[serde(default = "default_cooldown_scope")]
    pub scope: CooldownScopeFile,
    /// Maximum object-scope entries.
    #[serde(default = "default_max_debounce_entries")]
    pub max_entries: usize,
    /// Object-scope entry lifetime.
    #[serde(default = "default_cooldown_entry_ttl")]
    pub entry_ttl_ms: u64,
}

fn default_cooldown_scope() -> CooldownScopeFile {
    CooldownScopeFile::Receiver
}

fn default_cooldown_entry_ttl() -> u64 {
    300_000
}

/// Configured rate limit.
#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
pub enum RateLimitFile {
    /// Explicitly disabled rate limiting.
    Disabled(String),
    /// Count and window.
    Config(RateLimitConfigFile),
}

/// Rate-limit count and window.
#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RateLimitConfigFile {
    /// Maximum actions per window.
    pub max_actions: usize,
    /// Window duration.
    pub window_ms: u64,
}

/// Argument validation.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ValidateFile {
    /// Anchored or unanchored regular expression.
    pub regex: String,
}

/// One command argument.
#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
pub enum ArgumentFile {
    /// Literal argument.
    Literal(String),
    /// Compiled template argument with optional validation.
    Template(StructuredArgumentFile),
}

/// Structured template argument.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StructuredArgumentFile {
    /// Argument template.
    pub template: String,
    /// Optional rendered-value validation.
    #[serde(default)]
    pub validate: Option<ValidateFile>,
}

/// Waiting or detached execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum RunModeFile {
    /// Managed child process with timeout and reaping.
    #[default]
    Waiting,
    /// Transient systemd user service.
    Detached,
}

/// Command definition.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunFile {
    /// Explicit command name or absolute path.
    pub command: String,
    /// Argument definitions.
    #[serde(default)]
    pub args: Vec<ArgumentFile>,
    /// Static environment overrides.
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    /// Waiting or detached.
    #[serde(default)]
    pub mode: RunModeFile,
    /// Receiver-specific waiting timeout.
    #[serde(default)]
    pub timeout_ms: Option<u64>,
}

/// Execution policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionPolicyFile {
    /// Actions may overlap subject to global and queue limits.
    #[default]
    Parallel,
    /// One active action per Receiver.
    Serial,
}

/// Receiver execution settings.
#[derive(Debug, Clone, Copy, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct ReceiverExecutionFile {
    /// Parallel or serial policy.
    #[serde(default)]
    pub policy: ExecutionPolicyFile,
    /// Receiver queue limit override.
    #[serde(default)]
    pub queue_limit: Option<usize>,
}

/// One Receiver configuration file.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReceiverFile {
    /// Logical name; must match the file stem.
    pub name: String,
    /// Human-readable description.
    #[serde(default)]
    pub description: String,
    /// Whether the Receiver is enabled.
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// Source and event selection.
    pub on: OnFile,
    /// Optional conditions.
    #[serde(default)]
    pub when: ConditionsFile,
    /// Trigger policy.
    pub trigger: TriggerFile,
    /// Include initial synchronization.
    #[serde(default)]
    pub include_initial: bool,
    /// Include resynchronization transitions.
    #[serde(default)]
    pub include_resync: bool,
    /// Optional debounce.
    #[serde(default)]
    pub debounce: Option<DebounceFile>,
    /// Optional cooldown.
    #[serde(default)]
    pub cooldown: Option<CooldownFile>,
    /// Rate limit or `disabled`.
    #[serde(default = "default_event_rate_limit")]
    pub rate_limit: RateLimitFile,
    /// Command definition.
    pub run: RunFile,
    /// Execution settings.
    #[serde(default)]
    pub execution: ReceiverExecutionFile,
}

/// Source/event/object selection.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OnFile {
    /// Configured Beacon name.
    pub source: String,
    /// Event catalogue name.
    pub event: String,
    /// Exact canonical object identity.
    #[serde(default)]
    pub object: Option<String>,
    /// Normalized object type.
    #[serde(default)]
    pub object_type: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_main_config_uses_documented_defaults() {
        let config: MainConfigFile = serde_yaml_ng::from_str("{}").expect("config");
        assert_eq!(config.daemon.execution.max_concurrent, 16);
        assert_eq!(config.daemon.execution.queue_per_receiver, 32);
        assert_eq!(config.daemon.execution.max_queued_argument_bytes, 65_536);
        assert_eq!(config.daemon.execution.default_timeout_ms, 60_000);
        assert_eq!(config.daemon.execution.kill_grace_ms, 3_000);
        assert_eq!(config.daemon.ingress.max_events_per_beacon, 128);
        assert_eq!(config.daemon.ingress.max_bytes_per_beacon, 524_288);
        assert_eq!(config.daemon.state.max_objects_total, 32);
        assert_eq!(config.daemon.state.max_objects_per_beacon, 16);
        assert_eq!(config.daemon.state.max_fields_per_object, 8);
        assert_eq!(config.daemon.state.max_object_id_bytes, 128);
        assert_eq!(config.daemon.state.max_string_value_bytes, 64);
        assert_eq!(config.daemon.control.max_connections, 16);
        assert_eq!(config.daemon.control.max_frame_bytes, 1_048_576);
        assert_eq!(config.daemon.control.read_timeout_ms, 5_000);
        assert_eq!(config.daemon.logging.level, "info");
    }

    #[test]
    fn unknown_keys_are_rejected() {
        assert!(serde_yaml_ng::from_str::<MainConfigFile>("daemon:\n  nope: 1").is_err());
        assert!(serde_yaml_ng::from_str::<MainConfigFile>("nope: 1").is_err());
        assert!(serde_yaml_ng::from_str::<ReceiverFile>(
            "name: x\non:\n  source: s\n  event: e\ntrigger: each_event\nrun:\n  command: /bin/true\nnope: 1"
        )
        .is_err());
    }

    #[test]
    fn receiver_schema_defaults_and_rate_limit_forms() {
        let receiver: ReceiverFile = serde_yaml_ng::from_str(
            "name: low\non:\n  source: upower\n  event: display-state-changed\n  object_type: display-device\ntrigger: becomes_true\nrun:\n  command: /bin/true\n",
        )
        .expect("receiver");
        assert!(receiver.enabled);
        assert!(!receiver.include_initial);
        assert!(!receiver.include_resync);
        assert_eq!(receiver.execution.policy, ExecutionPolicyFile::Parallel);
        assert!(matches!(
            receiver.rate_limit,
            RateLimitFile::Config(RateLimitConfigFile {
                max_actions: 30,
                window_ms: 60_000
            })
        ));

        let disabled: ReceiverFile = serde_yaml_ng::from_str(
            "name: low\non:\n  source: s\n  event: e\ntrigger: each_event\nrate_limit: disabled\nrun:\n  command: /bin/true\n",
        )
        .expect("receiver");
        assert!(
            matches!(disabled.rate_limit, RateLimitFile::Disabled(value) if value == "disabled")
        );
    }

    #[test]
    fn argument_forms_and_enums_parse() {
        let receiver: ReceiverFile = serde_yaml_ng::from_str(
            "name: low\non:\n  source: s\n  event: e\ntrigger: each_event\nrun:\n  command: /bin/echo\n  args:\n    - literal\n    - template: \"{{ event.x }}\"\n      validate:\n        regex: \"^x$\"\n  env:\n    A: b\n  mode: detached\n  timeout_ms: 1000\nexecution:\n  policy: serial\n  queue_limit: 2\n",
        )
        .expect("receiver");
        assert_eq!(receiver.run.args.len(), 2);
        assert!(matches!(receiver.run.args[0], ArgumentFile::Literal(_)));
        assert!(matches!(receiver.run.args[1], ArgumentFile::Template(_)));
        assert_eq!(receiver.run.mode, RunModeFile::Detached);
        assert_eq!(receiver.run.timeout_ms, Some(1000));
        assert_eq!(receiver.execution.policy, ExecutionPolicyFile::Serial);
        assert_eq!(receiver.execution.queue_limit, Some(2));
    }

    #[test]
    fn beacon_schemas_parse() {
        let upower: BeaconFile =
            serde_yaml_ng::from_str("name: upower\ntype: upower\n").expect("upower");
        assert_eq!(upower.beacon_type, BeaconTypeName::Upower);
        assert!(upower.enabled);
        let signal: BeaconFile = serde_yaml_ng::from_str(
            "name: niri\ntype: dbus_signal\nsource:\n  bus: session\n  service: org.example.Niri\n  path: /org/example/Niri\n  interface: org.example.Niri\n  member: WindowOpened\nmapping:\n  fields:\n    - name: app_id\n      argument: 0\n      type: string\n",
        )
        .expect("signal");
        assert_eq!(signal.beacon_type, BeaconTypeName::DbusSignal);
        assert_eq!(signal.mapping.expect("mapping").fields.len(), 1);
        let process: BeaconFile = serde_yaml_ng::from_str(
            "name: producer\ntype: process\nproducer:\n  command: /bin/cat\nevents:\n  window-focused:\n    kind: signal\n    fields:\n      app_id: string\n",
        )
        .expect("process");
        assert_eq!(process.beacon_type, BeaconTypeName::Process);
        assert_eq!(process.producer.expect("producer").command, "/bin/cat");
        assert_eq!(process.events.expect("events").len(), 1);
    }

    #[test]
    fn debounce_and_cooldown_parse() {
        let debounce: DebounceFile =
            serde_yaml_ng::from_str("window_ms: 100\nmax_wait_ms: 200").expect("debounce");
        assert_eq!(debounce.window_ms, 100);
        assert_eq!(debounce.max_wait_ms, Some(200));
        let cooldown: CooldownFile =
            serde_yaml_ng::from_str("duration_ms: 100\nscope: object").expect("cooldown");
        assert_eq!(cooldown.scope, CooldownScopeFile::Object);
        assert_eq!(cooldown.max_entries, 32);
        assert_eq!(cooldown.entry_ttl_ms, 300_000);
    }

    #[test]
    fn beacon_type_names_and_cooldown_defaults_are_stable() {
        assert_eq!(BeaconTypeName::Upower.as_str(), "upower");
        assert_eq!(BeaconTypeName::DbusSignal.as_str(), "dbus_signal");
        assert_eq!(BeaconTypeName::Process.as_str(), "process");
        let cooldown: CooldownFile = serde_yaml_ng::from_str("duration_ms: 1").expect("cooldown");
        assert_eq!(cooldown.scope, CooldownScopeFile::Receiver);
    }
}
