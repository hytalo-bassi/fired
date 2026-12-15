//! Semantic validation for configuration files.

use std::collections::BTreeSet;
use std::path::Path;

use crate::error::ConfigError;
use crate::event::value::FieldType;

use super::schema::{
    ArgumentFile, BeaconFile, BeaconTypeName, BusNameFile, CooldownScopeFile, MainConfigFile,
    OperatorName, ProcessEventFile, RateLimitFile, ReceiverFile, RunModeFile, TriggerFile,
    MAX_ARGUMENTS, MAX_REGEX_BYTES,
};

fn range(
    path: &Path,
    field: &str,
    value: usize,
    minimum: usize,
    maximum: usize,
    errors: &mut Vec<ConfigError>,
) {
    if value < minimum || value > maximum {
        errors.push(ConfigError::Range {
            path: path.to_path_buf(),
            field: field.to_string(),
            minimum: u64::try_from(minimum).unwrap_or(u64::MAX),
            maximum: u64::try_from(maximum).unwrap_or(u64::MAX),
            value: u64::try_from(value).unwrap_or(u64::MAX),
        });
    }
}

fn range_u64(
    path: &Path,
    field: &str,
    value: u64,
    minimum: u64,
    maximum: u64,
    errors: &mut Vec<ConfigError>,
) {
    if value < minimum || value > maximum {
        errors.push(ConfigError::Range {
            path: path.to_path_buf(),
            field: field.to_string(),
            minimum,
            maximum,
            value,
        });
    }
}

fn invalid(path: &Path, message: impl Into<String>, errors: &mut Vec<ConfigError>) {
    errors.push(ConfigError::Invalid {
        path: path.to_path_buf(),
        message: message.into(),
    });
}

/// Validate daemon-wide settings.
pub fn validate_main(path: &Path, config: &MainConfigFile, errors: &mut Vec<ConfigError>) {
    let execution = &config.daemon.execution;
    range(
        path,
        "daemon.execution.max_concurrent",
        execution.max_concurrent,
        1,
        128,
        errors,
    );
    range(
        path,
        "daemon.execution.queue_per_receiver",
        execution.queue_per_receiver,
        1,
        1024,
        errors,
    );
    range(
        path,
        "daemon.execution.max_queued_argument_bytes",
        execution.max_queued_argument_bytes,
        1,
        4_194_304,
        errors,
    );
    range_u64(
        path,
        "daemon.execution.default_timeout_ms",
        execution.default_timeout_ms,
        1,
        3_600_000,
        errors,
    );
    range_u64(
        path,
        "daemon.execution.kill_grace_ms",
        execution.kill_grace_ms,
        1,
        60_000,
        errors,
    );
    range(
        path,
        "daemon.execution.max_output_bytes",
        execution.max_output_bytes,
        1,
        16_777_216,
        errors,
    );

    let ingress = &config.daemon.ingress;
    range(
        path,
        "daemon.ingress.max_events_per_beacon",
        ingress.max_events_per_beacon,
        1,
        4096,
        errors,
    );
    range(
        path,
        "daemon.ingress.max_bytes_per_beacon",
        ingress.max_bytes_per_beacon,
        1,
        67_108_864,
        errors,
    );

    let state = &config.daemon.state;
    range(
        path,
        "daemon.state.max_objects_total",
        state.max_objects_total,
        1,
        4096,
        errors,
    );
    range(
        path,
        "daemon.state.max_objects_per_beacon",
        state.max_objects_per_beacon,
        1,
        4096,
        errors,
    );
    if state.max_objects_per_beacon > state.max_objects_total {
        invalid(
            path,
            "daemon.state.max_objects_per_beacon must not exceed max_objects_total",
            errors,
        );
    }
    range(
        path,
        "daemon.state.max_fields_per_object",
        state.max_fields_per_object,
        1,
        64,
        errors,
    );
    range(
        path,
        "daemon.state.max_object_id_bytes",
        state.max_object_id_bytes,
        1,
        4096,
        errors,
    );
    range(
        path,
        "daemon.state.max_string_value_bytes",
        state.max_string_value_bytes,
        1,
        1_048_576,
        errors,
    );

    let control = &config.daemon.control;
    range(
        path,
        "daemon.control.max_connections",
        control.max_connections,
        1,
        128,
        errors,
    );
    range(
        path,
        "daemon.control.max_frame_bytes",
        control.max_frame_bytes,
        128,
        16_777_216,
        errors,
    );
    range_u64(
        path,
        "daemon.control.read_timeout_ms",
        control.read_timeout_ms,
        1,
        60_000,
        errors,
    );

    if !matches!(
        config.daemon.logging.level.as_str(),
        "trace" | "debug" | "info" | "warn" | "error"
    ) {
        invalid(
            path,
            format!(
                "daemon.logging.level must be trace, debug, info, warn, or error, got `{}`",
                config.daemon.logging.level
            ),
            errors,
        );
    }
}

fn valid_dbus_name(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 255
        && value.split('.').all(|part| {
            !part.is_empty()
                && part
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
        })
}

fn valid_dbus_path(value: &str) -> bool {
    value.starts_with('/')
        && value.len() <= 1024
        && value
            .split('/')
            .skip(1)
            .all(|part| part.chars().all(|c| c.is_ascii_alphanumeric() || c == '_'))
}

fn valid_dbus_member(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 255
        && value.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// Validate a Beacon file's schema and type-specific requirements.
pub fn validate_beacon(
    path: &Path,
    file_stem: &str,
    beacon: &BeaconFile,
    errors: &mut Vec<ConfigError>,
) {
    if beacon.name != file_stem {
        invalid(
            path,
            format!(
                "configured name `{}` does not match file stem `{file_stem}`",
                beacon.name
            ),
            errors,
        );
    }
    if beacon.name.len() > 64 {
        invalid(path, "beacon name must be at most 64 bytes", errors);
    }
    if beacon.description.len() > 1024 {
        invalid(
            path,
            "beacon description must be at most 1024 bytes",
            errors,
        );
    }

    match beacon.beacon_type {
        BeaconTypeName::Upower => {
            if beacon.source.is_some() || beacon.mapping.is_some() {
                invalid(
                    path,
                    "the upower Beacon does not accept source or mapping",
                    errors,
                );
            }
            if beacon.producer.is_some() || beacon.events.is_some() {
                invalid(
                    path,
                    "the upower Beacon does not accept producer or events",
                    errors,
                );
            }
        }
        BeaconTypeName::DbusSignal => {
            let Some(source) = &beacon.source else {
                invalid(path, "dbus_signal requires a source block", errors);
                return;
            };
            if beacon.mapping.is_none() {
                invalid(path, "dbus_signal requires a mapping block", errors);
            }
            if beacon.producer.is_some() || beacon.events.is_some() {
                invalid(
                    path,
                    "dbus_signal does not accept producer or events",
                    errors,
                );
            }
            if source.bus == BusNameFile::System {
                // Supported, but recorded explicitly to avoid treating the
                // session bus as the only valid generic source.
            }
            if !valid_dbus_name(&source.service) {
                invalid(path, "source.service must be a valid D-Bus name", errors);
            }
            if !valid_dbus_path(&source.path) {
                invalid(
                    path,
                    "source.path must be an absolute D-Bus object path",
                    errors,
                );
            }
            if !valid_dbus_name(&source.interface) {
                invalid(
                    path,
                    "source.interface must be a valid D-Bus interface name",
                    errors,
                );
            }
            if !valid_dbus_member(&source.member) {
                invalid(
                    path,
                    "source.member must be a valid D-Bus member name",
                    errors,
                );
            }
            if let Some(mapping) = &beacon.mapping {
                if mapping.fields.is_empty() {
                    invalid(path, "mapping.fields must not be empty", errors);
                }
                if mapping.fields.len() > 64 {
                    invalid(
                        path,
                        "mapping.fields must contain at most 64 entries",
                        errors,
                    );
                }
                let mut names = BTreeSet::new();
                for field in &mapping.fields {
                    if field.name.is_empty() || field.name.len() > 128 {
                        invalid(path, "mapping field name must be 1..=128 bytes", errors);
                    }
                    if !names.insert(field.name.clone()) {
                        invalid(
                            path,
                            format!("duplicate mapping field `{}`", field.name),
                            errors,
                        );
                    }
                    if field.argument > 63 {
                        invalid(
                            path,
                            "mapping field argument index must be at most 63",
                            errors,
                        );
                    }
                    if let Err(error) = FieldType::parse(&field.field_type) {
                        invalid(path, format!("field `{}`: {error}", field.name), errors);
                    }
                }
            }
        }
        BeaconTypeName::Process => {
            if beacon.source.is_some() || beacon.mapping.is_some() {
                invalid(
                    path,
                    "the process Beacon does not accept source or mapping",
                    errors,
                );
            }
            let Some(producer) = &beacon.producer else {
                invalid(path, "process requires a producer block", errors);
                return;
            };
            let Some(events) = &beacon.events else {
                invalid(path, "process requires an events catalogue", errors);
                return;
            };
            if events.is_empty() {
                invalid(path, "process events catalogue must not be empty", errors);
            }
            if events.len() > 256 {
                invalid(
                    path,
                    "process events catalogue is limited to 256 entries",
                    errors,
                );
            }
            if producer.command.trim().is_empty() {
                invalid(path, "producer.command must not be empty", errors);
            }
            if producer.args.len() > MAX_ARGUMENTS {
                invalid(
                    path,
                    "producer.args exceeds the maximum argument count",
                    errors,
                );
            }
            validate_env(path, &producer.env, 256, errors);
            range_u64(
                path,
                "producer.readiness_timeout_ms",
                producer.readiness_timeout_ms,
                1,
                300_000,
                errors,
            );
            range(
                path,
                "producer.max_line_bytes",
                producer.max_line_bytes,
                256,
                super::schema::MAX_PRODUCER_LINE_BYTES,
                errors,
            );
            range_u64(
                path,
                "producer.max_messages_per_second",
                u64::from(producer.max_messages_per_second),
                1,
                100_000,
                errors,
            );
            range_u64(
                path,
                "producer.restart_backoff_ms",
                producer.restart_backoff_ms,
                1,
                300_000,
                errors,
            );
            range_u64(
                path,
                "producer.max_restart_backoff_ms",
                producer.max_restart_backoff_ms,
                producer.restart_backoff_ms,
                3_600_000,
                errors,
            );
            validate_process_events(path, events, errors);
        }
    }
}

fn validate_process_events(
    path: &Path,
    events: &std::collections::BTreeMap<String, ProcessEventFile>,
    errors: &mut Vec<ConfigError>,
) {
    for (name, event) in events {
        if name.is_empty() || name.len() > 128 {
            invalid(path, "process event name must be 1..=128 bytes", errors);
        }
        match event.kind.as_str() {
            "signal" | "change" | "added" | "removed" => {}
            "snapshot" | "resync" => invalid(
                path,
                format!(
                    "custom producers may not publish `{name}` with kind `{}`",
                    event.kind
                ),
                errors,
            ),
            other => invalid(
                path,
                format!("process event `{name}` has unknown kind `{other}`"),
                errors,
            ),
        }
        if event.fields.len() > 64 {
            invalid(
                path,
                format!("process event `{name}` has more than 64 fields"),
                errors,
            );
        }
        for (field, field_type) in &event.fields {
            if field.is_empty() || field.len() > 128 {
                invalid(
                    path,
                    format!("process event `{name}` has an invalid field name"),
                    errors,
                );
            }
            if let Err(error) = FieldType::parse(field_type) {
                invalid(
                    path,
                    format!("process event `{name}` field `{field}`: {error}"),
                    errors,
                );
            }
        }
    }
}

fn validate_env(
    path: &Path,
    env: &std::collections::BTreeMap<String, String>,
    maximum_entries: usize,
    errors: &mut Vec<ConfigError>,
) {
    if env.len() > maximum_entries {
        invalid(
            path,
            format!("environment exceeds {maximum_entries} entries"),
            errors,
        );
    }
    for (key, value) in env {
        if key.is_empty()
            || key.contains('=')
            || key.contains('\0')
            || key.len() > 128
            || value.contains('\0')
            || value.len() > 4096
        {
            invalid(path, format!("invalid environment entry `{key}`"), errors);
        }
    }
    if env.contains_key("PATH") {
        invalid(
            path,
            "PATH cannot be set per Receiver; use `firedctl session-env import`",
            errors,
        );
    }
}

/// Validate a Receiver file's schema and value ranges.
pub fn validate_receiver(
    path: &Path,
    file_stem: &str,
    receiver: &ReceiverFile,
    errors: &mut Vec<ConfigError>,
) {
    if receiver.name != file_stem {
        invalid(
            path,
            format!(
                "configured name `{}` does not match file stem `{file_stem}`",
                receiver.name
            ),
            errors,
        );
    }
    if receiver.name.len() > 64 {
        invalid(path, "receiver name must be at most 64 bytes", errors);
    }
    if receiver.description.len() > 2048 {
        invalid(
            path,
            "receiver description must be at most 2048 bytes",
            errors,
        );
    }
    if receiver.on.source.len() > 64 || receiver.on.event.len() > 128 {
        invalid(path, "source or event name exceeds its byte limit", errors);
    }
    if receiver.on.source.is_empty() || receiver.on.event.is_empty() {
        invalid(path, "on.source and on.event must not be empty", errors);
    }
    if receiver.on.object.is_some() && receiver.on.object_type.is_some() {
        invalid(
            path,
            "on.object and on.object_type are mutually exclusive",
            errors,
        );
    }
    if let Some(object) = &receiver.on.object {
        if object.is_empty() || object.len() > 4096 || object.chars().any(char::is_control) {
            invalid(path, "on.object is not a valid object identifier", errors);
        }
    }
    if let Some(object_type) = &receiver.on.object_type {
        if object_type.is_empty() || object_type.len() > 64 {
            invalid(path, "on.object_type is not a valid object type", errors);
        }
    }

    for (index, condition) in receiver.when.all.iter().enumerate() {
        if !condition.field.starts_with("event.") && !condition.field.starts_with("state.") {
            invalid(
                path,
                format!("condition {index}: field must start with `event.` or `state.`"),
                errors,
            );
        }
        let field_name = condition.field.split_once('.').map_or("", |(_, name)| name);
        if field_name.is_empty() || field_name.len() > 128 {
            invalid(
                path,
                format!("condition {index}: invalid field name"),
                errors,
            );
        }
        match condition.operator {
            OperatorName::Exists | OperatorName::NotExists => {
                if condition.value.is_some() {
                    invalid(
                        path,
                        format!(
                            "condition {index}: `{}` does not accept a value",
                            operator_name(condition.operator)
                        ),
                        errors,
                    );
                }
            }
            OperatorName::In => {
                if !matches!(condition.value, Some(crate::event::FieldValue::Array(_))) {
                    invalid(
                        path,
                        format!("condition {index}: `in` requires an array value"),
                        errors,
                    );
                }
            }
            _ => {
                if condition.value.is_none() {
                    invalid(
                        path,
                        format!(
                            "condition {index}: operator `{}` requires a value",
                            operator_name(condition.operator)
                        ),
                        errors,
                    );
                }
            }
        }
    }

    if let Some(debounce) = receiver.debounce {
        range_u64(
            path,
            "debounce.window_ms",
            debounce.window_ms,
            1,
            3_600_000,
            errors,
        );
        if let Some(max_wait) = debounce.max_wait_ms {
            range_u64(
                path,
                "debounce.max_wait_ms",
                max_wait,
                debounce.window_ms,
                3_600_000,
                errors,
            );
        }
    }

    if let Some(cooldown) = receiver.cooldown {
        range_u64(
            path,
            "cooldown.duration_ms",
            cooldown.duration_ms,
            1,
            86_400_000,
            errors,
        );
        range(
            path,
            "cooldown.max_entries",
            cooldown.max_entries,
            1,
            4096,
            errors,
        );
        range_u64(
            path,
            "cooldown.entry_ttl_ms",
            cooldown.entry_ttl_ms,
            1,
            86_400_000,
            errors,
        );
        if cooldown.scope == CooldownScopeFile::Object
            && cooldown.entry_ttl_ms < cooldown.duration_ms
        {
            invalid(
                path,
                "cooldown.entry_ttl_ms must be at least cooldown.duration_ms for object scope",
                errors,
            );
        }
    }

    validate_rate_limit(path, &receiver.rate_limit, errors);

    if receiver.run.command.trim().is_empty() {
        invalid(path, "run.command must not be empty", errors);
    }
    if receiver.run.command.len() > 4096 {
        invalid(path, "run.command is too long", errors);
    }
    if receiver.run.args.len() > MAX_ARGUMENTS {
        invalid(path, "run.args exceeds the maximum argument count", errors);
    }
    for (index, argument) in receiver.run.args.iter().enumerate() {
        match argument {
            ArgumentFile::Literal(value) => {
                if value.contains('\0') {
                    invalid(path, format!("run.args[{index}] contains NUL"), errors);
                }
                if value.len() > 65_536 {
                    invalid(path, format!("run.args[{index}] is too long"), errors);
                }
            }
            ArgumentFile::Template(argument) => {
                if argument.template.len() > 65_536 {
                    invalid(
                        path,
                        format!("run.args[{index}] template is too long"),
                        errors,
                    );
                }
                if let Some(validation) = &argument.validate {
                    if validation.regex.is_empty() {
                        invalid(
                            path,
                            format!("run.args[{index}] validate.regex is empty"),
                            errors,
                        );
                    }
                    if validation.regex.len() > MAX_REGEX_BYTES {
                        invalid(
                            path,
                            format!("run.args[{index}] validate.regex is too long"),
                            errors,
                        );
                    }
                    if let Err(error) = regex::Regex::new(&validation.regex) {
                        invalid(
                            path,
                            format!("run.args[{index}] validate.regex is invalid: {error}"),
                            errors,
                        );
                    }
                }
            }
        }
    }
    validate_env(path, &receiver.run.env, 64, errors);
    if let Some(timeout) = receiver.run.timeout_ms {
        range_u64(path, "run.timeout_ms", timeout, 1, 3_600_000, errors);
    }
    if receiver.run.mode == RunModeFile::Detached && receiver.run.timeout_ms.is_some() {
        invalid(
            path,
            "run.timeout_ms is not applicable to detached mode",
            errors,
        );
    }
    if let Some(queue_limit) = receiver.execution.queue_limit {
        range(path, "execution.queue_limit", queue_limit, 1, 1024, errors);
    }

    if matches!(
        receiver.trigger,
        TriggerFile::BecomesTrue | TriggerFile::BecomesFalse
    ) && receiver.when.all.is_empty()
    {
        invalid(
            path,
            "edge triggers require at least one state condition",
            errors,
        );
    }
    if matches!(
        receiver.trigger,
        TriggerFile::BecomesTrue | TriggerFile::BecomesFalse
    ) && receiver
        .when
        .all
        .iter()
        .any(|condition| condition.field.starts_with("event."))
    {
        invalid(
            path,
            "edge triggers may not reference event.* fields",
            errors,
        );
    }
}

fn validate_rate_limit(path: &Path, rate_limit: &RateLimitFile, errors: &mut Vec<ConfigError>) {
    match rate_limit {
        RateLimitFile::Disabled(value) => {
            if value != "disabled" {
                invalid(
                    path,
                    format!("rate_limit must be `disabled` or a mapping, got `{value}`"),
                    errors,
                );
            }
        }
        RateLimitFile::Config(config) => {
            range(
                path,
                "rate_limit.max_actions",
                config.max_actions,
                1,
                100_000,
                errors,
            );
            range_u64(
                path,
                "rate_limit.window_ms",
                config.window_ms,
                1,
                86_400_000,
                errors,
            );
        }
    }
}

fn operator_name(operator: OperatorName) -> &'static str {
    match operator {
        OperatorName::Equals => "equals",
        OperatorName::NotEquals => "not_equals",
        OperatorName::GreaterThan => "greater_than",
        OperatorName::GreaterThanOrEqual => "greater_than_or_equal",
        OperatorName::LessThan => "less_than",
        OperatorName::LessThanOrEqual => "less_than_or_equal",
        OperatorName::Contains => "contains",
        OperatorName::Exists => "exists",
        OperatorName::NotExists => "not_exists",
        OperatorName::In => "in",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn main_config(yaml: &str) -> MainConfigFile {
        serde_yaml_ng::from_str(yaml).expect("main config")
    }

    #[test]
    fn valid_main_config_has_no_errors() {
        let mut errors = Vec::new();
        validate_main(
            Path::new("fired.yaml"),
            &MainConfigFile::default(),
            &mut errors,
        );
        assert!(errors.is_empty(), "{errors:?}");
    }

    #[test]
    fn main_ranges_and_relationships_are_enforced() {
        let config = main_config(
            "daemon:\n  execution:\n    max_concurrent: 0\n    queue_per_receiver: 0\n    max_queued_argument_bytes: 0\n    default_timeout_ms: 0\n    kill_grace_ms: 0\n    max_output_bytes: 0\n  ingress:\n    max_events_per_beacon: 0\n    max_bytes_per_beacon: 0\n  state:\n    max_objects_total: 1\n    max_objects_per_beacon: 2\n    max_fields_per_object: 0\n    max_object_id_bytes: 0\n    max_string_value_bytes: 0\n  control:\n    max_connections: 0\n    max_frame_bytes: 0\n    read_timeout_ms: 0\n  logging:\n    level: verbose\n",
        );
        let mut errors = Vec::new();
        validate_main(Path::new("fired.yaml"), &config, &mut errors);
        assert!(errors.len() >= 14, "{errors:?}");
        assert!(errors
            .iter()
            .any(|error| error.to_string().contains("max_objects_per_beacon")));
        assert!(errors
            .iter()
            .any(|error| error.to_string().contains("logging.level")));
    }

    #[test]
    fn beacon_name_and_type_sections_are_checked() {
        let beacon = BeaconFile {
            name: "other".into(),
            description: String::new(),
            enabled: true,
            beacon_type: BeaconTypeName::Upower,
            source: Some(crate::config::schema::SignalSourceFile {
                bus: BusNameFile::System,
                service: "a.b".into(),
                path: "/a".into(),
                interface: "a.b".into(),
                member: "C".into(),
            }),
            mapping: None,
            producer: None,
            events: None,
        };
        let mut errors = Vec::new();
        validate_beacon(Path::new("upower.yaml"), "upower", &beacon, &mut errors);
        assert!(errors
            .iter()
            .any(|error| error.to_string().contains("does not match")));
        assert!(errors
            .iter()
            .any(|error| error.to_string().contains("does not accept")));
    }

    #[test]
    fn dbus_signal_validation_rejects_bad_names_and_mappings() {
        let mut mapping = crate::config::schema::SignalMappingFile { fields: Vec::new() };
        mapping.fields.push(crate::config::schema::SignalFieldFile {
            name: "x".into(),
            argument: 64,
            field_type: "nope".into(),
        });
        let beacon = BeaconFile {
            name: "niri".into(),
            description: String::new(),
            enabled: true,
            beacon_type: BeaconTypeName::DbusSignal,
            source: Some(crate::config::schema::SignalSourceFile {
                bus: BusNameFile::Session,
                service: "bad name".into(),
                path: "relative".into(),
                interface: "bad name".into(),
                member: "bad-member".into(),
            }),
            mapping: Some(mapping),
            producer: None,
            events: None,
        };
        let mut errors = Vec::new();
        validate_beacon(Path::new("niri.yaml"), "niri", &beacon, &mut errors);
        assert!(errors.len() >= 5, "{errors:?}");
    }

    #[test]
    fn process_validation_rejects_snapshot_and_bad_limits() {
        let mut events = std::collections::BTreeMap::new();
        events.insert(
            "x".to_string(),
            ProcessEventFile {
                kind: "snapshot".into(),
                fields: std::collections::BTreeMap::from([("f".into(), "bad".into())]),
            },
        );
        let beacon = BeaconFile {
            name: "p".into(),
            description: String::new(),
            enabled: true,
            beacon_type: BeaconTypeName::Process,
            source: None,
            mapping: None,
            producer: Some(crate::config::schema::ProducerFile {
                command: " ".into(),
                args: vec![],
                env: std::collections::BTreeMap::new(),
                readiness_timeout_ms: 0,
                max_line_bytes: 0,
                max_messages_per_second: 0,
                restart_backoff_ms: 0,
                max_restart_backoff_ms: 0,
            }),
            events: Some(events),
        };
        let mut errors = Vec::new();
        validate_beacon(Path::new("p.yaml"), "p", &beacon, &mut errors);
        assert!(errors
            .iter()
            .any(|error| error.to_string().contains("may not publish")));
        assert!(errors
            .iter()
            .any(|error| error.to_string().contains("producer.command")));
        assert!(errors.len() >= 6, "{errors:?}");
    }

    #[test]
    fn receiver_ranges_and_relationships_are_enforced() {
        let receiver: ReceiverFile = serde_yaml_ng::from_str(
            "name: other\non:\n  source: s\n  event: e\n  object: /a\n  object_type: t\ntrigger: becomes_true\nwhen:\n  all:\n    - field: bad\n      operator: exists\n      value: 1\n    - field: event.x\n      operator: exists\n    - field: state.x\n      operator: in\n      value: 2\n    - field: state.y\n      operator: equals\ndebounce:\n  window_ms: 0\n  max_wait_ms: 1\ncooldown:\n  duration_ms: 100\n  scope: object\n  max_entries: 0\n  entry_ttl_ms: 1\nrate_limit: nope\nrun:\n  command: \" \"\n  args:\n    - template: x\n      validate:\n        regex: \"[\"\n  env:\n    PATH: /bad\n  mode: detached\n  timeout_ms: 1\nexecution:\n  queue_limit: 0\n",
        )
        .expect("receiver");
        let mut errors = Vec::new();
        validate_receiver(Path::new("low.yaml"), "low", &receiver, &mut errors);
        assert!(errors.len() >= 12, "{errors:?}");
        assert!(errors
            .iter()
            .any(|error| error.to_string().contains("mutually exclusive")));
        assert!(errors
            .iter()
            .any(|error| error.to_string().contains("may not reference")));
        assert!(errors
            .iter()
            .any(|error| error.to_string().contains("PATH")));
        assert!(errors
            .iter()
            .any(|error| error.to_string().contains("detached")));
    }

    #[test]
    fn helper_predicates_cover_edge_cases() {
        assert!(valid_dbus_name("org.example.App_1"));
        assert!(!valid_dbus_name(""));
        assert!(!valid_dbus_name("a..b"));
        assert!(!valid_dbus_name("a b"));
        assert!(valid_dbus_path("/a/b_c"));
        assert!(!valid_dbus_path("a"));
        assert!(!valid_dbus_path("/a-b"));
        assert!(valid_dbus_member("Signal_1"));
        assert!(!valid_dbus_member(""));
        assert!(!valid_dbus_member("Signal-1"));
    }
}
