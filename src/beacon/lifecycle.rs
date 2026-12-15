//! Beacon lifecycle states and the shared runtime status registry.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::SystemTime;

use serde::Serialize;

use crate::config::{BeaconDefinition, CompiledConfiguration};
use crate::event::SourceId;

/// Beacon lifecycle state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum LifecycleState {
    /// Disabled by configuration.
    Disabled,
    /// No enabled Receiver requires the source.
    Idle,
    /// Establishing the source connection.
    Starting,
    /// Source is operational.
    Ready,
    /// Source is unavailable or synchronization failed.
    Degraded,
    /// Being replaced or stopped.
    Draining,
    /// Intentionally stopped or retired.
    Stopped,
}

impl LifecycleState {
    /// Return the protocol name.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Disabled => "disabled",
            Self::Idle => "idle",
            Self::Starting => "starting",
            Self::Ready => "ready",
            Self::Degraded => "degraded",
            Self::Draining => "draining",
            Self::Stopped => "stopped",
        }
    }
}

/// One Beacon's visible runtime status.
#[derive(Debug, Clone, Serialize)]
pub struct BeaconStatus {
    /// Configured source name.
    pub name: String,
    /// Description.
    pub description: String,
    /// Beacon type.
    pub beacon_type: String,
    /// Enabled by configuration.
    pub enabled: bool,
    /// Required by at least one enabled Receiver.
    pub referenced: bool,
    /// Lifecycle state.
    pub state: LifecycleState,
    /// Source connection description.
    pub connection: Option<String>,
    /// Last successful synchronization, in Unix milliseconds.
    pub last_synchronization_ms: Option<u64>,
    /// Configuration generation.
    pub generation: u64,
    /// Declared event names.
    pub events: Vec<String>,
    /// Declared state capability.
    pub state_capability: &'static str,
    /// Last degraded reason.
    pub last_error: Option<String>,
}

/// Shared map of Beacon statuses.
#[derive(Debug, Default)]
pub struct StatusRegistry {
    statuses: Mutex<BTreeMap<SourceId, BeaconStatus>>,
}

impl StatusRegistry {
    /// Create an empty registry.
    #[must_use]
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Replace the registered set from a compiled configuration.
    pub fn register(&self, configuration: &CompiledConfiguration) {
        let referenced: std::collections::BTreeSet<SourceId> = configuration
            .receivers
            .values()
            .filter(|receiver| receiver.enabled)
            .map(|receiver| receiver.selector.source.clone())
            .collect();
        let mut statuses = match self.statuses.lock() {
            Ok(statuses) => statuses,
            Err(poisoned) => poisoned.into_inner(),
        };
        let mut next = BTreeMap::new();
        for (name, beacon) in &configuration.beacons {
            let prior = statuses.remove(name);
            let is_referenced = referenced.contains(name);
            let state = if !beacon.enabled {
                LifecycleState::Disabled
            } else if !is_referenced {
                LifecycleState::Idle
            } else if let Some(prior) = &prior {
                prior.state
            } else {
                LifecycleState::Starting
            };
            next.insert(
                name.clone(),
                BeaconStatus {
                    name: beacon.name.to_string(),
                    description: beacon.description.clone(),
                    beacon_type: beacon.beacon_type.clone(),
                    enabled: beacon.enabled,
                    referenced: is_referenced,
                    state,
                    connection: prior.as_ref().and_then(|status| status.connection.clone()),
                    last_synchronization_ms: prior
                        .as_ref()
                        .and_then(|status| status.last_synchronization_ms),
                    generation: beacon.generation,
                    events: beacon
                        .descriptor
                        .events
                        .keys()
                        .map(ToString::to_string)
                        .collect(),
                    state_capability: if beacon.descriptor.state.is_stateful() {
                        "snapshot"
                    } else {
                        "stateless"
                    },
                    last_error: prior.and_then(|status| status.last_error),
                },
            );
        }
        *statuses = next;
    }

    /// Ensure a status exists for one Beacon definition.
    pub fn ensure(&self, beacon: &BeaconDefinition, referenced: bool) {
        let mut statuses = match self.statuses.lock() {
            Ok(statuses) => statuses,
            Err(poisoned) => poisoned.into_inner(),
        };
        if statuses.contains_key(&beacon.name) {
            return;
        }
        statuses.insert(
            beacon.name.clone(),
            BeaconStatus {
                name: beacon.name.to_string(),
                description: beacon.description.clone(),
                beacon_type: beacon.beacon_type.clone(),
                enabled: beacon.enabled,
                referenced,
                state: if !beacon.enabled {
                    LifecycleState::Disabled
                } else if referenced {
                    LifecycleState::Starting
                } else {
                    LifecycleState::Idle
                },
                connection: None,
                last_synchronization_ms: None,
                generation: beacon.generation,
                events: beacon
                    .descriptor
                    .events
                    .keys()
                    .map(ToString::to_string)
                    .collect(),
                state_capability: if beacon.descriptor.state.is_stateful() {
                    "snapshot"
                } else {
                    "stateless"
                },
                last_error: None,
            },
        );
    }

    /// Update one status, ignoring unknown sources.
    pub fn update(&self, source: &SourceId, update: impl FnOnce(&mut BeaconStatus)) {
        let mut statuses = match self.statuses.lock() {
            Ok(statuses) => statuses,
            Err(poisoned) => poisoned.into_inner(),
        };
        if let Some(status) = statuses.get_mut(source) {
            update(status);
        }
    }

    /// Set the lifecycle state.
    pub fn set_state(&self, source: &SourceId, state: LifecycleState) {
        self.update(source, |status| status.state = state);
    }

    /// Set the lifecycle state and connection description.
    pub fn set_connection(
        &self,
        source: &SourceId,
        state: LifecycleState,
        connection: impl Into<String>,
    ) {
        self.update(source, |status| {
            status.state = state;
            status.connection = Some(connection.into());
        });
    }

    /// Record a successful synchronization.
    pub fn mark_synchronized(&self, source: &SourceId, connection: impl Into<String>) {
        self.update(source, |status| {
            status.state = LifecycleState::Ready;
            status.connection = Some(connection.into());
            status.last_synchronization_ms = SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .ok()
                .and_then(|duration| u64::try_from(duration.as_millis()).ok());
            status.last_error = None;
        });
    }

    /// Record a degraded condition.
    pub fn mark_degraded(&self, source: &SourceId, reason: impl Into<String>) {
        self.update(source, |status| {
            status.state = LifecycleState::Degraded;
            status.last_error = Some(reason.into());
        });
    }

    /// Return all statuses ordered by name.
    #[must_use]
    pub fn snapshot(&self) -> Vec<BeaconStatus> {
        let statuses = match self.statuses.lock() {
            Ok(statuses) => statuses,
            Err(poisoned) => poisoned.into_inner(),
        };
        statuses.values().cloned().collect()
    }

    /// Return one status by source name.
    #[must_use]
    pub fn get(&self, name: &str) -> Option<BeaconStatus> {
        let statuses = match self.statuses.lock() {
            Ok(statuses) => statuses,
            Err(poisoned) => poisoned.into_inner(),
        };
        statuses
            .get(&SourceId::new(name.to_string()).ok()?)
            .cloned()
    }

    /// Return aggregate active and degraded counts.
    #[must_use]
    pub fn health_counts(&self) -> (usize, usize, usize) {
        let statuses = match self.statuses.lock() {
            Ok(statuses) => statuses,
            Err(poisoned) => poisoned.into_inner(),
        };
        let ready = statuses
            .values()
            .filter(|status| status.state == LifecycleState::Ready)
            .count();
        let degraded = statuses
            .values()
            .filter(|status| status.state == LifecycleState::Degraded)
            .count();
        (statuses.len(), ready, degraded)
    }
}

/// Return a human-readable connection label for a Beacon definition.
#[must_use]
pub fn connection_label(beacon: &BeaconDefinition) -> String {
    match &beacon.config {
        crate::config::BeaconConfig::Upower => "system bus: org.freedesktop.UPower".to_string(),
        crate::config::BeaconConfig::DbusSignal(source) => format!(
            "{} bus: {} {} {}.{}",
            match source.bus {
                crate::config::BusName::System => "system",
                crate::config::BusName::Session => "session",
            },
            source.service,
            source.path,
            source.interface,
            source.member
        ),
        crate::config::BeaconConfig::Process(producer) => {
            format!("process: {}", producer.command)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ignore_status(_status: &mut BeaconStatus) {}

    fn definition(config: crate::config::BeaconConfig) -> BeaconDefinition {
        BeaconDefinition {
            name: SourceId::new("upower").expect("source"),
            description: String::new(),
            enabled: true,
            beacon_type: "upower".into(),
            descriptor: Arc::new(crate::event::catalogue::upower_descriptor()),
            config,
            generation: 1,
        }
    }

    #[test]
    fn lifecycle_names_and_health_counts_are_stable() {
        assert_eq!(LifecycleState::Disabled.as_str(), "disabled");
        assert_eq!(LifecycleState::Idle.as_str(), "idle");
        assert_eq!(LifecycleState::Starting.as_str(), "starting");
        assert_eq!(LifecycleState::Ready.as_str(), "ready");
        assert_eq!(LifecycleState::Degraded.as_str(), "degraded");
        assert_eq!(LifecycleState::Draining.as_str(), "draining");
        assert_eq!(LifecycleState::Stopped.as_str(), "stopped");

        let registry = StatusRegistry::new();
        let source = SourceId::new("upower").expect("source");
        registry.update(&source, ignore_status);
        assert!(registry.snapshot().is_empty());
        assert_eq!(registry.health_counts(), (0, 0, 0));
        assert!(registry.get("upower").is_none());

        registry.ensure(&definition(crate::config::BeaconConfig::Upower), true);
        registry.update(&source, ignore_status);
        registry.update(&source, |status| status.description.push('!'));
        assert_eq!(
            registry.get("upower").map(|status| status.description),
            Some("!".into())
        );
        registry.set_connection(&source, LifecycleState::Ready, "system bus");
        assert_eq!(registry.health_counts(), (1, 1, 0));
        assert_eq!(
            registry.get("upower").and_then(|status| status.connection),
            Some("system bus".into())
        );
        registry.mark_degraded(&source, "offline");
        assert_eq!(registry.health_counts(), (1, 0, 1));
        registry.mark_synchronized(&source, "system bus");
        assert_eq!(registry.health_counts(), (1, 1, 0));
    }

    #[test]
    fn connection_labels_describe_each_beacon_kind() {
        assert_eq!(
            connection_label(&definition(crate::config::BeaconConfig::Upower)),
            "system bus: org.freedesktop.UPower"
        );
        let signal = crate::config::SignalSource {
            bus: crate::config::BusName::System,
            service: "org.example.Service".into(),
            path: "/org/example/Object".into(),
            interface: "org.example.Interface".into(),
            member: "Changed".into(),
            fields: Vec::new(),
        };
        assert_eq!(
            connection_label(&definition(crate::config::BeaconConfig::DbusSignal(signal))),
            "system bus: org.example.Service /org/example/Object org.example.Interface.Changed"
        );
        let mut session_signal = crate::config::SignalSource {
            bus: crate::config::BusName::Session,
            service: "org.example.Service".into(),
            path: "/org/example/Object".into(),
            interface: "org.example.Interface".into(),
            member: "Changed".into(),
            fields: Vec::new(),
        };
        assert!(
            connection_label(&definition(crate::config::BeaconConfig::DbusSignal(
                session_signal.clone()
            )))
            .starts_with("session bus:")
        );
        session_signal.member = "Other".into();
        assert!(
            connection_label(&definition(crate::config::BeaconConfig::DbusSignal(
                session_signal
            )))
            .ends_with(".Other")
        );
        let process = crate::config::ProcessConfig {
            command: "producer".into(),
            executable: "/usr/bin/producer".into(),
            args: Vec::new(),
            env: Default::default(),
            readiness_timeout_ms: 1000,
            max_line_bytes: 4096,
            max_messages_per_second: 10,
            restart_backoff_ms: 100,
            max_restart_backoff_ms: 1000,
        };
        assert_eq!(
            connection_label(&definition(crate::config::BeaconConfig::Process(process))),
            "process: producer"
        );
    }
}
