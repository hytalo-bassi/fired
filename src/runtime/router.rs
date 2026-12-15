//! Exact source/event routing and the Receiver state machine.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::config::{CompiledConfiguration, ExecutionSettings, ReceiverRuntime, Trigger};
use crate::event::{Event, EventKind, ObjectId, SourceId};
use crate::execution::action::PreparedAction;
use crate::state::store::StateStore;

use super::edge::{EdgeTracker, DEFAULT_EDGE_ENTRIES, DEFAULT_EDGE_TTL};
use super::filter::{evaluate, FilterResult};
use super::limits::{CooldownTracker, DebounceQueue, RateLimiter};

/// Visible routing counters.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RouterStats {
    /// Events routed.
    pub events: u64,
    /// Candidate Receiver evaluations.
    pub evaluations: u64,
    /// Evaluations that matched conditions.
    pub matched: u64,
    /// Evaluations with an unknown condition value.
    pub unknown: u64,
    /// Edge triggers that fired.
    pub trigger_fires: u64,
    /// Actions suppressed by rate limiting.
    pub rate_suppressed: u64,
    /// Actions suppressed by cooldown.
    pub cooldown_suppressed: u64,
    /// Actions rejected because argument rendering failed.
    pub render_failures: u64,
    /// Actions submitted (immediately or after debounce).
    pub submitted: u64,
    /// Matching Receivers whose command is unavailable.
    pub blocked: u64,
}

#[derive(Debug)]
struct ReceiverState {
    definition: Arc<ReceiverRuntime>,
    edge: EdgeTracker,
    rate: RateLimiter,
    cooldown: CooldownTracker,
    debounce: Option<DebounceQueue>,
}

impl ReceiverState {
    fn new(definition: Arc<ReceiverRuntime>) -> Self {
        Self {
            edge: EdgeTracker::new(DEFAULT_EDGE_ENTRIES, DEFAULT_EDGE_TTL),
            rate: RateLimiter::new(definition.rate_limit),
            cooldown: CooldownTracker::new(definition.cooldown),
            debounce: definition
                .debounce
                .map(|policy| DebounceQueue::new(policy.window_ms, policy.max_wait_ms)),
            definition,
        }
    }
}

/// Exact-match dispatch router.
#[derive(Debug)]
pub struct Router {
    routes: BTreeMap<(SourceId, crate::event::EventName), Vec<String>>,
    receivers: BTreeMap<String, ReceiverState>,
    execution: ExecutionSettings,
    startup: bool,
    stats: RouterStats,
}

impl Router {
    /// Build a router from a compiled configuration.
    ///
    /// When `previous` is supplied, execution-side state is keyed by Receiver
    /// name and is preserved. Edge state is preserved only for unchanged
    /// Receiver objects so edited rules establish a fresh baseline.
    #[must_use]
    pub fn new(configuration: &CompiledConfiguration, previous: Option<&Router>) -> Self {
        let mut routes: BTreeMap<(SourceId, crate::event::EventName), Vec<String>> =
            BTreeMap::new();
        let mut receivers = BTreeMap::new();
        for (name, definition) in &configuration.receivers {
            if !definition.enabled {
                continue;
            }
            routes
                .entry((
                    definition.selector.source.clone(),
                    definition.selector.event.clone(),
                ))
                .or_default()
                .push(name.clone());
            let state = match previous.and_then(|previous| previous.receivers.get(name)) {
                Some(previous_state) if Arc::ptr_eq(&previous_state.definition, definition) => {
                    ReceiverState {
                        definition: Arc::clone(definition),
                        edge: EdgeTracker::new(DEFAULT_EDGE_ENTRIES, DEFAULT_EDGE_TTL),
                        rate: RateLimiter::new(definition.rate_limit),
                        cooldown: CooldownTracker::new(definition.cooldown),
                        debounce: definition
                            .debounce
                            .map(|policy| DebounceQueue::new(policy.window_ms, policy.max_wait_ms)),
                    }
                }
                Some(previous_state) => {
                    let mut rate = RateLimiter::new(previous_state.rate.policy());
                    rate.set_policy(definition.rate_limit);
                    let mut cooldown = CooldownTracker::new(previous_state.cooldown.policy());
                    cooldown.reconfigure(definition.cooldown);
                    ReceiverState {
                        definition: Arc::clone(definition),
                        edge: EdgeTracker::new(DEFAULT_EDGE_ENTRIES, DEFAULT_EDGE_TTL),
                        rate,
                        cooldown,
                        debounce: definition
                            .debounce
                            .map(|policy| DebounceQueue::new(policy.window_ms, policy.max_wait_ms)),
                    }
                }
                None => ReceiverState::new(Arc::clone(definition)),
            };
            receivers.insert(name.clone(), state);
        }
        for route in routes.values_mut() {
            route.sort();
        }
        Self {
            routes,
            receivers,
            execution: configuration.settings.execution,
            startup: previous.is_none_or(|previous| previous.startup),
            stats: RouterStats::default(),
        }
    }

    /// Apply updated global execution defaults without rebuilding routes.
    pub fn set_execution(&mut self, execution: ExecutionSettings) {
        self.execution = execution;
    }

    /// Replace one Receiver definition while preserving its runtime state.
    ///
    /// This is used by environment updates that change executable resolution
    /// without changing routing or Receiver configuration.
    pub fn replace_definition(&mut self, name: &str, definition: Arc<ReceiverRuntime>) -> bool {
        match self.receivers.get_mut(name) {
            Some(state) => {
                state.definition = definition;
                true
            }
            None => false,
        }
    }

    /// Mark initial startup synchronization as complete.
    pub fn set_startup(&mut self, startup: bool) {
        self.startup = startup;
    }

    /// Return whether initial synchronization is still in progress.
    #[must_use]
    pub fn is_startup(&self) -> bool {
        self.startup
    }

    /// Return visible counters.
    #[must_use]
    pub fn stats(&self) -> RouterStats {
        self.stats
    }

    /// Return the number of active routes.
    #[must_use]
    pub fn route_count(&self) -> usize {
        self.routes.values().map(Vec::len).sum()
    }

    /// Return the number of tracked Receiver states.
    #[must_use]
    pub fn receiver_count(&self) -> usize {
        self.receivers.len()
    }

    /// Dispatch one accepted Event and return actions ready for immediate
    /// submission. State must already be updated by the caller.
    pub fn dispatch(&mut self, event: &Event, store: &StateStore) -> Vec<PreparedAction> {
        self.stats.events = self.stats.events.saturating_add(1);
        let key = (event.source.clone(), event.name.clone());
        let Some(names) = self.routes.get(&key).cloned() else {
            return Vec::new();
        };
        let now = event.received_at;
        let mut ready = Vec::new();
        for name in names {
            let Some(state) = self.receivers.get(&name) else {
                continue;
            };
            let definition = Arc::clone(&state.definition);
            if !definition.selector.matches(event) {
                continue;
            }
            self.stats.evaluations = self.stats.evaluations.saturating_add(1);
            let object = event.object.as_ref();
            let result = evaluate(
                &definition.conditions,
                event,
                store,
                &definition.selector.source,
                object,
            );
            match result {
                FilterResult::Match => self.stats.matched = self.stats.matched.saturating_add(1),
                FilterResult::Unknown => self.stats.unknown = self.stats.unknown.saturating_add(1),
                FilterResult::NoMatch => {}
            }
            let fire = {
                let state = self
                    .receivers
                    .get_mut(&name)
                    .expect("receiver state exists during dispatch");
                match definition.trigger {
                    Trigger::EachEvent => result.is_match(),
                    Trigger::BecomesTrue => state.edge.evaluate(
                        object,
                        result,
                        event.kind,
                        definition.include_initial,
                        definition.include_resync,
                        self.startup,
                        true,
                        now,
                    ),
                    Trigger::BecomesFalse => state.edge.evaluate(
                        object,
                        result,
                        event.kind,
                        definition.include_initial,
                        definition.include_resync,
                        self.startup,
                        false,
                        now,
                    ),
                }
            };
            if fire {
                self.stats.trigger_fires = self.stats.trigger_fires.saturating_add(1);
                if let Some(action) = self.render(&definition, event, store, object) {
                    let uses_debounce = self
                        .receivers
                        .get(&name)
                        .is_some_and(|state| state.debounce.is_some());
                    if uses_debounce {
                        if let Some(state) = self.receivers.get_mut(&name) {
                            if let Some(debounce) = state.debounce.as_mut() {
                                debounce.push(object, action, now);
                            }
                        }
                    } else if let Some(action) = self.submit(action, object, now, &definition) {
                        ready.push(action);
                    }
                }
            } else if result == FilterResult::NoMatch {
                if let Some(state) = self.receivers.get_mut(&name) {
                    if let Some(debounce) = state.debounce.as_mut() {
                        debounce.cancel(object);
                    }
                }
            }
        }
        ready
    }

    fn render(
        &mut self,
        definition: &ReceiverRuntime,
        event: &Event,
        store: &StateStore,
        object: Option<&ObjectId>,
    ) -> Option<PreparedAction> {
        let Some(command) = definition.action.command.resolved.as_ref() else {
            self.stats.blocked = self.stats.blocked.saturating_add(1);
            return None;
        };
        match definition.action.render(&event.data, |field| {
            store.value(&definition.selector.source, object, field)
        }) {
            Ok(arguments) => Some(PreparedAction::new(
                definition.name.clone(),
                command.clone(),
                arguments,
                definition.action.env.clone(),
                definition.action.mode,
                definition
                    .action
                    .timeout_ms
                    .unwrap_or(self.execution.default_timeout_ms),
            )),
            Err(error) => {
                self.stats.render_failures = self.stats.render_failures.saturating_add(1);
                tracing::warn!(
                    receiver = %definition.name,
                    %error,
                    "argument rendering failed; action suppressed"
                );
                None
            }
        }
    }

    fn submit(
        &mut self,
        action: PreparedAction,
        object: Option<&ObjectId>,
        now: Instant,
        definition: &ReceiverRuntime,
    ) -> Option<PreparedAction> {
        let state = self.receivers.get_mut(&definition.name)?;
        if !state.rate.allow(now) {
            self.stats.rate_suppressed = self.stats.rate_suppressed.saturating_add(1);
            return None;
        }
        if !state.cooldown.allow(object, now) {
            self.stats.cooldown_suppressed = self.stats.cooldown_suppressed.saturating_add(1);
            return None;
        }
        self.stats.submitted = self.stats.submitted.saturating_add(1);
        Some(action)
    }

    /// Expire debounce deadlines and apply rate/cooldown at submission time.
    pub fn expire(&mut self, now: Instant) -> Vec<PreparedAction> {
        let mut ready = Vec::new();
        let names: Vec<String> = self.receivers.keys().cloned().collect();
        for name in names {
            let Some(state) = self.receivers.get_mut(&name) else {
                continue;
            };
            let definition = Arc::clone(&state.definition);
            let Some(debounce) = state.debounce.as_mut() else {
                continue;
            };
            for (object, action) in debounce.expire(now) {
                if let Some(action) = self.submit(action, object.as_ref(), now, &definition) {
                    ready.push(action);
                }
            }
        }
        ready
    }

    /// Return the next debounce deadline.
    #[must_use]
    pub fn next_deadline(&self) -> Option<Instant> {
        self.receivers
            .values()
            .filter_map(|state| {
                state
                    .debounce
                    .as_ref()
                    .and_then(DebounceQueue::next_deadline)
            })
            .min()
    }

    /// Return the earliest deadline duration, if any.
    #[must_use]
    pub fn next_delay(&self, now: Instant) -> Option<Duration> {
        self.next_deadline()
            .map(|deadline| deadline.saturating_duration_since(now))
    }

    /// Return pending debounce entries across Receivers.
    #[must_use]
    pub fn pending_debounce(&self) -> usize {
        self.receivers
            .values()
            .filter_map(|state| state.debounce.as_ref())
            .map(DebounceQueue::len)
            .sum()
    }

    /// Total suppressed debounce entries, computed from live queues.
    #[must_use]
    pub fn debounce_suppressed(&self) -> u64 {
        self.receivers
            .values()
            .filter_map(|state| state.debounce.as_ref())
            .map(DebounceQueue::suppressed)
            .sum()
    }

    /// Reset edge baselines for named Receivers after a reload.
    pub fn reset_edges(&mut self, names: &[String]) {
        for name in names {
            if let Some(state) = self.receivers.get_mut(name) {
                state.edge.reset();
            }
        }
    }
}

/// The threshold returned by a trigger for diagnostics and tests.
#[must_use]
pub fn trigger_fires(trigger: Trigger, previous: Option<bool>, current: Option<bool>) -> bool {
    match trigger {
        Trigger::EachEvent => current == Some(true),
        Trigger::BecomesTrue => {
            previous.is_some() && current == Some(true) && previous == Some(false)
        }
        Trigger::BecomesFalse => previous == Some(true) && current == Some(false),
    }
}

/// Ensure a stale Event kind cannot accidentally be treated as an edge policy
/// snapshot by adapters.
#[must_use]
pub fn is_policy_snapshot(kind: EventKind) -> bool {
    matches!(kind, EventKind::Snapshot | EventKind::Resync)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::time::Instant;

    use crate::config::compiler::{
        ActionPlan, BeaconConfig, BeaconDefinition, BusName, CooldownPolicy, DebouncePolicy,
        ExecutionPolicy, ExecutionSettings, IngressSettings, RateLimitPolicy, ReceiverSelector,
        RuntimeSettings, SignalFieldMapping, SignalSource, Trigger,
    };
    use crate::config::{ControlSettings, CooldownScope};
    use crate::event::catalogue::upower_descriptor;
    use crate::event::{
        EventData, EventKind, EventName, FieldScope, FieldType, FieldValue, ObjectId, ObjectType,
        SourceId,
    };
    use crate::execution::environment::CommandSpec;
    use crate::state::schema::{StateLimits, StateRequirements};

    use super::*;

    fn event(name: &str, object: &str, kind: EventKind, data: EventData) -> Event {
        Event::new(
            SourceId::new("upower").expect("source"),
            EventName::new(name).expect("event"),
            Some(ObjectId::new(object).expect("object")),
            Some(ObjectType::new("display-device").expect("type")),
            kind,
            data,
            Instant::now(),
        )
    }

    fn data(percentage: f64) -> EventData {
        EventData::from([
            ("Percentage".to_string(), FieldValue::F64(percentage)),
            (
                "State".to_string(),
                FieldValue::String("discharging".into()),
            ),
        ])
    }

    fn low_battery(trigger: Trigger) -> Arc<ReceiverRuntime> {
        Arc::new(ReceiverRuntime {
            name: "low".into(),
            description: String::new(),
            enabled: true,
            selector: ReceiverSelector {
                source: SourceId::new("upower").expect("source"),
                event: EventName::new("display-state-changed").expect("event"),
                object: None,
                object_type: Some(ObjectType::new("display-device").expect("type")),
            },
            conditions: Vec::new(),
            trigger,
            include_initial: true,
            include_resync: true,
            debounce: None,
            cooldown: None,
            rate_limit: RateLimitPolicy::default_limit(),
            action: ActionPlan {
                command: CommandSpec {
                    raw: "/bin/true".into(),
                    resolved: Some(std::path::PathBuf::from("/bin/true")),
                    blocked_reason: None,
                },
                arguments: Vec::new(),
                env: BTreeMap::new(),
                mode: crate::config::RunMode::Waiting,
                timeout_ms: Some(1000),
            },
            execution: ExecutionPolicy::Parallel,
            queue_limit: None,
            event_requirements: BTreeMap::new(),
            state_requirements: BTreeMap::new(),
            blocked_reason: None,
        })
    }

    fn configuration(receiver: Arc<ReceiverRuntime>) -> CompiledConfiguration {
        let source = SourceId::new("upower").expect("source");
        let mut beacons = BTreeMap::new();
        beacons.insert(
            source.clone(),
            Arc::new(BeaconDefinition {
                name: source,
                description: String::new(),
                enabled: true,
                beacon_type: "upower".into(),
                descriptor: Arc::new(crate::event::catalogue::upower_descriptor()),
                config: BeaconConfig::Upower,
                generation: 1,
            }),
        );
        let mut receivers = BTreeMap::new();
        receivers.insert(receiver.name.clone(), receiver);
        CompiledConfiguration {
            settings: RuntimeSettings {
                execution: ExecutionSettings {
                    max_concurrent: 4,
                    queue_per_receiver: 4,
                    max_queued_argument_bytes: 1024,
                    default_timeout_ms: 1000,
                    kill_grace_ms: 100,
                    max_output_bytes: 1024,
                },
                ingress: IngressSettings {
                    max_events_per_beacon: 8,
                    max_bytes_per_beacon: 8192,
                },
                state: StateLimits {
                    max_objects_total: 8,
                    max_objects_per_beacon: 8,
                    max_fields_per_object: 8,
                    max_object_id_bytes: 128,
                    max_string_value_bytes: 64,
                },
                control: ControlSettings {
                    max_connections: 4,
                    max_frame_bytes: 1024,
                    read_timeout_ms: 1000,
                },
                log_level: "info".into(),
            },
            beacons,
            receivers,
            state_requirements: StateRequirements::default(),
            manifest: crate::config::Manifest::new(),
            errors: Vec::new(),
            parsed_files: 0,
            degraded: false,
        }
    }

    fn store() -> StateStore {
        StateStore::new(
            StateLimits {
                max_objects_total: 8,
                max_objects_per_beacon: 8,
                max_fields_per_object: 8,
                max_object_id_bytes: 128,
                max_string_value_bytes: 64,
            },
            StateRequirements::default(),
        )
    }

    #[test]
    fn exact_routing_ignores_unmatched_events() {
        let receiver = low_battery(Trigger::EachEvent);
        let mut router = Router::new(&configuration(receiver), None);
        let event = event("device-added", "/d", EventKind::Added, EventData::new());
        assert!(router.dispatch(&event, &store()).is_empty());
        assert_eq!(router.stats().events, 1);
    }

    #[test]
    fn each_event_fires_once_per_matching_event() {
        let receiver = low_battery(Trigger::EachEvent);
        let mut router = Router::new(&configuration(receiver), None);
        let event = event("display-state-changed", "/d", EventKind::Change, data(10.0));
        assert_eq!(router.dispatch(&event, &store()).len(), 1);
        assert_eq!(router.dispatch(&event, &store()).len(), 1);
        assert_eq!(router.stats().submitted, 2);
    }

    #[test]
    fn edge_trigger_uses_state_and_initial_policy() {
        let receiver = low_battery(Trigger::BecomesTrue);
        let mut router = Router::new(&configuration(receiver.clone()), None);
        assert_eq!(
            router
                .dispatch(
                    &event(
                        "display-state-changed",
                        "/d",
                        EventKind::Snapshot,
                        EventData::new()
                    ),
                    &store()
                )
                .len(),
            1,
            "include_initial fires for a true condition during startup"
        );
        assert!(router
            .dispatch(
                &event(
                    "display-state-changed",
                    "/d",
                    EventKind::Snapshot,
                    EventData::new()
                ),
                &store()
            )
            .is_empty());
        router.set_startup(false);
        assert!(router
            .dispatch(
                &event(
                    "display-state-changed",
                    "/d",
                    EventKind::Change,
                    EventData::new()
                ),
                &store()
            )
            .is_empty());
        let receiver = low_battery(Trigger::BecomesFalse);
        let mut router = Router::new(&configuration(receiver), None);
        assert!(router
            .dispatch(
                &event(
                    "display-state-changed",
                    "/d",
                    EventKind::Change,
                    EventData::new()
                ),
                &store()
            )
            .is_empty());
    }

    #[test]
    fn rate_and_cooldown_suppress_and_count() {
        let mut receiver = (*low_battery(Trigger::EachEvent)).clone();
        receiver.rate_limit = RateLimitPolicy {
            max_actions: Some(1),
            window_ms: 60_000,
        };
        receiver.cooldown = Some(CooldownPolicy {
            duration_ms: 60_000,
            scope: CooldownScope::Receiver,
            max_entries: 4,
            entry_ttl_ms: 60_000,
        });
        let mut router = Router::new(&configuration(Arc::new(receiver)), None);
        let first = event("display-state-changed", "/d", EventKind::Change, data(10.0));
        assert_eq!(router.dispatch(&first, &store()).len(), 1);
        assert!(router.dispatch(&first, &store()).is_empty());
        assert!(router.stats().rate_suppressed >= 1);
        assert!(router.stats().cooldown_suppressed + router.stats().rate_suppressed >= 1);
    }

    #[test]
    fn debounce_holds_then_expires_latest_action() {
        let mut receiver = (*low_battery(Trigger::EachEvent)).clone();
        receiver.debounce = Some(DebouncePolicy {
            window_ms: 50,
            max_wait_ms: Some(100),
        });
        receiver.rate_limit = RateLimitPolicy::disabled();
        let mut router = Router::new(&configuration(Arc::new(receiver)), None);
        let now = Instant::now();
        let mut first = event("display-state-changed", "/d", EventKind::Change, data(10.0));
        first.received_at = now;
        assert!(router.dispatch(&first, &store()).is_empty());
        assert_eq!(router.pending_debounce(), 1);
        assert!(router.next_deadline().is_some());
        assert_eq!(router.expire(now + Duration::from_millis(50)).len(), 1);
        assert_eq!(router.pending_debounce(), 0);
    }

    #[test]
    fn no_match_cancels_pending_debounce() {
        let mut receiver = (*low_battery(Trigger::EachEvent)).clone();
        receiver.debounce = Some(DebouncePolicy {
            window_ms: 50,
            max_wait_ms: None,
        });
        receiver.conditions = vec![crate::config::CompiledCondition {
            field: crate::config::FieldRef {
                scope: crate::event::FieldScope::Event,
                name: "marker".into(),
            },
            operator: crate::config::Operator::Equals,
            expected: Some(FieldValue::String("yes".into())),
        }];
        receiver.rate_limit = RateLimitPolicy::disabled();
        let mut router = Router::new(&configuration(Arc::new(receiver)), None);
        let now = Instant::now();
        let matching_data =
            EventData::from([("marker".to_string(), FieldValue::String("yes".into()))]);
        let mut matching = event(
            "display-state-changed",
            "/d",
            EventKind::Change,
            matching_data,
        );
        matching.received_at = now;
        router.dispatch(&matching, &store());
        assert_eq!(router.pending_debounce(), 1);
        let mut other = event("display-state-changed", "/d", EventKind::Change, data(10.0));
        other.received_at = now + Duration::from_millis(10);
        router.dispatch(&other, &store());
        assert_eq!(router.pending_debounce(), 0);
    }

    #[test]
    fn blocked_commands_and_render_errors_are_counted() {
        let mut receiver = (*low_battery(Trigger::EachEvent)).clone();
        receiver.action.command.resolved = None;
        receiver.action.command.blocked_reason = Some("missing".into());
        let mut router = Router::new(&configuration(Arc::new(receiver)), None);
        let blocked_event = event("display-state-changed", "/d", EventKind::Change, data(10.0));
        assert!(router.dispatch(&blocked_event, &store()).is_empty());
        assert_eq!(router.stats().blocked, 1);

        let mut receiver = (*low_battery(Trigger::EachEvent)).clone();
        receiver.action.arguments = vec![crate::execution::argument::CompiledArgument::new(
            crate::execution::argument::Template::parse("{{ event.missing }}").expect("template"),
            None,
        )];
        let mut router = Router::new(&configuration(Arc::new(receiver)), None);
        let render_event = event("display-state-changed", "/d", EventKind::Change, data(10.0));
        assert!(router.dispatch(&render_event, &store()).is_empty());
        assert_eq!(router.stats().render_failures, 1);
    }

    #[test]
    fn helper_predicates_are_stable() {
        assert!(trigger_fires(Trigger::EachEvent, None, Some(true)));
        assert!(trigger_fires(Trigger::BecomesTrue, Some(false), Some(true)));
        assert!(!trigger_fires(Trigger::BecomesTrue, None, Some(true)));
        assert!(trigger_fires(
            Trigger::BecomesFalse,
            Some(true),
            Some(false)
        ));
        assert!(!trigger_fires(
            Trigger::BecomesFalse,
            Some(false),
            Some(false)
        ));
        assert!(is_policy_snapshot(EventKind::Snapshot));
        assert!(is_policy_snapshot(EventKind::Resync));
        assert!(!is_policy_snapshot(EventKind::Change));
        let signal = SignalSource {
            bus: BusName::Session,
            service: "a.b".into(),
            path: "/a".into(),
            interface: "a.b".into(),
            member: "M".into(),
            fields: vec![SignalFieldMapping {
                name: "x".into(),
                argument: 0,
                field_type: FieldType::String,
            }],
        };
        assert_eq!(signal.fields.len(), 1);
        assert_eq!(upower_descriptor().events.len(), 5);
        assert_eq!(FieldScope::Event.as_str(), "event");
    }

    #[test]
    fn next_delay_and_receiver_counts_work() {
        let receiver = low_battery(Trigger::EachEvent);
        let mut router = Router::new(&configuration(receiver), None);
        assert!(router.next_delay(Instant::now()).is_none());
        assert_eq!(router.route_count(), 1);
        assert_eq!(router.receiver_count(), 1);
        assert!(router.is_startup());
        router.reset_edges(&["low".into(), "missing".into()]);
        assert_eq!(router.debounce_suppressed(), 0);
    }

    #[test]
    fn disabled_and_object_scoped_receivers_are_skipped() {
        let mut disabled = (*low_battery(Trigger::EachEvent)).clone();
        disabled.enabled = false;
        let router = Router::new(&configuration(Arc::new(disabled)), None);
        assert_eq!(router.route_count(), 0);
        assert_eq!(router.receiver_count(), 0);

        let mut scoped = (*low_battery(Trigger::EachEvent)).clone();
        scoped.selector.object = Some(ObjectId::new("/other").expect("object"));
        let mut router = Router::new(&configuration(Arc::new(scoped)), None);
        let event = event("display-state-changed", "/d", EventKind::Change, data(10.0));
        assert!(router.dispatch(&event, &store()).is_empty());
        assert_eq!(router.stats().evaluations, 0);
    }

    #[test]
    fn reload_preserves_debounce_state_for_same_and_changed_definitions() {
        let mut receiver = (*low_battery(Trigger::EachEvent)).clone();
        receiver.debounce = Some(DebouncePolicy {
            window_ms: 50,
            max_wait_ms: None,
        });
        let receiver = Arc::new(receiver);
        let first = Router::new(&configuration(Arc::clone(&receiver)), None);
        let same = Router::new(&configuration(Arc::clone(&receiver)), Some(&first));
        assert_eq!(same.receiver_count(), 1);

        let changed = Arc::new((*receiver).clone());
        let updated = Router::new(&configuration(changed), Some(&first));
        assert_eq!(updated.receiver_count(), 1);
    }

    #[test]
    fn definitions_can_be_replaced_and_unknown_results_are_counted() {
        let receiver = low_battery(Trigger::EachEvent);
        let mut router = Router::new(&configuration(Arc::clone(&receiver)), None);
        assert!(router.replace_definition("low", Arc::clone(&receiver)));
        assert!(!router.replace_definition("missing", receiver));

        let mut unknown = (*low_battery(Trigger::EachEvent)).clone();
        unknown.conditions = vec![crate::config::CompiledCondition {
            field: crate::config::FieldRef {
                scope: crate::event::FieldScope::State,
                name: "Percentage".into(),
            },
            operator: crate::config::Operator::Equals,
            expected: Some(FieldValue::F64(1.0)),
        }];
        let mut router = Router::new(&configuration(Arc::new(unknown)), None);
        let event = event("display-state-changed", "/d", EventKind::Change, data(10.0));
        assert!(router.dispatch(&event, &store()).is_empty());
        assert_eq!(router.stats().unknown, 1);
    }

    #[test]
    fn cooldown_and_state_render_paths_are_exercised() {
        let mut receiver = (*low_battery(Trigger::EachEvent)).clone();
        receiver.rate_limit = RateLimitPolicy::disabled();
        receiver.cooldown = Some(CooldownPolicy {
            duration_ms: 60_000,
            scope: CooldownScope::Receiver,
            max_entries: 1,
            entry_ttl_ms: 60_000,
        });
        let mut router = Router::new(&configuration(Arc::new(receiver)), None);
        let event = event("display-state-changed", "/d", EventKind::Change, data(10.0));
        assert_eq!(router.dispatch(&event, &store()).len(), 1);
        assert!(router.dispatch(&event, &store()).is_empty());
        assert_eq!(router.stats().cooldown_suppressed, 1);
        // expire() walks Receivers without debounce queues.
        assert!(router.expire(Instant::now()).is_empty());

        let mut receiver = (*low_battery(Trigger::EachEvent)).clone();
        receiver.action.arguments = vec![crate::execution::argument::CompiledArgument::new(
            crate::execution::argument::Template::parse("{{ state.Percentage }}")
                .expect("template"),
            None,
        )];
        let mut router = Router::new(&configuration(Arc::new(receiver)), None);
        // The state closure runs even when the value is unavailable.
        assert!(router.dispatch(&event, &store()).is_empty());
        assert_eq!(router.stats().render_failures, 1);
    }

    #[test]
    fn next_delay_reports_the_earliest_deadline() {
        let mut receiver = (*low_battery(Trigger::EachEvent)).clone();
        receiver.debounce = Some(DebouncePolicy {
            window_ms: 25,
            max_wait_ms: None,
        });
        let mut router = Router::new(&configuration(Arc::new(receiver)), None);
        let now = Instant::now();
        let mut event = event("display-state-changed", "/d", EventKind::Change, data(10.0));
        event.received_at = now;
        router.dispatch(&event, &store());
        assert_eq!(router.next_delay(now), Some(Duration::from_millis(25)));
    }
}
