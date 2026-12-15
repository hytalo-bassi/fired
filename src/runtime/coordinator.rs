//! Serialized runtime coordinator.
//!
//! The coordinator owns the active compiled configuration, the router, the
//! selective StateStore, Beacon adapter tasks, and the execution supervisor
//! handle. Events, source lifecycle notices, reloads, and control requests are
//! processed by one serialized state transition loop.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde::Deserialize;
use tokio::sync::mpsc;

use crate::beacon::lifecycle::{LifecycleState, StatusRegistry};
use crate::beacon::{dbus_signal, process, upower};
use crate::config::compiler::{
    compile_candidate, BeaconConfig, BeaconDefinition, CompiledConfiguration, ExecutionPolicy,
    Operator, Trigger,
};
use crate::config::fingerprint::{ConfigKey, ConfigKind, Manifest};
use crate::config::loader::load_raw;
use crate::config::{ReceiverRuntime, RuntimeSettings};
use crate::control::protocol::{ControlResponse, PendingRequest};
use crate::event::{
    Event, EventEnvelope, EventKind, EventName, FieldScope, FieldValue, ObjectId, ObjectType,
    SourceId,
};
use crate::execution::action::PreparedAction;
use crate::execution::argument::{CompiledArgument, TemplatePart};
use crate::execution::environment::{resolve_command, SessionEnvironment};
use crate::execution::supervisor::{ExecutionSupervisor, Submission};
use crate::runtime::ingress::{Ingress, IngressHandle, SourceNotice};
use crate::runtime::router::Router;
use crate::state::store::StateStore;

const RELOAD_IN_PROGRESS: &str = "reload already in progress";

/// Why the coordinator loop stopped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExitReason {
    /// A control client requested shutdown.
    ControlRequest,
    /// Every source notification sender disappeared.
    IngressClosed,
    /// The control request channel disappeared.
    ControlClosed,
}

/// Settings needed to construct a coordinator.
#[derive(Debug)]
pub struct CoordinatorParts {
    /// Active compiled configuration.
    pub configuration: CompiledConfiguration,
    /// Runtime settings snapshot.
    pub settings: RuntimeSettings,
    /// Configuration directory used by reload.
    pub config_directory: PathBuf,
    /// Imported session environment.
    pub environment: SessionEnvironment,
    /// Ingress receiver and handle.
    pub ingress: Ingress,
    /// Cloneable ingress handle for adapters and manual injection.
    pub ingress_handle: IngressHandle,
    /// Execution supervisor.
    pub supervisor: ExecutionSupervisor,
    /// Shared Beacon status registry.
    pub statuses: Arc<StatusRegistry>,
    /// Control requests.
    pub control: mpsc::Receiver<PendingRequest>,
}

struct BeaconTask {
    definition: Arc<BeaconDefinition>,
    shutdown: mpsc::Sender<()>,
    handle: tokio::task::JoinHandle<()>,
}

/// Change counts for reload reporting.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize)]
pub struct ChangeCounts {
    /// Unchanged entries.
    pub unchanged: usize,
    /// Added entries.
    pub added: usize,
    /// Changed entries.
    pub changed: usize,
    /// Removed entries.
    pub removed: usize,
}

/// One reload report.
#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct ReloadReport {
    /// Beacons.
    pub beacons: ChangeCounts,
    /// Receivers.
    pub receivers: ChangeCounts,
    /// Runtime objects reused.
    pub reused: usize,
    /// Runtime objects created or replaced.
    pub created: usize,
    /// Runtime objects retired or replaced.
    pub retired: usize,
    /// State fields retained.
    pub retained_fields: usize,
    /// State fields added.
    pub added_fields: usize,
    /// State fields removed.
    pub removed_fields: usize,
    /// Whether the dispatch router was rebuilt.
    pub router_rebuilt: bool,
    /// Elapsed reload time.
    pub duration_ms: u64,
}

/// Serialized runtime coordinator.
pub struct Coordinator {
    configuration: CompiledConfiguration,
    settings: RuntimeSettings,
    config_directory: PathBuf,
    environment: SessionEnvironment,
    router: Router,
    store: StateStore,
    supervisor: ExecutionSupervisor,
    statuses: Arc<StatusRegistry>,
    ingress: Ingress,
    ingress_handle: IngressHandle,
    control: mpsc::Receiver<PendingRequest>,
    tasks: BTreeMap<SourceId, BeaconTask>,
    started_at: Instant,
    started_at_ms: u64,
    revision: u64,
    last_reload: Option<ReloadReport>,
    rejected_generations: u64,
    manual_events: u64,
    shutdown_requested: bool,
    reloading: bool,
}

impl Coordinator {
    /// Build a coordinator and start adapters for all enabled, referenced
    /// Beacons.
    #[must_use]
    pub fn new(parts: CoordinatorParts) -> Self {
        let CoordinatorParts {
            configuration,
            settings,
            config_directory,
            environment,
            ingress,
            ingress_handle,
            supervisor,
            statuses,
            control,
        } = parts;
        let router = Router::new(&configuration, None);
        let store = StateStore::new(settings.state, configuration.state_requirements.clone());
        statuses.register(&configuration);
        let started_at = Instant::now();
        let started_at_ms = unix_millis();
        let mut coordinator = Self {
            configuration,
            settings,
            config_directory,
            environment,
            router,
            store,
            supervisor,
            statuses,
            ingress,
            ingress_handle,
            control,
            tasks: BTreeMap::new(),
            started_at,
            started_at_ms,
            revision: 1,
            last_reload: None,
            rejected_generations: 0,
            manual_events: 0,
            shutdown_requested: false,
            reloading: false,
        };
        coordinator.reconcile_tasks(&BTreeSet::new());
        coordinator.finish_startup_if_ready();
        coordinator
    }

    /// Run until shutdown is requested or the runtime channels close.
    pub async fn run(&mut self) -> ExitReason {
        loop {
            let deadline = self.router.next_deadline();
            tokio::select! {
                biased;
                request = self.control.recv() => {
                    match request {
                        Some(request) => self.handle_control(request),
                        None => return ExitReason::ControlClosed,
                    }
                }
                notice = self.ingress.recv() => {
                    match notice {
                        Some(notice) => self.handle_notice(notice),
                        None => return ExitReason::IngressClosed,
                    }
                }
                () = sleep_until(deadline) => {
                    let ready = self.router.expire(Instant::now());
                    self.submit_actions(ready);
                }
            }
            self.finish_startup_if_ready();
            if self.shutdown_requested {
                return ExitReason::ControlRequest;
            }
        }
    }

    /// Stop adapters and executions within bounded deadlines.
    pub async fn shutdown(&mut self) {
        let tasks = std::mem::take(&mut self.tasks);
        let mut handles = Vec::with_capacity(tasks.len());
        for (_, task) in tasks {
            let _ = task.shutdown.send(()).await;
            handles.push(task.handle);
        }
        if !handles.is_empty() {
            let waits =
                futures_util::future::join_all(handles.into_iter().map(|mut handle| async move {
                    let _ = tokio::time::timeout(Duration::from_secs(2), &mut handle).await;
                    handle.abort();
                }));
            if tokio::time::timeout(Duration::from_secs(3), waits)
                .await
                .is_err()
            {
                tracing::warn!("source tasks did not stop within the deadline");
            }
        }
        self.supervisor.shutdown().await;
        tracing::info!("fired runtime stopped");
    }

    fn finish_startup_if_ready(&mut self) {
        if !self.router.is_startup() {
            return;
        }
        let stateful_pending = self.configuration.beacons.values().any(|beacon| {
            beacon.enabled
                && beacon.descriptor.state.is_stateful()
                && self
                    .configuration
                    .receivers
                    .values()
                    .any(|receiver| receiver.enabled && receiver.selector.source == beacon.name)
                && self
                    .statuses
                    .get(beacon.name.as_str())
                    .is_none_or(|status| status.state != LifecycleState::Ready)
        });
        if !stateful_pending {
            self.router.set_startup(false);
        }
    }

    fn handle_notice(&mut self, notice: SourceNotice) {
        match notice {
            SourceNotice::Event(envelope) => {
                let source = envelope.event.source.clone();
                let bytes = envelope.bytes;
                self.ingress.release(&source, bytes);
                self.dispatch_envelope(envelope, true);
            }
            SourceNotice::Stale { source, generation } => {
                if self.generation_matches(&source, generation) {
                    self.store.mark_source_stale(&source);
                    tracing::warn!(
                        source = %source,
                        "retained state was marked stale"
                    );
                }
            }
            SourceNotice::Synchronized {
                source,
                generation,
                observed,
            } => {
                if self.generation_matches(&source, generation) {
                    self.store.complete_resync(&source, &observed);
                }
            }
        }
    }

    fn generation_matches(&self, source: &SourceId, generation: u64) -> bool {
        self.configuration
            .beacons
            .get(source)
            .is_some_and(|beacon| beacon.generation == generation)
    }

    fn dispatch_envelope(&mut self, envelope: EventEnvelope, update_state: bool) -> usize {
        let source = envelope.event.source.clone();
        let Some(beacon) = self.configuration.beacons.get(&source) else {
            self.rejected_generations = self.rejected_generations.saturating_add(1);
            return 0;
        };
        if !beacon.enabled || beacon.generation != envelope.generation {
            self.rejected_generations = self.rejected_generations.saturating_add(1);
            tracing::warn!(
                source = %source,
                generation = envelope.generation,
                active = beacon.generation,
                "rejected an Event from a retired or disabled source generation"
            );
            return 0;
        }
        if update_state {
            let _ = self.store.apply_event(&envelope.event, true);
        }
        if !envelope.invalidated.is_empty() {
            if let Some(object) = envelope.event.object.as_ref() {
                self.store
                    .invalidate_fields(&source, object, &envelope.invalidated);
            }
        }
        let ready = self.router.dispatch(&envelope.event, &self.store);
        self.submit_actions(ready)
    }

    fn submit_actions(&mut self, actions: Vec<PreparedAction>) -> usize {
        let mut accepted = 0;
        for action in actions {
            let definition = self.configuration.receivers.get(&action.receiver);
            let serial = definition
                .is_some_and(|definition| definition.execution == ExecutionPolicy::Serial);
            let queue_limit = definition.and_then(|definition| definition.queue_limit);
            let submission = Submission {
                action,
                serial,
                queue_limit,
            };
            if self.supervisor.try_submit(submission) {
                accepted += 1;
            }
        }
        accepted
    }

    fn handle_control(&mut self, pending: PendingRequest) {
        let PendingRequest { request, reply } = pending;
        let response = match request.method.as_str() {
            "status" => ControlResponse::success(request.id, self.status_json()),
            "ping" => ControlResponse::success(
                request.id,
                serde_json::json!({"version": crate::VERSION, "pid": std::process::id()}),
            ),
            "beacons" => {
                let name = request
                    .params
                    .get("name")
                    .and_then(serde_json::Value::as_str);
                let statuses: Vec<_> = self
                    .statuses
                    .snapshot()
                    .into_iter()
                    .filter(|status| name.is_none_or(|name| status.name == name))
                    .collect();
                if name.is_some() && statuses.is_empty() {
                    ControlResponse::failure(request.id, "not_found", "Beacon not found")
                } else {
                    ControlResponse::success(
                        request.id,
                        serde_json::to_value(statuses).unwrap_or(serde_json::Value::Null),
                    )
                }
            }
            "receivers" => self.receivers_response(&request),
            "sources" => {
                let sources: Vec<_> = self
                    .configuration
                    .beacons
                    .values()
                    .map(|beacon| {
                        serde_json::json!({
                            "name": beacon.name.as_str(),
                            "type": beacon.beacon_type,
                            "enabled": beacon.enabled,
                            "events": beacon.descriptor.events.keys().map(ToString::to_string).collect::<Vec<_>>(),
                        })
                    })
                    .collect();
                ControlResponse::success(request.id, serde_json::json!({"sources": sources}))
            }
            "beacon-types" => {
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
                ControlResponse::success(request.id, serde_json::json!({"beacon_types": types}))
            }
            "validate" => self.validate_response(request.id),
            "session-env" => self.session_env_response(request.id),
            "reload" => match self.reload() {
                Ok(report) => ControlResponse::success(
                    request.id,
                    serde_json::to_value(report).unwrap_or(serde_json::Value::Null),
                ),
                Err(errors) => {
                    ControlResponse::failure(request.id, "reload_failed", errors.join("; "))
                }
            },
            "emit" => self.emit_response(request.id, request.params),
            "shutdown" => {
                self.shutdown_requested = true;
                ControlResponse::success(request.id, serde_json::json!({"draining": true}))
            }
            other => ControlResponse::failure(
                request.id,
                "unsupported_method",
                format!("unsupported control method `{other}`"),
            ),
        };
        let _ = reply.send(response);
    }

    fn receivers_response(
        &self,
        request: &crate::control::protocol::ControlRequest,
    ) -> ControlResponse {
        let name = request
            .params
            .get("name")
            .and_then(serde_json::Value::as_str);
        let receivers: Vec<_> = self
            .configuration
            .receivers
            .values()
            .filter(|receiver| name.is_none_or(|name| receiver.name == name))
            .map(receiver_json)
            .collect();
        if name.is_some() && receivers.is_empty() {
            ControlResponse::failure(request.id, "not_found", "Receiver not found")
        } else {
            ControlResponse::success(request.id, serde_json::json!({"receivers": receivers}))
        }
    }

    fn validate_response(&self, id: u64) -> ControlResponse {
        let result = load_raw(&self.config_directory)
            .map_err(|errors| errors.iter().map(ToString::to_string).collect::<Vec<_>>())
            .and_then(|raw| {
                compile_candidate(&raw, None, &self.environment)
                    .map(|_| ())
                    .map_err(|errors| errors.iter().map(ToString::to_string).collect::<Vec<_>>())
            });
        match result {
            Ok(()) => {
                ControlResponse::success(id, serde_json::json!({"valid": true, "errors": []}))
            }
            Err(errors) => {
                ControlResponse::success(id, serde_json::json!({"valid": false, "errors": errors}))
            }
        }
    }

    fn session_env_response(&mut self, id: u64) -> ControlResponse {
        let environment = SessionEnvironment::import_active_session();
        let mut receivers = Vec::new();
        for (name, receiver) in &self.configuration.receivers {
            let resolved = resolve_command(&receiver.action.command.raw, environment.path());
            if resolved == receiver.action.command {
                continue;
            }
            let mut next = (**receiver).clone();
            next.action.command = resolved.clone();
            next.blocked_reason = resolved.blocked_reason.clone();
            receivers.push((name.clone(), Arc::new(next)));
        }
        let mut beacons = Vec::new();
        for (name, beacon) in &self.configuration.beacons {
            let BeaconConfig::Process(config) = &beacon.config else {
                continue;
            };
            let resolved = resolve_command(&config.command, environment.path());
            let executable = match resolved.resolved.clone() {
                Some(executable) => executable,
                None => std::path::PathBuf::from(&config.command),
            };
            if executable == config.executable {
                continue;
            }
            let mut next = (**beacon).clone();
            if let BeaconConfig::Process(config) = &mut next.config {
                config.executable = executable;
            }
            next.generation = next.generation.saturating_add(1);
            beacons.push((name.clone(), Arc::new(next)));
        }
        let changed_receivers = receivers.len();
        let changed_beacons = beacons.len();
        for (name, receiver) in &receivers {
            self.router.replace_definition(name, Arc::clone(receiver));
        }
        for (name, receiver) in receivers {
            self.configuration.receivers.insert(name, receiver);
        }
        for (name, beacon) in &beacons {
            self.configuration
                .beacons
                .insert(name.clone(), Arc::clone(beacon));
        }
        self.environment = environment.clone();
        self.supervisor.set_environment(environment.clone());
        if !beacons.is_empty() {
            self.statuses.register(&self.configuration);
            self.reconcile_tasks(&BTreeSet::new());
        }
        ControlResponse::success(
            id,
            serde_json::json!({
                "imported": true,
                "variables": environment.vars.len(),
                "receivers_updated": changed_receivers,
                "beacons_restarted": changed_beacons,
            }),
        )
    }

    fn emit_response(&mut self, id: u64, params: serde_json::Value) -> ControlResponse {
        #[derive(Debug, Deserialize)]
        #[serde(deny_unknown_fields)]
        struct EmitParams {
            source: String,
            event: String,
            #[serde(default)]
            object: Option<String>,
            #[serde(default)]
            object_type: Option<String>,
            kind: String,
            #[serde(default)]
            data: BTreeMap<String, FieldValue>,
            #[serde(default)]
            update_state: bool,
        }
        let params: EmitParams = match serde_json::from_value(params) {
            Ok(params) => params,
            Err(error) => {
                return ControlResponse::failure(id, "invalid_request", error.to_string());
            }
        };
        let source = match SourceId::new(params.source) {
            Ok(source) => source,
            Err(error) => {
                return ControlResponse::failure(id, "invalid_request", error.to_string())
            }
        };
        let Some(beacon) = self.configuration.beacons.get(&source) else {
            return ControlResponse::failure(id, "unknown_source", "Beacon is not configured");
        };
        let event_name = match EventName::new(params.event) {
            Ok(name) => name,
            Err(error) => {
                return ControlResponse::failure(id, "invalid_request", error.to_string())
            }
        };
        let kind = match EventKind::parse(&params.kind) {
            Ok(kind) => kind,
            Err(error) => {
                return ControlResponse::failure(id, "invalid_request", error.to_string())
            }
        };
        let object = match params.object.map(ObjectId::new).transpose() {
            Ok(object) => object,
            Err(error) => {
                return ControlResponse::failure(id, "invalid_request", error.to_string())
            }
        };
        let object_type = match params.object_type.map(ObjectType::new).transpose() {
            Ok(object_type) => object_type,
            Err(error) => {
                return ControlResponse::failure(id, "invalid_request", error.to_string())
            }
        };
        let event = Event::new(
            source.clone(),
            event_name,
            object,
            object_type,
            kind,
            params.data,
            Instant::now(),
        );
        if let Err(error) = beacon.descriptor.validate_event(&event) {
            return ControlResponse::failure(id, "invalid_event", error.to_string());
        }
        let envelope = EventEnvelope::new(event, beacon.generation);
        self.manual_events = self.manual_events.saturating_add(1);
        let actions = self.dispatch_envelope(envelope, params.update_state);
        ControlResponse::success(
            id,
            serde_json::json!({
                "accepted": true,
                "updated_state": params.update_state,
                "actions_submitted": actions,
            }),
        )
    }

    fn status_json(&self) -> serde_json::Value {
        let execution = self.supervisor.counters();
        let state = self.store.counters();
        let ingress = self.ingress_handle.counters();
        let router = self.router.stats();
        let (beacons, ready, degraded) = self.statuses.health_counts();
        let enabled_receivers = self
            .configuration
            .receivers
            .values()
            .filter(|receiver| receiver.enabled)
            .count();
        let health = if self.configuration.degraded
            || degraded > 0
            || ingress.dropped_count > 0
            || ingress.dropped_bytes > 0
        {
            "degraded"
        } else {
            "ok"
        };
        serde_json::json!({
            "health": health,
            "version": crate::VERSION,
            "pid": std::process::id(),
            "uptime_ms": u64::try_from(self.started_at.elapsed().as_millis()).unwrap_or(u64::MAX),
            "started_at_ms": self.started_at_ms,
            "revision": self.revision,
            "beacons": {
                "total": beacons,
                "ready": ready,
                "degraded": degraded,
            },
            "receivers": {
                "enabled": enabled_receivers,
                "total": self.configuration.receivers.len(),
            },
            "actions": {
                "outstanding": execution.outstanding,
                "running": execution.running,
                "submitted": execution.submitted,
                "succeeded": execution.succeeded,
                "failed": execution.failed,
                "timed_out": execution.timed_out,
                "rejected_queue": execution.rejected_queue,
                "rejected_bytes": execution.rejected_bytes,
                "output_truncated": execution.output_truncated,
                "detached_failed": execution.detached_failed,
            },
            "state": {
                "objects": self.store.object_count(),
                "fields": self.store.field_count(),
                "capacity_rejections": state.capacity_rejections,
                "type_rejections": state.type_rejections,
                "string_rejections": state.string_rejections,
                "stale_transitions": state.stale_transitions,
                "resynchronizations": state.resynchronizations,
            },
            "ingress": {
                "buffered": self.ingress.buffered(),
                "accepted": ingress.accepted,
                "dropped_count": ingress.dropped_count,
                "dropped_bytes": ingress.dropped_bytes,
                "notice_drops": ingress.notice_drops,
            },
            "router": {
                "routes": self.router.route_count(),
                "receivers": self.router.receiver_count(),
                "evaluations": router.evaluations,
                "matched": router.matched,
                "unknown": router.unknown,
                "trigger_fires": router.trigger_fires,
                "rate_suppressed": router.rate_suppressed,
                "cooldown_suppressed": router.cooldown_suppressed,
                "debounce_suppressed": self.router.debounce_suppressed(),
                "pending_debounce": self.router.pending_debounce(),
                "render_failures": router.render_failures,
                "blocked": router.blocked,
            },
            "manual_events": self.manual_events,
            "rejected_generations": self.rejected_generations,
            "settings": {
                "max_concurrent": self.settings.execution.max_concurrent,
                "queue_per_receiver": self.settings.execution.queue_per_receiver,
                "default_timeout_ms": self.settings.execution.default_timeout_ms,
                "ingress_events_per_beacon": self.settings.ingress.max_events_per_beacon,
                "control_max_connections": self.settings.control.max_connections,
            },
            "configuration": {
                "path": self.config_directory.display().to_string(),
                "parsed_files": self.configuration.parsed_files,
                "degraded": self.configuration.degraded,
                "errors": self.configuration.errors.iter().map(ToString::to_string).collect::<Vec<_>>(),
                "beacons": self.configuration.beacons.len(),
                "receivers": self.configuration.receivers.len(),
            },
            "last_reload": self.last_reload,
        })
    }

    fn reload(&mut self) -> Result<ReloadReport, Vec<String>> {
        if self.reloading {
            return Err(vec![RELOAD_IN_PROGRESS.to_string()]);
        }
        self.reloading = true;
        let started = Instant::now();
        let result = self.reload_inner(started);
        self.reloading = false;
        match result {
            Ok(report) => {
                self.revision = self.revision.saturating_add(1);
                self.last_reload = Some(report.clone());
                tracing::info!(
                    revision = self.revision,
                    duration_ms = report.duration_ms,
                    "configuration reload committed"
                );
                Ok(report)
            }
            Err(errors) => {
                tracing::warn!(
                    errors = errors.len(),
                    "configuration reload rejected; previous runtime retained"
                );
                Err(errors)
            }
        }
    }

    fn reload_inner(&mut self, started: Instant) -> Result<ReloadReport, Vec<String>> {
        let raw = load_raw(&self.config_directory)
            .map_err(|errors| errors.iter().map(ToString::to_string).collect::<Vec<_>>())?;
        let candidate = compile_candidate(&raw, Some(&self.configuration), &self.environment)
            .map_err(|errors| errors.iter().map(ToString::to_string).collect::<Vec<_>>())?;
        let old = &self.configuration;
        let beacons = classify(&old.manifest, &candidate.manifest, ConfigKind::Beacon);
        let receivers = classify(&old.manifest, &candidate.manifest, ConfigKind::Receiver);
        let rebuild = beacons.added
            + beacons.changed
            + beacons.removed
            + receivers.added
            + receivers.changed
            + receivers.removed
            > 0;

        let mut added_sources = BTreeSet::new();
        for (source, fields) in &candidate.state_requirements.by_source {
            let before = old.state_requirements.fields(source);
            if before.is_none_or(|before| fields.keys().any(|field| !before.contains_key(field))) {
                added_sources.insert(source.clone());
            }
        }
        let reconciliation = self.store.reconcile(candidate.state_requirements.clone());
        let candidate_router = rebuild.then(|| Router::new(&candidate, Some(&self.router)));

        let old_configuration = std::mem::replace(&mut self.configuration, candidate);
        self.settings = self.configuration.settings.clone();
        if let Some(router) = candidate_router {
            self.router = router;
        } else {
            self.router
                .set_execution(self.configuration.settings.execution);
        }
        self.statuses.register(&self.configuration);
        self.reconcile_tasks(&added_sources);

        let changed_receivers: BTreeSet<String> = changed_names(
            &old_configuration,
            &self.configuration,
            ConfigKind::Receiver,
        );
        let retained: BTreeSet<String> = self.configuration.receivers.keys().cloned().collect();
        for name in changed_receivers {
            let _ = self.supervisor.try_reset_receiver(name);
        }
        let _ = self.supervisor.try_retain_receivers(retained);

        Ok(ReloadReport {
            beacons,
            receivers,
            reused: beacons.unchanged + receivers.unchanged,
            created: beacons.added + beacons.changed + receivers.added + receivers.changed,
            retired: beacons.removed + beacons.changed + receivers.removed + receivers.changed,
            retained_fields: reconciliation.retained_fields,
            added_fields: reconciliation.added_fields,
            removed_fields: reconciliation.removed_fields,
            router_rebuilt: rebuild,
            duration_ms: u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
        })
    }

    fn reconcile_tasks(&mut self, added_sources: &BTreeSet<SourceId>) {
        let desired: BTreeMap<SourceId, Arc<BeaconDefinition>> = self
            .configuration
            .beacons
            .iter()
            .filter(|(_, beacon)| {
                beacon.enabled
                    && self
                        .configuration
                        .enabled_receivers_for(&beacon.name)
                        .iter()
                        .any(|receiver| receiver.enabled)
            })
            .map(|(name, beacon)| (name.clone(), Arc::clone(beacon)))
            .collect();

        let existing: Vec<SourceId> = self.tasks.keys().cloned().collect();
        for source in existing {
            let restart = added_sources.contains(&source)
                || desired.get(&source).is_none_or(|definition| {
                    self.tasks
                        .get(&source)
                        .is_none_or(|task| !Arc::ptr_eq(&task.definition, definition))
                });
            if restart {
                if desired.contains_key(&source) {
                    if let Some(beacon) = self.configuration.beacons.get(&source) {
                        if beacon.descriptor.state.is_stateful() {
                            self.store.mark_source_stale(&source);
                        }
                    }
                    self.statuses.set_state(&source, LifecycleState::Draining);
                }
                self.stop_task_background(&source);
            }
        }

        let missing: Vec<SourceId> = desired
            .keys()
            .filter(|source| !self.tasks.contains_key(*source))
            .cloned()
            .collect();
        for source in missing {
            if let Some(definition) = desired.get(&source) {
                self.spawn_task(Arc::clone(definition));
            }
        }
    }

    fn spawn_task(&mut self, definition: Arc<BeaconDefinition>) {
        let source = definition.name.clone();
        let (shutdown, receiver) = mpsc::channel(1);
        let handle = match &definition.config {
            crate::config::BeaconConfig::Upower => upower::spawn(
                Arc::clone(&definition),
                self.ingress_handle.clone(),
                Arc::clone(&self.statuses),
                receiver,
            ),
            crate::config::BeaconConfig::DbusSignal(_) => dbus_signal::spawn(
                Arc::clone(&definition),
                self.ingress_handle.clone(),
                Arc::clone(&self.statuses),
                receiver,
            ),
            crate::config::BeaconConfig::Process(_) => process::spawn(
                Arc::clone(&definition),
                self.ingress_handle.clone(),
                Arc::clone(&self.statuses),
                receiver,
            ),
        };
        self.tasks.insert(
            source,
            BeaconTask {
                definition,
                shutdown,
                handle,
            },
        );
    }

    fn stop_task_background(&mut self, source: &SourceId) {
        let Some(mut task) = self.tasks.remove(source) else {
            return;
        };
        let _ = task.shutdown.try_send(());
        let label = source.to_string();
        tokio::spawn(async move {
            if tokio::time::timeout(Duration::from_secs(2), &mut task.handle)
                .await
                .is_err()
            {
                tracing::warn!(source = %label, "source task did not stop within the deadline");
                task.handle.abort();
            }
        });
    }
}

fn classify(before: &Manifest, after: &Manifest, kind: ConfigKind) -> ChangeCounts {
    let mut counts = ChangeCounts::default();
    let keys: BTreeSet<&ConfigKey> = before
        .keys()
        .chain(after.keys())
        .filter(|key| key.kind == kind)
        .collect();
    for key in keys {
        match (before.get(key), after.get(key)) {
            (Some(before), Some(after)) if before == after => counts.unchanged += 1,
            (Some(_), Some(_)) => counts.changed += 1,
            (None, Some(_)) => counts.added += 1,
            (Some(_), None) => counts.removed += 1,
            (None, None) => {}
        }
    }
    counts
}

fn changed_names(
    before: &CompiledConfiguration,
    after: &CompiledConfiguration,
    kind: ConfigKind,
) -> BTreeSet<String> {
    let mut names = BTreeSet::new();
    let keys: BTreeSet<&ConfigKey> = before
        .manifest
        .keys()
        .chain(after.manifest.keys())
        .filter(|key| key.kind == kind)
        .collect();
    for key in keys {
        let unchanged = matches!(
            (before.manifest.get(key), after.manifest.get(key)),
            (Some(before), Some(after)) if before == after
        );
        if !unchanged {
            names.insert(key.name.clone());
        }
    }
    names
}

async fn sleep_until(deadline: Option<Instant>) {
    let delay = deadline
        .map(|deadline| deadline.saturating_duration_since(Instant::now()))
        .unwrap_or(Duration::from_secs(3600));
    tokio::time::sleep(delay).await;
}

fn unix_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|duration| u64::try_from(duration.as_millis()).ok())
        .unwrap_or(0)
}

fn receiver_json(receiver: &Arc<ReceiverRuntime>) -> serde_json::Value {
    let conditions: Vec<_> = receiver
        .conditions
        .iter()
        .map(|condition| {
            serde_json::json!({
                "field": format!("{}.{}", condition.field.scope, condition.field.name),
                "operator": operator_name(condition.operator),
                "value": condition.expected,
            })
        })
        .collect();
    let arguments: Vec<_> = receiver
        .action
        .arguments
        .iter()
        .map(argument_description)
        .collect();
    serde_json::json!({
        "name": receiver.name,
        "description": receiver.description,
        "enabled": receiver.enabled,
        "source": receiver.selector.source.as_str(),
        "event": receiver.selector.event.as_str(),
        "object": receiver.selector.object.as_ref().map(ToString::to_string),
        "object_type": receiver.selector.object_type.as_ref().map(ToString::to_string),
        "conditions": conditions,
        "trigger": trigger_name(receiver.trigger),
        "include_initial": receiver.include_initial,
        "include_resync": receiver.include_resync,
        "state_fields": receiver.state_requirements.iter().map(|(field, field_type)| (field.clone(), field_type.to_string())).collect::<BTreeMap<_, _>>(),
        "event_fields": receiver.event_requirements.iter().map(|(field, field_type)| (field.clone(), field_type.to_string())).collect::<BTreeMap<_, _>>(),
        "debounce": receiver.debounce.map(|policy| serde_json::json!({
            "window_ms": policy.window_ms,
            "max_wait_ms": policy.max_wait_ms,
        })),
        "cooldown": receiver.cooldown.map(|policy| serde_json::json!({
            "duration_ms": policy.duration_ms,
            "scope": match policy.scope {
                crate::config::CooldownScope::Receiver => "receiver",
                crate::config::CooldownScope::Object => "object",
            },
            "max_entries": policy.max_entries,
            "entry_ttl_ms": policy.entry_ttl_ms,
        })),
        "rate_limit": {
            "max_actions": receiver.rate_limit.max_actions,
            "window_ms": receiver.rate_limit.window_ms,
        },
        "execution": match receiver.execution {
            ExecutionPolicy::Parallel => "parallel",
            ExecutionPolicy::Serial => "serial",
        },
        "queue_limit": receiver.queue_limit,
        "command": receiver.action.command.raw,
        "executable": receiver.action.command.resolved.as_ref().map(|path| path.display().to_string()),
        "arguments": arguments,
        "mode": match receiver.action.mode {
            crate::config::RunMode::Waiting => "waiting",
            crate::config::RunMode::Detached => "detached",
        },
        "timeout_ms": receiver.action.timeout_ms,
        "blocked_reason": receiver.blocked_reason,
    })
}

fn operator_name(operator: Operator) -> &'static str {
    match operator {
        Operator::Equals => "equals",
        Operator::NotEquals => "not_equals",
        Operator::GreaterThan => "greater_than",
        Operator::GreaterThanOrEqual => "greater_than_or_equal",
        Operator::LessThan => "less_than",
        Operator::LessThanOrEqual => "less_than_or_equal",
        Operator::Contains => "contains",
        Operator::Exists => "exists",
        Operator::NotExists => "not_exists",
        Operator::In => "in",
    }
}

fn trigger_name(trigger: Trigger) -> &'static str {
    match trigger {
        Trigger::EachEvent => "each_event",
        Trigger::BecomesTrue => "becomes_true",
        Trigger::BecomesFalse => "becomes_false",
    }
}

fn argument_description(argument: &CompiledArgument) -> String {
    let mut output = String::new();
    for part in &argument.template.parts {
        match part {
            TemplatePart::Literal(text) => output.push_str(text),
            TemplatePart::Field {
                scope,
                field,
                fixed,
            } => {
                output.push_str("{{ ");
                output.push_str(scope.as_str());
                output.push('.');
                output.push_str(field);
                if let Some(precision) = fixed {
                    output.push_str(" | fixed(");
                    output.push_str(&precision.to_string());
                    output.push(')');
                }
                output.push_str(" }}");
            }
        }
    }
    output
}

/// Return the default control socket path for this user.
#[must_use]
pub fn default_control_path() -> PathBuf {
    let base = std::env::var_os("XDG_RUNTIME_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(std::env::temp_dir);
    base.join("fired").join("control.sock")
}

/// Return the default configuration directory for this user.
#[must_use]
pub fn default_config_directory() -> PathBuf {
    let base = std::env::var_os("XDG_CONFIG_HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            std::env::var_os("HOME")
                .map(PathBuf::from)
                .unwrap_or_else(std::env::temp_dir)
                .join(".config")
        });
    base.join("fired")
}

/// Return the runtime instance-lock path.
#[must_use]
pub fn default_lock_path() -> PathBuf {
    default_control_path().with_file_name("instance.lock")
}

/// Render a field scope for diagnostics.
#[must_use]
pub fn scope_name(scope: FieldScope) -> &'static str {
    scope.as_str()
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::time::Instant;

    use crate::config::compiler::compile_candidate;
    use crate::config::fingerprint::Fingerprint;
    use crate::config::loader::load_raw;
    use crate::event::{EventData, FieldValue};

    use super::*;

    fn configuration_tree() -> tempfile::TempDir {
        let temp = tempfile::tempdir().expect("tempdir");
        fs::create_dir_all(temp.path().join("beacons")).expect("mkdir");
        fs::create_dir_all(temp.path().join("receivers")).expect("mkdir");
        fs::write(
            temp.path().join("beacons/upower.yaml"),
            "name: upower\ntype: upower\n",
        )
        .expect("write");
        fs::write(
            temp.path().join("receivers/low.yaml"),
            "name: low\non:\n  source: upower\n  event: display-state-changed\n  object_type: display-device\nwhen:\n  all:\n    - field: state.Percentage\n      operator: less_than\n      value: 15\ntrigger: becomes_true\ninclude_initial: true\ninclude_resync: true\nrun:\n  command: /bin/true\n",
        )
        .expect("write");
        temp
    }

    fn build(temp: &tempfile::TempDir) -> (Coordinator, IngressHandle) {
        let raw = load_raw(temp.path()).expect("raw");
        let environment = SessionEnvironment::import(vec![("PATH".into(), "/bin:/usr/bin".into())]);
        let configuration = compile_candidate(&raw, None, &environment).expect("configuration");
        let settings = configuration.settings.clone();
        let (ingress, ingress_handle) = Ingress::new(settings.ingress, 64);
        let statuses = StatusRegistry::new();
        let supervisor = ExecutionSupervisor::start(settings.execution, environment.clone());
        let (_sender, control) = tokio::sync::mpsc::channel(4);
        let coordinator = Coordinator::new(CoordinatorParts {
            configuration,
            settings,
            config_directory: temp.path().to_path_buf(),
            environment,
            ingress,
            ingress_handle: ingress_handle.clone(),
            supervisor,
            statuses,
            control,
        });
        (coordinator, ingress_handle)
    }

    fn snapshot(source: &SourceId, generation: u64, percentage: f64) -> EventEnvelope {
        let mut data = EventData::new();
        data.insert("Percentage".into(), FieldValue::F64(percentage));
        let event = Event::new(
            source.clone(),
            EventName::new("display-state-changed").expect("event"),
            Some(ObjectId::new(DISPLAY_PATH).expect("object")),
            Some(ObjectType::new("display-device").expect("type")),
            EventKind::Snapshot,
            data,
            Instant::now(),
        );
        EventEnvelope::new(event, generation)
    }

    const DISPLAY_PATH: &str = "/org/freedesktop/UPower/devices/DisplayDevice";

    async fn control_call(
        coordinator: &mut Coordinator,
        method: &str,
        params: serde_json::Value,
    ) -> ControlResponse {
        let (reply, response) = tokio::sync::oneshot::channel();
        coordinator.handle_control(PendingRequest {
            request: crate::control::protocol::ControlRequest {
                version: crate::control::protocol::CONTROL_VERSION,
                id: 7,
                method: method.to_string(),
                params,
            },
            reply,
        });
        response.await.expect("control response")
    }

    fn rich_tree() -> tempfile::TempDir {
        let temp = configuration_tree();
        fs::write(
            temp.path().join("receivers/rich.yaml"),
            "name: rich\non:\n  source: upower\n  event: display-state-changed\n  object_type: display-device\nwhen:\n  all:\n    - field: state.Percentage\n      operator: less_than_or_equal\n      value: 15\ntrigger: becomes_false\ninclude_resync: true\ndebounce:\n  window_ms: 5\ncooldown:\n  duration_ms: 10\n  scope: object\n  max_entries: 2\n  entry_ttl_ms: 20\nrate_limit:\n  max_actions: 1\n  window_ms: 10\nexecution:\n  policy: serial\n  queue_limit: 4\nrun:\n  command: /bin/echo\n  args:\n    - literal\n    - template: \"{{ state.Percentage | fixed(1) }}\"\n",
        )
        .expect("rich receiver");
        fs::write(
            temp.path().join("receivers/events.yaml"),
            "name: events\non:\n  source: upower\n  event: display-state-changed\n  object_type: display-device\ntrigger: each_event\nrun:\n  command: /bin/echo\n  args:\n    - template: \"{{ event.system_on_battery }}\"\n",
        )
        .expect("events receiver");
        temp
    }

    #[tokio::test]
    async fn control_surface_answers_every_method() {
        let temp = rich_tree();
        let (mut coordinator, _handle) = build(&temp);

        let status = control_call(&mut coordinator, "status", serde_json::json!({})).await;
        assert!(status.ok);
        let status = status.result.expect("status result");
        assert_eq!(status["configuration"]["receivers"], 3);
        assert_eq!(status["actions"]["submitted"], 0);

        let ping = control_call(&mut coordinator, "ping", serde_json::json!({})).await;
        assert_eq!(ping.result.expect("ping")["version"], crate::VERSION);

        let beacons = control_call(&mut coordinator, "beacons", serde_json::json!({})).await;
        assert_eq!(beacons.result.expect("beacons")[0]["name"], "upower");
        let missing = control_call(
            &mut coordinator,
            "beacons",
            serde_json::json!({"name": "x"}),
        )
        .await;
        assert!(!missing.ok);
        assert_eq!(missing.error.expect("error").code, "not_found");
        let found = control_call(
            &mut coordinator,
            "beacons",
            serde_json::json!({"name": "upower"}),
        )
        .await;
        assert_eq!(found.result.expect("beacon")[0]["name"], "upower");

        let receivers = control_call(&mut coordinator, "receivers", serde_json::json!({})).await;
        assert_eq!(
            receivers.result.expect("receivers")["receivers"]
                .as_array()
                .map(Vec::len),
            Some(3)
        );
        let missing = control_call(
            &mut coordinator,
            "receivers",
            serde_json::json!({"name": "x"}),
        )
        .await;
        assert!(!missing.ok);
        let found = control_call(
            &mut coordinator,
            "receivers",
            serde_json::json!({"name": "rich"}),
        )
        .await;
        let rich = &found.result.expect("receiver")["receivers"][0];
        assert_eq!(rich["trigger"], "becomes_false");
        assert_eq!(rich["execution"], "serial");
        assert_eq!(rich["debounce"]["window_ms"], 5);
        assert_eq!(rich["cooldown"]["scope"], "object");
        assert_eq!(rich["rate_limit"]["max_actions"], 1);
        assert_eq!(rich["arguments"][0], "literal");
        assert_eq!(rich["arguments"][1], "{{ state.Percentage | fixed(1) }}");
        let events = control_call(
            &mut coordinator,
            "receivers",
            serde_json::json!({"name": "events"}),
        )
        .await;
        let events = &events.result.expect("events receiver")["receivers"][0];
        assert_eq!(events["event_fields"]["system_on_battery"], "bool");
        assert_eq!(rich["conditions"][0]["operator"], "less_than_or_equal");

        let sources = control_call(&mut coordinator, "sources", serde_json::json!({})).await;
        assert_eq!(
            sources.result.expect("sources")["sources"][0]["name"],
            "upower"
        );
        let types = control_call(&mut coordinator, "beacon-types", serde_json::json!({})).await;
        assert_eq!(
            types.result.expect("types")["beacon_types"]
                .as_array()
                .map(Vec::len),
            Some(3)
        );

        let validate = control_call(&mut coordinator, "validate", serde_json::json!({})).await;
        assert_eq!(validate.result.expect("validate")["valid"], true);

        let environment =
            control_call(&mut coordinator, "session-env", serde_json::json!({})).await;
        assert_eq!(environment.result.expect("env")["imported"], true);

        let emit = control_call(&mut coordinator, "emit", serde_json::json!({})).await;
        assert_eq!(emit.error.expect("emit error").code, "invalid_request");
        let emit = control_call(
            &mut coordinator,
            "emit",
            serde_json::json!({"source": "bad\u{1}", "event": "x", "kind": "change"}),
        )
        .await;
        assert_eq!(emit.error.expect("source error").code, "invalid_request");
        let emit = control_call(
            &mut coordinator,
            "emit",
            serde_json::json!({"source": "missing", "event": "x", "kind": "change"}),
        )
        .await;
        assert_eq!(emit.error.expect("missing error").code, "unknown_source");
        let emit = control_call(
            &mut coordinator,
            "emit",
            serde_json::json!({"source": "upower", "event": "bad\u{1}", "kind": "change"}),
        )
        .await;
        assert_eq!(emit.error.expect("event error").code, "invalid_request");
        let emit = control_call(
            &mut coordinator,
            "emit",
            serde_json::json!({"source": "upower", "event": "display-state-changed", "kind": "nope"}),
        )
        .await;
        assert_eq!(emit.error.expect("kind error").code, "invalid_request");
        let emit = control_call(
            &mut coordinator,
            "emit",
            serde_json::json!({"source": "upower", "event": "display-state-changed", "kind": "change", "object": "bad\u{1}"}),
        )
        .await;
        assert_eq!(emit.error.expect("object error").code, "invalid_request");
        let emit = control_call(
            &mut coordinator,
            "emit",
            serde_json::json!({"source": "upower", "event": "display-state-changed", "kind": "change", "object_type": "bad\u{1}"}),
        )
        .await;
        assert_eq!(emit.error.expect("type error").code, "invalid_request");
        let emit = control_call(
            &mut coordinator,
            "emit",
            serde_json::json!({"source": "upower", "event": "display-state-changed", "kind": "change", "object_type": "display-device", "data": {"Unknown": 1}}),
        )
        .await;
        assert_eq!(emit.error.expect("event error").code, "invalid_event");
        let emit = control_call(
            &mut coordinator,
            "emit",
            serde_json::json!({"source": "upower", "event": "display-state-changed", "kind": "change", "object": "/org/freedesktop/UPower/devices/DisplayDevice", "object_type": "display-device", "data": {"Percentage": 10.0}, "update_state": true}),
        )
        .await;
        assert_eq!(emit.result.expect("emit")["accepted"], true);

        let unknown = control_call(&mut coordinator, "unknown", serde_json::json!({})).await;
        assert_eq!(
            unknown.error.expect("unknown error").code,
            "unsupported_method"
        );
        let shutdown = control_call(&mut coordinator, "shutdown", serde_json::json!({})).await;
        assert_eq!(shutdown.result.expect("shutdown")["draining"], true);
        coordinator.shutdown().await;
    }

    #[tokio::test]
    async fn reload_and_invalid_configuration_are_reported() {
        let temp = configuration_tree();
        let (mut coordinator, _handle) = build(&temp);
        let reloaded = control_call(&mut coordinator, "reload", serde_json::json!({})).await;
        assert!(reloaded.ok);
        fs::write(
            temp.path().join("receivers/broken.yaml"),
            "name: broken\non: [\n",
        )
        .expect("write");
        let invalid = control_call(&mut coordinator, "validate", serde_json::json!({})).await;
        assert_eq!(invalid.result.expect("validate")["valid"], false);
        let failed = control_call(&mut coordinator, "reload", serde_json::json!({})).await;
        assert_eq!(failed.error.expect("reload error").code, "reload_failed");
        coordinator.shutdown().await;
    }

    #[tokio::test]
    async fn loader_failures_are_reported_by_validate_and_reload() {
        let temp = configuration_tree();
        let (mut coordinator, _handle) = build(&temp);
        fs::remove_dir_all(temp.path()).expect("remove configuration");
        let invalid = control_call(&mut coordinator, "validate", serde_json::json!({})).await;
        assert_eq!(invalid.result.expect("validate")["valid"], false);
        let failed = control_call(&mut coordinator, "reload", serde_json::json!({})).await;
        assert_eq!(failed.error.expect("reload error").code, "reload_failed");
        coordinator.shutdown().await;
    }

    #[tokio::test]
    async fn removing_a_beacon_stops_its_task_on_reload() {
        let temp = configuration_tree();
        let (mut coordinator, _handle) = build(&temp);
        fs::remove_file(temp.path().join("beacons/upower.yaml")).expect("remove beacon");
        fs::remove_file(temp.path().join("receivers/low.yaml")).expect("remove receiver");
        let reloaded = control_call(&mut coordinator, "reload", serde_json::json!({})).await;
        let report = reloaded.result.expect("reload result");
        assert_eq!(report["beacons"]["removed"], 1);
        assert_eq!(report["receivers"]["removed"], 1);
        coordinator.shutdown().await;
    }

    #[test]
    fn helper_names_and_classification_are_complete() {
        assert_eq!(operator_name(Operator::Equals), "equals");
        assert_eq!(operator_name(Operator::NotEquals), "not_equals");
        assert_eq!(operator_name(Operator::GreaterThan), "greater_than");
        assert_eq!(
            operator_name(Operator::GreaterThanOrEqual),
            "greater_than_or_equal"
        );
        assert_eq!(operator_name(Operator::LessThan), "less_than");
        assert_eq!(
            operator_name(Operator::LessThanOrEqual),
            "less_than_or_equal"
        );
        assert_eq!(operator_name(Operator::Contains), "contains");
        assert_eq!(operator_name(Operator::Exists), "exists");
        assert_eq!(operator_name(Operator::NotExists), "not_exists");
        assert_eq!(operator_name(Operator::In), "in");
        assert_eq!(trigger_name(Trigger::EachEvent), "each_event");
        assert_eq!(trigger_name(Trigger::BecomesTrue), "becomes_true");
        assert_eq!(trigger_name(Trigger::BecomesFalse), "becomes_false");
        assert_eq!(scope_name(FieldScope::Event), "event");
        assert_eq!(scope_name(FieldScope::State), "state");
        assert!(default_control_path().ends_with("fired/control.sock"));
        assert!(default_config_directory().ends_with("fired"));
        assert!(default_lock_path().ends_with("instance.lock"));

        let before = Manifest::from([
            (
                ConfigKey::new(ConfigKind::Beacon, "a"),
                Fingerprint::of(b"a"),
            ),
            (
                ConfigKey::new(ConfigKind::Beacon, "b"),
                Fingerprint::of(b"b"),
            ),
            (
                ConfigKey::new(ConfigKind::Receiver, "r"),
                Fingerprint::of(b"r"),
            ),
        ]);
        let after = Manifest::from([
            (
                ConfigKey::new(ConfigKind::Beacon, "a"),
                Fingerprint::of(b"a"),
            ),
            (
                ConfigKey::new(ConfigKind::Beacon, "b"),
                Fingerprint::of(b"changed"),
            ),
            (
                ConfigKey::new(ConfigKind::Beacon, "c"),
                Fingerprint::of(b"c"),
            ),
        ]);
        assert_eq!(
            classify(&before, &after, ConfigKind::Beacon),
            ChangeCounts {
                unchanged: 1,
                added: 1,
                changed: 1,
                removed: 0,
            }
        );
        assert_eq!(
            classify(&before, &after, ConfigKind::Receiver),
            ChangeCounts {
                unchanged: 0,
                added: 0,
                changed: 0,
                removed: 1,
            }
        );
    }

    #[tokio::test]
    async fn startup_and_sleep_helpers_are_safe() {
        let _ = tokio::time::timeout(Duration::from_millis(1), sleep_until(None)).await;
        sleep_until(Some(Instant::now())).await;
        assert!(unix_millis() > 0);
    }

    #[tokio::test]
    async fn stateful_events_stale_notices_and_resynchronization_are_ordered() {
        let temp = configuration_tree();
        let (mut coordinator, _handle) = build(&temp);
        let source = SourceId::new("upower").expect("source");
        let generation = coordinator.configuration.beacons[&source].generation;

        assert!(coordinator.router.is_startup());
        coordinator.handle_notice(SourceNotice::Event(snapshot(&source, generation, 10.0)));
        assert_eq!(coordinator.store.field_count(), 1);
        coordinator.finish_startup_if_ready();
        assert!(
            coordinator.router.is_startup(),
            "UPower has not synchronized yet"
        );

        coordinator.handle_notice(SourceNotice::Synchronized {
            source: source.clone(),
            generation,
            observed: BTreeSet::from([ObjectId::new(DISPLAY_PATH).expect("object")]),
        });
        coordinator.finish_startup_if_ready();

        coordinator.handle_notice(SourceNotice::Stale {
            source: source.clone(),
            generation,
        });
        assert!(!coordinator
            .store
            .value(
                &source,
                Some(&ObjectId::new(DISPLAY_PATH).expect("object")),
                "Percentage"
            )
            .is_some());

        coordinator.handle_notice(SourceNotice::Synchronized {
            source: source.clone(),
            generation,
            observed: BTreeSet::new(),
        });
        assert_eq!(coordinator.store.object_count(), 0);
        assert_eq!(coordinator.ingress_handle.counters().accepted, 0);

        let rejected = coordinator.dispatch_envelope(snapshot(&source, generation + 99, 5.0), true);
        assert_eq!(rejected, 0);
        assert!(coordinator.rejected_generations > 0);

        let status = coordinator.status_json();
        assert_eq!(status["configuration"]["beacons"], 1);
        assert_eq!(status["configuration"]["receivers"], 1);
        assert!(status["health"].is_string());
        coordinator.shutdown().await;
    }
}
