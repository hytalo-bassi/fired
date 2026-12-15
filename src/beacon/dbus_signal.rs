//! Generic stateless D-Bus signal Beacon.
//!
//! One explicitly configured signal is mapped to typed Event fields. The
//! adapter verifies the unique service owner for every message.

use std::sync::Arc;
use std::time::{Duration, Instant};

use futures_util::StreamExt;
use zbus::names::OwnedUniqueName;
use zbus::{MatchRule, Message, MessageStream};

use crate::config::{BeaconConfig, BeaconDefinition, SignalSource};
use crate::event::{Event, EventData, EventEnvelope, EventKind, EventName, SourceId};
use crate::runtime::ingress::IngressHandle;

use super::dbus::{add_match, connect, resolve_owner, sender_is_owner, variant_to_field};
use super::lifecycle::{LifecycleState, StatusRegistry};

/// Rejected or invalid-signal counters for one adapter session.
#[derive(Debug, Default, Clone, Copy)]
struct SessionCounters {
    rejected_sender: u64,
    invalid_body: u64,
    invalid_field: u64,
    owner_changes: u64,
}

/// Spawn the generic D-Bus signal adapter.
pub fn spawn(
    definition: Arc<BeaconDefinition>,
    ingress: IngressHandle,
    statuses: Arc<StatusRegistry>,
    shutdown: tokio::sync::mpsc::Receiver<()>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(run(definition, ingress, statuses, shutdown))
}

async fn run(
    definition: Arc<BeaconDefinition>,
    ingress: IngressHandle,
    statuses: Arc<StatusRegistry>,
    mut shutdown: tokio::sync::mpsc::Receiver<()>,
) {
    statuses.ensure(&definition, true);
    let BeaconConfig::DbusSignal(source) = &definition.config else {
        statuses.mark_degraded(
            &definition.name,
            "D-Bus adapter received a non-signal Beacon",
        );
        return;
    };
    statuses.set_state(&definition.name, LifecycleState::Starting);
    let mut backoff = Duration::from_millis(250);
    loop {
        let outcome = session(&definition, source, &ingress, &statuses, &mut shutdown).await;
        match outcome {
            SessionOutcome::Shutdown => {
                statuses.set_state(&definition.name, LifecycleState::Stopped);
                return;
            }
            SessionOutcome::Restart => {
                statuses.mark_degraded(&definition.name, "D-Bus signal session ended");
            }
        }
        tokio::select! {
            () = tokio::time::sleep(backoff) => {}
            _ = shutdown.recv() => {
                statuses.set_state(&definition.name, LifecycleState::Stopped);
                return;
            }
        }
        backoff = (backoff * 2).min(Duration::from_secs(10));
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SessionOutcome {
    Shutdown,
    Restart,
}

async fn session(
    definition: &BeaconDefinition,
    source: &SignalSource,
    ingress: &IngressHandle,
    statuses: &StatusRegistry,
    shutdown: &mut tokio::sync::mpsc::Receiver<()>,
) -> SessionOutcome {
    let connection = match connect(source.bus).await {
        Ok(connection) => connection,
        Err(error) => {
            statuses.mark_degraded(
                &definition.name,
                format!("D-Bus connection failed: {error}"),
            );
            return SessionOutcome::Restart;
        }
    };
    let owner = match resolve_owner(&connection, &source.service).await {
        Ok(owner) => owner,
        Err(error) => {
            statuses.mark_degraded(
                &definition.name,
                format!("D-Bus service `{}` is unavailable: {error}", source.service),
            );
            return SessionOutcome::Restart;
        }
    };
    let signal_rule = match signal_rule(source) {
        Ok(rule) => rule,
        Err(error) => {
            statuses.mark_degraded(
                &definition.name,
                format!("invalid D-Bus match rule: {error}"),
            );
            return SessionOutcome::Restart;
        }
    };
    if let Err(error) = add_match(&connection, signal_rule).await {
        statuses.mark_degraded(
            &definition.name,
            format!("cannot subscribe to signal: {error}"),
        );
        return SessionOutcome::Restart;
    }
    let owner_rule = match MatchRule::builder()
        .msg_type(zbus::message::Type::Signal)
        .sender("org.freedesktop.DBus")
        .interface("org.freedesktop.DBus")
        .member("NameOwnerChanged")
        .add_arg(source.service.as_str())
        .build()
    {
        Ok(rule) => rule,
        Err(error) => {
            statuses.mark_degraded(
                &definition.name,
                format!("invalid owner match rule: {error}"),
            );
            return SessionOutcome::Restart;
        }
    };
    if let Err(error) = add_match(&connection, owner_rule).await {
        statuses.mark_degraded(
            &definition.name,
            format!("cannot track service owner: {error}"),
        );
        return SessionOutcome::Restart;
    }

    statuses.mark_synchronized(
        &definition.name,
        format!("{} bus: {}", bus_name(source), source.service),
    );
    tracing::info!(
        beacon = %definition.name,
        service = %source.service,
        owner = %owner,
        "generic D-Bus Beacon subscribed"
    );

    let mut stream = MessageStream::from(connection.clone());
    let mut owner: Option<OwnedUniqueName> = Some(owner);
    let mut counters = SessionCounters::default();
    loop {
        tokio::select! {
            _ = shutdown.recv() => return SessionOutcome::Shutdown,
            message = stream.next() => {
                let message = match message {
                    Some(Ok(message)) => message,
                    Some(Err(error)) => {
                        statuses.mark_degraded(
                            &definition.name,
                            format!("D-Bus message stream failed: {error}"),
                        );
                        return SessionOutcome::Restart;
                    }
                    None => return SessionOutcome::Restart,
                };
                if handle_owner_change(&definition.name, source, &message, &mut owner, statuses) {
                    counters.owner_changes = counters.owner_changes.saturating_add(1);
                    continue;
                }
                let Some(owner) = owner.as_ref() else {
                    counters.rejected_sender = counters.rejected_sender.saturating_add(1);
                    continue;
                };
                let header = message.header();
                let Some(member) = header.member() else {
                    continue;
                };
                if member.as_str() != source.member {
                    continue;
                }
                let Some(interface) = header.interface() else {
                    continue;
                };
                let Some(path) = header.path() else {
                    continue;
                };
                if interface.as_str() != source.interface || path.as_str() != source.path {
                    continue;
                }
                if !sender_is_owner(&message, owner.as_str()) {
                    counters.rejected_sender = counters.rejected_sender.saturating_add(1);
                    tracing::warn!(
                        beacon = %definition.name,
                        sender = ?message.header().sender().map(ToString::to_string),
                        "rejected D-Bus signal from an unexpected sender"
                    );
                    continue;
                }
                match map_signal(&message, source, definition) {
                    Ok(event) => {
                        let envelope = EventEnvelope::new(event, definition.generation);
                        if !ingress.try_event(envelope) {
                            tracing::warn!(beacon = %definition.name, "D-Bus Event was dropped");
                        }
                    }
                    Err(ErrorKind::Body) => {
                        counters.invalid_body = counters.invalid_body.saturating_add(1);
                    }
                    Err(ErrorKind::Field(reason)) => {
                        counters.invalid_field = counters.invalid_field.saturating_add(1);
                        tracing::warn!(beacon = %definition.name, %reason, "D-Bus signal field was rejected");
                    }
                }
            }
        }
    }
}

fn bus_name(source: &SignalSource) -> &'static str {
    match source.bus {
        crate::config::BusName::System => "system",
        crate::config::BusName::Session => "session",
    }
}

fn signal_rule(source: &SignalSource) -> zbus::Result<MatchRule<'static>> {
    let rule = MatchRule::builder()
        .msg_type(zbus::message::Type::Signal)
        .sender(source.service.clone())
        .path(source.path.clone())
        .interface(source.interface.clone())
        .member(source.member.clone())
        .build()?;
    Ok(rule.to_owned())
}

/// Process `NameOwnerChanged`; return true when the message was consumed.
fn handle_owner_change(
    name: &SourceId,
    source: &SignalSource,
    message: &Message,
    owner: &mut Option<OwnedUniqueName>,
    statuses: &StatusRegistry,
) -> bool {
    if message.header().member().map(|member| member.as_str()) != Some("NameOwnerChanged") {
        return false;
    }
    let Ok((changed, _old, new)) = message.body().deserialize::<(String, String, String)>() else {
        return true;
    };
    if changed != source.service {
        return true;
    }
    if new.is_empty() {
        *owner = None;
        statuses.mark_degraded(name, format!("D-Bus service `{}` vanished", source.service));
    } else {
        *owner = match new.as_str().try_into() {
            Ok(owner) => Some(owner),
            Err(error) => {
                statuses.mark_degraded(name, format!("invalid D-Bus owner name: {error}"));
                None
            }
        };
        if owner.is_some() {
            statuses.mark_synchronized(
                name,
                format!("{} bus: {}", bus_name(source), source.service),
            );
        }
    }
    true
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum ErrorKind {
    Body,
    Field(String),
}

fn map_signal(
    message: &Message,
    source: &SignalSource,
    definition: &BeaconDefinition,
) -> Result<Event, ErrorKind> {
    let body = message.body();
    let structure: zbus::Structure<'_> = body.deserialize().map_err(|_| ErrorKind::Body)?;
    let fields = structure.fields();
    let mut data = EventData::new();
    for mapping in &source.fields {
        let Some(value) = fields.get(mapping.argument) else {
            return Err(ErrorKind::Field(format!(
                "signal has no argument {} for field `{}`",
                mapping.argument, mapping.name
            )));
        };
        let value = variant_to_field(value, &mapping.field_type)
            .map_err(|reason| ErrorKind::Field(format!("field `{}`: {reason}", mapping.name)))?;
        data.insert(mapping.name.clone(), value);
    }
    let name = EventName::new(source.member.clone())
        .map_err(|error| ErrorKind::Field(error.to_string()))?;
    let event = Event::new(
        definition.name.clone(),
        name,
        None,
        None,
        EventKind::Signal,
        data,
        Instant::now(),
    );
    definition
        .descriptor
        .validate_event(&event)
        .map_err(|error| ErrorKind::Field(error.to_string()))?;
    Ok(event)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    use crate::config::{BusName, SignalFieldMapping};
    use crate::event::catalogue::dbus_signal_descriptor;
    use crate::event::{FieldType, ObjectType};

    fn source() -> SignalSource {
        SignalSource {
            bus: BusName::Session,
            service: "org.example.Niri".into(),
            path: "/org/example/Niri".into(),
            interface: "org.example.Niri".into(),
            member: "WindowOpened".into(),
            fields: vec![
                SignalFieldMapping {
                    name: "app_id".into(),
                    argument: 0,
                    field_type: FieldType::String,
                },
                SignalFieldMapping {
                    name: "window_id".into(),
                    argument: 1,
                    field_type: FieldType::U64,
                },
            ],
        }
    }

    fn definition(source: &SignalSource) -> BeaconDefinition {
        BeaconDefinition {
            name: SourceId::new("niri").expect("source"),
            description: String::new(),
            enabled: true,
            beacon_type: "dbus_signal".into(),
            descriptor: Arc::new(dbus_signal_descriptor(
                &EventName::new(source.member.clone()).expect("name"),
                BTreeMap::from([
                    ("app_id".to_string(), FieldType::String),
                    ("window_id".to_string(), FieldType::U64),
                ]),
            )),
            config: BeaconConfig::DbusSignal(source.clone()),
            generation: 3,
        }
    }

    #[test]
    fn signal_rule_and_bus_names_are_stable() {
        let source = source();
        let rule = signal_rule(&source).expect("rule");
        assert_eq!(
            rule.member().map(ToString::to_string),
            Some("WindowOpened".into())
        );
        assert_eq!(bus_name(&source), "session");
        let definition = definition(&source);
        assert_eq!(definition.name.as_str(), "niri");
        let _ = ObjectType::new("x").expect("type");
    }

    #[test]
    fn messages_map_to_typed_events_and_reject_bad_shapes() {
        let source = source();
        let definition = definition(&source);
        let message = Message::signal("/org/example/Niri", "org.example.Niri", "WindowOpened")
            .build(&("firefox", 42_u64))
            .expect("message");
        let event = map_signal(&message, &source, &definition).expect("event");
        assert_eq!(event.name.as_str(), "WindowOpened");
        assert_eq!(event.kind, EventKind::Signal);
        assert_eq!(
            event.data.get("app_id"),
            Some(&crate::event::FieldValue::String("firefox".into()))
        );

        let short = Message::signal("/org/example/Niri", "org.example.Niri", "WindowOpened")
            .build(&("firefox",))
            .expect("message");
        assert!(matches!(
            map_signal(&short, &source, &definition),
            Err(ErrorKind::Field(_))
        ));
        let wrong = Message::signal("/org/example/Niri", "org.example.Niri", "WindowOpened")
            .build(&("firefox", "not-a-number"))
            .expect("message");
        assert!(matches!(
            map_signal(&wrong, &source, &definition),
            Err(ErrorKind::Field(_))
        ));

        let mut bad_name = source.clone();
        bad_name.member = "bad\nmember".into();
        assert!(matches!(
            map_signal(&message, &bad_name, &definition),
            Err(ErrorKind::Field(_))
        ));

        let mismatched = BeaconDefinition {
            descriptor: Arc::new(dbus_signal_descriptor(
                &EventName::new("OtherOpened").expect("name"),
                BTreeMap::from([
                    ("app_id".to_string(), FieldType::String),
                    ("window_id".to_string(), FieldType::U64),
                ]),
            )),
            ..self::definition(&source)
        };
        assert!(matches!(
            map_signal(&message, &source, &mismatched),
            Err(ErrorKind::Field(_))
        ));
    }

    #[test]
    fn owner_changes_update_lifecycle_and_owner() {
        let source = source();
        let statuses = StatusRegistry::new();
        let definition = definition(&source);
        statuses.ensure(&definition, true);
        let mut owner = None;
        let appeared = Message::signal(
            "/org/freedesktop/DBus",
            "org.freedesktop.DBus",
            "NameOwnerChanged",
        )
        .build(&(source.service.clone(), String::new(), ":1.9".to_string()))
        .expect("message");
        assert!(handle_owner_change(
            &definition.name,
            &source,
            &appeared,
            &mut owner,
            &statuses
        ));
        assert_eq!(owner.as_ref().map(ToString::to_string), Some(":1.9".into()));
        assert_eq!(
            statuses.get("niri").map(|status| status.state),
            Some(crate::beacon::lifecycle::LifecycleState::Ready)
        );

        let vanished = Message::signal(
            "/org/freedesktop/DBus",
            "org.freedesktop.DBus",
            "NameOwnerChanged",
        )
        .build(&(source.service.clone(), ":1.9".to_string(), String::new()))
        .expect("message");
        assert!(handle_owner_change(
            &definition.name,
            &source,
            &vanished,
            &mut owner,
            &statuses
        ));
        assert!(owner.is_none());
        assert_eq!(
            statuses.get("niri").map(|status| status.state),
            Some(crate::beacon::lifecycle::LifecycleState::Degraded)
        );

        let unrelated = Message::signal(
            "/org/freedesktop/DBus",
            "org.freedesktop.DBus",
            "NameOwnerChanged",
        )
        .build(&("org.other".to_string(), String::new(), ":1.2".to_string()))
        .expect("message");
        assert!(handle_owner_change(
            &definition.name,
            &source,
            &unrelated,
            &mut owner,
            &statuses
        ));
        let other = Message::signal("/a", "a.b", "Other")
            .build(&())
            .expect("message");
        assert!(!handle_owner_change(
            &definition.name,
            &source,
            &other,
            &mut owner,
            &statuses
        ));
    }
}
