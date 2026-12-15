//! State-capable UPower system-bus Beacon.
//!
//! The adapter owns discovery, owner tracking, property reads, and signal
//! demultiplexing for one UPower connection. Every snapshot is read while the
//! message stream is still drained; property changes observed during the read
//! are merged over the snapshot so a late reply cannot overwrite a newer value.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures_util::StreamExt;
use zbus::names::OwnedUniqueName;
use zbus::{Connection, MatchRule, Message, MessageStream, OwnedVariant};

use crate::config::BeaconDefinition;
use crate::event::{
    Event, EventData, EventEnvelope, EventKind, EventName, FieldValue, ObjectId, ObjectType,
};
use crate::runtime::ingress::{IngressHandle, SourceNotice};

use super::dbus::{
    add_match, connect, owned_variant_to_field, read_all_properties, resolve_owner,
    sender_is_owner, upower_object_type, upower_state_name,
};
use super::lifecycle::{LifecycleState, StatusRegistry};

/// UPower's well-known system-bus service.
const SERVICE: &str = "org.freedesktop.UPower";
/// UPower root object.
const ROOT_PATH: &str = "/org/freedesktop/UPower";
/// UPower device interface.
const DEVICE_INTERFACE: &str = "org.freedesktop.UPower.Device";
/// UPower root interface.
const ROOT_INTERFACE: &str = "org.freedesktop.UPower";
/// Display device path used when discovery cannot return one.
const DISPLAY_FALLBACK: &str = "/org/freedesktop/UPower/devices/DisplayDevice";
/// Maximum buffered messages while one snapshot is being read.
const DRIFT_LIMIT: usize = 1024;

/// One discovered UPower view.
#[derive(Debug, Default)]
struct Snapshot {
    display_path: String,
    display: BTreeMap<String, OwnedVariant>,
    devices: BTreeMap<String, BTreeMap<String, OwnedVariant>>,
    root: BTreeMap<String, OwnedVariant>,
    drift: usize,
}

/// Spawn the UPower adapter.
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
    let mut backoff = Duration::from_millis(250);
    let mut first = true;
    loop {
        let outcome = session(&definition, &ingress, &statuses, &mut shutdown, !first).await;
        match outcome {
            SessionOutcome::Shutdown => {
                statuses.set_state(&definition.name, LifecycleState::Stopped);
                return;
            }
            SessionOutcome::Restart => {
                first = false;
                statuses.mark_degraded(&definition.name, "UPower session ended; reconnecting");
            }
        }
        tokio::select! {
            () = tokio::time::sleep(backoff) => {}
            _ = shutdown.recv() => {
                statuses.set_state(&definition.name, LifecycleState::Stopped);
                return;
            }
        }
        backoff = (backoff * 2).min(Duration::from_secs(5));
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SessionOutcome {
    Shutdown,
    Restart,
}

async fn session(
    definition: &BeaconDefinition,
    ingress: &IngressHandle,
    statuses: &StatusRegistry,
    shutdown: &mut tokio::sync::mpsc::Receiver<()>,
    resync: bool,
) -> SessionOutcome {
    statuses.set_connection(
        &definition.name,
        LifecycleState::Starting,
        format!("system bus: {SERVICE}"),
    );
    let connection = match connect(crate::config::BusName::System).await {
        Ok(connection) => connection,
        Err(error) => {
            statuses.mark_degraded(&definition.name, format!("system bus unavailable: {error}"));
            return SessionOutcome::Restart;
        }
    };
    let owner = match resolve_owner(&connection, SERVICE).await {
        Ok(owner) => owner,
        Err(error) => {
            statuses.mark_degraded(&definition.name, format!("UPower is unavailable: {error}"));
            return SessionOutcome::Restart;
        }
    };
    for rule in match_rules() {
        let Ok(rule) = rule else {
            statuses.mark_degraded(&definition.name, "invalid UPower match rule");
            return SessionOutcome::Restart;
        };
        if let Err(error) = add_match(&connection, rule).await {
            statuses.mark_degraded(
                &definition.name,
                format!("cannot subscribe to UPower signals: {error}"),
            );
            return SessionOutcome::Restart;
        }
    }

    if resync
        && !ingress
            .notice(SourceNotice::Stale {
                source: definition.name.clone(),
                generation: definition.generation,
            })
            .await
    {
        return SessionOutcome::Shutdown;
    }

    let mut stream = MessageStream::from(connection.clone());
    let snapshot = match read_snapshot(
        &connection,
        &mut stream,
        &owner,
        statuses,
        definition,
        shutdown,
    )
    .await
    {
        Ok(snapshot) => snapshot,
        Err(outcome) => return outcome,
    };

    let kind = if resync {
        EventKind::Resync
    } else {
        EventKind::Snapshot
    };
    let events = snapshot_events(definition, &snapshot, kind);
    let observed = observed_objects(&snapshot);
    for envelope in events {
        if !ingress.try_event(envelope) {
            tracing::warn!(
                beacon = %definition.name,
                "UPower snapshot Event was dropped by ingress limits"
            );
        }
    }
    statuses.mark_synchronized(&definition.name, format!("system bus: {SERVICE}"));
    if !ingress
        .notice(SourceNotice::Synchronized {
            source: definition.name.clone(),
            generation: definition.generation,
            observed,
        })
        .await
    {
        return SessionOutcome::Shutdown;
    }
    tracing::info!(
        beacon = %definition.name,
        objects = snapshot.devices.len(),
        resync,
        "UPower synchronized"
    );

    let mut display_path = snapshot.display_path;
    let mut device_types: BTreeMap<String, ObjectType> = BTreeMap::new();
    for (path, properties) in &snapshot.devices {
        device_types.insert(path.clone(), device_type(properties));
    }
    loop {
        tokio::select! {
            _ = shutdown.recv() => return SessionOutcome::Shutdown,
            message = stream.next() => {
                let Some(message) = message else {
                    return SessionOutcome::Restart;
                };
                let message = match message {
                    Ok(message) => message,
                    Err(error) => {
                        statuses.mark_degraded(
                            &definition.name,
                            format!("UPower message stream failed: {error}"),
                        );
                        return SessionOutcome::Restart;
                    }
                };
                match handle_message(
                    &connection,
                    definition,
                    ingress,
                    statuses,
                    &owner,
                    &mut display_path,
                    &mut device_types,
                    &message,
                )
                .await
                {
                    MessageOutcome::Continue => {}
                    MessageOutcome::Restart => return SessionOutcome::Restart,
                }
            }
        }
    }
}

fn match_rules() -> Vec<zbus::Result<MatchRule<'static>>> {
    let properties = MatchRule::builder()
        .msg_type(zbus::message::Type::Signal)
        .sender(SERVICE)
        .path_namespace(ROOT_PATH)
        .interface("org.freedesktop.DBus.Properties")
        .member("PropertiesChanged")
        .build()
        .map(|rule| rule.to_owned());
    let added = MatchRule::builder()
        .msg_type(zbus::message::Type::Signal)
        .sender(SERVICE)
        .path(ROOT_PATH)
        .interface(ROOT_INTERFACE)
        .member("DeviceAdded")
        .build()
        .map(|rule| rule.to_owned());
    let removed = MatchRule::builder()
        .msg_type(zbus::message::Type::Signal)
        .sender(SERVICE)
        .path(ROOT_PATH)
        .interface(ROOT_INTERFACE)
        .member("DeviceRemoved")
        .build()
        .map(|rule| rule.to_owned());
    let owner = MatchRule::builder()
        .msg_type(zbus::message::Type::Signal)
        .sender("org.freedesktop.DBus")
        .path("/org/freedesktop/DBus")
        .interface("org.freedesktop.DBus")
        .member("NameOwnerChanged")
        .add_arg(SERVICE)
        .build()
        .map(|rule| rule.to_owned());
    vec![properties, added, removed, owner]
}

async fn read_snapshot(
    connection: &Connection,
    stream: &mut MessageStream,
    owner: &OwnedUniqueName,
    statuses: &StatusRegistry,
    definition: &BeaconDefinition,
    shutdown: &mut tokio::sync::mpsc::Receiver<()>,
) -> Result<Snapshot, SessionOutcome> {
    let discovery = discover(connection);
    tokio::pin!(discovery);
    let mut drift = Vec::new();
    let snapshot = loop {
        tokio::select! {
            _ = shutdown.recv() => return Err(SessionOutcome::Shutdown),
            result = &mut discovery => break result,
            message = stream.next() => {
                match message {
                    Some(Ok(message)) => {
                        if drift.len() < DRIFT_LIMIT {
                            drift.push(message);
                        }
                    }
                    Some(Err(error)) => {
                        statuses.mark_degraded(
                            &definition.name,
                            format!("UPower message stream failed during snapshot: {error}"),
                        );
                        return Err(SessionOutcome::Restart);
                    }
                    None => return Err(SessionOutcome::Restart),
                }
            }
        }
    };
    let mut snapshot = match snapshot {
        Ok(snapshot) => snapshot,
        Err(error) => {
            statuses.mark_degraded(
                &definition.name,
                format!("UPower discovery failed: {error}"),
            );
            return Err(SessionOutcome::Restart);
        }
    };
    for message in &drift {
        if !merge_drift(&mut snapshot, message, owner) {
            statuses.mark_degraded(&definition.name, "UPower owner changed during snapshot");
            return Err(SessionOutcome::Restart);
        }
    }
    Ok(snapshot)
}

async fn discover(connection: &Connection) -> Result<Snapshot, String> {
    let root = match zbus::Proxy::new(connection, SERVICE, ROOT_PATH, ROOT_INTERFACE).await {
        Ok(root) => root,
        Err(error) => return Err(error.to_string()),
    };
    let enumerated: Vec<zbus::OwnedObjectPath> = root
        .call("EnumerateDevices", &())
        .await
        .map_err(|error| format!("EnumerateDevices failed: {error}"))?;
    let display_path = match root
        .call::<_, _, zbus::OwnedObjectPath>("GetDisplayDevice", &())
        .await
    {
        Ok(path) => path.to_string(),
        Err(_) => DISPLAY_FALLBACK.to_string(),
    };
    let root_properties = read_all_properties(connection, SERVICE, ROOT_PATH, ROOT_INTERFACE)
        .await
        .unwrap_or_default();
    let display = read_all_properties(connection, SERVICE, &display_path, DEVICE_INTERFACE)
        .await
        .unwrap_or_default();
    let mut devices = BTreeMap::new();
    for path in enumerated {
        let path = path.to_string();
        if path == display_path {
            continue;
        }
        let properties = read_all_properties(connection, SERVICE, &path, DEVICE_INTERFACE)
            .await
            .unwrap_or_default();
        devices.insert(path, properties);
    }
    Ok(Snapshot {
        display_path,
        display,
        devices,
        root: root_properties,
        drift: 0,
    })
}

/// Merge one signal observed during a snapshot. Returns false when the owner
/// vanished or changed, which requires a fresh session.
fn merge_drift(snapshot: &mut Snapshot, message: &Message, owner: &OwnedUniqueName) -> bool {
    if let Some((service, new_owner)) = owner_change(message) {
        if service == SERVICE {
            return !new_owner.is_empty() && new_owner == owner.as_str();
        }
    }
    if !sender_is_owner(message, owner.as_str()) {
        return true;
    }
    match message.header().member().map(|member| member.as_str()) {
        Some("PropertiesChanged") => {
            let Some((path, interface, changed, invalidated)) = parse_properties_changed(message)
            else {
                return true;
            };
            if path == ROOT_PATH && interface == ROOT_INTERFACE {
                merge_map(&mut snapshot.root, changed, &invalidated);
            } else if interface == DEVICE_INTERFACE {
                if path == snapshot.display_path {
                    merge_map(&mut snapshot.display, changed, &invalidated);
                } else if let Some(properties) = snapshot.devices.get_mut(&path) {
                    merge_map(properties, changed, &invalidated);
                }
            }
            snapshot.drift = snapshot.drift.saturating_add(1);
            true
        }
        Some("DeviceAdded") => {
            if let Ok(path) = message.body().deserialize::<zbus::OwnedObjectPath>() {
                snapshot.devices.entry(path.to_string()).or_default();
            }
            true
        }
        Some("DeviceRemoved") => {
            if let Ok(path) = message.body().deserialize::<zbus::OwnedObjectPath>() {
                snapshot.devices.remove(path.as_str());
            }
            true
        }
        _ => true,
    }
}

fn merge_map(
    target: &mut BTreeMap<String, OwnedVariant>,
    changed: BTreeMap<String, OwnedVariant>,
    invalidated: &[String],
) {
    for (name, value) in changed {
        target.insert(name, value);
    }
    for name in invalidated {
        target.remove(name);
    }
}

enum MessageOutcome {
    Continue,
    Restart,
}

#[allow(clippy::too_many_arguments)]
async fn handle_message(
    connection: &Connection,
    definition: &BeaconDefinition,
    ingress: &IngressHandle,
    statuses: &StatusRegistry,
    owner: &OwnedUniqueName,
    display_path: &mut String,
    device_types: &mut BTreeMap<String, ObjectType>,
    message: &Message,
) -> MessageOutcome {
    if let Some(outcome) = owner_outcome(definition, statuses, owner, message) {
        return outcome;
    }
    let header = message.header();
    let Some(member) = header.member() else {
        return handle_signal(definition, ingress, display_path, device_types, message);
    };
    if member.as_str() != "DeviceAdded" {
        return handle_signal(definition, ingress, display_path, device_types, message);
    }
    let Ok(path) = message.body().deserialize::<zbus::OwnedObjectPath>() else {
        return MessageOutcome::Continue;
    };
    let path = path.to_string();
    let properties = match read_all_properties(connection, SERVICE, &path, DEVICE_INTERFACE).await {
        Ok(properties) => properties,
        Err(error) => {
            tracing::warn!(
                beacon = %definition.name,
                object = %path,
                %error,
                "could not read a newly added UPower device"
            );
            return MessageOutcome::Continue;
        }
    };
    let object_type = device_type(&properties);
    device_types.insert(path.clone(), object_type.clone());
    emit(
        definition,
        ingress,
        "device-added",
        path.clone(),
        object_type.clone(),
        EventKind::Added,
        device_added_fields(&properties),
        Vec::new(),
    );
    let state = device_fields(&properties, &object_type);
    emit(
        definition,
        ingress,
        "device-state-changed",
        path.clone(),
        object_type,
        EventKind::Snapshot,
        state,
        Vec::new(),
    );
    MessageOutcome::Continue
}

fn owner_outcome(
    definition: &BeaconDefinition,
    statuses: &StatusRegistry,
    owner: &OwnedUniqueName,
    message: &Message,
) -> Option<MessageOutcome> {
    if let Some((service, new_owner)) = owner_change(message) {
        if service != SERVICE {
            return Some(MessageOutcome::Continue);
        }
        if new_owner.is_empty() || new_owner != owner.as_str() {
            statuses.mark_degraded(
                &definition.name,
                format!("UPower owner changed to `{new_owner}`"),
            );
            return Some(MessageOutcome::Restart);
        }
        return Some(MessageOutcome::Continue);
    }
    if !sender_is_owner(message, owner.as_str()) {
        return Some(MessageOutcome::Continue);
    }
    None
}

fn handle_signal(
    definition: &BeaconDefinition,
    ingress: &IngressHandle,
    display_path: &mut String,
    device_types: &mut BTreeMap<String, ObjectType>,
    message: &Message,
) -> MessageOutcome {
    match message.header().member().map(|member| member.as_str()) {
        Some("PropertiesChanged") => {
            let Some((path, interface, changed, invalidated)) = parse_properties_changed(message)
            else {
                return MessageOutcome::Continue;
            };
            let root_change = path == ROOT_PATH && interface == ROOT_INTERFACE;
            if !root_change && interface != DEVICE_INTERFACE {
                return MessageOutcome::Continue;
            }
            if path == ROOT_PATH {
                if let Some(value) = changed.get("OnBattery") {
                    let mut data = EventData::new();
                    if let Ok(value) = bool::try_from(value) {
                        data.insert("system_on_battery".into(), FieldValue::Bool(value));
                    }
                    emit(
                        definition,
                        ingress,
                        "display-state-changed",
                        display_path.clone(),
                        ObjectType::new("display-device").expect("static object type"),
                        EventKind::Change,
                        data,
                        Vec::new(),
                    );
                }
                return MessageOutcome::Continue;
            }
            if let Some(kind) = changed.get("Type") {
                if let Ok(kind) = u32::try_from(kind) {
                    device_types.insert(path.clone(), upower_object_type(kind));
                }
            }
            let object_type = device_types
                .get(&path)
                .cloned()
                .unwrap_or_else(|| upower_object_type(0));
            if path == *display_path {
                let data = display_fields(&changed, &BTreeMap::new());
                if !data.is_empty() || !invalidated.is_empty() {
                    emit(
                        definition,
                        ingress,
                        "display-state-changed",
                        path.clone(),
                        ObjectType::new("display-device").expect("static object type"),
                        EventKind::Change,
                        data,
                        invalidated,
                    );
                }
                return MessageOutcome::Continue;
            }
            if object_type.as_str() == "line-power" {
                let data = line_power_fields(&changed);
                emit(
                    definition,
                    ingress,
                    "line-power-changed",
                    path.clone(),
                    object_type,
                    EventKind::Change,
                    data,
                    invalidated,
                );
            } else {
                let data = device_fields(&changed, &object_type);
                if !data.is_empty() || !invalidated.is_empty() {
                    emit(
                        definition,
                        ingress,
                        "device-state-changed",
                        path.clone(),
                        object_type,
                        EventKind::Change,
                        data,
                        invalidated,
                    );
                }
            }
            MessageOutcome::Continue
        }
        Some("DeviceRemoved") => {
            if let Ok(path) = message.body().deserialize::<zbus::OwnedObjectPath>() {
                let path = path.to_string();
                device_types.remove(&path);
                emit(
                    definition,
                    ingress,
                    "device-removed",
                    path,
                    upower_object_type(0),
                    EventKind::Removed,
                    EventData::new(),
                    Vec::new(),
                );
            }
            MessageOutcome::Continue
        }
        _ => MessageOutcome::Continue,
    }
}

#[allow(clippy::too_many_arguments)]
fn emit(
    definition: &BeaconDefinition,
    ingress: &IngressHandle,
    event: &str,
    path: String,
    object_type: ObjectType,
    kind: EventKind,
    data: EventData,
    invalidated: Vec<String>,
) {
    let Ok(name) = EventName::new(event) else {
        return;
    };
    let Ok(object) = ObjectId::new(path) else {
        tracing::warn!(
            beacon = %definition.name,
            event,
            "UPower object identity was rejected"
        );
        return;
    };
    let event = Event::new(
        definition.name.clone(),
        name,
        Some(object),
        Some(object_type),
        kind,
        data,
        Instant::now(),
    );
    if let Err(error) = definition.descriptor.validate_event(&event) {
        tracing::warn!(
            beacon = %definition.name,
            %error,
            "UPower Event did not match the catalogue"
        );
        return;
    }
    let event_name = event.name.to_string();
    let envelope = EventEnvelope::new(event, definition.generation);
    let envelope = if invalidated.is_empty() {
        envelope
    } else {
        envelope.with_invalidated(invalidated)
    };
    if !ingress.try_event(envelope) {
        tracing::warn!(
            beacon = %definition.name,
            event = event_name.as_str(),
            "UPower Event was dropped by ingress limits"
        );
    }
}

fn snapshot_events(
    definition: &BeaconDefinition,
    snapshot: &Snapshot,
    kind: EventKind,
) -> Vec<EventEnvelope> {
    let mut events = Vec::new();
    for (path, properties) in &snapshot.devices {
        let object_type = device_type(properties);
        events.push(make_envelope(
            definition,
            "device-added",
            path.clone(),
            object_type.clone(),
            if kind == EventKind::Resync {
                EventKind::Resync
            } else {
                EventKind::Snapshot
            },
            device_added_fields(properties),
            Vec::new(),
        ));
        if object_type.as_str() == "line-power" {
            events.push(make_envelope(
                definition,
                "line-power-changed",
                path.clone(),
                object_type,
                kind,
                line_power_fields(properties),
                Vec::new(),
            ));
        } else {
            events.push(make_envelope(
                definition,
                "device-state-changed",
                path.clone(),
                object_type,
                kind,
                device_fields(properties, &device_type(properties)),
                Vec::new(),
            ));
        }
    }
    events.push(make_envelope(
        definition,
        "display-state-changed",
        snapshot.display_path.clone(),
        ObjectType::new("display-device").expect("static object type"),
        kind,
        display_fields(&snapshot.display, &snapshot.root),
        Vec::new(),
    ));
    events.retain(|envelope| {
        definition
            .descriptor
            .validate_event(&envelope.event)
            .is_ok()
    });
    events
}

fn make_envelope(
    definition: &BeaconDefinition,
    event: &str,
    path: String,
    object_type: ObjectType,
    kind: EventKind,
    data: EventData,
    invalidated: Vec<String>,
) -> EventEnvelope {
    let event = Event::new(
        definition.name.clone(),
        EventName::new(event).expect("static UPower event name"),
        Some(ObjectId::new(path).expect("UPower returns valid object paths")),
        Some(object_type),
        kind,
        data,
        Instant::now(),
    );
    let envelope = EventEnvelope::new(event, definition.generation);
    if invalidated.is_empty() {
        envelope
    } else {
        envelope.with_invalidated(invalidated)
    }
}

fn observed_objects(snapshot: &Snapshot) -> BTreeSet<ObjectId> {
    let mut observed = BTreeSet::new();
    if let Ok(path) = ObjectId::new(snapshot.display_path.clone()) {
        observed.insert(path);
    }
    for path in snapshot.devices.keys() {
        if let Ok(path) = ObjectId::new(path.clone()) {
            observed.insert(path);
        }
    }
    observed
}

fn device_type(properties: &BTreeMap<String, OwnedVariant>) -> ObjectType {
    properties
        .get("Type")
        .and_then(|value| u32::try_from(value).ok())
        .map_or_else(|| upower_object_type(0), upower_object_type)
}

fn property<T>(
    properties: &BTreeMap<String, OwnedVariant>,
    name: &str,
    convert: impl FnOnce(&OwnedVariant) -> Option<T>,
) -> Option<T> {
    properties.get(name).and_then(convert)
}

fn display_fields(
    display: &BTreeMap<String, OwnedVariant>,
    root: &BTreeMap<String, OwnedVariant>,
) -> EventData {
    let mut data = EventData::new();
    if let Some(value) = property(display, "Percentage", |value| f64::try_from(value).ok()) {
        data.insert("Percentage".into(), FieldValue::F64(value));
    }
    if let Some(value) = property(display, "State", |value| {
        u32::try_from(value).ok().map(upower_state_name)
    }) {
        data.insert("State".into(), FieldValue::String(value.to_string()));
    }
    if let Some(value) = property(root, "OnBattery", |value| bool::try_from(value).ok()) {
        data.insert("system_on_battery".into(), FieldValue::Bool(value));
    }
    data
}

fn device_fields(
    properties: &BTreeMap<String, OwnedVariant>,
    object_type: &ObjectType,
) -> EventData {
    let mut data = EventData::new();
    if object_type.as_str() != "line-power" {
        if let Some(value) = property(properties, "Percentage", |value| f64::try_from(value).ok()) {
            data.insert("Percentage".into(), FieldValue::F64(value));
        }
        if let Some(value) = property(properties, "State", |value| {
            u32::try_from(value).ok().map(upower_state_name)
        }) {
            data.insert("State".into(), FieldValue::String(value.to_string()));
        }
    }
    if let Some(value) = property(properties, "IsPresent", |value| bool::try_from(value).ok()) {
        data.insert("IsPresent".into(), FieldValue::Bool(value));
    }
    if object_type.as_str() == "line-power" {
        if let Some(value) = property(properties, "Online", |value| bool::try_from(value).ok()) {
            data.insert("Online".into(), FieldValue::Bool(value));
        }
    } else if object_type.as_str() == "battery" || object_type.as_str() == "ups" {
        for name in ["TimeToEmpty", "TimeToFull"] {
            if let Some(value) = property(properties, name, |value| i64::try_from(value).ok()) {
                data.insert(name.into(), FieldValue::I64(value));
            }
        }
    } else {
        data.retain(|field, _| field == "IsPresent");
    }
    data
}

fn line_power_fields(properties: &BTreeMap<String, OwnedVariant>) -> EventData {
    let mut data = EventData::new();
    if let Some(value) = property(properties, "Online", |value| bool::try_from(value).ok()) {
        data.insert("Online".into(), FieldValue::Bool(value));
    }
    data
}

fn device_added_fields(properties: &BTreeMap<String, OwnedVariant>) -> EventData {
    let mut data = EventData::new();
    if let Some(value) = property(properties, "Type", |value| {
        u32::try_from(value).ok().map(upower_object_type)
    }) {
        data.insert("Type".into(), FieldValue::String(value.to_string()));
    }
    for name in ["Model", "NativePath"] {
        if let Some(value) = property(properties, name, |value| {
            owned_variant_to_field(value.try_clone().ok()?, &crate::event::FieldType::String).ok()
        }) {
            data.insert(name.into(), value);
        }
    }
    for name in ["PowerSupply", "IsPresent"] {
        if let Some(value) = property(properties, name, |value| bool::try_from(value).ok()) {
            data.insert(name.into(), FieldValue::Bool(value));
        }
    }
    if let Some(value) = property(properties, "Percentage", |value| f64::try_from(value).ok()) {
        data.insert("Percentage".into(), FieldValue::F64(value));
    }
    if let Some(value) = property(properties, "State", |value| {
        u32::try_from(value).ok().map(upower_state_name)
    }) {
        data.insert("State".into(), FieldValue::String(value.to_string()));
    }
    if let Some(value) = property(properties, "Online", |value| bool::try_from(value).ok()) {
        data.insert("Online".into(), FieldValue::Bool(value));
    }
    data
}

type PropertyChange = (String, String, BTreeMap<String, OwnedVariant>, Vec<String>);

fn parse_properties_changed(message: &Message) -> Option<PropertyChange> {
    let body = message.body();
    let (interface, changed, invalidated): (
        String,
        std::collections::HashMap<String, OwnedVariant>,
        Vec<String>,
    ) = body.deserialize().ok()?;
    let path = message.header().path()?.to_string();
    Some((path, interface, changed.into_iter().collect(), invalidated))
}

fn owner_change(message: &Message) -> Option<(String, String)> {
    if message.header().member().map(|member| member.as_str()) != Some("NameOwnerChanged") {
        return None;
    }
    message
        .body()
        .deserialize::<(String, String, String)>()
        .ok()
        .map(|(service, _old, new)| (service, new))
}

/// Return the display object path for diagnostics and tests.
#[must_use]
pub fn display_path() -> &'static str {
    DISPLAY_FALLBACK
}

/// Return the UPower service name.
#[must_use]
pub fn service() -> &'static str {
    SERVICE
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::time::Instant;

    use zbus::OwnedVariant;

    use super::*;
    use crate::config::BeaconConfig;
    use crate::event::catalogue::upower_descriptor;
    use crate::event::SourceId;
    use crate::runtime::ingress::Ingress;

    fn owned(value: impl Into<zbus::Variant<'static>>) -> OwnedVariant {
        OwnedVariant::try_from(value.into()).expect("owned variant")
    }

    fn definition() -> BeaconDefinition {
        BeaconDefinition {
            name: SourceId::new("upower").expect("source"),
            description: String::new(),
            enabled: true,
            beacon_type: "upower".into(),
            descriptor: Arc::new(upower_descriptor()),
            config: BeaconConfig::Upower,
            generation: 2,
        }
    }

    #[test]
    fn state_and_device_types_are_normalized() {
        let mut properties = BTreeMap::new();
        properties.insert("Type".to_string(), owned(2_u32));
        assert_eq!(device_type(&properties).as_str(), "battery");
        properties.insert("Type".to_string(), owned(99_u32));
        assert_eq!(device_type(&properties).as_str(), "other");
    }

    #[test]
    fn display_and_device_fields_are_typed() {
        let mut display = BTreeMap::new();
        display.insert("Percentage".to_string(), owned(14.5_f64));
        display.insert("State".to_string(), owned(2_u32));
        let mut root = BTreeMap::new();
        root.insert("OnBattery".to_string(), owned(true));
        let fields = display_fields(&display, &root);
        assert_eq!(fields.get("Percentage"), Some(&FieldValue::F64(14.5)));
        assert_eq!(
            fields.get("State"),
            Some(&FieldValue::String("discharging".into()))
        );
        assert_eq!(
            fields.get("system_on_battery"),
            Some(&FieldValue::Bool(true))
        );

        let mut device = BTreeMap::new();
        device.insert("Type".to_string(), owned(2_u32));
        device.insert("Percentage".to_string(), owned(80.0_f64));
        device.insert("State".to_string(), owned(1_u32));
        device.insert("IsPresent".to_string(), owned(true));
        device.insert("TimeToEmpty".to_string(), owned(3600_i64));
        device.insert("Online".to_string(), owned(true));
        let fields = device_fields(&device, &upower_object_type(2));
        assert!(fields.contains_key("Percentage"));
        assert!(fields.contains_key("State"));
        assert!(fields.contains_key("IsPresent"));
        assert!(fields.contains_key("TimeToEmpty"));
        assert!(!fields.contains_key("Online"));

        let line = device_fields(&device, &upower_object_type(1));
        assert_eq!(line.get("Online"), Some(&FieldValue::Bool(true)));
        assert!(!line.contains_key("Percentage"));

        let added = device_added_fields(&device);
        assert_eq!(
            added.get("Type"),
            Some(&FieldValue::String("battery".into()))
        );
        assert_eq!(added.get("Online"), Some(&FieldValue::Bool(true)));

        assert_eq!(device_type(&BTreeMap::new()).as_str(), "other");
        let mut unknown = BTreeMap::new();
        unknown.insert("Percentage".to_string(), owned(50.0_f64));
        unknown.insert("IsPresent".to_string(), owned(true));
        let fields = device_fields(&unknown, &upower_object_type(6));
        assert_eq!(fields.get("IsPresent"), Some(&FieldValue::Bool(true)));
        assert!(!fields.contains_key("Percentage"));

        let mut added_properties = BTreeMap::new();
        added_properties.insert("Type".to_string(), owned(2_u32));
        added_properties.insert("Model".to_string(), owned("Model X"));
        added_properties.insert("NativePath".to_string(), owned("/dev/battery"));
        let added = device_added_fields(&added_properties);
        assert_eq!(
            added.get("Model"),
            Some(&FieldValue::String("Model X".into()))
        );
        assert_eq!(
            added.get("NativePath"),
            Some(&FieldValue::String("/dev/battery".into()))
        );
    }

    #[test]
    fn snapshot_events_are_within_the_catalogue() {
        let definition = definition();
        let mut snapshot = Snapshot {
            display_path: "/org/freedesktop/UPower/devices/DisplayDevice".into(),
            ..Snapshot::default()
        };
        snapshot
            .display
            .insert("Percentage".into(), owned(12.0_f64));
        snapshot.display.insert("State".into(), owned(2_u32));
        snapshot.root.insert("OnBattery".into(), owned(true));
        let mut battery = BTreeMap::new();
        battery.insert("Type".into(), owned(2_u32));
        battery.insert("Percentage".into(), owned(55.0_f64));
        snapshot.devices.insert("/dev/battery".into(), battery);
        let mut line = BTreeMap::new();
        line.insert("Type".into(), owned(1_u32));
        line.insert("Online".into(), owned(true));
        snapshot.devices.insert("/dev/line".into(), line);

        let events = snapshot_events(&definition, &snapshot, EventKind::Snapshot);
        assert!(events.len() >= 4);
        for envelope in &events {
            definition
                .descriptor
                .validate_event(&envelope.event)
                .expect("catalogue accepts snapshot");
            assert_eq!(envelope.generation, 2);
            let _ = envelope.event.estimated_bytes();
        }
        let observed = observed_objects(&snapshot);
        assert!(observed.contains(&ObjectId::new("/dev/battery").expect("object")));
        assert_eq!(display_path(), DISPLAY_FALLBACK);
        assert_eq!(service(), SERVICE);
    }

    fn owned_unique(name: &str) -> OwnedUniqueName {
        name.try_into().expect("unique name")
    }

    fn signal<B>(path: &str, interface: &str, member: &str, sender: &str, body: &B) -> Message
    where
        B: serde::Serialize + zbus::Type,
    {
        Message::signal(path, interface, member)
            .sender(sender)
            .build(body)
            .expect("signal")
    }

    #[test]
    fn match_rules_cover_properties_devices_and_owner_changes() {
        let rules = match_rules();
        assert_eq!(rules.len(), 4);
        let rules: Vec<MatchRule<'static>> =
            rules.into_iter().map(|rule| rule.expect("rule")).collect();
        assert!(rules
            .iter()
            .any(|rule| rule.member().map(|member| member.as_str()) == Some("PropertiesChanged")));
        assert!(rules
            .iter()
            .any(|rule| rule.member().map(|member| member.as_str()) == Some("DeviceAdded")));
        assert!(rules
            .iter()
            .any(|rule| rule.member().map(|member| member.as_str()) == Some("DeviceRemoved")));
        assert!(rules
            .iter()
            .any(|rule| rule.member().map(|member| member.as_str()) == Some("NameOwnerChanged")));
    }

    #[test]
    fn drift_merges_changed_and_invalidated_properties() {
        let owner = owned_unique(":1.42");
        let mut snapshot = Snapshot {
            display_path: "/display".into(),
            ..Snapshot::default()
        };
        snapshot.display.insert("State".into(), owned("charging"));
        snapshot.devices.insert("/battery".into(), BTreeMap::new());
        snapshot.root.insert("OnBattery".into(), owned(false));

        let display = signal(
            "/display",
            "org.freedesktop.DBus.Properties",
            "PropertiesChanged",
            ":1.42",
            &(
                DEVICE_INTERFACE,
                std::collections::HashMap::from([("Percentage".to_string(), owned(12.0_f64))]),
                vec!["State".to_string()],
            ),
        );
        assert!(merge_drift(&mut snapshot, &display, &owner));
        assert_eq!(snapshot.display.get("Percentage"), Some(&owned(12.0_f64)));
        assert!(!snapshot.display.contains_key("State"));
        assert_eq!(snapshot.drift, 1);

        let root = signal(
            ROOT_PATH,
            "org.freedesktop.DBus.Properties",
            "PropertiesChanged",
            ":1.42",
            &(
                ROOT_INTERFACE,
                std::collections::HashMap::from([("OnBattery".to_string(), owned(true))]),
                Vec::<String>::new(),
            ),
        );
        assert!(merge_drift(&mut snapshot, &root, &owner));
        assert_eq!(snapshot.root.get("OnBattery"), Some(&owned(true)));

        let added = signal(
            ROOT_PATH,
            ROOT_INTERFACE,
            "DeviceAdded",
            ":1.42",
            &zbus::OwnedObjectPath::try_from("/new").expect("path"),
        );
        assert!(merge_drift(&mut snapshot, &added, &owner));
        assert!(snapshot.devices.contains_key("/new"));

        let removed = signal(
            ROOT_PATH,
            ROOT_INTERFACE,
            "DeviceRemoved",
            ":1.42",
            &zbus::OwnedObjectPath::try_from("/new").expect("path"),
        );
        assert!(merge_drift(&mut snapshot, &removed, &owner));
        assert!(!snapshot.devices.contains_key("/new"));

        let same_owner = signal(
            "/org/freedesktop/DBus",
            "org.freedesktop.DBus",
            "NameOwnerChanged",
            "org.freedesktop.DBus",
            &(SERVICE.to_string(), String::new(), ":1.42".to_string()),
        );
        assert!(merge_drift(&mut snapshot, &same_owner, &owner));
        let changed_owner = signal(
            "/org/freedesktop/DBus",
            "org.freedesktop.DBus",
            "NameOwnerChanged",
            "org.freedesktop.DBus",
            &(
                SERVICE.to_string(),
                ":1.42".to_string(),
                ":1.99".to_string(),
            ),
        );
        assert!(!merge_drift(&mut snapshot, &changed_owner, &owner));
        assert!(merge_drift(&mut snapshot, &display, &owned_unique(":1.99")));
    }

    #[test]
    fn properties_changed_and_owner_change_parsers_are_strict() {
        let message = signal(
            "/display",
            "org.freedesktop.DBus.Properties",
            "PropertiesChanged",
            ":1.1",
            &(
                DEVICE_INTERFACE,
                std::collections::HashMap::from([("Percentage".to_string(), owned(4.0_f64))]),
                vec!["State".to_string()],
            ),
        );
        let parsed = parse_properties_changed(&message).expect("parsed");
        assert_eq!(parsed.0, "/display");
        assert_eq!(parsed.1, DEVICE_INTERFACE);
        assert!(parsed.2.contains_key("Percentage"));
        assert_eq!(parsed.3, vec!["State".to_string()]);

        let invalid = signal(
            "/display",
            "org.freedesktop.DBus.Properties",
            "PropertiesChanged",
            ":1.1",
            &(1_u32,),
        );
        assert!(parse_properties_changed(&invalid).is_none());
        assert!(owner_change(&message).is_none());

        let owner = signal(
            "/org/freedesktop/DBus",
            "org.freedesktop.DBus",
            "NameOwnerChanged",
            "org.freedesktop.DBus",
            &(SERVICE.to_string(), String::new(), ":1.7".to_string()),
        );
        assert_eq!(
            owner_change(&owner),
            Some((SERVICE.to_string(), ":1.7".to_string()))
        );
    }

    fn ingress() -> (Ingress, IngressHandle) {
        Ingress::new(
            crate::config::IngressSettings {
                max_events_per_beacon: 32,
                max_bytes_per_beacon: 65_536,
            },
            32,
        )
    }

    fn change(
        path: &str,
        interface: &str,
        sender: &str,
        changed: BTreeMap<String, OwnedVariant>,
        invalidated: Vec<String>,
    ) -> Message {
        signal(
            path,
            "org.freedesktop.DBus.Properties",
            "PropertiesChanged",
            sender,
            &(interface, changed, invalidated),
        )
    }

    #[tokio::test]
    async fn owner_and_sender_checks_are_strict() {
        let definition = definition();
        let statuses = StatusRegistry::new();
        statuses.ensure(&definition, true);
        let owner = owned_unique(":1.42");
        let other = change(
            "/org/freedesktop/UPower/devices/DisplayDevice",
            DEVICE_INTERFACE,
            ":1.42",
            BTreeMap::from([("Percentage".to_string(), owned(10.0_f64))]),
            Vec::new(),
        );
        assert!(owner_outcome(&definition, &statuses, &owner, &other).is_none());
        let wrong = change(
            "/org/freedesktop/UPower/devices/DisplayDevice",
            DEVICE_INTERFACE,
            ":1.99",
            BTreeMap::from([("Percentage".to_string(), owned(10.0_f64))]),
            Vec::new(),
        );
        assert!(matches!(
            owner_outcome(&definition, &statuses, &owner, &wrong),
            Some(MessageOutcome::Continue)
        ));

        let unrelated = signal(
            "/org/freedesktop/DBus",
            "org.freedesktop.DBus",
            "NameOwnerChanged",
            "org.freedesktop.DBus",
            &("org.other".to_string(), String::new(), ":1.7".to_string()),
        );
        assert!(matches!(
            owner_outcome(&definition, &statuses, &owner, &unrelated),
            Some(MessageOutcome::Continue)
        ));
        let same = signal(
            "/org/freedesktop/DBus",
            "org.freedesktop.DBus",
            "NameOwnerChanged",
            "org.freedesktop.DBus",
            &(SERVICE.to_string(), String::new(), ":1.42".to_string()),
        );
        assert!(matches!(
            owner_outcome(&definition, &statuses, &owner, &same),
            Some(MessageOutcome::Continue)
        ));
        let vanished = signal(
            "/org/freedesktop/DBus",
            "org.freedesktop.DBus",
            "NameOwnerChanged",
            "org.freedesktop.DBus",
            &(SERVICE.to_string(), ":1.42".to_string(), String::new()),
        );
        assert!(matches!(
            owner_outcome(&definition, &statuses, &owner, &vanished),
            Some(MessageOutcome::Restart)
        ));
        assert_eq!(
            statuses.get("upower").map(|status| status.state),
            Some(crate::beacon::lifecycle::LifecycleState::Degraded)
        );
    }

    #[tokio::test]
    async fn signal_changes_emit_catalogue_compatible_events() {
        let definition = definition();
        let (mut ingress, handle) = ingress();
        let mut display_path = DISPLAY_FALLBACK.to_string();
        let mut device_types = BTreeMap::new();

        let root = change(
            ROOT_PATH,
            ROOT_INTERFACE,
            ":1.42",
            BTreeMap::from([("OnBattery".to_string(), owned(true))]),
            Vec::new(),
        );
        assert!(matches!(
            handle_signal(
                &definition,
                &handle,
                &mut display_path,
                &mut device_types,
                &root
            ),
            MessageOutcome::Continue
        ));
        let notice = ingress.recv().await.expect("root event");
        let SourceNotice::Event(envelope) = notice else {
            panic!("expected event");
        };
        assert_eq!(envelope.event.name.as_str(), "display-state-changed");
        assert_eq!(
            envelope.event.data.get("system_on_battery"),
            Some(&FieldValue::Bool(true))
        );

        let display = change(
            &display_path,
            DEVICE_INTERFACE,
            ":1.42",
            BTreeMap::from([
                ("Percentage".to_string(), owned(9.0_f64)),
                ("State".to_string(), owned(2_u32)),
            ]),
            vec!["State".to_string()],
        );
        assert!(matches!(
            handle_signal(
                &definition,
                &handle,
                &mut display_path,
                &mut device_types,
                &display
            ),
            MessageOutcome::Continue
        ));
        let notice = ingress.recv().await.expect("display event");
        let SourceNotice::Event(envelope) = notice else {
            panic!("expected event");
        };
        assert_eq!(envelope.invalidated, vec!["State".to_string()]);
        assert_eq!(
            envelope.event.data.get("Percentage"),
            Some(&FieldValue::F64(9.0))
        );

        let battery = change(
            "/battery",
            DEVICE_INTERFACE,
            ":1.42",
            BTreeMap::from([
                ("Type".to_string(), owned(2_u32)),
                ("Percentage".to_string(), owned(40.0_f64)),
                ("IsPresent".to_string(), owned(true)),
                ("TimeToFull".to_string(), owned(120_i64)),
            ]),
            Vec::new(),
        );
        assert!(matches!(
            handle_signal(
                &definition,
                &handle,
                &mut display_path,
                &mut device_types,
                &battery
            ),
            MessageOutcome::Continue
        ));
        let notice = ingress.recv().await.expect("battery event");
        let SourceNotice::Event(envelope) = notice else {
            panic!("expected event");
        };
        assert_eq!(envelope.event.name.as_str(), "device-state-changed");
        assert_eq!(
            envelope
                .event
                .object_type
                .as_ref()
                .map(|value| value.as_str()),
            Some("battery")
        );
        assert_eq!(
            envelope.event.data.get("TimeToFull"),
            Some(&FieldValue::I64(120))
        );

        let line = change(
            "/line",
            DEVICE_INTERFACE,
            ":1.42",
            BTreeMap::from([
                ("Type".to_string(), owned(1_u32)),
                ("Online".to_string(), owned(true)),
            ]),
            Vec::new(),
        );
        assert!(matches!(
            handle_signal(
                &definition,
                &handle,
                &mut display_path,
                &mut device_types,
                &line
            ),
            MessageOutcome::Continue
        ));
        let notice = ingress.recv().await.expect("line event");
        let SourceNotice::Event(envelope) = notice else {
            panic!("expected event");
        };
        assert_eq!(envelope.event.name.as_str(), "line-power-changed");
        assert_eq!(
            envelope.event.data.get("Online"),
            Some(&FieldValue::Bool(true))
        );

        let ignored = change(
            "/other",
            "org.example.Other",
            ":1.42",
            BTreeMap::new(),
            Vec::new(),
        );
        assert!(matches!(
            handle_signal(
                &definition,
                &handle,
                &mut display_path,
                &mut device_types,
                &ignored
            ),
            MessageOutcome::Continue
        ));
        let invalid = Message::signal(
            ROOT_PATH,
            "org.freedesktop.DBus.Properties",
            "PropertiesChanged",
        )
        .sender(":1.42")
        .build(&(1_u32,))
        .expect("message");
        assert!(matches!(
            handle_signal(
                &definition,
                &handle,
                &mut display_path,
                &mut device_types,
                &invalid
            ),
            MessageOutcome::Continue
        ));

        let removed = signal(
            ROOT_PATH,
            ROOT_INTERFACE,
            "DeviceRemoved",
            ":1.42",
            &zbus::OwnedObjectPath::try_from("/line").expect("path"),
        );
        assert!(matches!(
            handle_signal(
                &definition,
                &handle,
                &mut display_path,
                &mut device_types,
                &removed
            ),
            MessageOutcome::Continue
        ));
        let notice = ingress.recv().await.expect("removed event");
        let SourceNotice::Event(envelope) = notice else {
            panic!("expected event");
        };
        assert_eq!(envelope.event.name.as_str(), "device-removed");
        assert_eq!(envelope.event.kind, EventKind::Removed);

        let unknown = signal(
            "/org/freedesktop/UPower",
            "org.example.Other",
            "Other",
            ":1.42",
            &(),
        );
        assert!(matches!(
            handle_signal(
                &definition,
                &handle,
                &mut display_path,
                &mut device_types,
                &unknown
            ),
            MessageOutcome::Continue
        ));
    }

    #[test]
    fn invalidated_fields_and_unknown_properties_are_empty() {
        let fields = display_fields(&BTreeMap::new(), &BTreeMap::new());
        assert!(fields.is_empty());
        assert!(line_power_fields(&BTreeMap::new()).is_empty());
        let type_field = crate::event::FieldType::String;
        assert!(owned_variant_to_field(owned("x"), &type_field).is_ok());
        assert!(EventName::new("display-state-changed").is_ok());
        let _ = Instant::now();
    }

    #[tokio::test]
    async fn discovery_and_message_handling_use_the_live_bus() {
        let bus = crate::beacon::dbus::test_bus::start();
        let connection = crate::beacon::dbus::test_bus::connect(&bus).await;
        let error = discover(&connection).await.expect_err("missing UPower");
        assert!(error.contains("EnumerateDevices"));

        let definition = definition();
        let statuses = StatusRegistry::new();
        statuses.ensure(&definition, true);
        let (_ingress, handle) = ingress();
        let owner = owned_unique(":1.42");
        let mut display_path = "/org/freedesktop/UPower/devices/DisplayDevice".to_string();
        let mut device_types = BTreeMap::new();

        let change = change(
            &display_path,
            DEVICE_INTERFACE,
            owner.as_str(),
            BTreeMap::from([("Percentage".to_string(), owned(9.0_f64))]),
            Vec::new(),
        );
        assert!(matches!(
            handle_message(
                &connection,
                &definition,
                &handle,
                &statuses,
                &owner,
                &mut display_path,
                &mut device_types,
                &change
            )
            .await,
            MessageOutcome::Continue
        ));

        let added = signal(
            ROOT_PATH,
            ROOT_INTERFACE,
            "DeviceAdded",
            owner.as_str(),
            &zbus::OwnedObjectPath::try_from("/org/freedesktop/UPower/devices/battery_BAT0")
                .expect("path"),
        );
        assert!(matches!(
            handle_message(
                &connection,
                &definition,
                &handle,
                &statuses,
                &owner,
                &mut display_path,
                &mut device_types,
                &added
            )
            .await,
            MessageOutcome::Continue
        ));

        let malformed = signal(
            ROOT_PATH,
            ROOT_INTERFACE,
            "DeviceAdded",
            owner.as_str(),
            &42_u32,
        );
        assert!(matches!(
            handle_message(
                &connection,
                &definition,
                &handle,
                &statuses,
                &owner,
                &mut display_path,
                &mut device_types,
                &malformed
            )
            .await,
            MessageOutcome::Continue
        ));
    }
}
