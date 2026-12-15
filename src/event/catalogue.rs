//! Event catalogues and Beacon state capabilities.
//!
//! A Beacon declares exactly which Events and fields it can publish and which
//! source fields it can synchronize. Receivers are validated against this
//! catalogue before a configuration is activated.

use std::collections::{BTreeMap, BTreeSet};

use super::ids::{EventName, ObjectType, SourceId};
use super::model::{Event, EventError, EventKind};
use super::value::{FieldType, ValueError};

/// Declared shape and object selection of one Event name.
#[derive(Debug, Clone)]
pub struct EventDescriptor {
    /// Event kinds accepted for this name.
    pub kinds: BTreeSet<EventKind>,
    /// Declared payload fields and their exact types.
    pub fields: BTreeMap<String, FieldType>,
    /// Object types accepted for this Event. Empty means any normalized type.
    pub object_types: BTreeSet<ObjectType>,
    /// Whether the Event must carry an object identifier.
    pub requires_object: bool,
}

impl EventDescriptor {
    /// Create a descriptor.
    #[must_use]
    pub fn new(
        kinds: impl IntoIterator<Item = EventKind>,
        fields: BTreeMap<String, FieldType>,
        object_types: impl IntoIterator<Item = ObjectType>,
        requires_object: bool,
    ) -> Self {
        Self {
            kinds: kinds.into_iter().collect(),
            fields,
            object_types: object_types.into_iter().collect(),
            requires_object,
        }
    }

    /// Return the declared type of a field.
    #[must_use]
    pub fn field_type(&self, field: &str) -> Option<&FieldType> {
        self.fields.get(field)
    }
}

/// State fields retained by object type for a state-capable Beacon.
#[derive(Debug, Clone, Default)]
pub struct StateFieldCatalogue {
    /// Fields available for each normalized object type.
    pub by_object_type: BTreeMap<ObjectType, BTreeMap<String, FieldType>>,
}

impl StateFieldCatalogue {
    /// Return the declared type of a state field for an object type.
    ///
    /// When `object_type` is absent the field is accepted if every declared
    /// object type that defines the field uses the same type. This keeps
    /// validation strict without inventing cross-object conversions.
    #[must_use]
    pub fn field_type(&self, object_type: Option<&ObjectType>, field: &str) -> Option<&FieldType> {
        if let Some(object_type) = object_type {
            return self
                .by_object_type
                .get(object_type)
                .and_then(|fields| fields.get(field));
        }
        let mut selected: Option<&FieldType> = None;
        for fields in self.by_object_type.values() {
            if let Some(field_type) = fields.get(field) {
                if let Some(existing) = selected {
                    if existing != field_type {
                        return None;
                    }
                } else {
                    selected = Some(field_type);
                }
            }
        }
        selected
    }

    /// Return whether the field exists for at least one object type.
    #[must_use]
    pub fn contains_field(&self, field: &str) -> bool {
        self.field_type(None, field).is_some()
    }

    /// Return the union of state fields and their agreed types.
    #[must_use]
    pub fn union_fields(&self) -> BTreeMap<String, FieldType> {
        let mut union = BTreeMap::new();
        for fields in self.by_object_type.values() {
            for (field, field_type) in fields {
                union
                    .entry(field.clone())
                    .and_modify(|existing: &mut FieldType| {
                        // Conflicting types are retained as the first type;
                        // field_type(None, ..) rejects the ambiguity so the
                        // compiler emits a diagnostic instead of guessing.
                        let _ = existing;
                    })
                    .or_insert_with(|| field_type.clone());
            }
        }
        union
    }

    /// Return the union of object types.
    #[must_use]
    pub fn object_types(&self) -> BTreeSet<ObjectType> {
        self.by_object_type.keys().cloned().collect()
    }
}

/// Declared source-state capability.
#[derive(Debug, Clone)]
pub enum StateCapability {
    /// No state snapshots or resynchronization.
    Stateless,
    /// Selective scalar state can be retained and synchronized.
    Snapshot(StateFieldCatalogue),
}

impl StateCapability {
    /// Return the state field catalogue, if state is supported.
    #[must_use]
    pub fn catalogue(&self) -> Option<&StateFieldCatalogue> {
        match self {
            Self::Stateless => None,
            Self::Snapshot(catalogue) => Some(catalogue),
        }
    }

    /// Return whether state can be retained.
    #[must_use]
    pub fn is_stateful(&self) -> bool {
        matches!(self, Self::Snapshot(_))
    }
}

/// A configured Beacon's complete capabilities.
#[derive(Debug, Clone)]
pub struct BeaconDescriptor {
    /// Beacon type name, for diagnostics and `firedctl beacon-types`.
    pub beacon_type: String,
    /// Published Events.
    pub events: BTreeMap<EventName, EventDescriptor>,
    /// Source state capability.
    pub state: StateCapability,
}

impl BeaconDescriptor {
    /// Create a descriptor.
    #[must_use]
    pub fn new(
        beacon_type: impl Into<String>,
        events: BTreeMap<EventName, EventDescriptor>,
        state: StateCapability,
    ) -> Self {
        Self {
            beacon_type: beacon_type.into(),
            events,
            state,
        }
    }

    /// Look up one event by name.
    #[must_use]
    pub fn event(&self, name: &EventName) -> Option<&EventDescriptor> {
        self.events.get(name)
    }

    /// Validate an Event against this catalogue.
    ///
    /// # Errors
    ///
    /// Returns an [`EventError`] when the event name, kind, object identity,
    /// field name, or field type is unsupported.
    pub fn validate_event(&self, event: &Event) -> Result<(), EventError> {
        let descriptor = self
            .events
            .get(&event.name)
            .ok_or_else(|| EventError::UnknownEvent {
                source_name: event.source.to_string(),
                event: event.name.to_string(),
            })?;
        if !descriptor.kinds.contains(&event.kind) {
            return Err(EventError::UnknownEvent {
                source_name: event.source.to_string(),
                event: event.name.to_string(),
            });
        }
        if descriptor.requires_object && event.object.is_none() {
            return Err(EventError::MissingObject {
                event: event.name.to_string(),
            });
        }
        if let Some(object_type) = &event.object_type {
            if !descriptor.object_types.is_empty() && !descriptor.object_types.contains(object_type)
            {
                return Err(EventError::ObjectType {
                    object_type: object_type.to_string(),
                    event: event.name.to_string(),
                });
            }
        }
        for (field, value) in &event.data {
            let Some(field_type) = descriptor.field_type(field) else {
                return Err(EventError::UnknownField {
                    source_name: event.source.to_string(),
                    event: event.name.to_string(),
                    field: field.clone(),
                });
            };
            if !value.matches_type(field_type) {
                return Err(EventError::FieldType {
                    field: field.clone(),
                    actual: value.type_name(),
                    expected: field_type.to_string(),
                });
            }
        }
        Ok(())
    }

    /// Return the declared state field type for an object type.
    #[must_use]
    pub fn state_field_type(
        &self,
        object_type: Option<&ObjectType>,
        field: &str,
    ) -> Option<&FieldType> {
        self.state
            .catalogue()
            .and_then(|catalogue| catalogue.field_type(object_type, field))
    }
}

/// Human-readable built-in Beacon type information for the CLI.
#[derive(Debug, Clone)]
pub struct BeaconTypeInfo {
    /// Type name.
    pub name: String,
    /// One-line description.
    pub description: String,
    /// Event catalogue and state capability, where statically describable.
    pub descriptor: BeaconDescriptor,
}

fn object_type(name: &str) -> ObjectType {
    ObjectType::new(name).expect("static object type is valid")
}

fn field(name: &str, field_type: FieldType) -> (String, FieldType) {
    (name.to_string(), field_type)
}

fn upower_state_catalogue() -> StateFieldCatalogue {
    let mut catalogue = StateFieldCatalogue::default();
    catalogue.by_object_type.insert(
        object_type("display-device"),
        BTreeMap::from([
            field("Percentage", FieldType::F64),
            field("State", FieldType::String),
            field("system_on_battery", FieldType::Bool),
        ]),
    );
    for name in ["battery", "ups"] {
        catalogue.by_object_type.insert(
            object_type(name),
            BTreeMap::from([
                field("Percentage", FieldType::F64),
                field("State", FieldType::String),
                field("IsPresent", FieldType::Bool),
                field("TimeToEmpty", FieldType::I64),
                field("TimeToFull", FieldType::I64),
            ]),
        );
    }
    catalogue.by_object_type.insert(
        object_type("line-power"),
        BTreeMap::from([
            field("Online", FieldType::Bool),
            field("IsPresent", FieldType::Bool),
        ]),
    );
    catalogue
}

/// Return the built-in UPower descriptor.
///
/// The descriptor is a compile-time catalogue. It contains no connection or
/// mutable runtime state.
#[must_use]
pub fn upower_descriptor() -> BeaconDescriptor {
    let all_device_types = [
        "display-device",
        "battery",
        "line-power",
        "ups",
        "mouse",
        "keyboard",
        "touchpad",
        "headset",
        "computer",
        "other",
    ]
    .into_iter()
    .map(object_type);

    let mut events = BTreeMap::new();
    events.insert(
        EventName::new("display-state-changed").expect("static"),
        EventDescriptor::new(
            [EventKind::Change, EventKind::Snapshot, EventKind::Resync],
            BTreeMap::from([
                field("Percentage", FieldType::F64),
                field("State", FieldType::String),
                field("system_on_battery", FieldType::Bool),
            ]),
            [object_type("display-device")],
            true,
        ),
    );
    events.insert(
        EventName::new("device-state-changed").expect("static"),
        EventDescriptor::new(
            [EventKind::Change, EventKind::Snapshot, EventKind::Resync],
            BTreeMap::from([
                field("Percentage", FieldType::F64),
                field("State", FieldType::String),
                field("Online", FieldType::Bool),
                field("IsPresent", FieldType::Bool),
                field("TimeToEmpty", FieldType::I64),
                field("TimeToFull", FieldType::I64),
            ]),
            all_device_types.clone(),
            true,
        ),
    );
    events.insert(
        EventName::new("device-added").expect("static"),
        EventDescriptor::new(
            [EventKind::Added, EventKind::Snapshot],
            BTreeMap::from([
                field("Type", FieldType::String),
                field("Model", FieldType::String),
                field("NativePath", FieldType::String),
                field("PowerSupply", FieldType::Bool),
                field("IsPresent", FieldType::Bool),
                field("Percentage", FieldType::F64),
                field("State", FieldType::String),
                field("Online", FieldType::Bool),
            ]),
            all_device_types,
            true,
        ),
    );
    events.insert(
        EventName::new("device-removed").expect("static"),
        EventDescriptor::new([EventKind::Removed], BTreeMap::new(), [], true),
    );
    events.insert(
        EventName::new("line-power-changed").expect("static"),
        EventDescriptor::new(
            [EventKind::Change, EventKind::Snapshot, EventKind::Resync],
            BTreeMap::from([field("Online", FieldType::Bool)]),
            [object_type("line-power")],
            true,
        ),
    );
    BeaconDescriptor::new(
        "upower",
        events,
        StateCapability::Snapshot(upower_state_catalogue()),
    )
}

/// Return a descriptor for a configured generic D-Bus signal Beacon.
#[must_use]
pub fn dbus_signal_descriptor(
    event_name: &EventName,
    fields: BTreeMap<String, FieldType>,
) -> BeaconDescriptor {
    let descriptor = EventDescriptor::new([EventKind::Signal], fields, std::iter::empty(), false);
    BeaconDescriptor::new(
        "dbus_signal",
        BTreeMap::from([(event_name.clone(), descriptor)]),
        StateCapability::Stateless,
    )
}

/// Return a descriptor for a configured process producer.
pub fn process_descriptor(
    events: BTreeMap<EventName, (EventKind, BTreeMap<String, FieldType>)>,
) -> Result<BeaconDescriptor, EventError> {
    let mut catalogue = BTreeMap::new();
    for (name, (kind, fields)) in events {
        if !matches!(
            kind,
            EventKind::Signal | EventKind::Change | EventKind::Added | EventKind::Removed
        ) {
            return Err(EventError::Kind(kind.as_str().to_string()));
        }
        catalogue.insert(
            name.clone(),
            EventDescriptor::new([kind], fields, std::iter::empty(), false),
        );
    }
    Ok(BeaconDescriptor::new(
        "process",
        catalogue,
        StateCapability::Stateless,
    ))
}

/// Return built-in Beacon type summaries for `firedctl beacon-types`.
#[must_use]
pub fn builtin_beacon_types() -> Vec<BeaconTypeInfo> {
    let generic_signal = dbus_signal_descriptor(
        &EventName::new("configured-signal").expect("static"),
        BTreeMap::new(),
    );
    let process = process_descriptor(BTreeMap::from([(
        EventName::new("configured-event").expect("static"),
        (EventKind::Signal, BTreeMap::new()),
    )]))
    .expect("static process descriptor");
    vec![
        BeaconTypeInfo {
            name: "upower".to_string(),
            description: "UPower battery, line-power, and device events with selective state."
                .to_string(),
            descriptor: upower_descriptor(),
        },
        BeaconTypeInfo {
            name: "dbus_signal".to_string(),
            description: "One explicitly configured D-Bus signal with a typed argument mapping."
                .to_string(),
            descriptor: generic_signal,
        },
        BeaconTypeInfo {
            name: "process".to_string(),
            description: "A JSON Lines custom producer executed by fired.".to_string(),
            descriptor: process,
        },
    ]
}

/// Return whether a source name is one of the built-in Beacon type names.
#[must_use]
pub fn is_builtin_type(name: &str) -> bool {
    matches!(name, "upower" | "dbus_signal" | "process")
}

/// Validate a state field type declaration, returning a useful error.
///
/// # Errors
///
/// Returns [`ValueError`] when the type name is unsupported.
pub fn parse_state_field_type(name: &str) -> Result<FieldType, ValueError> {
    FieldType::parse(name)
}

/// Return a stable source identifier for diagnostics.
#[must_use]
pub fn source_id(name: &str) -> SourceId {
    SourceId::new(name).expect("validated source name")
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use super::*;
    use crate::event::ids::ObjectId;
    use crate::event::model::EventData;
    use crate::event::value::FieldValue;

    fn event(
        name: &str,
        kind: EventKind,
        object: Option<&str>,
        object_type: Option<&str>,
        data: EventData,
    ) -> Event {
        Event::new(
            SourceId::new("upower").expect("source"),
            EventName::new(name).expect("name"),
            object.map(|value| ObjectId::new(value).expect("object")),
            object_type.map(|value| ObjectType::new(value).expect("type")),
            kind,
            data,
            Instant::now(),
        )
    }

    #[test]
    fn upower_catalogue_accepts_documented_events() {
        let descriptor = upower_descriptor();
        assert!(descriptor.state.is_stateful());
        assert_eq!(descriptor.beacon_type, "upower");
        assert!(descriptor
            .event(&EventName::new("display-state-changed").expect("name"))
            .is_some());
        let mut data = EventData::new();
        data.insert("Percentage".into(), FieldValue::F64(14.0));
        data.insert("State".into(), FieldValue::String("discharging".into()));
        data.insert("system_on_battery".into(), FieldValue::Bool(true));
        descriptor
            .validate_event(&event(
                "display-state-changed",
                EventKind::Change,
                Some("/org/freedesktop/UPower/devices/DisplayDevice"),
                Some("display-device"),
                data,
            ))
            .expect("valid event");
        assert!(descriptor
            .state_field_type(
                Some(&ObjectType::new("display-device").expect("type")),
                "Percentage"
            )
            .is_some());
        assert!(descriptor.state_field_type(None, "Percentage").is_some());
        assert!(descriptor.state_field_type(None, "missing").is_none());
    }

    #[test]
    fn catalogue_rejects_unknown_events_kinds_objects_and_fields() {
        let descriptor = upower_descriptor();
        let base = || {
            event(
                "display-state-changed",
                EventKind::Change,
                Some("/d"),
                Some("display-device"),
                EventData::new(),
            )
        };
        let mut unknown = base();
        unknown.name = EventName::new("nope").expect("name");
        assert!(descriptor.validate_event(&unknown).is_err());

        let wrong_kind = event(
            "device-removed",
            EventKind::Change,
            Some("/d"),
            None,
            EventData::new(),
        );
        assert!(descriptor.validate_event(&wrong_kind).is_err());

        let no_object = event(
            "display-state-changed",
            EventKind::Change,
            None,
            Some("display-device"),
            EventData::new(),
        );
        assert!(matches!(
            descriptor.validate_event(&no_object),
            Err(EventError::MissingObject { .. })
        ));

        let wrong_type = event(
            "display-state-changed",
            EventKind::Change,
            Some("/d"),
            Some("line-power"),
            EventData::new(),
        );
        assert!(descriptor.validate_event(&wrong_type).is_err());

        let unknown_field = event(
            "display-state-changed",
            EventKind::Change,
            Some("/d"),
            Some("display-device"),
            EventData::from([("missing".to_string(), FieldValue::Bool(true))]),
        );
        assert!(descriptor.validate_event(&unknown_field).is_err());

        let wrong_value = event(
            "display-state-changed",
            EventKind::Change,
            Some("/d"),
            Some("display-device"),
            EventData::from([("Percentage".to_string(), FieldValue::String("14".into()))]),
        );
        assert!(descriptor.validate_event(&wrong_value).is_err());

        let no_type = event(
            "display-state-changed",
            EventKind::Change,
            Some("/d"),
            None,
            EventData::new(),
        );
        descriptor.validate_event(&no_type).expect("type optional");
    }

    #[test]
    fn state_catalogue_detects_ambiguous_types() {
        let mut catalogue = StateFieldCatalogue::default();
        catalogue.by_object_type.insert(
            ObjectType::new("a").expect("type"),
            BTreeMap::from([("x".into(), FieldType::F64)]),
        );
        assert!(catalogue.contains_field("x"));
        assert!(catalogue.field_type(None, "x").is_some());
        catalogue.by_object_type.insert(
            ObjectType::new("b").expect("type"),
            BTreeMap::from([("x".into(), FieldType::String)]),
        );
        assert!(catalogue.field_type(None, "x").is_none());
        assert!(!catalogue.contains_field("x"));
        assert_eq!(catalogue.union_fields().len(), 1);
        assert_eq!(catalogue.object_types().len(), 2);
        assert_eq!(catalogue.by_object_type.len(), 2);
    }

    #[test]
    fn generic_and_process_descriptors_are_stateless() {
        let signal = dbus_signal_descriptor(
            &EventName::new("window-opened").expect("name"),
            BTreeMap::from([("app_id".into(), FieldType::String)]),
        );
        assert!(!signal.state.is_stateful());
        assert!(signal.state.catalogue().is_none());
        assert!(!signal.state.is_stateful());
        assert_eq!(signal.beacon_type, "dbus_signal");

        let process = process_descriptor(BTreeMap::from([(
            EventName::new("window-opened").expect("name"),
            (
                EventKind::Signal,
                BTreeMap::from([("app_id".into(), FieldType::String)]),
            ),
        )]))
        .expect("process");
        assert!(!process.state.is_stateful());
        assert!(process_descriptor(BTreeMap::from([(
            EventName::new("bad").expect("name"),
            (EventKind::Snapshot, BTreeMap::new()),
        )]))
        .is_err());

        let generic = dbus_signal_descriptor(
            &EventName::new("configured-signal").expect("name"),
            BTreeMap::new(),
        );
        assert!(generic
            .event(&EventName::new("configured-signal").expect("name"))
            .is_some());
    }

    #[test]
    fn builtins_and_helpers_are_available() {
        let types = builtin_beacon_types();
        assert_eq!(types.len(), 3);
        assert!(types.iter().any(|info| info.name == "upower"));
        assert!(is_builtin_type("upower"));
        assert!(!is_builtin_type("nope"));
        assert_eq!(parse_state_field_type("f64").expect("type"), FieldType::F64);
        assert!(parse_state_field_type("nope").is_err());
        assert_eq!(source_id("x").as_str(), "x");
        let descriptor = upower_descriptor();
        assert!(descriptor
            .event(&EventName::new("device-added").expect("name"))
            .is_some());
        assert!(descriptor
            .event(&EventName::new("device-removed").expect("name"))
            .is_some());
        assert!(descriptor
            .event(&EventName::new("line-power-changed").expect("name"))
            .is_some());
        assert!(descriptor
            .event(&EventName::new("device-state-changed").expect("name"))
            .is_some());
    }

    #[test]
    fn event_descriptor_field_lookup() {
        let descriptor = EventDescriptor::new(
            [EventKind::Signal],
            BTreeMap::from([("x".into(), FieldType::Bool)]),
            [],
            false,
        );
        assert_eq!(descriptor.field_type("x"), Some(&FieldType::Bool));
        assert_eq!(descriptor.field_type("y"), None);
        assert!(descriptor.kinds.contains(&EventKind::Signal));
    }
}
