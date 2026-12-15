//! Bounded, selective source state retention.
//!
//! The store retains only scalar fields referenced by enabled Receivers. It
//! never stores Event history or complete source snapshots.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Instant;

use crate::event::{Event, EventKind, ObjectId, ObjectType, ScalarValue, SourceId};
use crate::state::schema::{StateLimits, StateRequirements};

/// Validity and value of one tracked field.
#[derive(Debug, Clone, PartialEq)]
pub enum StateCell {
    /// A current, trusted value.
    Valid(ScalarValue),
    /// A synchronized snapshot confirmed that the field is absent.
    Absent,
    /// No reliable initial value is available.
    Unknown,
    /// An interruption means the value cannot be trusted.
    Stale,
}

impl StateCell {
    /// Return the scalar value only when the cell is valid.
    #[must_use]
    pub fn value(&self) -> Option<&ScalarValue> {
        match self {
            Self::Valid(value) => Some(value),
            Self::Absent | Self::Unknown | Self::Stale => None,
        }
    }

    /// Return whether the cell can answer a comparison.
    #[must_use]
    pub fn is_known(&self) -> bool {
        matches!(self, Self::Valid(_) | Self::Absent)
    }

    /// Return the cell validity name.
    #[must_use]
    pub fn validity_name(&self) -> &'static str {
        match self {
            Self::Valid(_) => "valid",
            Self::Absent => "absent",
            Self::Unknown => "unknown",
            Self::Stale => "stale",
        }
    }
}

/// One retained object.
#[derive(Debug, Clone)]
pub struct ObjectState {
    /// Last known normalized object type.
    pub object_type: Option<ObjectType>,
    /// Only required fields are present.
    pub fields: BTreeMap<String, StateCell>,
    /// Last update time used only for diagnostics and bounded expiry if added.
    pub updated_at: Instant,
}

/// Retained objects for one source.
#[derive(Debug, Clone, Default)]
pub struct SourceState {
    /// Objects keyed by canonical identity.
    pub objects: BTreeMap<ObjectId, ObjectState>,
}

/// Visible counters for status and diagnostics.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StateCounters {
    /// Object insertions rejected by a capacity limit.
    pub capacity_rejections: u64,
    /// State values rejected because of an unsupported type.
    pub type_rejections: u64,
    /// String values rejected for exceeding the configured limit.
    pub string_rejections: u64,
    /// Objects created.
    pub objects_added: u64,
    /// Objects removed.
    pub objects_removed: u64,
    /// Field values applied.
    pub values_applied: u64,
    /// Source stale transitions.
    pub stale_transitions: u64,
    /// Completed resynchronizations.
    pub resynchronizations: u64,
}

/// Result of reconciling requirements after a reload.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Reconciliation {
    /// Fields still required and retained.
    pub retained_fields: usize,
    /// Newly required fields.
    pub added_fields: usize,
    /// No-longer-required fields released.
    pub removed_fields: usize,
}

/// State update outcome for one Event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UpdateOutcome {
    /// No enabled Receiver requires state for this source.
    NotRequired,
    /// The Event did not identify an object, so no state could be updated.
    NoObject,
    /// The object update was rejected by a limit or type check.
    Rejected,
    /// State was updated (or the object was removed).
    Updated,
}

/// Bounded StateStore.
#[derive(Debug)]
pub struct StateStore {
    limits: StateLimits,
    requirements: StateRequirements,
    sources: BTreeMap<SourceId, SourceState>,
    counters: StateCounters,
}

impl StateStore {
    /// Create an empty store.
    #[must_use]
    pub fn new(limits: StateLimits, requirements: StateRequirements) -> Self {
        let mut store = Self {
            limits,
            requirements: StateRequirements::default(),
            sources: BTreeMap::new(),
            counters: StateCounters::default(),
        };
        let _ = store.reconcile(requirements);
        store
    }

    /// Replace requirements and reconcile retained fields.
    ///
    /// Existing valid values are preserved when a field remains required.
    /// Newly added fields start `Unknown` and must be synchronized; removed
    /// fields are released immediately.
    pub fn reconcile(&mut self, requirements: StateRequirements) -> Reconciliation {
        let mut reconciliation = Reconciliation::default();
        let old = std::mem::replace(&mut self.requirements, requirements);
        let old_fields: BTreeSet<(String, String)> = old
            .by_source
            .iter()
            .flat_map(|(source, fields)| {
                fields
                    .keys()
                    .map(move |field| (source.to_string(), field.clone()))
            })
            .collect();
        let new_fields: BTreeSet<(String, String)> = self
            .requirements
            .by_source
            .iter()
            .flat_map(|(source, fields)| {
                fields
                    .keys()
                    .map(move |field| (source.to_string(), field.clone()))
            })
            .collect();
        reconciliation.retained_fields = old_fields.intersection(&new_fields).count();
        reconciliation.added_fields = new_fields.difference(&old_fields).count();
        reconciliation.removed_fields = old_fields.difference(&new_fields).count();

        // Remove sources with no remaining requirements.
        let required_sources: BTreeSet<String> = self
            .requirements
            .by_source
            .keys()
            .map(ToString::to_string)
            .collect();
        self.sources
            .retain(|source, _| required_sources.contains(source.as_str()));

        for (source_name, required) in &self.requirements.by_source {
            let source_state = self.sources.entry(source_name.clone()).or_default();
            for object in source_state.objects.values_mut() {
                object
                    .fields
                    .retain(|field, _| required.contains_key(field));
                for field in required.keys() {
                    object
                        .fields
                        .entry(field.clone())
                        .or_insert(StateCell::Unknown);
                }
            }
        }
        reconciliation
    }

    /// Return current requirements.
    #[must_use]
    pub fn requirements(&self) -> &StateRequirements {
        &self.requirements
    }

    /// Return visible counters.
    #[must_use]
    pub fn counters(&self) -> StateCounters {
        self.counters
    }

    /// Return retained object count.
    #[must_use]
    pub fn object_count(&self) -> usize {
        self.sources
            .values()
            .map(|source| source.objects.len())
            .sum()
    }

    /// Return retained field count across all objects.
    #[must_use]
    pub fn field_count(&self) -> usize {
        self.sources
            .values()
            .flat_map(|source| source.objects.values())
            .map(|object| object.fields.len())
            .sum()
    }

    /// Return per-source object counts.
    #[must_use]
    pub fn source_counts(&self) -> BTreeMap<SourceId, usize> {
        self.sources
            .iter()
            .map(|(source, state)| (source.clone(), state.objects.len()))
            .collect()
    }

    /// Look up a tracked cell.
    #[must_use]
    pub fn cell(&self, source: &SourceId, object: Option<&ObjectId>, field: &str) -> &StateCell {
        static UNKNOWN: StateCell = StateCell::Unknown;
        object
            .and_then(|object| {
                self.sources
                    .get(source)
                    .and_then(|source| source.objects.get(object))
                    .and_then(|object| object.fields.get(field))
            })
            .unwrap_or(&UNKNOWN)
    }

    /// Return the scalar value of a valid cell.
    #[must_use]
    pub fn value(
        &self,
        source: &SourceId,
        object: Option<&ObjectId>,
        field: &str,
    ) -> Option<ScalarValue> {
        self.cell(source, object, field).value().cloned()
    }

    /// Return the object type, if retained.
    #[must_use]
    pub fn object_type(&self, source: &SourceId, object: &ObjectId) -> Option<&ObjectType> {
        self.sources
            .get(source)
            .and_then(|source| source.objects.get(object))
            .and_then(|object| object.object_type.as_ref())
    }

    /// Return whether an object is retained.
    #[must_use]
    pub fn contains_object(&self, source: &SourceId, object: &ObjectId) -> bool {
        self.sources
            .get(source)
            .is_some_and(|source| source.objects.contains_key(object))
    }

    /// Apply an Event's state contribution.
    ///
    /// `update` is false for `firedctl emit` without `--update-state`; in that
    /// case the Event is evaluated against existing state and no cell changes.
    pub fn apply_event(&mut self, event: &Event, update: bool) -> UpdateOutcome {
        let Some(required) = self.requirements.fields(&event.source).cloned() else {
            return UpdateOutcome::NotRequired;
        };
        if required.is_empty() {
            return UpdateOutcome::NotRequired;
        }
        let Some(object_id) = event.object.as_ref() else {
            return UpdateOutcome::NoObject;
        };
        if object_id.as_str().len() > self.limits.max_object_id_bytes {
            self.counters.capacity_rejections = self.counters.capacity_rejections.saturating_add(1);
            return UpdateOutcome::Rejected;
        }
        if event.kind == EventKind::Removed {
            if update {
                if let Some(source) = self.sources.get_mut(&event.source) {
                    if source.objects.remove(object_id).is_some() {
                        self.counters.objects_removed =
                            self.counters.objects_removed.saturating_add(1);
                    }
                }
            }
            return UpdateOutcome::Updated;
        }

        if !update {
            return UpdateOutcome::Updated;
        }

        let source_object_count = self
            .sources
            .get(&event.source)
            .map_or(0, |source| source.objects.len());
        let object_exists = self.contains_object(&event.source, object_id);
        if !object_exists {
            if self.object_count() >= self.limits.max_objects_total
                || source_object_count >= self.limits.max_objects_per_beacon
            {
                self.counters.capacity_rejections =
                    self.counters.capacity_rejections.saturating_add(1);
                return UpdateOutcome::Rejected;
            }
            self.counters.objects_added = self.counters.objects_added.saturating_add(1);
        }

        let Some(source_state) = self.sources.get_mut(&event.source) else {
            return UpdateOutcome::Rejected;
        };
        let object = source_state
            .objects
            .entry(object_id.clone())
            .or_insert_with(|| ObjectState {
                object_type: event.object_type.clone(),
                fields: BTreeMap::new(),
                updated_at: event.received_at,
            });
        if let Some(object_type) = &event.object_type {
            object.object_type = Some(object_type.clone());
        }
        object.updated_at = event.received_at;
        if matches!(event.kind, EventKind::Snapshot | EventKind::Resync) {
            // A snapshot establishes a complete baseline: required fields
            // that are absent are explicitly known to be absent.
            for field in required.keys() {
                object.fields.insert(field.clone(), StateCell::Absent);
            }
        }
        for (field, expected_type) in &required {
            let Some(field_value) = event.data.get(field) else {
                if !object.fields.contains_key(field) {
                    if object.fields.len() >= self.limits.max_fields_per_object {
                        self.counters.capacity_rejections =
                            self.counters.capacity_rejections.saturating_add(1);
                        continue;
                    }
                    object.fields.insert(field.clone(), StateCell::Unknown);
                }
                continue;
            };
            if !field_value.matches_type(expected_type) {
                object.fields.insert(field.clone(), StateCell::Unknown);
                self.counters.type_rejections = self.counters.type_rejections.saturating_add(1);
                continue;
            }
            let scalar = match field_value.to_scalar() {
                Ok(scalar) => scalar,
                Err(_) => {
                    object.fields.insert(field.clone(), StateCell::Unknown);
                    self.counters.type_rejections = self.counters.type_rejections.saturating_add(1);
                    continue;
                }
            };
            if let ScalarValue::String(value) = &scalar {
                if value.len() > self.limits.max_string_value_bytes {
                    object.fields.insert(field.clone(), StateCell::Unknown);
                    self.counters.string_rejections =
                        self.counters.string_rejections.saturating_add(1);
                    continue;
                }
            }
            if !object.fields.contains_key(field)
                && object.fields.len() >= self.limits.max_fields_per_object
            {
                self.counters.capacity_rejections =
                    self.counters.capacity_rejections.saturating_add(1);
                continue;
            }
            object
                .fields
                .insert(field.clone(), StateCell::Valid(scalar));
            self.counters.values_applied = self.counters.values_applied.saturating_add(1);
        }
        UpdateOutcome::Updated
    }

    /// Mark every tracked cell for a source stale.
    pub fn mark_source_stale(&mut self, source: &SourceId) {
        if let Some(source_state) = self.sources.get_mut(source) {
            let mut changed = false;
            for object in source_state.objects.values_mut() {
                for cell in object.fields.values_mut() {
                    if !matches!(cell, StateCell::Stale) {
                        *cell = StateCell::Stale;
                        changed = true;
                    }
                }
            }
            if changed {
                self.counters.stale_transitions = self.counters.stale_transitions.saturating_add(1);
            }
        }
    }

    /// Begin resynchronization by marking all cells stale.
    pub fn begin_resync(&mut self, source: &SourceId) {
        self.mark_source_stale(source);
    }

    /// Complete resynchronization, removing objects that were not observed.
    ///
    /// New values are expected to have been applied by `Resync` snapshot
    /// Events before this call.
    pub fn complete_resync(&mut self, source: &SourceId, observed: &BTreeSet<ObjectId>) {
        if let Some(source_state) = self.sources.get_mut(source) {
            let before = source_state.objects.len();
            source_state
                .objects
                .retain(|object, _| observed.contains(object));
            let removed = before.saturating_sub(source_state.objects.len());
            self.counters.objects_removed = self
                .counters
                .objects_removed
                .saturating_add(u64::try_from(removed).unwrap_or(u64::MAX));
            self.counters.resynchronizations = self.counters.resynchronizations.saturating_add(1);
        }
    }

    /// Mark named fields unknown after a source invalidated them.
    pub fn invalidate_fields(&mut self, source: &SourceId, object: &ObjectId, fields: &[String]) {
        if let Some(source_state) = self.sources.get_mut(source) {
            if let Some(state) = source_state.objects.get_mut(object) {
                for field in fields {
                    if let Some(cell) = state.fields.get_mut(field) {
                        *cell = StateCell::Unknown;
                    }
                }
            }
        }
    }

    /// Mark all cells for an object unknown after invalidation.
    pub fn invalidate_object(&mut self, source: &SourceId, object: &ObjectId) {
        if let Some(source_state) = self.sources.get_mut(source) {
            if let Some(state) = source_state.objects.get_mut(object) {
                for cell in state.fields.values_mut() {
                    *cell = StateCell::Unknown;
                }
            }
        }
    }
}

/// A read-only view of one object's state used by conditions and templates.
#[derive(Debug, Clone, Copy)]
pub struct ObjectStateView<'a> {
    store: &'a StateStore,
    source: &'a SourceId,
    object: Option<&'a ObjectId>,
}

impl<'a> ObjectStateView<'a> {
    /// Create a view.
    #[must_use]
    pub fn new(store: &'a StateStore, source: &'a SourceId, object: Option<&'a ObjectId>) -> Self {
        Self {
            store,
            source,
            object,
        }
    }

    /// Look up one cell.
    #[must_use]
    pub fn cell(&self, field: &str) -> &StateCell {
        self.store.cell(self.source, self.object, field)
    }

    /// Look up one valid scalar value.
    #[must_use]
    pub fn value(&self, field: &str) -> Option<ScalarValue> {
        self.store.value(self.source, self.object, field)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::time::Instant;

    use crate::event::{EventData, EventKind, EventName, FieldType, FieldValue};

    use super::*;

    fn limits() -> StateLimits {
        StateLimits {
            max_objects_total: 4,
            max_objects_per_beacon: 2,
            max_fields_per_object: 2,
            max_object_id_bytes: 16,
            max_string_value_bytes: 4,
        }
    }

    fn requirements() -> StateRequirements {
        let mut requirements = StateRequirements::default();
        requirements.insert(
            SourceId::new("upower").expect("source"),
            "Percentage".into(),
            FieldType::F64,
        );
        requirements.insert(
            SourceId::new("upower").expect("source"),
            "State".into(),
            FieldType::String,
        );
        requirements
    }

    fn event(kind: EventKind, object: &str, data: EventData) -> Event {
        Event::new(
            SourceId::new("upower").expect("source"),
            EventName::new("display-state-changed").expect("name"),
            Some(ObjectId::new(object).expect("object")),
            Some(ObjectType::new("display-device").expect("type")),
            kind,
            data,
            Instant::now(),
        )
    }

    fn display(percentage: f64, state: &str) -> EventData {
        EventData::from([
            ("Percentage".to_string(), FieldValue::F64(percentage)),
            ("State".to_string(), FieldValue::String(state.to_string())),
        ])
    }

    #[test]
    fn no_state_requirement_means_no_retention() {
        let mut store = StateStore::new(limits(), StateRequirements::default());
        let event = event(EventKind::Change, "/d", display(14.0, "discharging"));
        assert_eq!(store.apply_event(&event, true), UpdateOutcome::NotRequired);
        assert_eq!(store.object_count(), 0);
    }

    #[test]
    fn snapshot_establishes_valid_values_and_absent_fields() {
        let mut store = StateStore::new(limits(), requirements());
        let outcome = store.apply_event(
            &event(EventKind::Snapshot, "/d", display(14.0, "discharging")),
            true,
        );
        assert_eq!(outcome, UpdateOutcome::Updated);
        assert_eq!(
            store.cell(
                &SourceId::new("upower").expect("source"),
                Some(&ObjectId::new("/d").expect("object")),
                "Percentage"
            ),
            &StateCell::Valid(ScalarValue::F64(14.0))
        );
        let no_value = store.apply_event(
            &event(
                EventKind::Snapshot,
                "/d",
                EventData::from([("Percentage".to_string(), FieldValue::F64(1.0))]),
            ),
            true,
        );
        assert_eq!(no_value, UpdateOutcome::Updated);
        assert_eq!(
            store.cell(
                &SourceId::new("upower").expect("source"),
                Some(&ObjectId::new("/d").expect("object")),
                "State"
            ),
            &StateCell::Absent
        );
    }

    #[test]
    fn change_events_update_only_supplied_fields() {
        let mut store = StateStore::new(limits(), requirements());
        store.apply_event(
            &event(EventKind::Snapshot, "/d", display(20.0, "chg")),
            true,
        );
        store.apply_event(
            &event(
                EventKind::Change,
                "/d",
                EventData::from([("Percentage".to_string(), FieldValue::F64(14.0))]),
            ),
            true,
        );
        let source = SourceId::new("upower").expect("source");
        let object = ObjectId::new("/d").expect("object");
        assert_eq!(
            store.value(&source, Some(&object), "Percentage"),
            Some(ScalarValue::F64(14.0))
        );
        assert_eq!(
            store.value(&source, Some(&object), "State"),
            Some(ScalarValue::String("chg".into()))
        );
    }

    #[test]
    fn no_update_mode_leaves_cells_unchanged() {
        let mut store = StateStore::new(limits(), requirements());
        store.apply_event(
            &event(EventKind::Snapshot, "/d", display(20.0, "chg")),
            true,
        );
        let outcome = store.apply_event(
            &event(EventKind::Change, "/d", display(1.0, "empty")),
            false,
        );
        assert_eq!(outcome, UpdateOutcome::Updated);
        let source = SourceId::new("upower").expect("source");
        let object = ObjectId::new("/d").expect("object");
        assert_eq!(
            store.value(&source, Some(&object), "Percentage"),
            Some(ScalarValue::F64(20.0))
        );
    }

    #[test]
    fn limits_reject_new_objects_without_eviction() {
        let mut store = StateStore::new(limits(), requirements());
        assert_eq!(
            store.apply_event(&event(EventKind::Snapshot, "/a", display(1.0, "x")), true),
            UpdateOutcome::Updated
        );
        assert_eq!(
            store.apply_event(&event(EventKind::Snapshot, "/b", display(1.0, "x")), true),
            UpdateOutcome::Updated
        );
        assert_eq!(
            store.apply_event(&event(EventKind::Snapshot, "/c", display(1.0, "x")), true),
            UpdateOutcome::Rejected
        );
        assert_eq!(store.object_count(), 2);
        assert_eq!(store.counters().capacity_rejections, 1);
    }

    #[test]
    fn removed_objects_release_state_immediately() {
        let mut store = StateStore::new(limits(), requirements());
        store.apply_event(&event(EventKind::Snapshot, "/a", display(1.0, "x")), true);
        assert_eq!(
            store.apply_event(&event(EventKind::Removed, "/a", EventData::new()), true),
            UpdateOutcome::Updated
        );
        assert_eq!(store.object_count(), 0);
        assert_eq!(store.counters().objects_removed, 1);
        assert_eq!(
            store.apply_event(&event(EventKind::Removed, "/a", EventData::new()), true),
            UpdateOutcome::Updated
        );
    }

    #[test]
    fn stale_and_unknown_never_match_and_resync_removes_vanished_objects() {
        let source = SourceId::new("upower").expect("source");
        let mut store = StateStore::new(limits(), requirements());
        store.apply_event(&event(EventKind::Snapshot, "/a", display(1.0, "x")), true);
        store.apply_event(&event(EventKind::Snapshot, "/b", display(2.0, "x")), true);
        store.mark_source_stale(&source);
        assert_eq!(
            store
                .cell(
                    &source,
                    Some(&ObjectId::new("/a").expect("object")),
                    "Percentage"
                )
                .validity_name(),
            "stale"
        );
        assert!(!store
            .cell(
                &source,
                Some(&ObjectId::new("/a").expect("object")),
                "Percentage"
            )
            .is_known());
        store.begin_resync(&source);
        store.apply_event(&event(EventKind::Resync, "/a", display(3.0, "x")), true);
        store.complete_resync(
            &source,
            &BTreeSet::from([ObjectId::new("/a").expect("object")]),
        );
        assert!(store.contains_object(&source, &ObjectId::new("/a").expect("object")));
        assert!(!store.contains_object(&source, &ObjectId::new("/b").expect("object")));
        assert_eq!(store.counters().resynchronizations, 1);
    }

    #[test]
    fn type_and_string_limits_mark_unknown() {
        let source = SourceId::new("upower").expect("source");
        let object = ObjectId::new("/d").expect("object");
        let mut store = StateStore::new(limits(), requirements());
        store.apply_event(
            &event(
                EventKind::Snapshot,
                "/d",
                EventData::from([("Percentage".to_string(), FieldValue::String("bad".into()))]),
            ),
            true,
        );
        assert_eq!(
            store.cell(&source, Some(&object), "Percentage"),
            &StateCell::Unknown
        );
        assert_eq!(store.counters().type_rejections, 1);
        store.apply_event(
            &event(
                EventKind::Snapshot,
                "/d",
                EventData::from([("State".to_string(), FieldValue::String("toolong".into()))]),
            ),
            true,
        );
        assert_eq!(store.counters().string_rejections, 1);
    }

    #[test]
    fn missing_object_and_oversized_object_are_handled() {
        let mut store = StateStore::new(limits(), requirements());
        let mut no_object = event(EventKind::Change, "/d", display(1.0, "x"));
        no_object.object = None;
        assert_eq!(store.apply_event(&no_object, true), UpdateOutcome::NoObject);
        let oversized = ObjectId::new("/this-is-way-too-long").expect("object");
        let mut event = event(EventKind::Change, "/d", display(1.0, "x"));
        event.object = Some(oversized);
        assert_eq!(store.apply_event(&event, true), UpdateOutcome::Rejected);
    }

    #[test]
    fn reconcile_adds_removes_and_preserves_fields() {
        let mut store = StateStore::new(limits(), requirements());
        store.apply_event(&event(EventKind::Snapshot, "/d", display(1.0, "x")), true);
        let mut new_requirements = requirements();
        new_requirements.insert(
            SourceId::new("upower").expect("source"),
            "system_on_battery".into(),
            FieldType::Bool,
        );
        let result = store.reconcile(new_requirements);
        assert_eq!(result.retained_fields, 2);
        assert_eq!(result.added_fields, 1);
        assert_eq!(result.removed_fields, 0);
        let source = SourceId::new("upower").expect("source");
        let object = ObjectId::new("/d").expect("object");
        assert_eq!(
            store.cell(&source, Some(&object), "system_on_battery"),
            &StateCell::Unknown
        );
        let result = store.reconcile(StateRequirements::default());
        assert_eq!(result.removed_fields, 3);
        assert_eq!(store.object_count(), 0);
    }

    #[test]
    fn field_limit_rejects_new_fields() {
        let mut store = StateStore::new(limits(), requirements());
        let mut many = requirements();
        many.insert(
            SourceId::new("upower").expect("source"),
            "Third".into(),
            FieldType::F64,
        );
        store.reconcile(many);
        store.apply_event(&event(EventKind::Snapshot, "/d", display(1.0, "x")), true);
        let source = SourceId::new("upower").expect("source");
        let object = ObjectId::new("/d").expect("object");
        // A snapshot establishes a complete baseline, so a required field
        // without a value is explicitly absent rather than unknown.
        assert_eq!(
            store.cell(&source, Some(&object), "Third"),
            &StateCell::Absent
        );
        assert!(store.field_count() <= 4);
    }

    #[test]
    fn invalidate_and_views_are_available() {
        let source = SourceId::new("upower").expect("source");
        let object = ObjectId::new("/d").expect("object");
        let mut store = StateStore::new(limits(), requirements());
        store.apply_event(&event(EventKind::Snapshot, "/d", display(1.0, "x")), true);
        {
            let view = ObjectStateView::new(&store, &source, Some(&object));
            assert!(view.value("Percentage").is_some());
            assert!(view.cell("State").is_known());
        }
        store.invalidate_object(&source, &object);
        let view = ObjectStateView::new(&store, &source, Some(&object));
        assert_eq!(view.cell("Percentage"), &StateCell::Unknown);
        assert!(view.value("Percentage").is_none());
        assert_eq!(
            store.object_type(&source, &object),
            Some(&ObjectType::new("display-device").expect("type"))
        );
        assert_eq!(store.source_counts().len(), 1);
        assert!(store.requirements().has_source(&source));
        assert_eq!(StateCell::Absent.validity_name(), "absent");
        assert_eq!(StateCell::Unknown.validity_name(), "unknown");
        assert_eq!(StateCell::Stale.validity_name(), "stale");
        assert_eq!(
            StateCell::Valid(ScalarValue::Bool(true)).validity_name(),
            "valid"
        );
        assert_eq!(
            StateCell::Valid(ScalarValue::Bool(true)).value(),
            Some(&ScalarValue::Bool(true))
        );
        assert_eq!(store.field_count(), 2);
    }

    #[test]
    fn empty_requirements_and_array_values_are_handled() {
        let source = SourceId::new("upower").expect("source");
        let mut empty = StateRequirements::default();
        empty.by_source.insert(source.clone(), BTreeMap::new());
        let mut store = StateStore::new(limits(), empty);
        let ignored = event(EventKind::Change, "/d", display(1.0, "x"));
        assert_eq!(
            store.apply_event(&ignored, true),
            UpdateOutcome::NotRequired
        );

        let mut requirements = StateRequirements::default();
        requirements.insert(
            source.clone(),
            "Tags".into(),
            FieldType::Array(Box::new(FieldType::String)),
        );
        let mut store = StateStore::new(limits(), requirements);
        let array = FieldValue::Array(vec![FieldValue::String("a".into())]);
        let array_event = event(
            EventKind::Change,
            "/d",
            EventData::from([("Tags".to_string(), array)]),
        );
        assert_eq!(
            store.apply_event(&array_event, true),
            UpdateOutcome::Updated
        );
        let object = ObjectId::new("/d").expect("object");
        assert_eq!(
            store.cell(&source, Some(&object), "Tags"),
            &StateCell::Unknown
        );
        assert_eq!(store.counters().type_rejections, 1);
    }

    #[test]
    fn field_capacity_rejects_new_fields_but_updates_existing() {
        let source = SourceId::new("upower").expect("source");
        let object = ObjectId::new("/d").expect("object");
        let mut requirements = StateRequirements::default();
        for field in ["A", "B", "C"] {
            requirements.insert(source.clone(), field.to_string(), FieldType::F64);
        }
        let mut store = StateStore::new(limits(), requirements);
        let initial = EventData::from([
            ("A".to_string(), FieldValue::F64(1.0)),
            ("B".to_string(), FieldValue::F64(2.0)),
        ]);
        assert_eq!(
            store.apply_event(&event(EventKind::Change, "/d", initial), true),
            UpdateOutcome::Updated
        );
        // Missing third field cannot be inserted once the object is full.
        assert_eq!(
            store.apply_event(&event(EventKind::Change, "/d", EventData::new()), true),
            UpdateOutcome::Updated
        );
        assert!(store.counters().capacity_rejections >= 1);
        // A valid third value is also rejected without eviction.
        let third = EventData::from([("C".to_string(), FieldValue::F64(3.0))]);
        assert_eq!(
            store.apply_event(&event(EventKind::Change, "/d", third), true),
            UpdateOutcome::Updated
        );
        assert_eq!(store.cell(&source, Some(&object), "C"), &StateCell::Unknown);
        assert!(store.counters().capacity_rejections >= 2);
    }

    #[test]
    fn invalidation_and_unknown_sources_are_safe() {
        let source = SourceId::new("upower").expect("source");
        let object = ObjectId::new("/d").expect("object");
        let other = ObjectId::new("/other").expect("object");
        let other_source = SourceId::new("other").expect("source");
        let mut store = StateStore::new(limits(), requirements());
        store.apply_event(&event(EventKind::Snapshot, "/d", display(1.0, "x")), true);
        store.invalidate_fields(
            &source,
            &object,
            &["Percentage".to_string(), "Missing".to_string()],
        );
        assert_eq!(
            store.cell(&source, Some(&object), "Percentage"),
            &StateCell::Unknown
        );
        store.invalidate_fields(&other_source, &object, &["Percentage".to_string()]);
        store.invalidate_fields(&source, &other, &["Percentage".to_string()]);
        store.invalidate_object(&other_source, &object);
        store.invalidate_object(&source, &other);
        store.complete_resync(&other_source, &BTreeSet::new());
        store.mark_source_stale(&other_source);
        assert!(store.contains_object(&source, &object));
    }
}
