//! Receiver-derived state requirements and StateStore limits.

use std::collections::BTreeMap;

use crate::event::{FieldType, SourceId};

/// Fields retained per source, computed as the union of enabled Receiver
/// dependencies.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StateRequirements {
    /// Required fields per source. Each shared field is stored once.
    pub by_source: BTreeMap<SourceId, BTreeMap<String, FieldType>>,
}

impl StateRequirements {
    /// Return whether no state is required.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.by_source.is_empty()
    }

    /// Add one required field, returning `true` when it was newly added.
    pub fn insert(&mut self, source: SourceId, field: String, field_type: FieldType) -> bool {
        let fields = self.by_source.entry(source).or_default();
        fields.insert(field, field_type).is_none()
    }

    /// Return the number of unique source/field pairs.
    #[must_use]
    pub fn field_count(&self) -> usize {
        self.by_source.values().map(BTreeMap::len).sum()
    }

    /// Return required fields for a source.
    #[must_use]
    pub fn fields(&self, source: &SourceId) -> Option<&BTreeMap<String, FieldType>> {
        self.by_source.get(source)
    }

    /// Return whether a source must be synchronized.
    #[must_use]
    pub fn has_source(&self, source: &SourceId) -> bool {
        self.by_source.contains_key(source)
    }
}

/// Bounded StateStore limits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StateLimits {
    /// Maximum retained objects across all sources.
    pub max_objects_total: usize,
    /// Maximum retained objects per source.
    pub max_objects_per_beacon: usize,
    /// Maximum tracked fields per object.
    pub max_fields_per_object: usize,
    /// Maximum object-id bytes.
    pub max_object_id_bytes: usize,
    /// Maximum retained string bytes.
    pub max_string_value_bytes: usize,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn requirements_deduplicate_shared_fields() {
        let source = SourceId::new("upower").expect("source");
        let mut requirements = StateRequirements::default();
        assert!(requirements.is_empty());
        assert!(requirements.insert(source.clone(), "Percentage".into(), FieldType::F64));
        assert!(!requirements.insert(source.clone(), "Percentage".into(), FieldType::F64));
        assert!(requirements.insert(source.clone(), "State".into(), FieldType::String));
        assert_eq!(requirements.field_count(), 2);
        assert!(requirements.has_source(&source));
        assert_eq!(requirements.fields(&source).map(BTreeMap::len), Some(2));
        assert!(!requirements.has_source(&SourceId::new("other").expect("source")));
        assert!(requirements
            .fields(&SourceId::new("other").expect("source"))
            .is_none());
    }
}
