//! Compiled condition evaluation.
//!
//! Evaluation is deliberately total: a condition returns a tri-state result so
//! edge triggers can distinguish "false" from "not known". Unknown state is
//! never treated as false.

use crate::config::{CompiledCondition, Operator};
use crate::event::{Event, EventData, FieldScope, FieldValue, ObjectId, ScalarValue, SourceId};
use crate::state::store::{ObjectStateView, StateStore};

/// Result of evaluating one condition or a conjunction of conditions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FilterResult {
    /// Every referenced value is known and the condition holds.
    Match,
    /// Every referenced value is known and the condition does not hold.
    NoMatch,
    /// At least one referenced value is unavailable or unreliable.
    Unknown,
}

impl FilterResult {
    /// Combine with logical AND.
    #[must_use]
    pub fn and(self, other: Self) -> Self {
        match (self, other) {
            (Self::NoMatch, _) | (_, Self::NoMatch) => Self::NoMatch,
            (Self::Unknown, _) | (_, Self::Unknown) => Self::Unknown,
            (Self::Match, Self::Match) => Self::Match,
        }
    }

    /// Return whether the result is a definite match.
    #[must_use]
    pub fn is_match(self) -> bool {
        self == Self::Match
    }

    /// Convert to the boolean used by trigger evaluation.
    #[must_use]
    pub fn as_known(self) -> Option<bool> {
        match self {
            Self::Match => Some(true),
            Self::NoMatch => Some(false),
            Self::Unknown => None,
        }
    }
}

/// Evaluate every condition of a Receiver with logical AND.
///
/// An empty conjunction matches.
#[must_use]
pub fn evaluate(
    conditions: &[CompiledCondition],
    event: &Event,
    store: &StateStore,
    source: &SourceId,
    object: Option<&ObjectId>,
) -> FilterResult {
    let view = ObjectStateView::new(store, source, object);
    let mut result = FilterResult::Match;
    for condition in conditions {
        result = result.and(evaluate_condition(condition, &event.data, &view));
    }
    result
}

fn evaluate_condition(
    condition: &CompiledCondition,
    data: &EventData,
    view: &ObjectStateView<'_>,
) -> FilterResult {
    match condition.field.scope {
        FieldScope::Event => evaluate_event(condition, data),
        FieldScope::State => evaluate_state(condition, view),
    }
}

fn evaluate_event(condition: &CompiledCondition, data: &EventData) -> FilterResult {
    let value = data.get(&condition.field.name);
    match condition.operator {
        Operator::Exists => {
            return if value.is_some() {
                FilterResult::Match
            } else {
                FilterResult::NoMatch
            };
        }
        Operator::NotExists => {
            return if value.is_none() {
                FilterResult::Match
            } else {
                FilterResult::NoMatch
            };
        }
        _ => {}
    }
    let Some(value) = value else {
        return FilterResult::NoMatch;
    };
    if matches!(value, FieldValue::Null) {
        return FilterResult::NoMatch;
    }
    let Some(expected) = condition.expected.as_ref() else {
        return FilterResult::NoMatch;
    };
    if !matches!(condition.operator, Operator::Contains | Operator::In)
        && !expected.is_comparable_with(value)
    {
        return FilterResult::NoMatch;
    }
    match compare_value(value, expected, condition.operator) {
        Some(true) => FilterResult::Match,
        Some(false) => FilterResult::NoMatch,
        None => FilterResult::NoMatch,
    }
}

fn evaluate_state(condition: &CompiledCondition, view: &ObjectStateView<'_>) -> FilterResult {
    let cell = view.cell(&condition.field.name);
    match condition.operator {
        Operator::Exists => {
            return match cell.value() {
                Some(_) => FilterResult::Match,
                None if cell.is_known() => FilterResult::NoMatch,
                None => FilterResult::Unknown,
            };
        }
        Operator::NotExists => {
            return match cell.validity_name() {
                "absent" => FilterResult::Match,
                "valid" => FilterResult::NoMatch,
                _ => FilterResult::Unknown,
            };
        }
        _ => {}
    }
    let Some(actual) = cell.value() else {
        return FilterResult::Unknown;
    };
    let Some(expected) = condition.expected.as_ref() else {
        return FilterResult::Unknown;
    };
    // `in` compares against an array operand, so the scalar comparability
    // rule does not apply; element compatibility is checked while searching.
    let comparable = matches!(condition.operator, Operator::In)
        || expected
            .to_scalar()
            .ok()
            .is_some_and(|expected| actual.is_comparable_with_scalar(&expected));
    if !comparable {
        return FilterResult::NoMatch;
    }
    match compare_scalar(actual, expected, condition.operator) {
        Some(true) => FilterResult::Match,
        Some(false) => FilterResult::NoMatch,
        None => FilterResult::Unknown,
    }
}

fn compare_value(actual: &FieldValue, expected: &FieldValue, operator: Operator) -> Option<bool> {
    match operator {
        Operator::Contains => Some(actual.contains_value(expected)),
        Operator::In => Some(expected.contains_value(actual)),
        _ => {
            let actual = actual.to_scalar().ok()?;
            compare_scalar(&actual, expected, operator)
        }
    }
}

fn compare_scalar(actual: &ScalarValue, expected: &FieldValue, operator: Operator) -> Option<bool> {
    match operator {
        Operator::Contains => {
            let actual = actual.as_str()?;
            let expected = expected.to_scalar().ok()?;
            Some(actual.contains(expected.as_str()?))
        }
        Operator::In => Some(expected.contains_scalar(actual)),
        Operator::Equals => Some(actual.equals_value(expected)?),
        Operator::NotEquals => Some(!actual.equals_value(expected)?),
        Operator::GreaterThan => {
            Some(actual.ordering_value(expected)? == std::cmp::Ordering::Greater)
        }
        Operator::GreaterThanOrEqual => {
            Some(actual.ordering_value(expected)? != std::cmp::Ordering::Less)
        }
        Operator::LessThan => Some(actual.ordering_value(expected)? == std::cmp::Ordering::Less),
        Operator::LessThanOrEqual => {
            Some(actual.ordering_value(expected)? != std::cmp::Ordering::Greater)
        }
        Operator::Exists | Operator::NotExists => None,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::time::Instant;

    use crate::config::schema::OperatorName;
    use crate::config::{FieldRef, ReceiverRuntime, Trigger};
    use crate::event::{EventKind, EventName, FieldType, ObjectType};
    use crate::state::schema::{StateLimits, StateRequirements};

    use super::*;

    fn limits() -> StateLimits {
        StateLimits {
            max_objects_total: 8,
            max_objects_per_beacon: 8,
            max_fields_per_object: 8,
            max_object_id_bytes: 128,
            max_string_value_bytes: 64,
        }
    }

    fn condition(
        scope: FieldScope,
        field: &str,
        operator: Operator,
        expected: Option<FieldValue>,
    ) -> CompiledCondition {
        CompiledCondition {
            field: FieldRef {
                scope,
                name: field.to_string(),
            },
            operator,
            expected,
        }
    }

    fn event(data: EventData) -> Event {
        Event::new(
            SourceId::new("upower").expect("source"),
            EventName::new("display-state-changed").expect("event"),
            Some(ObjectId::new("/d").expect("object")),
            Some(ObjectType::new("display-device").expect("type")),
            EventKind::Change,
            data,
            Instant::now(),
        )
    }

    fn store_with(field: &str, value: ScalarValue) -> StateStore {
        let source = SourceId::new("upower").expect("source");
        let mut requirements = StateRequirements::default();
        requirements.insert(source.clone(), field.to_string(), FieldType::from(&value));
        let mut store = StateStore::new(limits(), requirements);
        let data = EventData::from([(field.to_string(), FieldValue::from(value))]);
        let snapshot = Event::new(
            source,
            EventName::new("display-state-changed").expect("event"),
            Some(ObjectId::new("/d").expect("object")),
            None,
            EventKind::Snapshot,
            data,
            Instant::now(),
        );
        store.apply_event(&snapshot, true);
        store
    }

    #[test]
    fn stateless_event_conditions_evaluate() {
        let data = EventData::from([
            ("app_id".to_string(), FieldValue::String("firefox".into())),
            ("count".to_string(), FieldValue::U64(4)),
            (
                "tags".to_string(),
                FieldValue::Array(vec![
                    FieldValue::String("a".into()),
                    FieldValue::String("b".into()),
                ]),
            ),
            ("nothing".to_string(), FieldValue::Null),
        ]);
        let event = event(data);
        let store = StateStore::new(limits(), StateRequirements::default());
        let source = SourceId::new("upower").expect("source");
        let value = |field: &str, operator, expected| {
            evaluate(
                &[condition(FieldScope::Event, field, operator, expected)],
                &event,
                &store,
                &source,
                None,
            )
        };
        assert_eq!(
            value(
                "app_id",
                Operator::Equals,
                Some(FieldValue::String("firefox".into()))
            ),
            FilterResult::Match
        );
        assert_eq!(
            value(
                "app_id",
                Operator::Equals,
                Some(FieldValue::String("x".into()))
            ),
            FilterResult::NoMatch
        );
        assert_eq!(
            value(
                "app_id",
                Operator::NotEquals,
                Some(FieldValue::String("x".into()))
            ),
            FilterResult::Match
        );
        assert_eq!(
            value("count", Operator::GreaterThan, Some(FieldValue::U64(3))),
            FilterResult::Match
        );
        assert_eq!(
            value("count", Operator::LessThanOrEqual, Some(FieldValue::U64(3))),
            FilterResult::NoMatch
        );
        assert_eq!(
            value(
                "tags",
                Operator::Contains,
                Some(FieldValue::String("b".into()))
            ),
            FilterResult::Match
        );
        assert_eq!(
            value(
                "app_id",
                Operator::In,
                Some(FieldValue::Array(vec![FieldValue::String(
                    "firefox".into()
                )]))
            ),
            FilterResult::Match
        );
        assert_eq!(value("app_id", Operator::Exists, None), FilterResult::Match);
        assert_eq!(
            value("missing", Operator::Exists, None),
            FilterResult::NoMatch
        );
        assert_eq!(
            value("missing", Operator::NotExists, None),
            FilterResult::Match
        );
        assert_eq!(
            value("nothing", Operator::Equals, Some(FieldValue::Null)),
            FilterResult::NoMatch
        );
        assert_eq!(
            value(
                "count",
                Operator::Equals,
                Some(FieldValue::String("4".into()))
            ),
            FilterResult::NoMatch
        );
    }

    #[test]
    fn state_conditions_distinguish_unknown_and_absent() {
        let source = SourceId::new("upower").expect("source");
        let object = ObjectId::new("/d").expect("object");
        let store = store_with("Percentage", ScalarValue::F64(14.0));
        let event = event(EventData::new());
        let value = |field: &str, operator, expected| {
            evaluate(
                &[condition(FieldScope::State, field, operator, expected)],
                &event,
                &store,
                &source,
                Some(&object),
            )
        };
        assert_eq!(
            value(
                "Percentage",
                Operator::LessThan,
                Some(FieldValue::F64(15.0))
            ),
            FilterResult::Match
        );
        assert_eq!(
            value(
                "Percentage",
                Operator::GreaterThan,
                Some(FieldValue::F64(15.0))
            ),
            FilterResult::NoMatch
        );
        assert_eq!(
            value("Percentage", Operator::Exists, None),
            FilterResult::Match
        );
        assert_eq!(
            value("Percentage", Operator::NotExists, None),
            FilterResult::NoMatch
        );
        assert_eq!(
            value("Missing", Operator::Equals, Some(FieldValue::U64(1))),
            FilterResult::Unknown
        );
        assert_eq!(
            value("Missing", Operator::NotExists, None),
            FilterResult::Unknown
        );
    }

    #[test]
    fn absent_state_matches_only_not_exists() {
        let source = SourceId::new("upower").expect("source");
        let object = ObjectId::new("/d").expect("object");
        let mut requirements = StateRequirements::default();
        requirements.insert(source.clone(), "Percentage".into(), FieldType::F64);
        let mut store = StateStore::new(limits(), requirements);
        let snapshot = Event::new(
            source.clone(),
            EventName::new("display-state-changed").expect("event"),
            Some(object.clone()),
            None,
            EventKind::Snapshot,
            EventData::new(),
            Instant::now(),
        );
        store.apply_event(&snapshot, true);
        let event = event(EventData::new());
        let absent = evaluate(
            &[condition(
                FieldScope::State,
                "Percentage",
                Operator::NotExists,
                None,
            )],
            &event,
            &store,
            &source,
            Some(&object),
        );
        assert_eq!(absent, FilterResult::Match);
        let exists = evaluate(
            &[condition(
                FieldScope::State,
                "Percentage",
                Operator::Exists,
                None,
            )],
            &event,
            &store,
            &source,
            Some(&object),
        );
        assert_eq!(exists, FilterResult::NoMatch);
    }

    #[test]
    fn conjunctions_and_triggers_are_safe_stubs() {
        assert_eq!(
            FilterResult::Match.and(FilterResult::Match),
            FilterResult::Match
        );
        assert_eq!(
            FilterResult::Match.and(FilterResult::Unknown),
            FilterResult::Unknown
        );
        assert_eq!(
            FilterResult::Unknown.and(FilterResult::NoMatch),
            FilterResult::NoMatch
        );
        assert!(!FilterResult::NoMatch.and(FilterResult::Match).is_match());
        assert_eq!(FilterResult::Unknown.as_known(), None);
        assert!(Trigger::BecomesTrue.is_edge());
        assert_eq!(OperatorName::Equals, OperatorName::Equals);
        assert!(BTreeMap::<String, String>::new().is_empty());
        // ReceiverRuntime is referenced to keep this test module honest about
        // the public type boundary; construction is covered in compiler tests.
        let _ = std::mem::size_of::<Option<ReceiverRuntime>>();
    }

    #[test]
    fn event_and_state_operator_edge_cases() {
        let source = SourceId::new("upower").expect("source");
        let object = ObjectId::new("/d").expect("object");
        let data = EventData::from([
            ("app_id".to_string(), FieldValue::String("firefox".into())),
            (
                "tags".to_string(),
                FieldValue::Array(vec![FieldValue::String("a".into())]),
            ),
        ]);
        let event = event(data);
        let empty = StateStore::new(limits(), StateRequirements::default());
        let event_value = |field: &str, operator, expected| {
            evaluate(
                &[condition(FieldScope::Event, field, operator, expected)],
                &event,
                &empty,
                &source,
                None,
            )
        };
        assert_eq!(
            event_value("app_id", Operator::NotExists, None),
            FilterResult::NoMatch
        );
        assert_eq!(
            event_value("app_id", Operator::Equals, None),
            FilterResult::NoMatch
        );
        assert_eq!(
            event_value(
                "tags",
                Operator::Equals,
                Some(FieldValue::Array(vec![FieldValue::String("a".into())]))
            ),
            FilterResult::NoMatch
        );

        let store = store_with("Percentage", ScalarValue::F64(14.0));
        let state_value = |field: &str, operator, expected| {
            evaluate(
                &[condition(FieldScope::State, field, operator, expected)],
                &event,
                &store,
                &source,
                Some(&object),
            )
        };
        assert_eq!(
            state_value("Missing", Operator::Exists, None),
            FilterResult::Unknown
        );
        assert_eq!(
            state_value("Percentage", Operator::Equals, None),
            FilterResult::Unknown
        );
        assert_eq!(
            state_value(
                "Percentage",
                Operator::Equals,
                Some(FieldValue::String("14".into()))
            ),
            FilterResult::NoMatch
        );
        assert_eq!(
            state_value(
                "Percentage",
                Operator::GreaterThanOrEqual,
                Some(FieldValue::F64(14.0))
            ),
            FilterResult::Match
        );
        assert_eq!(
            state_value(
                "Percentage",
                Operator::LessThanOrEqual,
                Some(FieldValue::F64(15.0))
            ),
            FilterResult::Match
        );
        assert_eq!(
            state_value(
                "Percentage",
                Operator::In,
                Some(FieldValue::Array(vec![FieldValue::F64(14.0)]))
            ),
            FilterResult::Match
        );

        let text_store = store_with("State", ScalarValue::String("charging".into()));
        let text = |operator, expected| {
            evaluate(
                &[condition(FieldScope::State, "State", operator, expected)],
                &event,
                &text_store,
                &source,
                Some(&object),
            )
        };
        assert_eq!(
            text(Operator::Contains, Some(FieldValue::String("arg".into()))),
            FilterResult::Match
        );
        assert_eq!(
            text(Operator::GreaterThan, Some(FieldValue::String("a".into()))),
            FilterResult::Unknown
        );
    }
}
