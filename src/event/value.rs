//! Typed field values used by Events, state, conditions, and templates.

use std::fmt;

use serde::de::{self, Deserializer, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Serialize, Serializer};
use thiserror::Error;

/// A typed value carried by an Event or configured as a filter operand.
///
/// `Null` is preserved explicitly. It never compares as zero, false, or an
/// empty string.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(untagged)]
pub enum FieldValue {
    /// Explicit null.
    Null,
    /// Boolean value.
    Bool(bool),
    /// Signed 64-bit integer.
    I64(i64),
    /// Unsigned 64-bit integer.
    U64(u64),
    /// IEEE-754 double precision number.
    F64(f64),
    /// UTF-8 string.
    String(String),
    /// Typed array.
    Array(Vec<FieldValue>),
}

impl Serialize for FieldType {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&self.to_string())
    }
}

/// A scalar value that can be retained in the StateStore.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(untagged)]
pub enum ScalarValue {
    /// Boolean value.
    Bool(bool),
    /// Signed 64-bit integer.
    I64(i64),
    /// Unsigned 64-bit integer.
    U64(u64),
    /// IEEE-754 double precision number.
    F64(f64),
    /// UTF-8 string.
    String(String),
}

/// A declared field type from a Beacon event catalogue.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FieldType {
    /// Boolean.
    Bool,
    /// Signed 64-bit integer.
    I64,
    /// Unsigned 64-bit integer.
    U64,
    /// IEEE-754 double precision number.
    F64,
    /// UTF-8 string.
    String,
    /// Array of a declared element type.
    Array(Box<FieldType>),
}

/// Failure to convert or compare typed values.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ValueError {
    /// A value was not a scalar.
    #[error("value is {actual}, which is not a scalar")]
    NotScalar {
        /// Observed type name.
        actual: &'static str,
    },
    /// A value did not match the declared type.
    #[error("value has type {actual}, expected {expected}")]
    TypeMismatch {
        /// Observed type name.
        actual: &'static str,
        /// Expected type.
        expected: FieldType,
    },
    /// A string exceeded its configured limit.
    #[error("string value exceeds {maximum} bytes")]
    StringTooLong {
        /// Maximum accepted bytes.
        maximum: usize,
    },
    /// A configuration type name was unknown.
    #[error("unknown field type `{0}`")]
    UnknownType(String),
}

impl FieldValue {
    /// Return the human-readable type name of this value.
    #[must_use]
    pub fn type_name(&self) -> &'static str {
        match self {
            Self::Null => "null",
            Self::Bool(_) => "bool",
            Self::I64(_) => "i64",
            Self::U64(_) => "u64",
            Self::F64(_) => "f64",
            Self::String(_) => "string",
            Self::Array(_) => "array",
        }
    }

    /// Return whether this value satisfies a declared type without conversion.
    #[must_use]
    pub fn matches_type(&self, expected: &FieldType) -> bool {
        match (self, expected) {
            (Self::Bool(_), FieldType::Bool)
            | (Self::I64(_), FieldType::I64)
            | (Self::U64(_), FieldType::U64)
            | (Self::F64(_), FieldType::F64)
            | (Self::String(_), FieldType::String) => true,
            (Self::Array(values), FieldType::Array(element)) => {
                values.iter().all(|value| value.matches_type(element))
            }
            _ => false,
        }
    }

    /// Convert a configured value to the declared field type.
    ///
    /// Configuration values are normalized once, during compilation. Runtime
    /// values are never coerced, so an Event whose value does not match the
    /// catalogue is rejected rather than silently compared.
    ///
    /// # Errors
    ///
    /// Returns [`ValueError`] when the value is incompatible with the type.
    pub fn coerce_config(self, expected: &FieldType) -> Result<Self, ValueError> {
        match (self, expected) {
            (Self::Null, _) => Ok(Self::Null),
            (Self::Bool(value), FieldType::Bool) => Ok(Self::Bool(value)),
            (Self::I64(value), FieldType::I64) => Ok(Self::I64(value)),
            (Self::U64(value), FieldType::U64) => Ok(Self::U64(value)),
            (Self::I64(value), FieldType::U64) => {
                u64::try_from(value)
                    .map(Self::U64)
                    .map_err(|_| ValueError::TypeMismatch {
                        actual: "i64",
                        expected: expected.clone(),
                    })
            }
            (Self::U64(value), FieldType::I64) => {
                i64::try_from(value)
                    .map(Self::I64)
                    .map_err(|_| ValueError::TypeMismatch {
                        actual: "u64",
                        expected: expected.clone(),
                    })
            }
            (Self::I64(value), FieldType::F64) => Ok(Self::F64(value as f64)),
            (Self::U64(value), FieldType::F64) => Ok(Self::F64(value as f64)),
            (Self::F64(value), FieldType::F64) => Ok(Self::F64(value)),
            (Self::String(value), FieldType::String) => Ok(Self::String(value)),
            (Self::Array(values), FieldType::Array(element)) => values
                .into_iter()
                .map(|value| value.coerce_config(element))
                .collect::<Result<Vec<_>, _>>()
                .map(Self::Array),
            (value, expected) => {
                // A YAML/JSON string may represent a typed scalar only when
                // the string is unambiguous and the target is textual; no
                // implicit string-to-number conversion is permitted.
                Err(ValueError::TypeMismatch {
                    actual: value.type_name(),
                    expected: expected.clone(),
                })
            }
        }
    }

    /// Convert this value into a scalar suitable for StateStore retention.
    ///
    /// # Errors
    ///
    /// Returns [`ValueError::NotScalar`] for null or array values.
    pub fn to_scalar(&self) -> Result<ScalarValue, ValueError> {
        match self {
            Self::Bool(value) => Ok(ScalarValue::Bool(*value)),
            Self::I64(value) => Ok(ScalarValue::I64(*value)),
            Self::U64(value) => Ok(ScalarValue::U64(*value)),
            Self::F64(value) => Ok(ScalarValue::F64(*value)),
            Self::String(value) => Ok(ScalarValue::String(value.clone())),
            Self::Null => Err(ValueError::NotScalar { actual: "null" }),
            Self::Array(_) => Err(ValueError::NotScalar { actual: "array" }),
        }
    }

    /// Estimate heap and inline bytes used by this value.
    #[must_use]
    pub fn estimated_bytes(&self) -> usize {
        match self {
            Self::Null | Self::Bool(_) | Self::I64(_) | Self::U64(_) | Self::F64(_) => 16,
            Self::String(value) => 16 + value.len(),
            Self::Array(values) => {
                16 + values
                    .iter()
                    .map(FieldValue::estimated_bytes)
                    .sum::<usize>()
            }
        }
    }

    /// Return whether this value can be compared with a configured operand
    /// without implicit conversion.
    #[must_use]
    pub fn is_comparable_with(&self, expected: &Self) -> bool {
        match (self, expected) {
            (Self::Null, _) | (_, Self::Null) => false,
            (Self::Bool(_), Self::Bool(_))
            | (Self::I64(_), Self::I64(_))
            | (Self::U64(_), Self::U64(_))
            | (Self::F64(_), Self::F64(_))
            | (Self::String(_), Self::String(_)) => true,
            (Self::Array(actual), Self::Array(expected)) => {
                actual.len() == expected.len()
                    && actual
                        .iter()
                        .zip(expected)
                        .all(|(actual, expected)| actual.is_comparable_with(expected))
            }
            _ => false,
        }
    }

    /// Return whether an array value contains the configured element, or a
    /// string value contains the configured substring.
    #[must_use]
    pub fn contains_value(&self, expected: &Self) -> bool {
        match self {
            Self::Array(values) => values.iter().any(|value| value == expected),
            Self::String(value) => expected
                .to_scalar()
                .ok()
                .and_then(|expected| expected.as_str().map(str::to_string))
                .is_some_and(|expected| value.contains(&expected)),
            _ => false,
        }
    }

    /// Return whether an array operand contains this scalar.
    #[must_use]
    pub fn contains_scalar(&self, actual: &ScalarValue) -> bool {
        match self {
            Self::Array(values) => values
                .iter()
                .any(|value| value.to_scalar().is_ok_and(|value| &value == actual)),
            _ => false,
        }
    }
}

/// Convert a scalar value into its declared field type.
impl From<&ScalarValue> for FieldType {
    fn from(value: &ScalarValue) -> Self {
        match value {
            ScalarValue::Bool(_) => Self::Bool,
            ScalarValue::I64(_) => Self::I64,
            ScalarValue::U64(_) => Self::U64,
            ScalarValue::F64(_) => Self::F64,
            ScalarValue::String(_) => Self::String,
        }
    }
}

/// Convert a scalar value into a generic field value.
impl From<ScalarValue> for FieldValue {
    fn from(value: ScalarValue) -> Self {
        value.to_field_value()
    }
}

impl ScalarValue {
    /// Return the human-readable type name of this scalar.
    #[must_use]
    pub fn type_name(&self) -> &'static str {
        match self {
            Self::Bool(_) => "bool",
            Self::I64(_) => "i64",
            Self::U64(_) => "u64",
            Self::F64(_) => "f64",
            Self::String(_) => "string",
        }
    }

    /// Convert the scalar into a generic field value.
    #[must_use]
    pub fn to_field_value(&self) -> FieldValue {
        match self {
            Self::Bool(value) => FieldValue::Bool(*value),
            Self::I64(value) => FieldValue::I64(*value),
            Self::U64(value) => FieldValue::U64(*value),
            Self::F64(value) => FieldValue::F64(*value),
            Self::String(value) => FieldValue::String(value.clone()),
        }
    }

    /// Estimate heap and inline bytes used by this scalar.
    #[must_use]
    pub fn estimated_bytes(&self) -> usize {
        match self {
            Self::String(value) => 16 + value.len(),
            _ => 16,
        }
    }

    /// Return the scalar as a string when it is textual.
    #[must_use]
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::String(value) => Some(value),
            _ => None,
        }
    }

    /// Return whether this scalar has the same type as a configured operand.
    #[must_use]
    pub fn is_comparable_with_scalar(&self, expected: &ScalarValue) -> bool {
        matches!(
            (self, expected),
            (Self::Bool(_), Self::Bool(_))
                | (Self::I64(_), Self::I64(_))
                | (Self::U64(_), Self::U64(_))
                | (Self::F64(_), Self::F64(_))
                | (Self::String(_), Self::String(_))
        )
    }

    /// Compare equality with a configured operand without coercion.
    #[must_use]
    pub fn equals_value(&self, expected: &FieldValue) -> Option<bool> {
        let expected = expected.to_scalar().ok()?;
        self.is_comparable_with_scalar(&expected)
            .then(|| &expected == self)
    }

    /// Compare ordering with a configured numeric operand.
    #[must_use]
    pub fn ordering_value(&self, expected: &FieldValue) -> Option<std::cmp::Ordering> {
        let expected = expected.to_scalar().ok()?;
        match (self, expected) {
            (Self::I64(actual), Self::I64(expected)) => Some(actual.cmp(&expected)),
            (Self::U64(actual), Self::U64(expected)) => Some(actual.cmp(&expected)),
            (Self::F64(actual), Self::F64(expected)) => actual.partial_cmp(&expected),
            _ => None,
        }
    }

    /// Format the scalar for a template, optionally with fixed precision.
    ///
    /// `fixed(Some(n))` is accepted only for numeric scalars. Integer scalars
    /// are widened to `f64` solely for formatting; comparisons never coerce.
    ///
    /// # Errors
    ///
    /// Returns [`ValueError`] when fixed formatting is requested for a
    /// non-numeric value.
    pub fn render(&self, fixed: Option<u8>) -> Result<String, ValueError> {
        match (self, fixed) {
            (Self::Bool(value), None) => Ok(value.to_string()),
            (Self::I64(value), None) => Ok(value.to_string()),
            (Self::U64(value), None) => Ok(value.to_string()),
            (Self::F64(value), None) => Ok(shortest_float(*value)),
            (Self::String(value), None) => Ok(value.clone()),
            (Self::I64(value), Some(precision)) => Ok(format!(
                "{:.width$}",
                *value as f64,
                width = usize::from(precision)
            )),
            (Self::U64(value), Some(precision)) => Ok(format!(
                "{:.width$}",
                *value as f64,
                width = usize::from(precision)
            )),
            (Self::F64(value), Some(precision)) => {
                Ok(format!("{value:.width$}", width = usize::from(precision)))
            }
            (scalar, Some(_)) => Err(ValueError::TypeMismatch {
                actual: scalar.type_name(),
                expected: FieldType::F64,
            }),
        }
    }
}

/// Format a float with Rust's deterministic shortest round-trip rendering.
fn shortest_float(value: f64) -> String {
    if value.is_nan() {
        "NaN".to_string()
    } else if value == f64::INFINITY {
        "inf".to_string()
    } else if value == f64::NEG_INFINITY {
        "-inf".to_string()
    } else {
        format!("{value}")
    }
}

impl fmt::Display for FieldType {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Bool => formatter.write_str("bool"),
            Self::I64 => formatter.write_str("i64"),
            Self::U64 => formatter.write_str("u64"),
            Self::F64 => formatter.write_str("f64"),
            Self::String => formatter.write_str("string"),
            Self::Array(element) => write!(formatter, "array<{element}>"),
        }
    }
}

impl FieldType {
    /// Parse a catalogue type name such as `string` or `array<uint64>`.
    ///
    /// # Errors
    ///
    /// Returns [`ValueError::UnknownType`] for unsupported names.
    pub fn parse(name: &str) -> Result<Self, ValueError> {
        match name {
            "bool" => Ok(Self::Bool),
            "i64" | "int64" | "integer" => Ok(Self::I64),
            "u64" | "uint64" => Ok(Self::U64),
            "f64" | "float64" | "number" => Ok(Self::F64),
            "string" => Ok(Self::String),
            other => {
                if let Some(inner) = other
                    .strip_prefix("array<")
                    .and_then(|rest| rest.strip_suffix('>'))
                {
                    return Ok(Self::Array(Box::new(Self::parse(inner)?)));
                }
                Err(ValueError::UnknownType(other.to_string()))
            }
        }
    }

    /// Return whether the type is numeric.
    #[must_use]
    pub fn is_numeric(&self) -> bool {
        matches!(self, Self::I64 | Self::U64 | Self::F64)
    }
}

impl<'de> Deserialize<'de> for FieldValue {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct FieldValueVisitor;

        impl<'de> Visitor<'de> for FieldValueVisitor {
            type Value = FieldValue;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a bool, integer, float, string, null, or array")
            }

            fn visit_bool<E>(self, value: bool) -> Result<Self::Value, E> {
                Ok(FieldValue::Bool(value))
            }

            fn visit_i64<E>(self, value: i64) -> Result<Self::Value, E> {
                Ok(FieldValue::I64(value))
            }

            fn visit_u64<E>(self, value: u64) -> Result<Self::Value, E> {
                Ok(FieldValue::U64(value))
            }

            fn visit_i128<E>(self, value: i128) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                i64::try_from(value)
                    .map(FieldValue::I64)
                    .map_err(|_| E::custom("integer is out of range"))
            }

            fn visit_u128<E>(self, value: u128) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                u64::try_from(value)
                    .map(FieldValue::U64)
                    .map_err(|_| E::custom("integer is out of range"))
            }

            fn visit_f64<E>(self, value: f64) -> Result<Self::Value, E> {
                Ok(FieldValue::F64(value))
            }

            fn visit_str<E>(self, value: &str) -> Result<Self::Value, E> {
                Ok(FieldValue::String(value.to_string()))
            }

            fn visit_string<E>(self, value: String) -> Result<Self::Value, E> {
                Ok(FieldValue::String(value))
            }

            fn visit_unit<E>(self) -> Result<Self::Value, E> {
                Ok(FieldValue::Null)
            }

            fn visit_seq<A>(self, mut sequence: A) -> Result<Self::Value, A::Error>
            where
                A: SeqAccess<'de>,
            {
                let mut values = Vec::with_capacity(sequence.size_hint().unwrap_or(0).min(64));
                while let Some(value) = sequence.next_element()? {
                    values.push(value);
                }
                Ok(FieldValue::Array(values))
            }

            fn visit_map<A>(self, mut accessed: A) -> Result<Self::Value, A::Error>
            where
                A: MapAccess<'de>,
            {
                // Consume the map so the error location is accurate, then
                // report an unsupported value. Nested objects are deliberately
                // outside the field model.
                while accessed
                    .next_entry::<serde::de::IgnoredAny, serde::de::IgnoredAny>()?
                    .is_some()
                {}
                Err(de::Error::custom(
                    "objects are not supported as field values",
                ))
            }
        }

        deserializer.deserialize_any(FieldValueVisitor)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn json_values_round_trip_and_keep_types() {
        let value: FieldValue = serde_json::from_str("null").expect("null");
        assert_eq!(value, FieldValue::Null);
        let value: FieldValue = serde_json::from_str("true").expect("bool");
        assert_eq!(value, FieldValue::Bool(true));
        let value: FieldValue = serde_json::from_str("-4").expect("i64");
        assert_eq!(value, FieldValue::I64(-4));
        let value: FieldValue = serde_json::from_str("4").expect("u64");
        assert_eq!(value, FieldValue::U64(4));
        let value: FieldValue = serde_json::from_str("1.5").expect("f64");
        assert_eq!(value, FieldValue::F64(1.5));
        let value: FieldValue = serde_json::from_str("\"x\"").expect("string");
        assert_eq!(value, FieldValue::String("x".to_string()));
        let value: FieldValue = serde_json::from_str("[1,\"a\"]").expect("array");
        assert_eq!(
            value,
            FieldValue::Array(vec![
                FieldValue::U64(1),
                FieldValue::String("a".to_string())
            ])
        );
        assert_eq!(
            serde_json::to_string(&FieldValue::Bool(true)).expect("encode"),
            "true"
        );
        assert_eq!(
            serde_json::to_string(&FieldValue::Array(vec![FieldValue::I64(1)])).expect("encode"),
            "[1]"
        );
    }

    #[test]
    fn yaml_uses_the_same_typed_model() {
        let values: Vec<FieldValue> =
            serde_yaml_ng::from_str("[1, -2, 3.5, true, false, x]").expect("yaml");
        assert_eq!(values[0], FieldValue::U64(1));
        assert_eq!(values[1], FieldValue::I64(-2));
        assert_eq!(values[2], FieldValue::F64(3.5));
        assert_eq!(values[3], FieldValue::Bool(true));
        assert_eq!(values[4], FieldValue::Bool(false));
        assert_eq!(values[5], FieldValue::String("x".to_string()));
        let tagged: Result<FieldValue, _> = serde_yaml_ng::from_str("!Fired value");
        assert!(tagged.is_err());
        let complex: Result<FieldValue, _> = serde_yaml_ng::from_str("? [1, 2]\n: value");
        assert!(complex.is_err());
    }

    #[test]
    fn nested_objects_are_rejected() {
        let result: Result<FieldValue, _> = serde_json::from_str("{\"a\":1}");
        assert!(result.is_err());
        let result: Result<FieldValue, _> = serde_yaml_ng::from_str("a: 1");
        assert!(result.is_err());
    }

    #[test]
    fn integers_beyond_u64_are_not_silently_truncated() {
        // serde_json represents this value as a float because it cannot fit
        // u64. Ingress then rejects it when the catalogue declares an integer.
        let value: FieldValue = serde_json::from_str("184467440737095516160").expect("float");
        assert!(matches!(value, FieldValue::F64(_)));
    }

    #[test]
    fn types_and_coercion_are_strict() {
        assert_eq!(FieldValue::Null.type_name(), "null");
        assert_eq!(FieldValue::Array(vec![]).type_name(), "array");
        assert!(FieldValue::U64(3).coerce_config(&FieldType::I64).is_ok());
        assert!(FieldValue::I64(-1).coerce_config(&FieldType::U64).is_err());
        assert!(FieldValue::U64(3).coerce_config(&FieldType::F64).is_ok());
        assert!(FieldValue::String("3".into())
            .coerce_config(&FieldType::F64)
            .is_err());
        assert!(FieldValue::Bool(true)
            .coerce_config(&FieldType::Bool)
            .is_ok());
        assert_eq!(
            FieldValue::Null
                .coerce_config(&FieldType::String)
                .expect("null"),
            FieldValue::Null
        );
        assert!(FieldValue::I64(1)
            .coerce_config(&FieldType::Array(Box::new(FieldType::I64)))
            .is_err());
        assert_eq!(
            FieldValue::Array(vec![FieldValue::U64(1)])
                .coerce_config(&FieldType::Array(Box::new(FieldType::I64)))
                .expect("array"),
            FieldValue::Array(vec![FieldValue::I64(1)])
        );
        assert!(FieldValue::Bool(true)
            .coerce_config(&FieldType::I64)
            .is_err());
        assert!(FieldValue::String("x".into())
            .coerce_config(&FieldType::String)
            .is_ok());
    }

    #[test]
    fn declared_types_accept_exact_values() {
        assert!(FieldValue::Bool(true).matches_type(&FieldType::Bool));
        assert!(FieldValue::I64(1).matches_type(&FieldType::I64));
        assert!(FieldValue::U64(1).matches_type(&FieldType::U64));
        assert!(FieldValue::F64(1.0).matches_type(&FieldType::F64));
        assert!(FieldValue::String("x".into()).matches_type(&FieldType::String));
        assert!(FieldValue::Array(vec![FieldValue::String("x".into())])
            .matches_type(&FieldType::Array(Box::new(FieldType::String))));
        assert!(!FieldValue::U64(1).matches_type(&FieldType::I64));
        assert!(!FieldValue::Null.matches_type(&FieldType::String));
        assert!(!FieldValue::Array(vec![FieldValue::U64(1)])
            .matches_type(&FieldType::Array(Box::new(FieldType::String))));
    }

    #[test]
    fn type_names_round_trip() {
        for (name, field_type) in [
            ("bool", FieldType::Bool),
            ("i64", FieldType::I64),
            ("int64", FieldType::I64),
            ("integer", FieldType::I64),
            ("u64", FieldType::U64),
            ("uint64", FieldType::U64),
            ("f64", FieldType::F64),
            ("float64", FieldType::F64),
            ("number", FieldType::F64),
            ("string", FieldType::String),
        ] {
            assert_eq!(FieldType::parse(name).expect("type"), field_type);
        }
        assert_eq!(
            FieldType::parse("array<string>").expect("array"),
            FieldType::Array(Box::new(FieldType::String))
        );
        assert!(FieldType::parse("array<").is_err());
        assert!(FieldType::parse("unknown").is_err());
        assert_eq!(
            FieldType::Array(Box::new(FieldType::U64)).to_string(),
            "array<u64>"
        );
        assert_eq!(FieldType::Bool.to_string(), "bool");
        assert_eq!(FieldType::I64.to_string(), "i64");
        assert_eq!(FieldType::F64.to_string(), "f64");
        assert_eq!(FieldType::String.to_string(), "string");
        assert!(FieldType::F64.is_numeric());
        assert!(!FieldType::String.is_numeric());
    }

    #[test]
    fn scalars_convert_and_render_deterministically() {
        assert_eq!(
            FieldValue::String("x".into()).to_scalar().expect("scalar"),
            ScalarValue::String("x".into())
        );
        assert_eq!(
            FieldValue::Bool(true).to_scalar().expect("scalar"),
            ScalarValue::Bool(true)
        );
        assert_eq!(
            FieldValue::I64(-1).to_scalar().expect("scalar"),
            ScalarValue::I64(-1)
        );
        assert_eq!(
            FieldValue::U64(1).to_scalar().expect("scalar"),
            ScalarValue::U64(1)
        );
        assert_eq!(
            FieldValue::F64(1.5).to_scalar().expect("scalar"),
            ScalarValue::F64(1.5)
        );
        assert!(FieldValue::Null.to_scalar().is_err());
        assert!(FieldValue::Array(vec![]).to_scalar().is_err());

        assert_eq!(ScalarValue::F64(1.5).to_field_value(), FieldValue::F64(1.5));
        assert_eq!(
            ScalarValue::Bool(true).render(None).expect("render"),
            "true"
        );
        assert_eq!(ScalarValue::I64(-2).render(None).expect("render"), "-2");
        assert_eq!(ScalarValue::U64(2).render(None).expect("render"), "2");
        assert_eq!(ScalarValue::F64(2.0).render(None).expect("render"), "2");
        assert_eq!(ScalarValue::F64(1.25).render(None).expect("render"), "1.25");
        assert_eq!(
            ScalarValue::F64(f64::NAN).render(None).expect("render"),
            "NaN"
        );
        assert_eq!(
            ScalarValue::F64(f64::INFINITY)
                .render(None)
                .expect("render"),
            "inf"
        );
        assert_eq!(
            ScalarValue::F64(f64::NEG_INFINITY)
                .render(None)
                .expect("render"),
            "-inf"
        );
        assert_eq!(
            ScalarValue::F64(1.256).render(Some(2)).expect("render"),
            "1.26"
        );
        assert_eq!(ScalarValue::I64(2).render(Some(1)).expect("render"), "2.0");
        assert_eq!(ScalarValue::U64(2).render(Some(1)).expect("render"), "2.0");
        assert_eq!(
            ScalarValue::String("x".into())
                .render(None)
                .expect("render"),
            "x"
        );
        assert!(ScalarValue::Bool(true).render(Some(1)).is_err());
        assert_eq!(ScalarValue::String("x".into()).type_name(), "string");
        assert_eq!(ScalarValue::Bool(true).type_name(), "bool");
        assert_eq!(ScalarValue::I64(1).type_name(), "i64");
        assert_eq!(ScalarValue::U64(1).type_name(), "u64");
        assert_eq!(ScalarValue::F64(1.0).type_name(), "f64");
        assert!(ScalarValue::String("x".into()).estimated_bytes() > 16);
        assert_eq!(ScalarValue::Bool(true).estimated_bytes(), 16);
        assert!(FieldValue::String("x".into()).estimated_bytes() > 16);
        assert!(FieldValue::Array(vec![FieldValue::String("x".into())]).estimated_bytes() > 16);
        assert_eq!(FieldValue::Bool(true).estimated_bytes(), 16);
    }

    #[test]
    fn values_error_display_is_stable() {
        assert!(ValueError::NotScalar { actual: "array" }
            .to_string()
            .contains("array"));
        assert!(ValueError::TypeMismatch {
            actual: "string",
            expected: FieldType::U64
        }
        .to_string()
        .contains("u64"));
        assert!(ValueError::UnknownType("x".into())
            .to_string()
            .contains('x'));
        assert!(ValueError::StringTooLong { maximum: 4 }
            .to_string()
            .contains('4'));
    }

    #[test]
    fn comparisons_are_typed_and_never_coerce() {
        assert!(FieldValue::U64(1).is_comparable_with(&FieldValue::U64(2)));
        assert!(!FieldValue::U64(1).is_comparable_with(&FieldValue::I64(1)));
        assert!(!FieldValue::Null.is_comparable_with(&FieldValue::Null));
        assert!(FieldValue::Array(vec![FieldValue::U64(1)])
            .is_comparable_with(&FieldValue::Array(vec![FieldValue::U64(2)])));
        assert!(!FieldValue::Array(vec![FieldValue::U64(1)])
            .is_comparable_with(&FieldValue::Array(vec![])));
        assert!(FieldValue::Array(vec![
            FieldValue::String("a".into()),
            FieldValue::String("b".into())
        ])
        .contains_value(&FieldValue::String("b".into())));
        assert!(
            FieldValue::String("hello".into()).contains_value(&FieldValue::String("ell".into()))
        );
        assert!(!FieldValue::String("hello".into()).contains_value(&FieldValue::U64(1)));
        assert!(FieldValue::Array(vec![FieldValue::U64(1)]).contains_scalar(&ScalarValue::U64(1)));
        assert!(!FieldValue::U64(1).contains_scalar(&ScalarValue::U64(1)));

        assert_eq!(ScalarValue::String("x".into()).as_str(), Some("x"));
        assert_eq!(ScalarValue::U64(1).as_str(), None);
        assert!(ScalarValue::U64(1).is_comparable_with_scalar(&ScalarValue::U64(2)));
        assert!(!ScalarValue::U64(1).is_comparable_with_scalar(&ScalarValue::F64(1.0)));
        assert_eq!(
            ScalarValue::U64(1).equals_value(&FieldValue::U64(1)),
            Some(true)
        );
        assert_eq!(
            ScalarValue::U64(1).equals_value(&FieldValue::String("1".into())),
            None
        );
        assert_eq!(
            ScalarValue::U64(2).ordering_value(&FieldValue::U64(1)),
            Some(std::cmp::Ordering::Greater)
        );
        assert_eq!(
            ScalarValue::String("b".into()).ordering_value(&FieldValue::String("a".into())),
            None
        );
        assert_eq!(FieldType::from(&ScalarValue::F64(1.0)), FieldType::F64);
        assert_eq!(
            FieldValue::from(ScalarValue::Bool(true)),
            FieldValue::Bool(true)
        );
    }

    #[test]
    fn remaining_type_and_scalar_paths_are_exercised() {
        assert_eq!(
            serde_json::to_string(&FieldType::Array(Box::new(FieldType::U64))).expect("serialize"),
            "\"array<u64>\""
        );
        assert_eq!(FieldValue::F64(1.0).type_name(), "f64");
        assert!(FieldValue::I64(1).coerce_config(&FieldType::I64).is_ok());
        assert!(FieldValue::U64(1).coerce_config(&FieldType::U64).is_ok());
        assert!(FieldValue::U64(u64::MAX)
            .coerce_config(&FieldType::I64)
            .is_err());
        assert!(FieldValue::I64(1).coerce_config(&FieldType::F64).is_ok());
        assert!(FieldValue::F64(1.0).coerce_config(&FieldType::F64).is_ok());
        assert!(!FieldValue::U64(1).contains_value(&FieldValue::U64(1)));
        assert_eq!(FieldType::from(&ScalarValue::Bool(true)), FieldType::Bool);
        assert_eq!(FieldType::from(&ScalarValue::I64(1)), FieldType::I64);
        assert_eq!(FieldType::from(&ScalarValue::U64(1)), FieldType::U64);
        assert_eq!(
            FieldType::from(&ScalarValue::String("x".into())),
            FieldType::String
        );
        assert_eq!(
            ScalarValue::Bool(true).to_field_value(),
            FieldValue::Bool(true)
        );
        assert_eq!(ScalarValue::I64(-1).to_field_value(), FieldValue::I64(-1));
        assert_eq!(ScalarValue::U64(1).to_field_value(), FieldValue::U64(1));
        assert_eq!(
            ScalarValue::String("x".into()).to_field_value(),
            FieldValue::String("x".into())
        );
        assert_eq!(
            ScalarValue::I64(2).ordering_value(&FieldValue::I64(1)),
            Some(std::cmp::Ordering::Greater)
        );
        assert_eq!(
            ScalarValue::F64(1.0).ordering_value(&FieldValue::F64(2.0)),
            Some(std::cmp::Ordering::Less)
        );
        assert_eq!(
            ScalarValue::Bool(true).ordering_value(&FieldValue::Bool(false)),
            None
        );
    }

    #[test]
    fn wide_integers_are_converted_or_rejected() {
        use serde::de::value::{Error as ValueError, I128Deserializer, U128Deserializer};

        let wide =
            FieldValue::deserialize(U128Deserializer::<ValueError>::new(7)).expect("in-range u128");
        assert_eq!(wide, FieldValue::U64(7));
        let too_wide = FieldValue::deserialize(U128Deserializer::<ValueError>::new(
            u128::from(u64::MAX) + 1,
        ))
        .expect_err("out-of-range u128");
        assert!(too_wide.to_string().contains("out of range"));

        let negative = FieldValue::deserialize(I128Deserializer::<ValueError>::new(-7))
            .expect("in-range i128");
        assert_eq!(negative, FieldValue::I64(-7));
        let too_small = FieldValue::deserialize(I128Deserializer::<ValueError>::new(
            i128::from(i64::MIN) - 1,
        ))
        .expect_err("out-of-range i128");
        assert!(too_small.to_string().contains("out of range"));

        let none: FieldValue = serde_yaml_ng::from_str("~").expect("null");
        assert_eq!(none, FieldValue::Null);
    }
}
