//! Typed, serializable identifiers used throughout fired.
//!
//! Identifiers are source-scoped logical names. They are intentionally kept
//! as validated strings: no hashing or interning is required at the scale of
//! one desktop configuration.

use std::fmt;

use serde::{Deserialize, Serialize};
use thiserror::Error;

/// An invalid identifier.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum IdentifierError {
    /// The identifier was empty.
    #[error("{kind} must not be empty")]
    Empty {
        /// Kind of identifier.
        kind: &'static str,
    },
    /// The identifier exceeded its byte limit.
    #[error("{kind} must be at most {maximum} bytes")]
    TooLong {
        /// Kind of identifier.
        kind: &'static str,
        /// Maximum accepted bytes.
        maximum: usize,
    },
    /// The identifier contained a disallowed character.
    #[error("{kind} contains an invalid character")]
    InvalidCharacter {
        /// Kind of identifier.
        kind: &'static str,
    },
}

fn validate_name(value: &str, kind: &'static str, maximum: usize) -> Result<(), IdentifierError> {
    if value.is_empty() {
        return Err(IdentifierError::Empty { kind });
    }
    if value.len() > maximum {
        return Err(IdentifierError::TooLong { kind, maximum });
    }
    if value.chars().any(char::is_control) {
        return Err(IdentifierError::InvalidCharacter { kind });
    }
    Ok(())
}

macro_rules! identifier {
    ($name:ident, $kind:literal, $maximum:expr) => {
        #[doc = concat!("A validated ", $kind, " identifier.")]
        #[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
        #[serde(transparent)]
        pub struct $name(String);

        impl $name {
            #[doc = concat!("Create a ", $kind, " identifier, validating its length and characters.")]
            ///
            /// # Errors
            ///
            /// Returns [`IdentifierError`] when the value is empty, too long,
            /// or contains control characters.
            pub fn new(value: impl Into<String>) -> Result<Self, IdentifierError> {
                let value = value.into();
                validate_name(&value, $kind, $maximum)?;
                Ok(Self(value))
            }

            /// Borrow the identifier as a string slice.
            #[must_use]
            pub fn as_str(&self) -> &str {
                &self.0
            }

            /// Consume the identifier and return its owned string.
            #[must_use]
            pub fn into_string(self) -> String {
                self.0
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str(&self.0)
            }
        }

        impl AsRef<str> for $name {
            fn as_ref(&self) -> &str {
                &self.0
            }
        }

        impl TryFrom<&str> for $name {
            type Error = IdentifierError;

            fn try_from(value: &str) -> Result<Self, Self::Error> {
                Self::new(value)
            }
        }

        impl TryFrom<String> for $name {
            type Error = IdentifierError;

            fn try_from(value: String) -> Result<Self, Self::Error> {
                Self::new(value)
            }
        }
    };
}

identifier!(SourceId, "source", 64);
identifier!(EventName, "event", 128);
identifier!(ObjectType, "object type", 64);
identifier!(FieldName, "field", 128);

/// A canonical, source-scoped object identity.
///
/// For D-Bus sources this is the complete object path. The configured byte
/// limit is enforced by the StateStore and by Beacon adapters before an object
/// is retained.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ObjectId(String);

impl ObjectId {
    /// Create an object identifier from an untrusted string.
    ///
    /// # Errors
    ///
    /// Returns [`IdentifierError`] when the value is empty or contains control
    /// characters. The caller is responsible for enforcing the configured
    /// maximum object-identifier byte length.
    pub fn new(value: impl Into<String>) -> Result<Self, IdentifierError> {
        let value = value.into();
        validate_name(&value, "object", 4096)?;
        Ok(Self(value))
    }

    /// Borrow the identifier as a string slice.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Consume the identifier and return its owned string.
    #[must_use]
    pub fn into_string(self) -> String {
        self.0
    }
}

impl fmt::Display for ObjectId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl AsRef<str> for ObjectId {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl TryFrom<&str> for ObjectId {
    type Error = IdentifierError;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identifiers_accept_ordinary_values() {
        let source = SourceId::new("upower").expect("valid");
        assert_eq!(source.as_str(), "upower");
        assert_eq!(source.to_string(), "upower");
        assert_eq!(source.as_ref(), "upower");
        assert_eq!(source.into_string(), "upower");
        let object = ObjectId::new("/org/freedesktop/UPower").expect("valid");
        assert_eq!(object.to_string(), "/org/freedesktop/UPower");
        assert_eq!(ObjectId::try_from("/a").expect("valid").as_str(), "/a");
    }

    #[test]
    fn identifiers_reject_empty_too_long_and_control_values() {
        assert!(matches!(
            SourceId::new(""),
            Err(IdentifierError::Empty { .. })
        ));
        assert!(matches!(
            SourceId::new("x".repeat(65)),
            Err(IdentifierError::TooLong { .. })
        ));
        assert!(matches!(
            EventName::new("bad\nname"),
            Err(IdentifierError::InvalidCharacter { .. })
        ));
        assert!(matches!(
            ObjectType::new(""),
            Err(IdentifierError::Empty { .. })
        ));
        assert!(matches!(
            FieldName::new("x".repeat(129)),
            Err(IdentifierError::TooLong { .. })
        ));
        assert!(matches!(
            ObjectId::new(""),
            Err(IdentifierError::Empty { .. })
        ));
        assert!(matches!(
            ObjectId::new("x".repeat(4097)),
            Err(IdentifierError::TooLong { .. })
        ));
        assert!(matches!(
            ObjectId::new("bad\0name"),
            Err(IdentifierError::InvalidCharacter { .. })
        ));
        assert!(matches!(
            SourceId::try_from(String::new()),
            Err(IdentifierError::Empty { .. })
        ));
    }

    #[test]
    fn identifier_deserialization_is_transparent() {
        let source: SourceId = serde_json::from_str("\"upower\"").expect("valid");
        assert_eq!(source.as_str(), "upower");
        let encoded = serde_json::to_string(&source).expect("serializable");
        assert_eq!(encoded, "\"upower\"");
    }

    #[test]
    fn borrowed_and_owned_conversions_are_available() {
        assert_eq!(SourceId::try_from("a").expect("source").as_str(), "a");
        assert_eq!(EventName::try_from("b").expect("event").as_str(), "b");
        assert_eq!(ObjectType::try_from("c").expect("type").as_str(), "c");
        assert_eq!(FieldName::try_from("d").expect("field").as_str(), "d");
        let object = ObjectId::new("/o").expect("object");
        assert_eq!(object.as_ref(), "/o");
        assert_eq!(object.into_string(), "/o");
    }
}
