//! The small argument-template grammar.
//!
//! Supported forms are `{{ event.field }}`, `{{ state.field }}`, and the
//! numeric formatter `{{ field | fixed(n) }}`. A general expression or
//! template language is deliberately not implemented.

use std::collections::BTreeSet;

use regex::Regex;
use thiserror::Error;

use crate::event::{EventData, FieldScope, ScalarValue};

/// Maximum accepted fixed-formatting precision.
pub const MAX_FIXED_PRECISION: u8 = 9;

/// Maximum accepted bytes for one rendered argument.
pub const MAX_ARGUMENT_BYTES: usize = 65_536;

/// A compiled template failure.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum TemplateError {
    /// An opening delimiter had no closing delimiter.
    #[error("unterminated template expression")]
    Unterminated,
    /// A closing delimiter appeared without an opening delimiter.
    #[error("unexpected template closing delimiter")]
    UnexpectedClosing,
    /// An expression was empty.
    #[error("empty template expression")]
    EmptyExpression,
    /// A reference did not use `event.` or `state.`.
    #[error("reference `{0}` must start with `event.` or `state.`")]
    InvalidReference(String),
    /// A field name was empty.
    #[error("template reference has an empty field name")]
    EmptyField,
    /// A formatter was unknown.
    #[error("unknown template formatter `{0}`")]
    UnknownFormatter(String),
    /// Fixed precision was not a number.
    #[error("fixed formatter requires a non-negative integer precision")]
    InvalidPrecision,
    /// Fixed precision exceeded the accepted limit.
    #[error("fixed precision must be at most {MAX_FIXED_PRECISION}")]
    PrecisionTooLarge,
    /// Fixed formatting was applied to a non-numeric field.
    #[error("fixed formatter requires a numeric field")]
    FixedOnNonNumeric,
    /// Rendering found no value for a referenced field.
    #[error("no value for `{scope}.{field}`")]
    MissingValue {
        /// Field namespace.
        scope: FieldScope,
        /// Field name.
        field: String,
    },
    /// A value was an array or null and cannot be interpolated.
    #[error("`{scope}.{field}` is not a scalar")]
    NonScalar {
        /// Field namespace.
        scope: FieldScope,
        /// Field name.
        field: String,
    },
    /// A rendered argument exceeded its byte limit.
    #[error("rendered argument exceeds {maximum} bytes")]
    ArgumentTooLong {
        /// Maximum accepted bytes.
        maximum: usize,
    },
    /// A rendered value contained a NUL byte.
    #[error("rendered argument contains NUL")]
    NulInArgument,
    /// A rendered argument did not satisfy its configured validation.
    #[error("rendered argument for `{field}` did not satisfy validation")]
    ValidationFailed {
        /// Field that was validated.
        field: String,
    },
    /// The number of arguments exceeded the configured limit.
    #[error("too many command arguments")]
    TooManyArguments,
}

/// One literal or field part.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TemplatePart {
    /// Literal text copied verbatim.
    Literal(String),
    /// Referenced field with optional fixed precision.
    Field {
        /// Field namespace.
        scope: FieldScope,
        /// Field name.
        field: String,
        /// Fixed fractional digits.
        fixed: Option<u8>,
    },
}

/// A compiled argument template.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Template {
    /// Ordered parts.
    pub parts: Vec<TemplatePart>,
}

impl Template {
    /// Compile template source.
    ///
    /// # Errors
    ///
    /// Returns [`TemplateError`] for malformed expressions, unsupported
    /// formatters, or an empty reference.
    pub fn parse(source: &str) -> Result<Self, TemplateError> {
        if source.len() > 65_536 {
            return Err(TemplateError::ArgumentTooLong { maximum: 65_536 });
        }
        let mut parts = Vec::new();
        let mut remaining = source;
        while let Some(start) = remaining.find("{{") {
            if let Some(close) = remaining[..start].find("}}") {
                let _ = close;
                return Err(TemplateError::UnexpectedClosing);
            }
            if start > 0 {
                parts.push(TemplatePart::Literal(remaining[..start].to_string()));
            }
            let after_open = &remaining[start + 2..];
            let Some(end) = after_open.find("}}") else {
                return Err(TemplateError::Unterminated);
            };
            let expression = after_open[..end].trim();
            if expression.is_empty() {
                return Err(TemplateError::EmptyExpression);
            }
            if expression.contains("{{") {
                return Err(TemplateError::Unterminated);
            }
            parts.push(parse_expression(expression)?);
            remaining = &after_open[end + 2..];
        }
        if remaining.contains("}}") {
            return Err(TemplateError::UnexpectedClosing);
        }
        if !remaining.is_empty() || parts.is_empty() {
            parts.push(TemplatePart::Literal(remaining.to_string()));
        }
        Ok(Self { parts })
    }

    /// Compile a literal argument that contains no template expressions.
    #[must_use]
    pub fn literal(value: &str) -> Self {
        Self {
            parts: vec![TemplatePart::Literal(value.to_string())],
        }
    }

    /// Return all field references in deterministic order.
    #[must_use]
    pub fn requirements(&self) -> BTreeSet<(FieldScope, String)> {
        self.parts
            .iter()
            .filter_map(|part| match part {
                TemplatePart::Field { scope, field, .. } => Some((*scope, field.clone())),
                TemplatePart::Literal(_) => None,
            })
            .collect()
    }

    /// Render the template against one Event and one object's state fields.
    ///
    /// # Errors
    ///
    /// Returns [`TemplateError`] when a referenced value is missing, is not a
    /// scalar, or cannot be formatted.
    pub fn render<F>(&self, event: &EventData, state: F) -> Result<String, TemplateError>
    where
        F: Fn(&str) -> Option<ScalarValue>,
    {
        let mut output = String::new();
        for part in &self.parts {
            match part {
                TemplatePart::Literal(text) => output.push_str(text),
                TemplatePart::Field {
                    scope,
                    field,
                    fixed,
                } => {
                    let value = match scope {
                        FieldScope::Event => event
                            .get(field)
                            .map(|value| value.to_scalar())
                            .transpose()
                            .map_err(|_| TemplateError::NonScalar {
                                scope: *scope,
                                field: field.clone(),
                            })?
                            .ok_or_else(|| TemplateError::MissingValue {
                                scope: *scope,
                                field: field.clone(),
                            })?,
                        FieldScope::State => {
                            state(field).ok_or_else(|| TemplateError::MissingValue {
                                scope: *scope,
                                field: field.clone(),
                            })?
                        }
                    };
                    output.push_str(
                        &value
                            .render(*fixed)
                            .map_err(|_| TemplateError::FixedOnNonNumeric)?,
                    );
                }
            }
        }
        if output.len() > 65_536 {
            return Err(TemplateError::ArgumentTooLong { maximum: 65_536 });
        }
        if output.contains('\0') {
            return Err(TemplateError::NulInArgument);
        }
        Ok(output)
    }
}

fn parse_expression(expression: &str) -> Result<TemplatePart, TemplateError> {
    let mut pieces = expression.split('|');
    let reference = pieces.next().unwrap_or("").trim();
    let formatter = pieces.next().map(str::trim);
    if pieces.next().is_some() {
        return Err(TemplateError::UnknownFormatter(expression.to_string()));
    }
    let (scope, field) = reference
        .split_once('.')
        .ok_or_else(|| TemplateError::InvalidReference(reference.to_string()))?;
    let scope = match scope.trim() {
        "event" => FieldScope::Event,
        "state" => FieldScope::State,
        _ => return Err(TemplateError::InvalidReference(reference.to_string())),
    };
    let field = field.trim();
    if field.is_empty() {
        return Err(TemplateError::EmptyField);
    }
    if field.chars().any(char::is_whitespace) {
        return Err(TemplateError::InvalidReference(reference.to_string()));
    }
    let fixed = match formatter {
        None => None,
        Some(formatter) => {
            let inner = formatter
                .strip_prefix("fixed(")
                .and_then(|rest| rest.strip_suffix(')'))
                .ok_or_else(|| TemplateError::UnknownFormatter(formatter.to_string()))?;
            let precision: u8 = inner
                .trim()
                .parse()
                .map_err(|_| TemplateError::InvalidPrecision)?;
            if precision > MAX_FIXED_PRECISION {
                return Err(TemplateError::PrecisionTooLarge);
            }
            Some(precision)
        }
    };
    Ok(TemplatePart::Field {
        scope,
        field: field.to_string(),
        fixed,
    })
}

/// One compiled command argument with optional validation.
#[derive(Debug, Clone)]
pub struct CompiledArgument {
    /// Compiled template.
    pub template: Template,
    /// Optional rendered-value validation.
    pub validation: Option<Regex>,
}

impl CompiledArgument {
    /// Construct an argument.
    #[must_use]
    pub fn new(template: Template, validation: Option<Regex>) -> Self {
        Self {
            template,
            validation,
        }
    }
}

/// Render all arguments for one action.
///
/// # Errors
///
/// Returns [`TemplateError`] when any argument cannot be rendered or fails its
/// validation. No action is submitted when rendering fails.
pub fn render_arguments<F>(
    arguments: &[CompiledArgument],
    event: &EventData,
    state: F,
) -> Result<Vec<String>, TemplateError>
where
    F: Fn(&str) -> Option<ScalarValue>,
{
    if arguments.len() > argument_limits::MAX_ARGUMENTS {
        return Err(TemplateError::TooManyArguments);
    }
    let mut rendered = Vec::with_capacity(arguments.len());
    for argument in arguments {
        let value = argument.template.render(event, &state)?;
        if value.len() > MAX_ARGUMENT_BYTES {
            return Err(TemplateError::ArgumentTooLong {
                maximum: MAX_ARGUMENT_BYTES,
            });
        }
        if let Some(validation) = &argument.validation {
            if !validation.is_match(&value) {
                return Err(TemplateError::ValidationFailed {
                    field: argument
                        .template
                        .requirements()
                        .into_iter()
                        .next()
                        .map_or_else(|| "literal".to_string(), |(_, field)| field),
                });
            }
        }
        rendered.push(value);
    }
    Ok(rendered)
}

/// Argument count and byte limits shared with configuration validation.
pub mod argument_limits {
    /// Maximum command arguments.
    pub const MAX_ARGUMENTS: usize = 256;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::FieldValue;

    fn event_data() -> EventData {
        EventData::from([
            ("app_id".to_string(), FieldValue::String("firefox".into())),
            ("count".to_string(), FieldValue::U64(4)),
            ("percentage".to_string(), FieldValue::F64(14.25)),
            (
                "array".to_string(),
                FieldValue::Array(vec![FieldValue::U64(1)]),
            ),
        ])
    }

    #[test]
    fn parses_literals_and_field_references() {
        let template = Template::parse("prefix-{{ event.app_id }}-suffix").expect("template");
        assert_eq!(template.parts.len(), 3);
        assert_eq!(
            template.requirements(),
            BTreeSet::from([(FieldScope::Event, "app_id".to_string())])
        );
        let template = Template::parse("{{ state.percentage | fixed(1) }}%").expect("template");
        assert_eq!(
            template.parts[0],
            TemplatePart::Field {
                scope: FieldScope::State,
                field: "percentage".into(),
                fixed: Some(1)
            }
        );
        assert_eq!(
            Template::literal("x").parts,
            vec![TemplatePart::Literal("x".into())]
        );
    }

    #[test]
    fn rejects_malformed_templates() {
        for source in [
            "{{ event.x",
            "}}{{ event.x }}",
            "}}",
            "{{}}",
            "{{ event. }}",
            "{{ event }}",
            "{{ event.x y }}",
            "{{ foo.x }}",
            "{{ event.x | upper }}",
            "{{ event.x | fixed() }}",
            "{{ event.x | fixed(-1) }}",
            "{{ event.x | fixed(10) }}",
            "{{ event.x | fixed(1) | fixed(2) }}",
            "{{ event.x {{",
        ] {
            assert!(Template::parse(source).is_err(), "{source}");
        }
        assert!(Template::parse(&"x".repeat(65_537)).is_err());
    }

    #[test]
    fn renders_event_and_state_values() {
        let data = event_data();
        let template = Template::parse(
            "{{ event.app_id }}:{{ event.count }}:{{ state.percentage | fixed(1) }}",
        )
        .expect("template");
        let rendered = template
            .render(&data, |field| {
                (field == "percentage").then_some(ScalarValue::F64(2.345))
            })
            .expect("render");
        assert_eq!(rendered, "firefox:4:2.3");
        assert_eq!(
            Template::literal("x")
                .render(&data, |_| None)
                .expect("render"),
            "x"
        );
    }

    #[test]
    fn rendering_errors_are_explicit() {
        let data = event_data();
        let missing = Template::parse("{{ event.missing }}").expect("template");
        assert!(matches!(
            missing.render(&data, |_| None),
            Err(TemplateError::MissingValue { .. })
        ));
        let missing_state = Template::parse("{{ state.missing }}").expect("template");
        assert!(matches!(
            missing_state.render(&data, |_| None),
            Err(TemplateError::MissingValue { .. })
        ));
        let non_scalar = Template::parse("{{ event.array }}").expect("template");
        assert!(matches!(
            non_scalar.render(&data, |_| None),
            Err(TemplateError::NonScalar { .. })
        ));
        let fixed_string = Template::parse("{{ event.app_id | fixed(1) }}").expect("template");
        assert!(matches!(
            fixed_string.render(&data, |_| None),
            Err(TemplateError::FixedOnNonNumeric)
        ));
    }

    #[test]
    fn renders_arguments_with_validation_and_limits() {
        let arguments = vec![
            CompiledArgument::new(
                Template::parse("{{ event.app_id }}").expect("t"),
                Some(Regex::new("^[a-z]+$").expect("regex")),
            ),
            CompiledArgument::new(Template::literal("--x"), None),
        ];
        let rendered = render_arguments(&arguments, &event_data(), |_| None).expect("render");
        assert_eq!(rendered, vec!["firefox", "--x"]);

        let failing = vec![CompiledArgument::new(
            Template::parse("{{ event.app_id }}").expect("t"),
            Some(Regex::new("^[0-9]+$").expect("regex")),
        )];
        assert!(matches!(
            render_arguments(&failing, &event_data(), |_| None),
            Err(TemplateError::ValidationFailed { .. })
        ));

        let failing_literal = vec![CompiledArgument::new(
            Template::literal("bad"),
            Some(Regex::new("^[0-9]+$").expect("regex")),
        )];
        assert!(matches!(
            render_arguments(&failing_literal, &event_data(), |_| None),
            Err(TemplateError::ValidationFailed { field }) if field == "literal"
        ));
    }

    #[test]
    fn argument_limits_are_enforced() {
        let mut too_many = Vec::new();
        for _ in 0..257 {
            too_many.push(CompiledArgument::new(Template::literal("x"), None));
        }
        assert!(matches!(
            render_arguments(&too_many, &event_data(), |_| None),
            Err(TemplateError::TooManyArguments)
        ));
        let long = vec![CompiledArgument::new(
            Template::literal(&"x".repeat(65_537)),
            None,
        )];
        assert!(matches!(
            render_arguments(&long, &event_data(), |_| None),
            Err(TemplateError::ArgumentTooLong { .. })
        ));
    }

    #[test]
    fn error_messages_are_meaningful() {
        for error in [
            TemplateError::Unterminated,
            TemplateError::UnexpectedClosing,
            TemplateError::EmptyExpression,
            TemplateError::InvalidReference("x".into()),
            TemplateError::EmptyField,
            TemplateError::UnknownFormatter("x".into()),
            TemplateError::InvalidPrecision,
            TemplateError::PrecisionTooLarge,
            TemplateError::FixedOnNonNumeric,
            TemplateError::MissingValue {
                scope: FieldScope::Event,
                field: "x".into(),
            },
            TemplateError::NonScalar {
                scope: FieldScope::State,
                field: "x".into(),
            },
            TemplateError::ArgumentTooLong { maximum: 1 },
            TemplateError::NulInArgument,
            TemplateError::ValidationFailed { field: "x".into() },
            TemplateError::TooManyArguments,
        ] {
            assert!(!error.to_string().is_empty());
        }
    }
}
