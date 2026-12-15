//! A fully rendered action ready for the execution supervisor.

use std::collections::BTreeMap;
use std::path::PathBuf;

use crate::config::RunMode;

/// One rendered command invocation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreparedAction {
    /// Stable Receiver name.
    pub receiver: String,
    /// Absolute resolved executable.
    pub command: PathBuf,
    /// Rendered argument array.
    pub arguments: Vec<String>,
    /// Static environment overrides merged with the session snapshot.
    pub env: BTreeMap<String, String>,
    /// Waiting or detached.
    pub mode: RunMode,
    /// Timeout in milliseconds.
    pub timeout_ms: u64,
    /// Rendered argument bytes used by queue accounting.
    pub bytes: usize,
}

impl PreparedAction {
    /// Calculate the rendered argument byte size.
    #[must_use]
    pub fn argument_bytes(arguments: &[String]) -> usize {
        arguments
            .iter()
            .map(|argument| argument.len().saturating_add(1))
            .sum()
    }

    /// Build an action, computing queue byte accounting.
    #[must_use]
    pub fn new(
        receiver: String,
        command: PathBuf,
        arguments: Vec<String>,
        env: BTreeMap<String, String>,
        mode: RunMode,
        timeout_ms: u64,
    ) -> Self {
        let bytes = Self::argument_bytes(&arguments);
        Self {
            receiver,
            command,
            arguments,
            env,
            mode,
            timeout_ms,
            bytes,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn byte_accounting_includes_separators() {
        assert_eq!(PreparedAction::argument_bytes(&[]), 0);
        assert_eq!(
            PreparedAction::argument_bytes(&["a".into(), "bc".into()]),
            5
        );
        let action = PreparedAction::new(
            "r".into(),
            PathBuf::from("/bin/true"),
            vec!["a".into()],
            BTreeMap::new(),
            RunMode::Waiting,
            1000,
        );
        assert_eq!(action.bytes, 2);
    }
}
