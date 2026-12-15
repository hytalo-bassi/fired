//! Error types shared by the daemon, adapters, and command-line client.

use std::path::PathBuf;

use thiserror::Error;

/// Errors produced while loading, parsing, or compiling configuration.
#[derive(Debug, Error)]
pub enum ConfigError {
    /// A configuration directory could not be read.
    #[error("cannot read configuration directory {path}: {source}")]
    Directory {
        /// Directory that could not be read.
        path: PathBuf,
        /// Underlying I/O error.
        source: std::io::Error,
    },

    /// A configuration file could not be read.
    #[error("cannot read configuration file {path}: {source}")]
    Read {
        /// File that could not be read.
        path: PathBuf,
        /// Underlying I/O error.
        source: std::io::Error,
    },

    /// A configuration file was not valid YAML or did not match its schema.
    #[error("{path}: {message}")]
    Parse {
        /// Offending file.
        path: PathBuf,
        /// Human-readable diagnostic.
        message: String,
    },

    /// A configuration definition was semantically invalid.
    #[error("{path}: {message}")]
    Invalid {
        /// Offending file.
        path: PathBuf,
        /// Human-readable diagnostic.
        message: String,
    },

    /// A configuration value was outside its accepted range.
    #[error("{path}: {field} must be between {minimum} and {maximum}, got {value}")]
    Range {
        /// Offending file.
        path: PathBuf,
        /// Field name.
        field: String,
        /// Smallest accepted value.
        minimum: u64,
        /// Largest accepted value.
        maximum: u64,
        /// Observed value.
        value: u64,
    },
}

impl ConfigError {
    /// Return the path associated with this diagnostic.
    #[must_use]
    pub fn path(&self) -> Option<&std::path::Path> {
        match self {
            Self::Directory { path, .. }
            | Self::Read { path, .. }
            | Self::Parse { path, .. }
            | Self::Invalid { path, .. }
            | Self::Range { path, .. } => Some(path),
        }
    }
}

/// Top-level runtime error.
#[derive(Debug, Error)]
pub enum FiredError {
    /// A configuration operation failed.
    #[error(transparent)]
    Config(#[from] ConfigError),

    /// A control-protocol operation failed.
    #[error("control error: {0}")]
    Control(String),

    /// An I/O operation failed.
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    /// A D-Bus operation failed.
    #[error("D-Bus error: {0}")]
    Dbus(#[from] zbus::Error),

    /// Configuration contained one or more errors.
    #[error("configuration validation failed with {} error(s)", .0.len())]
    Validation(Vec<ConfigError>),

    /// The instance lock is already held by another process.
    #[error("another fired instance holds the instance lock")]
    AlreadyRunning,

    /// The operation is not supported in the current environment.
    #[error("{0}")]
    Unsupported(String),
}

/// Result alias used by the crate.
pub type Result<T> = std::result::Result<T, FiredError>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn diagnostics_expose_paths_and_messages() {
        let error = ConfigError::Parse {
            path: PathBuf::from("/tmp/fired.yaml"),
            message: "bad yaml".into(),
        };
        assert_eq!(error.path(), Some(std::path::Path::new("/tmp/fired.yaml")));
        assert!(error.to_string().contains("bad yaml"));
        assert!(FiredError::AlreadyRunning
            .to_string()
            .contains("instance lock"));
        assert!(FiredError::Control("closed".into())
            .to_string()
            .contains("closed"));
        assert!(FiredError::Unsupported("no".into())
            .to_string()
            .contains("no"));
        assert!(FiredError::Validation(vec![error])
            .to_string()
            .contains("1 error"));
        let io = std::io::Error::other("boom");
        assert!(FiredError::Io(io).to_string().contains("boom"));
    }
}
