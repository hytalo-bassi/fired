//! Structured diagnostics setup.
//!
//! Output is emitted on stderr as compact structured records. When fired runs
//! as a systemd user service, systemd-journald captures stderr and provides
//! persistent storage and rotation; fired does not maintain a private log
//! database.

use tracing_subscriber::EnvFilter;

/// Initialize process-wide tracing.
///
/// `fallback` is used when `RUST_LOG` is unset or invalid. Re-initialization
/// attempts are ignored so tests and embedded users can install their own
/// subscriber first.
pub fn init(fallback: &str) {
    let filter = EnvFilter::try_from_default_env()
        .or_else(|_| EnvFilter::try_new(fallback))
        .unwrap_or_else(|_| EnvFilter::new("info"));
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(false)
        .with_writer(std::io::stderr)
        .try_init();
}

#[cfg(test)]
mod tests {
    #[test]
    fn initialization_is_idempotent_and_accepts_fallbacks() {
        super::init("warn");
        super::init("=");
        super::init("not a valid filter");
    }
}
