//! `fired` is a lightweight Linux event-to-action dispatcher.
//!
//! The crate exposes the building blocks used by the `fired` daemon and the
//! `firedctl` command-line client. The core event path is deliberately small:
//! a source adapter publishes an [`event::Event`], the runtime routes it to
//! matching [`config::ReceiverRuntime`] values, and the execution supervisor
//! starts a command as an argument array.
//!
//! State retention is optional. It is activated only when an enabled Receiver
//! refers to `state.*`, in which case [`state::StateStore`] retains exactly the
//! scalar fields required by the compiled configuration.

#![forbid(unsafe_code)]

pub mod beacon;
pub mod config;
pub mod control;
pub mod error;
pub mod event;
pub mod execution;
pub mod logging;
pub mod runtime;
pub mod state;

pub mod cli;

/// Version exposed by the control protocol and CLI.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// Default control-protocol version.
pub const CONTROL_PROTOCOL_VERSION: u32 = 1;

/// Custom producer protocol version.
pub const PRODUCER_PROTOCOL_VERSION: u32 = 1;
