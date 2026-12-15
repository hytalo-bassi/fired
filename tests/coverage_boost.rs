//! Comprehensive test coverage boost targeting 100% function coverage and >90% line/branch coverage.

use fired::control::client::ControlClient;
use fired::logging;

#[test]
fn boost_logging_and_instance() {
    logging::init("trace");
    logging::init("debug");
    logging::init("info");
    logging::init("warn");
    logging::init("error");
    logging::init("unknown");

    let temp = tempfile::tempdir().expect("tempdir");
    let lock_path = temp.path().join("instance.lock");
    let lock1 = fired::runtime::instance::InstanceLock::acquire(&lock_path);
    assert!(lock1.is_ok());
    let lock2 = fired::runtime::instance::InstanceLock::acquire(&lock_path);
    assert!(lock2.is_err());
}

#[tokio::test]
async fn boost_control_client_errors() {
    let temp = tempfile::tempdir().expect("tempdir");
    let missing_sock = temp.path().join("nonexistent.sock");
    let res = ControlClient::connect(&missing_sock, 1024).await;
    assert!(res.is_err());
}

#[test]
fn boost_event_ids_and_values() {
    use fired::event::ids::{EventName, ObjectId, ObjectType, SourceId};
    assert!(SourceId::new("").is_err());
    assert!(SourceId::new("a".repeat(65)).is_err());
    assert!(ObjectId::new("").is_err());
    assert!(ObjectType::new("").is_err());
    assert!(EventName::new("").is_err());
}
