//! End-to-end runtime and control-socket workflows.

use std::fs;
use std::path::Path;
use std::time::{Duration, Instant};

use fired::beacon::lifecycle::StatusRegistry;
use fired::config::compiler::compile_initial;
use fired::config::loader::load_raw;
use fired::control::client::ControlClient;
use fired::control::server::ControlServer;
use fired::execution::environment::SessionEnvironment;
use fired::execution::supervisor::ExecutionSupervisor;
use fired::runtime::coordinator::{Coordinator, CoordinatorParts};
use fired::runtime::ingress::Ingress;

fn write(path: &Path, content: &str) {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).expect("create directory");
    }
    fs::write(path, content).expect("write configuration");
}

fn basic_tree() -> tempfile::TempDir {
    let temp = tempfile::tempdir().expect("tempdir");
    write(
        &temp.path().join("fired.yaml"),
        "daemon:\n  execution:\n    max_concurrent: 2\n    default_timeout_ms: 5000\n  control:\n    read_timeout_ms: 3000\n",
    );
    write(
        &temp.path().join("beacons/desktop.yaml"),
        "name: desktop\ntype: dbus_signal\nsource:\n  bus: session\n  service: org.example.FiredTest\n  path: /org/example/FiredTest\n  interface: org.example.FiredTest\n  member: Ping\nmapping:\n  fields:\n    - name: id\n      argument: 0\n      type: string\n",
    );
    write(
        &temp.path().join("receivers/notify.yaml"),
        "name: notify\non:\n  source: desktop\n  event: Ping\nwhen:\n  all: []\ntrigger: each_event\nrun:\n  command: /bin/true\n  args:\n    - \"--id\"\n    - \"{{ event.id }}\"\n",
    );
    temp
}

struct Harness {
    _temp: tempfile::TempDir,
    path: std::path::PathBuf,
    client: ControlClient,
    server: Option<ControlServer>,
    runner: tokio::task::JoinHandle<fired::runtime::coordinator::ExitReason>,
}

async fn start() -> Harness {
    let temp = basic_tree();
    let raw = load_raw(temp.path()).expect("load configuration");
    let environment = SessionEnvironment::import(vec![("PATH".into(), "/bin:/usr/bin".into())]);
    let configuration = compile_initial(&raw, &environment);
    assert!(
        configuration.errors.is_empty(),
        "{:?}",
        configuration.errors
    );
    let settings = configuration.settings.clone();
    let (ingress, ingress_handle) = Ingress::new(settings.ingress, 256);
    let statuses = StatusRegistry::new();
    let supervisor = ExecutionSupervisor::start(settings.execution, environment.clone());
    let (control_sender, control) = tokio::sync::mpsc::channel(8);
    let path = temp.path().join("control.sock");
    let server = ControlServer::bind(&path, settings.control, control_sender).expect("bind");
    let parts = CoordinatorParts {
        configuration,
        settings,
        config_directory: temp.path().to_path_buf(),
        environment,
        ingress,
        ingress_handle,
        supervisor,
        statuses,
        control,
    };
    let mut coordinator = Coordinator::new(parts);
    let runner = tokio::spawn(async move { coordinator.run().await });
    let client = ControlClient::connect(&path, 1_048_576)
        .await
        .expect("connect control socket");
    Harness {
        _temp: temp,
        path,
        client,
        server: Some(server),
        runner,
    }
}

impl Harness {
    async fn stop(&mut self) {
        let _ = self
            .client
            .call("shutdown", serde_json::json!({}), Duration::from_secs(3))
            .await;
        let _ = tokio::time::timeout(Duration::from_secs(10), &mut self.runner).await;
        if let Some(server) = self.server.take() {
            server.shutdown();
        }
        assert!(!self.path.exists(), "control socket was not removed");
    }
}

#[tokio::test]
async fn control_status_emit_reload_and_shutdown_work_end_to_end() {
    let mut harness = start().await;
    let status = harness
        .client
        .call("status", serde_json::json!({}), Duration::from_secs(3))
        .await
        .expect("status");
    assert_eq!(status["version"], fired::VERSION);
    assert!(status["pid"].as_u64().is_some());
    assert_eq!(status["receivers"]["enabled"], 1);
    assert_eq!(status["state"]["fields"], 0);

    let beacons = harness
        .client
        .call("beacons", serde_json::json!({}), Duration::from_secs(3))
        .await
        .expect("beacons");
    assert_eq!(beacons.as_array().map(Vec::len), Some(1));
    assert_eq!(beacons[0]["name"], "desktop");
    assert_eq!(beacons[0]["state_capability"], "stateless");

    let receivers = harness
        .client
        .call(
            "receivers",
            serde_json::json!({"name": "notify"}),
            Duration::from_secs(3),
        )
        .await
        .expect("receivers");
    assert_eq!(receivers["receivers"][0]["name"], "notify");
    assert_eq!(receivers["receivers"][0]["trigger"], "each_event");

    let emitted = harness
        .client
        .call(
            "emit",
            serde_json::json!({
                "source": "desktop",
                "event": "Ping",
                "kind": "signal",
                "data": {"id": "abc"},
                "update_state": false
            }),
            Duration::from_secs(3),
        )
        .await
        .expect("emit");
    assert_eq!(emitted["accepted"], true);
    assert_eq!(emitted["actions_submitted"], 1);

    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let status = harness
            .client
            .call("status", serde_json::json!({}), Duration::from_secs(3))
            .await
            .expect("status");
        if status["actions"]["succeeded"].as_u64().unwrap_or(0) >= 1 {
            break;
        }
        assert!(Instant::now() < deadline, "action did not finish: {status}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let reload = harness
        .client
        .call("reload", serde_json::json!({}), Duration::from_secs(3))
        .await
        .expect("reload");
    assert_eq!(reload["beacons"]["unchanged"], 1);
    assert_eq!(reload["receivers"]["unchanged"], 1);
    assert_eq!(reload["router_rebuilt"], false);

    let validate = harness
        .client
        .call("validate", serde_json::json!({}), Duration::from_secs(3))
        .await
        .expect("validate");
    assert_eq!(validate["valid"], true);

    let ping = harness
        .client
        .call("ping", serde_json::json!({}), Duration::from_secs(3))
        .await
        .expect("ping");
    assert_eq!(ping["version"], fired::VERSION);
    let sources = harness
        .client
        .call("sources", serde_json::json!({}), Duration::from_secs(3))
        .await
        .expect("sources");
    assert_eq!(sources["sources"][0]["name"], "desktop");
    let types = harness
        .client
        .call(
            "beacon-types",
            serde_json::json!({}),
            Duration::from_secs(3),
        )
        .await
        .expect("beacon types");
    assert!(types["beacon_types"]
        .as_array()
        .is_some_and(|types| !types.is_empty()));
    let all_receivers = harness
        .client
        .call("receivers", serde_json::json!({}), Duration::from_secs(3))
        .await
        .expect("receivers");
    assert_eq!(all_receivers["receivers"].as_array().map(Vec::len), Some(1));
    let missing = harness
        .client
        .call(
            "beacons",
            serde_json::json!({"name": "nope"}),
            Duration::from_secs(3),
        )
        .await
        .expect_err("missing beacon");
    assert!(missing.to_string().contains("not_found"));
    let unsupported = harness
        .client
        .call("nope", serde_json::json!({}), Duration::from_secs(3))
        .await
        .expect_err("unsupported");
    assert!(unsupported.to_string().contains("unsupported_method"));
    let bad_params = harness
        .client
        .call(
            "emit",
            serde_json::json!({"source": "desktop"}),
            Duration::from_secs(3),
        )
        .await
        .expect_err("invalid params");
    assert!(bad_params.to_string().contains("invalid_request"));
    let unknown_source = harness
        .client
        .call(
            "emit",
            serde_json::json!({"source": "nope", "event": "Ping", "kind": "signal"}),
            Duration::from_secs(3),
        )
        .await
        .expect_err("unknown source");
    assert!(unknown_source.to_string().contains("unknown_source"));
    let invalid_event = harness
        .client
        .call(
            "emit",
            serde_json::json!({
                "source": "desktop",
                "event": "Ping",
                "kind": "signal",
                "data": {"id": 4}
            }),
            Duration::from_secs(3),
        )
        .await
        .expect_err("wrong field type");
    assert!(invalid_event.to_string().contains("invalid_event"));
    let invalid_kind = harness
        .client
        .call(
            "emit",
            serde_json::json!({"source": "desktop", "event": "Ping", "kind": "nonsense"}),
            Duration::from_secs(3),
        )
        .await
        .expect_err("bad kind");
    assert!(invalid_kind.to_string().contains("invalid_request"));
    let invalid_object = harness
        .client
        .call(
            "emit",
            serde_json::json!({
                "source": "desktop",
                "event": "Ping",
                "kind": "signal",
                "object": ""
            }),
            Duration::from_secs(3),
        )
        .await
        .expect_err("bad object");
    assert!(invalid_object.to_string().contains("invalid_request"));
    let session = harness
        .client
        .call(
            "session-env",
            serde_json::json!({}),
            Duration::from_secs(30),
        )
        .await
        .expect("session env");
    assert_eq!(session["imported"], true);

    harness.stop().await;
}

#[tokio::test]
async fn invalid_reload_preserves_the_previous_runtime() {
    let mut harness = start().await;
    write(
        &harness._temp.path().join("receivers/notify.yaml"),
        "name: notify\non:\n  source: missing\n  event: Ping\ntrigger: each_event\nrun:\n  command: /bin/true\n",
    );
    let error = harness
        .client
        .call("reload", serde_json::json!({}), Duration::from_secs(3))
        .await
        .expect_err("reload must fail");
    let message = error.to_string();
    assert!(message.contains("reload_failed"), "{message}");

    let status = harness
        .client
        .call("status", serde_json::json!({}), Duration::from_secs(3))
        .await
        .expect("status");
    assert_eq!(status["revision"], 1);
    assert_eq!(status["receivers"]["enabled"], 1);
    assert!(status["last_reload"].is_null());

    let emitted = harness
        .client
        .call(
            "emit",
            serde_json::json!({
                "source": "desktop",
                "event": "Ping",
                "kind": "signal",
                "data": {"id": "still-live"}
            }),
            Duration::from_secs(3),
        )
        .await
        .expect("emit");
    assert_eq!(emitted["accepted"], true);
    assert_eq!(emitted["actions_submitted"], 1);
    harness.stop().await;
}

#[tokio::test]
async fn reload_reports_added_changed_and_removed_objects() {
    let mut harness = start().await;
    write(
        &harness._temp.path().join("receivers/notify.yaml"),
        "name: notify\non:\n  source: desktop\n  event: Ping\nwhen:\n  all: []\ntrigger: each_event\nrun:\n  command: /bin/true\n  args:\n    - \"changed\"\n",
    );
    write(
        &harness._temp.path().join("receivers/extra.yaml"),
        "name: extra\non:\n  source: desktop\n  event: Ping\ntrigger: each_event\nrun:\n  command: /bin/true\n",
    );
    let reload = harness
        .client
        .call("reload", serde_json::json!({}), Duration::from_secs(3))
        .await
        .expect("reload");
    assert_eq!(reload["receivers"]["changed"], 1);
    assert_eq!(reload["receivers"]["added"], 1);
    assert_eq!(reload["router_rebuilt"], true);
    assert_eq!(reload["reused"], 1);

    let status = harness
        .client
        .call("status", serde_json::json!({}), Duration::from_secs(3))
        .await
        .expect("status");
    assert_eq!(status["revision"], 2);
    assert_eq!(status["receivers"]["enabled"], 2);

    std::fs::remove_file(harness._temp.path().join("receivers/extra.yaml")).expect("remove");
    let reload = harness
        .client
        .call("reload", serde_json::json!({}), Duration::from_secs(3))
        .await
        .expect("reload");
    assert_eq!(reload["receivers"]["removed"], 1);
    harness.stop().await;
}
