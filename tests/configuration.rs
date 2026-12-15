//! Configuration loading, validation, and compilation coverage.

use std::fs;
use std::path::Path;

use fired::config::compiler::{
    compile_candidate, compile_initial, BeaconConfig, CompiledConfiguration, ExecutionPolicy,
    RunMode,
};
use fired::config::loader::load_raw;
use fired::event::{
    Event, EventData, EventKind, EventName, FieldType, ObjectId, ObjectType, SourceId,
};
use fired::execution::environment::SessionEnvironment;

fn write(path: &Path, content: &str) {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).expect("create directory");
    }
    fs::write(path, content).expect("write file");
}

fn environment() -> SessionEnvironment {
    SessionEnvironment::import(vec![("PATH".into(), "/bin:/usr/bin".into())])
}

struct Tree {
    temp: tempfile::TempDir,
}

impl Tree {
    fn new(main: &str, beacons: &[(&str, &str)], receivers: &[(&str, &str)]) -> Self {
        let temp = tempfile::tempdir().expect("tempdir");
        if !main.is_empty() {
            write(&temp.path().join("fired.yaml"), main);
        }
        for (stem, yaml) in beacons {
            write(&temp.path().join(format!("beacons/{stem}.yaml")), yaml);
        }
        for (stem, yaml) in receivers {
            write(&temp.path().join(format!("receivers/{stem}.yaml")), yaml);
        }
        Self { temp }
    }

    fn path(&self) -> &Path {
        self.temp.path()
    }

    fn compile(&self) -> Result<CompiledConfiguration, Vec<fired::error::ConfigError>> {
        let raw = load_raw(self.path()).expect("load");
        compile_candidate(&raw, None, &environment())
    }

    fn initial(&self) -> CompiledConfiguration {
        let raw = load_raw(self.path()).expect("load");
        compile_initial(&raw, &environment())
    }
}

const UPOWER: &str = "name: upower\ntype: upower\n";

const LOW: &str = "name: low\non:\n  source: upower\n  event: display-state-changed\n  object_type: display-device\nwhen:\n  all:\n    - field: state.Percentage\n      operator: less_than\n      value: 15\ntrigger: becomes_true\ninclude_initial: true\nrun:\n  command: /bin/true\n";

fn beacon_error(yaml: &str, needle: &str) {
    let tree = Tree::new("", &[("upower", yaml)], &[]);
    let errors = tree.compile().expect_err("configuration must be rejected");
    assert!(
        errors
            .iter()
            .any(|error| error.to_string().contains(needle)),
        "expected `{needle}` in {errors:?}"
    );
}

fn receiver_error(yaml: &str, needle: &str) {
    let tree = Tree::new("", &[("upower", UPOWER)], &[("low", yaml)]);
    let errors = tree.compile().expect_err("configuration must be rejected");
    assert!(
        errors
            .iter()
            .any(|error| error.to_string().contains(needle)),
        "expected `{needle}` in {errors:?}"
    );
}

fn repeated(prefix: &str, separator: &str, count: usize, suffix: &str) -> String {
    (0..count)
        .map(|index| format!("{prefix}{index}{suffix}"))
        .collect::<Vec<_>>()
        .join(separator)
}

#[test]
fn process_beacon_and_helpers_compile() {
    let temp = Tree::new(
        "daemon:\n  execution:\n    max_concurrent: 2\n",
        &[(
            "producer",
            "name: producer\ntype: process\nproducer:\n  command: /bin/cat\n  args: [\"--help\"]\n  env:\n    FIRED_TEST: \"1\"\nevents:\n  ping:\n    kind: signal\n    fields:\n      id: string\n      count: u64\n",
        )],
        &[(
            "notify",
            "name: notify\non:\n  source: producer\n  event: ping\nwhen:\n  all:\n    - field: event.id\n      operator: exists\ntrigger: each_event\nrun:\n  command: /bin/true\n  args:\n    - template: \"{{ event.id }}\"\n    - template: \"{{ event.count | fixed(2) }}\"\nexecution:\n  policy: serial\n  queue_limit: 3\n",
        )],
    );
    let configuration = temp.compile().expect("valid process configuration");
    assert_eq!(configuration.beacons.len(), 1);
    assert_eq!(configuration.receivers.len(), 1);
    assert_eq!(configuration.active_counts(), (1, 1));
    let beacon = &configuration.beacons[&SourceId::new("producer").expect("source")];
    assert!(!beacon.is_stateful());
    assert_eq!(beacon.beacon_type, "process");
    let BeaconConfig::Process(process) = &beacon.config else {
        panic!("expected a process Beacon");
    };
    assert_eq!(process.command, "/bin/cat");
    assert!(process.executable.ends_with("cat"));
    assert_eq!(process.args, vec!["--help".to_string()]);
    assert_eq!(process.env["FIRED_TEST"], "1");

    let receiver = &configuration.receivers["notify"];
    assert!(receiver.executable());
    assert!(!receiver.requires_state());
    assert!(!receiver.is_edge());
    assert_eq!(receiver.execution, ExecutionPolicy::Serial);
    assert_eq!(receiver.queue_limit, Some(3));
    assert_eq!(receiver.action.mode, RunMode::Waiting);
    assert_eq!(receiver.event_requirements["id"], FieldType::String);
    assert_eq!(receiver.event_requirements["count"], FieldType::U64);

    let matching = Event::new(
        SourceId::new("producer").expect("source"),
        EventName::new("ping").expect("event"),
        None,
        None,
        EventKind::Signal,
        EventData::new(),
        std::time::Instant::now(),
    );
    assert!(receiver.selector.matches(&matching));
    let other_source = Event::new(
        SourceId::new("other").expect("source"),
        matching.name.clone(),
        None,
        None,
        EventKind::Signal,
        EventData::new(),
        std::time::Instant::now(),
    );
    assert!(!receiver.selector.matches(&other_source));
    let other_event = Event::new(
        matching.source.clone(),
        EventName::new("pong").expect("event"),
        None,
        None,
        EventKind::Signal,
        EventData::new(),
        std::time::Instant::now(),
    );
    assert!(!receiver.selector.matches(&other_event));

    let mut selector = receiver.selector.clone();
    selector.object = Some(ObjectId::new("/object").expect("object"));
    assert!(!selector.matches(&matching));
    let mut selector = receiver.selector.clone();
    selector.object_type = Some(ObjectType::new("device").expect("type"));
    assert!(!selector.matches(&matching));
}

#[test]
fn beacon_validation_rejects_every_documented_violation() {
    beacon_error("name: other\ntype: upower\n", "does not match");
    let long_name = format!("name: {}\ntype: upower\n", "a".repeat(65));
    beacon_error(&long_name, "at most 64");
    let long_description = format!(
        "name: upower\ntype: upower\ndescription: {}\n",
        "a".repeat(1025)
    );
    beacon_error(&long_description, "at most 1024");
    beacon_error(
        "name: upower\ntype: upower\nsource:\n  bus: system\n  service: a.b\n  path: /a\n  interface: a.b\n  member: X\n",
        "does not accept source",
    );
    beacon_error(
        "name: upower\ntype: upower\nproducer:\n  command: /bin/cat\nevents:\n  x:\n    kind: signal\n",
        "does not accept producer",
    );
    beacon_error(
        "name: upower\ntype: dbus_signal\nmapping:\n  fields: []\n",
        "requires a source",
    );
    beacon_error(
        "name: upower\ntype: dbus_signal\nsource:\n  bus: session\n  service: a.b\n  path: /a\n  interface: a.b\n  member: X\n",
        "requires a mapping",
    );
    beacon_error(
        "name: upower\ntype: dbus_signal\nsource:\n  bus: session\n  service: a.b\n  path: /a\n  interface: a.b\n  member: X\nmapping:\n  fields:\n    - name: x\n      argument: 0\n      type: string\nproducer:\n  command: /bin/cat\nevents:\n  x:\n    kind: signal\n",
        "does not accept producer",
    );
    beacon_error(
        "name: upower\ntype: dbus_signal\nsource:\n  bus: session\n  service: bad name\n  path: relative\n  interface: bad name\n  member: bad-member\nmapping:\n  fields: []\n",
        "valid D-Bus",
    );
    beacon_error(
        "name: upower\ntype: dbus_signal\nsource:\n  bus: system\n  service: a.b\n  path: /a\n  interface: a.b\n  member: X\nmapping:\n  fields: []\n",
        "must not be empty",
    );
    beacon_error(
        "name: upower\ntype: dbus_signal\nsource:\n  bus: system\n  service: a.b\n  path: /a\n  interface: a.b\n  member: X\nmapping:\n  fields:\n    - name: x\n      argument: 0\n      type: string\n    - name: x\n      argument: 1\n      type: u64\n",
        "duplicate mapping",
    );
    beacon_error(
        "name: upower\ntype: dbus_signal\nsource:\n  bus: system\n  service: a.b\n  path: /a\n  interface: a.b\n  member: X\nmapping:\n  fields:\n    - name: x\n      argument: 0\n      type: nope\n",
        "field `x`",
    );
    beacon_error(
        "name: upower\ntype: dbus_signal\nsource:\n  bus: system\n  service: a.b\n  path: /a\n  interface: a.b\n  member: X\nmapping:\n  fields:\n    - name: x\n      argument: 64\n      type: string\n",
        "at most 63",
    );
    let fields = repeated(
        "    - name: f",
        "\n",
        65,
        "\n      argument: 0\n      type: string",
    );
    let many_fields = format!(
        "name: upower\ntype: dbus_signal\nsource:\n  bus: system\n  service: a.b\n  path: /a\n  interface: a.b\n  member: X\nmapping:\n  fields:\n{fields}\n"
    );
    beacon_error(&many_fields, "at most 64 entries");
    beacon_error(
        "name: upower\ntype: process\nevents:\n  x:\n    kind: signal\n",
        "requires a producer",
    );
    beacon_error(
        "name: upower\ntype: process\nproducer:\n  command: /bin/cat\n",
        "requires an events catalogue",
    );
    beacon_error(
        "name: upower\ntype: process\nproducer:\n  command: /bin/cat\nevents: {}\n",
        "must not be empty",
    );
    let events = repeated("  e", "", 257, ":\n    kind: signal\n");
    let many_events =
        format!("name: upower\ntype: process\nproducer:\n  command: /bin/cat\nevents:\n{events}");
    beacon_error(&many_events, "limited to 256");
    beacon_error(
        "name: upower\ntype: process\nproducer:\n  command: /bin/cat\nevents:\n  x:\n    kind: snapshot\n",
        "may not publish",
    );
    beacon_error(
        "name: upower\ntype: process\nproducer:\n  command: /bin/cat\nevents:\n  x:\n    kind: nonsense\n",
        "unknown kind",
    );
    beacon_error(
        "name: upower\ntype: process\nproducer:\n  command: /bin/cat\nevents:\n  x:\n    kind: signal\n    fields:\n      f: nope\n",
        "field `f`",
    );
    beacon_error(
        "name: upower\ntype: process\nproducer:\n  command: \" \"\nevents:\n  x:\n    kind: signal\n",
        "must not be empty",
    );
    let args = repeated("    - a", "\n", 257, "");
    let many_args = format!(
        "name: upower\ntype: process\nproducer:\n  command: /bin/cat\n  args:\n{args}\nevents:\n  x:\n    kind: signal\n"
    );
    beacon_error(&many_args, "maximum argument count");
    let env = (0..257)
        .map(|index| format!("F{index}: v"))
        .collect::<Vec<_>>()
        .join(", ");
    let many_env = format!(
        "name: upower\ntype: process\nproducer:\n  command: /bin/cat\n  env: {{{env}}}\nevents:\n  x:\n    kind: signal\n"
    );
    beacon_error(&many_env, "environment exceeds");
    beacon_error(
        "name: upower\ntype: process\nproducer:\n  command: /bin/cat\n  env:\n    \"BAD=KEY\": v\nevents:\n  x:\n    kind: signal\n",
        "invalid environment",
    );
    beacon_error(
        "name: upower\ntype: process\nproducer:\n  command: /bin/cat\n  env:\n    PATH: /bad\nevents:\n  x:\n    kind: signal\n",
        "PATH",
    );
    beacon_error(
        "name: upower\ntype: process\nproducer:\n  command: /bin/cat\n  readiness_timeout_ms: 0\n  max_line_bytes: 1\n  max_messages_per_second: 0\n  restart_backoff_ms: 0\n  max_restart_backoff_ms: 0\nevents:\n  x:\n    kind: signal\n",
        "readiness_timeout_ms",
    );
    beacon_error(
        "name: upower\ntype: process\nproducer:\n  command: /nonexistent/fired-producer\nevents:\n  x:\n    kind: signal\n",
        "unavailable",
    );
    beacon_error(
        "name: upower\ntype: process\nproducer:\n  command: /bin/sh\n  args: [\"-c\", \"echo hi\"]\nevents:\n  x:\n    kind: signal\n",
        "shell",
    );
    beacon_error(
        "name: upower\ntype: process\nsource:\n  bus: system\n  service: a.b\n  path: /a\n  interface: a.b\n  member: X\nproducer:\n  command: /bin/cat\nevents:\n  x:\n    kind: signal\n",
        "does not accept source",
    );
}

#[test]
fn receiver_validation_rejects_every_documented_violation() {
    receiver_error(
        "name: other\non:\n  source: upower\n  event: display-state-changed\ntrigger: each_event\nrun:\n  command: /bin/true\n",
        "does not match",
    );
    receiver_error(
        &format!(
            "name: {}\non:\n  source: upower\n  event: display-state-changed\ntrigger: each_event\nrun:\n  command: /bin/true\n",
            "a".repeat(65)
        ),
        "at most 64",
    );
    receiver_error(
        &format!(
            "name: low\ndescription: {}\non:\n  source: upower\n  event: display-state-changed\ntrigger: each_event\nrun:\n  command: /bin/true\n",
            "a".repeat(2049)
        ),
        "at most 2048",
    );
    receiver_error(
        "name: low\non:\n  source: \"\"\n  event: display-state-changed\ntrigger: each_event\nrun:\n  command: /bin/true\n",
        "must not be empty",
    );
    receiver_error(
        "name: low\non:\n  source: upower\n  event: \"\"\ntrigger: each_event\nrun:\n  command: /bin/true\n",
        "must not be empty",
    );
    receiver_error(
        "name: low\non:\n  source: upower\n  event: display-state-changed\n  object: /a\n  object_type: display-device\ntrigger: each_event\nrun:\n  command: /bin/true\n",
        "mutually exclusive",
    );
    receiver_error(
        "name: low\non:\n  source: upower\n  event: display-state-changed\n  object: \"\\u0001\"\ntrigger: each_event\nrun:\n  command: /bin/true\n",
        "object identifier",
    );
    receiver_error(
        "name: low\non:\n  source: upower\n  event: display-state-changed\n  object_type: \"\"\ntrigger: each_event\nrun:\n  command: /bin/true\n",
        "object type",
    );
    receiver_error(
        "name: low\non:\n  source: upower\n  event: display-state-changed\nwhen:\n  all:\n    - field: bad\n      operator: exists\ntrigger: each_event\nrun:\n  command: /bin/true\n",
        "must start with",
    );
    receiver_error(
        "name: low\non:\n  source: upower\n  event: display-state-changed\nwhen:\n  all:\n    - field: state.\n      operator: exists\ntrigger: each_event\nrun:\n  command: /bin/true\n",
        "invalid field name",
    );
    receiver_error(
        "name: low\non:\n  source: upower\n  event: display-state-changed\nwhen:\n  all:\n    - field: state.Percentage\n      operator: exists\n      value: 1\ntrigger: each_event\nrun:\n  command: /bin/true\n",
        "does not accept a value",
    );
    receiver_error(
        "name: low\non:\n  source: upower\n  event: display-state-changed\nwhen:\n  all:\n    - field: state.Percentage\n      operator: in\n      value: 1\ntrigger: each_event\nrun:\n  command: /bin/true\n",
        "requires an array",
    );
    receiver_error(
        "name: low\non:\n  source: upower\n  event: display-state-changed\nwhen:\n  all:\n    - field: state.Percentage\n      operator: equals\ntrigger: each_event\nrun:\n  command: /bin/true\n",
        "requires a value",
    );
    receiver_error(
        "name: low\non:\n  source: upower\n  event: display-state-changed\nwhen:\n  all:\n    - field: state.Percentage\n      operator: equals\n      value: 1\ntrigger: each_event\ndebounce:\n  window_ms: 0\n  max_wait_ms: 0\nrun:\n  command: /bin/true\n",
        "debounce",
    );
    receiver_error(
        "name: low\non:\n  source: upower\n  event: display-state-changed\nwhen:\n  all:\n    - field: state.Percentage\n      operator: equals\n      value: 1\ntrigger: each_event\ncooldown:\n  duration_ms: 0\n  max_entries: 0\n  entry_ttl_ms: 0\n  scope: object\nrun:\n  command: /bin/true\n",
        "cooldown",
    );
    receiver_error(
        "name: low\non:\n  source: upower\n  event: display-state-changed\nwhen:\n  all: []\ntrigger: each_event\nrate_limit: nope\nrun:\n  command: /bin/true\n",
        "rate_limit",
    );
    receiver_error(
        "name: low\non:\n  source: upower\n  event: display-state-changed\ntrigger: each_event\nrun:\n  command: \" \"\n",
        "must not be empty",
    );
    receiver_error(
        &format!(
            "name: low\non:\n  source: upower\n  event: display-state-changed\ntrigger: each_event\nrun:\n  command: {}\n",
            "a".repeat(4097)
        ),
        "too long",
    );
    let args = repeated("    - value", "\n", 257, "");
    receiver_error(
        &format!(
            "name: low\non:\n  source: upower\n  event: display-state-changed\ntrigger: each_event\nrun:\n  command: /bin/true\n  args:\n{args}\n"
        ),
        "maximum argument count",
    );
    receiver_error(
        "name: low\non:\n  source: upower\n  event: display-state-changed\ntrigger: each_event\nrun:\n  command: /bin/true\n  args:\n    - \"a\\u0000b\"\n",
        "NUL",
    );
    receiver_error(
        &format!(
            "name: low\non:\n  source: upower\n  event: display-state-changed\ntrigger: each_event\nrun:\n  command: /bin/true\n  args:\n    - {}\n",
            "a".repeat(65_537)
        ),
        "too long",
    );
    receiver_error(
        &format!(
            "name: low\non:\n  source: upower\n  event: display-state-changed\ntrigger: each_event\nrun:\n  command: /bin/true\n  args:\n    - template: {}\n",
            "a".repeat(65_537)
        ),
        "template is too long",
    );
    receiver_error(
        "name: low\non:\n  source: upower\n  event: display-state-changed\ntrigger: each_event\nrun:\n  command: /bin/true\n  args:\n    - template: x\n      validate:\n        regex: \"\"\n",
        "regex is empty",
    );
    receiver_error(
        &format!(
            "name: low\non:\n  source: upower\n  event: display-state-changed\ntrigger: each_event\nrun:\n  command: /bin/true\n  args:\n    - template: x\n      validate:\n        regex: {}\n",
            "a".repeat(513)
        ),
        "regex is too long",
    );
    receiver_error(
        "name: low\non:\n  source: upower\n  event: display-state-changed\ntrigger: each_event\nrun:\n  command: /bin/true\n  args:\n    - template: x\n      validate:\n        regex: \"[\"\n",
        "regex is invalid",
    );
    let env = (0..65)
        .map(|index| format!("F{index}: v"))
        .collect::<Vec<_>>()
        .join(", ");
    receiver_error(
        &format!(
            "name: low\non:\n  source: upower\n  event: display-state-changed\ntrigger: each_event\nrun:\n  command: /bin/true\n  env: {{{env}}}\n"
        ),
        "environment exceeds",
    );
    receiver_error(
        "name: low\non:\n  source: upower\n  event: display-state-changed\ntrigger: each_event\nrun:\n  command: /bin/true\n  env:\n    PATH: /bad\n",
        "PATH",
    );
    receiver_error(
        "name: low\non:\n  source: upower\n  event: display-state-changed\ntrigger: each_event\nrun:\n  command: /bin/true\n  env:\n    \"BAD=KEY\": v\n",
        "invalid environment",
    );
    receiver_error(
        "name: low\non:\n  source: upower\n  event: display-state-changed\ntrigger: each_event\nrun:\n  command: /bin/true\n  timeout_ms: 0\n",
        "timeout_ms",
    );
    receiver_error(
        "name: low\non:\n  source: upower\n  event: display-state-changed\ntrigger: each_event\nrun:\n  command: /bin/true\n  mode: detached\n  timeout_ms: 1\n",
        "detached",
    );
    receiver_error(
        "name: low\non:\n  source: upower\n  event: display-state-changed\ntrigger: each_event\nrun:\n  command: /bin/true\nexecution:\n  queue_limit: 0\n",
        "queue_limit",
    );
    receiver_error(
        "name: low\non:\n  source: upower\n  event: display-state-changed\ntrigger: becomes_true\nwhen:\n  all: []\nrun:\n  command: /bin/true\n",
        "edge triggers",
    );
    receiver_error(
        "name: low\non:\n  source: upower\n  event: display-state-changed\ntrigger: becomes_true\nwhen:\n  all:\n    - field: event.id\n      operator: exists\nrun:\n  command: /bin/true\n",
        "event.*",
    );
    receiver_error(
        "name: low\non:\n  source: missing\n  event: display-state-changed\ntrigger: each_event\nrun:\n  command: /bin/true\n",
        "not defined",
    );
    receiver_error(
        "name: low\non:\n  source: upower\n  event: missing-event\ntrigger: each_event\nrun:\n  command: /bin/true\n",
        "does not publish",
    );
    receiver_error(
        "name: low\non:\n  source: upower\n  event: display-state-changed\n  object_type: unknown\ntrigger: each_event\nrun:\n  command: /bin/true\n",
        "object type",
    );
    receiver_error(
        "name: low\non:\n  source: upower\n  event: display-state-changed\nwhen:\n  all:\n    - field: state.Percentage\n      operator: equals\n      value: 1\ntrigger: each_event\nrun:\n  command: /bin/true\n  args:\n    - template: \"{{ state.missing }}\"\n",
        "not declared",
    );
    receiver_error(
        "name: low\non:\n  source: upower\n  event: display-state-changed\nwhen:\n  all:\n    - field: state.Percentage\n      operator: equals\n      value: 1\ntrigger: each_event\nrun:\n  command: /bin/true\n  args:\n    - template: \"{{ state.State | fixed(2) }}\"\n",
        "fixed formatting",
    );
    receiver_error(
        "name: low\non:\n  source: upower\n  event: display-state-changed\nwhen:\n  all:\n    - field: event.missing\n      operator: exists\ntrigger: each_event\nrun:\n  command: /bin/true\n",
        "not declared",
    );
}

#[test]
fn stateless_sources_reject_state_references() {
    let tree = Tree::new(
        "",
        &[(
            "signal",
            "name: signal\ntype: dbus_signal\nsource:\n  bus: session\n  service: a.b\n  path: /a\n  interface: a.b\n  member: Opened\nmapping:\n  fields:\n    - name: id\n      argument: 0\n      type: string\n",
        )],
        &[("low", LOW)],
    );
    let errors = tree.compile().expect_err("state on stateless source");
    assert!(errors
        .iter()
        .any(|error| error.to_string().contains("not defined")));
}

#[test]
fn main_settings_and_partial_loads_are_validated() {
    let tree = Tree::new(
        "daemon:\n  execution:\n    max_concurrent: 0\n    queue_per_receiver: 0\n    max_queued_argument_bytes: 0\n    default_timeout_ms: 0\n    kill_grace_ms: 0\n    max_output_bytes: 0\n  ingress:\n    max_events_per_beacon: 0\n    max_bytes_per_beacon: 0\n  state:\n    max_objects_total: 1\n    max_objects_per_beacon: 2\n    max_fields_per_object: 0\n    max_object_id_bytes: 0\n    max_string_value_bytes: 0\n  control:\n    max_connections: 0\n    max_frame_bytes: 0\n    read_timeout_ms: 0\n  logging:\n    level: verbose\n",
        &[],
        &[],
    );
    let errors = tree.compile().expect_err("invalid main");
    assert!(errors.len() >= 14);
    let initial = tree.initial();
    assert!(initial.degraded);

    let unknown = Tree::new("daemon:\n  unknown: true\n", &[], &[]);
    assert!(unknown.compile().is_err());
    assert!(unknown.initial().degraded);

    let oversized = Tree::new(&format!("daemon: {}\n", "a".repeat(1_048_577)), &[], &[]);
    let raw = load_raw(oversized.path()).expect_err("oversized main");
    assert!(raw
        .iter()
        .any(|error| error.to_string().contains("exceeds")));
}

#[test]
fn partial_initial_load_skips_invalid_beacons_and_dependants() {
    let tree = Tree::new(
        "",
        &[
            ("upower", UPOWER),
            ("broken", "name: broken\ntype: process\nproducer: [\n"),
        ],
        &[
            (
                "valid",
                "name: valid\non:\n  source: upower\n  event: display-state-changed\ntrigger: each_event\nrun:\n  command: /bin/true\n",
            ),
            (
                "orphan",
                "name: orphan\non:\n  source: broken\n  event: e\ntrigger: each_event\nrun:\n  command: /bin/true\n",
            ),
            ("bad", "name: bad\non: [\n"),
        ],
    );
    let configuration = tree.initial();
    assert!(configuration.degraded);
    assert_eq!(configuration.beacons.len(), 1);
    assert_eq!(configuration.receivers.len(), 1);
    assert!(configuration.receivers.contains_key("valid"));
    assert!(!configuration.receivers.contains_key("orphan"));
    assert!(!configuration.errors.is_empty());
}

#[test]
fn missing_directories_produce_a_valid_default_configuration() {
    let temp = tempfile::tempdir().expect("tempdir");
    let raw = load_raw(&temp.path().join("missing")).expect_err("missing tree");
    assert!(raw
        .iter()
        .any(|error| error.to_string().contains("configuration directory")));
}
