//! Transactional compilation and reload candidate coverage.

use std::sync::Arc;
use tempfile::TempDir;

use fired::config::compiler::compile_candidate;
use fired::config::loader::load_raw;
use fired::execution::environment::SessionEnvironment;

fn environment() -> SessionEnvironment {
    SessionEnvironment::import(vec![("PATH".into(), "/bin:/usr/bin".into())])
}

fn write(dir: &std::path::Path, path: &str, content: &str) {
    let file = dir.join(path);
    if let Some(parent) = file.parent() {
        std::fs::create_dir_all(parent).expect("create parent");
    }
    std::fs::write(&file, content).expect("write file");
}

#[test]
fn compile_candidate_reuses_arcs_and_increments_generations() {
    let temp = TempDir::new().expect("tempdir");
    write(
        temp.path(),
        "fired.yaml",
        "daemon:\n  execution:\n    max_concurrent: 4\n",
    );
    write(
        temp.path(),
        "beacons/upower.yaml",
        "name: upower\ntype: upower\n",
    );
    write(
        temp.path(),
        "receivers/low.yaml",
        "name: low\non:\n  source: upower\n  event: display-state-changed\n  object_type: display-device\nwhen:\n  all:\n    - field: state.Percentage\n      operator: less_than\n      value: 15\ntrigger: becomes_true\nrun:\n  command: /bin/true\n",
    );

    let raw1 = load_raw(temp.path()).expect("load 1");
    let compiled1 = compile_candidate(&raw1, None, &environment()).expect("compile 1");
    assert_eq!(compiled1.settings.execution.max_concurrent, 4);
    assert_eq!(compiled1.beacons.len(), 1);
    assert_eq!(compiled1.receivers.len(), 1);
    let gen1 = compiled1.beacons.values().next().unwrap().generation;

    // Modify max_concurrent in main, keep beacons and receivers unchanged
    write(
        temp.path(),
        "fired.yaml",
        "daemon:\n  execution:\n    max_concurrent: 8\n",
    );
    let raw2 = load_raw(temp.path()).expect("load 2");
    let compiled2 = compile_candidate(&raw2, Some(&compiled1), &environment()).expect("compile 2");
    assert_eq!(compiled2.settings.execution.max_concurrent, 8);
    // Beacon and receiver Arcs should be reused unchanged
    let beacon1 = compiled1.beacons.values().next().unwrap();
    let beacon2 = compiled2.beacons.values().next().unwrap();
    assert!(Arc::ptr_eq(beacon1, beacon2));
    assert_eq!(beacon2.generation, gen1);

    // Modify beacon file to test generation increment and non-reuse
    write(
        temp.path(),
        "beacons/upower.yaml",
        "name: upower\ntype: upower\ndescription: \"UPower battery monitor\"\n",
    );
    let raw3 = load_raw(temp.path()).expect("load 3");
    let compiled3 = compile_candidate(&raw3, Some(&compiled2), &environment()).expect("compile 3");
    let beacon3 = compiled3.beacons.values().next().unwrap();
    assert!(!Arc::ptr_eq(beacon2, beacon3));
    assert_eq!(beacon3.generation, gen1 + 1);
}

#[test]
fn compile_candidate_rejects_missing_beacon_dependency() {
    let temp = TempDir::new().expect("tempdir");
    write(
        temp.path(),
        "receivers/low.yaml",
        "name: low\non:\n  source: missing\n  event: display-state-changed\ntrigger: each_event\nrun:\n  command: /bin/true\n",
    );
    let raw = load_raw(temp.path()).expect("load");
    let errors = compile_candidate(&raw, None, &environment()).expect_err("should fail");
    assert!(errors.iter().any(|e| e.to_string().contains("not defined")));
}

#[test]
fn compile_candidate_strict_main_error() {
    let temp = TempDir::new().expect("tempdir");
    write(
        temp.path(),
        "fired.yaml",
        "daemon:\n  execution:\n    max_concurrent: 0\n",
    );
    let raw = load_raw(temp.path()).expect("load");
    let errors = compile_candidate(&raw, None, &environment()).expect_err("should fail");
    assert!(!errors.is_empty());
}
