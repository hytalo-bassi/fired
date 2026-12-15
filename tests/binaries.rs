//! Smoke tests for the shipped binaries.

use std::process::Command;

#[test]
fn daemon_and_control_binaries_describe_themselves() {
    for (program, expected) in [
        (
            env!("CARGO_BIN_EXE_fired"),
            "Linux event-to-action dispatcher",
        ),
        (
            env!("CARGO_BIN_EXE_firedctl"),
            "Control a running fired daemon",
        ),
    ] {
        let output = Command::new(program)
            .arg("--help")
            .output()
            .expect("run binary");
        assert!(output.status.success(), "{program} --help failed");
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            stdout.contains(expected),
            "{program} help does not mention {expected}: {stdout}"
        );
    }
}
