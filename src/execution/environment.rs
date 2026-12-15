//! Command resolution and the allowlisted graphical session environment.

use std::collections::BTreeMap;
use std::io;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

/// Variables copied by `firedctl session-env import` when present.
pub const ALLOWED_ENVIRONMENT_VARIABLES: &[&str] = &[
    "PATH",
    "XDG_RUNTIME_DIR",
    "DBUS_SESSION_BUS_ADDRESS",
    "WAYLAND_DISPLAY",
    "DISPLAY",
    "XAUTHORITY",
    "LANG",
    "XDG_CURRENT_DESKTOP",
    "XDG_SESSION_TYPE",
    "XDG_SESSION_DESKTOP",
    "XDG_DATA_DIRS",
    "XDG_CONFIG_DIRS",
    "HOME",
    "USER",
    "SHELL",
    "TERM",
];

/// Default trusted executable search path.
pub const DEFAULT_PATH: &str = "/usr/local/bin:/usr/bin:/bin";

/// Allowlisted environment snapshot captured from the desktop session.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SessionEnvironment {
    /// Snapshot variables.
    pub vars: BTreeMap<String, String>,
}

impl SessionEnvironment {
    /// Capture the current process environment through the allowlist.
    #[must_use]
    pub fn capture_current() -> Self {
        Self::import(std::env::vars())
    }

    /// Import selected variables from an arbitrary iterator.
    #[must_use]
    pub fn import<I>(variables: I) -> Self
    where
        I: IntoIterator<Item = (String, String)>,
    {
        let mut vars = BTreeMap::new();
        for (key, value) in variables {
            if is_allowed(&key) && value.len() <= 8192 && !value.contains('\0') {
                vars.insert(key, value);
            }
        }
        Self { vars }
    }

    /// Import the active systemd user session environment through the
    /// allowlist, falling back to the current process environment.
    #[must_use]
    pub fn import_active_session() -> Self {
        if let Ok(output) = std::process::Command::new("systemctl")
            .args(["--user", "show-environment"])
            .output()
        {
            if output.status.success() {
                let text = String::from_utf8_lossy(&output.stdout);
                let variables = text.lines().filter_map(|line| {
                    let (key, value) = line.split_once('=')?;
                    Some((key.to_string(), value.to_string()))
                });
                let environment = Self::import(variables);
                if !environment.vars.is_empty() {
                    return environment;
                }
            }
        }
        Self::capture_current()
    }

    /// Return the configured `PATH`, or the trusted default.
    #[must_use]
    pub fn path(&self) -> &str {
        self.vars.get("PATH").map_or(DEFAULT_PATH, String::as_str)
    }

    /// Return one variable.
    #[must_use]
    pub fn get(&self, key: &str) -> Option<&str> {
        self.vars.get(key).map(String::as_str)
    }

    /// Load a snapshot from disk. A missing file yields an empty snapshot.
    ///
    /// # Errors
    ///
    /// Returns I/O errors other than "not found" and JSON parse errors.
    pub fn load(path: &Path) -> io::Result<Self> {
        match std::fs::read(path) {
            Ok(bytes) => serde_json::from_slice(&bytes)
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error)),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(Self::default()),
            Err(error) => Err(error),
        }
    }

    /// Persist the snapshot with restrictive permissions.
    ///
    /// # Errors
    ///
    /// Returns I/O errors from writing the file.
    pub fn save(&self, path: &Path) -> io::Result<()> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let bytes = match serde_json::to_vec_pretty(self) {
            Ok(bytes) => bytes,
            Err(error) => return Err(io::Error::new(io::ErrorKind::InvalidData, error)),
        };
        std::fs::write(path, bytes)?;
        set_private_file_permissions(path)?;
        Ok(())
    }
}

fn is_allowed(key: &str) -> bool {
    ALLOWED_ENVIRONMENT_VARIABLES.contains(&key) || key.starts_with("LC_")
}

/// Restrict a file to the owning user.
///
/// # Errors
///
/// Returns I/O errors from `chmod`.
pub fn set_private_file_permissions(path: &Path) -> io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))
}

/// Restrict a directory to the owning user.
///
/// # Errors
///
/// Returns I/O errors from `chmod`.
pub fn set_private_directory_permissions(path: &Path) -> io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))
}

/// A configured command name and its compile-time resolution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandSpec {
    /// Original configured command text.
    pub raw: String,
    /// Absolute resolved executable, if available.
    pub resolved: Option<PathBuf>,
    /// Why resolution failed, if it did.
    pub blocked_reason: Option<String>,
}

impl CommandSpec {
    /// Return whether the command is unavailable.
    #[must_use]
    pub fn is_blocked(&self) -> bool {
        self.resolved.is_none()
    }
}

/// Resolve a configured command without executing it.
///
/// Bare names are searched only in absolute `PATH` directories. Relative
/// paths and relative `PATH` entries are rejected. This happens during
/// compilation and environment updates, never during Event dispatch.
#[must_use]
pub fn resolve_command(raw: &str, path: &str) -> CommandSpec {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return blocked(raw, "command is empty");
    }
    if trimmed.contains('\0') {
        return blocked(raw, "command contains NUL");
    }
    if trimmed.len() > 4096 {
        return blocked(raw, "command is too long");
    }
    if trimmed.contains('/') {
        let path = Path::new(trimmed);
        if !path.is_absolute() {
            return blocked(raw, "command path must be absolute");
        }
        return match executable_check(path) {
            Ok(()) => CommandSpec {
                raw: raw.to_string(),
                resolved: Some(path.to_path_buf()),
                blocked_reason: None,
            },
            Err(reason) => blocked(raw, &reason),
        };
    }
    for directory in path.split(':') {
        if directory.is_empty() || !Path::new(directory).is_absolute() {
            continue;
        }
        let candidate = Path::new(directory).join(trimmed);
        if executable_check(&candidate).is_ok() {
            return CommandSpec {
                raw: raw.to_string(),
                resolved: Some(candidate),
                blocked_reason: None,
            };
        }
    }
    blocked(raw, "executable not found in the trusted PATH")
}

fn blocked(raw: &str, reason: &str) -> CommandSpec {
    CommandSpec {
        raw: raw.to_string(),
        resolved: None,
        blocked_reason: Some(reason.to_string()),
    }
}

fn executable_check(path: &Path) -> Result<(), String> {
    use std::os::unix::fs::PermissionsExt;
    let metadata = std::fs::metadata(path).map_err(|_| "executable is unavailable")?;
    if !metadata.is_file() {
        return Err("command is not a regular file".to_string());
    }
    if metadata.permissions().mode() & 0o111 == 0 {
        return Err("command is not executable".to_string());
    }
    Ok(())
}

/// Return whether command text and arguments look like an explicit shell
/// invocation that fired rejects by default.
#[must_use]
pub fn looks_like_shell_execution(command: &str, args: &[String]) -> bool {
    const SHELLS: &[&str] = &["sh", "bash", "dash", "zsh", "ksh", "fish", "csh", "tcsh"];
    let base = Path::new(command)
        .file_name()
        .and_then(std::ffi::OsStr::to_str)
        .unwrap_or(command);
    SHELLS.contains(&base) && args.iter().any(|argument| argument == "-c")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn import_filters_allowlist_and_control_characters() {
        let environment = SessionEnvironment::import(vec![
            ("PATH".to_string(), "/bin".to_string()),
            ("LC_ALL".to_string(), "C".to_string()),
            ("SECRET".to_string(), "x".to_string()),
            ("LANG".to_string(), "bad\0".to_string()),
        ]);
        assert_eq!(environment.get("PATH"), Some("/bin"));
        assert_eq!(environment.get("LC_ALL"), Some("C"));
        assert_eq!(environment.get("SECRET"), None);
        assert_eq!(environment.get("LANG"), None);
        assert_eq!(environment.path(), "/bin");
        assert_eq!(SessionEnvironment::default().path(), DEFAULT_PATH);
    }

    #[test]
    fn import_ignores_oversized_values() {
        let environment = SessionEnvironment::import([("PATH".to_string(), "x".repeat(9000))]);
        assert_eq!(environment.get("PATH"), None);
    }

    #[test]
    fn resolves_absolute_and_bare_commands() {
        let absolute = resolve_command("/bin/true", "");
        assert!(!absolute.is_blocked());
        assert_eq!(absolute.resolved.as_deref(), Some(Path::new("/bin/true")));
        let bare = resolve_command("true", "/bin:/usr/bin");
        assert!(!bare.is_blocked());
        assert!(bare
            .resolved
            .as_ref()
            .is_some_and(|path| path.is_absolute()));
    }

    #[test]
    fn rejects_relative_missing_and_invalid_paths() {
        for (command, path) in [
            ("", "/bin"),
            ("relative/command", "/bin"),
            ("true", ""),
            ("missing-command-fired", "/bin"),
            ("/", ""),
            ("/bin", ""),
            ("bad\0command", "/bin"),
            (&"x".repeat(4097), "/bin"),
        ] {
            assert!(resolve_command(command, path).is_blocked(), "{command}");
        }
        assert!(resolve_command("true", "/nonexistent:/bin")
            .resolved
            .is_some());
        assert!(resolve_command("true", ":/bin").resolved.is_some());
        assert!(resolve_command("true", "relative:/bin").resolved.is_some());
    }

    #[test]
    fn shell_detection_is_best_effort_and_bounded() {
        assert!(looks_like_shell_execution("/bin/bash", &["-c".into()]));
        assert!(looks_like_shell_execution(
            "sh",
            &["-x".into(), "-c".into()]
        ));
        assert!(!looks_like_shell_execution("notify-send", &["-c".into()]));
        assert!(!looks_like_shell_execution("/bin/bash", &["script".into()]));
    }

    #[test]
    fn environment_persists_and_loads_with_private_permissions() {
        use std::os::unix::fs::PermissionsExt;
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("state/session-env.json");
        let environment = SessionEnvironment::import(vec![
            ("PATH".to_string(), "/bin".to_string()),
            ("SECRET".to_string(), "x".to_string()),
        ]);
        environment.save(&path).expect("save");
        let mode = std::fs::metadata(&path)
            .expect("metadata")
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600);
        let loaded = SessionEnvironment::load(&path).expect("load");
        assert_eq!(loaded.get("PATH"), Some("/bin"));
        assert_eq!(loaded.get("SECRET"), None);
        assert_eq!(
            SessionEnvironment::load(&temp.path().join("missing")).expect("missing"),
            SessionEnvironment::default()
        );
        std::fs::write(&path, b"not json").expect("write");
        assert!(SessionEnvironment::load(&path).is_err());

        let directory = temp.path().join("private");
        std::fs::create_dir_all(&directory).expect("mkdir");
        set_private_directory_permissions(&directory).expect("chmod");
        assert_eq!(
            std::fs::metadata(&directory)
                .expect("metadata")
                .permissions()
                .mode()
                & 0o777,
            0o700
        );
    }

    #[test]
    fn current_environment_is_captured() {
        let captured = SessionEnvironment::capture_current();
        assert!(captured.vars.len() <= 64);
    }
}
