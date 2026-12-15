//! Configuration directory discovery and strict file parsing.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use crate::error::ConfigError;

use super::fingerprint::{ConfigKey, ConfigKind, Fingerprint, Manifest};
use super::schema::{BeaconFile, MainConfigFile, ReceiverFile};

/// Maximum accepted size of one configuration file.
pub const MAX_CONFIG_FILE_BYTES: usize = 1_048_576;
/// Maximum accepted configuration files in one directory tree.
pub const MAX_CONFIG_FILES: usize = 512;

/// One configuration file read into memory.
#[derive(Debug, Clone)]
pub struct RawFile {
    /// Logical key.
    pub key: ConfigKey,
    /// Filesystem path.
    pub path: PathBuf,
    /// Exact bytes that were fingerprinted.
    pub bytes: Vec<u8>,
    /// BLAKE3 fingerprint of `bytes`.
    pub fingerprint: Fingerprint,
}

impl RawFile {
    /// Parse this file as a Beacon definition.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::Parse`] for invalid YAML or schema violations.
    pub fn parse_beacon(&self) -> Result<BeaconFile, ConfigError> {
        parse_yaml(&self.path, &self.bytes)
    }

    /// Parse this file as a Receiver definition.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::Parse`] for invalid YAML or schema violations.
    pub fn parse_receiver(&self) -> Result<ReceiverFile, ConfigError> {
        parse_yaml(&self.path, &self.bytes)
    }

    /// Parse the main configuration file.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::Parse`] for invalid YAML or schema violations.
    pub fn parse_main(&self) -> Result<MainConfigFile, ConfigError> {
        if self.bytes.is_empty() {
            return Ok(MainConfigFile::default());
        }
        parse_yaml(&self.path, &self.bytes)
    }
}

/// The complete raw configuration tree.
#[derive(Debug, Clone)]
pub struct RawConfiguration {
    /// Configuration directory.
    pub directory: PathBuf,
    /// Main configuration. A missing file is represented by empty bytes.
    pub main: RawFile,
    /// Beacon files keyed by file stem.
    pub beacons: BTreeMap<String, RawFile>,
    /// Receiver files keyed by file stem.
    pub receivers: BTreeMap<String, RawFile>,
}

impl RawConfiguration {
    /// Build the fingerprint manifest for this tree.
    #[must_use]
    pub fn manifest(&self) -> Manifest {
        let mut manifest = Manifest::new();
        manifest.insert(self.main.key.clone(), self.main.fingerprint);
        for (name, file) in &self.beacons {
            manifest.insert(
                ConfigKey::new(ConfigKind::Beacon, name.clone()),
                file.fingerprint,
            );
        }
        for (name, file) in &self.receivers {
            manifest.insert(
                ConfigKey::new(ConfigKind::Receiver, name.clone()),
                file.fingerprint,
            );
        }
        manifest
    }
}

fn parse_yaml<T: serde::de::DeserializeOwned>(path: &Path, bytes: &[u8]) -> Result<T, ConfigError> {
    let text = std::str::from_utf8(bytes).map_err(|error| ConfigError::Parse {
        path: path.to_path_buf(),
        message: format!("file is not valid UTF-8: {error}"),
    })?;
    serde_yaml_ng::from_str(text).map_err(|error| ConfigError::Parse {
        path: path.to_path_buf(),
        message: bounded_message(&error.to_string()),
    })
}

fn bounded_message(message: &str) -> String {
    const LIMIT: usize = 1024;
    if message.len() <= LIMIT {
        message.to_string()
    } else {
        let mut end = LIMIT;
        while !message.is_char_boundary(end) {
            end -= 1;
        }
        format!("{}...", &message[..end])
    }
}

fn read_file(path: &Path, kind: ConfigKind, name: &str) -> Result<RawFile, ConfigError> {
    let bytes = std::fs::read(path).map_err(|source| ConfigError::Read {
        path: path.to_path_buf(),
        source,
    })?;
    if bytes.len() > MAX_CONFIG_FILE_BYTES {
        return Err(ConfigError::Invalid {
            path: path.to_path_buf(),
            message: format!("configuration file exceeds {MAX_CONFIG_FILE_BYTES} bytes"),
        });
    }
    Ok(RawFile {
        key: ConfigKey::new(kind, name),
        path: path.to_path_buf(),
        fingerprint: Fingerprint::of(&bytes),
        bytes,
    })
}

fn extension_is_yaml(path: &Path) -> bool {
    matches!(
        path.extension().and_then(std::ffi::OsStr::to_str),
        Some("yaml" | "yml")
    )
}

fn collect_yaml(directory: &Path, errors: &mut Vec<ConfigError>) -> BTreeMap<String, PathBuf> {
    let mut entries = BTreeMap::new();
    let reader = match std::fs::read_dir(directory) {
        Ok(reader) => reader,
        Err(source) if source.kind() == std::io::ErrorKind::NotFound => return entries,
        Err(source) => {
            errors.push(ConfigError::Directory {
                path: directory.to_path_buf(),
                source,
            });
            return entries;
        }
    };
    for entry in reader {
        let entry = match entry {
            Ok(entry) => entry,
            Err(source) => {
                errors.push(ConfigError::Directory {
                    path: directory.to_path_buf(),
                    source,
                });
                continue;
            }
        };
        let path = entry.path();
        if !path.is_file() || !extension_is_yaml(&path) {
            continue;
        }
        let Some(stem) = path.file_stem().and_then(std::ffi::OsStr::to_str) else {
            errors.push(ConfigError::Invalid {
                path,
                message: "file name is not valid UTF-8".to_string(),
            });
            continue;
        };
        if entries.insert(stem.to_string(), path.clone()).is_some() {
            let stem = stem.to_string();
            errors.push(ConfigError::Invalid {
                path,
                message: format!("duplicate configuration file stem `{stem}`"),
            });
        }
    }
    entries
}

/// Read a complete configuration tree from disk.
///
/// The main configuration file is optional; an absent file uses safe defaults.
/// Beacon and Receiver files must have valid UTF-8 names and a `.yaml` or
/// `.yml` extension.
///
/// # Errors
///
/// Returns every read, size, duplicate-name, and directory error found.
pub fn load_raw(directory: &Path) -> Result<RawConfiguration, Vec<ConfigError>> {
    let mut errors = Vec::new();
    let main_path = directory.join("fired.yaml");
    let main = if main_path.is_file() {
        match read_file(&main_path, ConfigKind::Main, "fired") {
            Ok(file) => file,
            Err(error) => {
                errors.push(error);
                RawFile {
                    key: ConfigKey::new(ConfigKind::Main, "fired"),
                    path: main_path,
                    bytes: Vec::new(),
                    fingerprint: Fingerprint::of(&[]),
                }
            }
        }
    } else {
        RawFile {
            key: ConfigKey::new(ConfigKind::Main, "fired"),
            path: main_path,
            bytes: Vec::new(),
            fingerprint: Fingerprint::of(&[]),
        }
    };

    let mut beacons = BTreeMap::new();
    let mut receivers = BTreeMap::new();
    if !directory.is_dir() {
        errors.push(ConfigError::Directory {
            path: directory.to_path_buf(),
            source: std::io::Error::new(std::io::ErrorKind::NotFound, "not a directory"),
        });
    } else {
        for (name, path) in collect_yaml(&directory.join("beacons"), &mut errors) {
            match read_file(&path, ConfigKind::Beacon, &name) {
                Ok(file) => {
                    beacons.insert(name, file);
                }
                Err(error) => errors.push(error),
            }
        }
        for (name, path) in collect_yaml(&directory.join("receivers"), &mut errors) {
            match read_file(&path, ConfigKind::Receiver, &name) {
                Ok(file) => {
                    receivers.insert(name, file);
                }
                Err(error) => errors.push(error),
            }
        }
    }

    if beacons.len() + receivers.len() + 1 > MAX_CONFIG_FILES {
        errors.push(ConfigError::Invalid {
            path: directory.to_path_buf(),
            message: format!("configuration tree exceeds {MAX_CONFIG_FILES} files"),
        });
    }

    if errors.is_empty() {
        Ok(RawConfiguration {
            directory: directory.to_path_buf(),
            main,
            beacons,
            receivers,
        })
    } else {
        Err(errors)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    fn write(path: &Path, content: &str) {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).expect("mkdir");
        }
        fs::write(path, content).expect("write");
    }

    #[test]
    fn loads_main_beacons_and_receivers_with_fingerprints() {
        let temp = tempfile::tempdir().expect("tempdir");
        write(&temp.path().join("fired.yaml"), "daemon: {}\n");
        write(
            &temp.path().join("beacons/upower.yaml"),
            "name: upower\ntype: upower\n",
        );
        write(
            &temp.path().join("receivers/low.yaml"),
            "name: low\non: {source: upower, event: display-state-changed}\ntrigger: each_event\nrun: {command: /bin/true}\n",
        );
        let raw = load_raw(temp.path()).expect("configuration");
        assert_eq!(raw.beacons.len(), 1);
        assert_eq!(raw.receivers.len(), 1);
        assert_eq!(raw.manifest().len(), 3);
        assert_eq!(
            raw.main.parse_main().expect("main").daemon.logging.level,
            "info"
        );
        assert_eq!(
            raw.beacons["upower"].parse_beacon().expect("beacon").name,
            "upower"
        );
        assert_eq!(
            raw.receivers["low"]
                .parse_receiver()
                .expect("receiver")
                .name,
            "low"
        );
        assert!(raw.main.fingerprint == Fingerprint::of(b"daemon: {}\n"));
    }

    #[test]
    fn missing_main_uses_defaults_and_ignores_other_files() {
        let temp = tempfile::tempdir().expect("tempdir");
        write(
            &temp.path().join("beacons/upower.yaml"),
            "name: upower\ntype: upower\n",
        );
        write(&temp.path().join("beacons/notes.txt"), "ignored");
        let raw = load_raw(temp.path()).expect("configuration");
        assert!(raw.main.bytes.is_empty());
        assert_eq!(raw.beacons.len(), 1);
        assert_eq!(raw.manifest().len(), 2);
    }

    #[test]
    fn absent_directory_and_duplicate_stems_are_errors() {
        let temp = tempfile::tempdir().expect("tempdir");
        let missing = temp.path().join("missing");
        assert!(load_raw(&missing).is_err());
        write(&temp.path().join("beacons/a.yaml"), "x");
        write(&temp.path().join("beacons/a.yml"), "x");
        let errors = load_raw(temp.path()).expect_err("duplicate");
        assert!(errors
            .iter()
            .any(|error| error.to_string().contains("duplicate")));
    }

    #[test]
    fn oversized_and_invalid_files_are_errors() {
        let temp = tempfile::tempdir().expect("tempdir");
        write(&temp.path().join("fired.yaml"), "daemon: {}\n");
        let big = "x".repeat(MAX_CONFIG_BYTES_PLUS);
        write(&temp.path().join("beacons/big.yaml"), &big);
        let errors = load_raw(temp.path()).expect_err("oversized");
        assert!(errors
            .iter()
            .any(|error| error.to_string().contains("exceeds")));
        std::fs::remove_file(temp.path().join("beacons/big.yaml")).expect("remove");

        write(&temp.path().join("beacons/bad.yaml"), "name: [");
        let raw = load_raw(temp.path()).expect("raw");
        let error = raw.beacons["bad"].parse_beacon().expect_err("bad beacon");
        assert!(error.to_string().contains("bad.yaml"));
    }

    const MAX_CONFIG_BYTES_PLUS: usize = MAX_CONFIG_FILE_BYTES + 1;

    #[test]
    fn parse_errors_are_bounded_and_missing_main_is_default() {
        let temp = tempfile::tempdir().expect("tempdir");
        write(&temp.path().join("fired.yaml"), "daemon: [\n");
        let raw = load_raw(temp.path()).expect("raw");
        let error = raw.main.parse_main().expect_err("parse");
        assert!(error.to_string().len() < 1200);
        let file = RawFile {
            key: ConfigKey::new(ConfigKind::Main, "fired"),
            path: temp.path().join("fired.yaml"),
            bytes: Vec::new(),
            fingerprint: Fingerprint::of(&[]),
        };
        assert!(file.parse_main().is_ok());
        let invalid_utf8 = RawFile {
            key: ConfigKey::new(ConfigKind::Main, "fired"),
            path: temp.path().join("fired.yaml"),
            bytes: vec![0xff],
            fingerprint: Fingerprint::of(&[0xff]),
        };
        assert!(invalid_utf8.parse_main().is_err());
        let bounded = bounded_message(&"a".repeat(2000));
        assert!(bounded.len() <= 1027);
        assert!(bounded.ends_with("..."));
        assert!(!extension_is_yaml(Path::new("a.txt")));
        assert!(extension_is_yaml(Path::new("a.yml")));
    }

    #[test]
    fn io_and_name_errors_are_collected() {
        let temp = tempfile::tempdir().expect("tempdir");
        // Reading a directory as a file reports an I/O error.
        let mut errors = Vec::new();
        assert!(read_file(temp.path(), ConfigKind::Main, "x").is_err());
        // A non-directory cannot be collected.
        let file = temp.path().join("plain");
        fs::write(&file, "x").expect("write");
        collect_yaml(&file, &mut errors);
        assert!(!errors.is_empty());

        // Non-UTF-8 file names are rejected.
        let beacons = temp.path().join("beacons");
        fs::create_dir_all(&beacons).expect("mkdir");
        use std::ffi::OsString;
        use std::os::unix::ffi::OsStringExt;
        let name = OsString::from_vec(vec![0xff, b'.', b'y', b'a', b'm', b'l']);
        fs::write(beacons.join(name), "x").expect("write");
        let errors = load_raw(temp.path()).expect_err("bad name");
        assert!(errors
            .iter()
            .any(|error| error.to_string().contains("UTF-8")));

        let bounded = bounded_message(&"é".repeat(1000));
        assert!(bounded.len() <= 1027);
        assert!(bounded.ends_with("..."));
    }

    #[test]
    fn oversized_receiver_and_too_many_files_are_errors() {
        let temp = tempfile::tempdir().expect("tempdir");
        let big = "x".repeat(MAX_CONFIG_BYTES_PLUS);
        write(&temp.path().join("receivers/big.yaml"), &big);
        let errors = load_raw(temp.path()).expect_err("oversized receiver");
        assert!(errors
            .iter()
            .any(|error| error.to_string().contains("exceeds")));
        fs::remove_file(temp.path().join("receivers/big.yaml")).expect("remove");

        for index in 0..MAX_CONFIG_FILES {
            write(&temp.path().join(format!("beacons/{index}.yaml")), "x");
        }
        let errors = load_raw(temp.path()).expect_err("too many files");
        assert!(errors
            .iter()
            .any(|error| error.to_string().contains("exceeds")));
    }
}
