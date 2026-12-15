//! Content fingerprints for incremental reload.
//!
//! Each file is read once and fingerprinted over the exact byte buffer that is
//! subsequently parsed. Whitespace-only changes therefore count as changes.

use std::collections::BTreeMap;

/// Stable logical identity of a configuration entry.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ConfigKind {
    /// `fired.yaml`.
    Main,
    /// `beacons/<name>.yaml`.
    Beacon,
    /// `receivers/<name>.yaml`.
    Receiver,
}

impl ConfigKind {
    /// Human-readable kind name.
    #[must_use]
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Main => "main",
            Self::Beacon => "beacon",
            Self::Receiver => "receiver",
        }
    }
}

/// Stable logical key for one configuration file.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ConfigKey {
    /// Entry kind.
    pub kind: ConfigKind,
    /// File stem, or `fired` for the main configuration.
    pub name: String,
}

impl ConfigKey {
    /// Create a key.
    #[must_use]
    pub fn new(kind: ConfigKind, name: impl Into<String>) -> Self {
        Self {
            kind,
            name: name.into(),
        }
    }
}

/// BLAKE3 fingerprint of exact file bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Fingerprint(pub [u8; 32]);

impl Fingerprint {
    /// Calculate a fingerprint from a byte buffer.
    #[must_use]
    pub fn of(bytes: &[u8]) -> Self {
        Self(*blake3::hash(bytes).as_bytes())
    }

    /// Render the fingerprint as lowercase hexadecimal.
    #[must_use]
    pub fn to_hex(self) -> String {
        let mut output = String::with_capacity(64);
        for byte in self.0 {
            use std::fmt::Write;
            let _ = write!(&mut output, "{byte:02x}");
        }
        output
    }
}

/// Manifest of logical keys and content fingerprints.
pub type Manifest = BTreeMap<ConfigKey, Fingerprint>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fingerprints_are_stable_and_whitespace_sensitive() {
        let first = Fingerprint::of(b"a: 1\n");
        let second = Fingerprint::of(b"a: 1\n");
        let changed = Fingerprint::of(b"a: 1 \n");
        assert_eq!(first, second);
        assert_ne!(first, changed);
        assert_eq!(first.to_hex().len(), 64);
        assert!(first.to_hex().chars().all(|c| c.is_ascii_hexdigit()));
    }

    #[test]
    fn keys_compare_by_kind_and_name() {
        let a = ConfigKey::new(ConfigKind::Beacon, "a");
        let b = ConfigKey::new(ConfigKind::Beacon, "b");
        assert!(a < b);
        assert_eq!(ConfigKind::Main.as_str(), "main");
        assert_eq!(ConfigKind::Beacon.as_str(), "beacon");
        assert_eq!(ConfigKind::Receiver.as_str(), "receiver");
    }
}
