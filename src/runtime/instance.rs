//! Single-instance process lock.

use std::fs::{File, OpenOptions};
use std::path::Path;

use nix::errno::Errno;
use nix::fcntl::{Flock, FlockArg};

use crate::error::{FiredError, Result};

/// An exclusive instance lock held for the daemon lifetime.
#[derive(Debug)]
pub struct InstanceLock {
    _file: Flock<File>,
}

impl InstanceLock {
    /// Acquire the exclusive lock, creating the lock file when necessary.
    ///
    /// The parent directory is created with private permissions. The lock is
    /// released automatically when the returned value is dropped.
    ///
    /// # Errors
    ///
    /// Returns [`FiredError::AlreadyRunning`] when another process holds the
    /// lock, or an I/O error when the file cannot be created or locked.
    pub fn acquire(path: &Path) -> Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
            crate::execution::environment::set_private_directory_permissions(parent)?;
        }
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;
        match Flock::lock(file, FlockArg::LockExclusiveNonblock) {
            Ok(file) => Ok(Self { _file: file }),
            Err((_, Errno::EWOULDBLOCK)) => Err(FiredError::AlreadyRunning),
            Err((_, errno)) => Err(FiredError::Io(std::io::Error::from_raw_os_error(
                errno as i32,
            ))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_lock_is_exclusive_and_released_on_drop() {
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("runtime/instance.lock");
        let first = InstanceLock::acquire(&path).expect("first lock");
        assert!(matches!(
            InstanceLock::acquire(&path),
            Err(FiredError::AlreadyRunning)
        ));
        drop(first);
        let _second = InstanceLock::acquire(&path).expect("second lock");
    }
}
