//! Exclusive advisory data-directory lock for `axion serve` and offline CLI tooling.
//!
//! On Unix this uses a non-blocking `flock(LOCK_EX | LOCK_NB)` on `<data_dir>/.axion.lock`.
//! The lock is released automatically when the handle drops (or the process exits).

use std::fs::{self, File, OpenOptions};
use std::path::Path;

pub const LOCK_FILE_NAME: &str = ".axion.lock";

pub struct DataDirLock {
    #[cfg(unix)]
    file: File,
    #[cfg(not(unix))]
    _private: (),
}

impl DataDirLock {
    /// Acquires a non-blocking exclusive lock on `data_dir/.axion.lock`.
    /// Fails fast if another process (server or offline CLI) holds the lock.
    pub fn acquire(data_dir: &Path) -> Result<Self, String> {
        fs::create_dir_all(data_dir).map_err(|e| {
            format!(
                "failed to create data directory {}: {e}",
                data_dir.display()
            )
        })?;
        let lock_path = data_dir.join(LOCK_FILE_NAME);
        #[cfg(unix)]
        {
            use std::io;
            use std::os::unix::io::AsRawFd;
            let file = OpenOptions::new()
                .create(true)
                .read(true)
                .write(true)
                .open(&lock_path)
                .map_err(|e| {
                    format!(
                        "failed to open data directory lock {}: {e}",
                        lock_path.display()
                    )
                })?;
            loop {
                let rc = unsafe { unix::flock(file.as_raw_fd(), unix::LOCK_EX | unix::LOCK_NB) };
                if rc == 0 {
                    return Ok(Self { file });
                }
                let err = io::Error::last_os_error();
                if err.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                if err.kind() == io::ErrorKind::WouldBlock {
                    return Err(format!(
                        "data directory {} is locked by another AxionDB process (lock file {}); stop the server or other offline command first",
                        data_dir.display(),
                        lock_path.display()
                    ));
                }
                return Err(format!(
                    "failed to lock data directory {} ({}): {err}",
                    data_dir.display(),
                    lock_path.display()
                ));
            }
        }
        #[cfg(not(unix))]
        {
            let _ = lock_path;
            Ok(Self { _private: () })
        }
    }
}

impl Drop for DataDirLock {
    fn drop(&mut self) {
        #[cfg(unix)]
        {
            use std::os::unix::io::AsRawFd;
            unsafe {
                let _ = unix::flock(self.file.as_raw_fd(), unix::LOCK_UN);
            }
        }
    }
}

#[cfg(unix)]
mod unix {
    extern "C" {
        pub fn flock(fd: i32, operation: i32) -> i32;
    }

    pub const LOCK_EX: i32 = 2;
    pub const LOCK_NB: i32 = 4;
    pub const LOCK_UN: i32 = 8;
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    struct TempDir(PathBuf);

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn temp_dir(tag: &str) -> TempDir {
        let dir = std::env::temp_dir().join(format!(
            "axion-lock-test-{tag}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&dir);
        TempDir(dir)
    }

    #[cfg(unix)]
    #[test]
    fn two_handles_conflict_and_drop_releases_lock() {
        let dir = temp_dir("conflict");
        let first = DataDirLock::acquire(&dir.0).unwrap();
        assert!(dir.0.join(LOCK_FILE_NAME).exists());
        let err = match DataDirLock::acquire(&dir.0) {
            Ok(_) => panic!("second lock unexpectedly succeeded"),
            Err(err) => err,
        };
        assert!(err.contains("locked by another"), "{err}");
        drop(first);
        let second = DataDirLock::acquire(&dir.0).unwrap();
        drop(second);
    }

    #[cfg(unix)]
    #[test]
    fn different_directories_do_not_conflict() {
        let a = temp_dir("a");
        let b = temp_dir("b");
        let _lock_a = DataDirLock::acquire(&a.0).unwrap();
        let _lock_b = DataDirLock::acquire(&b.0).unwrap();
    }
}
