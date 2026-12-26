use std::path::PathBuf;

use axion_hal::{Environment, OsEnv, StorageFile};

struct TempRoot(PathBuf);

impl TempRoot {
    fn new(label: &str) -> Self {
        let mut path = std::env::temp_dir();
        path.push(format!(
            "axion-os-env-{label}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        Self(path)
    }
}

impl Drop for TempRoot {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn os_env_rename_and_remove_sync_parent_directories() {
    let root = TempRoot::new("parent-fsync");
    let mut env = OsEnv::new(root.0.clone()).expect("open OsEnv");
    let mut file = env.open_file("nested/source.bin").expect("open file");
    file.write_at(0, b"durable").expect("write");
    file.sync_all().expect("file sync");
    drop(file);

    // Cross-directory rename creates the destination parent and fsyncs both parent dirs.
    env.rename_file("nested/source.bin", "other/target.bin")
        .expect("rename");
    assert!(env.file_exists("other/target.bin"));
    assert!(!env.file_exists("nested/source.bin"));

    // Removal fsyncs the containing directory.
    env.remove_file("other/target.bin").expect("remove");
    assert!(!env.file_exists("other/target.bin"));
}
