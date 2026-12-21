use axion_hal::{
    AsyncStorageFile, BufferId, Environment, FaultConfig, IoCompletion, IoError, SimEnv,
    StorageFile,
};

#[test]
fn test_sim_env_rejects_buffer_reuse_before_completion() {
    let mut env = SimEnv::new(9101, FaultConfig::lossless());
    let mut file = env.open_file("buffer.dat").unwrap();
    let mut other = env.open_file("other.dat").unwrap();

    let write_token = file
        .submit_write_at(0, BufferId(7), b"hello")
        .unwrap();
    let err = file
        .submit_write_at(0, BufferId(7), b"reused")
        .unwrap_err();
    assert!(matches!(err, IoError::BufferInUse(7)), "got {err:?}");

    // In-flight buffer ids are exclusive across files from the same environment too.
    let err = other.submit_read_at(0, BufferId(7), 5).unwrap_err();
    assert!(matches!(err, IoError::BufferInUse(7)), "got {err:?}");

    let done = file.poll_completion().unwrap().unwrap();
    assert_eq!(done.token(), write_token);
    match done {
        IoCompletion::Write {
            token,
            buffer_id,
            offset,
            result,
        } => {
            assert_eq!(token, write_token);
            assert_eq!(buffer_id, BufferId(7));
            assert_eq!(offset, 0);
            assert_eq!(result.unwrap(), 5);
        }
        other => panic!("unexpected completion: {other:?}"),
    }

    // Completion reaped ownership, so the buffer id can now be reused.
    let read_token = file
        .submit_read_at(0, BufferId(7), 5)
        .unwrap();
    let done = file.poll_completion().unwrap().unwrap();
    assert_eq!(done.token(), read_token);
    match done {
        IoCompletion::Read { result, .. } => {
            assert_eq!(result.unwrap(), b"hello");
        }
        other => panic!("unexpected completion: {other:?}"),
    }

    let sync_token = file.submit_sync_all().unwrap();
    let done = file.poll_completion().unwrap().unwrap();
    assert_eq!(done.token(), sync_token);
    assert!(matches!(done, IoCompletion::Sync { result: Ok(()), .. }));
    assert!(file.poll_completion().unwrap().is_none());
}

#[cfg(target_os = "linux")]
#[test]
fn test_os_env_io_uring_backend_roundtrip_and_async_ownership() {
    use std::path::PathBuf;

    use axion_hal::{OsEnv, OsIoBackend};

    let dir: PathBuf =
        std::env::temp_dir().join(format!("axiondb_io_uring_test_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);

    let mut env = match OsEnv::new_with_io_uring(dir.clone()) {
        Ok(env) => env,
        Err(err) => {
            eprintln!("skipping io_uring runtime test: {err}");
            let _ = std::fs::remove_dir_all(&dir);
            return;
        }
    };
    assert_eq!(env.backend(), OsIoBackend::IoUring);

    let mut file = env.open_file("ring.dat").unwrap();
    file.write_all_at(0, b"hello uring").unwrap();
    file.sync_all().unwrap();
    let mut buf = [0u8; 11];
    file.read_exact_at(0, &mut buf).unwrap();
    assert_eq!(&buf, b"hello uring");

    let write_token = file
        .submit_write_at(100, BufferId(1), b"async-data")
        .unwrap();
    let err = file.submit_write_at(0, BufferId(1), b"reuse").unwrap_err();
    assert!(matches!(err, IoError::BufferInUse(1)), "got {err:?}");

    let done = file.poll_completion().unwrap().unwrap();
    assert_eq!(done.token(), write_token);
    match done {
        IoCompletion::Write { result, .. } => assert_eq!(result.unwrap(), 10),
        other => panic!("unexpected completion: {other:?}"),
    }

    let read_token = file
        .submit_read_at(100, BufferId(1), 10)
        .unwrap();
    let done = file.poll_completion().unwrap().unwrap();
    assert_eq!(done.token(), read_token);
    match done {
        IoCompletion::Read { result, .. } => assert_eq!(result.unwrap(), b"async-data"),
        other => panic!("unexpected completion: {other:?}"),
    }

    let sync_token = file.submit_sync_all().unwrap();
    let done = file.poll_completion().unwrap().unwrap();
    assert_eq!(done.token(), sync_token);
    match done {
        IoCompletion::Sync { result, .. } => result.unwrap(),
        other => panic!("unexpected completion: {other:?}"),
    }

    // Verify the async write is visible via the synchronous StorageFile path too.
    let mut buf = [0u8; 10];
    file.read_exact_at(100, &mut buf).unwrap();
    assert_eq!(&buf, b"async-data");

    // Truncation also goes through io_uring FTRUNCATE and shrinks/grows raw files.
    file.set_len(4).unwrap();
    assert_eq!(file.len().unwrap(), 4);
    let mut prefix = [0u8; 11];
    assert_eq!(file.read_at(0, &mut prefix).unwrap(), 4);
    assert_eq!(&prefix[..4], b"hell");
    file.set_len(300).unwrap();
    assert_eq!(file.len().unwrap(), 300);
    file.set_len(0).unwrap();
    assert_eq!(file.len().unwrap(), 0);
    let _ = std::fs::remove_dir_all(&dir);
}
