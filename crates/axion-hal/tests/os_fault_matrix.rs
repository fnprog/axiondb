use std::path::PathBuf;

use axion_hal::{
    AsyncStorageFile, BufferId, Environment, FaultConfig, FaultInjector, IoCompletion, IoError,
    OsEnv, OsFault, OsOp, SimEnv, StorageFile,
};

struct TempRoot(PathBuf);

impl TempRoot {
    fn new(label: &str) -> Self {
        let mut path = std::env::temp_dir();
        path.push(format!(
            "axion-os-fault-{label}-{}-{}",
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
fn os_env_retries_eintr_and_short_io() {
    let root = TempRoot::new("short-io");
    let faults = FaultInjector::new()
        .with(OsOp::Open, OsFault::Interrupted)
        .with(OsOp::Write, OsFault::ShortWrite(2))
        .with(OsOp::Write, OsFault::Interrupted)
        .with(OsOp::Write, OsFault::ShortWrite(1))
        .with(OsOp::Read, OsFault::ShortRead(2))
        .with(OsOp::Read, OsFault::Interrupted)
        .with(OsOp::Read, OsFault::ShortRead(3))
        .with(OsOp::Sync, OsFault::Interrupted)
        .with(OsOp::Sync, OsFault::Interrupted);
    let mut env = OsEnv::with_faults(root.0.clone(), faults).unwrap();
    let mut file = env.open_file("data.bin").unwrap();

    file.write_all_at(0, b"hello world").unwrap();
    assert_eq!(file.len().unwrap(), 11);
    let mut buf = [0u8; 11];
    file.read_exact_at(0, &mut buf).unwrap();
    assert_eq!(&buf, b"hello world");
    file.sync_all().unwrap();
    assert_eq!(std::fs::read(root.0.join("data.bin")).unwrap(), b"hello world");
}

#[test]
fn os_env_enospc_and_eio_fail_cleanly_without_corruption() {
    let root = TempRoot::new("enospc-eio");

    // Seed a file with the default (fault-free) environment.
    {
        let mut setup = OsEnv::new(root.0.clone()).unwrap();
        let mut file = setup.open_file("existing.bin").unwrap();
        file.write_all_at(0, b"keep-me").unwrap();
        file.sync_all().unwrap();
    }

    let faults = FaultInjector::new()
        .with(OsOp::Open, OsFault::NoSpace)
        .with(OsOp::Open, OsFault::Io)
        .with(OsOp::Remove, OsFault::Io)
        .with(OsOp::Remove, OsFault::NoSpace)
        .with(OsOp::Rename, OsFault::NoSpace)
        .with(OsOp::Rename, OsFault::Io)
        .with(OsOp::Write, OsFault::NoSpace)
        .with(OsOp::Write, OsFault::Io)
        .with(OsOp::Sync, OsFault::NoSpace)
        .with(OsOp::Sync, OsFault::Io)
        .with(OsOp::Read, OsFault::Io)
        .with(OsOp::Read, OsFault::NoSpace);
    let mut env = OsEnv::with_faults(root.0.clone(), faults).unwrap();

    assert!(matches!(env.open_file("new.bin"), Err(IoError::NoSpace)));
    assert!(!env.file_exists("new.bin"));
    match env.open_file("new.bin") {
        Err(IoError::Other(msg)) => assert!(msg.contains("injected EIO"), "{msg}"),
        other => panic!("expected injected EIO, got {other:?}"),
    }
    assert!(!env.file_exists("new.bin"));

    let mut file = env.open_file("existing.bin").unwrap();

    assert!(matches!(
        env.rename_file("existing.bin", "renamed.bin"),
        Err(IoError::NoSpace)
    ));
    assert!(env.file_exists("existing.bin"));
    assert!(!env.file_exists("renamed.bin"));
    match env.rename_file("existing.bin", "renamed.bin") {
        Err(IoError::Other(msg)) => assert!(msg.contains("injected EIO"), "{msg}"),
        other => panic!("expected injected EIO, got {other:?}"),
    }
    assert!(env.file_exists("existing.bin"));
    assert!(!env.file_exists("renamed.bin"));

    match env.remove_file("existing.bin") {
        Err(IoError::Other(msg)) => assert!(msg.contains("injected EIO"), "{msg}"),
        other => panic!("expected injected EIO, got {other:?}"),
    }
    assert!(matches!(
        env.remove_file("existing.bin"),
        Err(IoError::NoSpace)
    ));
    assert!(env.file_exists("existing.bin"));

    assert!(matches!(
        file.write_all_at(0, b"corrupt"),
        Err(IoError::NoSpace)
    ));
    match file.write_at(0, b"evil") {
        Err(IoError::Other(msg)) => assert!(msg.contains("injected EIO"), "{msg}"),
        other => panic!("expected injected EIO, got {other:?}"),
    }
    assert_eq!(std::fs::read(root.0.join("existing.bin")).unwrap(), b"keep-me");
    assert_eq!(file.len().unwrap(), 7);

    assert!(matches!(file.sync_all(), Err(IoError::NoSpace)));
    match file.sync_all() {
        Err(IoError::Other(msg)) => assert!(msg.contains("injected EIO"), "{msg}"),
        other => panic!("expected injected EIO, got {other:?}"),
    }

    let mut buf = [0u8; 7];
    match file.read_at(0, &mut buf) {
        Err(IoError::Other(msg)) => assert!(msg.contains("injected EIO"), "{msg}"),
        other => panic!("expected injected EIO, got {other:?}"),
    }
    assert!(matches!(file.read_at(0, &mut buf), Err(IoError::NoSpace)));
    assert_eq!(std::fs::read(root.0.join("existing.bin")).unwrap(), b"keep-me");

    // Once the script is exhausted the environment behaves normally again.
    file.write_all_at(0, b"recovered").unwrap();
    file.sync_all().unwrap();
    assert_eq!(
        std::fs::read(root.0.join("existing.bin")).unwrap(),
        b"recovered"
    );
}

#[test]
fn os_env_async_submit_fault_matrix() {
    let root = TempRoot::new("async-submit");
    let faults = FaultInjector::new()
        .with(OsOp::Write, OsFault::ShortWrite(3))
        .with(OsOp::Write, OsFault::Io)
        .with(OsOp::Write, OsFault::Interrupted)
        .with(OsOp::Read, OsFault::ShortRead(2))
        .with(OsOp::Read, OsFault::NoSpace)
        .with(OsOp::Read, OsFault::Interrupted)
        .with(OsOp::Sync, OsFault::Interrupted);
    let mut env = OsEnv::with_faults(root.0.clone(), faults).unwrap();
    let mut file = env.open_file("async.bin").unwrap();

    // Short write: only a prefix reaches the file, completion reports the short count.
    let token = file
        .submit_write_owned_at(0, BufferId(1), b"abcdef".to_vec())
        .unwrap();
    let done = file.poll_completion().unwrap().unwrap();
    assert_eq!(done.token(), token);
    match done {
        IoCompletion::Write {
            result, data, ..
        } => {
            assert_eq!(result.unwrap(), 3);
            assert_eq!(data, b"abcdef");
        }
        other => panic!("unexpected completion: {other:?}"),
    }

    // EIO surfaces in the completion and does not mutate the file.
    let token = file
        .submit_write_owned_at(0, BufferId(3), b"boom".to_vec())
        .unwrap();
    let done = file.poll_completion().unwrap().unwrap();
    assert_eq!(done.token(), token);
    match done {
        IoCompletion::Write { result, .. } => match result {
            Err(IoError::Other(msg)) => assert!(msg.contains("injected EIO"), "{msg}"),
            other => panic!("expected injected EIO, got {other:?}"),
        },
        other => panic!("unexpected completion: {other:?}"),
    }
    assert_eq!(std::fs::read(root.0.join("async.bin")).unwrap(), b"abc");

    // EINTR is retried transparently and the full write completes.
    let token = file.submit_write_at(3, BufferId(2), b"ghijkl").unwrap();
    let done = file.poll_completion().unwrap().unwrap();
    assert_eq!(done.token(), token);
    match done {
        IoCompletion::Write { result, .. } => assert_eq!(result.unwrap(), 6),
        other => panic!("unexpected completion: {other:?}"),
    }
    assert_eq!(
        std::fs::read(root.0.join("async.bin")).unwrap(),
        b"abcghijkl"
    );

    // Short read truncates the completion payload to the short count.
    let token = file.submit_read_at(0, BufferId(4), 9).unwrap();
    let done = file.poll_completion().unwrap().unwrap();
    assert_eq!(done.token(), token);
    match done {
        IoCompletion::Read { result, .. } => assert_eq!(result.unwrap(), b"ab"),
        other => panic!("unexpected completion: {other:?}"),
    }

    // ENOSPC surfaces as a completion error and releases the buffer id on reap.
    let token = file.submit_read_at(0, BufferId(6), 9).unwrap();
    let done = file.poll_completion().unwrap().unwrap();
    assert_eq!(done.token(), token);
    match done {
        IoCompletion::Read { result, .. } => {
            assert!(matches!(result, Err(IoError::NoSpace)))
        }
        other => panic!("unexpected completion: {other:?}"),
    }

    // EINTR on async submit is retried and returns the full payload.
    let token = file.submit_read_at(0, BufferId(6), 9).unwrap();
    let done = file.poll_completion().unwrap().unwrap();
    assert_eq!(done.token(), token);
    match done {
        IoCompletion::Read { result, .. } => assert_eq!(result.unwrap(), b"abcghijkl"),
        other => panic!("unexpected completion: {other:?}"),
    }

    // EINTR on async sync is retried.
    let token = file.submit_sync_all().unwrap();
    let done = file.poll_completion().unwrap().unwrap();
    assert_eq!(done.token(), token);
    assert!(matches!(done, IoCompletion::Sync { result: Ok(()), .. }));
}

#[test]
fn sim_env_poll_completions_batches_and_reaps_buffers() {
    let mut env = SimEnv::new(9201, FaultConfig::lossless());
    let mut file = env.open_file("batch.dat").unwrap();
    for i in 0..10u64 {
        file.submit_write_at(i * 8, BufferId(i + 1), b"12345678")
            .unwrap();
    }

    assert!(file.poll_completions(0).unwrap().is_empty());
    let batch1 = file.poll_completions(4).unwrap();
    assert_eq!(batch1.len(), 4);
    let batch2 = file.poll_completions(100).unwrap();
    assert_eq!(batch2.len(), 6);
    assert!(file.poll_completions(4).unwrap().is_empty());

    let tokens: Vec<u64> = batch1
        .iter()
        .chain(batch2.iter())
        .map(|done| done.token().0)
        .collect();
    assert_eq!(tokens, (1..=10).collect::<Vec<_>>());
    for done in batch1.iter().chain(batch2.iter()) {
        match done {
            IoCompletion::Write { result, .. } => assert_eq!(result.as_ref().unwrap(), &8),
            other => panic!("unexpected completion: {other:?}"),
        }
    }

    // Batch reaping releases ownership so submitted buffer ids are reusable.
    file.submit_write_at(0, BufferId(1), b"ok").unwrap();
    assert_eq!(file.poll_completions(1).unwrap().len(), 1);
}

#[test]
fn os_env_sync_backend_poll_completions_batches() {
    let root = TempRoot::new("sync-batch");
    let mut env = OsEnv::new(root.0.clone()).unwrap();
    let mut file = env.open_file("batch.bin").unwrap();
    for i in 0..8u64 {
        file.submit_write_at(i * 4, BufferId(i + 1), b"data").unwrap();
    }
    let sync_token = file.submit_sync_all().unwrap();

    let batch1 = file.poll_completions(5).unwrap();
    assert_eq!(batch1.len(), 5);
    let batch2 = file.poll_completions(10).unwrap();
    assert_eq!(batch2.len(), 4);
    assert!(file.poll_completions(10).unwrap().is_empty());

    let mut tokens: Vec<u64> = batch1
        .iter()
        .chain(batch2.iter())
        .map(|done| done.token().0)
        .collect();
    tokens.sort_unstable();
    assert_eq!(tokens, (1..=9).collect::<Vec<_>>());
    assert!(batch1
        .iter()
        .chain(batch2.iter())
        .any(|done| done.token() == sync_token));

    assert_eq!(
        std::fs::read(root.0.join("batch.bin")).unwrap(),
        b"datadatadatadatadatadatadatadata"
    );

    // Buffer ids reaped by the batch are reusable.
    let token = file.submit_write_at(0, BufferId(1), b"re").unwrap();
    let done = file.poll_completions(1).unwrap().pop().unwrap();
    assert_eq!(done.token(), token);
}

#[cfg(target_os = "linux")]
#[test]
fn os_env_io_uring_poll_completions_batching_smoke() {
    use axion_hal::OsIoBackend;

    let root = TempRoot::new("uring-batch");
    let mut env = match OsEnv::new_with_backend(root.0.clone(), OsIoBackend::IoUring) {
        Ok(env) => env,
        Err(err) => {
            eprintln!("skipping io_uring batching smoke: {err}");
            return;
        }
    };
    let mut file = env.open_file("batch-uring.bin").unwrap();

    let count = 16u64;
    for i in 0..count {
        let payload = vec![i as u8; 8];
        file.submit_write_at(i * 8, BufferId(i + 1), &payload)
            .unwrap();
    }

    let mut collected = Vec::new();
    while (collected.len() as u64) < count {
        let remaining = (count - collected.len() as u64) as usize;
        let batch = file.poll_completions(4.min(remaining)).unwrap();
        assert!(
            !batch.is_empty(),
            "poll_completions made no progress with {} writes outstanding",
            count - collected.len() as u64
        );
        collected.extend(batch);
    }
    assert_eq!(collected.len(), count as usize);
    let mut tokens: Vec<u64> = collected.iter().map(|done| done.token().0).collect();
    tokens.sort_unstable();
    assert_eq!(tokens, (1..=count).collect::<Vec<_>>());
    for done in &collected {
        match done {
            IoCompletion::Write { result, .. } => assert_eq!(result.as_ref().unwrap(), &8),
            other => panic!("unexpected completion: {other:?}"),
        }
    }

    for i in 0..count {
        file.submit_read_at(i * 8, BufferId(100 + i), 8).unwrap();
    }
    let mut reads = Vec::new();
    while (reads.len() as u64) < count {
        let remaining = (count - reads.len() as u64) as usize;
        let batch = file.poll_completions(4.min(remaining)).unwrap();
        assert!(!batch.is_empty(), "poll_completions made no progress on reads");
        reads.extend(batch);
    }
    for done in reads {
        match done {
            IoCompletion::Read { offset, result, .. } => {
                let i = (offset / 8) as u8;
                assert_eq!(result.unwrap(), vec![i; 8]);
            }
            other => panic!("unexpected completion: {other:?}"),
        }
    }
}

#[cfg(target_os = "linux")]
#[test]
fn os_env_io_uring_fault_paths() {
    use axion_hal::OsIoBackend;

    let root = TempRoot::new("uring-faults");
    let faults = FaultInjector::new()
        .with(OsOp::Write, OsFault::NoSpace)
        .with(OsOp::Write, OsFault::Io)
        .with(OsOp::Write, OsFault::ShortWrite(2))
        .with(OsOp::Write, OsFault::Interrupted)
        .with(OsOp::Read, OsFault::ShortRead(2))
        .with(OsOp::Sync, OsFault::Interrupted);
    let mut env = match OsEnv::with_faults_and_backend(root.0.clone(), faults, OsIoBackend::IoUring)
    {
        Ok(env) => env,
        Err(err) => {
            eprintln!("skipping io_uring fault test: {err}");
            return;
        }
    };
    let mut file = env.open_file("faults.bin").unwrap();

    assert!(matches!(
        file.submit_write_at(0, BufferId(1), b"abcd"),
        Err(IoError::NoSpace)
    ));
    match file.submit_write_at(0, BufferId(1), b"abcd") {
        Err(IoError::Other(msg)) => assert!(msg.contains("injected EIO"), "{msg}"),
        other => panic!("expected injected EIO, got {other:?}"),
    }
    assert_eq!(file.len().unwrap(), 0);

    let token = file
        .submit_write_owned_at(0, BufferId(3), b"WXYZ".to_vec())
        .unwrap();
    let done = file.poll_completions(4).unwrap().pop().unwrap();
    assert_eq!(done.token(), token);
    match done {
        IoCompletion::Write {
            result, data, ..
        } => {
            assert_eq!(result.unwrap(), 2);
            assert_eq!(data, b"WXYZ");
        }
        other => panic!("unexpected completion: {other:?}"),
    }

    // EINTR on a ring submission is retried and the write lands.
    let token = file.submit_write_at(2, BufferId(2), b"ab").unwrap();
    let done = file.poll_completions(4).unwrap().pop().unwrap();
    assert_eq!(done.token(), token);
    match done {
        IoCompletion::Write { result, .. } => assert_eq!(result.unwrap(), 2),
        other => panic!("unexpected completion: {other:?}"),
    }
    assert_eq!(std::fs::read(root.0.join("faults.bin")).unwrap(), b"WXab");

    let token = file.submit_read_at(0, BufferId(4), 4).unwrap();
    let done = file.poll_completions(4).unwrap().pop().unwrap();
    assert_eq!(done.token(), token);
    match done {
        IoCompletion::Read { result, .. } => assert_eq!(result.unwrap(), b"WX"),
        other => panic!("unexpected completion: {other:?}"),
    }

    let token = file.submit_sync_all().unwrap();
    let done = file.poll_completions(4).unwrap().pop().unwrap();
    assert_eq!(done.token(), token);
    assert!(matches!(done, IoCompletion::Sync { result: Ok(()), .. }));
}
