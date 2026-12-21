//! `axion-hal`: Hardware Abstraction Layer and Deterministic Simulation environment.

pub mod crc;
pub mod fs_env;
pub mod rng;
pub mod sim;
pub mod traits;

pub use crc::{crc32c, Crc32c};
pub use fs_env::{OsEnv, OsFile, OsIoBackend};
pub use rng::DeterministicRng;
pub use sim::{FaultConfig, NetworkFaultConfig, SimEnv, SimFile, SimNetwork, SimScheduler};
pub use traits::{
    AsyncStorageFile, BufferId, Environment, IoCompletion, IoError, IoResult, IoToken, Network,
    Scheduler, StorageFile, VirtualTimestamp,
};
