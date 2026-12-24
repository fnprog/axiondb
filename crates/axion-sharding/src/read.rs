//! Read-only follower/replica reads with read-index and lease staleness bounds.

use axion_consensus::Role;

use crate::cluster::ShardedCluster;

/// Consistency level for routed point reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadConsistency {
    /// Serve from the shard leader (linearizable leader read).
    Linearizable,
    /// Serve from a non-leader replica whose applied index is within
    /// `max_staleness_entries` of the leader read index and whose leader lease
    /// contact is within `max_staleness_ticks`.
    FollowerRead {
        max_staleness_entries: u64,
        max_staleness_ticks: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadReport {
    pub shard: usize,
    pub replica: usize,
    pub served_by_leader: bool,
    pub applied_index: u64,
    pub read_index: u64,
    pub lag_entries: u64,
    pub lease_age_ticks: u64,
    pub value: Option<Vec<u8>>,
}

impl ShardedCluster {
    /// Routed point read honoring the requested read consistency.
    pub fn get_routed_with_consistency(
        &mut self,
        key: &[u8],
        consistency: ReadConsistency,
    ) -> Result<ReadReport, String> {
        let shard = self.shard_for_key_current(key);
        let leader_replica = self
            .shard_leader_replica(shard)
            .ok_or_else(|| format!("shard {shard} has no leader"))?;
        let (read_index, leader_value) = {
            let leader = self
                .replica_node(shard, leader_replica)
                .ok_or_else(|| format!("shard {shard} leader unavailable"))?;
            (
                leader.last_applied(),
                leader.get(key).map_err(|err| err.to_string())?,
            )
        };

        match consistency {
            ReadConsistency::Linearizable => Ok(ReadReport {
                shard,
                replica: leader_replica,
                served_by_leader: true,
                applied_index: read_index,
                read_index,
                lag_entries: 0,
                lease_age_ticks: 0,
                value: leader_value,
            }),
            ReadConsistency::FollowerRead {
                max_staleness_entries,
                max_staleness_ticks,
            } => {
                let mut best: Option<(usize, u64, u64, u64)> = None; // (replica, applied, lag, lease_age)
                for replica in 0..self.replication_factor {
                    if replica == leader_replica {
                        continue;
                    }
                    let Some(node) = self.replica_node(shard, replica) else {
                        continue;
                    };
                    if node.raft().role() != Role::Follower {
                        continue;
                    }
                    let idx = shard * self.replication_factor + replica;
                    let contact = self.last_leader_contact[idx];
                    if contact == 0 {
                        continue;
                    }
                    let lease_age = self.tick.saturating_sub(contact);
                    if lease_age > max_staleness_ticks {
                        continue;
                    }
                    let applied = node.last_applied();
                    let lag = read_index.saturating_sub(applied);
                    if lag > max_staleness_entries {
                        continue;
                    }
                    let candidate = (replica, applied, lag, lease_age);
                    let better = match best {
                        None => true,
                        Some((best_replica, best_applied, best_lag, best_lease)) => {
                            (lag, lease_age, replica) < (best_lag, best_lease, best_replica)
                                || (lag == best_lag
                                    && lease_age == best_lease
                                    && applied > best_applied)
                        }
                    };
                    if better {
                        best = Some(candidate);
                    }
                }
                let Some((replica, applied, lag, lease_age)) = best else {
                    self.follower_reads_rejected += 1;
                    return Err(format!(
                        "no follower on shard {shard} within staleness bound (entries={max_staleness_entries}, ticks={max_staleness_ticks})"
                    ));
                };
                let value = {
                    let node = self
                        .replica_node(shard, replica)
                        .ok_or_else(|| format!("shard {shard} replica {replica} unavailable"))?;
                    node.get(key).map_err(|err| err.to_string())?
                };
                self.follower_reads_served += 1;
                Ok(ReadReport {
                    shard,
                    replica,
                    served_by_leader: false,
                    applied_index: applied,
                    read_index,
                    lag_entries: lag,
                    lease_age_ticks: lease_age,
                    value,
                })
            }
        }
    }

    /// Convenience wrapper for follower reads with entry and lease-tick staleness bounds.
    pub fn get_routed_follower(
        &mut self,
        key: &[u8],
        max_staleness_entries: u64,
        max_staleness_ticks: u64,
    ) -> Result<ReadReport, String> {
        self.get_routed_with_consistency(
            key,
            ReadConsistency::FollowerRead {
                max_staleness_entries,
                max_staleness_ticks,
            },
        )
    }
}
