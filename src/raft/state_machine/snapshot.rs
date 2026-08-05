use std::io;
use std::sync::Arc;

use openraft::RaftSnapshotBuilder;
use rocksdb::ColumnFamily;
use rocksdb::DB;
use serde::Deserialize;
use serde::Serialize;

use crate::application::ApplicationConfig;
use crate::application::ApplicationStateMachine;
use crate::raft::config::type_config::LogId;
use crate::raft::config::type_config::Snapshot;
use crate::raft::config::type_config::SnapshotData;
use crate::raft::config::type_config::SnapshotMeta;
use crate::raft::config::type_config::StoredMembership;
use crate::raft::config::type_config::TypeConfig;
use crate::raft::store::STORE_COLUMN;

#[derive(Serialize, Deserialize, Debug, Clone)]
#[serde(bound = "")]
pub struct StoredSnapshot<C>
where
    C: ApplicationConfig,
{
    pub(crate) meta: SnapshotMeta<C>,
    pub(crate) data: SnapshotData<C>,
}

/// A snapshot builder holding a consistent, frozen point-in-time copy of the
/// state machine. Captured by [`StateMachineStore::get_snapshot_builder`] while
/// it holds exclusive `&mut self` access, ensuring `last_applied_log` and the
/// serialized application state are always in sync.
///
/// `build_snapshot` persists this pre-captured data to RocksDB without
/// touching the live state `Arc`, so concurrent `apply` calls on the original
/// store cannot cause the snapshot to record a `last_applied_log` that is ahead
/// of the serialized state — the root cause of the position-loss incident
/// (see `issues/incident-raft-snapshot-position-loss.md`).
pub struct FrozenSnapshotBuilder<A>
where
    A: ApplicationStateMachine,
{
    pub(crate) last_applied_log: Option<LogId<A::Config>>,
    pub(crate) last_membership: StoredMembership<A::Config>,
    /// Serialized application state captured at builder-creation time, or an
    /// error message if `export`/serialization failed.  The error is surfaced
    /// from `build_snapshot`.
    pub(crate) pre_exported: Result<SnapshotData<A::Config>, String>,
    pub(crate) snapshot_idx: u64,
    pub(crate) db: Arc<DB>,
}

impl<A> FrozenSnapshotBuilder<A>
where
    A: ApplicationStateMachine,
{
    fn store(&self) -> &ColumnFamily {
        self.db.cf_handle(STORE_COLUMN).unwrap()
    }
}

impl<A> RaftSnapshotBuilder<TypeConfig<A::Config>> for FrozenSnapshotBuilder<A>
where
    A: ApplicationStateMachine,
{
    async fn build_snapshot(&mut self) -> Result<Snapshot<A::Config>, io::Error> {
        let data = match &self.pre_exported {
            Ok(d) => d.clone(),
            Err(e) => return Err(io::Error::other(e.clone())),
        };

        let snapshot_id = if let Some(last) = self.last_applied_log {
            format!(
                "{}-{}-{}",
                last.committed_leader_id(),
                last.index(),
                self.snapshot_idx
            )
        } else {
            format!("--{}", self.snapshot_idx)
        };

        let meta = SnapshotMeta {
            last_log_id: self.last_applied_log,
            last_membership: self.last_membership.clone(),
            snapshot_id,
        };

        let snapshot = StoredSnapshot {
            meta: meta.clone(),
            data: data.clone(),
        };

        self.db
            .put_cf(
                self.store(),
                b"snapshot",
                serde_json::to_vec(&snapshot).unwrap().as_slice(),
            )
            .map_err(io::Error::other)?;
        self.db.flush_wal(true).map_err(io::Error::other)?;

        Ok(Snapshot {
            meta,
            snapshot: data,
        })
    }
}
