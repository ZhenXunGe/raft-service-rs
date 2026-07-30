use std::path::Path;
use std::sync::Arc;

use openraft::Config;
use tokio::sync::RwLock;

use crate::application::ApplicationStateMachine;
use crate::error::RaftError;
use crate::raft::config::type_config::NodeId;
use crate::raft::config::type_config::Raft;
use crate::raft::network::grpc::GRPCNetwork;
use crate::raft::store::new_storage;

pub(crate) mod config;

mod network;
mod pb_impl;
mod state_machine;
mod store;

pub async fn new_raft<A>(
    node_id: NodeId<A::Config>,
    path: &Path,
) -> Result<(Arc<RwLock<A>>, Raft<A::Config>), RaftError<A::Config>>
where
    A: ApplicationStateMachine,
{
    let config = Arc::new(
        Config {
            heartbeat_interval: 500,
            election_timeout_min: 1500,
            election_timeout_max: 3000,
            ..Default::default()
        }
        .validate()?,
    );

    let network = GRPCNetwork;

    let (log_store, state_machine) = new_storage(path).await?;

    Ok((
        state_machine.state_machine.application_data.clone(),
        openraft::Raft::new(node_id, config, network, log_store, state_machine).await?,
    ))
}

#[cfg(test)]
mod tests {
    use openraft::testing::log::StoreBuilder;
    use openraft::testing::log::Suite;
    use serde::Deserialize;
    use serde::Serialize;
    use tempfile::TempDir;
    use thiserror::Error;
    use tonic::async_trait;

    use crate::application::ApplicationConfig;
    use crate::application::ApplicationStateMachine;
    use crate::raft::config::type_config::StorageError;
    use crate::raft::config::type_config::TypeConfig;
    use crate::raft::state_machine::store::StateMachineStore;
    use crate::raft::store::log::RocksLogStore;
    use crate::raft::store::new_storage;

    #[derive(Error, Debug)]
    enum Error {}

    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord)]
    struct MockApplication {}

    #[derive(Debug, derive_more::Display, Serialize, Deserialize)]
    struct Request {}

    #[derive(Debug, Serialize, Deserialize)]
    struct Response;

    #[derive(Clone, Default, Serialize, Deserialize)]
    struct Snapshot;

    impl ApplicationConfig for MockApplication {
        type Request = Request;
        type Response = Response;
        type Snapshot = Snapshot;
    }

    #[async_trait]
    impl ApplicationStateMachine for MockApplication {
        type Config = MockApplication;
        type Error = Error;

        fn export(&self) -> Result<Snapshot, Self::Error> {
            Ok(Snapshot)
        }

        fn import(_snapshot: Snapshot) -> Result<Self, Self::Error> {
            Ok(MockApplication::default())
        }

        async fn apply(&mut self, _request: Request) -> Result<Response, Self::Error> {
            Ok(Response)
        }
    }

    struct RocksStoreBuilder;

    impl
        StoreBuilder<
            TypeConfig<MockApplication>,
            RocksLogStore<TypeConfig<MockApplication>>,
            StateMachineStore<MockApplication>,
            (),
        > for RocksStoreBuilder
    {
        async fn build(
            &self,
        ) -> Result<
            (
                (),
                RocksLogStore<TypeConfig<MockApplication>>,
                StateMachineStore<MockApplication>,
            ),
            StorageError<MockApplication>,
        > {
            let tmp_dir = TempDir::new().map_err(|e| StorageError::read_logs(&e))?;

            let (log_store, state_machine) = new_storage(tmp_dir.path())
                .await
                .map_err(|e| StorageError::read_logs(&e))?;

            Ok(((), log_store, state_machine))
        }
    }

    #[tokio::test]
    async fn test_store_with_rocks() {
        Suite::test_all(RocksStoreBuilder).await.unwrap();
    }

    /// A higher-term vote must not report completion before append callbacks
    /// that were submitted earlier. OpenRaft tracks both operations in the same
    /// monotonic IO progress cursor.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_vote_waits_for_pending_append_callbacks() {
        use openraft::storage::IOFlushed;
        use openraft::storage::RaftLogStorage;
        use openraft::type_config::TypeConfigExt;

        use crate::pb::internal::Entry;
        use crate::pb::internal::LeaderId;
        use crate::pb::internal::Vote;

        const PENDING_APPENDS: usize = 16_384;

        let tmp_dir = TempDir::new().unwrap();
        let (mut log_store, _state_machine) = new_storage::<MockApplication, _>(tmp_dir.path())
            .await
            .unwrap();
        let mut completions = Vec::with_capacity(PENDING_APPENDS);

        for _ in 0..PENDING_APPENDS {
            let (completed, receiver) = TypeConfig::<MockApplication>::oneshot();
            log_store
                .append(Vec::<Entry>::new(), IOFlushed::signal(completed))
                .await
                .unwrap();
            completions.push(receiver);
        }

        tokio::time::timeout(
            std::time::Duration::from_secs(10),
            log_store.save_vote(&Vote {
                leader_id: Some(LeaderId {
                    term: 2,
                    node_id: 0,
                }),
                committed: false,
            }),
        )
        .await
        .expect("save_vote hung behind the flush barrier")
        .unwrap();

        for (index, mut receiver) in completions.into_iter().enumerate() {
            match receiver.try_recv() {
                Ok(Ok(())) => {}
                other => panic!(
                    "append callback {index} was not completed before save_vote returned: {other:?}"
                ),
            }
        }
    }

    /// Regression test for the match-server silent freeze: rapid successive
    /// writes from concurrent callers used to allow WAL-flush callbacks to
    /// complete out of order (detached spawn_blocking per append). openraft
    /// 0.10 collects completions through a last-write-wins watch channel, so
    /// an out-of-order completion could permanently swallow the flush ack of
    /// the highest log index — `committed` stalls and every subsequent
    /// `client_write` hangs forever with no error.
    ///
    /// With the FIFO flush worker, completion order == append order by
    /// construction, so this burst must always finish. A hang here (timeout
    /// panic) means the ordering guarantee broke again.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_concurrent_burst_writes_do_not_hang() {
        use std::collections::HashMap;
        use std::time::Duration;

        use crate::pb::common::Node;
        use crate::server::RaftServer;

        let tmp_dir = TempDir::new().unwrap();
        let server = RaftServer::<MockApplication>::new(0, tmp_dir.path())
            .await
            .unwrap();

        let ctl = server.control_client();
        ctl.initialize(HashMap::from([(
            0,
            Node {
                node_id: 0,
                rpc_addr: String::new(),
            },
        )]))
        .await
        .unwrap();

        let data = server.data_client();

        // Wait for the single node to elect itself leader.
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            match data.write(Request {}).await {
                Ok(_) => break,
                Err(_) if std::time::Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                Err(e) => panic!("leader never established: {e}"),
            }
        }

        // 4 concurrent writers × 250 writes: keeps multiple flushes in flight
        // continuously — the exact condition that used to lose a flush ack.
        let mut handles = Vec::new();
        for _ in 0..4 {
            let d = data.clone();
            handles.push(tokio::spawn(async move {
                for i in 0..250 {
                    tokio::time::timeout(Duration::from_secs(15), d.write(Request {}))
                        .await
                        .unwrap_or_else(|_| {
                            panic!("client_write hung at iteration {i} — flush ack lost")
                        })
                        .unwrap();
                }
            }));
        }
        for h in handles {
            h.await.unwrap();
        }
    }
}
