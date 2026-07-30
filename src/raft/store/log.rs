use std::error::Error;
use std::fmt::Debug;
use std::io;
use std::marker::PhantomData;
use std::ops::RangeBounds;
use std::sync::Arc;

use byteorder::BigEndian;
use byteorder::ReadBytesExt;
use byteorder::WriteBytesExt;
use openraft::LogState;
use openraft::OptionalSend;
use openraft::RaftLogReader;
use openraft::RaftTypeConfig;
use openraft::entry::RaftEntry;
use openraft::storage::IOFlushed;
use openraft::storage::RaftLogStorage;
use openraft::type_config::alias::EntryOf;
use openraft::type_config::alias::LogIdOf;
use openraft::type_config::alias::VoteOf;
use rocksdb::ColumnFamily;
use rocksdb::DB;
use rocksdb::Direction;
use tokio::task::spawn_blocking;

use crate::raft::store::LOGS_COLUMN;
use crate::raft::store::META_COLUMN;
use crate::raft::store::log::meta::StoreMeta;

#[derive(Clone)]
pub struct RocksLogStore<C>
where
    C: RaftTypeConfig,
{
    db: Arc<DB>,
    /// Shared handle to the dedicated WAL-flush worker. Cloned stores share
    /// one worker; when the LAST clone drops, the channel closes and the
    /// worker is joined — guaranteeing the thread (and its `Arc<DB>`) is gone
    /// before teardown proceeds (otherwise RocksDB's C++ destructors race
    /// process exit → SIGABRT "pthread lock: Invalid argument").
    worker: Arc<FlushWorkerHandle<C>>,
    _mark: PhantomData<C>,
}

/// Owns the flush worker thread. Dropping it closes the queue (worker drains
/// remaining callbacks, completing every one of them, then exits) and joins
/// the thread.
struct FlushWorkerHandle<C>
where
    C: RaftTypeConfig,
{
    /// Serializes every log-store write across cloned handles. Methods that
    /// complete synchronously also wait for a flush barrier before applying
    /// their write, so their OpenRaft completion cannot overtake an earlier
    /// append callback.
    write_order: tokio::sync::Mutex<()>,
    /// FIFO queue into the worker. `Option` so `Drop` can close the channel
    /// before joining.
    tx: Option<tokio::sync::mpsc::UnboundedSender<FlushRequest<C>>>,
    join: Option<std::thread::JoinHandle<()>>,
}

enum FlushRequest<C>
where
    C: RaftTypeConfig,
{
    Append(IOFlushed<C>),
    Barrier(tokio::sync::oneshot::Sender<Result<(), String>>),
}

impl<C> Drop for FlushWorkerHandle<C>
where
    C: RaftTypeConfig,
{
    fn drop(&mut self) {
        // Close the queue first so the worker drains and exits...
        self.tx.take();
        // ...then wait for it, so its Arc<DB> is released deterministically.
        if let Some(join) = self.join.take() {
            let _ = join.join();
        }
    }
}

/// Dedicated WAL-flush worker: drains queued append callbacks FIFO,
/// performs ONE `flush_wal` per drained batch (the WAL is global, so a single
/// flush covers every append that was enqueued before it — free group commit),
/// then completes callbacks and barriers in submission order.
///
/// WHY ORDERING MATTERS (match-server silent-freeze root cause): openraft 0.10
/// collects `io_completed` notifications through a WATCH channel (last write
/// wins) drained by a forwarder that only reads the LATEST value. If flush
/// callbacks complete out of order — which the previous per-append detached
/// `spawn_blocking` allowed under rapid successive writes — the completion for
/// the HIGHER log index can be overwritten by a lower one and is then lost
/// forever: `committed` never advances past it, and every `client_write` /
/// linearizable read hangs silently. `save_vote`, `truncate`, and `purge` wait
/// for a barrier on this same queue before applying their writes, so completion
/// order stays monotonic across every OpenRaft write operation.
///
/// A `flush_wal` error or panic is reported loudly and propagated to every
/// affected callback as an IO error (openraft treats that as Fatal — loud,
/// not a silent hang).
fn flush_worker<C>(db: Arc<DB>, mut rx: tokio::sync::mpsc::UnboundedReceiver<FlushRequest<C>>)
where
    C: RaftTypeConfig,
{
    while let Some(first) = rx.blocking_recv() {
        let mut batch = vec![first];
        while let Ok(more) = rx.try_recv() {
            batch.push(more);
        }

        let needs_flush = batch
            .iter()
            .any(|request| matches!(request, FlushRequest::Append(_)));
        let err_msg = if needs_flush {
            let flush_result =
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| db.flush_wal(true)));
            match &flush_result {
                Ok(Ok(())) => None,
                Ok(Err(e)) => Some(format!("flush_wal failed: {e}")),
                Err(_) => Some("flush_wal panicked".to_string()),
            }
        } else {
            None
        };

        if let Some(m) = &err_msg {
            tracing::error!(batch = batch.len(), "rocks WAL flush worker: {m}");
        }

        for request in batch {
            match request {
                FlushRequest::Append(callback) => match &err_msg {
                    None => callback.io_completed(Ok(())),
                    Some(m) => callback.io_completed(Err(io::Error::other(m.clone()))),
                },
                FlushRequest::Barrier(done) => {
                    let result = match &err_msg {
                        None => Ok(()),
                        Some(m) => Err(m.clone()),
                    };
                    let _ = done.send(result);
                }
            }
        }
    }
    tracing::debug!("rocks-wal-flush worker exiting (log store dropped)");
}

impl<C> RocksLogStore<C>
where
    C: RaftTypeConfig,
{
    pub fn new(db: Arc<DB>) -> Self {
        let (flush_tx, flush_rx) = tokio::sync::mpsc::unbounded_channel::<FlushRequest<C>>();
        let join = {
            let db = db.clone();
            std::thread::Builder::new()
                .name("rocks-wal-flush".to_string())
                .spawn(move || flush_worker::<C>(db, flush_rx))
                .expect("failed to spawn rocks-wal-flush thread")
        };
        Self {
            db,
            worker: Arc::new(FlushWorkerHandle {
                write_order: tokio::sync::Mutex::new(()),
                tx: Some(flush_tx),
                join: Some(join),
            }),
            _mark: PhantomData,
        }
    }

    async fn wait_for_prior_flushes(&self) -> Result<(), io::Error> {
        let (done, completed) = tokio::sync::oneshot::channel();
        self.worker
            .tx
            .as_ref()
            .ok_or_else(|| io::Error::other("rocks-wal-flush worker is shut down"))?
            .send(FlushRequest::Barrier(done))
            .map_err(|_| io::Error::other("rocks-wal-flush worker is gone"))?;

        completed
            .await
            .map_err(|_| io::Error::other("rocks-wal-flush barrier was dropped"))?
            .map_err(io::Error::other)
    }

    fn cf_meta(&self) -> &ColumnFamily {
        self.db.cf_handle(META_COLUMN).unwrap()
    }

    fn cf_logs(&self) -> &ColumnFamily {
        self.db.cf_handle(LOGS_COLUMN).unwrap()
    }

    fn get_meta<M>(&self) -> Result<Option<M::Value>, io::Error>
    where
        M: StoreMeta<C>,
    {
        let bytes = self
            .db
            .get_cf(self.cf_meta(), M::KEY)
            .map_err(|e| io::Error::other(e.to_string()))?;

        let Some(bytes) = bytes else {
            return Ok(None);
        };

        let t = serde_json::from_slice(&bytes)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;

        Ok(Some(t))
    }

    fn put_meta<M>(&self, value: &M::Value) -> Result<(), io::Error>
    where
        M: StoreMeta<C>,
    {
        let json_value =
            serde_json::to_vec(value).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;

        self.db
            .put_cf(self.cf_meta(), M::KEY, json_value)
            .map_err(|e| io::Error::other(e.to_string()))?;

        Ok(())
    }
}

impl<C> RaftLogReader<C> for RocksLogStore<C>
where
    C: RaftTypeConfig,
{
    async fn try_get_log_entries<RB>(&mut self, range: RB) -> Result<Vec<EntryOf<C>>, io::Error>
    where
        RB: RangeBounds<u64> + Clone + Debug + OptionalSend,
    {
        let start = match range.start_bound() {
            std::ops::Bound::Included(x) => id_to_bin(*x),
            std::ops::Bound::Excluded(x) => id_to_bin(*x + 1),
            std::ops::Bound::Unbounded => id_to_bin(0),
        };

        let mut res = Vec::new();

        let it = self.db.iterator_cf(
            self.cf_logs(),
            rocksdb::IteratorMode::From(&start, Direction::Forward),
        );
        for iter_res in it {
            let (id, val) = iter_res.map_err(read_logs_err)?;

            let id = bin_to_id(&id);
            if !range.contains(&id) {
                break;
            }

            let entry: EntryOf<C> = serde_json::from_slice(&val).map_err(read_logs_err)?;

            assert_eq!(id, entry.index());

            res.push(entry);
        }

        Ok(res)
    }

    async fn read_vote(&mut self) -> Result<Option<VoteOf<C>>, io::Error> {
        self.get_meta::<meta::Vote>()
    }
}

impl<C> RaftLogStorage<C> for RocksLogStore<C>
where
    C: RaftTypeConfig,
{
    type LogReader = Self;

    async fn get_log_state(&mut self) -> Result<LogState<C>, io::Error> {
        let last = self
            .db
            .iterator_cf(self.cf_logs(), rocksdb::IteratorMode::End)
            .next();

        let last_log_id = match last {
            None => None,
            Some(res) => {
                let (_log_index, entry_bytes) = res.map_err(read_logs_err)?;
                let ent =
                    serde_json::from_slice::<EntryOf<C>>(&entry_bytes).map_err(read_logs_err)?;
                Some(ent.log_id())
            }
        };

        let last_purged_log_id = self.get_meta::<meta::LastPurged>()?;

        let last_log_id = match last_log_id {
            None => last_purged_log_id.clone(),
            Some(x) => Some(x),
        };

        Ok(LogState {
            last_purged_log_id,
            last_log_id,
        })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &VoteOf<C>) -> Result<(), io::Error> {
        let _write_guard = self.worker.write_order.lock().await;
        self.wait_for_prior_flushes().await?;
        self.put_meta::<meta::Vote>(vote)?;

        let db = self.db.clone();
        spawn_blocking(move || db.flush_wal(true))
            .await
            .map_err(|e| io::Error::other(e.to_string()))?
            .map_err(|e| io::Error::other(e.to_string()))?;

        Ok(())
    }

    async fn append<I>(&mut self, entries: I, callback: IOFlushed<C>) -> Result<(), io::Error>
    where
        I: IntoIterator<Item = EntryOf<C>> + Send,
    {
        let _write_guard = self.worker.write_order.lock().await;
        for entry in entries {
            let id = id_to_bin(entry.index());
            self.db
                .put_cf(
                    self.cf_logs(),
                    id,
                    serde_json::to_vec(&entry)
                        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?,
                )
                .map_err(|e| io::Error::other(e.to_string()))?;
        }

        // Enqueue the completion callback to the dedicated FIFO flush worker.
        // openraft calls `append` sequentially (&mut self), so queue order ==
        // append order == completion order. NEVER complete these out of order
        // or from detached tasks — see `flush_worker` for the failure mode.
        self.worker
            .tx
            .as_ref()
            .ok_or_else(|| io::Error::other("rocks-wal-flush worker is shut down"))?
            .send(FlushRequest::Append(callback))
            .map_err(|_| io::Error::other("rocks-wal-flush worker is gone"))?;

        Ok(())
    }

    async fn truncate(&mut self, log_id: LogIdOf<C>) -> Result<(), io::Error> {
        let _write_guard = self.worker.write_order.lock().await;
        self.wait_for_prior_flushes().await?;
        let from = id_to_bin(log_id.index());
        let to = id_to_bin(u64::MAX);
        self.db
            .delete_range_cf(self.cf_logs(), &from, &to)
            .map_err(|e| io::Error::other(e.to_string()))?;

        Ok(())
    }

    async fn purge(&mut self, log_id: LogIdOf<C>) -> Result<(), io::Error> {
        tracing::debug!("delete_log: [0, {:?}]", log_id);

        let _write_guard = self.worker.write_order.lock().await;
        self.wait_for_prior_flushes().await?;
        self.put_meta::<meta::LastPurged>(&log_id)?;

        let from = id_to_bin(0);
        let to = id_to_bin(log_id.index() + 1);
        self.db
            .delete_range_cf(self.cf_logs(), &from, &to)
            .map_err(|e| io::Error::other(e.to_string()))?;

        Ok(())
    }
}

mod meta {
    use openraft::RaftTypeConfig;
    use openraft::type_config::alias::LogIdOf;
    use openraft::type_config::alias::VoteOf;
    use serde::Serialize;
    use serde::de::DeserializeOwned;

    pub trait StoreMeta<C>
    where
        C: RaftTypeConfig,
    {
        const KEY: &'static str;

        type Value: Serialize + DeserializeOwned;
    }

    pub struct LastPurged {}
    pub struct Vote {}

    impl<C> StoreMeta<C> for LastPurged
    where
        C: RaftTypeConfig,
    {
        const KEY: &'static str = "last_purged_log_id";
        type Value = LogIdOf<C>;
    }

    impl<C> StoreMeta<C> for Vote
    where
        C: RaftTypeConfig,
    {
        const KEY: &'static str = "vote";
        type Value = VoteOf<C>;
    }
}

fn id_to_bin(id: u64) -> Vec<u8> {
    let mut buf = Vec::with_capacity(8);
    buf.write_u64::<BigEndian>(id).unwrap();
    buf
}

fn bin_to_id(buf: &[u8]) -> u64 {
    (&buf[0..8]).read_u64::<BigEndian>().unwrap()
}

fn read_logs_err(e: impl Error + 'static) -> io::Error {
    io::Error::other(e.to_string())
}
