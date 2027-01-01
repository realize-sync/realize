#![allow(refining_impl_trait)] // for capnp-rpc

use super::control_capnp::control::{
    self, CreateArenaParams, CreateArenaResults, DisconnectParams, DisconnectResults,
    GetAttrParams, GetAttrResults, KeepConnectedParams, KeepConnectedResults, ListAttrParams,
    ListAttrResults, ListPeersParams, ListPeersResults, RemoveArenaParams, RemoveArenaResults,
    SetAttrParams, SetAttrResults, TransferParams, TransferResults,
};
use super::control_capnp::transfer;
use crate::consensus::transfer::Transfer;
use crate::consensus::types::{TransferNotification, TransferState};
use crate::rpc::Household;
use crate::rpc::control::convert;
use crate::rpc::household::ConnectionStatus;
use capnp::capability::Promise;
use realize_storage::{JobId, JobInfo, PathId, Storage, StorageError};
use realize_types::Arena;
use std::cell::RefCell;
use std::collections::HashMap;
use std::ffi::OsStr;
use std::os::unix::ffi::OsStrExt;
use std::rc::Rc;
use std::sync::Arc;
use tokio::sync::broadcast;
use tokio::task::LocalSet;
use tokio_util::sync::{CancellationToken, DropGuard};

/// Tracks the latest non-idle [TransferState] of each job on the [LocalSet]
/// thread from [TransferNotification] broadcasts.
struct TransferStates {
    states: RefCell<HashMap<(Arena, JobId), TransferState>>,
    _guard: DropGuard,
}

impl TransferStates {
    /// Spawn a local task that updates job states from `rx`.
    ///
    /// The background task exits when all [Rc] references to the returned
    /// tracker are dropped or when `rx` is closed.
    fn spawn(local: &LocalSet, mut rx: broadcast::Receiver<TransferNotification>) -> Rc<Self> {
        let shutdown = CancellationToken::new();
        let tracker = Rc::new(Self {
            states: RefCell::new(HashMap::new()),
            _guard: shutdown.clone().drop_guard(),
        });
        let weak = Rc::downgrade(&tracker);

        local.spawn_local(async move {
            loop {
                let notif = tokio::select! {
                    _ = shutdown.cancelled() => break,
                    res = rx.recv() => match res {
                        Ok(notif) => notif,
                        Err(broadcast::error::RecvError::Lagged(skipped)) => {
                            log::debug!(
                                "Transfer notification receiver lagged by {skipped} messages"
                            );
                            continue;
                        }
                        Err(broadcast::error::RecvError::Closed) => break,
                    },
                };

                let Some(tracker) = weak.upgrade() else {
                    break;
                };
                tracker.apply(&notif);
            }
        });

        tracker
    }

    /// Apply a single [TransferNotification] to the state map.
    ///
    /// Jobs reaching [TransferState::Idle] are removed from the map since
    /// `Idle` is the default state.
    fn apply(&self, notif: &TransferNotification) {
        let key = notif.global_job_id();
        let mut states = self.states.borrow_mut();
        match notif {
            TransferNotification::Idle { .. } | TransferNotification::Stop { .. } => {
                states.remove(&key);
            }
            TransferNotification::Pending { .. } => {
                states.insert(key, TransferState::Pending);
            }
            TransferNotification::Start { .. }
            | TransferNotification::UpdateAction { .. }
            | TransferNotification::UpdateByteCount { .. } => {
                states.insert(key, TransferState::Running);
            }
        }
    }

    /// Return the tracked state for `(arena, job_id)`, defaulting to
    /// [TransferState::Idle].
    fn get(&self, arena: Arena, job_id: JobId) -> TransferState {
        self.states
            .borrow()
            .get(&(arena, job_id))
            .copied()
            .unwrap_or(TransferState::Idle)
    }
}

#[derive(Clone)]
pub(crate) struct ControlServer {
    storage: Arc<Storage>,
    household: Arc<Household>,
    transfer: Arc<Transfer>,
    transfer_states: Rc<TransferStates>,
}

impl ControlServer {
    pub(crate) fn new(
        local: &LocalSet,
        storage: &Arc<Storage>,
        household: &Arc<Household>,
        transfer: &Arc<Transfer>,
    ) -> ControlServer {
        let transfer_states = TransferStates::spawn(local, transfer.subscribe());
        Self {
            storage: Arc::clone(storage),
            household: Arc::clone(household),
            transfer: Arc::clone(transfer),
            transfer_states,
        }
    }

    pub(crate) fn into_client(self) -> control::Client {
        capnp_rpc::new_client(self)
    }
}

impl control::Server for ControlServer {
    fn transfer(
        self: Rc<Self>,
        _: TransferParams,
        mut results: TransferResults,
    ) -> Promise<(), capnp::Error> {
        let transfer = Arc::clone(&self.transfer);
        let storage = Arc::clone(&self.storage);
        let states = Rc::clone(&self.transfer_states);
        results
            .get()
            .set_transfer(capnp_rpc::new_client(TransferServer {
                transfer,
                storage,
                states,
            }));

        Promise::ok(())
    }

    fn list_peers(
        self: Rc<Self>,
        _: ListPeersParams,
        mut results: ListPeersResults,
    ) -> Promise<(), capnp::Error> {
        let household = Arc::clone(&self.household);
        Promise::from_future(async move {
            let connection_info = household
                .query_peers()
                .await
                .map_err(|e| capnp::Error::failed(e.to_string()))?;

            let mut peer_list = results.get().init_res(connection_info.len() as u32);
            for (i, (peer, info)) in connection_info.into_iter().enumerate() {
                let mut peer_info = peer_list.reborrow().get(i as u32);
                peer_info.set_peer(peer.as_str());
                peer_info.set_connected(matches!(info.connection, ConnectionStatus::Connected));
                peer_info.set_keep_connected(info.keep_connected);
            }

            Ok(())
        })
    }

    fn keep_connected(
        self: Rc<Self>,
        params: KeepConnectedParams,
        _: KeepConnectedResults,
    ) -> Promise<(), capnp::Error> {
        let household = Arc::clone(&self.household);
        Promise::from_future(async move {
            let peer_str = params.get()?.get_peer()?;
            let peer = convert::parse_peer(peer_str)?;

            household
                .keep_peer_connected(peer)
                .map_err(|e| capnp::Error::failed(e.to_string()))?;

            Ok(())
        })
    }

    fn disconnect(
        self: Rc<Self>,
        params: DisconnectParams,
        _: DisconnectResults,
    ) -> Promise<(), capnp::Error> {
        let household = Arc::clone(&self.household);
        Promise::from_future(async move {
            let peer_str = params.get()?.get_peer()?;
            let peer = convert::parse_peer(peer_str)?;

            household
                .disconnect_peer(peer)
                .map_err(|e| capnp::Error::failed(e.to_string()))?;

            Ok(())
        })
    }

    fn create_arena(
        self: Rc<Self>,
        params: CreateArenaParams,
        mut results: CreateArenaResults,
    ) -> Promise<(), capnp::Error> {
        let storage = Arc::clone(&self.storage);
        Promise::from_future(async move {
            let req = params.get()?.get_req()?;
            let arena = convert::parse_arena(req.get_arena()?)?;
            let dir = std::path::Path::new(&OsStr::from_bytes(req.get_dir()?)).to_path_buf();

            let result =
                tokio::task::spawn_local(async move { storage.create_arena(arena, &dir).await })
                    .await
                    .map_err(|e| capnp::Error::failed(e.to_string()))?;

            match result {
                Ok(()) => {
                    results.get().init_res().init_ok();
                }
                Err(StorageError::SanityCheckFailed(_, path, check)) => {
                    convert::fill_issue(
                        &path,
                        check,
                        results.get().init_res().init_err().init_issue(),
                    );
                }
                Err(err) => return Err(convert::storage_err(err)),
            }
            Ok(())
        })
    }

    fn remove_arena(
        self: Rc<Self>,
        params: RemoveArenaParams,
        mut results: RemoveArenaResults,
    ) -> Promise<(), capnp::Error> {
        let storage = Arc::clone(&self.storage);
        Promise::from_future(async move {
            let req = params.get()?.get_req()?;
            let arena = convert::parse_arena(req.get_arena()?)?;

            let paths = tokio::task::spawn_local(async move { storage.remove_arena(arena).await })
                .await
                .map_err(|e| capnp::Error::failed(e.to_string()))?
                .map_err(|e| capnp::Error::failed(e.to_string()))?;

            let mut res = results.get().init_res().init_ok();
            if let Some((dir, workdir)) = paths {
                res.set_dir(dir.as_os_str().as_bytes());
                res.set_workdir(workdir.as_os_str().as_bytes());
            }

            Ok(())
        })
    }

    fn list_attr(
        self: Rc<Self>,
        params: ListAttrParams,
        mut results: ListAttrResults,
    ) -> Promise<(), capnp::Error> {
        let storage = Arc::clone(&self.storage);
        Promise::from_future(async move {
            let req = params.get()?.get_req()?;
            let arena = convert::parse_arena(req.get_arena()?)?;
            let path = convert::parse_path(req.get_path()?)?;
            let res = results.get().init_res();
            match storage.cache().list_xattrs((arena, path)).await {
                Ok(attrs) => {
                    let res = res.init_ok();
                    let mut list = res.init_attrs(attrs.len() as u32);
                    for (i, attr) in attrs.into_iter().enumerate() {
                        if let Some(stripped) = attr.strip_prefix("realize.") {
                            list.set(i as u32, stripped);
                        } else {
                            list.set(i as u32, attr);
                        }
                    }
                }
                Err(e) => convert::fill_attr_error(e, res.init_err())?,
            }
            Ok(())
        })
    }

    fn get_attr(
        self: Rc<Self>,
        params: GetAttrParams,
        mut results: GetAttrResults,
    ) -> Promise<(), capnp::Error> {
        let storage = Arc::clone(&self.storage);
        Promise::from_future(async move {
            let req = params.get()?.get_req()?;
            let arena = convert::parse_arena(req.get_arena()?)?;
            let path = convert::parse_path(req.get_path()?)?;
            let attr = format!("realize.{}", req.get_attr()?.to_str()?);

            let res = results.get().init_res();
            match storage.cache().get_xattr((arena, path), &attr).await {
                Ok(v) => res.init_ok().set_value(&v),
                Err(e) => convert::fill_attr_error(e, res.init_err())?,
            }
            Ok(())
        })
    }

    fn set_attr(
        self: Rc<Self>,
        params: SetAttrParams,
        mut results: SetAttrResults,
    ) -> Promise<(), capnp::Error> {
        let storage = Arc::clone(&self.storage);
        Promise::from_future(async move {
            let req = params.get()?.get_req()?;
            let arena = convert::parse_arena(req.get_arena()?)?;
            let path = convert::parse_path(req.get_path()?)?;
            let attr = format!("realize.{}", req.get_attr()?.to_str()?);
            let value = req.get_value()?;

            let res = results.get().init_res();
            match storage
                .cache()
                .set_xattr((arena, path), &attr, value.to_str()?.into())
                .await
            {
                Ok(()) => {
                    res.init_ok();
                }
                Err(e) => convert::fill_attr_error(e, res.init_err())?,
            }

            Ok(())
        })
    }

    fn empty_trash(
        self: Rc<Self>,
        params: control::EmptyTrashParams,
        _: control::EmptyTrashResults,
    ) -> Promise<(), capnp::Error> {
        let storage = Arc::clone(&self.storage);
        Promise::from_future(async move {
            let params = params.get()?;
            let arena = if params.has_arena() {
                Some(convert::parse_arena(params.get_arena()?)?)
            } else {
                None
            };
            match storage.cache().empty_trash(arena).await {
                Ok(()) => Ok(()),
                Err(e) => Err(convert::storage_err(e)),
            }
        })
    }

    fn empty_cache(
        self: Rc<Self>,
        params: control::EmptyCacheParams,
        _: control::EmptyCacheResults,
    ) -> Promise<(), capnp::Error> {
        let storage = Arc::clone(&self.storage);
        Promise::from_future(async move {
            let params = params.get()?;
            let arena = if params.has_arena() {
                Some(convert::parse_arena(params.get_arena()?)?)
            } else {
                None
            };
            match storage.cache().empty_cache(arena).await {
                Ok(()) => Ok(()),
                Err(e) => Err(convert::storage_err(e)),
            }
        })
    }
}

#[derive(Clone)]
struct TransferServer {
    transfer: Arc<Transfer>,
    storage: Arc<Storage>,
    states: Rc<TransferStates>,
}

impl transfer::Server for TransferServer {
    fn start(
        self: Rc<Self>,
        _: transfer::StartParams,
        _: transfer::StartResults,
    ) -> Promise<(), capnp::Error> {
        self.transfer.set_enabled(true);
        Promise::ok(())
    }

    fn shutdown(
        self: Rc<Self>,
        _: transfer::ShutdownParams,
        _: transfer::ShutdownResults,
    ) -> Promise<(), capnp::Error> {
        self.transfer.set_enabled(false);
        Promise::ok(())
    }

    fn is_running(
        self: Rc<Self>,
        _: transfer::IsRunningParams,
        mut results: transfer::IsRunningResults,
    ) -> Promise<(), capnp::Error> {
        let enabled = self.transfer.is_enabled();

        results.get().set_running(enabled);
        Promise::ok(())
    }

    fn all_jobs(
        self: Rc<Self>,
        _: transfer::AllJobsParams,
        mut results: transfer::AllJobsResults,
    ) -> Promise<(), capnp::Error> {
        let storage = Arc::clone(&self.storage);
        let states = Rc::clone(&self.states);
        Promise::from_future(async move {
            let all_jobs = collect_all_jobs(&storage).await?;

            let mut job_list = results.get().init_jobs(all_jobs.len() as u32);
            for (i, job_info) in all_jobs.into_iter().enumerate() {
                let state = states.get(job_info.arena, job_info.jobid);
                convert::fill_job_info(&job_info, state, job_list.reborrow().get(i as u32));
            }

            Ok(())
        })
    }

    fn get_job(
        self: Rc<Self>,
        params: transfer::GetJobParams,
        mut results: transfer::GetJobResults,
    ) -> Promise<(), capnp::Error> {
        let storage = Arc::clone(&self.storage);
        let states = Rc::clone(&self.states);
        Promise::from_future(async move {
            let params = params.get()?;
            let arena = convert::parse_arena(params.get_arena()?)?;
            let pathid = PathId(params.get_pathid());

            if let Some(job_info) = storage
                .job_for_pathid(arena, pathid)
                .await
                .map_err(convert::storage_err)?
            {
                let state = states.get(job_info.arena, job_info.jobid);
                convert::fill_job_info(&job_info, state, results.get().init_job());
            }

            Ok(())
        })
    }

    fn reset_job(
        self: Rc<Self>,
        params: transfer::ResetJobParams,
        mut results: transfer::ResetJobResults,
    ) -> Promise<(), capnp::Error> {
        let storage = Arc::clone(&self.storage);
        Promise::from_future(async move {
            let params = params.get()?;
            let arena = convert::parse_arena(params.get_arena()?)?;
            let path = convert::parse_path(params.get_path()?)?;

            let found = storage
                .reset_job(arena, &path)
                .await
                .map_err(convert::storage_err)?;
            results.get().set_found(found);

            Ok(())
        })
    }

    fn cancel_job(
        self: Rc<Self>,
        params: transfer::CancelJobParams,
        mut results: transfer::CancelJobResults,
    ) -> Promise<(), capnp::Error> {
        let storage = Arc::clone(&self.storage);
        Promise::from_future(async move {
            let params = params.get()?;
            let arena = convert::parse_arena(params.get_arena()?)?;
            let path = convert::parse_path(params.get_path()?)?;

            let found = storage
                .cancel_job(arena, &path)
                .await
                .map_err(convert::storage_err)?;
            results.get().set_found(found);

            Ok(())
        })
    }

    fn subscribe(
        self: Rc<Self>,
        params: transfer::SubscribeParams,
        _: transfer::SubscribeResults,
    ) -> Promise<(), capnp::Error> {
        let rx = self.transfer.subscribe();
        Promise::from_future(async move {
            log::trace!("TransferServer::subscribe");
            let subscriber = params.get()?.get_subscriber()?;
            start_subscription(rx, subscriber).await
        })
    }
}

async fn collect_all_jobs(storage: &Storage) -> Result<Vec<JobInfo>, capnp::Error> {
    let mut all_jobs = Vec::new();
    for arena in storage.arenas() {
        match storage.all_jobs(arena).await {
            Ok(jobs) => all_jobs.extend(jobs),
            Err(StorageError::UnknownArena(_)) => continue,
            Err(err) => return Err(convert::storage_err(err)),
        }
    }
    Ok(all_jobs)
}

/// Forward notifications from rx to the subscriber in the background.
///
/// The spawned task remains as long as sending to the subscriber
/// succeeds and the channel hasn't been closed.
async fn start_subscription(
    mut rx: broadcast::Receiver<TransferNotification>,
    subscriber: transfer::subscriber::Client,
) -> Result<(), capnp::Error> {
    tokio::task::spawn_local(async move {
        use tokio::sync::broadcast::error::RecvError;

        loop {
            match rx.recv().await {
                Ok(notification) => {
                    log::trace!("TransferServer::subscribe SEND {notification:?}");
                    let mut request = subscriber.notify_request();
                    convert::fill_notification(&notification, request.get().init_notification());
                    if request.send().await.is_err() {
                        return;
                    }
                }
                Err(RecvError::Closed) => {
                    log::trace!("TransferServer::subscribe CLOSED");
                    return;
                }
                Err(RecvError::Lagged(_)) => {
                    log::trace!("TransferServer::subscribe RESET due to lag");

                    // Relieve pressure on the channel by dropping
                    // queued events. The client should query the
                    // current set of jobs to catch up.
                    rx = rx.resubscribe();
                    if subscriber.reset_request().send().await.is_err() {
                        return;
                    };
                }
            }
        }
    });

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::consensus::types::JobAction;
    use crate::rpc::control::control_capnp::transfer;
    use crate::rpc::control::control_capnp::transfer_notification;
    use crate::rpc::control::{client, control_capnp};
    use crate::rpc::testing::{self, HouseholdFixture};
    use crate::rpc::{PeerStatus, result_capnp};
    use assert_fs::TempDir;
    use assert_fs::prelude::PathChild;
    use realize_network::unixsocket;
    use realize_storage::{FileContent, Job, JobProcessor, JobStatus, Mark, Notification};
    use realize_types::{Hash, Path, Peer, UnixTime};
    use std::collections::BTreeSet;
    use std::path::PathBuf;
    use std::time::{Duration, Instant};
    use tokio::sync::mpsc;

    // Small subset of TransferNotification, to simplify parsing from
    // capnp, in TxTransferSubscriber.
    ///
    // The full capnp messages for notifications are tested in the
    // convert module.
    #[derive(Clone, PartialEq, Debug)]
    enum ReceivedNotification {
        Pending,
        Start,
        Stop,

        /// Other notification types that are not handled in this test
        Other,
    }

    #[derive(Clone, PartialEq, Debug)]
    enum TransferUpdates {
        Reset,
        Notify(ReceivedNotification),
    }

    /// Call TransferServer::subscribe and transform RPC method calls
    /// into [TransferUpdates] to the returned channel receiver.
    async fn subscribe_transfer(
        transfer: &transfer::Client,
    ) -> anyhow::Result<mpsc::Receiver<TransferUpdates>> {
        let (tx, rx) = mpsc::channel(32);
        let mut req = transfer.subscribe_request();
        req.get()
            .set_subscriber(TxTransferSubscriber::new(tx).as_client());
        req.send().promise.await?;
        Ok(rx)
    }

    /// Wait for the next [TransferUpdate] in the given receiver.
    async fn next_update(
        rx: &mut mpsc::Receiver<TransferUpdates>,
    ) -> anyhow::Result<TransferUpdates> {
        tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await?
            .ok_or_else(|| anyhow::anyhow!("subscriber channel closed unexpectedly"))
    }

    struct TxTransferSubscriber {
        tx: mpsc::Sender<TransferUpdates>,
    }

    impl TxTransferSubscriber {
        fn new(tx: mpsc::Sender<TransferUpdates>) -> Self {
            Self { tx }
        }

        fn as_client(self) -> transfer::subscriber::Client {
            capnp_rpc::new_client(self)
        }
    }

    impl transfer::subscriber::Server for TxTransferSubscriber {
        fn reset(
            self: Rc<Self>,
            _: transfer::subscriber::ResetParams,
        ) -> Promise<(), capnp::Error> {
            let tx = self.tx.clone();
            Promise::from_future(async move {
                log::trace!("TransferSubscriber RECV RESET");
                tx.send(TransferUpdates::Reset)
                    .await
                    .map_err(|_| capnp::Error::failed("channel closed".to_string()))?;

                Ok(())
            })
        }

        fn notify(
            self: Rc<Self>,
            params: transfer::subscriber::NotifyParams,
        ) -> Promise<(), capnp::Error> {
            let tx = self.tx.clone();
            Promise::from_future(async move {
                use transfer_notification::Which;

                let reader = params.get().and_then(|p| p.get_notification())?;
                let notif = match reader.which()? {
                    Which::Pending(_) => ReceivedNotification::Pending,
                    Which::Start(_) => ReceivedNotification::Start,
                    Which::Stop(_) => ReceivedNotification::Stop,
                    _ => ReceivedNotification::Other,
                };
                log::trace!("TransferSubscriber RECV {notif:?}");

                tx.send(TransferUpdates::Notify(notif))
                    .await
                    .map_err(|_| capnp::Error::failed("channel closed".to_string()))?;

                Ok(())
            })
        }
    }

    struct Fixture {
        inner: HouseholdFixture,
        tempdir: TempDir,
        shutdown: CancellationToken,
    }

    impl Fixture {
        async fn setup() -> anyhow::Result<Self> {
            let _ = env_logger::try_init();
            let household_fixture = HouseholdFixture::setup().await?;
            let tempdir = TempDir::new()?;
            let shutdown = CancellationToken::new();

            Ok(Self {
                inner: household_fixture,
                tempdir,
                shutdown,
            })
        }

        async fn bind_server(&self, local: &LocalSet, peer: Peer) -> anyhow::Result<PathBuf> {
            let storage = self.inner.storage(peer)?;
            let household = self.inner.household(local, peer)?;
            let transfer = self.inner.transfer(peer)?;
            let server = ControlServer::new(local, storage, &household, &transfer);

            let sockpath = self
                .tempdir
                .path()
                .join("realize/control.socket")
                .to_path_buf();
            unixsocket::bind(
                &local,
                &sockpath,
                0o077,
                move || server.clone().into_client().client,
                self.shutdown.clone(),
            )
            .await?;

            Ok(sockpath)
        }
    }

    #[tokio::test]
    async fn list_peers() -> anyhow::Result<()> {
        let mut fixture = Fixture::setup().await?;
        fixture
            .inner
            .with_two_peers()
            .await?
            .run(async |household_a, _| {
                let a = HouseholdFixture::a();
                let b = HouseholdFixture::b();
                let local = LocalSet::new();

                testing::connect(&household_a, b).await?;

                let sockpath = fixture.bind_server(&local, a).await?;

                local
                    .run_until(async move {
                        let control: control::Client = unixsocket::connect(&sockpath).await?;

                        // Initially, should have peers B and C (from fixture setup)
                        let list_peers_result = control.list_peers_request().send().promise.await?;
                        let peers = list_peers_result.get()?.get_res()?;
                        assert_eq!(peers.len(), 2);

                        // Find peer B in the list
                        let mut b_info = None;
                        for i in 0..peers.len() {
                            let peer_info = peers.get(i);
                            if peer_info.get_peer()? == b.as_str() {
                                b_info = Some(peer_info);
                                break;
                            }
                        }
                        let b_info = b_info.expect("Peer B should be in the list");

                        // Initially peer B should be connected (due to interconnected setup)
                        assert!(b_info.get_connected());
                        assert!(b_info.get_keep_connected());

                        // Disconnect from peer B
                        let mut status_a = household_a.peer_status();
                        household_a.disconnect_peer(b)?;
                        assert_eq!(
                            PeerStatus::Disconnected(b),
                            tokio::time::timeout(Duration::from_secs(3), status_a.recv())
                                .await
                                .unwrap()?
                        );

                        // Now list peers again
                        let list_peers_result = control.list_peers_request().send().promise.await?;
                        let peers = list_peers_result.get()?.get_res()?;

                        // Should still have 2 peers
                        assert_eq!(peers.len(), 2);

                        // Find peer B again and check it's now disconnected
                        let mut b_info = None;
                        for i in 0..peers.len() {
                            let peer_info = peers.get(i);
                            if peer_info.get_peer()? == b.as_str() {
                                b_info = Some(peer_info);
                                break;
                            }
                        }
                        let b_info = b_info.expect("Peer B should be in the list");
                        assert!(!b_info.get_connected());
                        assert!(!b_info.get_keep_connected());

                        // Reconnect to peer B
                        household_a.keep_peer_connected(b)?;
                        assert_eq!(
                            PeerStatus::Connected(b),
                            tokio::time::timeout(Duration::from_secs(3), status_a.recv())
                                .await
                                .unwrap()?
                        );

                        // List peers again
                        let list_peers_result = control.list_peers_request().send().promise.await?;
                        let peers = list_peers_result.get()?.get_res()?;

                        // Should still have 2 peers
                        assert_eq!(peers.len(), 2);

                        // Find peer B again and check it's now connected
                        let mut b_info = None;
                        for i in 0..peers.len() {
                            let peer_info = peers.get(i);
                            if peer_info.get_peer()? == b.as_str() {
                                b_info = Some(peer_info);
                                break;
                            }
                        }
                        let b_info = b_info.expect("Peer B should be in the list");
                        assert!(b_info.get_connected());
                        assert!(b_info.get_keep_connected());
                        Ok::<(), anyhow::Error>(())
                    })
                    .await?;

                Ok::<(), anyhow::Error>(())
            })
            .await?;

        Ok(())
    }

    #[tokio::test]
    async fn keep_connected() -> anyhow::Result<()> {
        let mut fixture = Fixture::setup().await?;
        fixture
            .inner
            .with_two_peers()
            .await?
            .run(async |household_a, _| {
                let a = HouseholdFixture::a();
                let b = HouseholdFixture::b();
                let local = LocalSet::new();

                testing::connect(&household_a, b).await?;

                let sockpath = fixture.bind_server(&local, a).await?;
                local
                    .run_until(async move {
                        let control: control::Client = unixsocket::connect(&sockpath).await?;

                        // Initially, should have peers B and C (from fixture setup)
                        let list_peers_result = control.list_peers_request().send().promise.await?;
                        let peers = list_peers_result.get()?.get_res()?;
                        assert_eq!(peers.len(), 2);

                        // Find peer B in the list
                        let mut b_info = None;
                        for i in 0..peers.len() {
                            let peer_info = peers.get(i);
                            if peer_info.get_peer()? == b.as_str() {
                                b_info = Some(peer_info);
                                break;
                            }
                        }
                        let b_info = b_info.expect("Peer B should be in the list");

                        // Initially peer B should be connected (due to interconnected setup)
                        assert!(b_info.get_connected());
                        assert!(b_info.get_keep_connected());

                        // Disconnect from peer B first
                        let mut status_a = household_a.peer_status();
                        household_a.disconnect_peer(b)?;
                        assert_eq!(
                            PeerStatus::Disconnected(b),
                            tokio::time::timeout(Duration::from_secs(3), status_a.recv())
                                .await
                                .unwrap()?
                        );

                        // Verify peer is now disconnected
                        let list_peers_result = control.list_peers_request().send().promise.await?;
                        let peers = list_peers_result.get()?.get_res()?;
                        assert_eq!(peers.len(), 2);

                        // Find peer B again and check it's now disconnected
                        let mut b_info = None;
                        for i in 0..peers.len() {
                            let peer_info = peers.get(i);
                            if peer_info.get_peer()? == b.as_str() {
                                b_info = Some(peer_info);
                                break;
                            }
                        }
                        let b_info = b_info.expect("Peer B should be in the list");
                        assert!(!b_info.get_connected());
                        assert!(!b_info.get_keep_connected());

                        // Use keep_connected RPC method
                        let mut request = control.keep_connected_request();
                        request.get().set_peer(b.as_str());
                        request.send().promise.await?;

                        // Wait a bit for connection to establish
                        assert_eq!(
                            PeerStatus::Connected(b),
                            tokio::time::timeout(Duration::from_secs(3), status_a.recv())
                                .await
                                .unwrap()?
                        );

                        // Verify peer is now connected
                        let list_peers_result = control.list_peers_request().send().promise.await?;
                        let peers = list_peers_result.get()?.get_res()?;
                        assert_eq!(peers.len(), 2);

                        // Find peer B again and check it's now connected
                        let mut b_info = None;
                        for i in 0..peers.len() {
                            let peer_info = peers.get(i);
                            if peer_info.get_peer()? == b.as_str() {
                                b_info = Some(peer_info);
                                break;
                            }
                        }
                        let b_info = b_info.expect("Peer B should be in the list");
                        assert!(b_info.get_connected());
                        assert!(b_info.get_keep_connected());
                        Ok::<(), anyhow::Error>(())
                    })
                    .await?;

                Ok::<(), anyhow::Error>(())
            })
            .await?;

        Ok(())
    }

    #[tokio::test]
    async fn disconnect() -> anyhow::Result<()> {
        let mut fixture = Fixture::setup().await?;
        fixture
            .inner
            .with_two_peers()
            .await?
            .run(async |household_a, _| {
                let a = HouseholdFixture::a();
                let b = HouseholdFixture::b();
                let local = LocalSet::new();

                testing::connect(&household_a, b).await?;

                let sockpath = fixture.bind_server(&local, a).await?;

                local
                    .run_until(async move {
                        let control: control::Client = unixsocket::connect(&sockpath).await?;

                        // Initially peer B should be connected (due to interconnected setup)
                        let list_peers_result = control.list_peers_request().send().promise.await?;
                        let peers = list_peers_result.get()?.get_res()?;
                        assert_eq!(peers.len(), 2);

                        // Find peer B and check it's connected
                        let mut b_info = None;
                        for i in 0..peers.len() {
                            let peer_info = peers.get(i);
                            if peer_info.get_peer()? == b.as_str() {
                                b_info = Some(peer_info);
                                break;
                            }
                        }
                        let b_info = b_info.expect("Peer B should be in the list");
                        assert!(b_info.get_connected());
                        assert!(b_info.get_keep_connected());

                        let mut status_a = household_a.peer_status();

                        // Use disconnect RPC method
                        let mut request = control.disconnect_request();
                        request.get().set_peer(b.as_str());
                        request.send().promise.await?;

                        assert_eq!(
                            PeerStatus::Disconnected(b),
                            tokio::time::timeout(Duration::from_secs(3), status_a.recv())
                                .await
                                .unwrap()?
                        );

                        // Verify peer is now disconnected
                        let list_peers_result = control.list_peers_request().send().promise.await?;
                        let peers = list_peers_result.get()?.get_res()?;
                        assert_eq!(peers.len(), 2);

                        // Find peer B again and check it's now disconnected
                        let mut b_info = None;
                        for i in 0..peers.len() {
                            let peer_info = peers.get(i);
                            if peer_info.get_peer()? == b.as_str() {
                                b_info = Some(peer_info);
                                break;
                            }
                        }
                        let b_info = b_info.expect("Peer B should be in the list");
                        assert!(!b_info.get_connected());
                        assert!(!b_info.get_keep_connected());

                        Ok::<(), anyhow::Error>(())
                    })
                    .await?;
                Ok::<(), anyhow::Error>(())
            })
            .await?;

        Ok(())
    }

    #[tokio::test]
    async fn create_arena() -> anyhow::Result<()> {
        let fixture = Fixture::setup().await?;
        let peer = HouseholdFixture::a();
        let local = LocalSet::new();
        let storage = fixture.inner.storage(peer)?;
        let sockpath = fixture.bind_server(&local, peer).await?;
        local
            .run_until(async move {
                let control: control::Client = unixsocket::connect(&sockpath).await?;

                let newarena = TempDir::new()?;
                let mut request = control.create_arena_request();
                let mut req = request.get().init_req();
                req.set_arena("newarena");
                req.set_dir(newarena.path().as_os_str().as_bytes());
                let result = request.send().promise.await?;
                assert!(matches!(
                    result.get()?.get_res()?.which()?,
                    result_capnp::result::Which::Ok(_)
                ));

                assert_unordered::assert_eq_unordered!(
                    BTreeSet::from([HouseholdFixture::test_arena(), Arena::from("newarena")]),
                    storage.arenas()
                );

                Ok::<(), anyhow::Error>(())
            })
            .await?;

        Ok(())
    }

    #[tokio::test]
    async fn create_arena_dir_not_found() -> anyhow::Result<()> {
        let fixture = Fixture::setup().await?;
        let peer = HouseholdFixture::a();
        let local = LocalSet::new();
        let storage = fixture.inner.storage(peer)?;
        let sockpath = fixture.bind_server(&local, peer).await?;
        local
            .run_until(async move {
                let control: control::Client = unixsocket::connect(&sockpath).await?;

                let tempdir = TempDir::new()?;
                let newarena = tempdir.child("doesnotexist");
                let mut request = control.create_arena_request();
                let mut req = request.get().init_req();
                req.set_arena("newarena");
                req.set_dir(newarena.path().as_os_str().as_bytes());
                let result = request.send().promise.await?;

                // T response mentions the appropriate error.
                match result.get()?.get_res()?.which()? {
                    result_capnp::result::Which::Ok(_) => panic!("Unexpected success response"),
                    result_capnp::result::Which::Err(err) => {
                        let err = err?;
                        let issue = err.get_issue()?;
                        assert_eq!(
                            control_capnp::sanity_check_issue::Check::Exists,
                            issue.get_check()?
                        );
                        assert_eq!(
                            newarena.path(),
                            std::path::Path::new(&OsStr::from_bytes(issue.get_path()?))
                        );
                    }
                }

                // No new arena was added.
                assert_eq!(
                    BTreeSet::from([HouseholdFixture::test_arena()]),
                    storage.arenas()
                );

                Ok::<(), anyhow::Error>(())
            })
            .await?;

        Ok(())
    }

    #[tokio::test]
    async fn remove_arena() -> anyhow::Result<()> {
        let fixture = Fixture::setup().await?;
        let peer = HouseholdFixture::a();
        let local = LocalSet::new();
        let datadir = fixture.inner.arena_root(peer).to_path_buf();
        let storage = fixture.inner.storage(peer)?;
        let sockpath = fixture.bind_server(&local, peer).await?;
        local
            .run_until(async move {
                let control: control::Client = unixsocket::connect(&sockpath).await?;

                let arena = HouseholdFixture::test_arena();
                let mut request = control.remove_arena_request();
                let mut req = request.get().init_req();
                req.set_arena(arena.as_str());
                let result = request.send().promise.await?;
                match result.get()?.get_res()?.which()? {
                    result_capnp::result::Which::Ok(res) => {
                        let res = res?;
                        assert_eq!(
                            datadir.as_path(),
                            std::path::Path::new(&OsStr::from_bytes(res.get_dir()?))
                        );
                        assert_eq!(
                            datadir.join(".realize"),
                            std::path::Path::new(&OsStr::from_bytes(res.get_workdir()?))
                        );
                    }
                    _ => panic!("Unexpected error from remove_arena"),
                };
                assert!(storage.arenas().is_empty());

                Ok::<(), anyhow::Error>(())
            })
            .await?;

        Ok(())
    }

    #[tokio::test]
    async fn list_attr() -> anyhow::Result<()> {
        let fixture = Fixture::setup().await?;
        let arena = HouseholdFixture::test_arena();
        let peer = HouseholdFixture::a();
        let local = LocalSet::new();
        let sockpath = fixture.bind_server(&local, peer).await?;

        local
            .run_until(async move {
                let control: control::Client = unixsocket::connect(&sockpath).await?;

                let mut request = control.list_attr_request();
                let mut req = request.get().init_req();
                req.set_arena(arena.as_str());
                req.set_path("");
                let result = request.send().promise.await?;

                let res = result.get()?.get_res()?;
                let attrs = match res.which()? {
                    result_capnp::result::Which::Ok(ok) => ok?.get_attrs()?,
                    result_capnp::result::Which::Err(e) => panic!("RPC failed: {:?}", e),
                };

                // We expect "quota.max" and "quota.leave" for root, stripped of "realize."
                let mut attr_vec: Vec<String> = Vec::new();
                for attr in attrs.iter() {
                    attr_vec.push(attr?.to_str()?.to_string());
                }
                attr_vec.sort();

                assert!(attr_vec.contains(&"quota.max".to_string()));
                assert!(attr_vec.contains(&"quota.leave".to_string()));

                Ok::<(), anyhow::Error>(())
            })
            .await?;

        Ok(())
    }

    #[tokio::test]
    async fn get_attr() -> anyhow::Result<()> {
        let fixture = Fixture::setup().await?;
        let arena = HouseholdFixture::test_arena();
        let peer = HouseholdFixture::a();
        let local = LocalSet::new();
        let storage = fixture.inner.storage(peer)?;
        let sockpath = fixture.bind_server(&local, peer).await?;

        local
            .run_until(async move {
                let control: control::Client = unixsocket::connect(&sockpath).await?;

                // Set a mark first
                storage.set_arena_mark(arena, Mark::Keep).await?;

                let mut request = control.get_attr_request();
                let mut req = request.get().init_req();
                req.set_arena(arena.as_str());
                req.set_path("");
                req.set_attr("mark");
                let result = request.send().promise.await?;

                let res = result.get()?.get_res()?;
                match res.which()? {
                    result_capnp::result::Which::Ok(ok) => {
                        assert_eq!("keep", ok?.get_value()?.to_str()?);
                    }
                    result_capnp::result::Which::Err(e) => panic!("RPC failed: {:?}", e),
                }

                Ok::<(), anyhow::Error>(())
            })
            .await?;

        Ok(())
    }

    #[tokio::test]
    async fn set_attr() -> anyhow::Result<()> {
        let fixture = Fixture::setup().await?;
        let arena = HouseholdFixture::test_arena();
        let peer = HouseholdFixture::a();
        let local = LocalSet::new();
        let storage = fixture.inner.storage(peer)?;
        let sockpath = fixture.bind_server(&local, peer).await?;

        local
            .run_until(async move {
                let control: control::Client = unixsocket::connect(&sockpath).await?;

                let mut request = control.set_attr_request();
                let mut req = request.get().init_req();
                req.set_arena(arena.as_str());
                req.set_path("");
                req.set_attr("mark");
                req.set_value("own");
                let result = request.send().promise.await?;

                let res = result.get()?.get_res()?;
                match res.which()? {
                    result_capnp::result::Which::Ok(_) => {}
                    result_capnp::result::Which::Err(e) => panic!("RPC failed: {:?}", e),
                }

                assert_eq!(Mark::Own, storage.get_arena_mark(arena).await?);

                Ok::<(), anyhow::Error>(())
            })
            .await?;

        Ok(())
    }

    #[tokio::test]
    async fn attr_errors() -> anyhow::Result<()> {
        let fixture = Fixture::setup().await?;
        let arena = HouseholdFixture::test_arena();
        let peer = HouseholdFixture::a();
        let local = LocalSet::new();
        let sockpath = fixture.bind_server(&local, peer).await?;

        local
            .run_until(async move {
                let control: control::Client = unixsocket::connect(&sockpath).await?;

                // Get unknown attribute
                let mut request = control.get_attr_request();
                let mut req = request.get().init_req();
                req.set_arena(arena.as_str());
                req.set_path("");
                req.set_attr("nonexistent");
                let result = request.send().promise.await?;

                let res = result.get()?.get_res()?;
                match res.which()? {
                    result_capnp::result::Which::Ok(_) => panic!("Expected error"),
                    result_capnp::result::Which::Err(e) => match e?.which()? {
                        control_capnp::attr_error::Which::NoSuchAttribute(_) => {}
                        _ => panic!("Wrong error type"),
                    },
                }

                // Set invalid value
                let mut request = control.set_attr_request();
                let mut req = request.get().init_req();
                req.set_arena(arena.as_str());
                req.set_path("");
                req.set_attr("mark");
                req.set_value("invalid_mark");
                let result = request.send().promise.await?;

                let res = result.get()?.get_res()?;
                match res.which()? {
                    result_capnp::result::Which::Ok(_) => panic!("Expected error"),
                    result_capnp::result::Which::Err(e) => match e?.which()? {
                        control_capnp::attr_error::Which::InvalidAttributeValue(_) => {}
                        _ => panic!("Wrong error type"),
                    },
                }

                Ok::<(), anyhow::Error>(())
            })
            .await?;

        Ok(())
    }

    #[tokio::test]
    async fn empty_trash_succeeds() -> anyhow::Result<()> {
        let fixture = Fixture::setup().await?;
        let arena = HouseholdFixture::test_arena();
        let peer = HouseholdFixture::a();
        let local = LocalSet::new();
        let sockpath = fixture.bind_server(&local, peer).await?;

        local
            .run_until(async move {
                let control: control::Client = unixsocket::connect(&sockpath).await?;
                let mut request = control.empty_trash_request();
                request.get().set_arena(arena.as_str());
                request.send().promise.await?;
                Ok::<(), anyhow::Error>(())
            })
            .await?;

        Ok(())
    }

    #[tokio::test]
    async fn empty_cache_succeeds() -> anyhow::Result<()> {
        let fixture = Fixture::setup().await?;
        let arena = HouseholdFixture::test_arena();
        let peer = HouseholdFixture::a();
        let local = LocalSet::new();
        let sockpath = fixture.bind_server(&local, peer).await?;

        local
            .run_until(async move {
                let control: control::Client = unixsocket::connect(&sockpath).await?;
                let mut request = control.empty_cache_request();
                request.get().set_arena(arena.as_str());
                request.send().promise.await?;
                Ok::<(), anyhow::Error>(())
            })
            .await?;

        Ok(())
    }

    #[tokio::test]
    async fn transfer_start_and_shutdown() -> anyhow::Result<()> {
        let fixture = Fixture::setup().await?;
        let peer = HouseholdFixture::a();
        let local = LocalSet::new();
        let sockpath = fixture.bind_server(&local, peer).await?;

        local
            .run_until(async move {
                let control = client::connect(&sockpath).await?;
                let transfer = client::get_transfer(&control).await?;

                transfer.start_request().send().promise.await?;

                assert!(fixture.inner.transfer(peer)?.is_enabled());

                let is_running_result = transfer.is_running_request().send().promise.await?;
                assert!(is_running_result.get()?.get_running());

                transfer.shutdown_request().send().promise.await?;
                assert!(!fixture.inner.transfer(peer)?.is_enabled());

                let is_running_result = transfer.is_running_request().send().promise.await?;
                assert!(!is_running_result.get()?.get_running());
                Ok::<(), anyhow::Error>(())
            })
            .await?;

        Ok(())
    }

    fn read_job_info(reader: control_capnp::job_info::Reader<'_>) -> anyhow::Result<JobInfo> {
        let arena = convert::parse_arena(reader.get_arena()?)?;
        let pathid = PathId(reader.get_pathid());
        let jobid = JobId(reader.get_id());
        let job_reader = reader.get_job()?;
        let path = convert::parse_path(job_reader.get_path()?)?;
        let hash = parse_hash(job_reader.get_hash()?)?;
        let failure_count = reader.get_failure_count();
        let backoff = reader.get_backoff();
        let backoff = if backoff == 0 {
            None
        } else {
            Some(UnixTime::from_secs(backoff))
        };

        let total_bytes = reader.get_total_bytes();
        let available_bytes = reader.get_available_bytes();

        Ok(JobInfo {
            arena,
            pathid,
            jobid,
            job: Job::Download(path, hash),
            failure_count,
            backoff,
            availability: if total_bytes > 0 {
                Some((available_bytes, total_bytes))
            } else {
                None
            },
        })
    }

    pub(crate) fn parse_hash(hash: &[u8]) -> Result<Hash, capnp::Error> {
        let hash: [u8; 32] = hash
            .try_into()
            .map_err(|_| capnp::Error::failed("invalid hash".to_string()))?;

        Ok(Hash(hash))
    }

    async fn read_all_jobs(transfer: &transfer::Client) -> anyhow::Result<Vec<JobInfo>> {
        let res = transfer.all_jobs_request().send().promise.await?;
        let jobs = res.get()?.get_jobs()?;
        let mut out = Vec::with_capacity(jobs.len() as usize);
        for i in 0..jobs.len() {
            out.push(read_job_info(jobs.get(i))?);
        }
        Ok(out)
    }

    #[tokio::test]
    async fn transfer_all_jobs_empty() -> anyhow::Result<()> {
        let fixture = Fixture::setup().await?;
        let peer = HouseholdFixture::a();
        let local = LocalSet::new();
        let sockpath = fixture.bind_server(&local, peer).await?;

        local
            .run_until(async move {
                let control = client::connect(&sockpath).await?;
                let transfer = client::get_transfer(&control).await?;

                let jobs = read_all_jobs(&transfer).await?;
                assert_eq!(jobs, vec![]);

                Ok::<(), anyhow::Error>(())
            })
            .await?;

        Ok(())
    }

    #[tokio::test]
    async fn transfer_all_jobs_multiple_arenas() -> anyhow::Result<()> {
        let fixture = Fixture::setup().await?;
        let arena1 = HouseholdFixture::test_arena();
        let arena2 = Arena::from("secondarena");
        let peer = HouseholdFixture::a();
        let local = LocalSet::new();
        let storage = fixture.inner.storage(peer)?;
        let sockpath = fixture.bind_server(&local, peer).await?;

        let arena2_dir = TempDir::new()?;
        storage.create_arena(arena2, arena2_dir.path()).await?;

        local
            .run_until(async move {
                let control = client::connect(&sockpath).await?;
                let transfer = client::get_transfer(&control).await?;

                // Keep transfer disabled so jobs stay pending in storage.
                transfer.shutdown_request().send().promise.await?;

                storage.set_arena_mark(arena1, Mark::Keep).await?;
                storage.set_arena_mark(arena2, Mark::Keep).await?;

                let path1 = Path::parse("foo")?;
                let hash1 = Hash([1; 32]);
                storage
                    .update(
                        Peer::from("other"),
                        Notification::Add {
                            arena: arena1,
                            index: 1,
                            path: path1.clone(),
                            mtime: UnixTime::from_secs(1234567890),
                            size: 100,
                            hash: hash1.clone(),
                        },
                    )
                    .await?;

                let path2 = Path::parse("dir/bar")?;
                let hash2 = Hash([2; 32]);
                storage
                    .update(
                        Peer::from("other"),
                        Notification::Add {
                            arena: arena2,
                            index: 1,
                            path: path2.clone(),
                            mtime: UnixTime::from_secs(1234567891),
                            size: 200,
                            hash: hash2.clone(),
                        },
                    )
                    .await?;

                let jobs = read_all_jobs(&transfer).await?;
                assert_eq!(jobs.len(), 2);

                let expected1 = storage.all_jobs(arena1).await?;
                let expected2 = storage.all_jobs(arena2).await?;
                assert_eq!(expected1.len(), 1);
                assert_eq!(expected2.len(), 1);
                assert_eq!(expected1[0].arena, arena1);
                assert_eq!(
                    expected1[0].job,
                    Job::Download(path1.clone(), hash1.clone())
                );
                assert_eq!(expected2[0].arena, arena2);
                assert_eq!(
                    expected2[0].job,
                    Job::Download(path2.clone(), hash2.clone())
                );

                assert_unordered::assert_eq_unordered!(
                    vec![expected1[0].clone(), expected2[0].clone()],
                    jobs
                );

                // Removing the file in arena1 cancels its job.
                storage
                    .update(
                        Peer::from("other"),
                        Notification::Remove {
                            arena: arena1,
                            index: 2,
                            path: path1,
                            old_hash: hash1,
                        },
                    )
                    .await?;

                let jobs = read_all_jobs(&transfer).await?;
                assert_eq!(jobs, vec![expected2[0].clone()]);

                Ok::<(), anyhow::Error>(())
            })
            .await?;

        Ok(())
    }

    #[tokio::test]
    async fn transfer_all_jobs_completes_download() -> anyhow::Result<()> {
        let mut fixture = Fixture::setup().await?;
        fixture
            .inner
            .with_two_peers()
            .await?
            .interconnected()
            .run(async |_, _| {
                let a = HouseholdFixture::a();
                let b = HouseholdFixture::b();
                let arena = HouseholdFixture::test_arena();
                let local = LocalSet::new();
                let sockpath = fixture.bind_server(&local, a).await?;

                local
                    .run_until(async move {
                        let control = client::connect(&sockpath).await?;
                        let transfer = client::get_transfer(&control).await?;

                        // Disable transfer on A so the download job remains queued.
                        transfer.shutdown_request().send().promise.await?;
                        fixture
                            .inner
                            .storage(a)?
                            .set_arena_mark(arena, Mark::Keep)
                            .await?;

                        let (path, hash) = fixture
                            .inner
                            .write_file_and_wait(b, a, "foo", "hello world")
                            .await?;

                        let jobs = read_all_jobs(&transfer).await?;
                        assert_eq!(jobs.len(), 1);
                        let job = &jobs[0];
                        assert_eq!(job.arena, arena);
                        assert_eq!(job.job, Job::Download(path, hash));
                        assert!(job.pathid.as_u64() > 0);
                        assert!(job.jobid.as_u64() > 0);

                        // get_job should return the same job.
                        let mut get_req = transfer.get_job_request();
                        get_req.get().set_arena(arena.as_str());
                        get_req.get().set_pathid(job.pathid.as_u64());
                        let get_res = get_req.send().promise.await?;
                        assert!(get_res.get()?.has_job());
                        assert_eq!(read_job_info(get_res.get()?.get_job()?)?, *job);

                        // Start transfer so the download completes and the job disappears.
                        transfer.start_request().send().promise.await?;

                        let deadline = Instant::now() + Duration::from_secs(5);
                        while !read_all_jobs(&transfer).await?.is_empty()
                            && Instant::now() < deadline
                        {
                            tokio::time::sleep(Duration::from_millis(50)).await;
                        }
                        assert_eq!(read_all_jobs(&transfer).await?, vec![]);

                        // get_job should now report no job for that pathid.
                        let mut get_req = transfer.get_job_request();
                        get_req.get().set_arena(arena.as_str());
                        get_req.get().set_pathid(job.pathid.as_u64());
                        let get_res = get_req.send().promise.await?;
                        assert!(!get_res.get()?.has_job());

                        Ok::<(), anyhow::Error>(())
                    })
                    .await?;

                Ok::<(), anyhow::Error>(())
            })
            .await?;

        Ok(())
    }

    #[tokio::test]
    async fn transfer_get_job() -> anyhow::Result<()> {
        let fixture = Fixture::setup().await?;
        let arena = HouseholdFixture::test_arena();
        let peer = HouseholdFixture::a();
        let local = LocalSet::new();
        let storage = fixture.inner.storage(peer)?;
        let sockpath = fixture.bind_server(&local, peer).await?;

        local
            .run_until(async move {
                let control = client::connect(&sockpath).await?;
                let transfer = client::get_transfer(&control).await?;

                transfer.shutdown_request().send().promise.await?;
                storage.set_arena_mark(arena, Mark::Keep).await?;

                let path1 = Path::parse("foo")?;
                let hash1 = Hash([1; 32]);
                let path2 = Path::parse("bar")?;
                let hash2 = Hash([2; 32]);
                for (index, (path, hash)) in [
                    (path1.clone(), hash1.clone()),
                    (path2.clone(), hash2.clone()),
                ]
                .into_iter()
                .enumerate()
                {
                    storage
                        .update(
                            Peer::from("other"),
                            Notification::Add {
                                arena,
                                index: (index + 1) as u64,
                                path,
                                mtime: UnixTime::from_secs(1234567890),
                                size: 100,
                                hash,
                            },
                        )
                        .await?;
                }

                let jobs = storage.all_jobs(arena).await?;
                assert_eq!(jobs.len(), 2);

                for expected in &jobs {
                    let mut req = transfer.get_job_request();
                    req.get().set_arena(arena.as_str());
                    req.get().set_pathid(expected.pathid.as_u64());
                    let res = req.send().promise.await?;
                    assert!(res.get()?.has_job());
                    assert_eq!(read_job_info(res.get()?.get_job()?)?, *expected);
                }

                // Invalid pathid
                let mut req = transfer.get_job_request();
                req.get().set_arena(arena.as_str());
                req.get().set_pathid(99999);
                let res = req.send().promise.await?;
                assert!(!res.get()?.has_job());

                // Unknown arena
                let mut req = transfer.get_job_request();
                req.get().set_arena("nonexistent");
                req.get().set_pathid(jobs[0].pathid.as_u64());
                let res = req.send().promise.await;
                assert!(res.is_err());

                Ok::<(), anyhow::Error>(())
            })
            .await?;

        Ok(())
    }

    fn parse_transfer_state(state: control_capnp::TransferState) -> TransferState {
        match state {
            control_capnp::TransferState::Idle => TransferState::Idle,
            control_capnp::TransferState::Pending => TransferState::Pending,
            control_capnp::TransferState::Running => TransferState::Running,
        }
    }

    fn read_job_info_with_state(
        reader: control_capnp::job_info::Reader<'_>,
    ) -> anyhow::Result<(JobInfo, TransferState)> {
        let info = read_job_info(reader)?;
        let state = parse_transfer_state(reader.get_state()?);
        Ok((info, state))
    }

    async fn read_all_jobs_with_state(
        transfer: &transfer::Client,
    ) -> anyhow::Result<Vec<(JobInfo, TransferState)>> {
        let res = transfer.all_jobs_request().send().promise.await?;
        let jobs = res.get()?.get_jobs()?;
        let mut out = Vec::with_capacity(jobs.len() as usize);
        for i in 0..jobs.len() {
            out.push(read_job_info_with_state(jobs.get(i))?);
        }
        Ok(out)
    }

    async fn read_get_job_with_state(
        transfer: &transfer::Client,
        arena: Arena,
        pathid: PathId,
    ) -> anyhow::Result<Option<(JobInfo, TransferState)>> {
        let mut req = transfer.get_job_request();
        req.get().set_arena(arena.as_str());
        req.get().set_pathid(pathid.as_u64());
        let res = req.send().promise.await?;
        if res.get()?.has_job() {
            Ok(Some(read_job_info_with_state(res.get()?.get_job()?)?))
        } else {
            Ok(None)
        }
    }

    #[tokio::test]
    async fn transfer_states_tracks_lifecycle() -> anyhow::Result<()> {
        let local = LocalSet::new();
        let (tx, rx) = broadcast::channel(16);
        let states = TransferStates::spawn(&local, rx);
        let arena1 = Arena::from("arena1");
        let arena2 = Arena::from("arena2");
        let job1 = JobId(1);
        let job2 = JobId(2);
        let path1 = PathId(10);
        let path2 = PathId(20);

        local
            .run_until(async move {
                assert_eq!(states.get(arena1, job1), TransferState::Idle);
                assert!(states.states.borrow().is_empty());

                // Pending
                tx.send(TransferNotification::Pending {
                    arena: arena1,
                    job_id: job1,
                    pathid: path1,
                })?;
                tx.send(TransferNotification::Pending {
                    arena: arena2,
                    job_id: job2,
                    pathid: path2,
                })?;
                tokio::task::yield_now().await;
                assert_eq!(states.get(arena1, job1), TransferState::Pending);
                assert_eq!(states.get(arena2, job2), TransferState::Pending);
                assert_eq!(states.states.borrow().len(), 2);

                // Start + progress updates keep job1 Running
                tx.send(TransferNotification::Start {
                    arena: arena1,
                    job_id: job1,
                    pathid: path1,
                })?;
                tokio::task::yield_now().await;
                assert_eq!(states.get(arena1, job1), TransferState::Running);

                tx.send(TransferNotification::UpdateAction {
                    arena: arena1,
                    job_id: job1,
                    pathid: path1,
                    action: JobAction::Download,
                })?;
                tx.send(TransferNotification::UpdateByteCount {
                    arena: arena1,
                    job_id: job1,
                    pathid: path1,
                    current_bytes: 50,
                    total_bytes: 100,
                })?;
                tokio::task::yield_now().await;
                assert_eq!(states.get(arena1, job1), TransferState::Running);

                // Stop
                tx.send(TransferNotification::Stop {
                    arena: arena1,
                    job_id: job1,
                    pathid: path1,
                    status: JobStatus::Failed,
                })?;
                tokio::task::yield_now().await;
                assert_eq!(states.get(arena1, job1), TransferState::Idle);
                assert_eq!(states.get(arena2, job2), TransferState::Pending);

                // Retry: Stopped -> Pending
                tx.send(TransferNotification::Pending {
                    arena: arena1,
                    job_id: job1,
                    pathid: path1,
                })?;
                tokio::task::yield_now().await;
                assert_eq!(states.get(arena1, job1), TransferState::Pending);

                // Idle removes entries from map
                tx.send(TransferNotification::Idle {
                    arena: arena1,
                    job_id: job1,
                    pathid: path1,
                })?;
                tokio::task::yield_now().await;
                assert_eq!(states.get(arena1, job1), TransferState::Idle);
                assert_eq!(states.states.borrow().len(), 1);
                assert!(!states.states.borrow().contains_key(&(arena1, job1)));

                tx.send(TransferNotification::Idle {
                    arena: arena2,
                    job_id: job2,
                    pathid: path2,
                })?;
                tokio::task::yield_now().await;
                assert_eq!(states.get(arena2, job2), TransferState::Idle);
                assert!(states.states.borrow().is_empty());

                // Dropping states cancels the background task.
                drop(states);
                Ok::<(), anyhow::Error>(())
            })
            .await?;

        // Background task should exit promptly once TransferStates is dropped.
        tokio::time::timeout(Duration::from_secs(1), local).await?;

        Ok(())
    }

    #[tokio::test]
    async fn transfer_states_recovers_after_lag() -> anyhow::Result<()> {
        let local = LocalSet::new();
        let (tx, rx) = broadcast::channel(2);
        let states = TransferStates::spawn(&local, rx);
        let arena = Arena::from("arena1");

        // Overflow the channel before the local task runs.
        for i in 1..=5 {
            tx.send(TransferNotification::Pending {
                arena,
                job_id: JobId(i),
                pathid: PathId(i),
            })?;
        }

        local
            .run_until(async move {
                tokio::task::yield_now().await;

                tx.send(TransferNotification::Start {
                    arena,
                    job_id: JobId(5),
                    pathid: PathId(5),
                })?;
                tokio::task::yield_now().await;

                assert_eq!(states.get(arena, JobId(5)), TransferState::Running);

                Ok::<(), anyhow::Error>(())
            })
            .await?;

        Ok(())
    }

    #[tokio::test]
    async fn transfer_server_reports_states_from_notifications() -> anyhow::Result<()> {
        let fixture = Fixture::setup().await?;
        let arena1 = HouseholdFixture::test_arena();
        let arena2 = Arena::from("secondarena");
        let peer = HouseholdFixture::a();
        let local = LocalSet::new();
        let storage = fixture.inner.storage(peer)?;
        let _household = fixture.inner.household(&local, peer)?;
        let transfer_obj = fixture.inner.transfer(peer)?;
        transfer_obj.set_enabled(false);

        let arena2_dir = TempDir::new()?;
        storage.create_arena(arena2, arena2_dir.path()).await?;
        storage.set_arena_mark(arena1, Mark::Keep).await?;
        storage.set_arena_mark(arena2, Mark::Keep).await?;

        storage
            .update(
                Peer::from("other"),
                Notification::Add {
                    arena: arena1,
                    index: 1,
                    path: Path::parse("foo")?,
                    mtime: UnixTime::from_secs(1234567890),
                    size: 100,
                    hash: Hash([1; 32]),
                },
            )
            .await?;
        storage
            .update(
                Peer::from("other"),
                Notification::Add {
                    arena: arena2,
                    index: 1,
                    path: Path::parse("bar")?,
                    mtime: UnixTime::from_secs(1234567891),
                    size: 200,
                    hash: Hash([2; 32]),
                },
            )
            .await?;

        let job1 = storage.all_jobs(arena1).await?.remove(0);
        let job2 = storage.all_jobs(arena2).await?.remove(0);

        let (tx, rx) = broadcast::channel(16);
        let states = TransferStates::spawn(&local, rx);
        let transfer_client: transfer::Client = capnp_rpc::new_client(TransferServer {
            transfer: Arc::clone(&transfer_obj),
            storage: Arc::clone(storage),
            states: Rc::clone(&states),
        });

        local
            .run_until(async move {
                // Default state is Idle before any notification arrives.
                let jobs = read_all_jobs_with_state(&transfer_client).await?;
                assert_unordered::assert_eq_unordered!(
                    vec![
                        (job1.clone(), TransferState::Idle),
                        (job2.clone(), TransferState::Idle),
                    ],
                    jobs
                );
                assert_eq!(
                    read_get_job_with_state(&transfer_client, arena1, job1.pathid).await?,
                    Some((job1.clone(), TransferState::Idle))
                );

                // Pending on job1 only.
                tx.send(TransferNotification::Pending {
                    arena: job1.arena,
                    job_id: job1.jobid,
                    pathid: job1.pathid,
                })?;
                tokio::task::yield_now().await;

                let jobs = read_all_jobs_with_state(&transfer_client).await?;
                assert_unordered::assert_eq_unordered!(
                    vec![
                        (job1.clone(), TransferState::Pending),
                        (job2.clone(), TransferState::Idle),
                    ],
                    jobs
                );
                assert_eq!(
                    read_get_job_with_state(&transfer_client, arena1, job1.pathid).await?,
                    Some((job1.clone(), TransferState::Pending))
                );

                // Start job1 (Running) and Pending job2.
                tx.send(TransferNotification::Start {
                    arena: job1.arena,
                    job_id: job1.jobid,
                    pathid: job1.pathid,
                })?;
                tx.send(TransferNotification::Pending {
                    arena: job2.arena,
                    job_id: job2.jobid,
                    pathid: job2.pathid,
                })?;
                tokio::task::yield_now().await;

                let jobs = read_all_jobs_with_state(&transfer_client).await?;
                assert_unordered::assert_eq_unordered!(
                    vec![
                        (job1.clone(), TransferState::Running),
                        (job2.clone(), TransferState::Pending),
                    ],
                    jobs
                );
                assert_eq!(
                    read_get_job_with_state(&transfer_client, arena1, job1.pathid).await?,
                    Some((job1.clone(), TransferState::Running))
                );
                assert_eq!(
                    read_get_job_with_state(&transfer_client, arena2, job2.pathid).await?,
                    Some((job2.clone(), TransferState::Pending))
                );

                // Stop job1 (Stopped) and Idle job2 (removed from map, defaults to Idle).
                tx.send(TransferNotification::Stop {
                    arena: job1.arena,
                    job_id: job1.jobid,
                    pathid: job1.pathid,
                    status: JobStatus::Failed,
                })?;
                tx.send(TransferNotification::Idle {
                    arena: job2.arena,
                    job_id: job2.jobid,
                    pathid: job2.pathid,
                })?;
                tokio::task::yield_now().await;

                let jobs = read_all_jobs_with_state(&transfer_client).await?;
                assert_unordered::assert_eq_unordered!(
                    vec![
                        (job1.clone(), TransferState::Idle),
                        (job2.clone(), TransferState::Idle),
                    ],
                    jobs
                );
                assert_eq!(
                    read_get_job_with_state(&transfer_client, arena1, job1.pathid).await?,
                    Some((job1.clone(), TransferState::Idle))
                );
                assert_eq!(
                    read_get_job_with_state(&transfer_client, arena2, job2.pathid).await?,
                    Some((job2.clone(), TransferState::Idle))
                );
                assert!(states.states.borrow().is_empty());

                Ok::<(), anyhow::Error>(())
            })
            .await?;

        Ok(())
    }

    #[tokio::test]
    async fn transfer_real_notifications_update_job_state() -> anyhow::Result<()> {
        let fixture = Fixture::setup().await?;
        let arena = HouseholdFixture::test_arena();
        let peer = HouseholdFixture::a();
        let local = LocalSet::new();
        let storage = fixture.inner.storage(peer)?;
        let sockpath = fixture.bind_server(&local, peer).await?;

        local
            .run_until(async move {
                let control = client::connect(&sockpath).await?;
                let transfer = client::get_transfer(&control).await?;

                // Keep transfer disabled so the picked-up job stays Pending.
                transfer.shutdown_request().send().promise.await?;
                storage.set_arena_mark(arena, Mark::Keep).await?;

                let path = Path::parse("foo")?;
                let hash = Hash([1; 32]);
                storage
                    .update(
                        Peer::from("other"),
                        Notification::Add {
                            arena,
                            index: 1,
                            path: path.clone(),
                            mtime: UnixTime::from_secs(1234567890),
                            size: 100,
                            hash: hash.clone(),
                        },
                    )
                    .await?;

                // Wait for Transfer to pick up the job and broadcast Pending.
                let deadline = Instant::now() + Duration::from_secs(5);
                let job = loop {
                    let jobs = read_all_jobs_with_state(&transfer).await?;
                    if let [(job, TransferState::Pending)] = jobs.as_slice() {
                        break job.clone();
                    }
                    anyhow::ensure!(
                        Instant::now() < deadline,
                        "timed out waiting for job to become Pending; got {jobs:?}"
                    );
                    tokio::time::sleep(Duration::from_millis(20)).await;
                };

                assert_eq!(job.arena, arena);
                assert_eq!(job.job, Job::Download(path.clone(), hash.clone()));
                assert_eq!(
                    read_get_job_with_state(&transfer, arena, job.pathid).await?,
                    Some((job.clone(), TransferState::Pending))
                );

                // Removing the file cancels the job.
                storage
                    .update(
                        Peer::from("other"),
                        Notification::Remove {
                            arena,
                            index: 2,
                            path,
                            old_hash: hash,
                        },
                    )
                    .await?;

                let jobs = read_all_jobs_with_state(&transfer).await?;
                assert_eq!(jobs, vec![]);
                assert_eq!(
                    read_get_job_with_state(&transfer, arena, job.pathid).await?,
                    None
                );

                Ok::<(), anyhow::Error>(())
            })
            .await?;

        Ok(())
    }

    #[test]
    fn fill_job_info_populates_failure_count_and_backoff() -> anyhow::Result<()> {
        let cases = [
            (
                JobInfo {
                    arena: Arena::from("arena1"),
                    pathid: PathId(10),
                    jobid: JobId(1),
                    job: Job::Download(Path::parse("fresh")?, Hash([1; 32])),
                    failure_count: 0,
                    backoff: None,
                    availability: Some((0, 100)),
                },
                TransferState::Pending,
            ),
            (
                JobInfo {
                    arena: Arena::from("arena1"),
                    pathid: PathId(11),
                    jobid: JobId(2),
                    job: Job::Download(Path::parse("retrying")?, Hash([2; 32])),
                    failure_count: 3,
                    backoff: Some(UnixTime::from_secs(1700000000)),
                    availability: Some((512, 2048)),
                },
                TransferState::Idle,
            ),
            (
                JobInfo {
                    arena: Arena::from("arena2"),
                    pathid: PathId(12),
                    jobid: JobId(3),
                    job: Job::Download(Path::parse("abandoned")?, Hash([3; 32])),
                    failure_count: 5,
                    backoff: None,
                    availability: Some((4096, 4096)),
                },
                TransferState::Idle,
            ),
        ];

        for (expected_info, expected_state) in cases {
            let mut message = capnp::message::Builder::new_default();
            convert::fill_job_info(
                &expected_info,
                expected_state,
                message.init_root::<control_capnp::job_info::Builder>(),
            );
            let reader = message.get_root_as_reader::<control_capnp::job_info::Reader>()?;
            assert_eq!(
                read_job_info_with_state(reader)?,
                (expected_info, expected_state)
            );
        }

        Ok(())
    }

    struct FailingJobProcessor;

    impl JobProcessor for FailingJobProcessor {
        async fn process(
            &self,
            _arena: Arena,
            _job_id: JobId,
            _pathid: PathId,
            _job: Job,
        ) -> Result<JobStatus, anyhow::Error> {
            Ok(JobStatus::Failed)
        }
    }

    #[tokio::test]
    async fn transfer_reports_failed_job_failure_count_and_backoff() -> anyhow::Result<()> {
        let fixture = Fixture::setup().await?;
        let arena = HouseholdFixture::test_arena();
        let peer = HouseholdFixture::a();
        let local = LocalSet::new();
        let storage = fixture.inner.storage(peer)?;
        let sockpath = fixture.bind_server(&local, peer).await?;

        // Replace the Transfer job processor with one that always fails so the
        // storage engine records a failure count and retry backoff.
        let _guard = storage.set_job_processor(&Arc::new(FailingJobProcessor))?;

        storage.set_arena_mark(arena, Mark::Keep).await?;
        let path = Path::parse("failing")?;
        let hash = Hash([9; 32]);
        storage
            .update(
                Peer::from("other"),
                Notification::Add {
                    arena,
                    index: 1,
                    path: path.clone(),
                    mtime: UnixTime::from_secs(1234567890),
                    size: 100,
                    hash: hash.clone(),
                },
            )
            .await?;

        local
            .run_until(async move {
                let control = client::connect(&sockpath).await?;
                let transfer = client::get_transfer(&control).await?;

                let deadline = Instant::now() + Duration::from_secs(5);
                let job = loop {
                    let jobs = read_all_jobs(&transfer).await?;
                    if let [job] = jobs.as_slice()
                        && job.failure_count >= 1
                        && job.backoff.is_some()
                    {
                        break job.clone();
                    }
                    anyhow::ensure!(
                        Instant::now() < deadline,
                        "timed out waiting for failed job with backoff; got {jobs:?}"
                    );
                    tokio::time::sleep(Duration::from_millis(20)).await;
                };

                assert_eq!(job.arena, arena);
                assert_eq!(job.job, Job::Download(path, hash));
                assert!(job.failure_count >= 1);
                assert!(job.backoff.is_some());

                let stored = storage.job_for_pathid(arena, job.pathid).await?;
                assert_eq!(stored, Some(job.clone()));

                let mut req = transfer.get_job_request();
                req.get().set_arena(arena.as_str());
                req.get().set_pathid(job.pathid.as_u64());
                let res = req.send().promise.await?;
                assert!(res.get()?.has_job());
                assert_eq!(read_job_info(res.get()?.get_job()?)?, job);

                Ok::<(), anyhow::Error>(())
            })
            .await?;

        Ok(())
    }

    #[tokio::test]
    async fn transfer_reports_job_total_and_available_bytes() -> anyhow::Result<()> {
        let fixture = Fixture::setup().await?;
        let arena = HouseholdFixture::test_arena();
        let peer = HouseholdFixture::a();
        let local = LocalSet::new();
        let storage = fixture.inner.storage(peer)?;
        let sockpath = fixture.bind_server(&local, peer).await?;

        local
            .run_until(async move {
                let control = client::connect(&sockpath).await?;
                let transfer = client::get_transfer(&control).await?;

                // Keep transfer disabled so the job stays queued while we inspect it.
                transfer.shutdown_request().send().promise.await?;
                storage.set_arena_mark(arena, Mark::Keep).await?;

                let path = Path::parse("partial.bin")?;
                let hash = Hash([7; 32]);
                storage
                    .update(
                        Peer::from("other"),
                        Notification::Add {
                            arena,
                            index: 1,
                            path: path.clone(),
                            mtime: UnixTime::from_secs(1234567890),
                            size: 100,
                            hash: hash.clone(),
                        },
                    )
                    .await?;

                // Before a blob is created, total_bytes comes from the cache entry.
                let jobs = read_all_jobs(&transfer).await?;
                assert_eq!(jobs.len(), 1);
                let job = &jobs[0];
                assert_eq!(job.availability, Some((0, 100)));

                // Create the blob and write partial data.
                let FileContent::Remote(mut blob) =
                    storage.cache().file_content((arena, &path)).await?
                else {
                    anyhow::bail!("expected remote blob");
                };
                blob.update(0, &[1u8; 15]).await?;
                blob.update(40, &[2u8; 10]).await?;
                blob.update_db().await?;

                let jobs = read_all_jobs(&transfer).await?;
                assert_eq!(jobs.len(), 1);
                assert_eq!(jobs[0].availability, Some((25, 100)));

                let mut req = transfer.get_job_request();
                req.get().set_arena(arena.as_str());
                req.get().set_pathid(jobs[0].pathid.as_u64());
                let res = req.send().promise.await?;
                assert!(res.get()?.has_job());
                let fetched = read_job_info(res.get()?.get_job()?)?;
                assert_eq!(fetched.availability, Some((25, 100)));
                assert_eq!(fetched, jobs[0]);

                Ok::<(), anyhow::Error>(())
            })
            .await?;

        Ok(())
    }

    #[tokio::test]
    async fn transfer_subscribe_to_download() -> anyhow::Result<()> {
        let mut fixture = Fixture::setup().await?;
        fixture
            .inner
            .with_two_peers()
            .await?
            .interconnected()
            .run(async |_, _| {
                let a = HouseholdFixture::a();
                let b = HouseholdFixture::b();
                let arena = HouseholdFixture::test_arena();
                let local = LocalSet::new();
                let sockpath = fixture.bind_server(&local, a).await?;

                local
                    .run_until(async move {
                        let control = client::connect(&sockpath).await?;
                        let transfer = client::get_transfer(&control).await?;

                        transfer.start_request().send().promise.await?;
                        let mut rx = subscribe_transfer(&transfer).await?;

                        fixture
                            .inner
                            .storage(a)?
                            .set_arena_mark(arena, Mark::Keep)
                            .await?;

                        let content = "hello world";
                        let _ = fixture
                            .inner
                            .write_file_and_wait(b, a, "foo", content)
                            .await?;

                        let update = next_update(&mut rx).await?;
                        assert!(
                            matches!(
                                update,
                                TransferUpdates::Notify(ReceivedNotification::Pending)
                            ),
                            "Expected Pending, got {update:?}"
                        );
                        let update = next_update(&mut rx).await?;
                        assert!(
                            matches!(update, TransferUpdates::Notify(ReceivedNotification::Start)),
                            "Expected Start, got {update:?}"
                        );
                        let mut stopped = false;
                        while !stopped {
                            let update = next_update(&mut rx).await?;
                            stopped = matches!(
                                update,
                                TransferUpdates::Notify(ReceivedNotification::Stop),
                            );
                            log::trace!("test RECV {update:?}");
                        }

                        Ok::<(), anyhow::Error>(())
                    })
                    .await?;

                Ok::<(), anyhow::Error>(())
            })
            .await?;

        Ok(())
    }

    #[tokio::test]
    async fn transfer_reset_and_cancel_job() -> anyhow::Result<()> {
        let fixture = Fixture::setup().await?;
        let arena = HouseholdFixture::test_arena();
        let peer = HouseholdFixture::a();
        let local = LocalSet::new();
        let storage = fixture.inner.storage(peer)?;
        let sockpath = fixture.bind_server(&local, peer).await?;

        local
            .run_until(async move {
                let control = client::connect(&sockpath).await?;
                let transfer = client::get_transfer(&control).await?;

                // Keep transfer disabled so the job stays Pending while we inspect it.
                transfer.shutdown_request().send().promise.await?;
                storage.set_arena_mark(arena, Mark::Keep).await?;

                let path = Path::parse("dir/foo")?;
                let hash = Hash([1; 32]);
                storage
                    .update(
                        Peer::from("other"),
                        Notification::Add {
                            arena,
                            index: 1,
                            path: path.clone(),
                            mtime: UnixTime::from_secs(1234567890),
                            size: 100,
                            hash: hash.clone(),
                        },
                    )
                    .await?;

                // Wait for Transfer to pick up the job as Pending.
                let deadline = Instant::now() + Duration::from_secs(5);
                let initial = loop {
                    let jobs = read_all_jobs_with_state(&transfer).await?;
                    if let [(job, TransferState::Pending)] = jobs.as_slice() {
                        break job.clone();
                    }
                    anyhow::ensure!(
                        Instant::now() < deadline,
                        "timed out waiting for job to become Pending; got {jobs:?}"
                    );
                    tokio::time::sleep(Duration::from_millis(20)).await;
                };

                // Cancel the job via RPC.
                let mut cancel_req = transfer.cancel_job_request();
                cancel_req.get().set_arena(arena.as_str());
                cancel_req.get().set_path(path.as_str());
                let cancel_res = cancel_req.send().promise.await?;
                assert!(cancel_res.get()?.get_found());

                // Engine aborts the pending job and leaves the new JobId Idle with failure_count = 1.
                let deadline = Instant::now() + Duration::from_secs(5);
                let cancelled = loop {
                    let jobs = read_all_jobs_with_state(&transfer).await?;
                    if let [(job, TransferState::Idle)] = jobs.as_slice()
                        && job.jobid != initial.jobid
                    {
                        break job.clone();
                    }
                    anyhow::ensure!(
                        Instant::now() < deadline,
                        "timed out waiting for cancelled job to become Idle; got {jobs:?}"
                    );
                    tokio::time::sleep(Duration::from_millis(20)).await;
                };
                assert_eq!(cancelled.job, initial.job);
                assert_eq!(cancelled.failure_count, 1);
                assert_eq!(cancelled.backoff, None);

                // Reset the cancelled job via RPC.
                let mut reset_req = transfer.reset_job_request();
                reset_req.get().set_arena(arena.as_str());
                reset_req.get().set_path(path.as_str());
                let reset_res = reset_req.send().promise.await?;
                assert!(reset_res.get()?.get_found());

                // Engine schedules the new JobId with failure_count = 0 (Pending while transfer is off).
                let deadline = Instant::now() + Duration::from_secs(5);
                let reset = loop {
                    let jobs = read_all_jobs_with_state(&transfer).await?;
                    if let [(job, TransferState::Pending)] = jobs.as_slice()
                        && job.jobid != cancelled.jobid
                    {
                        break job.clone();
                    }
                    anyhow::ensure!(
                        Instant::now() < deadline,
                        "timed out waiting for reset job to become Pending; got {jobs:?}"
                    );
                    tokio::time::sleep(Duration::from_millis(20)).await;
                };
                assert_eq!(reset.job, initial.job);
                assert_eq!(reset.failure_count, 0);
                assert_eq!(reset.backoff, None);

                // Missing job returns found = false.
                let mut cancel_missing = transfer.cancel_job_request();
                cancel_missing.get().set_arena(arena.as_str());
                cancel_missing.get().set_path("nonexistent");
                assert!(!cancel_missing.send().promise.await?.get()?.get_found());

                let mut reset_missing = transfer.reset_job_request();
                reset_missing.get().set_arena(arena.as_str());
                reset_missing.get().set_path("nonexistent");
                assert!(!reset_missing.send().promise.await?.get()?.get_found());

                // Unknown arena returns an RPC error.
                let mut cancel_unknown = transfer.cancel_job_request();
                cancel_unknown.get().set_arena("unknown_arena");
                cancel_unknown.get().set_path(path.as_str());
                assert!(cancel_unknown.send().promise.await.is_err());

                let mut reset_unknown = transfer.reset_job_request();
                reset_unknown.get().set_arena("unknown_arena");
                reset_unknown.get().set_path(path.as_str());
                assert!(reset_unknown.send().promise.await.is_err());

                // Invalid path returns an RPC error.
                let mut cancel_invalid = transfer.cancel_job_request();
                cancel_invalid.get().set_arena(arena.as_str());
                cancel_invalid.get().set_path("../invalid");
                assert!(cancel_invalid.send().promise.await.is_err());

                let mut reset_invalid = transfer.reset_job_request();
                reset_invalid.get().set_arena(arena.as_str());
                reset_invalid.get().set_path("../invalid");
                assert!(reset_invalid.send().promise.await.is_err());

                Ok::<(), anyhow::Error>(())
            })
            .await?;

        Ok(())
    }
}
