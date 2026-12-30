#![allow(dead_code)] // work in progress
#![allow(refining_impl_trait)] // for capnp-rpc

use super::control_capnp;
use super::control_capnp::control::{
    self, CreateArenaParams, CreateArenaResults, DisconnectParams, DisconnectResults,
    GetAttrParams, GetAttrResults, KeepConnectedParams, KeepConnectedResults, ListAttrParams,
    ListAttrResults, ListPeersParams, ListPeersResults, RemoveArenaParams, RemoveArenaResults,
    SetAttrParams, SetAttrResults, TransferParams, TransferResults,
};
use crate::rpc::control::control_capnp::transfer;
use crate::rpc::{Household, household::ConnectionStatus};
use capnp::capability::Promise;
use realize_storage::{SanityCheck, Storage, StorageError};
use realize_types::{Arena, Hash, Path, Peer};
use std::ffi::OsStr;
use std::os::unix::ffi::OsStrExt;
use std::rc::Rc;
use std::sync::Arc;

#[derive(Clone)]
pub(crate) struct ControlServer {
    storage: Arc<Storage>,
    household: Arc<Household>,
}

impl ControlServer {
    pub(crate) fn new(storage: Arc<Storage>, household: Arc<Household>) -> ControlServer {
        Self { storage, household }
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
        results
            .get()
            .set_transfer(capnp_rpc::new_client(TransferServer {}));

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
            let peer = parse_peer(peer_str)?;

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
            let peer = parse_peer(peer_str)?;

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
            let arena = parse_arena(req.get_arena()?)?;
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
                    fill_issue(
                        &path,
                        check,
                        results.get().init_res().init_err().init_issue(),
                    );
                }
                Err(err) => return Err(from_storage_err(err)),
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
            let arena = parse_arena(req.get_arena()?)?;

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
            let arena = parse_arena(req.get_arena()?)?;
            let path = parse_path(req.get_path()?)?;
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
                Err(e) => fill_attr_error(e, res.init_err())?,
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
            let arena = parse_arena(req.get_arena()?)?;
            let path = parse_path(req.get_path()?)?;
            let attr = format!("realize.{}", req.get_attr()?.to_str()?);

            let res = results.get().init_res();
            match storage.cache().get_xattr((arena, path), &attr).await {
                Ok(v) => res.init_ok().set_value(&v),
                Err(e) => fill_attr_error(e, res.init_err())?,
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
            let arena = parse_arena(req.get_arena()?)?;
            let path = parse_path(req.get_path()?)?;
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
                Err(e) => fill_attr_error(e, res.init_err())?,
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
                Some(parse_arena(params.get_arena()?)?)
            } else {
                None
            };
            match storage.cache().empty_trash(arena).await {
                Ok(()) => Ok(()),
                Err(e) => Err(from_storage_err(e)),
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
                Some(parse_arena(params.get_arena()?)?)
            } else {
                None
            };
            match storage.cache().empty_cache(arena).await {
                Ok(()) => Ok(()),
                Err(e) => Err(from_storage_err(e)),
            }
        })
    }
}

fn fill_attr_error(
    err: StorageError,
    mut res: control_capnp::attr_error::Builder<'_>,
) -> Result<(), capnp::Error> {
    match err {
        StorageError::NoSuchAttribute => {
            res.set_no_such_attribute(());
        }
        StorageError::InvalidAttributeValue => {
            res.set_invalid_attribute_value(());
        }
        StorageError::UnknownArena(_) => {
            res.set_unknown_arena(());
        }
        StorageError::NotFound => {
            res.set_path_not_found(());
        }
        _ => {
            return Err(from_storage_err(err));
        }
    }

    Ok(())
}

fn fill_issue(
    path: &std::path::Path,
    check: SanityCheck,
    mut dest: control_capnp::sanity_check_issue::Builder<'_>,
) {
    dest.set_path(path.as_os_str().as_bytes());
    dest.set_check(match check {
        SanityCheck::Exists => control_capnp::sanity_check_issue::Check::Exists,
        SanityCheck::ReadableDir => control_capnp::sanity_check_issue::Check::ReadableDir,
        SanityCheck::WritableDir => control_capnp::sanity_check_issue::Check::WritableDir,
        SanityCheck::SameDevice => control_capnp::sanity_check_issue::Check::SameDevice,
    });
}

#[derive(Clone)]
struct TransferServer {}

impl transfer::Server for TransferServer {
    fn subscribe(
        self: Rc<Self>,
        _: transfer::SubscribeParams,
        _: transfer::SubscribeResults,
    ) -> Promise<(), capnp::Error> {
        Promise::err(capnp::Error::failed("todo".to_string()))
    }

    fn start(
        self: Rc<Self>,
        _: transfer::StartParams,
        _: transfer::StartResults,
    ) -> Promise<(), capnp::Error> {
        Promise::err(capnp::Error::failed("todo".to_string()))
    }

    fn shutdown(
        self: Rc<Self>,
        _: transfer::ShutdownParams,
        _: transfer::ShutdownResults,
    ) -> Promise<(), capnp::Error> {
        Promise::err(capnp::Error::failed("todo".to_string()))
    }

    fn is_running(
        self: Rc<Self>,
        _: transfer::IsRunningParams,
        _: transfer::IsRunningResults,
    ) -> Promise<(), capnp::Error> {
        Promise::err(capnp::Error::failed("todo".to_string()))
    }

    fn all_jobs(
        self: Rc<Self>,
        _: transfer::AllJobsParams,
        _: transfer::AllJobsResults,
    ) -> Promise<(), capnp::Error> {
        Promise::err(capnp::Error::failed("todo".to_string()))
    }
}

/// Straightforward conversion from storage error to capnp error
/// that's just good enough to get started.
fn from_storage_err(err: StorageError) -> capnp::Error {
    capnp::Error::failed(format!("{err:?}"))
}

// These capnp parse_ functions are duplicates of these found in household.rs.
//
// TODO: consolidate these somewhere

fn parse_arena(reader: capnp::text::Reader<'_>) -> Result<Arena, capnp::Error> {
    Ok(Arena::from(reader.to_str()?))
}

fn parse_path(reader: capnp::text::Reader<'_>) -> Result<Path, capnp::Error> {
    Path::parse(reader.to_str()?).map_err(|e| capnp::Error::failed(e.to_string()))
}

fn parse_hash(hash: &[u8]) -> Result<Hash, capnp::Error> {
    let hash: [u8; 32] = hash
        .try_into()
        .map_err(|_| capnp::Error::failed("invalid hash".to_string()))?;

    Ok(Hash(hash))
}

fn parse_peer(reader: capnp::text::Reader<'_>) -> Result<Peer, capnp::Error> {
    Ok(Peer::from(reader.to_str()?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::consensus::types::{JobAction, JobProgress, TransferNotification};
    use crate::rpc::control::client;
    use crate::rpc::control::convert;
    use crate::rpc::testing::{self, HouseholdFixture};
    use crate::rpc::{Household, PeerStatus, result_capnp};
    use assert_fs::TempDir;
    use assert_fs::prelude::PathChild;
    use realize_network::unixsocket;
    use realize_storage::{Job, JobId, Mark, Notification};
    use realize_types::{Peer, UnixTime};
    use std::collections::BTreeSet;
    use std::path::PathBuf;
    use std::time::Duration;
    use tokio::sync::Barrier;
    use tokio::sync::mpsc;
    use tokio::task::LocalSet;
    use tokio_util::sync::CancellationToken;

    #[derive(Clone, PartialEq, Debug)]
    enum TransferUpdates {
        Reset(usize),
        Notify(TransferNotification),
    }

    struct TxTransferSubscriber {
        tx: mpsc::Sender<TransferUpdates>,
    }

    impl TxTransferSubscriber {
        fn new(tx: mpsc::Sender<TransferUpdates>) -> Self {
            Self { tx }
        }

        fn as_client(self) -> control_capnp::transfer::subscriber::Client {
            capnp_rpc::new_client(self)
        }
    }

    impl control_capnp::transfer::subscriber::Server for TxTransferSubscriber {
        fn reset(
            self: Rc<Self>,
            params: control_capnp::transfer::subscriber::ResetParams,
        ) -> Promise<(), capnp::Error> {
            let tx = self.tx.clone();
            Promise::from_future(async move {
                let job_list = params.get().and_then(|p| p.get_jobs())?;
                tx.send(TransferUpdates::Reset(job_list.len() as usize))
                    .await
                    .map_err(|_| capnp::Error::failed("channel closed".to_string()))?;

                Ok(())
            })
        }

        fn notify(
            self: Rc<Self>,
            params: control_capnp::transfer::subscriber::NotifyParams,
        ) -> Promise<(), capnp::Error> {
            let tx = self.tx.clone();
            Promise::from_future(async move {
                let reader = params.get().and_then(|p| p.get_notification())?;
                let n = convert::parse_notification(reader)?;
                tx.send(TransferUpdates::Notify(n))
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

        async fn bind_server(
            &self,
            local: &LocalSet,
            peer: Peer,
            household: Arc<Household>,
        ) -> anyhow::Result<PathBuf> {
            let storage = self.inner.storage(peer)?;
            let server = ControlServer::new(Arc::clone(storage), household);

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
    async fn transfer_rpc_job_succeeds() -> anyhow::Result<()> {
        let fixture = Fixture::setup().await?;
        let arena = HouseholdFixture::test_arena();
        let peer = HouseholdFixture::a();
        let local = LocalSet::new();
        let household = fixture.inner.create_household(&local, peer)?;

        // Create a fake job handler that succeeds
        let sockpath = fixture.bind_server(&local, peer, household).await?;

        local
            .run_until(async move {
                let control = client::connect(&sockpath).await?;
                let transfer = client::get_transfer(&control).await?;

                // Start transfer
                transfer.start_request().send().promise.await?;

                // Check if it's running
                let is_running_result = transfer.is_running_request().send().promise.await?;
                assert!(is_running_result.get()?.get_running());

                // Set up a subscription
                let (tx, mut rx) = tokio::sync::mpsc::channel::<TransferUpdates>(10);

                let mut subscribe_request = transfer.subscribe_request();
                subscribe_request
                    .get()
                    .set_subscriber(TxTransferSubscriber::new(tx).as_client());
                subscribe_request.send().promise.await?;

                // Wait for the initial set of jobs (empty)
                assert_eq!(
                    TransferUpdates::Reset(0),
                    tokio::time::timeout(Duration::from_secs(3), rx.recv())
                        .await?
                        .unwrap()
                );

                // Create a job by setting up a file to download
                // Set arena mark using the RPC method
                let mut request = control.set_attr_request();
                let mut req = request.get().init_req();
                req.set_arena(arena.as_str());
                req.set_path(""); // Empty path means arena mark
                req.set_attr("mark");
                req.set_value("keep");
                request.send().promise.await?;
                let foo = Path::parse("foo")?;
                let hash = Hash([1; 32]);
                fixture
                    .inner
                    .cache(peer)?
                    .update(
                        Peer::from("other"),
                        Notification::Add {
                            arena,
                            index: 1,
                            path: foo.clone(),
                            mtime: UnixTime::from_secs(1234567890),
                            size: 100,
                            hash: hash.clone(),
                        },
                    )
                    .await?;

                // Verify the notifications
                assert_eq!(
                    TransferUpdates::Notify(TransferNotification::New {
                        arena,
                        job_id: JobId(1),
                        job: Arc::new(Job::Download(foo.clone(), hash.clone()))
                    }),
                    tokio::time::timeout(Duration::from_secs(3), rx.recv())
                        .await?
                        .unwrap()
                );

                assert_eq!(
                    TransferUpdates::Notify(TransferNotification::Start {
                        arena,
                        job_id: JobId(1),
                    }),
                    tokio::time::timeout(Duration::from_secs(3), rx.recv())
                        .await?
                        .unwrap()
                );

                // Expect progress sent by FakeJobHandler
                assert_eq!(
                    TransferUpdates::Notify(TransferNotification::UpdateAction {
                        arena,
                        job_id: JobId(1),
                        action: JobAction::Download,
                    }),
                    tokio::time::timeout(Duration::from_secs(3), rx.recv())
                        .await?
                        .unwrap()
                );

                assert_eq!(
                    TransferUpdates::Notify(TransferNotification::UpdateByteCount {
                        arena,
                        job_id: JobId(1),
                        current_bytes: 50,
                        total_bytes: 100,
                    }),
                    tokio::time::timeout(Duration::from_secs(3), rx.recv())
                        .await?
                        .unwrap()
                );

                assert_eq!(
                    TransferUpdates::Notify(TransferNotification::UpdateByteCount {
                        arena,
                        job_id: JobId(1),
                        current_bytes: 100,
                        total_bytes: 100,
                    }),
                    tokio::time::timeout(Duration::from_secs(3), rx.recv())
                        .await?
                        .unwrap()
                );

                // Expect the job to succeed
                assert_eq!(
                    TransferUpdates::Notify(TransferNotification::Stop {
                        arena,
                        job_id: JobId(1),
                        progress: JobProgress::Done,
                    }),
                    tokio::time::timeout(Duration::from_secs(3), rx.recv())
                        .await?
                        .unwrap()
                );

                // Shutdown transfer
                transfer.shutdown_request().send().promise.await?;

                // Make sure that transfer is no longer running
                let is_running_result = transfer.is_running_request().send().promise.await?;
                assert!(!is_running_result.get()?.get_running());

                Ok::<(), anyhow::Error>(())
            })
            .await?;

        Ok(())
    }

    #[tokio::test]
    async fn all_jobs_success() -> anyhow::Result<()> {
        let fixture = Fixture::setup().await?;
        let arena = HouseholdFixture::test_arena();
        let peer = HouseholdFixture::a();
        let local = LocalSet::new();
        let household = fixture.inner.create_household(&local, peer)?;

        // Create a fake job handler that succeeds
        let barrier = Arc::new(Barrier::new(2));
        let sockpath = fixture.bind_server(&local, peer, household).await?;

        local
            .run_until(async move {
                let control: control::Client = unixsocket::connect(&sockpath).await?;
                let transfer = control
                    .transfer_request()
                    .send()
                    .promise
                    .await?
                    .get()?
                    .get_transfer()?;

                // Start transfer
                transfer.start_request().send().promise.await?;
                let (tx, mut rx) = mpsc::channel(10);
                let mut subscribe_request = transfer.subscribe_request();
                subscribe_request
                    .get()
                    .set_subscriber(TxTransferSubscriber::new(tx).as_client());
                subscribe_request.send().promise.await?;

                // Create a job by setting up a file to download
                // Set arena mark using the RPC method
                let mut request = control.set_attr_request();
                let mut req = request.get().init_req();
                req.set_arena(arena.as_str());
                req.set_path(""); // Empty path means arena mark
                req.set_attr("mark");
                req.set_value("keep");
                request.send().promise.await?;
                fixture
                    .inner
                    .cache(peer)?
                    .update(
                        Peer::from("other"),
                        Notification::Add {
                            arena,
                            index: 1,
                            path: Path::parse("foo")?,
                            mtime: UnixTime::from_secs(1234567890),
                            size: 100,
                            hash: Hash([1; 32]),
                        },
                    )
                    .await?;

                // The job should be listed right away, whether or not
                // it has been picked up by transfer.
                let all_jobs_result = transfer.all_jobs_request().send().promise.await?;
                let jobs = all_jobs_result.get()?.get_jobs()?;

                assert_eq!(jobs.len(), 1);

                let job = jobs.get(0);
                assert_eq!(job.get_arena()?, arena.as_str());
                assert_eq!(job.get_id(), 1);
                assert!(matches!(
                    job.get_progress()?.get_type()?,
                    control_capnp::job_progress::Type::Pending
                        | control_capnp::job_progress::Type::Running
                ));
                assert_eq!(job.get_action()?, control_capnp::JobAction::None);

                let job_info = job.get_job()?;
                assert_eq!(job_info.get_path()?, "foo");

                // Allow the job to be processed, wait for it to be
                // done, which should make it disappear from the list.
                barrier.wait().await;
                while let Some(n) = tokio::time::timeout(Duration::from_secs(3), rx.recv()).await? {
                    match n {
                        TransferUpdates::Notify(TransferNotification::Stop { .. }) => {
                            break;
                        }
                        _ => {}
                    }
                }

                let all_jobs_result = transfer.all_jobs_request().send().promise.await?;
                let jobs = all_jobs_result.get()?.get_jobs()?;
                assert_eq!(jobs.len(), 0);

                // Shutdown transfer
                transfer.shutdown_request().send().promise.await?;

                Ok::<(), anyhow::Error>(())
            })
            .await?;

        Ok(())
    }

    #[tokio::test]
    async fn all_jobs_nopeers() -> anyhow::Result<()> {
        let fixture = Fixture::setup().await?;
        let arena = HouseholdFixture::test_arena();
        let peer = HouseholdFixture::a();
        let local = LocalSet::new();
        let household = fixture.inner.create_household(&local, peer)?;

        // Create a fake job handler that never succeeds
        let sockpath = fixture.bind_server(&local, peer, household).await?;

        local
            .run_until(async move {
                let control: control::Client = unixsocket::connect(&sockpath).await?;
                let transfer = control
                    .transfer_request()
                    .send()
                    .promise
                    .await?
                    .get()?
                    .get_transfer()?;

                // Start transfer
                transfer.start_request().send().promise.await?;
                let (tx, mut rx) = mpsc::channel(10);
                let mut subscribe_request = transfer.subscribe_request();
                subscribe_request
                    .get()
                    .set_subscriber(TxTransferSubscriber::new(tx).as_client());
                subscribe_request.send().promise.await?;

                // Create a job by setting up a file to download
                // Set arena mark using the RPC method
                let mut request = control.set_attr_request();
                let mut req = request.get().init_req();
                req.set_arena(arena.as_str());
                req.set_path(""); // Empty path means arena mark
                req.set_attr("mark");
                req.set_value("keep");
                request.send().promise.await?;
                fixture
                    .inner
                    .cache(peer)?
                    .update(
                        Peer::from("other"),
                        Notification::Add {
                            arena,
                            index: 1,
                            path: Path::parse("foo")?,
                            mtime: UnixTime::from_secs(1234567890),
                            size: 100,
                            hash: Hash([1; 32]),
                        },
                    )
                    .await?;
                // Wait for the job to fail
                while let Some(n) = tokio::time::timeout(Duration::from_secs(3), rx.recv()).await? {
                    match n {
                        TransferUpdates::Notify(TransferNotification::Stop { .. }) => {
                            break;
                        }
                        _ => {}
                    }
                }

                // Make sure it's listed with the right status
                let all_jobs_result = transfer.all_jobs_request().send().promise.await?;
                let jobs = all_jobs_result.get()?.get_jobs()?;

                assert_eq!(jobs.len(), 1);

                let job = jobs.get(0);
                assert_eq!(job.get_arena()?, arena.as_str());
                assert_eq!(job.get_id(), 1);
                assert_eq!(
                    job.get_progress()?.get_type()?,
                    control_capnp::job_progress::Type::NoPeers
                );
                assert_eq!(job.get_action()?, control_capnp::JobAction::None);

                let job_info = job.get_job()?;
                assert_eq!(job_info.get_path()?, "foo");

                // Shutdown transfer
                transfer.shutdown_request().send().promise.await?;

                Ok::<(), anyhow::Error>(())
            })
            .await?;

        Ok(())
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

                let sockpath = fixture.bind_server(&local, a, household_a.clone()).await?;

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

                let sockpath = fixture.bind_server(&local, a, household_a.clone()).await?;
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

                let sockpath = fixture.bind_server(&local, a, household_a.clone()).await?;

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
        let household = fixture.inner.create_household(&local, peer)?;
        let storage = fixture.inner.storage(peer)?;
        let sockpath = fixture.bind_server(&local, peer, household.clone()).await?;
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
        let household = fixture.inner.create_household(&local, peer)?;
        let storage = fixture.inner.storage(peer)?;
        let sockpath = fixture.bind_server(&local, peer, household.clone()).await?;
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
        let household = fixture.inner.create_household(&local, peer)?;
        let storage = fixture.inner.storage(peer)?;
        let sockpath = fixture.bind_server(&local, peer, household.clone()).await?;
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
        let household = fixture.inner.create_household(&local, peer)?;
        let sockpath = fixture.bind_server(&local, peer, household.clone()).await?;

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
        let household = fixture.inner.create_household(&local, peer)?;
        let storage = fixture.inner.storage(peer)?;
        let sockpath = fixture.bind_server(&local, peer, household.clone()).await?;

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
        let household = fixture.inner.create_household(&local, peer)?;
        let storage = fixture.inner.storage(peer)?;
        let sockpath = fixture.bind_server(&local, peer, household.clone()).await?;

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
        let household = fixture.inner.create_household(&local, peer)?;
        let sockpath = fixture.bind_server(&local, peer, household.clone()).await?;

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
        let household = fixture.inner.create_household(&local, peer)?;
        let sockpath = fixture.bind_server(&local, peer, household.clone()).await?;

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
        let household = fixture.inner.create_household(&local, peer)?;
        let sockpath = fixture.bind_server(&local, peer, household.clone()).await?;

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
}
