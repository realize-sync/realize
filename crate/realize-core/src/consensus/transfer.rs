#![allow(dead_code)] // work in progress

use crate::consensus::jobs::{self, JobError};
use crate::consensus::progress::TxByteCountProgress;
use crate::consensus::types::TransferNotification;
use crate::rpc::{Household, HouseholdOperationError, PeerStatus};
use realize_storage::{Job, JobId, JobProcessor, JobStatus, PathId, Storage, StorageError};
use realize_types::Arena;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Semaphore, SemaphorePermit, broadcast, watch};
use tokio_util::sync::CancellationToken;

/// Execute jobs on the given [`Household`] to transfer
/// files between peers..
pub(crate) struct Transfer {
    inner: Arc<InnerTransfer<HouseholdPeerStatus>>,
    household: Arc<Household>,
    storage: Arc<Storage>,
}

impl Transfer {
    pub(crate) fn new(
        household: &Arc<Household>,
        storage: &Arc<Storage>,
        enabled: bool,
        parallelism: u32,
    ) -> Arc<Self> {
        let inner = InnerTransfer::new(
            HouseholdPeerStatus {
                household: Arc::clone(&household),
            },
            enabled,
            parallelism,
        );

        Arc::new(Self {
            inner,
            household: Arc::clone(household),
            storage: Arc::clone(storage),
        })
    }

    /// Subscribe to [TransferNotification]s.
    pub(crate) fn subscribe(&self) -> broadcast::Receiver<TransferNotification> {
        self.inner.subscribe()
    }

    /// Enable/Disable job processing.
    ///
    /// Disabling processing will eventually abort processing jobs.
    ///
    /// Re-enabling processing allows pending jobs to start.
    pub(crate) fn set_enabled(&self, enabled: bool) {
        self.inner.set_enabled(enabled)
    }

    /// Checks whether processing is enabled.
    pub(crate) fn is_enabled(&self) -> bool {
        self.inner.is_enabled()
    }
}

impl JobProcessor for Transfer {
    async fn process(
        &self,
        arena: Arena,
        job_id: JobId,
        pathid: PathId,
        job: Job,
    ) -> Result<JobStatus, anyhow::Error> {
        let job = &job;
        self.inner
            .run_processor(arena, job_id, pathid, |progress, shutdown| async move {
                let mut progress = progress
                    .with_min_byte_delta(1024)
                    .with_burst_limit(Duration::from_millis(500));

                match job {
                    Job::Download(path, hash) => {
                        jobs::download(
                            &self.storage,
                            &self.household,
                            arena,
                            job_id,
                            path,
                            hash,
                            &mut progress,
                            shutdown,
                        )
                        .await
                    }
                }
            })
            .await
    }
}

trait GetPeerStatus {
    fn subscribe(&self) -> broadcast::Receiver<PeerStatus>;
}

struct HouseholdPeerStatus {
    household: Arc<Household>,
}

impl GetPeerStatus for HouseholdPeerStatus {
    fn subscribe(&self) -> broadcast::Receiver<PeerStatus> {
        self.household.peer_status()
    }
}

/// Helper for implementing a JobProcessor that limits concurrent
/// downloads, takes care of retrying connection errors, deals with
/// enabled/disabled state.
///
/// It is kept separate from `HouseholdJobProcessor` so it can be
/// unit-tested without having to worry about network connections and
/// storage.
struct InnerTransfer<C: GetPeerStatus> {
    limiter: Semaphore,

    peer_status: C,

    /// Send notifications
    notif_tx: broadcast::Sender<TransferNotification>,

    /// Holds a [CancellationToken] while processing is enabled, or `None` when
    /// disabled. Disabling cancels the previous token, immediately notifying
    /// all running jobs via their child tokens.
    enabled_tx: watch::Sender<Option<CancellationToken>>,

    /// Keep one receiver to keep enabled_tx alive
    _enabled_rx: watch::Receiver<Option<CancellationToken>>,
}

impl<C: GetPeerStatus> InnerTransfer<C> {
    /// Create a new processor.
    ///
    /// `parallelism` limits the number of downloads that can run at
    /// the same time.
    fn new(peer_status: C, enabled: bool, parallelism: u32) -> Arc<Self> {
        let (enabled_tx, enabled_rx) = watch::channel(enabled.then(CancellationToken::new));
        let (notif_tx, _) = broadcast::channel(1024);
        Arc::new(Self {
            limiter: Semaphore::new(parallelism as usize),
            peer_status,
            notif_tx,
            enabled_tx,
            _enabled_rx: enabled_rx,
        })
    }

    /// Subscribe to [TransferNotification]s.
    fn subscribe(&self) -> broadcast::Receiver<TransferNotification> {
        self.notif_tx.subscribe()
    }

    /// Enable/Disable job processing.
    ///
    /// Disabling processing will eventually abort processing jobs.
    ///
    /// Re-enabling processing allows pending jobs to start.
    fn set_enabled(&self, enabled: bool) {
        let mut cancelled_token = None;
        self.enabled_tx
            .send_if_modified(|v| match (v.is_some(), enabled) {
                (true, true) | (false, false) => false,
                (true, false) => {
                    cancelled_token = v.take();
                    true
                }
                (false, true) => {
                    *v = Some(CancellationToken::new());
                    true
                }
            });
        if let Some(token) = cancelled_token {
            token.cancel();
        }
    }

    /// Checks whether processing is enabled.
    pub(crate) fn is_enabled(&self) -> bool {
        self.enabled_tx.borrow().is_some()
    }

    /// Run `processor` whenever allowed, retrying if it encounters
    /// network issues.
    async fn run_processor<P, F>(
        &self,
        arena: Arena,
        job_id: JobId,
        pathid: PathId,
        processor: P,
    ) -> Result<JobStatus, anyhow::Error>
    where
        P: Fn(TxByteCountProgress, CancellationToken) -> F,
        F: Future<Output = Result<JobStatus, JobError>>,
    {
        let mut enabled_rx = self.enabled_tx.subscribe();
        let mut should_wait_for_new_peer = None;
        loop {
            let _ = self.notif_tx.send(TransferNotification::Pending {
                arena,
                job_id,
                pathid,
            });
            let idle_notification = scopeguard::guard((), {
                // Send an idle notification if this pending job is
                // abandoned, including if the current task is aborted.
                let tx = self.notif_tx.clone();
                move |()| {
                    let _ = tx.send(TransferNotification::Idle {
                        arena,
                        job_id,
                        pathid,
                    });
                }
            });

            if let Some(wait_for_new_peer) = should_wait_for_new_peer.take() {
                log::trace!("[{arena}] Job #{job_id} waiting for new peers.");
                wait_for_new_peer.await;
                log::trace!("[{arena}] Job #{job_id} new peer available. Retrying.");
            }

            let (_permit, parent_token, shutdown) =
                self.acquire_permit(arena, job_id, &mut enabled_rx).await?;

            // Cancel idle notification. Send start and schedule a
            // stop notification.
            scopeguard::ScopeGuard::into_inner(idle_notification);
            let _ = self.notif_tx.send(TransferNotification::Start {
                arena,
                job_id,
                pathid,
            });
            let mut stop_notification = scopeguard::guard(None, {
                let tx = self.notif_tx.clone();
                move |progress| {
                    let _ = tx.send(TransferNotification::Stop {
                        arena,
                        job_id,
                        pathid,
                        status: progress.unwrap_or(JobStatus::Cancelled),
                    });
                }
            });

            // start watching out for new peer now, just before start
            let peer_status = self.peer_status.subscribe();

            let progress = TxByteCountProgress::new(arena, job_id, pathid, self.notif_tx.clone());
            let _guard = shutdown.clone().drop_guard(); // in case we're aborted
            let result = processor(progress, shutdown.clone()).await;
            log::trace!("[{arena}] Job #{job_id} finished running.");
            match result {
                Err(JobError::Cancelled) | Ok(JobStatus::Cancelled) => {
                    if !parent_token.is_cancelled() {
                        log::trace!("[{arena}] Job #{job_id} unexpected cancellation.");
                        return Ok(JobStatus::Cancelled);
                    }

                    log::trace!("[{arena}] Job #{job_id} cancelled because processing disabled.");
                }

                Err(JobError::Household(HouseholdOperationError::NoPeers))
                | Err(JobError::Household(HouseholdOperationError::Disconnected))
                | Err(JobError::Timeout)
                | Ok(JobStatus::NoPeers) => {
                    // Processing failed because of connection issues.
                    // Wait for a new peer to connect befory retrying.
                    //
                    // Note that a new peer may already have connected
                    // around the time or after we started the job.
                    // This counts, as that peer may not have been
                    // taken into account when the connection was
                    // made.
                    (*stop_notification) = Some(JobStatus::NoPeers);
                    should_wait_for_new_peer = Some(wait_for_new_peer(peer_status));
                }

                Err(JobError::Storage(StorageError::InvalidBlobState)) => {
                    let status = JobStatus::Abandoned("invalid_blob_state");
                    (*stop_notification) = Some(status.clone());

                    return Ok(status);
                }
                Err(err) => {
                    (*stop_notification) = Some(JobStatus::Failed);

                    return Err(err.into());
                }
                Ok(status) => {
                    (*stop_notification) = Some(status.clone());

                    return Ok(status);
                }
            }

            // exiting this scope releases the permit, sends the
            // stop notification, cancels shutdown.
        }
    }

    /// Wait until processing is enabled and a semaphore permit is acquired.
    async fn acquire_permit(
        &self,
        arena: Arena,
        job_id: JobId,
        enabled_rx: &mut watch::Receiver<Option<CancellationToken>>,
    ) -> Result<(SemaphorePermit<'_>, CancellationToken, CancellationToken), anyhow::Error> {
        loop {
            enabled_rx.wait_for(|token| token.is_some()).await?;

            log::trace!("[{arena}] Job #{job_id} wait for permit.");
            let permit = tokio::select!(
                biased; // avoids acquiring just when processing is disabled

                _ = enabled_rx.wait_for(|token| token.is_none()) => {
                    log::trace!("[{arena}] Job #{job_id}: Processing disabled");
                    continue;
                }
                result = self.limiter.acquire() => {
                    log::trace!("[{arena}] Job #{job_id} got permit; starting.");

                    result?
                }
            );

            let Some(parent_token) = enabled_rx.borrow_and_update().clone() else {
                log::trace!("[{arena}] Job #{job_id}: Processing disabled");
                continue;
            };
            let shutdown = parent_token.child_token();
            if shutdown.is_cancelled() {
                log::trace!("[{arena}] Job #{job_id}: Processing disabled");
                continue;
            }

            return Ok((permit, parent_token, shutdown));
        }
    }
}

/// A future that returns once a new peer connects.
///
/// The time at which `receiver` was created is important, as it
/// determines how far back we're going to look, relying on the
/// buffer of the broadcast channel.
async fn wait_for_new_peer(mut receiver: broadcast::Receiver<PeerStatus>) {
    loop {
        match receiver.recv().await {
            Err(broadcast::error::RecvError::Lagged(_)) | Ok(PeerStatus::Connected(_)) => {
                return;
            }
            Err(broadcast::error::RecvError::Closed) => {
                // Most likely, the network stack is being brought down. Now would be a
                // bad time to start a job.
                std::future::pending::<()>().await;
            }
            Ok(_) => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::consensus::progress::ByteCountProgress;
    use crate::consensus::types::JobAction;
    use realize_types::Peer;
    use std::collections::HashMap;
    use std::future;
    use std::io;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;
    use tokio::sync::{Barrier, Notify, mpsc, oneshot};
    use tokio::task;
    use tokio::time;

    /// Assert that every job's notification sequence follows the valid state
    /// transitions:
    /// - starts with `Pending`
    /// - `Pending -> Start -> Stop`
    /// - `Pending -> Start -> Stop -> Pending -> ...`
    /// - `Pending -> Idle`
    /// - ends in either `Stop` or `Idle`
    fn assert_valid_transitions(
        notifications: &[TransferNotification],
        expected_jobs: &[(Arena, JobId)],
    ) -> anyhow::Result<()> {
        /// This almost, but not quite TransferState as it
        /// distinguishes Stopped from Idle.
        #[derive(Eq, PartialEq, Clone, Copy, Debug)]
        pub enum NotificationState {
            Idle,
            Pending,
            Running,
            Stopped,
        }

        let mut states: HashMap<(Arena, JobId), NotificationState> = HashMap::new();
        for notif in notifications {
            let key = notif.global_job_id();
            let prev = states.get(&key).copied();
            let next = match (prev, notif) {
                (None, TransferNotification::Pending { .. }) => NotificationState::Pending,
                (Some(NotificationState::Stopped), TransferNotification::Pending { .. }) => {
                    NotificationState::Pending
                }
                (Some(NotificationState::Pending), TransferNotification::Start { .. }) => {
                    NotificationState::Running
                }
                (Some(NotificationState::Pending), TransferNotification::Idle { .. }) => {
                    NotificationState::Idle
                }
                (Some(NotificationState::Running), TransferNotification::UpdateAction { .. })
                | (
                    Some(NotificationState::Running),
                    TransferNotification::UpdateByteCount { .. },
                ) => NotificationState::Running,
                (Some(NotificationState::Running), TransferNotification::Stop { .. }) => {
                    NotificationState::Stopped
                }
                _ => {
                    anyhow::bail!("invalid transition for {key:?}: state {prev:?} -> {notif:?}");
                }
            };
            states.insert(key, next);
        }

        for key in expected_jobs {
            let final_state = states.get(key).copied();
            anyhow::ensure!(
                matches!(
                    final_state,
                    Some(NotificationState::Stopped | NotificationState::Idle)
                ),
                "expected job {key:?} to end in Stopped or Idle, got {final_state:?}"
            );
        }

        for (key, state) in states {
            anyhow::ensure!(
                matches!(state, NotificationState::Stopped | NotificationState::Idle),
                "job {key:?} ended in non-terminal state {state:?}"
            );
        }

        Ok(())
    }

    #[derive(Clone)]
    struct FakePeerStatus {
        tx: Arc<Mutex<Option<broadcast::Sender<PeerStatus>>>>,
    }

    impl FakePeerStatus {
        fn new() -> Self {
            let (tx, _) = broadcast::channel(64);
            Self {
                tx: Arc::new(Mutex::new(Some(tx))),
            }
        }

        fn connect(&self, peer: Peer) {
            if let Some(tx) = self.tx.lock().unwrap().as_ref() {
                let _ = tx.send(PeerStatus::Connected(peer));
            }
        }

        fn disconnect(&self, peer: Peer) {
            if let Some(tx) = self.tx.lock().unwrap().as_ref() {
                let _ = tx.send(PeerStatus::Disconnected(peer));
            }
        }

        fn close(&self) {
            self.tx.lock().unwrap().take();
        }
    }

    impl GetPeerStatus for FakePeerStatus {
        fn subscribe(&self) -> broadcast::Receiver<PeerStatus> {
            if let Some(tx) = self.tx.lock().unwrap().as_ref() {
                tx.subscribe()
            } else {
                let (tx, rx) = broadcast::channel(1);
                drop(tx);
                rx
            }
        }
    }

    struct Fixture {
        processor: Arc<InnerTransfer<FakePeerStatus>>,
        peer_status: FakePeerStatus,
        notif_rx: broadcast::Receiver<TransferNotification>,
    }

    impl Fixture {
        fn setup(parallelism: u32) -> Self {
            Self::setup_with_enabled(true, parallelism)
        }

        fn setup_with_enabled(enabled: bool, parallelism: u32) -> Self {
            let _ = env_logger::try_init();
            let peer_status = FakePeerStatus::new();
            let processor = InnerTransfer::new(peer_status.clone(), enabled, parallelism);
            let notif_rx = processor.subscribe();
            Self {
                processor,
                peer_status,
                notif_rx,
            }
        }

        fn arena() -> Arena {
            Arena::from("myarena")
        }

        fn peer_a() -> Peer {
            Peer::from("a")
        }

        fn peer_b() -> Peer {
            Peer::from("b")
        }

        async fn next_notif(&mut self) -> anyhow::Result<TransferNotification> {
            Ok(time::timeout(Duration::from_secs(5), self.notif_rx.recv()).await??)
        }

        async fn assert_no_notif(&mut self) -> anyhow::Result<()> {
            let res = time::timeout(Duration::from_millis(50), self.notif_rx.recv()).await;
            anyhow::ensure!(
                res.is_err(),
                "expected no notification, got {:?}",
                res.unwrap()
            );
            Ok(())
        }
    }

    #[tokio::test]
    async fn run_processor_succeeds() -> anyhow::Result<()> {
        let mut fixture = Fixture::setup(1);
        let arena = Fixture::arena();
        let job_id = JobId(1);
        let pathid = PathId(99);

        let status = fixture
            .processor
            .run_processor(arena, job_id, pathid, |_progress, shutdown| async move {
                assert!(!shutdown.is_cancelled());
                Ok(JobStatus::Done)
            })
            .await?;

        assert_eq!(JobStatus::Done, status);
        assert_eq!(
            TransferNotification::Pending {
                arena,
                job_id,
                pathid
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Start {
                arena,
                job_id,
                pathid
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Stop {
                arena,
                job_id,
                pathid,
                status: JobStatus::Done,
            },
            fixture.next_notif().await?
        );
        fixture.assert_no_notif().await?;

        Ok(())
    }

    #[tokio::test]
    async fn run_processor_abandoned() -> anyhow::Result<()> {
        let mut fixture = Fixture::setup(1);
        let arena = Fixture::arena();
        let job_id = JobId(2);
        let pathid = PathId(99);

        let status = fixture
            .processor
            .run_processor(arena, job_id, pathid, |_progress, _shutdown| async {
                Ok(JobStatus::Abandoned("outdated"))
            })
            .await?;

        assert_eq!(JobStatus::Abandoned("outdated"), status);
        assert_eq!(
            TransferNotification::Pending {
                arena,
                job_id,
                pathid
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Start {
                arena,
                job_id,
                pathid
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Stop {
                arena,
                job_id,
                pathid,
                status: JobStatus::Abandoned("outdated"),
            },
            fixture.next_notif().await?
        );
        fixture.assert_no_notif().await?;

        Ok(())
    }

    #[tokio::test]
    async fn run_processor_invalid_blob_state_abandons() -> anyhow::Result<()> {
        let mut fixture = Fixture::setup(1);
        let arena = Fixture::arena();
        let job_id = JobId(3);
        let pathid = PathId(99);

        let status = fixture
            .processor
            .run_processor(arena, job_id, pathid, |_progress, _shutdown| async {
                Err(JobError::Storage(StorageError::InvalidBlobState))
            })
            .await?;

        assert_eq!(JobStatus::Abandoned("invalid_blob_state"), status);
        assert_eq!(
            TransferNotification::Pending {
                arena,
                job_id,
                pathid
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Start {
                arena,
                job_id,
                pathid
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Stop {
                arena,
                job_id,
                pathid,
                status: JobStatus::Abandoned("invalid_blob_state"),
            },
            fixture.next_notif().await?
        );
        fixture.assert_no_notif().await?;

        Ok(())
    }

    #[tokio::test]
    async fn run_processor_fails_with_non_retryable_errors() -> anyhow::Result<()> {
        let mut fixture = Fixture::setup(1);
        let arena = Fixture::arena();
        let pathid = PathId(99);

        let cases: Vec<(JobId, fn() -> JobError)> = vec![
            (JobId(1), || JobError::InconsistentHash),
            (JobId(2), || JobError::Io(io::Error::other("disk failure"))),
            (JobId(3), || JobError::Storage(StorageError::NotFound)),
            (JobId(4), || {
                JobError::Household(HouseholdOperationError::Io(io::Error::other("rpc io")))
            }),
        ];

        for (job_id, make_err) in cases {
            let expected_msg = make_err().to_string();
            let result = fixture
                .processor
                .run_processor(arena, job_id, pathid, |_progress, _shutdown| async move {
                    Err(make_err())
                })
                .await;

            let err = result.expect_err("expected error");
            assert_eq!(expected_msg, err.to_string());
            assert!(err.downcast_ref::<JobError>().is_some());

            assert_eq!(
                TransferNotification::Pending {
                    arena,
                    job_id,
                    pathid
                },
                fixture.next_notif().await?
            );
            assert_eq!(
                TransferNotification::Start {
                    arena,
                    job_id,
                    pathid
                },
                fixture.next_notif().await?
            );
            assert_eq!(
                TransferNotification::Stop {
                    arena,
                    job_id,
                    pathid,
                    status: JobStatus::Failed,
                },
                fixture.next_notif().await?
            );
        }
        fixture.assert_no_notif().await?;

        Ok(())
    }

    #[tokio::test]
    async fn run_processor_forwards_progress_notifications() -> anyhow::Result<()> {
        let mut fixture = Fixture::setup(1);
        let arena = Fixture::arena();
        let job_id = JobId(42);
        let pathid = PathId(99);

        let status = fixture
            .processor
            .run_processor(
                arena,
                job_id,
                pathid,
                |mut progress, _shutdown| async move {
                    progress.update_action(JobAction::Download);
                    progress.update(0, 100);
                    progress.update(50, 100);
                    progress.update(100, 100);
                    progress.update_action(JobAction::Verify);
                    Ok(JobStatus::Done)
                },
            )
            .await?;

        assert_eq!(JobStatus::Done, status);
        assert_eq!(
            TransferNotification::Pending {
                arena,
                job_id,
                pathid
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Start {
                arena,
                job_id,
                pathid
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::UpdateAction {
                arena,
                job_id,
                pathid,
                action: JobAction::Download,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::UpdateByteCount {
                arena,
                job_id,
                pathid,
                current_bytes: 0,
                total_bytes: 100,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::UpdateByteCount {
                arena,
                job_id,
                pathid,
                current_bytes: 50,
                total_bytes: 100,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::UpdateByteCount {
                arena,
                job_id,
                pathid,
                current_bytes: 100,
                total_bytes: 100,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::UpdateAction {
                arena,
                job_id,
                pathid,
                action: JobAction::Verify,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Stop {
                arena,
                job_id,
                pathid,
                status: JobStatus::Done,
            },
            fixture.next_notif().await?
        );

        Ok(())
    }

    #[tokio::test]
    async fn retries_on_household_no_peers() -> anyhow::Result<()> {
        assert_retries_on_connection_issue(|| {
            Err(JobError::Household(HouseholdOperationError::NoPeers))
        })
        .await
    }

    #[tokio::test]
    async fn retries_on_household_disconnected() -> anyhow::Result<()> {
        assert_retries_on_connection_issue(|| {
            Err(JobError::Household(HouseholdOperationError::Disconnected))
        })
        .await
    }

    #[tokio::test]
    async fn retries_on_timeout() -> anyhow::Result<()> {
        assert_retries_on_connection_issue(|| Err(JobError::Timeout)).await
    }

    #[tokio::test]
    async fn retries_on_job_status_no_peers() -> anyhow::Result<()> {
        assert_retries_on_connection_issue(|| Ok(JobStatus::NoPeers)).await
    }

    async fn assert_retries_on_connection_issue(
        first_result: impl Fn() -> Result<JobStatus, JobError> + Send + Sync + 'static,
    ) -> anyhow::Result<()> {
        let mut fixture = Fixture::setup(1);
        let arena = Fixture::arena();
        let job_id = JobId(10);
        let pathid = PathId(99);
        let attempts = Arc::new(AtomicUsize::new(0));
        let first_result = Arc::new(first_result);

        let handle = task::spawn({
            let processor = Arc::clone(&fixture.processor);
            let attempts = Arc::clone(&attempts);
            async move {
                processor
                    .run_processor(arena, job_id, pathid, move |_progress, _shutdown| {
                        let attempts = Arc::clone(&attempts);
                        let first_result = Arc::clone(&first_result);
                        async move {
                            if attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                                first_result()
                            } else {
                                Ok(JobStatus::Done)
                            }
                        }
                    })
                    .await
            }
        });

        assert_eq!(
            TransferNotification::Pending {
                arena,
                job_id,
                pathid
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Start {
                arena,
                job_id,
                pathid
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Stop {
                arena,
                job_id,
                pathid,
                status: JobStatus::NoPeers,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Pending {
                arena,
                job_id,
                pathid
            },
            fixture.next_notif().await?
        );

        // Must stay waiting in Pending until a new peer connects.
        fixture.assert_no_notif().await?;
        assert_eq!(1, attempts.load(Ordering::SeqCst));
        assert!(!handle.is_finished());

        fixture.peer_status.connect(Fixture::peer_a());

        assert_eq!(
            TransferNotification::Start {
                arena,
                job_id,
                pathid
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Stop {
                arena,
                job_id,
                pathid,
                status: JobStatus::Done,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            JobStatus::Done,
            time::timeout(Duration::from_secs(5), handle).await???
        );
        assert_eq!(2, attempts.load(Ordering::SeqCst));

        Ok(())
    }

    #[tokio::test]
    async fn ignores_peer_disconnected_while_waiting_for_new_peer() -> anyhow::Result<()> {
        let mut fixture = Fixture::setup(1);
        let arena = Fixture::arena();
        let pathid = PathId(99);
        let job_id = JobId(11);
        let attempts = Arc::new(AtomicUsize::new(0));

        let handle = task::spawn({
            let processor = Arc::clone(&fixture.processor);
            let attempts = Arc::clone(&attempts);
            async move {
                processor
                    .run_processor(arena, job_id, pathid, move |_progress, _shutdown| {
                        let attempts = Arc::clone(&attempts);
                        async move {
                            if attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                                Err(JobError::Household(HouseholdOperationError::NoPeers))
                            } else {
                                Ok(JobStatus::Done)
                            }
                        }
                    })
                    .await
            }
        });

        assert_eq!(
            TransferNotification::Pending {
                arena,
                job_id,
                pathid,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Start {
                arena,
                job_id,
                pathid,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Stop {
                arena,
                job_id,
                pathid,
                status: JobStatus::NoPeers,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Pending {
                arena,
                job_id,
                pathid,
            },
            fixture.next_notif().await?
        );

        fixture.peer_status.disconnect(Fixture::peer_a());
        fixture.peer_status.disconnect(Fixture::peer_b());
        fixture.assert_no_notif().await?;
        assert_eq!(1, attempts.load(Ordering::SeqCst));

        fixture.peer_status.connect(Fixture::peer_b());

        assert_eq!(
            TransferNotification::Start {
                arena,
                job_id,
                pathid,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Stop {
                arena,
                job_id,
                pathid,
                status: JobStatus::Done,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            JobStatus::Done,
            time::timeout(Duration::from_secs(5), handle).await???
        );

        Ok(())
    }

    #[tokio::test]
    async fn retries_immediately_if_peer_connected_during_execution() -> anyhow::Result<()> {
        let mut fixture = Fixture::setup(1);
        let arena = Fixture::arena();
        let pathid = PathId(99);
        let job_id = JobId(12);
        let attempts = Arc::new(AtomicUsize::new(0));
        let entered = Arc::new(Notify::new());
        let proceed = Arc::new(Notify::new());

        let handle = task::spawn({
            let processor = Arc::clone(&fixture.processor);
            let attempts = Arc::clone(&attempts);
            let entered = Arc::clone(&entered);
            let proceed = Arc::clone(&proceed);
            async move {
                processor
                    .run_processor(arena, job_id, pathid, move |_progress, _shutdown| {
                        let attempts = Arc::clone(&attempts);
                        let entered = Arc::clone(&entered);
                        let proceed = Arc::clone(&proceed);
                        async move {
                            if attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                                entered.notify_one();
                                proceed.notified().await;
                                Err(JobError::Household(HouseholdOperationError::NoPeers))
                            } else {
                                Ok(JobStatus::Done)
                            }
                        }
                    })
                    .await
            }
        });

        // Wait until first attempt is actively running, then connect a peer
        // BEFORE the attempt returns NoPeers.
        time::timeout(Duration::from_secs(5), entered.notified()).await?;
        fixture.peer_status.connect(Fixture::peer_a());
        proceed.notify_one();

        assert_eq!(
            TransferNotification::Pending {
                arena,
                job_id,
                pathid,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Start {
                arena,
                job_id,
                pathid,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Stop {
                arena,
                job_id,
                pathid,
                status: JobStatus::NoPeers,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Pending {
                arena,
                job_id,
                pathid,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Start {
                arena,
                job_id,
                pathid,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Stop {
                arena,
                job_id,
                pathid,
                status: JobStatus::Done,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            JobStatus::Done,
            time::timeout(Duration::from_secs(5), handle).await???
        );
        assert_eq!(2, attempts.load(Ordering::SeqCst));

        Ok(())
    }

    #[tokio::test]
    async fn retries_multiple_times_across_connection_errors() -> anyhow::Result<()> {
        let mut fixture = Fixture::setup(1);
        let arena = Fixture::arena();
        let pathid = PathId(99);
        let job_id = JobId(13);
        let attempts = Arc::new(AtomicUsize::new(0));

        let handle = task::spawn({
            let processor = Arc::clone(&fixture.processor);
            let attempts = Arc::clone(&attempts);
            async move {
                processor
                    .run_processor(arena, job_id, pathid, move |_progress, _shutdown| {
                        let attempts = Arc::clone(&attempts);
                        async move {
                            match attempts.fetch_add(1, Ordering::SeqCst) {
                                0 => Err(JobError::Household(HouseholdOperationError::NoPeers)),
                                1 => {
                                    Err(JobError::Household(HouseholdOperationError::Disconnected))
                                }
                                2 => Err(JobError::Timeout),
                                3 => Ok(JobStatus::NoPeers),
                                _ => Ok(JobStatus::Done),
                            }
                        }
                    })
                    .await
            }
        });

        for _ in 0..4 {
            assert_eq!(
                TransferNotification::Pending {
                    arena,
                    job_id,
                    pathid,
                },
                fixture.next_notif().await?
            );
            assert_eq!(
                TransferNotification::Start {
                    arena,
                    job_id,
                    pathid,
                },
                fixture.next_notif().await?
            );
            assert_eq!(
                TransferNotification::Stop {
                    arena,
                    job_id,
                    pathid,
                    status: JobStatus::NoPeers,
                },
                fixture.next_notif().await?
            );
            fixture.peer_status.connect(Fixture::peer_a());
        }

        assert_eq!(
            TransferNotification::Pending {
                arena,
                job_id,
                pathid,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Start {
                arena,
                job_id,
                pathid,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Stop {
                arena,
                job_id,
                pathid,
                status: JobStatus::Done,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            JobStatus::Done,
            time::timeout(Duration::from_secs(5), handle).await???
        );
        assert_eq!(5, attempts.load(Ordering::SeqCst));

        Ok(())
    }

    #[tokio::test]
    async fn retries_if_peer_status_channel_lags() -> anyhow::Result<()> {
        let mut fixture = Fixture::setup(1);
        let arena = Fixture::arena();
        let pathid = PathId(99);
        let job_id = JobId(14);
        let attempts = Arc::new(AtomicUsize::new(0));
        let entered = Arc::new(Notify::new());
        let proceed = Arc::new(Notify::new());

        let handle = task::spawn({
            let processor = Arc::clone(&fixture.processor);
            let attempts = Arc::clone(&attempts);
            let entered = Arc::clone(&entered);
            let proceed = Arc::clone(&proceed);
            async move {
                processor
                    .run_processor(arena, job_id, pathid, move |_progress, _shutdown| {
                        let attempts = Arc::clone(&attempts);
                        let entered = Arc::clone(&entered);
                        let proceed = Arc::clone(&proceed);
                        async move {
                            if attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                                entered.notify_one();
                                proceed.notified().await;
                                Err(JobError::Household(HouseholdOperationError::NoPeers))
                            } else {
                                Ok(JobStatus::Done)
                            }
                        }
                    })
                    .await
            }
        });

        time::timeout(Duration::from_secs(5), entered.notified()).await?;
        // Overflow the peer_status broadcast channel (capacity 64) so the
        // wait_for_new_peer receiver lags; the job should still retry rather
        // than hang indefinitely.
        for _ in 0..128 {
            fixture.peer_status.disconnect(Fixture::peer_a());
        }
        proceed.notify_one();

        assert_eq!(
            TransferNotification::Pending {
                arena,
                job_id,
                pathid,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Start {
                arena,
                job_id,
                pathid,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Stop {
                arena,
                job_id,
                pathid,
                status: JobStatus::NoPeers,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Pending {
                arena,
                job_id,
                pathid,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Start {
                arena,
                job_id,
                pathid,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Stop {
                arena,
                job_id,
                pathid,
                status: JobStatus::Done,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            JobStatus::Done,
            time::timeout(Duration::from_secs(5), handle).await???
        );
        assert_eq!(2, attempts.load(Ordering::SeqCst));

        Ok(())
    }

    #[tokio::test]
    async fn peer_connected_wakes_multiple_waiting_jobs() -> anyhow::Result<()> {
        let mut fixture = Fixture::setup(2);
        let arena = Fixture::arena();
        let pathid = PathId(99);

        let mut handles = Vec::new();
        for id in [JobId(1), JobId(2)] {
            let processor = Arc::clone(&fixture.processor);
            let attempts = Arc::new(AtomicUsize::new(0));
            handles.push(task::spawn(async move {
                processor
                    .run_processor(arena, id, pathid, move |_progress, _shutdown| {
                        let attempts = Arc::clone(&attempts);
                        async move {
                            if attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                                Err(JobError::Household(HouseholdOperationError::NoPeers))
                            } else {
                                Ok(JobStatus::Done)
                            }
                        }
                    })
                    .await
            }));
        }

        // Wait until both jobs have reported Pending -> Start -> Stop(NoPeers) -> Pending.
        let mut pending_retries = 0;
        let mut stopped = [false, false];
        while pending_retries < 2 {
            match fixture.next_notif().await? {
                TransferNotification::Stop {
                    job_id,
                    status: JobStatus::NoPeers,
                    ..
                } => {
                    stopped[(job_id.0 - 1) as usize] = true;
                }
                TransferNotification::Pending { job_id, .. }
                    if stopped[(job_id.0 - 1) as usize] =>
                {
                    pending_retries += 1;
                }
                _ => {}
            }
        }
        fixture.assert_no_notif().await?;

        // A single Connected event wakes both jobs.
        fixture.peer_status.connect(Fixture::peer_a());

        for handle in handles {
            assert_eq!(
                JobStatus::Done,
                time::timeout(Duration::from_secs(5), handle).await???
            );
        }

        Ok(())
    }

    #[tokio::test]
    async fn disabled_before_start_waits_until_enabled() -> anyhow::Result<()> {
        let mut fixture = Fixture::setup(1);
        let arena = Fixture::arena();
        let pathid = PathId(99);
        let job_id = JobId(20);
        let attempts = Arc::new(AtomicUsize::new(0));

        fixture.processor.set_enabled(false);

        let handle = task::spawn({
            let processor = Arc::clone(&fixture.processor);
            let attempts = Arc::clone(&attempts);
            async move {
                processor
                    .run_processor(arena, job_id, pathid, move |_progress, _shutdown| {
                        let attempts = Arc::clone(&attempts);
                        async move {
                            attempts.fetch_add(1, Ordering::SeqCst);
                            Ok(JobStatus::Done)
                        }
                    })
                    .await
            }
        });

        assert_eq!(
            TransferNotification::Pending {
                arena,
                job_id,
                pathid,
            },
            fixture.next_notif().await?
        );
        fixture.assert_no_notif().await?;
        assert_eq!(0, attempts.load(Ordering::SeqCst));
        assert!(!handle.is_finished());

        fixture.processor.set_enabled(true);

        assert_eq!(
            TransferNotification::Start {
                arena,
                job_id,
                pathid,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Stop {
                arena,
                job_id,
                pathid,
                status: JobStatus::Done,
            },
            fixture.next_notif().await?
        );
        fixture.assert_no_notif().await?;
        assert_eq!(
            JobStatus::Done,
            time::timeout(Duration::from_secs(5), handle).await???
        );
        assert_eq!(1, attempts.load(Ordering::SeqCst));

        Ok(())
    }

    async fn assert_disabling_cancels_and_reenabling_retries(
        cancelled_result: impl Fn() -> Result<JobStatus, JobError> + Send + Sync + 'static,
    ) -> anyhow::Result<()> {
        let mut fixture = Fixture::setup(1);
        let arena = Fixture::arena();
        let job_id = JobId(21);
        let pathid = PathId(99);
        let attempts = Arc::new(AtomicUsize::new(0));
        let cancelled_result = Arc::new(cancelled_result);

        let handle = task::spawn({
            let processor = Arc::clone(&fixture.processor);
            let attempts = Arc::clone(&attempts);
            async move {
                processor
                    .run_processor(arena, job_id, pathid, move |_progress, shutdown| {
                        let attempts = Arc::clone(&attempts);
                        let cancelled_result = Arc::clone(&cancelled_result);
                        async move {
                            if attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                                shutdown.cancelled().await;
                                cancelled_result()
                            } else {
                                assert!(!shutdown.is_cancelled());
                                Ok(JobStatus::Done)
                            }
                        }
                    })
                    .await
            }
        });

        assert_eq!(
            TransferNotification::Pending {
                arena,
                job_id,
                pathid
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Start {
                arena,
                job_id,
                pathid
            },
            fixture.next_notif().await?
        );

        fixture.processor.set_enabled(false);

        assert_eq!(
            TransferNotification::Stop {
                arena,
                job_id,
                pathid,
                status: JobStatus::Cancelled,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Pending {
                arena,
                job_id,
                pathid
            },
            fixture.next_notif().await?
        );
        fixture.assert_no_notif().await?;
        assert_eq!(1, attempts.load(Ordering::SeqCst));

        fixture.processor.set_enabled(true);

        assert_eq!(
            TransferNotification::Start {
                arena,
                job_id,
                pathid
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Stop {
                arena,
                job_id,
                pathid,
                status: JobStatus::Done,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            JobStatus::Done,
            time::timeout(Duration::from_secs(5), handle).await???
        );
        assert_eq!(2, attempts.load(Ordering::SeqCst));

        Ok(())
    }

    #[tokio::test]
    async fn disabling_cancels_running_job_returning_err_cancelled() -> anyhow::Result<()> {
        assert_disabling_cancels_and_reenabling_retries(|| Err(JobError::Cancelled)).await
    }

    #[tokio::test]
    async fn disabling_cancels_running_job_returning_status_cancelled() -> anyhow::Result<()> {
        assert_disabling_cancels_and_reenabling_retries(|| Ok(JobStatus::Cancelled)).await
    }

    #[tokio::test]
    async fn multiple_disable_enable_cycles() -> anyhow::Result<()> {
        let mut fixture = Fixture::setup(1);
        let arena = Fixture::arena();
        let pathid = PathId(99);
        let job_id = JobId(22);
        let attempts = Arc::new(AtomicUsize::new(0));

        let handle = task::spawn({
            let processor = Arc::clone(&fixture.processor);
            let attempts = Arc::clone(&attempts);
            async move {
                processor
                    .run_processor(arena, job_id, pathid, move |_progress, shutdown| {
                        let attempts = Arc::clone(&attempts);
                        async move {
                            if attempts.fetch_add(1, Ordering::SeqCst) < 2 {
                                shutdown.cancelled().await;
                                Err(JobError::Cancelled)
                            } else {
                                Ok(JobStatus::Done)
                            }
                        }
                    })
                    .await
            }
        });

        for _ in 0..2 {
            assert_eq!(
                TransferNotification::Pending {
                    arena,
                    job_id,
                    pathid,
                },
                fixture.next_notif().await?
            );
            assert_eq!(
                TransferNotification::Start {
                    arena,
                    job_id,
                    pathid,
                },
                fixture.next_notif().await?
            );
            fixture.processor.set_enabled(false);
            assert_eq!(
                TransferNotification::Stop {
                    arena,
                    job_id,
                    pathid,
                    status: JobStatus::Cancelled,
                },
                fixture.next_notif().await?
            );
            fixture.processor.set_enabled(true);
        }

        assert_eq!(
            TransferNotification::Pending {
                arena,
                job_id,
                pathid,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Start {
                arena,
                job_id,
                pathid,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Stop {
                arena,
                job_id,
                pathid,
                status: JobStatus::Done,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            JobStatus::Done,
            time::timeout(Duration::from_secs(5), handle).await???
        );
        assert_eq!(3, attempts.load(Ordering::SeqCst));

        Ok(())
    }

    #[tokio::test]
    async fn redundant_set_enabled_calls_are_noops() -> anyhow::Result<()> {
        let mut fixture = Fixture::setup(1);
        let arena = Fixture::arena();
        let pathid = PathId(99);
        let job_id = JobId(23);
        let release = Arc::new(Notify::new());

        let handle = task::spawn({
            let processor = Arc::clone(&fixture.processor);
            let release = Arc::clone(&release);
            async move {
                processor
                    .run_processor(arena, job_id, pathid, move |_progress, shutdown| {
                        let release = Arc::clone(&release);
                        async move {
                            release.notified().await;
                            assert!(!shutdown.is_cancelled());
                            Ok(JobStatus::Done)
                        }
                    })
                    .await
            }
        });

        assert_eq!(
            TransferNotification::Pending {
                arena,
                job_id,
                pathid,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Start {
                arena,
                job_id,
                pathid,
            },
            fixture.next_notif().await?
        );

        // Redundant set_enabled(true) must not cancel the running job.
        fixture.processor.set_enabled(true);
        fixture.processor.set_enabled(true);
        task::yield_now().await;
        release.notify_one();

        assert_eq!(
            TransferNotification::Stop {
                arena,
                job_id,
                pathid,
                status: JobStatus::Done,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            JobStatus::Done,
            time::timeout(Duration::from_secs(5), handle).await???
        );

        // Redundant set_enabled(false) must keep processing disabled.
        fixture.processor.set_enabled(false);
        fixture.processor.set_enabled(false);

        let handle2 = task::spawn({
            let processor = Arc::clone(&fixture.processor);
            async move {
                processor
                    .run_processor(arena, JobId(24), pathid, |_progress, _shutdown| async {
                        Ok(JobStatus::Done)
                    })
                    .await
            }
        });

        assert_eq!(
            TransferNotification::Pending {
                arena,
                job_id: JobId(24),
                pathid,
            },
            fixture.next_notif().await?
        );
        fixture.assert_no_notif().await?;
        fixture.processor.set_enabled(true);
        assert_eq!(
            JobStatus::Done,
            time::timeout(Duration::from_secs(5), handle2).await???
        );
        assert_eq!(
            TransferNotification::Start {
                arena,
                job_id: JobId(24),
                pathid,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Stop {
                arena,
                job_id: JobId(24),
                pathid,
                status: JobStatus::Done,
            },
            fixture.next_notif().await?
        );

        Ok(())
    }

    #[tokio::test]
    async fn disabling_and_aborting_running_job_prevents_queued_job_from_starting()
    -> anyhow::Result<()> {
        for iter in 0..20 {
            let mut fixture = Fixture::setup(1);
            let arena = Fixture::arena();
            let pathid = PathId(99);
            let job1_id = JobId(iter * 2 + 1);
            let job2_id = JobId(iter * 2 + 2);
            let job2_runs = Arc::new(AtomicUsize::new(0));

            let handle1 = task::spawn({
                let processor = Arc::clone(&fixture.processor);
                async move {
                    processor
                        .run_processor(arena, job1_id, pathid, |_progress, _shutdown| async {
                            future::pending::<Result<JobStatus, JobError>>().await
                        })
                        .await
                }
            });

            assert_eq!(
                TransferNotification::Pending {
                    arena,
                    job_id: job1_id,
                    pathid,
                },
                fixture.next_notif().await?
            );
            assert_eq!(
                TransferNotification::Start {
                    arena,
                    job_id: job1_id,
                    pathid,
                },
                fixture.next_notif().await?
            );

            let handle2 = task::spawn({
                let processor = Arc::clone(&fixture.processor);
                let job2_runs = Arc::clone(&job2_runs);
                async move {
                    processor
                        .run_processor(arena, job2_id, pathid, move |_progress, _shutdown| {
                            let job2_runs = Arc::clone(&job2_runs);
                            async move {
                                job2_runs.fetch_add(1, Ordering::SeqCst);
                                Ok(JobStatus::Done)
                            }
                        })
                        .await
                }
            });

            assert_eq!(
                TransferNotification::Pending {
                    arena,
                    job_id: job2_id,
                    pathid,
                },
                fixture.next_notif().await?
            );

            // Let job 2 reach the permit wait.
            task::yield_now().await;
            task::yield_now().await;

            // Abort job 1 (releasing its permit) and disable processing.
            // Both limiter.acquire() and enabled_rx.wait_for(|on| !*on) become
            // ready for job 2 at the same time; job 2 must not start.
            handle1.abort();
            fixture.processor.set_enabled(false);
            let _ = handle1.await;

            assert_eq!(
                TransferNotification::Stop {
                    arena,
                    job_id: job1_id,
                    pathid,
                    status: JobStatus::Cancelled,
                },
                fixture.next_notif().await?
            );

            task::yield_now().await;
            assert_eq!(0, job2_runs.load(Ordering::SeqCst));
            assert!(!handle2.is_finished());

            // Re-enabling lets job 2 run without emitting a duplicate Pending.
            fixture.processor.set_enabled(true);
            assert_eq!(
                JobStatus::Done,
                time::timeout(Duration::from_secs(5), handle2).await???
            );
            assert_eq!(1, job2_runs.load(Ordering::SeqCst));
            assert_eq!(
                TransferNotification::Start {
                    arena,
                    job_id: job2_id,
                    pathid,
                },
                fixture.next_notif().await?
            );
            assert_eq!(
                TransferNotification::Stop {
                    arena,
                    job_id: job2_id,
                    pathid,
                    status: JobStatus::Done,
                },
                fixture.next_notif().await?
            );
        }

        Ok(())
    }

    #[tokio::test]
    async fn disabling_while_waiting_for_new_peer_delays_retry_until_enabled() -> anyhow::Result<()>
    {
        let mut fixture = Fixture::setup(1);
        let arena = Fixture::arena();
        let pathid = PathId(99);
        let job_id = JobId(25);
        let attempts = Arc::new(AtomicUsize::new(0));

        let handle = task::spawn({
            let processor = Arc::clone(&fixture.processor);
            let attempts = Arc::clone(&attempts);
            async move {
                processor
                    .run_processor(arena, job_id, pathid, move |_progress, _shutdown| {
                        let attempts = Arc::clone(&attempts);
                        async move {
                            if attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                                Err(JobError::Household(HouseholdOperationError::NoPeers))
                            } else {
                                Ok(JobStatus::Done)
                            }
                        }
                    })
                    .await
            }
        });

        assert_eq!(
            TransferNotification::Pending {
                arena,
                job_id,
                pathid,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Start {
                arena,
                job_id,
                pathid,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Stop {
                arena,
                job_id,
                pathid,
                status: JobStatus::NoPeers,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Pending {
                arena,
                job_id,
                pathid,
            },
            fixture.next_notif().await?
        );

        // Disable while waiting for a new peer, then connect a peer.
        fixture.processor.set_enabled(false);
        fixture.peer_status.connect(Fixture::peer_a());

        // Must not restart while disabled.
        fixture.assert_no_notif().await?;
        assert_eq!(1, attempts.load(Ordering::SeqCst));

        // Re-enabling immediately retries without needing another peer event.
        fixture.processor.set_enabled(true);

        assert_eq!(
            TransferNotification::Start {
                arena,
                job_id,
                pathid,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Stop {
                arena,
                job_id,
                pathid,
                status: JobStatus::Done,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            JobStatus::Done,
            time::timeout(Duration::from_secs(5), handle).await???
        );
        assert_eq!(2, attempts.load(Ordering::SeqCst));

        Ok(())
    }

    #[tokio::test]
    async fn running_job_completing_while_disabled_still_returns_done() -> anyhow::Result<()> {
        let mut fixture = Fixture::setup(1);
        let arena = Fixture::arena();
        let pathid = PathId(99);
        let job_id = JobId(26);
        let release = Arc::new(Notify::new());

        let handle = task::spawn({
            let processor = Arc::clone(&fixture.processor);
            let release = Arc::clone(&release);
            async move {
                processor
                    .run_processor(arena, job_id, pathid, move |_progress, shutdown| {
                        let release = Arc::clone(&release);
                        async move {
                            shutdown.cancelled().await;
                            release.notified().await;
                            Ok(JobStatus::Done)
                        }
                    })
                    .await
            }
        });

        assert_eq!(
            TransferNotification::Pending {
                arena,
                job_id,
                pathid,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Start {
                arena,
                job_id,
                pathid,
            },
            fixture.next_notif().await?
        );

        fixture.processor.set_enabled(false);
        release.notify_one();

        assert_eq!(
            JobStatus::Done,
            time::timeout(Duration::from_secs(5), handle).await???
        );
        assert_eq!(
            TransferNotification::Stop {
                arena,
                job_id,
                pathid,
                status: JobStatus::Done,
            },
            fixture.next_notif().await?
        );

        Ok(())
    }

    #[tokio::test]
    async fn parallelism_limits_concurrent_jobs() -> anyhow::Result<()> {
        const PARALLELISM: usize = 2;
        const JOB_COUNT: usize = 6;

        let fixture = Fixture::setup(PARALLELISM as u32);
        let arena = Fixture::arena();
        let pathid = PathId(99);
        let active = Arc::new(AtomicUsize::new(0));
        let max_active = Arc::new(AtomicUsize::new(0));
        let (started_tx, mut started_rx) = mpsc::unbounded_channel();
        let gates: Vec<Arc<Notify>> = (0..JOB_COUNT).map(|_| Arc::new(Notify::new())).collect();

        let mut handles = Vec::new();
        for (idx, gate) in gates.iter().enumerate() {
            let processor = Arc::clone(&fixture.processor);
            let active = Arc::clone(&active);
            let max_active = Arc::clone(&max_active);
            let started_tx = started_tx.clone();
            let gate = Arc::clone(gate);
            handles.push(task::spawn(async move {
                processor
                    .run_processor(
                        arena,
                        JobId(idx as u64 + 1),
                        pathid,
                        move |_progress, _shutdown| {
                            let active = Arc::clone(&active);
                            let max_active = Arc::clone(&max_active);
                            let started_tx = started_tx.clone();
                            let gate = Arc::clone(&gate);
                            async move {
                                let cur = active.fetch_add(1, Ordering::SeqCst) + 1;
                                max_active.fetch_max(cur, Ordering::SeqCst);
                                let _ = started_tx.send(idx);
                                gate.notified().await;
                                active.fetch_sub(1, Ordering::SeqCst);
                                Ok(JobStatus::Done)
                            }
                        },
                    )
                    .await
            }));
        }

        // First PARALLELISM jobs must start concurrently.
        let mut running = Vec::new();
        for _ in 0..PARALLELISM {
            let idx = time::timeout(Duration::from_secs(5), started_rx.recv())
                .await?
                .expect("expected job to start");
            running.push(idx);
        }
        assert_eq!(PARALLELISM, active.load(Ordering::SeqCst));

        // No additional job may start while all permits are held.
        assert!(
            time::timeout(Duration::from_millis(50), started_rx.recv())
                .await
                .is_err()
        );

        // Release one job at a time and verify a waiting job replaces it.
        for _ in PARALLELISM..JOB_COUNT {
            let finished_idx = running.remove(0);
            gates[finished_idx].notify_one();

            let next_idx = time::timeout(Duration::from_secs(5), started_rx.recv())
                .await?
                .expect("expected next job to start");
            running.push(next_idx);
            assert!(active.load(Ordering::SeqCst) <= PARALLELISM);
        }

        // Release the remaining running jobs.
        for idx in running {
            gates[idx].notify_one();
        }

        for handle in handles {
            assert_eq!(
                JobStatus::Done,
                time::timeout(Duration::from_secs(5), handle).await???
            );
        }
        assert_eq!(0, active.load(Ordering::SeqCst));
        assert_eq!(PARALLELISM, max_active.load(Ordering::SeqCst));

        Ok(())
    }

    #[tokio::test]
    async fn permit_released_while_waiting_for_new_peer() -> anyhow::Result<()> {
        let mut fixture = Fixture::setup(1);
        let arena = Fixture::arena();
        let pathid = PathId(99);
        let attempts1 = Arc::new(AtomicUsize::new(0));

        let handle1 = task::spawn({
            let processor = Arc::clone(&fixture.processor);
            let attempts1 = Arc::clone(&attempts1);
            async move {
                processor
                    .run_processor(arena, JobId(1), pathid, move |_progress, _shutdown| {
                        let attempts1 = Arc::clone(&attempts1);
                        async move {
                            if attempts1.fetch_add(1, Ordering::SeqCst) == 0 {
                                Err(JobError::Household(HouseholdOperationError::NoPeers))
                            } else {
                                Ok(JobStatus::Done)
                            }
                        }
                    })
                    .await
            }
        });

        assert_eq!(
            TransferNotification::Pending {
                arena,
                job_id: JobId(1),
                pathid,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Start {
                arena,
                job_id: JobId(1),
                pathid,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Stop {
                arena,
                job_id: JobId(1),
                pathid,
                status: JobStatus::NoPeers,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Pending {
                arena,
                job_id: JobId(1),
                pathid,
            },
            fixture.next_notif().await?
        );

        // Job 2 must be able to run immediately even though parallelism == 1
        // and job 1 is still waiting for a new peer.
        let status2 = time::timeout(
            Duration::from_secs(5),
            fixture.processor.run_processor(
                arena,
                JobId(2),
                pathid,
                |_progress, _shutdown| async { Ok(JobStatus::Done) },
            ),
        )
        .await??;
        assert_eq!(JobStatus::Done, status2);

        assert_eq!(
            TransferNotification::Pending {
                arena,
                job_id: JobId(2),
                pathid,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Start {
                arena,
                job_id: JobId(2),
                pathid,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Stop {
                arena,
                job_id: JobId(2),
                pathid,
                status: JobStatus::Done,
            },
            fixture.next_notif().await?
        );

        // Connecting a peer lets job 1 finish.
        fixture.peer_status.connect(Fixture::peer_a());
        assert_eq!(
            JobStatus::Done,
            time::timeout(Duration::from_secs(5), handle1).await???
        );
        assert_eq!(
            TransferNotification::Start {
                arena,
                job_id: JobId(1),
                pathid,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Stop {
                arena,
                job_id: JobId(1),
                pathid,
                status: JobStatus::Done,
            },
            fixture.next_notif().await?
        );

        Ok(())
    }

    #[tokio::test]
    async fn aborting_running_job_sends_cancelled_and_releases_permit() -> anyhow::Result<()> {
        let mut fixture = Fixture::setup(1);
        let arena = Fixture::arena();
        let pathid = PathId(99);
        let barrier = Arc::new(Barrier::new(2));

        let handle1 = task::spawn({
            let processor = Arc::clone(&fixture.processor);
            let barrier = Arc::clone(&barrier);
            async move {
                processor
                    .run_processor(arena, JobId(1), pathid, move |_progress, _shutdown| {
                        let barrier = Arc::clone(&barrier);
                        async move {
                            barrier.wait().await;
                            future::pending::<Result<JobStatus, JobError>>().await
                        }
                    })
                    .await
            }
        });

        time::timeout(Duration::from_secs(5), barrier.wait()).await?;
        assert_eq!(
            TransferNotification::Pending {
                arena,
                job_id: JobId(1),
                pathid,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Start {
                arena,
                job_id: JobId(1),
                pathid,
            },
            fixture.next_notif().await?
        );

        handle1.abort();
        let join_err = handle1.await.expect_err("expected task cancellation");
        assert!(join_err.is_cancelled());

        assert_eq!(
            TransferNotification::Stop {
                arena,
                job_id: JobId(1),
                pathid,
                status: JobStatus::Cancelled,
            },
            fixture.next_notif().await?
        );

        // Permit must have been released so job 2 can run immediately.
        let status2 = time::timeout(
            Duration::from_secs(5),
            fixture.processor.run_processor(
                arena,
                JobId(2),
                pathid,
                |_progress, _shutdown| async { Ok(JobStatus::Done) },
            ),
        )
        .await??;
        assert_eq!(JobStatus::Done, status2);

        assert_eq!(
            TransferNotification::Pending {
                arena,
                job_id: JobId(2),
                pathid,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Start {
                arena,
                job_id: JobId(2),
                pathid,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Stop {
                arena,
                job_id: JobId(2),
                pathid,
                status: JobStatus::Done,
            },
            fixture.next_notif().await?
        );

        Ok(())
    }

    #[tokio::test]
    async fn aborting_disabled_job_sends_pending_and_idle() -> anyhow::Result<()> {
        let mut fixture = Fixture::setup(1);
        let arena = Fixture::arena();
        let pathid = PathId(99);
        fixture.processor.set_enabled(false);

        let handle = task::spawn({
            let processor = Arc::clone(&fixture.processor);
            async move {
                processor
                    .run_processor(arena, JobId(1), pathid, |_progress, _shutdown| async {
                        Ok(JobStatus::Done)
                    })
                    .await
            }
        });

        assert_eq!(
            TransferNotification::Pending {
                arena,
                job_id: JobId(1),
                pathid,
            },
            fixture.next_notif().await?
        );

        handle.abort();
        let join_err = handle.await.expect_err("expected task cancellation");
        assert!(join_err.is_cancelled());

        assert_eq!(
            TransferNotification::Idle {
                arena,
                job_id: JobId(1),
                pathid,
            },
            fixture.next_notif().await?
        );
        fixture.assert_no_notif().await?;

        Ok(())
    }

    #[tokio::test]
    async fn aborting_job_waiting_for_permit_sends_pending_and_idle() -> anyhow::Result<()> {
        let mut fixture = Fixture::setup(1);
        let arena = Fixture::arena();
        let pathid = PathId(99);
        let release1 = Arc::new(Notify::new());

        let handle1 = task::spawn({
            let processor = Arc::clone(&fixture.processor);
            let release1 = Arc::clone(&release1);
            async move {
                processor
                    .run_processor(arena, JobId(1), pathid, move |_progress, _shutdown| {
                        let release1 = Arc::clone(&release1);
                        async move {
                            release1.notified().await;
                            Ok(JobStatus::Done)
                        }
                    })
                    .await
            }
        });

        assert_eq!(
            TransferNotification::Pending {
                arena,
                job_id: JobId(1),
                pathid,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Start {
                arena,
                job_id: JobId(1),
                pathid,
            },
            fixture.next_notif().await?
        );

        let handle2 = task::spawn({
            let processor = Arc::clone(&fixture.processor);
            async move {
                processor
                    .run_processor(arena, JobId(2), pathid, |_progress, _shutdown| async {
                        Ok(JobStatus::Done)
                    })
                    .await
            }
        });

        assert_eq!(
            TransferNotification::Pending {
                arena,
                job_id: JobId(2),
                pathid,
            },
            fixture.next_notif().await?
        );
        task::yield_now().await;
        handle2.abort();
        let join_err = handle2.await.expect_err("expected task cancellation");
        assert!(join_err.is_cancelled());

        assert_eq!(
            TransferNotification::Idle {
                arena,
                job_id: JobId(2),
                pathid,
            },
            fixture.next_notif().await?
        );

        release1.notify_one();
        assert_eq!(
            JobStatus::Done,
            time::timeout(Duration::from_secs(5), handle1).await???
        );
        assert_eq!(
            TransferNotification::Stop {
                arena,
                job_id: JobId(1),
                pathid,
                status: JobStatus::Done,
            },
            fixture.next_notif().await?
        );
        fixture.assert_no_notif().await?;

        Ok(())
    }

    #[tokio::test]
    async fn aborting_job_waiting_for_new_peer_sends_idle_not_duplicate_stop() -> anyhow::Result<()>
    {
        let mut fixture = Fixture::setup(1);
        let arena = Fixture::arena();
        let pathid = PathId(99);

        let handle = task::spawn({
            let processor = Arc::clone(&fixture.processor);
            async move {
                processor
                    .run_processor(arena, JobId(1), pathid, |_progress, _shutdown| async {
                        Err(JobError::Household(HouseholdOperationError::NoPeers))
                    })
                    .await
            }
        });

        assert_eq!(
            TransferNotification::Pending {
                arena,
                job_id: JobId(1),
                pathid,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Start {
                arena,
                job_id: JobId(1),
                pathid,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Stop {
                arena,
                job_id: JobId(1),
                pathid,
                status: JobStatus::NoPeers,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Pending {
                arena,
                job_id: JobId(1),
                pathid,
            },
            fixture.next_notif().await?
        );

        handle.abort();
        let join_err = handle.await.expect_err("expected task cancellation");
        assert!(join_err.is_cancelled());

        assert_eq!(
            TransferNotification::Idle {
                arena,
                job_id: JobId(1),
                pathid,
            },
            fixture.next_notif().await?
        );
        fixture.assert_no_notif().await?;

        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_jobs_survive_disable_enable_and_peer_reconnect() -> anyhow::Result<()> {
        const PARALLELISM: usize = 2;
        const JOB_COUNT: usize = 8;

        let fixture = Fixture::setup(PARALLELISM as u32);
        let arena = Fixture::arena();
        let pathid = PathId(99);
        let active = Arc::new(AtomicUsize::new(0));
        let max_active = Arc::new(AtomicUsize::new(0));

        let collector_stop = CancellationToken::new();
        let collector = task::spawn({
            let mut rx = fixture.processor.subscribe();
            let stop = collector_stop.clone();
            async move {
                let mut notifs = Vec::new();
                loop {
                    tokio::select! {
                        res = rx.recv() => {
                            match res {
                                Ok(n) => notifs.push(n),
                                Err(broadcast::error::RecvError::Closed) => break,
                                Err(broadcast::error::RecvError::Lagged(n)) => {
                                    panic!("notification collector lagged by {n}");
                                }
                            }
                        }
                        _ = stop.cancelled() => {
                            while let Ok(n) = rx.try_recv() {
                                notifs.push(n);
                            }
                            break;
                        }
                    }
                }
                notifs
            }
        });
        // Unused receiver on fixture; drop it so only collector tracks events.
        drop(fixture.notif_rx);

        let mut handles = Vec::new();
        let mut expected_jobs = Vec::new();
        for idx in 0..JOB_COUNT {
            let processor = Arc::clone(&fixture.processor);
            let active = Arc::clone(&active);
            let max_active = Arc::clone(&max_active);
            let attempts = Arc::new(AtomicUsize::new(0));
            let job_id = JobId(idx as u64 + 1);
            expected_jobs.push((arena, job_id));
            handles.push(task::spawn(async move {
                processor
                    .run_processor(arena, job_id, pathid, move |_progress, shutdown| {
                        let active = Arc::clone(&active);
                        let max_active = Arc::clone(&max_active);
                        let attempts = Arc::clone(&attempts);
                        async move {
                            let cur = active.fetch_add(1, Ordering::SeqCst) + 1;
                            max_active.fetch_max(cur, Ordering::SeqCst);

                            let res = match attempts.fetch_add(1, Ordering::SeqCst) {
                                0 => Err(JobError::Household(HouseholdOperationError::NoPeers)),
                                _ => tokio::select! {
                                    _ = shutdown.cancelled() => Err(JobError::Cancelled),
                                    _ = time::sleep(Duration::from_millis(5)) => Ok(JobStatus::Done),
                                },
                            };

                            active.fetch_sub(1, Ordering::SeqCst);
                            res
                        }
                    })
                    .await
            }));
        }

        // Toggle enabled state and connect peers until all jobs finish.
        let driver = task::spawn({
            let processor = Arc::clone(&fixture.processor);
            let peer_status = fixture.peer_status.clone();
            async move {
                for i in 0..10 {
                    time::sleep(Duration::from_millis(10)).await;
                    if i % 3 == 0 {
                        processor.set_enabled(false);
                        time::sleep(Duration::from_millis(5)).await;
                        processor.set_enabled(true);
                    }
                    peer_status.connect(Fixture::peer_a());
                }
            }
        });

        for handle in handles {
            assert_eq!(
                JobStatus::Done,
                time::timeout(Duration::from_secs(5), handle).await???
            );
        }
        driver.abort();
        let _ = driver.await;

        collector_stop.cancel();
        let notifs = time::timeout(Duration::from_secs(5), collector).await??;
        assert_valid_transitions(&notifs, &expected_jobs)?;

        assert_eq!(0, active.load(Ordering::SeqCst));
        assert!(max_active.load(Ordering::SeqCst) <= PARALLELISM);

        Ok(())
    }

    #[tokio::test]
    async fn is_enabled_reflects_initial_and_updated_state() {
        let enabled_fixture = Fixture::setup_with_enabled(true, 1);
        assert!(enabled_fixture.processor.is_enabled());
        enabled_fixture.processor.set_enabled(false);
        assert!(!enabled_fixture.processor.is_enabled());
        enabled_fixture.processor.set_enabled(true);
        assert!(enabled_fixture.processor.is_enabled());

        let disabled_fixture = Fixture::setup_with_enabled(false, 1);
        assert!(!disabled_fixture.processor.is_enabled());
        disabled_fixture.processor.set_enabled(false);
        assert!(!disabled_fixture.processor.is_enabled());
        disabled_fixture.processor.set_enabled(true);
        assert!(disabled_fixture.processor.is_enabled());
    }

    #[tokio::test]
    async fn starts_disabled_waits_until_enabled() -> anyhow::Result<()> {
        let mut fixture = Fixture::setup_with_enabled(false, 1);
        let arena = Fixture::arena();
        let pathid = PathId(99);
        let job_id = JobId(30);
        let attempts = Arc::new(AtomicUsize::new(0));

        assert!(!fixture.processor.is_enabled());

        let handle = task::spawn({
            let processor = Arc::clone(&fixture.processor);
            let attempts = Arc::clone(&attempts);
            async move {
                processor
                    .run_processor(arena, job_id, pathid, move |_progress, _shutdown| {
                        let attempts = Arc::clone(&attempts);
                        async move {
                            attempts.fetch_add(1, Ordering::SeqCst);
                            Ok(JobStatus::Done)
                        }
                    })
                    .await
            }
        });

        assert_eq!(
            TransferNotification::Pending {
                arena,
                job_id,
                pathid,
            },
            fixture.next_notif().await?
        );
        fixture.assert_no_notif().await?;
        assert_eq!(0, attempts.load(Ordering::SeqCst));
        assert!(!handle.is_finished());

        fixture.processor.set_enabled(true);
        assert!(fixture.processor.is_enabled());

        assert_eq!(
            TransferNotification::Start {
                arena,
                job_id,
                pathid,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Stop {
                arena,
                job_id,
                pathid,
                status: JobStatus::Done,
            },
            fixture.next_notif().await?
        );
        fixture.assert_no_notif().await?;
        assert_eq!(
            JobStatus::Done,
            time::timeout(Duration::from_secs(5), handle).await???
        );
        assert_eq!(1, attempts.load(Ordering::SeqCst));

        Ok(())
    }

    #[tokio::test]
    async fn zero_parallelism_never_starts_jobs() -> anyhow::Result<()> {
        let mut fixture = Fixture::setup(0);
        let arena = Fixture::arena();
        let pathid = PathId(99);
        let job_id = JobId(31);
        let attempts = Arc::new(AtomicUsize::new(0));

        let handle = task::spawn({
            let processor = Arc::clone(&fixture.processor);
            let attempts = Arc::clone(&attempts);
            async move {
                processor
                    .run_processor(arena, job_id, pathid, move |_progress, _shutdown| {
                        let attempts = Arc::clone(&attempts);
                        async move {
                            attempts.fetch_add(1, Ordering::SeqCst);
                            Ok(JobStatus::Done)
                        }
                    })
                    .await
            }
        });

        assert_eq!(
            TransferNotification::Pending {
                arena,
                job_id,
                pathid,
            },
            fixture.next_notif().await?
        );
        fixture.assert_no_notif().await?;
        assert_eq!(0, attempts.load(Ordering::SeqCst));
        assert!(!handle.is_finished());

        handle.abort();
        let join_err = handle.await.expect_err("expected task cancellation");
        assert!(join_err.is_cancelled());
        assert_eq!(
            TransferNotification::Idle {
                arena,
                job_id,
                pathid,
            },
            fixture.next_notif().await?
        );
        fixture.assert_no_notif().await?;

        Ok(())
    }

    async fn assert_unexpected_cancellation_does_not_retry(
        cancelled_result: impl Fn() -> Result<JobStatus, JobError> + Send + Sync + 'static,
    ) -> anyhow::Result<()> {
        let mut fixture = Fixture::setup(1);
        let arena = Fixture::arena();
        let job_id = JobId(32);
        let pathid = PathId(99);
        let attempts = Arc::new(AtomicUsize::new(0));

        let status = fixture
            .processor
            .run_processor(arena, job_id, pathid, {
                let attempts = Arc::clone(&attempts);
                move |_progress, shutdown| {
                    let attempts = Arc::clone(&attempts);
                    let res = cancelled_result();
                    async move {
                        assert!(!shutdown.is_cancelled());
                        attempts.fetch_add(1, Ordering::SeqCst);
                        res
                    }
                }
            })
            .await?;

        assert_eq!(JobStatus::Cancelled, status);
        assert_eq!(1, attempts.load(Ordering::SeqCst));
        assert_eq!(
            TransferNotification::Pending {
                arena,
                job_id,
                pathid
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Start {
                arena,
                job_id,
                pathid
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Stop {
                arena,
                job_id,
                pathid,
                status: JobStatus::Cancelled,
            },
            fixture.next_notif().await?
        );
        fixture.assert_no_notif().await?;

        Ok(())
    }

    #[tokio::test]
    async fn unexpected_err_cancelled_does_not_retry() -> anyhow::Result<()> {
        assert_unexpected_cancellation_does_not_retry(|| Err(JobError::Cancelled)).await
    }

    #[tokio::test]
    async fn unexpected_status_cancelled_does_not_retry() -> anyhow::Result<()> {
        assert_unexpected_cancellation_does_not_retry(|| Ok(JobStatus::Cancelled)).await
    }

    #[tokio::test]
    async fn aborting_running_job_cancels_shutdown_token() -> anyhow::Result<()> {
        let mut fixture = Fixture::setup(1);
        let arena = Fixture::arena();
        let pathid = PathId(99);
        let job_id = JobId(34);
        let (token_tx, token_rx) = oneshot::channel();
        let token_tx = Arc::new(Mutex::new(Some(token_tx)));

        let handle = task::spawn({
            let processor = Arc::clone(&fixture.processor);
            let token_tx = Arc::clone(&token_tx);
            async move {
                processor
                    .run_processor(arena, job_id, pathid, move |_progress, shutdown| {
                        let token_tx = Arc::clone(&token_tx);
                        async move {
                            if let Some(tx) = token_tx.lock().unwrap().take() {
                                let _ = tx.send(shutdown);
                            }
                            future::pending::<Result<JobStatus, JobError>>().await
                        }
                    })
                    .await
            }
        });

        let shutdown = time::timeout(Duration::from_secs(5), token_rx).await??;
        assert!(!shutdown.is_cancelled());
        assert_eq!(
            TransferNotification::Pending {
                arena,
                job_id,
                pathid,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Start {
                arena,
                job_id,
                pathid,
            },
            fixture.next_notif().await?
        );

        handle.abort();
        let join_err = handle.await.expect_err("expected task cancellation");
        assert!(join_err.is_cancelled());

        assert!(shutdown.is_cancelled());
        assert_eq!(
            TransferNotification::Stop {
                arena,
                job_id,
                pathid,
                status: JobStatus::Cancelled,
            },
            fixture.next_notif().await?
        );

        Ok(())
    }

    #[tokio::test]
    async fn aborting_one_running_job_does_not_cancel_other_running_job() -> anyhow::Result<()> {
        let fixture = Fixture::setup(2);
        let arena = Fixture::arena();
        let pathid = PathId(99);
        let started = Arc::new(Barrier::new(3));
        let release2 = Arc::new(Notify::new());

        let handle1 = task::spawn({
            let processor = Arc::clone(&fixture.processor);
            let started = Arc::clone(&started);
            async move {
                processor
                    .run_processor(arena, JobId(35), pathid, move |_progress, _shutdown| {
                        let started = Arc::clone(&started);
                        async move {
                            started.wait().await;
                            future::pending::<Result<JobStatus, JobError>>().await
                        }
                    })
                    .await
            }
        });

        let handle2 = task::spawn({
            let processor = Arc::clone(&fixture.processor);
            let started = Arc::clone(&started);
            let release2 = Arc::clone(&release2);
            async move {
                processor
                    .run_processor(arena, JobId(36), pathid, move |_progress, shutdown| {
                        let started = Arc::clone(&started);
                        let release2 = Arc::clone(&release2);
                        async move {
                            started.wait().await;
                            release2.notified().await;
                            assert!(!shutdown.is_cancelled());
                            Ok(JobStatus::Done)
                        }
                    })
                    .await
            }
        });

        time::timeout(Duration::from_secs(5), started.wait()).await?;

        handle1.abort();
        let join_err = handle1.await.expect_err("expected task cancellation");
        assert!(join_err.is_cancelled());

        release2.notify_one();
        assert_eq!(
            JobStatus::Done,
            time::timeout(Duration::from_secs(5), handle2).await???
        );

        Ok(())
    }

    #[tokio::test]
    async fn rapid_disable_enable_cancels_running_job() -> anyhow::Result<()> {
        let mut fixture = Fixture::setup(1);
        let arena = Fixture::arena();
        let pathid = PathId(99);
        let job_id = JobId(37);
        let attempts = Arc::new(AtomicUsize::new(0));
        let entered = Arc::new(Notify::new());

        let handle = task::spawn({
            let processor = Arc::clone(&fixture.processor);
            let attempts = Arc::clone(&attempts);
            let entered = Arc::clone(&entered);
            async move {
                processor
                    .run_processor(arena, job_id, pathid, move |_progress, shutdown| {
                        let attempts = Arc::clone(&attempts);
                        let entered = Arc::clone(&entered);
                        async move {
                            if attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                                entered.notify_one();
                                shutdown.cancelled().await;
                                Err(JobError::Cancelled)
                            } else {
                                assert!(!shutdown.is_cancelled());
                                Ok(JobStatus::Done)
                            }
                        }
                    })
                    .await
            }
        });

        time::timeout(Duration::from_secs(5), entered.notified()).await?;

        // Disable and immediately re-enable without yielding; the running job's
        // shutdown token must still be cancelled and retried with a fresh token.
        fixture.processor.set_enabled(false);
        fixture.processor.set_enabled(true);

        assert_eq!(
            JobStatus::Done,
            time::timeout(Duration::from_secs(5), handle).await???
        );
        assert_eq!(2, attempts.load(Ordering::SeqCst));
        assert_eq!(
            TransferNotification::Pending {
                arena,
                job_id,
                pathid,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Start {
                arena,
                job_id,
                pathid,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Stop {
                arena,
                job_id,
                pathid,
                status: JobStatus::Cancelled,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Pending {
                arena,
                job_id,
                pathid,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Start {
                arena,
                job_id,
                pathid,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Stop {
                arena,
                job_id,
                pathid,
                status: JobStatus::Done,
            },
            fixture.next_notif().await?
        );

        Ok(())
    }

    #[tokio::test]
    async fn closed_peer_status_channel_waits_until_aborted() -> anyhow::Result<()> {
        let mut fixture = Fixture::setup(1);
        let arena = Fixture::arena();
        let pathid = PathId(99);
        let job_id = JobId(38);
        let attempts = Arc::new(AtomicUsize::new(0));

        fixture.peer_status.close();

        let handle = task::spawn({
            let processor = Arc::clone(&fixture.processor);
            let attempts = Arc::clone(&attempts);
            async move {
                processor
                    .run_processor(arena, job_id, pathid, move |_progress, _shutdown| {
                        let attempts = Arc::clone(&attempts);
                        async move {
                            attempts.fetch_add(1, Ordering::SeqCst);
                            Err(JobError::Household(HouseholdOperationError::NoPeers))
                        }
                    })
                    .await
            }
        });

        assert_eq!(
            TransferNotification::Pending {
                arena,
                job_id,
                pathid,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Start {
                arena,
                job_id,
                pathid,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Stop {
                arena,
                job_id,
                pathid,
                status: JobStatus::NoPeers,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Pending {
                arena,
                job_id,
                pathid,
            },
            fixture.next_notif().await?
        );
        fixture.assert_no_notif().await?;
        assert_eq!(1, attempts.load(Ordering::SeqCst));
        assert!(!handle.is_finished());

        handle.abort();
        let join_err = handle.await.expect_err("expected task cancellation");
        assert!(join_err.is_cancelled());
        assert_eq!(
            TransferNotification::Idle {
                arena,
                job_id,
                pathid,
            },
            fixture.next_notif().await?
        );
        fixture.assert_no_notif().await?;

        Ok(())
    }

    #[tokio::test]
    async fn aborting_job_disabled_while_waiting_for_permit_sends_single_pending_and_idle()
    -> anyhow::Result<()> {
        let mut fixture = Fixture::setup(1);
        let arena = Fixture::arena();
        let pathid = PathId(99);
        let job_id = JobId(39);

        // Hold the sole permit so the job stays pending waiting for a permit.
        let holder = Arc::clone(&fixture.processor);
        let _permit = holder.limiter.acquire().await?;

        let handle = task::spawn({
            let processor = Arc::clone(&fixture.processor);
            async move {
                processor
                    .run_processor(arena, job_id, pathid, |_progress, _shutdown| async {
                        Ok(JobStatus::Done)
                    })
                    .await
            }
        });

        assert_eq!(
            TransferNotification::Pending {
                arena,
                job_id,
                pathid,
            },
            fixture.next_notif().await?
        );
        task::yield_now().await;

        // Disabling while pending must not send Idle or a duplicate Pending.
        fixture.processor.set_enabled(false);
        fixture.assert_no_notif().await?;

        // Aborting while disabled must send Idle.
        handle.abort();
        let join_err = handle.await.expect_err("expected task cancellation");
        assert!(join_err.is_cancelled());

        assert_eq!(
            TransferNotification::Idle {
                arena,
                job_id,
                pathid,
            },
            fixture.next_notif().await?
        );
        fixture.assert_no_notif().await?;

        Ok(())
    }

    #[tokio::test]
    async fn aborting_job_waiting_after_disable_sends_pending_and_idle() -> anyhow::Result<()> {
        let mut fixture = Fixture::setup(1);
        let arena = Fixture::arena();
        let pathid = PathId(99);
        let job_id = JobId(40);

        let handle = task::spawn({
            let processor = Arc::clone(&fixture.processor);
            async move {
                processor
                    .run_processor(arena, job_id, pathid, |_progress, shutdown| async move {
                        shutdown.cancelled().await;
                        Err(JobError::Cancelled)
                    })
                    .await
            }
        });

        assert_eq!(
            TransferNotification::Pending {
                arena,
                job_id,
                pathid,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Start {
                arena,
                job_id,
                pathid,
            },
            fixture.next_notif().await?
        );

        fixture.processor.set_enabled(false);
        assert_eq!(
            TransferNotification::Stop {
                arena,
                job_id,
                pathid,
                status: JobStatus::Cancelled,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Pending {
                arena,
                job_id,
                pathid,
            },
            fixture.next_notif().await?
        );
        fixture.assert_no_notif().await?;

        handle.abort();
        let join_err = handle.await.expect_err("expected task cancellation");
        assert!(join_err.is_cancelled());
        assert_eq!(
            TransferNotification::Idle {
                arena,
                job_id,
                pathid,
            },
            fixture.next_notif().await?
        );
        fixture.assert_no_notif().await?;

        Ok(())
    }

    #[tokio::test]
    async fn aborting_retrying_job_after_no_peers_while_waiting_for_permit_sends_idle()
    -> anyhow::Result<()> {
        let mut fixture = Fixture::setup(1);
        let arena = Fixture::arena();
        let pathid = PathId(99);
        let job_id = JobId(41);

        let handle = task::spawn({
            let processor = Arc::clone(&fixture.processor);
            async move {
                processor
                    .run_processor(arena, job_id, pathid, |_progress, _shutdown| async {
                        Err(JobError::Household(HouseholdOperationError::NoPeers))
                    })
                    .await
            }
        });

        assert_eq!(
            TransferNotification::Pending {
                arena,
                job_id,
                pathid,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Start {
                arena,
                job_id,
                pathid,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Stop {
                arena,
                job_id,
                pathid,
                status: JobStatus::NoPeers,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Pending {
                arena,
                job_id,
                pathid,
            },
            fixture.next_notif().await?
        );

        // Hold the sole permit so the retry stays in Pending state after a peer connects.
        let holder = Arc::clone(&fixture.processor);
        let _permit = holder.limiter.acquire().await?;
        fixture.peer_status.connect(Fixture::peer_a());

        fixture.assert_no_notif().await?;

        handle.abort();
        let join_err = handle.await.expect_err("expected task cancellation");
        assert!(join_err.is_cancelled());

        assert_eq!(
            TransferNotification::Idle {
                arena,
                job_id,
                pathid,
            },
            fixture.next_notif().await?
        );
        fixture.assert_no_notif().await?;

        Ok(())
    }

    #[tokio::test]
    async fn aborting_retrying_job_after_disable_while_waiting_for_permit_sends_idle()
    -> anyhow::Result<()> {
        let mut fixture = Fixture::setup(1);
        let arena = Fixture::arena();
        let pathid = PathId(99);
        let job_id = JobId(42);

        let handle = task::spawn({
            let processor = Arc::clone(&fixture.processor);
            async move {
                processor
                    .run_processor(arena, job_id, pathid, |_progress, shutdown| async move {
                        shutdown.cancelled().await;
                        Err(JobError::Cancelled)
                    })
                    .await
            }
        });

        assert_eq!(
            TransferNotification::Pending {
                arena,
                job_id,
                pathid,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Start {
                arena,
                job_id,
                pathid,
            },
            fixture.next_notif().await?
        );

        fixture.processor.set_enabled(false);
        assert_eq!(
            TransferNotification::Stop {
                arena,
                job_id,
                pathid,
                status: JobStatus::Cancelled,
            },
            fixture.next_notif().await?
        );
        assert_eq!(
            TransferNotification::Pending {
                arena,
                job_id,
                pathid,
            },
            fixture.next_notif().await?
        );

        // Hold the sole permit so the retry stays in Pending state after re-enabling.
        let holder = Arc::clone(&fixture.processor);
        let _permit = holder.limiter.acquire().await?;
        fixture.processor.set_enabled(true);

        fixture.assert_no_notif().await?;

        handle.abort();
        let join_err = handle.await.expect_err("expected task cancellation");
        assert!(join_err.is_cancelled());

        assert_eq!(
            TransferNotification::Idle {
                arena,
                job_id,
                pathid,
            },
            fixture.next_notif().await?
        );
        fixture.assert_no_notif().await?;

        Ok(())
    }

    #[tokio::test]
    async fn closing_limiter_abandons_pending_job_with_idle() -> anyhow::Result<()> {
        let mut fixture = Fixture::setup(0);
        let arena = Fixture::arena();
        let pathid = PathId(99);
        let job_id = JobId(43);

        let handle = task::spawn({
            let processor = Arc::clone(&fixture.processor);
            async move {
                processor
                    .run_processor(arena, job_id, pathid, |_progress, _shutdown| async {
                        Ok(JobStatus::Done)
                    })
                    .await
            }
        });

        assert_eq!(
            TransferNotification::Pending {
                arena,
                job_id,
                pathid,
            },
            fixture.next_notif().await?
        );
        task::yield_now().await;

        fixture.processor.limiter.close();

        let res = time::timeout(Duration::from_secs(5), handle).await??;
        assert!(res.is_err());

        assert_eq!(
            TransferNotification::Idle {
                arena,
                job_id,
                pathid,
            },
            fixture.next_notif().await?
        );
        fixture.assert_no_notif().await?;

        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_jobs_with_aborts_maintain_valid_notification_transitions()
    -> anyhow::Result<()> {
        const PARALLELISM: usize = 2;
        const JOB_COUNT: usize = 12;

        let fixture = Fixture::setup(PARALLELISM as u32);
        let arena = Fixture::arena();
        let pathid = PathId(99);

        let collector_stop = CancellationToken::new();
        let collector = task::spawn({
            let mut rx = fixture.processor.subscribe();
            let stop = collector_stop.clone();
            async move {
                let mut notifs = Vec::new();
                loop {
                    tokio::select! {
                        res = rx.recv() => {
                            match res {
                                Ok(n) => notifs.push(n),
                                Err(broadcast::error::RecvError::Closed) => break,
                                Err(broadcast::error::RecvError::Lagged(n)) => {
                                    panic!("notification collector lagged by {n}");
                                }
                            }
                        }
                        _ = stop.cancelled() => {
                            while let Ok(n) = rx.try_recv() {
                                notifs.push(n);
                            }
                            break;
                        }
                    }
                }
                notifs
            }
        });
        drop(fixture.notif_rx);

        let mut handles = Vec::new();
        for idx in 0..JOB_COUNT {
            let processor = Arc::clone(&fixture.processor);
            let attempts = Arc::new(AtomicUsize::new(0));
            let job_id = JobId(idx as u64 + 1);
            handles.push(task::spawn(async move {
                processor
                    .run_processor(arena, job_id, pathid, move |_progress, shutdown| {
                        let attempts = Arc::clone(&attempts);
                        async move {
                            match attempts.fetch_add(1, Ordering::SeqCst) {
                                0 => Err(JobError::Household(HouseholdOperationError::NoPeers)),
                                _ => tokio::select! {
                                    _ = shutdown.cancelled() => Err(JobError::Cancelled),
                                    _ = time::sleep(Duration::from_millis(10)) => Ok(JobStatus::Done),
                                },
                            }
                        }
                    })
                    .await
            }));
        }

        // Toggle enabled state, connect peers, and abort a subset of jobs at
        // different points in their lifecycle (pending, running, waiting).
        for i in 0..6 {
            time::sleep(Duration::from_millis(5)).await;
            if i == 1 {
                fixture.processor.set_enabled(false);
            } else if i == 3 {
                fixture.processor.set_enabled(true);
            }
            if i % 2 == 0 {
                fixture.peer_status.connect(Fixture::peer_a());
            }
            if i < 4 {
                handles[i * 3].abort();
            }
        }
        fixture.processor.set_enabled(true);
        fixture.peer_status.connect(Fixture::peer_a());

        for (idx, handle) in handles.into_iter().enumerate() {
            if idx % 3 == 0 {
                let _ = handle.await;
            } else {
                assert_eq!(
                    JobStatus::Done,
                    time::timeout(Duration::from_secs(5), handle).await???
                );
            }
        }

        collector_stop.cancel();
        let notifs = time::timeout(Duration::from_secs(5), collector).await??;

        // Every non-aborted job must have completed, and every job that emitted
        // any notification must follow valid transitions and end in Stop or Idle.
        let completed_jobs: Vec<_> = (0..JOB_COUNT)
            .filter(|idx| idx % 3 != 0)
            .map(|idx| (arena, JobId(idx as u64 + 1)))
            .collect();
        assert_valid_transitions(&notifs, &completed_jobs)?;

        Ok(())
    }
}
