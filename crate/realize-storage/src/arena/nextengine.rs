#![allow(dead_code)] // work in progress
use crate::arena::db::ArenaDatabase;
use crate::arena::job::JobReadOperations;
use crate::arena::types::{JobTableEntry, StorageJob};
use crate::types::PathId;
use crate::{JobStatus, RetryJob, StorageError};
use futures::future::BoxFuture;
use realize_types::UnixTime;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{broadcast, mpsc};
use tokio::task::{self, JoinHandle, JoinSet};
use tokio::time;
use tokio_util::sync::CancellationToken;
use tokio_util::task::{AbortOnDropHandle, JoinMap};

type JobProcessor = Box<
    dyn (Fn(Arc<ArenaDatabase>, StorageJob) -> BoxFuture<'static, Result<JobStatus, StorageError>>)
        + Sync
        + Send
        + 'static,
>;

// The engine processes jobs stored in the database and keeps track of
// their results
//
// It is meant to run continuously in the background while the
// application is active.
struct NextEngine {
    db: Arc<ArenaDatabase>,
    retry_strategy: Box<dyn (Fn(u32) -> Option<Duration>) + Sync + Send + 'static>,
    processor: JobProcessor,
}

impl NextEngine {
    /// Create a new job engine.
    ///
    /// `job_retry_strategy` returns the delay before the next attempt given the failure count,
    /// or `None` to abandon the job.
    /// `job_processor` executes a single [`StorageJob`] asynchronously.
    fn new<F, Fut>(
        db: &Arc<ArenaDatabase>,
        job_retry_strategy: impl (Fn(u32) -> Option<Duration>) + Sync + Send + 'static,
        job_processor: F,
    ) -> Arc<NextEngine>
    where
        F: Fn(Arc<ArenaDatabase>, StorageJob) -> Fut + Sync + Send + 'static,
        Fut: Future<Output = Result<JobStatus, StorageError>> + Send + 'static,
    {
        Arc::new(NextEngine {
            db: Arc::clone(db),
            retry_strategy: Box::new(job_retry_strategy),
            processor: Box::new(move |db, job| Box::pin(job_processor(db, job))),
        })
    }

    /// Run the job engine until `shutdown` is cancelled or an unrecoverable error occurs.
    pub(crate) async fn run(
        self: &Arc<NextEngine>,
        shutdown: CancellationToken,
    ) -> Result<(), StorageError> {
        let shutdown = shutdown.child_token();
        let (tx, rx) = mpsc::channel(128);
        let mut set = JoinSet::new();

        // Send report of new jobs to rx
        set.spawn({
            let subscription_rx = self.db.jobs().subscribe();
            let tx = tx.clone();
            let db = Arc::clone(&self.db);
            let shutdown = shutdown.clone();
            async move {
                dirty_loop(db, subscription_rx, tx, shutdown).await;
                Ok::<(), StorageError>(())
            }
        });

        // Initial scan
        set.spawn_blocking({
            let db = Arc::clone(&self.db);
            let tx = tx.clone();
            move || scan_jobs(&db, tx, HashSet::new())
        });

        // Process jobs reported on rx
        set.spawn({
            let shutdown = shutdown.clone();
            let this = Arc::clone(self);
            async move { this.job_loop(tx, rx, shutdown).await }
        });

        // Errors at this level are all considered unrecoverable.
        // Give up if one subtask fails, and forward the error.
        while let Some(result) = set.join_next().await {
            match result {
                Ok(Ok(())) => {}
                Err(err) => {
                    shutdown.cancel();
                    let result = Err(err.into());
                    let _ = set.join_all().await;
                    return result;
                }
                Ok(Err(err)) => {
                    shutdown.cancel();
                    let result = Err(err);
                    let _ = set.join_all().await;
                    return result;
                }
            }
        }

        Ok(())
    }

    /// Process all jobs.
    ///
    /// This loop is controlled by the internal mpsc channel `rx`.
    async fn job_loop(
        self: &Arc<NextEngine>,
        tx: mpsc::Sender<JobLoopEvent>,
        mut rx: mpsc::Receiver<JobLoopEvent>,
        shutdown: CancellationToken,
    ) -> Result<(), StorageError> {
        let tag = self.db.tag();
        let mut job_map: HashMap<PathId, StorageJob> = HashMap::new();
        let mut join_map: JoinMap<PathId, Result<(), StorageError>> = JoinMap::new();
        let mut rescan = None;
        let mut rescan_needed = false;

        loop {
            tokio::select!(
                _ = shutdown.cancelled() => {
                    // This is a normal end.
                    return Ok(());
                },
                ev = rx.recv() => {
                    match ev {
                        None => {
                            // channel closed. This is a normal end.
                            return Ok(());
                        }
                        Some(JobLoopEvent::MaybeSchedule(pathid)) => {
                            let entry = match get_job_entry(&self.db, pathid).await? {
                                Ok(result) => result,
                                Err(err) => {
                                    // Failing to read a specific job is
                                    // not considered unrecoverable,
                                    // because it may just affect that one
                                    // job, but failure to join (above)
                                    // is, because it's likely to affect
                                    // all tasks.
                                    log::error!("[{tag}] Failed to read job for {pathid:?}: {err}");

                                    continue;
                                }
                            };

                            self.maybe_schedule(pathid, entry, &mut job_map, &mut join_map)?;
                        }
                        Some(JobLoopEvent::Scan) => {
                            if rescan.is_some() {
                                rescan_needed = true;
                                continue;
                            }
                            rescan = Some(self.rescan(&job_map, &tx));
                        }
                    }
                }

                // Handle result from processing tasks.
                Some((pathid, result)) = join_map.join_next() => {
                    if !join_map.contains_key(&pathid) {
                        job_map.remove(&pathid);
                    }
                    match result {
                        Ok(Ok(())) => {}
                        Err(join_err) => {
                            if !join_err.is_cancelled() {
                                // Anything but a cancel is considered unrecoverable.
                                return Err(join_err.into());
                            }
                        }
                        Ok(Err(storage_err)) => {
                            // process_job() is supposed to catch
                            // errors coming from the processor
                            // andupdate the job entries to reflect
                            // its stats.
                            //
                            // If it fails to do the latter, then
                            // that's considered unrecoverable as the
                            // database is likely in an unusable
                            // state, so we forward it here.
                            log::error!("[{tag}] Handling of job {pathid} failed: {storage_err}");
                            return Err(storage_err);
                        }
                    }
                }

                // Handle result from re-scan task.
                result = async {
                    match rescan.as_mut() {
                        None => std::future::pending().await,
                        Some(handle) => handle.await
                    }
                } => {
                    rescan = None;
                    match result {
                        Ok(Ok(())) => {
                            if rescan_needed {
                                rescan_needed = false;
                                rescan = Some(self.rescan(&job_map, &tx));
                            }
                        }

                        // Any error is considered unrecoverable.
                        Err(join_err) => {
                            log::error!("[{tag}] Rescan failed: {join_err}");
                            return Err(join_err.into());
                        }
                        Ok(Err(storage_err)) => {
                            log::error!("[{tag}] Rescan failed: {storage_err}");
                            return Err(storage_err);
                        }
                    }

                }
            );
        }
    }

    /// Compare current state of job `entry` against scheduled
    /// processor and make the necessary changes.
    fn maybe_schedule(
        self: &Arc<NextEngine>,
        pathid: PathId,
        entry: Option<JobTableEntry>,
        job_map: &mut HashMap<PathId, StorageJob>,
        join_map: &mut JoinMap<PathId, Result<(), StorageError>>,
    ) -> Result<(), StorageError> {
        let tag = self.db.tag();

        match entry {
            None => {
                job_map.remove(&pathid);
                if join_map.abort(&pathid) {
                    log::debug!("[{tag}] Cancel job for {pathid:?}")
                }
            }
            Some(entry) => {
                if entry.failure_count > 0 && entry.retry.is_none() {
                    // Job was already abandoned; stop any previous task for this path.
                    job_map.remove(&pathid);
                    if join_map.abort(&pathid) {
                        log::debug!("[{tag}] Stop abandoned job for {pathid:?}");
                    }
                } else if job_map.get(&pathid).is_none_or(|c| *c != entry.job) {
                    let replaced = job_map.insert(pathid, entry.job.clone()).is_some();

                    log::debug!(
                        "[{tag}] {} job for {pathid:?}: {:?}",
                        if replaced { "Replace" } else { "Start" },
                        entry.job
                    );
                    let this = Arc::clone(self);
                    join_map.spawn(pathid, async move { this.process_job(pathid, entry).await });
                }
            }
        }

        Ok(())
    }

    /// Loop for processing one job, tracking errors and retries.
    ///
    /// This function catches errors and panics coming from the actual
    /// processing and schedules retries. If it fails, it's likely due to
    /// an error when trying to update bookkeeping, and that's considered
    /// unrecoverable.
    async fn process_job(
        self: &Arc<NextEngine>,
        pathid: PathId,
        entry: JobTableEntry,
    ) -> Result<(), StorageError> {
        let tag = self.db.tag();
        let JobTableEntry {
            mut failure_count,
            mut retry,
            job,
        } = entry;

        loop {
            if failure_count > 0 {
                match &retry {
                    None => {
                        // This job was abandoned; there's nothing more to do
                        return Ok(());
                    }
                    // Retry immediately. It's up to the processor to wait for the peer to reconnect.
                    // TODO: remove; it doesn't belong in the storage crate
                    Some(RetryJob::WhenPeerConnects) => {}
                    Some(RetryJob::After(backoff)) => {
                        log::debug!(
                            "[{tag}] Attempt #{} for job for {pathid}: wait until {backoff:?}",
                            failure_count + 1
                        );
                        time::sleep(backoff.duration_since(UnixTime::now())).await;
                    }
                }
            }
            log::trace!(
                "[{tag}] Attempt #{} for job for {pathid}: run {job:?}",
                failure_count + 1,
            );

            let result = match AbortOnDropHandle::new(tokio::spawn({
                let this = Arc::clone(self);
                let job = job.clone();
                let db = Arc::clone(&this.db);
                async move {
                    let fut = (this.processor)(db, job);
                    drop(this);
                    fut.await
                }
            }))
            .await
            {
                Ok(result) => result,
                Err(err) if err.is_panic() => Err(err.into()),
                Err(err) => return Err(err.into()),
            };
            match result {
                Err(err) => {
                    log::debug!("[{tag}] Attempt #{} for {pathid}: {err}", failure_count + 1);
                    failure_count += 1;
                    let backoff =
                        (self.retry_strategy)(failure_count).map(|d| UnixTime::now().plus(d));
                    if backoff.is_none() {
                        log::warn!(
                            "[{tag}] Abandoning job for {pathid} after {failure_count} failures.",
                        );
                    }
                    retry = backoff.map(RetryJob::After);

                    let written = mark_failed(&self.db, pathid, &job, backoff).await?;
                    if !written {
                        // Job is outdated. Give up. This is a normal end.
                        return Ok(());
                    }
                }
                Ok(JobStatus::Done) => {
                    log::trace!(
                        "[{tag}] Attempt #{} for job for {pathid}: success",
                        failure_count + 1
                    );
                    mark_done(&self.db, pathid, &job).await?;
                    return Ok(());
                }
                Ok(JobStatus::NoPeers) => {
                    log::trace!(
                        "[{tag}] Attempt #{} for job for {pathid}: no peers",
                        failure_count + 1
                    );
                    retry = Some(RetryJob::WhenPeerConnects);
                    let written = mark_missing_peers(&self.db, pathid, &job).await?;
                    if !written {
                        // Job is outdated. Give up. This is a normal end.
                        return Ok(());
                    }
                }
                Ok(JobStatus::Abandoned(reason)) => {
                    log::trace!(
                        "[{tag}] Attempt #{} for job for {pathid}: abandoned {job:?} because of {reason}",
                        failure_count + 1
                    );
                    mark_failed(&self.db, pathid, &job, None).await?;
                    return Ok(());
                }
                Ok(JobStatus::Cancelled) => {
                    return Ok(());
                }
            }
        }
    }

    /// Launch a re-scan of the jobs in the job table.
    ///
    /// The re-scan also compares with the set of known jobs in
    /// `job_map` in case these jobs have been deleted.
    fn rescan<T>(
        &self,
        job_map: &HashMap<PathId, T>,
        tx: &mpsc::Sender<JobLoopEvent>,
    ) -> JoinHandle<Result<(), StorageError>> {
        let active = job_map.keys().copied().collect::<HashSet<_>>();
        let db = Arc::clone(&self.db);
        let tx = tx.clone();

        task::spawn_blocking(move || scan_jobs(&db, tx, active))
    }
}

/// Events sent through the internal mpsc channel.
#[derive(Debug, PartialEq, Eq)]
enum JobLoopEvent {
    /// Check the job for the given pathid and, if necessary, start, restart or stop the corresponding task.
    MaybeSchedule(PathId),

    /// Fetch all jobs from the database and check them all. This is
    /// necessary at startup or if the broadcast channels lags.
    Scan,
}

/// Send [JobLoopEvent::Check] for jobs on the database as well as
/// jobs in `existing` but not on the database (anymore).
///
/// This implements the initial scan as well as JobLoopEvent::Scan.
///
/// Failure to read the job list from the database is reported, as it
/// is considered unrecoverable.
fn scan_jobs(
    db: &Arc<ArenaDatabase>,
    tx: mpsc::Sender<JobLoopEvent>,
    mut existing: HashSet<PathId>,
) -> Result<(), StorageError> {
    let all_jobs = {
        let txn = db.begin_read()?;
        // This code avoids calling blocking_send from within a
        // transaction, as it could lead to deadlocks.
        txn.read_jobs()?.all_jobs().collect::<Result<Vec<_>, _>>()?
    };
    for pathid in all_jobs {
        existing.remove(&pathid);
        if tx
            .blocking_send(JobLoopEvent::MaybeSchedule(pathid))
            .is_err()
        {
            // tx was closed. There's nothing to do anymore
            return Ok(());
        };
    }

    // These jobs have been deleted.
    for pathid in existing {
        if tx
            .blocking_send(JobLoopEvent::MaybeSchedule(pathid))
            .is_err()
        {
            // tx was closed. There's nothing to do anymore
            return Ok(());
        };
    }

    Ok(())
}

/// Listen to [PathId]s from the broadcast receiver and forwards them
/// to the internal mpsc channel.
///
/// If a lag is detected in the broadcast receiver, send
/// [JobLoopEvent::Scan] to catch up on any missed jobs.
async fn dirty_loop(
    db: Arc<ArenaDatabase>,
    mut subscription_rx: broadcast::Receiver<PathId>,
    tx: mpsc::Sender<JobLoopEvent>,
    shutdown: CancellationToken,
) {
    loop {
        tokio::select! {
            _ = shutdown.cancelled() => return,
            _ = tx.closed() => return,
            received = subscription_rx.recv() => {
                match received {
                    Ok(pathid) => {
                        if tx.send(JobLoopEvent::MaybeSchedule(pathid)).await.is_err() {
                            // channel closed. This is a normal end.
                            return;
                        }
                    }
                    Err(broadcast::error::RecvError::Closed) => {
                        // channel closed. This is a normal end.
                        return;
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => {
                        log::warn!("[{}] Dirty loop lagged. Rescan required.", db.tag());
                        if tx.send(JobLoopEvent::Scan).await.is_err() {
                            // channel closed. This is a normal end.
                            return;
                        }
                    }
                }
            }
        };
    }
}

/// Get a [JobTableEntry] from the database.
fn get_job_entry(
    db: &Arc<ArenaDatabase>,
    pathid: PathId,
) -> JoinHandle<Result<Option<JobTableEntry>, StorageError>> {
    let db = Arc::clone(&db);

    task::spawn_blocking({
        move || -> Result<Option<JobTableEntry>, StorageError> {
            let txn = db.begin_read()?;
            let jobs = txn.read_jobs()?;

            jobs.get_at_pathid(pathid)
        }
    })
}

/// Remove a completed job from the database.
async fn mark_done(
    db: &Arc<ArenaDatabase>,
    pathid: PathId,
    job: &StorageJob,
) -> Result<(), StorageError> {
    let db = Arc::clone(db);
    let job = job.clone();
    task::spawn_blocking(move || -> Result<(), StorageError> {
        let txn = db.begin_write()?;
        txn.write_jobs()?
            .mark_done(&mut txn.write_tree()?, pathid, &job)?;
        txn.commit()?;

        Ok(())
    })
    .await??;

    Ok(())
}

/// Mark a job as failed because of missing peers in the database.
///
/// If the job doesn't match `job anymore, the attempted job is
/// outdated, so do nothing and return false.
async fn mark_missing_peers(
    db: &Arc<ArenaDatabase>,
    pathid: PathId,
    job: &StorageJob,
) -> Result<bool, StorageError> {
    let db = Arc::clone(&db);
    let job = job.clone();
    let written = task::spawn_blocking(move || -> Result<bool, StorageError> {
        let txn = db.begin_write()?;
        let written = txn.write_jobs()?.mark_missing_peers(pathid, &job)?;
        txn.commit()?;

        Ok(written)
    })
    .await??;

    Ok(written)
}

/// Mark a job as failed.
///
/// If `backoff` is not None, the failure can be retried after that
/// time. If it is none, the failure is not retryable.
///
/// If the job doesn't match `job anymore, the attempted job is
/// outdated, so do nothing and return false.
async fn mark_failed(
    db: &Arc<ArenaDatabase>,
    pathid: PathId,
    job: &StorageJob,
    backoff: Option<UnixTime>,
) -> Result<bool, StorageError> {
    let db = Arc::clone(&db);
    let job = job.clone();
    let written = task::spawn_blocking(move || -> Result<bool, StorageError> {
        let txn = db.begin_write()?;
        let written = txn
            .write_jobs()?
            .mark_failed(pathid, &job, backoff.as_ref())?;
        txn.commit()?;

        Ok(written)
    })
    .await??;

    Ok(written)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Job;
    use assert_fs::TempDir;
    use assert_fs::prelude::{PathChild, PathCreateDir};
    use assert_unordered::assert_eq_unordered;
    use realize_types::{Arena, Hash, Path, Peer};
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use tokio::task::JoinHandle;
    use tokio::time::Instant;

    const VERSION_1: Hash = Hash([1u8; 32]);
    const VERSION_2: Hash = Hash([2u8; 32]);
    const TIMEOUT: Duration = Duration::from_secs(5);

    fn some_peer() -> Peer {
        Peer::from("remote")
    }

    fn some_time() -> UnixTime {
        UnixTime::from_secs(1234567890)
    }

    fn download_job(path: &Path, hash: Hash) -> StorageJob {
        StorageJob::External(Job::Download(path.clone(), hash))
    }

    fn never_retry(_: u32) -> Option<Duration> {
        None
    }

    fn always_retry(_: u32) -> Option<Duration> {
        Some(Duration::from_secs(60))
    }

    struct EngineHandle {
        shutdown: CancellationToken,
        handle: JoinHandle<Result<(), StorageError>>,
    }

    impl EngineHandle {
        async fn stop(self) -> anyhow::Result<()> {
            self.shutdown.cancel();
            time::timeout(TIMEOUT, self.handle).await???;

            Ok(())
        }
    }

    impl NextEngine {
        fn start(self: &Arc<Self>) -> EngineHandle {
            let shutdown = CancellationToken::new();
            let handle = tokio::spawn({
                let this = Arc::clone(self);
                let shutdown = shutdown.clone();
                async move { this.run(shutdown).await }
            });

            EngineHandle { shutdown, handle }
        }

        fn start_job_loop(
            self: &Arc<Self>,
            tx: mpsc::Sender<JobLoopEvent>,
            rx: mpsc::Receiver<JobLoopEvent>,
        ) -> EngineHandle {
            let shutdown = CancellationToken::new();
            let handle = tokio::spawn({
                let this = Arc::clone(self);
                let shutdown = shutdown.clone();
                async move { this.job_loop(tx, rx, shutdown).await }
            });

            EngineHandle { shutdown, handle }
        }
    }

    struct Fixture {
        db: Arc<ArenaDatabase>,
        _tempdir: TempDir,
    }

    impl Fixture {
        fn setup() -> anyhow::Result<Self> {
            let _ = env_logger::try_init();
            let tempdir = TempDir::new()?;
            let arena = Arena::from("myarena");
            let root = tempdir.child("root");
            root.create_dir_all()?;
            let db = ArenaDatabase::for_testing(arena, &root)?;

            Ok(Self {
                db,
                _tempdir: tempdir,
            })
        }

        /// Simulate file creation: setup a download for `VERSION_1` for `path`.
        fn create_file(&self, path: &Path) -> anyhow::Result<PathId> {
            self.setup_job(path, Some(download_job(path, VERSION_1)))
        }

        /// Simulate file update: setup a download for `VERSION_2` for `path`.
        fn update_file(&self, path: &Path) -> anyhow::Result<PathId> {
            self.setup_job(path, Some(download_job(path, VERSION_2)))
        }

        /// Simulate file deletion: remove any job for `path`.
        fn delete_file(&self, path: &Path) -> anyhow::Result<()> {
            self.setup_job(path, None)?;

            Ok(())
        }

        /// Setup an entry in the job table with the given job.
        ///
        /// Does nothing if there is already an entry for that job.
        fn setup_job(&self, path: &Path, job: Option<StorageJob>) -> anyhow::Result<PathId> {
            let txn = self.db.begin_write()?;
            let pathid = {
                let mut tree = txn.write_tree()?;
                let mut jobs = txn.write_jobs()?;
                let pathid = tree.setup(path)?;
                jobs.setup_job(&mut tree, pathid, job)?;

                pathid
            };
            txn.commit()?;

            Ok(pathid)
        }

        fn get_job(&self, pathid: PathId) -> anyhow::Result<Option<JobTableEntry>> {
            let txn = self.db.begin_read()?;
            Ok(txn.read_jobs()?.get_at_pathid(pathid)?)
        }

        fn all_jobs(&self) -> anyhow::Result<Vec<PathId>> {
            let txn = self.db.begin_read()?;
            let jobs: Result<Vec<_>, _> = txn.read_jobs()?.all_jobs().collect();
            Ok(jobs?)
        }

        async fn wait_until<F>(&self, mut condition: F) -> anyhow::Result<()>
        where
            F: FnMut() -> anyhow::Result<bool>,
        {
            time::timeout(TIMEOUT, async {
                loop {
                    if condition()? {
                        return Ok::<(), anyhow::Error>(());
                    }
                    time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await??;

            Ok(())
        }
    }

    #[tokio::test]
    async fn shutdown_when_idle() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;

        let handle =
            NextEngine::new(&fixture.db, never_retry, async |_, _| Ok(JobStatus::Done)).start();
        handle.stop().await?;

        Ok(())
    }

    #[tokio::test]
    async fn processes_existing_jobs_on_startup() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let path1 = Path::parse("file1.txt")?;
        let path2 = Path::parse("file2.txt")?;
        fixture.create_file(&path1)?;
        fixture.create_file(&path2)?;

        let (tx, mut rx) = mpsc::unbounded_channel();
        let handle = NextEngine::new(&fixture.db, never_retry, move |_, job| {
            let tx = tx.clone();
            async move {
                let _ = tx.send(job);
                Ok(JobStatus::Done)
            }
        })
        .start();

        let mut processed = Vec::new();
        for _ in 0..2 {
            let job = time::timeout(TIMEOUT, rx.recv()).await?.unwrap();
            processed.push(job);
        }

        assert_eq_unordered!(
            vec![
                download_job(&path1, VERSION_1),
                download_job(&path2, VERSION_1),
            ],
            processed
        );
        fixture
            .wait_until(|| Ok(fixture.all_jobs()?.is_empty()))
            .await?;

        handle.stop().await?;

        Ok(())
    }

    #[tokio::test]
    async fn processes_new_job_after_startup() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let (tx, mut rx) = mpsc::unbounded_channel();
        let handle = NextEngine::new(&fixture.db, never_retry, move |_, job| {
            let tx = tx.clone();
            async move {
                let _ = tx.send(job);
                Ok(JobStatus::Done)
            }
        })
        .start();

        // Give the engine a moment to subscribe before committing.
        task::yield_now().await;
        let path = Path::parse("new_file.txt")?;
        let pathid = fixture.create_file(&path)?;

        let job = time::timeout(TIMEOUT, rx.recv()).await?.unwrap();
        assert_eq!(download_job(&path, VERSION_1), job);
        fixture
            .wait_until(|| Ok(fixture.get_job(pathid)?.is_none()))
            .await?;

        handle.stop().await?;

        Ok(())
    }

    #[tokio::test]
    async fn marks_failed_when_job_abandoned() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let path = Path::parse("abandoned.txt")?;
        let pathid = fixture.create_file(&path)?;
        let entry = fixture.get_job(pathid)?.unwrap();

        let calls = Arc::new(AtomicUsize::new(0));
        let engine = NextEngine::new(&fixture.db, always_retry, {
            let calls = Arc::clone(&calls);
            move |_, _| {
                let calls = Arc::clone(&calls);
                async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Ok(JobStatus::Abandoned("precondition_failed"))
                }
            }
        });

        engine.process_job(pathid, entry).await?;

        assert_eq!(1, calls.load(Ordering::SeqCst));
        let entry = fixture.get_job(pathid)?.unwrap();
        assert_eq!(1, entry.failure_count);
        // An abandoned job should not be retried, even though the
        // retry strategy is set to always retry.
        assert_eq!(None, entry.retry);

        Ok(())
    }

    #[tokio::test]
    async fn keeps_job_in_db_when_cancelled() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let path = Path::parse("cancelled.txt")?;
        let pathid = fixture.create_file(&path)?;
        let entry = fixture.get_job(pathid)?.unwrap();

        let calls = Arc::new(AtomicUsize::new(0));
        let engine = NextEngine::new(&fixture.db, never_retry, {
            let calls = Arc::clone(&calls);
            move |_, _| {
                let calls = Arc::clone(&calls);
                async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Ok(JobStatus::Cancelled)
                }
            }
        });

        engine.process_job(pathid, entry).await?;

        assert_eq!(1, calls.load(Ordering::SeqCst));
        assert_eq!(
            Some(JobTableEntry::new(download_job(&path, VERSION_1))),
            fixture.get_job(pathid)?
        );

        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn retries_failed_job_until_success() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let path = Path::parse("flaky.txt")?;
        let pathid = fixture.create_file(&path)?;
        let entry = fixture.get_job(pathid)?.unwrap();

        let seen_counts = Arc::new(Mutex::new(Vec::new()));
        let attempts = Arc::new(AtomicUsize::new(0));
        let engine = NextEngine::new(
            &fixture.db,
            {
                let seen_counts = Arc::clone(&seen_counts);
                move |count| {
                    seen_counts.lock().unwrap().push(count);
                    Some(Duration::from_secs(10))
                }
            },
            {
                let attempts = Arc::clone(&attempts);
                move |_, _| {
                    let attempts = Arc::clone(&attempts);
                    async move {
                        let n = attempts.fetch_add(1, Ordering::SeqCst) + 1;
                        if n < 3 {
                            Err(StorageError::Unavailable)
                        } else {
                            Ok(JobStatus::Done)
                        }
                    }
                }
            },
        );

        engine.process_job(pathid, entry).await?;

        assert_eq!(None, fixture.get_job(pathid)?);
        assert_eq!(3, attempts.load(Ordering::SeqCst));
        assert_eq!(vec![1, 2], *seen_counts.lock().unwrap());

        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn abandons_job_after_max_retries() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let path = Path::parse("failing.txt")?;
        let pathid = fixture.create_file(&path)?;
        let entry = fixture.get_job(pathid)?.unwrap();

        let attempts = Arc::new(AtomicUsize::new(0));
        let engine = NextEngine::new(
            &fixture.db,
            |count| {
                if count < 3 {
                    Some(Duration::from_secs(10))
                } else {
                    None
                }
            },
            {
                let attempts = Arc::clone(&attempts);
                move |_, _| {
                    let attempts = Arc::clone(&attempts);
                    async move {
                        attempts.fetch_add(1, Ordering::SeqCst);
                        Err(StorageError::Unavailable)
                    }
                }
            },
        );

        engine.process_job(pathid, entry).await?;

        assert_eq!(3, attempts.load(Ordering::SeqCst));
        assert_eq!(
            Some(JobTableEntry {
                job: download_job(&path, VERSION_1),
                failure_count: 3,
                retry: None,
            }),
            fixture.get_job(pathid)?
        );

        Ok(())
    }

    #[tokio::test]
    async fn skips_already_abandoned_job_on_startup() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let abandoned_path = Path::parse("already_abandoned.txt")?;
        let active_path = Path::parse("active.txt")?;
        let abandoned_pathid = fixture.create_file(&abandoned_path)?;
        let active_pathid = fixture.create_file(&active_path)?;

        // Mark abandoned_path as abandoned before starting the engine.
        mark_failed(
            &fixture.db,
            abandoned_pathid,
            &download_job(&abandoned_path, VERSION_1),
            None,
        )
        .await?;

        let seen = Arc::new(Mutex::new(Vec::new()));
        let handle = NextEngine::new(&fixture.db, never_retry, {
            let seen = Arc::clone(&seen);
            move |_, job| {
                let seen = Arc::clone(&seen);
                async move {
                    seen.lock().unwrap().push(job);
                    Ok(JobStatus::Done)
                }
            }
        })
        .start();

        fixture
            .wait_until(|| Ok(fixture.get_job(active_pathid)?.is_none()))
            .await?;
        time::sleep(Duration::from_millis(20)).await;

        assert_eq!(
            vec![download_job(&active_path, VERSION_1)],
            *seen.lock().unwrap()
        );
        assert_eq!(
            Some(JobTableEntry {
                job: download_job(&abandoned_path, VERSION_1),
                failure_count: 1,
                retry: None,
            }),
            fixture.get_job(abandoned_pathid)?
        );

        handle.stop().await?;

        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn waits_for_existing_backoff_on_startup() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let path = Path::parse("backed_off.txt")?;
        let pathid = fixture.create_file(&path)?;

        let backoff = UnixTime::now().plus(Duration::from_secs(60));
        mark_failed(
            &fixture.db,
            pathid,
            &download_job(&path, VERSION_1),
            Some(backoff),
        )
        .await?;

        let started = Instant::now();
        let (tx, mut rx) = mpsc::unbounded_channel();
        let handle = NextEngine::new(&fixture.db, never_retry, move |_, job| {
            let tx = tx.clone();
            async move {
                let _ = tx.send((Instant::now(), job));
                Ok(JobStatus::Done)
            }
        })
        .start();

        // No time::timeout() here: with time paused, a shorter timeout timer
        // would fire before the 60s backoff timer via auto-advance.
        let (executed_at, job) = rx.recv().await.unwrap();
        assert_eq!(download_job(&path, VERSION_1), job);
        assert!(
            executed_at.duration_since(started) >= Duration::from_secs(59),
            "expected execution after backoff, got {:?}",
            executed_at.duration_since(started)
        );

        time::resume();
        fixture
            .wait_until(|| Ok(fixture.get_job(pathid)?.is_none()))
            .await?;

        handle.stop().await?;

        Ok(())
    }

    #[tokio::test]
    async fn retries_after_no_peers() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let path = Path::parse("remote_only.txt")?;
        let pathid = fixture.create_file(&path)?;
        let entry = fixture.get_job(pathid)?.unwrap();

        let attempts = Arc::new(AtomicUsize::new(0));
        let observed_retry = Arc::new(Mutex::new(None));
        let engine = NextEngine::new(&fixture.db, never_retry, {
            let attempts = Arc::clone(&attempts);
            let observed_retry = Arc::clone(&observed_retry);
            move |db, _| {
                let attempts = Arc::clone(&attempts);
                let observed_retry = Arc::clone(&observed_retry);
                async move {
                    let n = attempts.fetch_add(1, Ordering::SeqCst) + 1;
                    if n == 1 {
                        Ok(JobStatus::NoPeers)
                    } else {
                        let entry = get_job_entry(&db, pathid).await.unwrap().unwrap();
                        *observed_retry.lock().unwrap() = entry;
                        Ok(JobStatus::Done)
                    }
                }
            }
        });

        engine.process_job(pathid, entry).await?;

        assert_eq!(None, fixture.get_job(pathid)?);
        assert_eq!(2, attempts.load(Ordering::SeqCst));
        assert_eq!(
            Some(JobTableEntry {
                job: download_job(&path, VERSION_1),
                failure_count: 0,
                retry: Some(RetryJob::WhenPeerConnects),
            }),
            *observed_retry.lock().unwrap()
        );

        Ok(())
    }

    #[tokio::test]
    async fn cancels_job_when_removed_from_db() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let path = Path::parse("cancel_me.txt")?;
        let pathid = fixture.create_file(&path)?;

        let fail_first = Arc::new(AtomicBool::new(true));
        let (tx, mut rx) = mpsc::unbounded_channel();
        let engine = NextEngine::new(&fixture.db, always_retry, move |_, job| {
            let fail_first = Arc::clone(&fail_first);
            let tx = tx.clone();
            async move {
                let _ = tx.send(job);
                if fail_first.swap(false, Ordering::SeqCst) {
                    Err(StorageError::Unavailable)
                } else {
                    Ok(JobStatus::Done)
                }
            }
        });
        let handle = engine.start();

        // First attempt fails and enters a 60s backoff sleep.
        let _ = time::timeout(TIMEOUT, rx.recv()).await?.unwrap();
        fixture
            .wait_until(|| {
                Ok(matches!(
                    fixture.get_job(pathid)?,
                    Some(JobTableEntry {
                        failure_count: 1,
                        retry: Some(RetryJob::After(_)),
                        ..
                    })
                ))
            })
            .await?;
        assert_eq!(4, Arc::strong_count(&engine));

        // Removing the file deletes the job and cancels the sleeping task.
        fixture.delete_file(&path)?;
        assert_eq!(None, fixture.get_job(pathid)?);
        fixture
            .wait_until(|| Ok(Arc::strong_count(&engine) == 3))
            .await?;

        // Recreating the same file should immediately start and complete a fresh job.
        let new_pathid = fixture.create_file(&path)?;
        let job = time::timeout(TIMEOUT, rx.recv()).await?.unwrap();
        assert_eq!(download_job(&path, VERSION_1), job);
        fixture
            .wait_until(|| Ok(fixture.get_job(new_pathid)?.is_none()))
            .await?;

        handle.stop().await?;

        Ok(())
    }

    #[tokio::test]
    async fn cancels_in_flight_job_when_removed_from_db() -> anyhow::Result<()> {
        struct DropSignal(Option<tokio::sync::oneshot::Sender<()>>);
        impl Drop for DropSignal {
            fn drop(&mut self) {
                if let Some(tx) = self.0.take() {
                    let _ = tx.send(());
                }
            }
        }

        let fixture = Fixture::setup()?;
        let path = Path::parse("in_flight.txt")?;
        fixture.create_file(&path)?;

        let (started_tx, mut started_rx) = mpsc::unbounded_channel();
        let (dropped_tx, dropped_rx) = tokio::sync::oneshot::channel();
        let dropped_tx = Arc::new(Mutex::new(Some(dropped_tx)));
        let handle = NextEngine::new(&fixture.db, never_retry, move |_, _| {
            let started_tx = started_tx.clone();
            let dropped_tx = Arc::clone(&dropped_tx);
            async move {
                let _guard = DropSignal(dropped_tx.lock().unwrap().take());
                let _ = started_tx.send(());
                std::future::pending::<()>().await;
                Ok(JobStatus::Done)
            }
        })
        .start();

        time::timeout(TIMEOUT, started_rx.recv()).await?.unwrap();

        // Deleting the file should abort the in-flight async job processor.
        fixture.delete_file(&path)?;
        time::timeout(TIMEOUT, dropped_rx).await??;

        handle.stop().await?;

        Ok(())
    }

    #[tokio::test]
    async fn replaces_job_when_updated_in_db() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let path = Path::parse("replace_me.txt")?;
        let pathid = fixture.create_file(&path)?;

        let (tx, mut rx) = mpsc::unbounded_channel();
        let handle = NextEngine::new(&fixture.db, always_retry, move |_, job| {
            let tx = tx.clone();
            async move {
                let _ = tx.send(job.clone());
                match job {
                    StorageJob::External(Job::Download(_, hash)) if hash == VERSION_1 => {
                        Err(StorageError::Unavailable)
                    }
                    _ => Ok(JobStatus::Done),
                }
            }
        })
        .start();

        // VERSION_1 fails and sleeps for 60s.
        let first = time::timeout(TIMEOUT, rx.recv()).await?.unwrap();
        assert_eq!(download_job(&path, VERSION_1), first);
        fixture
            .wait_until(|| {
                Ok(matches!(
                    fixture.get_job(pathid)?,
                    Some(JobTableEntry {
                        failure_count: 1,
                        ..
                    })
                ))
            })
            .await?;

        // Updating to VERSION_2 should replace the sleeping task immediately.
        fixture.update_file(&path)?;
        let second = time::timeout(TIMEOUT, rx.recv()).await?.unwrap();
        assert_eq!(download_job(&path, VERSION_2), second);
        fixture
            .wait_until(|| Ok(fixture.get_job(pathid)?.is_none()))
            .await?;

        handle.stop().await?;

        Ok(())
    }

    #[tokio::test]
    async fn reruns_same_job_after_previous_completion() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let path = Path::parse("rerun.txt")?;
        let pathid = fixture.create_file(&path)?;

        let (tx, mut rx) = mpsc::unbounded_channel();
        let handle = NextEngine::new(&fixture.db, never_retry, move |_, job| {
            let tx = tx.clone();
            async move {
                let _ = tx.send(job);
                Ok(JobStatus::Done)
            }
        })
        .start();

        let first = time::timeout(TIMEOUT, rx.recv()).await?.unwrap();
        assert_eq!(download_job(&path, VERSION_1), first);
        fixture
            .wait_until(|| Ok(fixture.get_job(pathid)?.is_none()))
            .await?;

        // Recreate the same job.
        fixture.create_file(&path)?;
        let second = time::timeout(TIMEOUT, rx.recv()).await?.unwrap();
        assert_eq!(download_job(&path, VERSION_1), second);
        fixture
            .wait_until(|| Ok(fixture.get_job(pathid)?.is_none()))
            .await?;

        handle.stop().await?;

        Ok(())
    }

    #[tokio::test]
    async fn stops_retrying_when_job_outdated_during_processing() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let path = Path::parse("racy.txt")?;
        let pathid = fixture.create_file(&path)?;
        let entry = fixture.get_job(pathid)?.unwrap();

        let (v1_started_tx, mut v1_started_rx) = mpsc::unbounded_channel();
        let v1_release = Arc::new(tokio::sync::Notify::new());
        let attempts = Arc::new(AtomicUsize::new(0));

        let engine = NextEngine::new(&fixture.db, always_retry, {
            let attempts = Arc::clone(&attempts);
            let v1_release = Arc::clone(&v1_release);
            move |_, _| {
                let attempts = Arc::clone(&attempts);
                let v1_started_tx = v1_started_tx.clone();
                let v1_release = Arc::clone(&v1_release);
                async move {
                    attempts.fetch_add(1, Ordering::SeqCst);
                    let _ = v1_started_tx.send(());
                    v1_release.notified().await;
                    Err(StorageError::Unavailable)
                }
            }
        });

        let handle = tokio::spawn({
            let engine = Arc::clone(&engine);
            async move { engine.process_job(pathid, entry).await }
        });

        // Wait until VERSION_1 is actively running.
        time::timeout(TIMEOUT, v1_started_rx.recv()).await?.unwrap();

        // Update to VERSION_2 while VERSION_1 is still executing.
        fixture.update_file(&path)?;

        // Let VERSION_1 finish with an error; its mark_failed should see the job is outdated
        // and return immediately without entering the 60s retry backoff.
        v1_release.notify_one();

        time::timeout(TIMEOUT, handle).await???;
        assert_eq!(1, attempts.load(Ordering::SeqCst));
        assert_eq!(
            Some(JobTableEntry::new(download_job(&path, VERSION_2))),
            fixture.get_job(pathid)?
        );

        Ok(())
    }

    #[tokio::test]
    async fn rescans_when_dirty_broadcast_lags() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let (broadcast_tx, broadcast_rx) = broadcast::channel(2);
        let (tx, mut rx) = mpsc::channel(16);
        let shutdown = CancellationToken::new();

        // Overflow the 2-slot broadcast channel before dirty_loop reads so the
        // first recv() returns RecvError::Lagged, followed by the retained items.
        broadcast_tx.send(PathId(1))?;
        broadcast_tx.send(PathId(2))?;
        broadcast_tx.send(PathId(3))?;
        broadcast_tx.send(PathId(4))?;

        let handle = tokio::spawn(dirty_loop(
            Arc::clone(&fixture.db),
            broadcast_rx,
            tx,
            shutdown.clone(),
        ));

        assert_eq!(
            Some(JobLoopEvent::Scan),
            time::timeout(TIMEOUT, rx.recv()).await?
        );
        assert_eq!(
            Some(JobLoopEvent::MaybeSchedule(PathId(3))),
            time::timeout(TIMEOUT, rx.recv()).await?
        );
        assert_eq!(
            Some(JobLoopEvent::MaybeSchedule(PathId(4))),
            time::timeout(TIMEOUT, rx.recv()).await?
        );

        shutdown.cancel();
        time::timeout(TIMEOUT, handle).await??;

        Ok(())
    }

    #[tokio::test]
    async fn rescan_cancels_deleted_jobs_after_lag() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let deleted_path = Path::parse("deleted_during_lag.txt")?;
        let deleted_pathid = fixture.create_file(&deleted_path)?;

        let (tx, rx) = mpsc::channel(16);
        let fail_deleted = Arc::new(AtomicBool::new(true));
        let (deleted_tx, mut deleted_rx) = mpsc::unbounded_channel();

        let engine = NextEngine::new(&fixture.db, always_retry, {
            let deleted_path = deleted_path.clone();
            move |_, job| {
                let deleted_path = deleted_path.clone();
                let deleted_tx = deleted_tx.clone();
                let fail_deleted = Arc::clone(&fail_deleted);
                async move {
                    match &job {
                        StorageJob::External(Job::Download(p, _)) if *p == deleted_path => {
                            let _ = deleted_tx.send(job);
                            if fail_deleted.swap(false, Ordering::SeqCst) {
                                Err(StorageError::Unavailable)
                            } else {
                                Ok(JobStatus::Done)
                            }
                        }
                        _ => Ok(JobStatus::Done),
                    }
                }
            }
        });
        let handle = engine.start_job_loop(tx.clone(), rx);

        // Start deleted_path and wait until it fails once and enters its 60s backoff sleep.
        tx.send(JobLoopEvent::MaybeSchedule(deleted_pathid)).await?;
        let _ = time::timeout(TIMEOUT, deleted_rx.recv()).await?.unwrap();
        fixture
            .wait_until(|| {
                Ok(matches!(
                    fixture.get_job(deleted_pathid)?,
                    Some(JobTableEntry {
                        failure_count: 1,
                        ..
                    })
                ))
            })
            .await?;
        assert_eq!(3, Arc::strong_count(&engine));

        // Delete deleted_path and add another job without sending Check events, then trigger Scan.
        fixture.delete_file(&deleted_path)?;
        let added_path = Path::parse("added_during_lag.txt")?;
        let added_pathid = fixture.create_file(&added_path)?;
        tx.send(JobLoopEvent::Scan).await?;

        // Wait until the rescan processes added_path and cancels deleted_path's sleeping task.
        fixture
            .wait_until(|| {
                Ok(fixture.get_job(added_pathid)?.is_none()
                    && fixture.all_jobs()?.is_empty()
                    && Arc::strong_count(&engine) == 2)
            })
            .await?;

        // Recreating deleted_path should run immediately, proving job_map was also cleaned up.
        let recreated_pathid = fixture.create_file(&deleted_path)?;
        tx.send(JobLoopEvent::MaybeSchedule(recreated_pathid))
            .await?;
        let job = time::timeout(TIMEOUT, deleted_rx.recv()).await?.unwrap();
        assert_eq!(download_job(&deleted_path, VERSION_1), job);
        fixture
            .wait_until(|| Ok(fixture.get_job(recreated_pathid)?.is_none()))
            .await?;

        handle.stop().await?;

        Ok(())
    }

    #[tokio::test]
    async fn treats_panic_in_job_processor_as_failure() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let panic_path = Path::parse("panic.txt")?;
        let ok_path = Path::parse("ok.txt")?;
        let panic_pathid = fixture.create_file(&panic_path)?;
        let ok_pathid = fixture.create_file(&ok_path)?;

        let handle = NextEngine::new(&fixture.db, never_retry, {
            let panic_path = panic_path.clone();
            move |_, job| {
                let panic_path = panic_path.clone();
                async move {
                    match &job {
                        StorageJob::External(Job::Download(p, _)) if *p == panic_path => {
                            panic!("simulated processor panic");
                        }
                        _ => Ok(JobStatus::Done),
                    }
                }
            }
        })
        .start();

        fixture
            .wait_until(|| {
                Ok(fixture.get_job(ok_pathid)?.is_none()
                    && matches!(
                        fixture.get_job(panic_pathid)?,
                        Some(JobTableEntry {
                            failure_count: 1,
                            retry: None,
                            ..
                        })
                    ))
            })
            .await?;

        assert_eq!(
            Some(JobTableEntry {
                job: download_job(&panic_path, VERSION_1),
                failure_count: 1,
                retry: None,
            }),
            fixture.get_job(panic_pathid)?
        );
        assert_eq!(None, fixture.get_job(ok_pathid)?);

        handle.stop().await?;

        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn retries_job_after_panic_in_processor() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let path = Path::parse("panicky.txt")?;
        let pathid = fixture.create_file(&path)?;
        let entry = fixture.get_job(pathid)?.unwrap();

        let seen_counts = Arc::new(Mutex::new(Vec::new()));
        let attempts = Arc::new(AtomicUsize::new(0));
        let engine = NextEngine::new(
            &fixture.db,
            {
                let seen_counts = Arc::clone(&seen_counts);
                move |count| {
                    seen_counts.lock().unwrap().push(count);
                    Some(Duration::from_secs(10))
                }
            },
            {
                let attempts = Arc::clone(&attempts);
                move |_, _| {
                    let attempts = Arc::clone(&attempts);
                    async move {
                        let n = attempts.fetch_add(1, Ordering::SeqCst) + 1;
                        if n < 3 {
                            panic!("simulated processor panic #{n}");
                        } else {
                            Ok(JobStatus::Done)
                        }
                    }
                }
            },
        );

        engine.process_job(pathid, entry).await?;

        assert_eq!(None, fixture.get_job(pathid)?);
        assert_eq!(3, attempts.load(Ordering::SeqCst));
        assert_eq!(vec![1, 2], *seen_counts.lock().unwrap());

        Ok(())
    }
}
