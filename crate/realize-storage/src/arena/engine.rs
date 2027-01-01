mod jobtracker;

use super::blob::BlobExt;
use super::cache::CacheReadOperations;
use super::mark::MarkExt;
use super::tree::TreeExt;
use super::types::{CacheStatus, Job, LruQueueId, StorageJob};
use crate::arena::blob::BlobReadOperations;
use crate::arena::db::ArenaDatabase;
use crate::arena::job::{JobEvent, JobReadOperations};
use crate::arena::mark::MarkReadOperations;
use crate::arena::tree::TreeReadOperations;
use crate::arena::types::JobTableEntry;
use crate::types::PathId;
use crate::{JobId, Mark, StorageError};
use futures::future::BoxFuture;
use jobtracker::JobTracker;
use realize_types::UnixTime;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{broadcast, mpsc};
use tokio::task::JoinSet;
use tokio::time;
use tokio_util::sync::CancellationToken;
use tokio_util::task::AbortOnDropHandle;

/// The result of processing a job.
///
/// The full status has type `Result<JobStatus>`, to make it
/// convenient as a return value.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum JobStatus {
    /// The job was processed successfully.
    Done,

    /// The job was abandoned
    Abandoned(&'static str),

    /// The job was cancelled
    Cancelled,

    /// The job couldn't run because it required communicating with
    /// unconnected peers. The job should be retried after peers have
    /// connected.
    NoPeers,

    /// The job could not be processed successfully.
    Failed,
}

/// Build a job from a path, if possible.
pub(crate) fn build_job(
    tree: &impl TreeReadOperations,
    cache: &impl CacheReadOperations,
    blobs: &impl BlobReadOperations,
    marks: &impl MarkReadOperations,
    pathid: PathId,
) -> Result<Option<StorageJob>, StorageError> {
    let mut want_protect_blob = false;
    let mut want_unprotect_blob = false;
    let mut want_download = false;
    let mut want_realize = false;
    let mut want_unrealize = false;
    match marks.get(tree, pathid)? {
        Mark::Watch => {
            want_unprotect_blob = true;
            want_unrealize = true;
        }
        Mark::Default => {
            want_unprotect_blob = true;
        }
        Mark::Keep => {
            want_protect_blob = true;
            want_download = true;
            want_unrealize = true;
        }
        Mark::Own => {
            want_protect_blob = true;
            want_download = true;
            want_realize = true;
        }
    };

    let mut should_protect_blob = false;
    let mut should_unprotect_blob = false;
    let mut should_download = None;
    let mut should_realize = None;
    let mut should_unrealize = None;

    if let Some(cached) = cache.file_at_pathid(pathid)? {
        let version = cached.version.clone();
        let is_local = cached.is_local();

        if let Some(hash) = version.indexed_hash() {
            if want_unrealize
                && is_local
                && cache.remote_availability(tree, pathid, hash)?.is_some()
            {
                should_unrealize = Some(hash.clone());
            }
            if want_realize && !is_local {
                should_realize = Some(hash.clone());
            }
        }
        if !is_local {
            let blob = blobs.get_with_pathid(pathid)?;
            if let Some(blob) = &blob {
                if blob.queue == LruQueueId::Protected {
                    should_unprotect_blob = want_unprotect_blob;
                } else {
                    should_protect_blob = want_protect_blob;
                }
            }
            if want_download
                && blob
                    .map(|b| b.cache_status())
                    .unwrap_or(CacheStatus::Missing)
                    != CacheStatus::Verified
            {
                should_download = version.indexed_hash().cloned();
            }
        }
    }
    if should_protect_blob {
        return Ok(Some(StorageJob::ProtectBlob(pathid)));
    }
    if should_unprotect_blob {
        return Ok(Some(StorageJob::UnprotectBlob(pathid)));
    }
    if let Some(hash) = should_download {
        let path = tree.backtrack(pathid)?;
        return Ok(Some(StorageJob::External(Job::Download(path, hash))));
    }
    if let Some(hash) = should_realize {
        return Ok(Some(StorageJob::Realize { pathid, hash }));
    }
    if let Some(index_hash) = should_unrealize {
        return Ok(Some(StorageJob::Unrealize {
            pathid,
            indexed_hash: index_hash,
        }));
    }

    Ok(None)
}

type JobProcessor = Box<
    dyn (Fn(
            &Arc<ArenaDatabase>,
            JobId,
            PathId,
            StorageJob,
        ) -> BoxFuture<'static, Result<JobStatus, anyhow::Error>>)
        + Sync
        + Send
        + 'static,
>;

// The engine processes jobs stored in the database and keeps track of
// their results
//
// It is meant to run continuously in the background while the
// application is active.
pub(crate) struct Engine {
    db: Arc<ArenaDatabase>,
    retry_strategy: Box<dyn (Fn(u32) -> Option<Duration>) + Sync + Send + 'static>,
    processor: JobProcessor,
}

impl Engine {
    /// Create a new job engine.
    ///
    /// `job_retry_strategy` returns the delay before the next attempt given the failure count,
    /// or `None` to abandon the job.
    /// `job_processor` executes a single [`StorageJob`] asynchronously.
    pub(crate) fn new<F, Fut>(
        db: &Arc<ArenaDatabase>,
        job_retry_strategy: impl (Fn(u32) -> Option<Duration>) + Sync + Send + 'static,
        job_processor: F,
    ) -> Arc<Engine>
    where
        F: Fn(&Arc<ArenaDatabase>, JobId, PathId, StorageJob) -> Fut + Sync + Send + 'static,
        Fut: Future<Output = Result<JobStatus, anyhow::Error>> + Send + 'static,
    {
        Arc::new(Engine {
            db: Arc::clone(db),
            retry_strategy: Box::new(job_retry_strategy),
            processor: Box::new(move |db, jobid, pathid, job| {
                Box::pin(job_processor(db, jobid, pathid, job))
            }),
        })
    }

    /// Run the job engine until `shutdown` is cancelled or an unrecoverable error occurs.
    pub(crate) async fn run(
        self: &Arc<Engine>,
        shutdown: CancellationToken,
    ) -> Result<(), StorageError> {
        let shutdown = shutdown.child_token();
        let (tx, rx) = mpsc::channel(128);
        let mut set = JoinSet::new();

        // Send report of new jobs to rx
        set.spawn({
            let subscription_rx = self.db.jobs().subscribe();
            let db = Arc::clone(&self.db);
            let shutdown = shutdown.clone();
            async move {
                broadcast_loop(db, subscription_rx, tx, shutdown).await;
                Ok::<(), StorageError>(())
            }
        });

        // Process jobs reported on rx
        set.spawn({
            let shutdown = shutdown.clone();
            let this = Arc::clone(self);
            async move { this.job_loop(rx, shutdown).await }
        });

        // Errors at this level are all considered unrecoverable.
        // Give up if one subtask fails, and forward the error.
        while let Some(result) = set.join_next().await {
            if let Err(err) = result.map_err(StorageError::from).flatten() {
                shutdown.cancel();

                // Avoiding join_all to not panic if one job panicked.
                while set.join_next().await.is_some() {}

                return Err(err);
            }
        }

        Ok(())
    }

    /// Process all jobs.
    ///
    /// This loop is controlled by the internal mpsc channel `rx`.
    async fn job_loop(
        self: &Arc<Engine>,
        mut rx: mpsc::Receiver<JobLoopEvent>,
        shutdown: CancellationToken,
    ) -> Result<(), StorageError> {
        let tag = self.db.tag();
        let mut tracker = JobTracker::new();

        self.scan(&mut tracker, &shutdown).await?;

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
                        Some(JobLoopEvent::JobCancelled(pathid, jobid)) => {
                            self.cancel(pathid, jobid, &mut tracker);
                        }
                        Some(JobLoopEvent::ScheduleJob(pathid)) => {
                            let entry = get_job_entry(&self.db, pathid).await?;
                            self.schedule(pathid, entry, &mut tracker)?;
                        }
                        Some(JobLoopEvent::Scan) => {
                            self.scan(&mut tracker, &shutdown).await?;
                        }
                    }
                }

                // Handle result from processing tasks.
                Some((pathid, jobid, err)) = tracker.join_next() => {
                    if let Some(err) = err {
                        // process_job() is supposed to catch errors
                        // coming from the processor and update the job
                        // entries to reflect its state.
                        //
                        // If it fails to do the latter, then that's
                        // considered unrecoverable as the database is
                        // likely in an unusable state, so we forward it
                        // here.
                        log::error!("[{tag}] Handling of job #{jobid} for {pathid:?} failed: {err}");
                        return Err(err);
                    }
                }
            );
        }
    }

    /// Cancel a specific job, if it is running.
    fn cancel(&self, pathid: PathId, jobid: JobId, tracker: &mut JobTracker) {
        if tracker.cancel(pathid, jobid) {
            log::debug!("[{}] Cancel job #{jobid} for {pathid:?}", self.db.tag());
        }
    }

    /// Schedule processor for the given job, if any.
    ///
    /// This does nothing if the exact same job is already being processed. Otherwise, it
    /// cancels or replaces whatever job is running.
    fn schedule(
        self: &Arc<Engine>,
        pathid: PathId,
        entry: Option<JobTableEntry>,
        tracker: &mut JobTracker,
    ) -> Result<(), StorageError> {
        let tag = self.db.tag();

        if entry
            .as_ref()
            .is_some_and(|e| tracker.is_processing(pathid, e.jobid))
        {
            // Already running; leave it in place
            return Ok(());
        }

        // From this point on, we know we're going to cancel or
        // replace any existing task
        if let Some(jobid) = tracker.cancel_for_path(pathid) {
            log::debug!(
                "[{}] Stop abandoned job #{jobid} for {pathid:?}",
                self.db.tag()
            );
        }

        // Schedule another task, if necessary.
        if let Some(entry) = entry
            && (entry.failure_count == 0 || entry.backoff.is_some())
        {
            log::debug!(
                "[{tag}] Start job #{} for {pathid:?}: {:?}",
                entry.jobid,
                entry.job
            );

            tracker.spawn(pathid, entry.jobid, {
                let this = Arc::clone(self);
                async move { this.process_job(pathid, entry).await }
            });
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
        self: &Arc<Engine>,
        pathid: PathId,
        entry: JobTableEntry,
    ) -> Result<(), StorageError> {
        let tag = self.db.tag();
        let JobTableEntry {
            jobid,
            job,
            mut failure_count,
            mut backoff,
        } = entry;

        loop {
            if failure_count > 0 {
                match &backoff {
                    None => {
                        // This job was abandoned; there's nothing more to do
                        return Ok(());
                    }
                    Some(backoff) => {
                        log::debug!(
                            "[{tag}] Job #{jobid} for {pathid:?}, attempt #{} : wait until {backoff:?}",
                            failure_count + 1
                        );
                        time::sleep(backoff.duration_since(UnixTime::now())).await;
                    }
                }
            }
            log::trace!(
                "[{tag}] Job #{jobid} for {pathid:?}, attempt #{}: run {job:?}",
                failure_count + 1,
            );

            // Spawning a separate task for processing to catch panics and treat them as failures.
            let result: Result<JobStatus, anyhow::Error> = AbortOnDropHandle::new(tokio::spawn({
                let this = Arc::clone(self);
                let job = job.clone();
                async move {
                    let fut = (this.processor)(&this.db, jobid, pathid, job);
                    drop(this);
                    fut.await
                }
            }))
            .await
            .map_err(|err| err.into())
            .flatten();
            if matches!(&result, Ok(JobStatus::Done)) {
                log::trace!(
                    "[{tag}] Job #{jobid} for {pathid:?}, attempt #{} succeeded",
                    failure_count + 1
                );
                mark_done(&self.db, pathid, jobid).await?;
                return Ok(());
            }
            log::warn!(
                "[{tag}] Job #{jobid} for {pathid:?}, attempt #{} failed: {:?}",
                failure_count + 1,
                result
            );

            failure_count += 1;
            backoff = (self.retry_strategy)(failure_count).map(|d| UnixTime::now().plus(d));
            if backoff.is_none() {
                log::warn!(
                    "[{tag}] Job #{jobid} for {pathid:?} abandoned after {failure_count} failures.",
                );
            }

            let written = mark_failed(&self.db, pathid, jobid, backoff).await?;
            if !written {
                // Job is outdated. Give up. This is a normal end.
                return Ok(());
            }
        }
    }

    /// Take into account all jobs read from the database, all at once.
    ///
    /// Also, if there are jobs processing that are not on the
    /// database, cancel them. This is useful when re-scanning the jobs,
    /// after the broadcast channel was found lagging..
    async fn scan(
        self: &Arc<Engine>,
        tracker: &mut JobTracker,
        shutdown: &CancellationToken,
    ) -> Result<(), StorageError> {
        let all_jobs_fut = self.db.read_with(|txn| {
            let jobs = txn.read_jobs()?;
            let iter = jobs.all_jobs();

            iter.collect::<Result<Vec<_>, _>>()
        });
        let all_jobs = tokio::select!(
            _ = shutdown.cancelled() => {
                // Give up right away, ignore the result
                return Ok(());
            },
            all_jobs = all_jobs_fut => {
                all_jobs
            }
        )?;

        let mut processing = tracker.processing().collect::<HashMap<PathId, JobId>>();
        for (pathid, _) in &all_jobs {
            processing.remove(&pathid);
        }
        for (pathid, jobid) in processing {
            self.cancel(pathid, jobid, tracker);
        }

        for (pathid, entry) in all_jobs {
            self.schedule(pathid, Some(entry), tracker)?;
        }

        Ok(())
    }
}

/// Events sent through the internal mpsc channel.
#[derive(Debug, PartialEq, Eq)]
enum JobLoopEvent {
    /// Check whether a job is active on the database and start or
    /// stop the corresponding processor.
    ScheduleJob(PathId),

    /// A job was cancelled. The job has been removed from the job table.
    JobCancelled(PathId, JobId),

    /// Fetch all jobs from the database and check them all. This is
    /// necessary at startup or if the broadcast channels lags.
    Scan,
}

/// Listen to [JobEvent]s from the broadcast receiver and forwards them
/// to the internal mpsc channel.
///
/// If a lag is detected in the broadcast receiver, send
/// [JobLoopEvent::Scan] to catch up on any missed jobs.
async fn broadcast_loop(
    db: Arc<ArenaDatabase>,
    mut subscription_rx: broadcast::Receiver<JobEvent>,
    tx: mpsc::Sender<JobLoopEvent>,
    shutdown: CancellationToken,
) {
    loop {
        tokio::select!(@{
            start = {
                tokio::macros::support::thread_rng_n(BRANCHES)
            };
            ()
        }_ = shutdown.cancelled() => return,_ = tx.closed() => return,received = subscription_rx.recv() => {
            match received {
                Ok(JobEvent::Created(pathid)) => {
                    if tx.send(JobLoopEvent::ScheduleJob(pathid)).await.is_err(){
                        return;
                    }
                }Ok(JobEvent::Cancelled(pathid, jobid)) => {
                    if tx.send(JobLoopEvent::JobCancelled(pathid,jobid)).await.is_err(){
                        return;
                    }
                }Err(broadcast::error::RecvError::Closed) => {
                    return;
                }Err(broadcast::error::RecvError::Lagged(_)) => {
                    log::warn!("[{}] Dirty loop lagged. Rescan required.",db.tag());
                    if tx.send(JobLoopEvent::Scan).await.is_err(){
                        return;
                    }
                }
            }
        });
    }
}

/// Get a [JobTableEntry] from the database.
async fn get_job_entry(
    db: &Arc<ArenaDatabase>,
    pathid: PathId,
) -> Result<Option<JobTableEntry>, StorageError> {
    db.read_with(move |txn| txn.read_jobs()?.get_at_pathid(pathid))
        .await
}

/// Remove a completed job from the database.
async fn mark_done(
    db: &Arc<ArenaDatabase>,
    pathid: PathId,
    jobid: JobId,
) -> Result<(), StorageError> {
    db.write_with(move |txn| {
        {
            let mut tree = txn.write_tree()?;
            let cache = txn.read_cache()?;
            let marks = txn.read_marks()?;
            let blobs = txn.read_blobs()?;
            txn.write_jobs()?
                .mark_done(&mut tree, &cache, &blobs, &marks, pathid, jobid)?;
        }
        txn.commit()?;

        Ok(())
    })
    .await
}

/// Mark a job as failed.
///
/// If `backoff` is not None, the failure can be retried after that
/// time. If it is none, the failure is not retryable.
///
/// If the job doesn't match `jobid` anymore, the attempted job is
/// outdated, so do nothing and return false.
async fn mark_failed(
    db: &Arc<ArenaDatabase>,
    pathid: PathId,
    jobid: JobId,
    backoff: Option<UnixTime>,
) -> Result<bool, StorageError> {
    db.write_with(move |txn| {
        let written = txn
            .write_jobs()?
            .mark_failed(pathid, jobid, backoff.as_ref())?;
        txn.commit()?;

        Ok(written)
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Job;
    use assert_fs::TempDir;
    use assert_fs::prelude::{PathChild, PathCreateDir};
    use assert_unordered::assert_eq_unordered;
    use realize_types::{Arena, Hash, Path};
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use tokio::task::{self, JoinHandle};
    use tokio::time::Instant;

    const VERSION_1: Hash = Hash([1u8; 32]);
    const VERSION_2: Hash = Hash([2u8; 32]);
    const TIMEOUT: Duration = Duration::from_secs(5);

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

    impl Engine {
        fn start(self: &Arc<Self>) -> EngineHandle {
            let shutdown = CancellationToken::new();
            let handle = tokio::spawn({
                let this = Arc::clone(self);
                let shutdown = shutdown.clone();
                async move { this.run(shutdown).await }
            });

            EngineHandle { shutdown, handle }
        }

        fn start_job_loop(self: &Arc<Self>, rx: mpsc::Receiver<JobLoopEvent>) -> EngineHandle {
            let shutdown = CancellationToken::new();
            let handle = tokio::spawn({
                let this = Arc::clone(self);
                let shutdown = shutdown.clone();
                async move { this.job_loop(rx, shutdown).await }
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

        fn all_job_ids(&self) -> anyhow::Result<Vec<PathId>> {
            let txn = self.db.begin_read()?;
            let jobs: Result<Vec<_>, _> = txn
                .read_jobs()?
                .all_jobs()
                .map(|r| r.map(|(k, _)| k))
                .collect();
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

        let handle = Engine::new(&fixture.db, never_retry, |_, _, _, _| async {
            Ok(JobStatus::Done)
        })
        .start();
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
        let handle = Engine::new(&fixture.db, never_retry, move |_, _, _, job| {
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
            .wait_until(|| Ok(fixture.all_job_ids()?.is_empty()))
            .await?;

        handle.stop().await?;

        Ok(())
    }

    #[tokio::test]
    async fn processes_new_job_after_startup() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let (tx, mut rx) = mpsc::unbounded_channel();
        let handle = Engine::new(&fixture.db, never_retry, move |_, _, _, job| {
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

    #[tokio::test(start_paused = true)]
    async fn retries_failed_job_until_success() -> anyhow::Result<()> {
        retry_until_success(|| Err(anyhow::anyhow!("fake"))).await
    }

    #[tokio::test(start_paused = true)]
    async fn retries_jobstatus_abandoned_until_success() -> anyhow::Result<()> {
        retry_until_success(|| Ok(JobStatus::Abandoned("cause"))).await
    }

    #[tokio::test(start_paused = true)]
    async fn retries_jobstatus_cancelled_until_success() -> anyhow::Result<()> {
        retry_until_success(|| Ok(JobStatus::Cancelled)).await
    }

    #[tokio::test(start_paused = true)]
    async fn retries_jobstatus_nopeers_until_success() -> anyhow::Result<()> {
        retry_until_success(|| Ok(JobStatus::NoPeers)).await
    }

    async fn retry_until_success(
        create_err: impl Fn() -> Result<JobStatus, anyhow::Error> + Sync + Send + Clone + 'static,
    ) -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let path = Path::parse("flaky.txt")?;
        let pathid = fixture.create_file(&path)?;
        let entry = fixture.get_job(pathid)?.unwrap();

        let seen_counts = Arc::new(Mutex::new(Vec::new()));
        let attempts = Arc::new(AtomicUsize::new(0));
        let engine = Engine::new(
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
                let create_err = create_err.clone();
                move |_, _, _, _| {
                    let attempts = Arc::clone(&attempts);
                    let create_err = create_err.clone();
                    async move {
                        let n = attempts.fetch_add(1, Ordering::SeqCst) + 1;
                        if n < 3 {
                            create_err()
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
        let engine = Engine::new(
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
                move |_, _, _, _| {
                    let attempts = Arc::clone(&attempts);
                    async move {
                        attempts.fetch_add(1, Ordering::SeqCst);
                        Err(anyhow::anyhow!("fake"))
                    }
                }
            },
        );

        engine.process_job(pathid, entry).await?;

        assert_eq!(3, attempts.load(Ordering::SeqCst));
        assert_eq!(
            Some(JobTableEntry {
                jobid: JobId(1),
                job: download_job(&path, VERSION_1),
                failure_count: 3,
                backoff: None,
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
        mark_failed(&fixture.db, abandoned_pathid, JobId(1), None).await?;

        let seen = Arc::new(Mutex::new(Vec::new()));
        let handle = Engine::new(&fixture.db, never_retry, {
            let seen = Arc::clone(&seen);
            move |_, _, _, job| {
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
                jobid: JobId(1),
                job: download_job(&abandoned_path, VERSION_1),
                failure_count: 1,
                backoff: None,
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
        mark_failed(&fixture.db, pathid, JobId(1), Some(backoff)).await?;

        let started = Instant::now();
        let (tx, mut rx) = mpsc::unbounded_channel();
        let handle = Engine::new(&fixture.db, never_retry, move |_, _, _, job| {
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
    async fn cancels_job_when_removed_from_db() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let path = Path::parse("cancel_me.txt")?;
        let pathid = fixture.create_file(&path)?;

        let fail_first = Arc::new(AtomicBool::new(true));
        let (tx, mut rx) = mpsc::unbounded_channel();
        let engine = Engine::new(&fixture.db, always_retry, move |_, _, _, job| {
            let fail_first = Arc::clone(&fail_first);
            let tx = tx.clone();
            async move {
                let _ = tx.send(job);
                if fail_first.swap(false, Ordering::SeqCst) {
                    Err(anyhow::anyhow!("fake"))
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
                        backoff: Some(_),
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
        let handle = Engine::new(&fixture.db, never_retry, move |_, _, _, _| {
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
        let handle = Engine::new(&fixture.db, always_retry, move |_, _, _, job| {
            let tx = tx.clone();
            async move {
                let _ = tx.send(job.clone());
                match job {
                    StorageJob::External(Job::Download(_, hash)) if hash == VERSION_1 => {
                        Err(anyhow::anyhow!("fake"))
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
        let handle = Engine::new(&fixture.db, never_retry, move |_, _, _, job| {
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

        let engine = Engine::new(&fixture.db, always_retry, {
            let attempts = Arc::clone(&attempts);
            let v1_release = Arc::clone(&v1_release);
            move |_, _, _, _| {
                let attempts = Arc::clone(&attempts);
                let v1_started_tx = v1_started_tx.clone();
                let v1_release = Arc::clone(&v1_release);
                async move {
                    attempts.fetch_add(1, Ordering::SeqCst);
                    let _ = v1_started_tx.send(());
                    v1_release.notified().await;
                    Err(anyhow::anyhow!("fake"))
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
            Some(JobTableEntry::new(JobId(2), download_job(&path, VERSION_2))),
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
        broadcast_tx.send(JobEvent::Created(PathId(1)))?;
        broadcast_tx.send(JobEvent::Created(PathId(2)))?;
        broadcast_tx.send(JobEvent::Created(PathId(3)))?;
        broadcast_tx.send(JobEvent::Created(PathId(4)))?;

        let handle = tokio::spawn(broadcast_loop(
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
            Some(JobLoopEvent::ScheduleJob(PathId(3))),
            time::timeout(TIMEOUT, rx.recv()).await?
        );
        assert_eq!(
            Some(JobLoopEvent::ScheduleJob(PathId(4))),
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

        let engine = Engine::new(&fixture.db, always_retry, {
            let deleted_path = deleted_path.clone();
            move |_, _, _, job| {
                let deleted_path = deleted_path.clone();
                let deleted_tx = deleted_tx.clone();
                let fail_deleted = Arc::clone(&fail_deleted);
                async move {
                    match &job {
                        StorageJob::External(Job::Download(p, _)) if *p == deleted_path => {
                            let _ = deleted_tx.send(job);
                            if fail_deleted.swap(false, Ordering::SeqCst) {
                                Err(anyhow::anyhow!("fake"))
                            } else {
                                Ok(JobStatus::Done)
                            }
                        }
                        _ => Ok(JobStatus::Done),
                    }
                }
            }
        });
        let handle = engine.start_job_loop(rx);

        // Start deleted_path and wait until it fails once and enters its 60s backoff sleep.
        tx.send(JobLoopEvent::ScheduleJob(deleted_pathid)).await?;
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
                    && fixture.all_job_ids()?.is_empty()
                    && Arc::strong_count(&engine) == 2)
            })
            .await?;

        // Recreating deleted_path should run immediately, proving job_map was also cleaned up.
        let recreated_pathid = fixture.create_file(&deleted_path)?;
        tx.send(JobLoopEvent::ScheduleJob(recreated_pathid)).await?;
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

        let handle = Engine::new(&fixture.db, never_retry, {
            let panic_path = panic_path.clone();
            move |_, _, _, job| {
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
                            backoff: None,
                            ..
                        })
                    ))
            })
            .await?;

        assert_eq!(
            Some(JobTableEntry {
                jobid: JobId(1),
                job: download_job(&panic_path, VERSION_1),
                failure_count: 1,
                backoff: None,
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
        let engine = Engine::new(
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
                move |_, _, _, _| {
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

    #[tokio::test]
    async fn replaces_same_job_when_recreated_with_new_job_id() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let path = Path::parse("recreated.txt")?;
        let pathid = fixture.create_file(&path)?;

        let (tx, rx) = mpsc::channel(16);
        let fail_first = Arc::new(AtomicBool::new(true));
        let (started_tx, mut started_rx) = mpsc::unbounded_channel();
        let engine = Engine::new(&fixture.db, always_retry, move |_, _, _, job| {
            let fail_first = Arc::clone(&fail_first);
            let started_tx = started_tx.clone();
            async move {
                let _ = started_tx.send(job);
                if fail_first.swap(false, Ordering::SeqCst) {
                    Err(anyhow::anyhow!("fake"))
                } else {
                    Ok(JobStatus::Done)
                }
            }
        });
        let handle = engine.start_job_loop(rx);

        // First attempt (JobId(1)) fails and enters 60s backoff.
        tx.send(JobLoopEvent::ScheduleJob(pathid)).await?;
        let _ = time::timeout(TIMEOUT, started_rx.recv()).await?.unwrap();
        fixture
            .wait_until(|| {
                Ok(matches!(
                    fixture.get_job(pathid)?,
                    Some(JobTableEntry {
                        jobid: JobId(1),
                        failure_count: 1,
                        backoff: Some(_),
                        ..
                    })
                ))
            })
            .await?;

        // Transition VERSION_1 -> VERSION_2 -> VERSION_1 before notifying job_loop,
        // so job_loop sees the identical StorageJob at the same PathId with a new JobId.
        assert_eq!(pathid, fixture.update_file(&path)?);
        assert_eq!(pathid, fixture.create_file(&path)?);
        assert_eq!(
            Some(JobTableEntry::new(JobId(3), download_job(&path, VERSION_1))),
            fixture.get_job(pathid)?
        );

        // MaybeSchedule sees JobId(3) != JobId(1) and immediately runs the new job.
        tx.send(JobLoopEvent::ScheduleJob(pathid)).await?;
        let job = time::timeout(TIMEOUT, started_rx.recv()).await?.unwrap();
        assert_eq!(download_job(&path, VERSION_1), job);
        fixture
            .wait_until(|| Ok(fixture.get_job(pathid)?.is_none()))
            .await?;

        handle.stop().await?;

        Ok(())
    }

    struct SendOnDrop(mpsc::UnboundedSender<JobId>, JobId);

    impl Drop for SendOnDrop {
        fn drop(&mut self) {
            let _ = self.0.send(self.1);
        }
    }

    #[tokio::test]
    async fn reset_job_aborts_running_and_schedules_new_job() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let path = Path::parse("reset.txt")?;
        let pathid = fixture.create_file(&path)?;

        let (started_tx, mut started_rx) = mpsc::unbounded_channel();
        let (aborted_tx, mut aborted_rx) = mpsc::unbounded_channel();
        let engine = Engine::new(&fixture.db, never_retry, move |_, jobid, _, _| {
            let started_tx = started_tx.clone();
            let aborted_tx = aborted_tx.clone();
            async move {
                let _ = started_tx.send(jobid);
                if jobid == JobId(1) {
                    let _guard = SendOnDrop(aborted_tx, jobid);
                    std::future::pending::<()>().await;
                }
                Ok(JobStatus::Done)
            }
        });
        let handle = engine.start();

        // First attempt (JobId(1)) starts and hangs.
        assert_eq!(
            JobId(1),
            time::timeout(TIMEOUT, started_rx.recv()).await?.unwrap()
        );

        // Reset aborts JobId(1) and schedules JobId(2), which succeeds.
        assert!(crate::arena::job::reset_job(&fixture.db, &path).await?);
        assert_eq!(
            JobId(1),
            time::timeout(TIMEOUT, aborted_rx.recv()).await?.unwrap()
        );
        assert_eq!(
            JobId(2),
            time::timeout(TIMEOUT, started_rx.recv()).await?.unwrap()
        );
        fixture
            .wait_until(|| Ok(fixture.get_job(pathid)?.is_none()))
            .await?;

        handle.stop().await?;

        Ok(())
    }

    #[tokio::test]
    async fn cancel_job_aborts_running_and_does_not_reschedule() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let path = Path::parse("cancel.txt")?;
        let pathid = fixture.create_file(&path)?;

        let (started_tx, mut started_rx) = mpsc::unbounded_channel();
        let (aborted_tx, mut aborted_rx) = mpsc::unbounded_channel();
        let engine = Engine::new(&fixture.db, always_retry, move |_, jobid, _, _| {
            let started_tx = started_tx.clone();
            let aborted_tx = aborted_tx.clone();
            async move {
                let _ = started_tx.send(jobid);
                let _guard = SendOnDrop(aborted_tx, jobid);
                std::future::pending::<()>().await;
                #[allow(unreachable_code)]
                Ok(JobStatus::Done)
            }
        });
        let handle = engine.start();

        // First attempt (JobId(1)) starts and hangs.
        assert_eq!(
            JobId(1),
            time::timeout(TIMEOUT, started_rx.recv()).await?.unwrap()
        );

        // Cancel aborts JobId(1) and leaves JobId(2) abandoned (failure_count = 1, backoff = None).
        assert!(crate::arena::job::cancel_job(&fixture.db, &path).await?);
        assert_eq!(
            JobId(1),
            time::timeout(TIMEOUT, aborted_rx.recv()).await?.unwrap()
        );

        assert_eq!(
            Some(JobTableEntry {
                jobid: JobId(2),
                job: download_job(&path, VERSION_1),
                failure_count: 1,
                backoff: None,
            }),
            fixture.get_job(pathid)?
        );

        // No new job should be scheduled.
        assert!(
            time::timeout(Duration::from_millis(100), started_rx.recv())
                .await
                .is_err()
        );

        handle.stop().await?;

        Ok(())
    }
}
