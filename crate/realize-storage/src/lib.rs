use crate::arena::db::ArenaDatabase;
use crate::config::WatcherConfig;
use anyhow::Context;
use arena::{ArenaStorage, reader, rsync};
use config::StorageConfig;
use futures::future::BoxFuture;
use global::db::GlobalDatabase;
use realize_types::{self, Arena, ByteRange, Delta, Path, Peer, Signature};
use std::collections::{BTreeSet, HashMap};
use std::path::PathBuf;
use std::sync::{Arc, RwLock, Weak};
use tokio::io::{AsyncRead, AsyncSeek};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use utils::redb_utils;

mod arena;
pub mod config;
mod error;
mod global;
#[cfg(any(test, feature = "testing"))]
pub mod testing;
mod types;
pub mod utils;

pub use arena::blob::{Blob, BlobIncomplete};
pub use arena::engine::JobStatus;
pub use arena::notifier::Notification;
pub use arena::notifier::Progress;
pub use arena::types::{
    CacheStatus, DirMetadata, FileMetadata, FileRealm, Job, JobInfo, Mark, Metadata,
    RemoteAvailability, Version,
};
pub use error::{SanityCheck, StorageError};
pub use global::fs::{FileContent, Filesystem, FsLoc};
pub use types::{Inode, JobId, PathId};

/// Processor for external jobs.
pub trait JobProcessor: Sync + Send + 'static {
    /// Process a single external job.
    fn process(
        &self,
        arena: Arena,
        job_id: JobId,
        pathid: PathId,
        job: Job,
    ) -> impl Future<Output = Result<JobStatus, anyhow::Error>> + Send;
}

/// Type-erased processor for external jobs.
pub(crate) trait DynJobProcessor: Sync + Send + 'static {
    fn process(
        &self,
        arena: Arena,
        job_id: JobId,
        pathid: PathId,
        job: Job,
    ) -> BoxFuture<'_, Result<JobStatus, anyhow::Error>>;
}

impl<P: JobProcessor> DynJobProcessor for P {
    fn process(
        &self,
        arena: Arena,
        job_id: JobId,
        pathid: PathId,
        job: Job,
    ) -> BoxFuture<'_, Result<JobStatus, anyhow::Error>> {
        Box::pin(JobProcessor::process(self, arena, job_id, pathid, job))
    }
}

/// Guard that keeps a registered job processor active in [`Storage`].
///
/// Dropping this guard unregisters the job processor.
#[must_use = "the job processor is unregistered when this guard is dropped"]
pub struct JobProcessorGuard {
    processor: Arc<dyn DynJobProcessor>,
    tx: watch::Sender<Option<Weak<dyn DynJobProcessor>>>,
}

impl Drop for JobProcessorGuard {
    fn drop(&mut self) {
        let ptr = Arc::as_ptr(&self.processor);
        self.tx.send_if_modified(|current| {
            if current
                .as_ref()
                .is_some_and(|w| std::ptr::addr_eq(w.as_ptr(), ptr))
            {
                *current = None;
                log::trace!("JobProcessor released; downloads disabled");

                true
            } else {
                false
            }
        });
    }
}

/// Local storage, including the real store and an unreal cache.
pub struct Storage {
    cache: Arc<Filesystem>,
    arena_storage: Arc<RwLock<HashMap<Arena, ArenaStorage>>>,
    watcher_config: WatcherConfig,
    arena_set_watch_tx: watch::Sender<BTreeSet<Arena>>,
    _arena_set_watch_rx: watch::Receiver<BTreeSet<Arena>>,
    job_processor_watch_tx: watch::Sender<Option<Weak<dyn DynJobProcessor>>>,
    _job_processor_watch_rx: watch::Receiver<Option<Weak<dyn DynJobProcessor>>>,
}

impl Storage {
    /// Create and initialize storage from its configuration.
    pub async fn from_config(config: &StorageConfig) -> anyhow::Result<Arc<Self>> {
        let mut arena_storage = HashMap::new();
        let globaldb = create_globaldb(&config.cache.db)
            .await
            .with_context(|| format!("global database {:?}", config.cache.db))?;
        let cache = Filesystem::with_db(globaldb).await?;
        let (arena_set_watch_tx, arena_set_watch_rx) = watch::channel(cache.arenas().collect());
        let (job_processor_watch_tx, job_processor_watch_rx) = watch::channel(None);
        for arena in cache.arenas() {
            if let Some(db) = cache.arena_db(arena) {
                log::debug!(
                    "[{}] Arena setup with datadir {:?}",
                    db.tag(),
                    db.cache().datadir()
                );
                arena_storage.insert(
                    arena,
                    ArenaStorage::spawn(&&db, &config.watcher, job_processor_watch_tx.subscribe())
                        .await
                        .with_context(|| format!("in arena {arena}"))?,
                );
            }
        }

        Ok(Arc::new(Self {
            cache,
            watcher_config: config.watcher.clone(),
            arena_storage: Arc::new(RwLock::new(arena_storage)),
            arena_set_watch_tx,
            _arena_set_watch_rx: arena_set_watch_rx,
            job_processor_watch_tx,
            _job_processor_watch_rx: job_processor_watch_rx,
        }))
    }

    pub async fn create_arena(
        &self,
        arena: Arena,
        datadir: &std::path::Path,
    ) -> Result<(), StorageError> {
        log::debug!("[{}] Create arena with directory {:?}", arena, datadir);
        let db = self.cache.add_arena(arena, datadir).await?;
        // TODO: deal with the situation where db is created but
        // ArenaStorage::with_db fails.
        let storage = ArenaStorage::spawn(
            &&db,
            &self.watcher_config,
            self.job_processor_watch_tx.subscribe(),
        )
        .await?;
        let mut lock = self.arena_storage.write().unwrap();
        lock.insert(arena, storage);
        let _ = self
            .arena_set_watch_tx
            .send(lock.keys().map(|a| *a).collect());

        Ok(())
    }

    /// Remove the given arena.
    ///
    /// If the arena was actually removed by this call, returns
    /// `(datadir, workdir)`, with `datadir` the directory storing the
    /// local files, and `workdir`, the directory storing the database
    /// and blobs.
    pub async fn remove_arena(
        &self,
        arena: Arena,
    ) -> Result<Option<(PathBuf, PathBuf)>, StorageError> {
        let mut dirs = None;

        self.cache.remove_arena(arena).await?;
        let storage = {
            let mut lock = self.arena_storage.write().unwrap();
            let storage = lock.remove(&arena);
            let _ = self
                .arena_set_watch_tx
                .send(lock.keys().map(|a| *a).collect());
            storage
        };
        if let Some(storage) = storage {
            dirs = Some((
                storage.db.datadir().to_path_buf(),
                storage.db.workdir().to_path_buf(),
            ));
            storage.shutdown();
            storage.closed().await;
        }

        Ok(dirs)
    }

    /// Return a handle on the unreal cache.
    pub fn cache(&self) -> &Arc<Filesystem> {
        &self.cache
    }

    /// Return the set of registered arenas.
    ///
    /// This is a snapshot. Call [Storage::watch_arenas] to be kept
    /// up-to-date.
    pub fn arenas(&self) -> BTreeSet<Arena> {
        self.arena_storage
            .read()
            .unwrap()
            .iter()
            .map(|(a, _)| *a)
            .collect()
    }

    /// Watch for changes in set of arenas.
    pub fn watch_arenas(&self) -> watch::Receiver<BTreeSet<Arena>> {
        self.arena_set_watch_tx.subscribe()
    }

    /// Subscribe to shared file notifications in the given arena.
    pub async fn subscribe(
        &self,
        arena: Arena,
        tx: mpsc::Sender<Notification>,
        progress: Option<Progress>,
    ) -> Result<JoinHandle<anyhow::Result<()>>, StorageError> {
        arena::notifier::subscribe(self.arena_db(arena)?, tx, progress).await
    }

    /// Register a processor for external jobs.
    ///
    /// The processor remains registered until the returned [`JobProcessorGuard`]
    /// is dropped or replaced by another call to [`Storage::set_job_processor`].
    pub fn set_job_processor<P: JobProcessor>(
        &self,
        processor: &Arc<P>,
    ) -> Result<JobProcessorGuard, StorageError> {
        log::trace!("JobProcessor specified; will handle downloads");
        let processor: Arc<dyn DynJobProcessor> = processor.clone();
        let weak = Arc::downgrade(&processor);
        self.job_processor_watch_tx
            .send(Some(weak))
            .map_err(|_| StorageError::Unavailable)?;

        Ok(JobProcessorGuard {
            processor,
            tx: self.job_processor_watch_tx.clone(),
        })
    }

    /// Take into account notification from a remote peer.
    pub async fn update(&self, peer: Peer, notification: Notification) -> Result<(), StorageError> {
        self.cache().update(peer, notification).await
    }

    /// Set the default mark for the files in the given arena.
    pub async fn set_arena_mark(
        self: &Arc<Self>,
        arena: Arena,
        mark: Mark,
    ) -> Result<(), StorageError> {
        let db = self.arena_db(arena)?;
        arena::mark::set_arena_mark_async(&db, mark).await
    }

    /// Set the default mark for the files in the given arena.
    pub async fn set_mark(
        self: &Arc<Self>,
        arena: Arena,
        path: &Path,
        mark: Mark,
    ) -> Result<(), StorageError> {
        let db = self.arena_db(arena)?;
        arena::mark::set_async(&db, path, mark).await
    }

    /// Get the mark for a specific path in the given arena.
    pub async fn get_mark(
        self: &Arc<Self>,
        arena: Arena,
        path: &Path,
    ) -> Result<Mark, StorageError> {
        let db = self.arena_db(arena)?;
        arena::mark::get_async(&db, path).await
    }

    /// Get the default mark for the files in the given arena.
    pub async fn get_arena_mark(self: &Arc<Self>, arena: Arena) -> Result<Mark, StorageError> {
        let db = self.arena_db(arena)?;
        arena::mark::get_arena_mark_async(&db).await
    }

    /// Get a reader on the given file, if possible.
    pub async fn reader(
        &self,
        arena: Arena,
        path: &realize_types::Path,
    ) -> Result<impl AsyncRead + AsyncSeek, StorageError> {
        let db = self.arena_db(arena)?;

        reader::open(&db, path).await
    }

    pub async fn rsync(
        &self,
        arena: Arena,
        path: &realize_types::Path,
        range: &ByteRange,
        sig: Signature,
    ) -> anyhow::Result<Delta, StorageError> {
        let db = self.arena_db(arena)?;

        rsync::diff(&db, path, range, sig).await
    }

    /// Return all jobs for an arena.
    pub async fn all_jobs(&self, arena: Arena) -> Result<Vec<JobInfo>, StorageError> {
        let db = self.arena_db(arena)?;

        arena::job::all_jobinfos(&db).await
    }

    /// Return the job currently available for the given path.
    pub async fn job_for_pathid(
        &self,
        arena: Arena,
        pathid: PathId,
    ) -> Result<Option<JobInfo>, StorageError> {
        let db = self.arena_db(arena)?;

        arena::job::jobinfo_for_pathid(&db, pathid).await
    }

    /// Reset the job for the given path, if any.
    ///
    /// This forces the job to restart from scratch, forgetting any
    /// failures.
    ///
    /// Returns true if a job existed for `path` and was reset.
    pub async fn reset_job(&self, arena: Arena, path: &Path) -> Result<bool, StorageError> {
        let db = self.arena_db(arena)?;

        arena::job::reset_job(&db, path).await
    }

    /// Cancel the job for the given path, if any.
    ///
    /// This stops processing for the job and makes sure it won't be
    /// scheduled again.
    ///
    /// The job is given a new job id with a `failure_count` to 1 and
    /// no `backoff` time, meaning that it will never be retried.
    ///
    /// Returns true if a job existed for `path` and was cancelled.
    pub async fn cancel_job(&self, arena: Arena, path: &Path) -> Result<bool, StorageError> {
        let db = self.arena_db(arena)?;

        arena::job::cancel_job(&db, path).await
    }

    /// Return the [ArenaDatabase] for the given arena.
    fn arena_db(&self, arena: Arena) -> Result<Arc<ArenaDatabase>, StorageError> {
        Ok(self
            .arena_storage
            .read()
            .unwrap()
            .get(&arena)
            .ok_or_else(|| StorageError::UnknownArena(arena))?
            .db
            .clone())
    }
}

async fn create_globaldb(path: &std::path::Path) -> anyhow::Result<Arc<GlobalDatabase>> {
    Ok(GlobalDatabase::new(redb_utils::open(path).await?)?)
}

#[cfg(test)]
mod tests {
    use assert_fs::{
        TempDir,
        prelude::{PathChild, PathCreateDir},
    };
    use futures::future;

    use super::*;

    struct Fixture {
        tempdir: TempDir,
        arena: Arena,
        storage: Arc<Storage>,
    }

    impl Fixture {
        async fn setup() -> anyhow::Result<Self> {
            let _ = env_logger::try_init();
            let tempdir = TempDir::new()?;
            let arena = Arena::from("myarena");
            let datadir = tempdir.child(arena.as_str());
            datadir.create_dir_all()?;
            let storage = testing::storage(datadir.path(), [arena]).await?;

            Ok(Self {
                tempdir,
                arena,
                storage,
            })
        }
    }

    /// A JobProcessor that always returns the same result.
    struct FakeJobProcessor {
        /// Keep a copy of Storage to create an arc_cycle.
        _storage: Arc<Storage>,
        status: JobStatus,
    }

    impl FakeJobProcessor {
        fn new(storage: &Arc<Storage>, status: JobStatus) -> Self {
            Self {
                _storage: Arc::clone(storage),
                status,
            }
        }
    }

    impl JobProcessor for FakeJobProcessor {
        fn process(
            &self,
            _arena: Arena,
            _job_id: JobId,
            _pathid: PathId,
            _job: Job,
        ) -> impl Future<Output = Result<JobStatus, anyhow::Error>> + Send {
            future::ready(Ok(self.status.clone()))
        }
    }

    #[tokio::test]
    async fn remove_arena() -> anyhow::Result<()> {
        let fixture = Fixture::setup().await?;

        assert_eq!(BTreeSet::from([fixture.arena]), fixture.storage.arenas());
        let (datadir, workdir) = fixture.storage.remove_arena(fixture.arena).await?.unwrap();
        assert!(workdir.exists());
        assert!(datadir.exists());
        assert_eq!(datadir.join(".realize"), workdir);

        assert!(fixture.storage.arenas().is_empty());
        assert_eq!(None, fixture.storage.cache().arenas().next());
        assert!(
            fixture
                .storage
                .cache()
                .readdir(Inode::ROOT)
                .await?
                .is_empty()
        );

        // A second call does nothing and returns None
        assert!(fixture.storage.remove_arena(fixture.arena).await?.is_none());

        Ok(())
    }

    #[tokio::test]
    async fn watch_arena_set() -> anyhow::Result<()> {
        let fixture = Fixture::setup().await?;

        assert_eq!(BTreeSet::from([fixture.arena]), fixture.storage.arenas());

        let mut watch = fixture.storage.watch_arenas();
        assert_eq!(BTreeSet::from([fixture.arena]), *watch.borrow_and_update());

        let new = Arena::from("new");
        let datadir = fixture.tempdir.child(new.as_str());
        datadir.create_dir_all()?;
        fixture.storage.create_arena(new, &datadir).await?;

        watch.changed().await.unwrap();
        assert_eq!(BTreeSet::from([fixture.arena, new]), *watch.borrow());
        assert_eq!(
            BTreeSet::from([fixture.arena, new]),
            fixture.storage.arenas()
        );

        fixture.storage.remove_arena(new).await?;
        watch.changed().await.unwrap();
        assert_eq!(BTreeSet::from([fixture.arena]), *watch.borrow());
        assert_eq!(BTreeSet::from([fixture.arena]), fixture.storage.arenas());

        Ok(())
    }

    #[tokio::test]
    async fn set_job_processor_avoids_arc_cycle() -> anyhow::Result<()> {
        let fixture = Fixture::setup().await?;
        let mut watch = fixture.storage.job_processor_watch_tx.subscribe();
        assert!(watch.borrow_and_update().is_none());
        assert_eq!(1, Arc::strong_count(&fixture.storage));

        let job = Job::Download(Path::parse("foo")?, realize_types::Hash([1u8; 32]));

        // Register a processor that captures Arc<Storage>.
        let guard1 = fixture
            .storage
            .set_job_processor(&Arc::new(FakeJobProcessor::new(
                &fixture.storage,
                JobStatus::Abandoned("first"),
            )))?;
        assert_eq!(2, Arc::strong_count(&fixture.storage));

        watch.changed().await?;
        let processor1 = watch
            .borrow()
            .as_ref()
            .and_then(Weak::upgrade)
            .expect("processor1 should be registered");
        assert_eq!(
            JobStatus::Abandoned("first"),
            processor1
                .process(fixture.arena, JobId(1), PathId(99), job.clone())
                .await?
        );
        drop(processor1);

        // Replacing with a second processor updates the watch channel.
        let guard2 = fixture
            .storage
            .set_job_processor(&Arc::new(FakeJobProcessor::new(
                &fixture.storage,
                JobStatus::Done,
            )))?;
        assert_eq!(3, Arc::strong_count(&fixture.storage));

        watch.changed().await?;

        // Dropping the superseded guard releases its captured Arc<Storage>
        // without unregistering the newer processor.
        drop(guard1);
        assert_eq!(2, Arc::strong_count(&fixture.storage));
        assert!(!watch.has_changed()?);
        let processor2 = watch
            .borrow()
            .as_ref()
            .and_then(Weak::upgrade)
            .expect("processor2 should remain registered");
        assert_eq!(
            JobStatus::Done,
            processor2
                .process(fixture.arena, JobId(2), PathId(99), job)
                .await?
        );
        drop(processor2);

        // Dropping the active guard unregisters the processor and breaks any
        // potential Arc cycle with Storage.
        drop(guard2);
        watch.changed().await?;
        assert!(watch.borrow().is_none());
        assert_eq!(1, Arc::strong_count(&fixture.storage));

        let weak_storage = Arc::downgrade(&fixture.storage);
        drop(watch);
        drop(fixture);
        assert!(weak_storage.upgrade().is_none());

        Ok(())
    }

    #[tokio::test]
    async fn reset_and_cancel_job() -> anyhow::Result<()> {
        let fixture = Fixture::setup().await?;
        let arena = fixture.arena;
        let path = Path::parse("file.bin")?;
        let hash = realize_types::Hash([4u8; 32]);

        fixture.storage.set_arena_mark(arena, Mark::Keep).await?;
        fixture
            .storage
            .update(
                Peer::from("remote"),
                Notification::Add {
                    arena,
                    index: 1,
                    path: path.clone(),
                    mtime: realize_types::UnixTime::from_secs(1234567890),
                    size: 100,
                    hash: hash.clone(),
                },
            )
            .await?;

        let jobs = fixture.storage.all_jobs(arena).await?;
        assert_eq!(jobs.len(), 1);
        let initial = &jobs[0];
        assert_eq!(initial.failure_count, 0);
        assert_eq!(initial.backoff, None);

        // Cancel sets failure_count = 1, clears backoff, and assigns a new JobId.
        assert!(fixture.storage.cancel_job(arena, &path).await?);
        let cancelled = fixture
            .storage
            .job_for_pathid(arena, initial.pathid)
            .await?
            .expect("job should still exist after cancel");
        assert_ne!(cancelled.jobid, initial.jobid);
        assert_eq!(cancelled.job, initial.job);
        assert_eq!(cancelled.failure_count, 1);
        assert_eq!(cancelled.backoff, None);

        // Reset sets failure_count = 0, clears backoff, and assigns a new JobId.
        assert!(fixture.storage.reset_job(arena, &path).await?);
        let reset = fixture
            .storage
            .job_for_pathid(arena, initial.pathid)
            .await?
            .expect("job should still exist after reset");
        assert_ne!(reset.jobid, cancelled.jobid);
        assert_eq!(reset.job, initial.job);
        assert_eq!(reset.failure_count, 0);
        assert_eq!(reset.backoff, None);

        // Nonexistent path returns Ok(false).
        let missing = Path::parse("missing.bin")?;
        assert!(!fixture.storage.cancel_job(arena, &missing).await?);
        assert!(!fixture.storage.reset_job(arena, &missing).await?);

        // Unknown arena returns Err(StorageError::UnknownArena).
        let unknown = Arena::from("unknown");
        assert!(matches!(
            fixture.storage.cancel_job(unknown, &path).await,
            Err(StorageError::UnknownArena(a)) if a == unknown
        ));
        assert!(matches!(
            fixture.storage.reset_job(unknown, &path).await,
            Err(StorageError::UnknownArena(a)) if a == unknown
        ));

        Ok(())
    }
}
