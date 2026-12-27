use crate::arena::blob::BlobReadOperations;
use crate::arena::cache::CacheReadOperations;
use crate::arena::db::{AfterCommit, Tag};
use crate::arena::engine;
use crate::arena::fs::TreeLoc;
use crate::arena::tree::{TreeExt, TreeReadOperations, WritableOpenTree};
use crate::arena::types::{JobTableEntry, StorageJob};
use crate::types::PathId;
use crate::utils::holder::Holder;
use crate::{RetryJob, StorageError};
use realize_types::UnixTime;
use redb::{ReadableTable, Table};
use tokio::sync::broadcast;

pub(crate) struct Jobs {
    /// Broadcast paths whose job changed.
    tx: broadcast::Sender<PathId>,
}

impl Jobs {
    pub(crate) fn new() -> Self {
        let (tx, _) = broadcast::channel(32);

        Self { tx }
    }

    /// Subscribe to paths whose job changed.
    #[allow(dead_code)] // work in progress
    pub(crate) fn subscribe(&self) -> broadcast::Receiver<PathId> {
        self.tx.subscribe()
    }
}

/// Access jobs on the database.
pub(crate) struct ReadableOpenJob<JT>
where
    JT: ReadableTable<PathId, Holder<'static, JobTableEntry>>,
{
    job_table: JT,
}

impl<JT> ReadableOpenJob<JT>
where
    JT: ReadableTable<PathId, Holder<'static, JobTableEntry>>,
{
    pub(crate) fn new(job_table: JT) -> Self {
        Self { job_table }
    }
}

/// Write jobs to the database.
pub(crate) struct WritableOpenJob<'a> {
    tag: Tag,
    jobs: &'a Jobs,
    after_commit: &'a AfterCommit,
    job_table: Table<'a, PathId, Holder<'static, JobTableEntry>>,

    /// Jobs modified in the current instance, to be reported in an
    /// after_commit.
    modified: Vec<PathId>,
}

impl<'a> WritableOpenJob<'a> {
    pub(crate) fn new(
        tag: Tag,
        jobs: &'a Jobs,
        after_commit: &'a AfterCommit,
        job_table: Table<'a, PathId, Holder<JobTableEntry>>,
    ) -> Self {
        Self {
            tag,
            jobs,
            after_commit,
            job_table,
            modified: vec![],
        }
    }
}

impl<'a> Drop for WritableOpenJob<'a> {
    fn drop(&mut self) {
        if self.modified.is_empty() {
            return;
        }
        let modified = std::mem::take(&mut self.modified);
        let tx = self.jobs.tx.clone();
        self.after_commit.add(move || {
            for pathid in modified {
                let _ = tx.send(pathid);
            }
        });
    }
}

/// Read-only operation for jobs on the database.
pub(crate) trait JobReadOperations {
    #[allow(dead_code)] // work in progress
    fn get_at_pathid(&self, pathid: PathId) -> Result<Option<JobTableEntry>, StorageError>;

    /// Return the pathid of all existing jobs
    fn all_jobs(&self) -> impl Iterator<Item = Result<PathId, StorageError>>;
}

impl<JT> JobReadOperations for ReadableOpenJob<JT>
where
    JT: ReadableTable<PathId, Holder<'static, JobTableEntry>>,
{
    fn get_at_pathid(&self, pathid: PathId) -> Result<Option<JobTableEntry>, StorageError> {
        get_at_pathid(&self.job_table, pathid)
    }

    fn all_jobs(&self) -> impl Iterator<Item = Result<PathId, StorageError>> {
        AllJobsIterator::new(&self.job_table)
    }
}

impl<'a> JobReadOperations for WritableOpenJob<'a> {
    fn get_at_pathid(&self, pathid: PathId) -> Result<Option<JobTableEntry>, StorageError> {
        get_at_pathid(&self.job_table, pathid)
    }

    fn all_jobs(&self) -> impl Iterator<Item = Result<PathId, StorageError>> {
        AllJobsIterator::new(&self.job_table)
    }
}

/// Extend [JobReadOperations] with convenience functions.
#[allow(dead_code)] // work in progress
pub(crate) trait JobExt {
    fn get<'l, L: Into<TreeLoc<'l>>>(
        &self,
        tree: &impl TreeReadOperations,
        loc: L,
    ) -> Result<Option<JobTableEntry>, StorageError>;
}
impl<T: JobReadOperations> JobExt for T {
    fn get<'l, L: Into<TreeLoc<'l>>>(
        &self,
        tree: &impl TreeReadOperations,
        loc: L,
    ) -> Result<Option<JobTableEntry>, StorageError> {
        if let Some(pathid) = tree.resolve(loc)? {
            self.get_at_pathid(pathid)
        } else {
            Ok(None)
        }
    }
}

impl<'a> WritableOpenJob<'a> {
    /// Create or update the job for the given `pathid`.
    ///
    /// Return true if a change is made to the job entry (either
    /// created, updated or deleted).
    pub(crate) fn setup(
        &mut self,
        tree: &mut WritableOpenTree,
        cache: &impl CacheReadOperations,
        blobs: &impl BlobReadOperations,
        marks: &impl super::mark::MarkReadOperations,
        pathid: PathId,
    ) -> Result<bool, StorageError> {
        let job = engine::build_job(tree, cache, blobs, marks, pathid)?;

        self.insert_or_delete(tree, pathid, job)
    }

    /// Create a job for the given `pathid` (test-only).
    ///
    /// Does nothing if an entry with the same job already exists.
    /// Return true if an entry was inserted.
    #[cfg(test)]
    pub(crate) fn setup_job(
        &mut self,
        tree: &mut WritableOpenTree,
        pathid: PathId,
        job: Option<StorageJob>,
    ) -> Result<bool, StorageError> {
        self.insert_or_delete(tree, pathid, job)
    }

    /// Insert or delete a job entry to correspond to `job`.
    ///
    /// If there's already an entry with `job` does nothing and return
    /// false. Otherwise, make changes to the database and return
    /// true.
    fn insert_or_delete(
        &mut self,
        tree: &mut WritableOpenTree,
        pathid: PathId,
        job: Option<StorageJob>,
    ) -> Result<bool, StorageError> {
        let current_job = match self.job_table.get(pathid)? {
            None => None,
            Some(guard) => Some(guard.value().parse()?.job),
        };
        if job == current_job {
            return Ok(false);
        }

        match job {
            Some(job) => {
                log::trace!(
                    "[{}] Job {} for {pathid}: {job:?}",
                    self.tag,
                    if current_job.is_some() {
                        "modified"
                    } else {
                        "added"
                    }
                );
                tree.insert_and_incref(
                    pathid,
                    &mut self.job_table,
                    pathid,
                    Holder::with_content(JobTableEntry::new(job))?,
                )?;
            }
            None => {
                log::trace!("[{}] Job cancelled for {pathid}: {job:?}", self.tag,);

                tree.remove_and_decref(pathid, &mut self.job_table, pathid)?;
            }
        }
        // Report modification after commit, through broadcast
        // channel.
        self.modified.push(pathid);

        Ok(true)
    }

    /// Mark the the job done.
    ///
    /// Return true if there was a matching job that was removed.
    pub(crate) fn mark_done(
        &mut self,
        tree: &mut WritableOpenTree,
        pathid: PathId,
        job: &StorageJob,
    ) -> Result<bool, StorageError> {
        if let Some(entry) = self.get_at_pathid(pathid)?
            && entry.job == *job
        {
            tree.remove_and_decref(pathid, &mut self.job_table, pathid)?;

            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// Mark the job as having failed and apply the given retry strategy.
    ///
    /// The job may be scheduled for retry or abandoned depending on
    /// the retry strategy.
    ///
    /// Return true if there was a matching job that was updated or
    /// removed.
    pub(crate) fn mark_failed(
        &mut self,
        pathid: PathId,
        job: &StorageJob,
        backoff_until: Option<&UnixTime>,
    ) -> Result<bool, StorageError> {
        if let Some(mut entry) = self.get_at_pathid(pathid)?
            && entry.job == *job
        {
            entry.failure_count += 1;

            match backoff_until {
                None => {
                    log::warn!(
                        "[{}] Job abandoned after try #{} tries for {pathid}: {job:?}",
                        self.tag,
                        entry.failure_count,
                    );
                    entry.retry = None;
                }
                Some(backoff_until) => {
                    log::warn!(
                        "[{}] Job retry #{} scheduled for {:?} for {pathid}: {job:?}",
                        self.tag,
                        entry.failure_count,
                        backoff_until,
                    );

                    entry.retry = Some(RetryJob::After(*backoff_until));
                }
            }
            self.job_table
                .insert(pathid, Holder::with_content(entry)?)?;

            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// Mark the job as having failed because of connection issues.
    ///
    /// Return true if there was a matching job that was updated or
    /// removed.
    pub(crate) fn mark_missing_peers(
        &mut self,
        pathid: PathId,
        job: &StorageJob,
    ) -> Result<bool, StorageError> {
        if let Some(mut entry) = self.get_at_pathid(pathid)?
            && entry.job == *job
        {
            entry.retry = Some(RetryJob::WhenPeerConnects);

            log::warn!(
                "[{}] Job retry after reconnect for {pathid}: {job:?}",
                self.tag,
            );
            self.job_table
                .insert(pathid, Holder::with_content(entry)?)?;

            Ok(true)
        } else {
            Ok(false)
        }
    }
}

fn get_at_pathid(
    job_table: &impl ReadableTable<PathId, Holder<'static, JobTableEntry>>,
    pathid: PathId,
) -> Result<Option<JobTableEntry>, StorageError> {
    if let Some(e) = job_table.get(pathid)? {
        Ok(Some(e.value().parse()?))
    } else {
        Ok(None)
    }
}

struct AllJobsIterator<'a> {
    iter: Option<Result<redb::Range<'a, PathId, Holder<'static, JobTableEntry>>, StorageError>>,
}

impl<'a> AllJobsIterator<'a> {
    fn new(job_table: &'a impl ReadableTable<PathId, Holder<'static, JobTableEntry>>) -> Self {
        Self {
            iter: Some(job_table.iter().map_err(StorageError::from)),
        }
    }
}

impl<'a> Iterator for AllJobsIterator<'a> {
    type Item = Result<PathId, StorageError>;

    fn next(&mut self) -> Option<Self::Item> {
        match &mut self.iter {
            None => None,
            Some(Err(_)) => Some(Err(self.iter.take().unwrap().err().unwrap())),
            Some(Ok(range)) => match range.next() {
                None => None,
                Some(Err(err)) => Some(Err(err.into())),
                Some(Ok((key, _))) => Some(Ok(key.value())),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::arena::db::{ArenaDatabase, ArenaWriteTransaction};
    use crate::{Job, Mark};
    use assert_fs::TempDir;
    use realize_types::{Arena, Hash, Path, Peer};
    use std::sync::Arc;

    const VERSION_1: Hash = Hash([1u8; 32]);

    const VERSION_2: Hash = Hash([2u8; 32]);

    fn some_peer() -> Peer {
        Peer::from("remote")
    }

    fn some_time() -> UnixTime {
        UnixTime::from_secs(1234567890)
    }

    fn some_path() -> Path {
        Path::parse("somefile").unwrap()
    }

    fn download_job(path: &Path, hash: Hash) -> StorageJob {
        StorageJob::External(Job::Download(path.clone(), hash))
    }

    fn all_jobs(jobs: &impl JobReadOperations) -> Result<Vec<PathId>, StorageError> {
        jobs.all_jobs().collect()
    }

    struct Fixture {
        db: Arc<ArenaDatabase>,
        _tempdir: TempDir,
    }

    impl Fixture {
        fn setup() -> anyhow::Result<Self> {
            let _ = env_logger::try_init();
            let arena = Arena::from("myarena");
            let tempdir = TempDir::new()?;
            let db = ArenaDatabase::for_testing(arena, tempdir.path())?;

            Ok(Self {
                db,
                _tempdir: tempdir,
            })
        }

        /// Create a file at `path` and mark it for download.
        fn create_file(&self, txn: &ArenaWriteTransaction, path: &Path) -> anyhow::Result<PathId> {
            let mut marks = txn.write_marks()?;
            let mut tree = txn.write_tree()?;
            let mut blobs = txn.write_blobs()?;
            let mut dirty = txn.write_dirty()?;
            let mut cache = txn.write_cache()?;
            cache.notify_added(
                &mut tree,
                &mut blobs,
                &mut dirty,
                some_peer(),
                path.clone(),
                some_time(),
                10,
                VERSION_1,
            )?;
            marks.set(&mut tree, &mut dirty, path, Mark::Keep)?;

            Ok(tree.resolve(path)?.unwrap())
        }

        /// Increase file version.
        fn update_file(&self, txn: &ArenaWriteTransaction, path: &Path) -> anyhow::Result<PathId> {
            let mut marks = txn.write_marks()?;
            let mut tree = txn.write_tree()?;
            let mut blobs = txn.write_blobs()?;
            let mut dirty = txn.write_dirty()?;
            let mut cache = txn.write_cache()?;
            cache.notify_replaced(
                &mut tree,
                &mut blobs,
                &mut dirty,
                Peer::from("remote"),
                path,
                some_time(),
                10,
                &VERSION_2,
                &VERSION_1,
            )?;
            marks.set(&mut tree, &mut dirty, path, Mark::Keep)?;

            Ok(tree.resolve(path)?.unwrap())
        }

        /// Delete the file created by `create_file`.
        fn delete_file(&self, txn: &ArenaWriteTransaction, path: &Path) -> anyhow::Result<()> {
            let mut tree = txn.write_tree()?;
            let mut blobs = txn.write_blobs()?;
            let mut dirty = txn.write_dirty()?;
            let mut cache = txn.write_cache()?;
            cache.notify_dropped_or_removed(
                &mut tree,
                &mut blobs,
                &mut dirty,
                some_peer(),
                path,
                &VERSION_1,
                false,
            )?;

            Ok(())
        }

        /// Call `jobs.setup` on the file at `path`.
        fn call_setup(&self, txn: &ArenaWriteTransaction, path: &Path) -> anyhow::Result<bool> {
            let marks = txn.read_marks()?;
            let mut tree = txn.write_tree()?;
            let cache = txn.read_cache()?;
            let blobs = txn.read_blobs()?;
            let mut jobs = txn.write_jobs()?;

            let pathid = tree.resolve(path)?.unwrap();

            let changed = jobs.setup(&mut tree, &cache, &blobs, &marks, pathid)?;

            Ok(changed)
        }
    }

    #[test]
    fn setup_creates_job() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;

        let txn = fixture.db.begin_write()?;
        let path = some_path();
        fixture.create_file(&txn, &path)?;
        assert_eq!(true, fixture.call_setup(&txn, &path)?);

        let jobs = txn.read_jobs()?;
        assert_eq!(
            jobs.get(&txn.read_tree()?, &path)?,
            Some(JobTableEntry::new(download_job(&path, VERSION_1))),
        );

        Ok(())
    }

    #[test]
    fn setup_when_nothing_changed() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;

        let txn = fixture.db.begin_write()?;
        let path = some_path();
        fixture.create_file(&txn, &path)?;
        assert_eq!(true, fixture.call_setup(&txn, &path)?);

        // No changes since the last call to setup, so setup should
        // return false.
        assert_eq!(false, fixture.call_setup(&txn, &path)?);
        assert_eq!(false, fixture.call_setup(&txn, &path)?);

        Ok(())
    }

    #[test]
    fn setup_deletes_job() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;

        let path = some_path();
        let txn = fixture.db.begin_write()?;
        {
            fixture.create_file(&txn, &path)?;
            fixture.call_setup(&txn, &path)?;
        }
        txn.commit()?;

        let txn = fixture.db.begin_write()?;
        fixture.delete_file(&txn, &path)?;

        // The file has been deleted, so the job should be deleted as well.
        assert_eq!(true, fixture.call_setup(&txn, &path)?);
        let jobs = txn.read_jobs()?;
        assert_eq!(jobs.get(&txn.read_tree()?, &path)?, None);

        Ok(())
    }

    #[test]
    fn setup_updates_job() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;

        let path = some_path();
        let txn = fixture.db.begin_write()?;
        {
            fixture.create_file(&txn, &path)?;
            fixture.call_setup(&txn, &path)?;
        }
        txn.commit()?;

        let txn = fixture.db.begin_write()?;
        fixture.update_file(&txn, &path)?;

        // The file has been deleted, so the job should be deleted as well.
        assert_eq!(true, fixture.call_setup(&txn, &path)?);
        let jobs = txn.read_jobs()?;
        assert_eq!(
            jobs.get(&txn.read_tree()?, &path)?,
            Some(JobTableEntry::new(download_job(&path, VERSION_2))),
        );

        Ok(())
    }

    #[tokio::test]
    async fn implicit_setup() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;

        let mut rx = fixture.db.jobs().subscribe();

        // A job is created automatically at the end of the
        // transaction and reported.
        let txn = fixture.db.begin_write()?;
        let path = some_path();
        let pathid = { fixture.create_file(&txn, &path)? };
        txn.commit()?;

        let txn = fixture.db.begin_read()?;
        let jobs = txn.read_jobs()?;
        assert_eq!(
            jobs.get(&txn.read_tree()?, &path)?,
            Some(JobTableEntry::new(download_job(&path, VERSION_1)))
        );

        assert_eq!(pathid, rx.recv().await.unwrap());

        Ok(())
    }

    #[test]
    fn all_jobs_empty() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;

        let read_txn = fixture.db.begin_read()?;
        let read_jobs = read_txn.read_jobs()?;
        assert_eq!(all_jobs(&read_jobs)?, vec![]);
        drop(read_jobs);
        drop(read_txn);

        let write_txn = fixture.db.begin_write()?;
        let read_jobs = write_txn.read_jobs()?;
        assert_eq!(all_jobs(&read_jobs)?, vec![]);
        drop(read_jobs);

        let write_jobs = write_txn.write_jobs()?;
        assert_eq!(all_jobs(&write_jobs)?, vec![]);

        Ok(())
    }

    #[test]
    fn all_jobs_returns_all_entries() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let path1 = Path::parse("file1")?;
        let path2 = Path::parse("file2")?;

        let txn = fixture.db.begin_write()?;
        let pathid1 = fixture.create_file(&txn, &path1)?;
        let pathid2 = fixture.create_file(&txn, &path2)?;
        fixture.call_setup(&txn, &path1)?;
        fixture.call_setup(&txn, &path2)?;

        let expected = vec![pathid1, pathid2];

        // Check via WritableOpenJob
        {
            let jobs = txn.write_jobs()?;
            assert_eq!(all_jobs(&jobs)?, expected);
        }
        txn.commit()?;

        // Check via ReadableOpenJob
        let txn = fixture.db.begin_read()?;
        let jobs = txn.read_jobs()?;
        assert_eq!(all_jobs(&jobs)?, expected);

        Ok(())
    }

    #[test]
    fn all_jobs_iterator_yields_init_error_once() -> anyhow::Result<()> {
        let mut iter = AllJobsIterator {
            iter: Some(Err(StorageError::Unavailable)),
        };

        assert!(matches!(iter.next(), Some(Err(StorageError::Unavailable))));
        assert!(iter.next().is_none());

        Ok(())
    }

    #[test]
    fn mark_done_removes_matching_job() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let txn = fixture.db.begin_write()?;
        let path = some_path();
        let pathid = fixture.create_file(&txn, &path)?;
        fixture.call_setup(&txn, &path)?;
        let job = download_job(&path, VERSION_1);

        let mut jobs = txn.write_jobs()?;
        let mut tree = txn.write_tree()?;
        assert!(jobs.mark_done(&mut tree, pathid, &job)?);
        assert_eq!(jobs.get(&tree, &path)?, None);
        assert_eq!(all_jobs(&jobs)?, vec![]);

        // Marking done again should return false.
        assert!(!jobs.mark_done(&mut tree, pathid, &job)?);

        Ok(())
    }

    #[test]
    fn mark_done_ignores_nonexistent_job() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let txn = fixture.db.begin_write()?;
        let mut jobs = txn.write_jobs()?;

        assert!(!jobs.mark_done(
            &mut txn.write_tree()?,
            PathId(999),
            &download_job(&some_path(), VERSION_1)
        )?);

        Ok(())
    }

    #[test]
    fn mark_done_ignores_mismatched_job() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let txn = fixture.db.begin_write()?;
        let path = some_path();
        let pathid = fixture.create_file(&txn, &path)?;
        fixture.call_setup(&txn, &path)?;

        let mut tree = txn.write_tree()?;
        let mut jobs = txn.write_jobs()?;
        assert!(!jobs.mark_done(&mut tree, pathid, &download_job(&path, VERSION_2))?);
        assert_eq!(
            jobs.get(&tree, &path)?,
            Some(JobTableEntry::new(download_job(&path, VERSION_1)))
        );

        Ok(())
    }

    #[test]
    fn mark_failed_schedules_retry() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let txn = fixture.db.begin_write()?;
        let path = some_path();
        let pathid = fixture.create_file(&txn, &path)?;
        fixture.call_setup(&txn, &path)?;
        let job = download_job(&path, VERSION_1);

        let mut jobs = txn.write_jobs()?;

        // First failure
        let backoff1 = UnixTime::from_secs(1000);
        assert!(jobs.mark_failed(pathid, &job, Some(&backoff1))?);
        assert_eq!(
            jobs.get(&txn.read_tree()?, &path)?,
            Some(JobTableEntry {
                job: job.clone(),
                failure_count: 1,
                retry: Some(RetryJob::After(backoff1)),
            })
        );

        // Second failure
        let backoff2 = UnixTime::from_secs(2000);
        assert!(jobs.mark_failed(pathid, &job, Some(&backoff2))?);
        assert_eq!(
            jobs.get(&txn.read_tree()?, &path)?,
            Some(JobTableEntry {
                job,
                failure_count: 2,
                retry: Some(RetryJob::After(backoff2)),
            })
        );

        Ok(())
    }

    #[test]
    fn mark_failed_abandons_job() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let txn = fixture.db.begin_write()?;
        let path = some_path();
        let pathid = fixture.create_file(&txn, &path)?;
        fixture.call_setup(&txn, &path)?;
        let job = download_job(&path, VERSION_1);

        let mut jobs = txn.write_jobs()?;

        // First two failures schedule retries.
        let backoff1 = UnixTime::from_secs(1000);
        assert!(jobs.mark_failed(pathid, &job, Some(&backoff1))?);
        assert_eq!(
            jobs.get(&txn.read_tree()?, &path)?,
            Some(JobTableEntry {
                job: job.clone(),
                failure_count: 1,
                retry: Some(RetryJob::After(backoff1)),
            })
        );

        let backoff2 = UnixTime::from_secs(2000);
        assert!(jobs.mark_failed(pathid, &job, Some(&backoff2))?);
        assert_eq!(
            jobs.get(&txn.read_tree()?, &path)?,
            Some(JobTableEntry {
                job: job.clone(),
                failure_count: 2,
                retry: Some(RetryJob::After(backoff2)),
            })
        );

        // Third failure abandons the job while keeping it in the table with retry=None.
        assert!(jobs.mark_failed(pathid, &job, None)?);
        assert_eq!(
            jobs.get(&txn.read_tree()?, &path)?,
            Some(JobTableEntry {
                job,
                failure_count: 3,
                retry: None,
            })
        );
        assert_eq!(all_jobs(&jobs)?, vec![pathid]);

        Ok(())
    }

    #[test]
    fn mark_failed_ignores_nonexistent_and_mismatched_job() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let txn = fixture.db.begin_write()?;
        let path = some_path();
        let pathid = fixture.create_file(&txn, &path)?;
        fixture.call_setup(&txn, &path)?;

        let backoff = UnixTime::from_secs(1000);
        let mut jobs = txn.write_jobs()?;

        // Nonexistent pathid
        assert!(!jobs.mark_failed(PathId(999), &download_job(&path, VERSION_1), Some(&backoff),)?);
        assert!(!jobs.mark_failed(PathId(999), &download_job(&path, VERSION_1), None)?);

        // Mismatched job
        assert!(!jobs.mark_failed(pathid, &download_job(&path, VERSION_2), Some(&backoff))?);
        assert!(!jobs.mark_failed(pathid, &download_job(&path, VERSION_2), None)?);

        assert_eq!(
            jobs.get(&txn.read_tree()?, &path)?,
            Some(JobTableEntry::new(download_job(&path, VERSION_1)))
        );

        Ok(())
    }

    #[test]
    fn mark_missing_peers_sets_retry() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let txn = fixture.db.begin_write()?;
        let path = some_path();
        let pathid = fixture.create_file(&txn, &path)?;
        fixture.call_setup(&txn, &path)?;
        let job = download_job(&path, VERSION_1);

        let mut jobs = txn.write_jobs()?;
        assert!(jobs.mark_missing_peers(pathid, &job)?);

        assert_eq!(
            jobs.get(&txn.read_tree()?, &path)?,
            Some(JobTableEntry {
                job,
                failure_count: 0,
                retry: Some(RetryJob::WhenPeerConnects),
            })
        );

        Ok(())
    }

    #[test]
    fn mark_missing_peers_preserves_failure_count() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let txn = fixture.db.begin_write()?;
        let path = some_path();
        let pathid = fixture.create_file(&txn, &path)?;
        fixture.call_setup(&txn, &path)?;
        let job = download_job(&path, VERSION_1);

        let mut jobs = txn.write_jobs()?;
        let backoff = UnixTime::from_secs(1000);
        assert!(jobs.mark_failed(pathid, &job, Some(&backoff))?);
        assert!(jobs.mark_missing_peers(pathid, &job)?);

        assert_eq!(
            jobs.get(&txn.read_tree()?, &path)?,
            Some(JobTableEntry {
                job,
                failure_count: 1,
                retry: Some(RetryJob::WhenPeerConnects),
            })
        );

        Ok(())
    }

    #[test]
    fn mark_missing_peers_ignores_nonexistent_and_mismatched_job() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let txn = fixture.db.begin_write()?;
        let path = some_path();
        let pathid = fixture.create_file(&txn, &path)?;
        fixture.call_setup(&txn, &path)?;

        let mut jobs = txn.write_jobs()?;

        assert!(!jobs.mark_missing_peers(PathId(999), &download_job(&path, VERSION_1))?);
        assert!(!jobs.mark_missing_peers(pathid, &download_job(&path, VERSION_2))?);
        assert_eq!(
            jobs.get(&txn.read_tree()?, &path)?,
            Some(JobTableEntry::new(download_job(&path, VERSION_1)))
        );

        Ok(())
    }

    #[test]
    fn job_lifecycle() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let txn = fixture.db.begin_write()?;
        let path = some_path();
        let pathid = fixture.create_file(&txn, &path)?;
        fixture.call_setup(&txn, &path)?;
        let job = download_job(&path, VERSION_1);

        let mut jobs = txn.write_jobs()?;
        assert_eq!(all_jobs(&jobs)?, vec![pathid]);

        assert!(jobs.mark_missing_peers(pathid, &job)?);
        assert_eq!(
            jobs.get(&txn.read_tree()?, &path)?,
            Some(JobTableEntry {
                job: job.clone(),
                failure_count: 0,
                retry: Some(RetryJob::WhenPeerConnects),
            })
        );

        let backoff = UnixTime::from_secs(1000);
        assert!(jobs.mark_failed(pathid, &job, Some(&backoff))?);
        assert_eq!(
            jobs.get(&txn.read_tree()?, &path)?,
            Some(JobTableEntry {
                job: job.clone(),
                failure_count: 1,
                retry: Some(RetryJob::After(backoff)),
            })
        );

        assert!(jobs.mark_done(&mut txn.write_tree()?, pathid, &job)?);
        assert_eq!(jobs.get(&txn.read_tree()?, &path)?, None);
        assert_eq!(all_jobs(&jobs)?, vec![]);

        Ok(())
    }

    #[test]
    fn multiple_jobs() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let path1 = Path::parse("path1.txt")?;
        let path2 = Path::parse("path2.txt")?;

        let txn = fixture.db.begin_write()?;
        let pathid1 = fixture.create_file(&txn, &path1)?;
        let pathid2 = fixture.create_file(&txn, &path2)?;
        fixture.call_setup(&txn, &path1)?;
        fixture.call_setup(&txn, &path2)?;

        let job1 = download_job(&path1, VERSION_1);
        let job2 = download_job(&path2, VERSION_1);

        let backoff = UnixTime::from_secs(1000);
        let mut jobs = txn.write_jobs()?;
        assert!(jobs.mark_failed(pathid1, &job1, Some(&backoff))?);
        assert!(jobs.mark_missing_peers(pathid2, &job2)?);

        assert_eq!(all_jobs(&jobs)?, vec![pathid1, pathid2]);
        assert_eq!(
            jobs.get_at_pathid(pathid1)?,
            Some(JobTableEntry {
                job: job1.clone(),
                failure_count: 1,
                retry: Some(RetryJob::After(backoff)),
            })
        );
        assert_eq!(
            jobs.get_at_pathid(pathid2)?,
            Some(JobTableEntry {
                job: job2.clone(),
                failure_count: 0,
                retry: Some(RetryJob::WhenPeerConnects),
            })
        );

        assert!(jobs.mark_done(&mut txn.write_tree()?, pathid1, &job1)?);
        assert_eq!(jobs.get_at_pathid(pathid1)?, None);
        assert_eq!(all_jobs(&jobs)?, vec![pathid2]);
        assert_eq!(
            jobs.get_at_pathid(pathid2)?,
            Some(JobTableEntry {
                job: job2,
                failure_count: 0,
                retry: Some(RetryJob::WhenPeerConnects),
            })
        );

        Ok(())
    }

    #[test]
    fn setup_broadcasts_when_modified() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let mut sub = fixture.db.jobs().subscribe();

        let txn = fixture.db.begin_write()?;
        let path1 = Path::parse("file1")?;
        let path2 = Path::parse("file2")?;
        let path3 = Path::parse("file3")?;

        let pathid1 = fixture.create_file(&txn, &path1)?;
        // Duplicate job setup that do nothing are not reported; only
        // the one setup that modified the database is.
        fixture.call_setup(&txn, &path1)?;
        fixture.call_setup(&txn, &path1)?;

        let pathid2 = fixture.create_file(&txn, &path2)?;
        let pathid3 = fixture.create_file(&txn, &path3)?;

        txn.commit()?;

        assert_eq!(pathid1, sub.blocking_recv()?);
        assert_eq!(pathid2, sub.blocking_recv()?);
        assert_eq!(pathid3, sub.blocking_recv()?);
        assert!(sub.is_empty());

        Ok(())
    }
}
