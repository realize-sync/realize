use crate::JobId;
use crate::StorageError;
use crate::arena::blob::{BlobExt, BlobReadOperations};
use crate::arena::cache::CacheReadOperations;
use crate::arena::db::{AfterCommit, ArenaDatabase, Tag};
use crate::arena::engine;
use crate::arena::fs::TreeLoc;
use crate::arena::tree::{TreeExt, TreeReadOperations, WritableOpenTree};
use crate::arena::types::{Job, JobInfo, JobTableEntry, StorageJob};
use crate::types::PathId;
use crate::utils::holder::Holder;
use realize_types::{Arena, ByteRanges, Path, UnixTime};
use redb::{ReadableTable, Table};
use std::sync::Arc;
use tokio::sync::broadcast;

/// Return information about all external jobs on the database.
pub(crate) async fn all_jobinfos(db: &Arc<ArenaDatabase>) -> Result<Vec<JobInfo>, StorageError> {
    let arena = db.arena();
    db.read_with(move |txn| {
        let jobs = txn.read_jobs()?;
        let blobs = txn.read_blobs()?;
        let cache = txn.read_cache()?;

        let mut ret = vec![];
        for job in jobs.all_jobs() {
            let (pathid, entry) = job?;
            if let Some(info) = build_jobinfo(&blobs, &cache, arena, pathid, entry)? {
                ret.push(info);
            }
        }

        Ok(ret)
    })
    .await
}

pub(crate) async fn jobinfo_for_pathid(
    db: &Arc<ArenaDatabase>,
    pathid: PathId,
) -> Result<Option<JobInfo>, StorageError> {
    let arena = db.arena();
    db.read_with(move |txn| {
        let jobs = txn.read_jobs()?;
        let Some(entry) = jobs.get_at_pathid(pathid)? else {
            return Ok(None);
        };
        let blobs = txn.read_blobs()?;
        let cache = txn.read_cache()?;

        build_jobinfo(&blobs, &cache, arena, pathid, entry)
    })
    .await
}

/// Reset the job for `path`, if any.
///
/// Overwrites the job table entry with the same job and a new [JobId],
/// clearing `failure_count` and `backoff` so the engine aborts any
/// running attempt and schedules a new one.
///
/// Returns true if a job existed for `path` and was reset.
pub(crate) async fn reset_job(db: &Arc<ArenaDatabase>, path: &Path) -> Result<bool, StorageError> {
    let path = path.clone();
    db.write_with(move |txn| {
        let Some(pathid) = txn.read_tree()?.resolve(&path)? else {
            return Ok(false);
        };
        let changed = txn.write_jobs()?.reset(pathid)?;
        if changed {
            txn.commit()?;
        }

        Ok(changed)
    })
    .await
}

/// Cancel the job for `path`, if any.
///
/// Overwrites the job table entry with the same job and a new [JobId],
/// setting `failure_count` to 1 and clearing `backoff` so the engine
/// aborts any running attempt and does not schedule a new one.
///
/// Returns true if a job existed for `path` and was cancelled.
pub(crate) async fn cancel_job(db: &Arc<ArenaDatabase>, path: &Path) -> Result<bool, StorageError> {
    let path = path.clone();
    db.write_with(move |txn| {
        let Some(pathid) = txn.read_tree()?.resolve(&path)? else {
            return Ok(false);
        };
        let changed = txn.write_jobs()?.cancel(pathid)?;
        if changed {
            txn.commit()?;
        }

        Ok(changed)
    })
    .await
}

fn build_jobinfo(
    blobs: &impl BlobReadOperations,
    cache: &impl CacheReadOperations,
    arena: Arena,
    pathid: PathId,
    entry: JobTableEntry,
) -> Result<Option<JobInfo>, StorageError> {
    let JobTableEntry {
        jobid,
        job: StorageJob::External(job),
        failure_count,
        backoff,
    } = entry
    else {
        return Ok(None);
    };

    let availability = job_byte_counts(pathid, &job, blobs, cache)?;

    Ok(Some(JobInfo {
        arena,
        pathid,
        jobid,
        job,
        failure_count,
        backoff,
        availability,
    }))
}

/// Compute `(total_bytes, available_bytes)` for an external [Job].
///
/// Queries the blob at `pathid` matching the job's hash first. If no matching
/// blob exists yet, falls back to the cache entry for `total_bytes` with
/// `available_bytes = 0`.
fn job_byte_counts(
    pathid: PathId,
    job: &Job,
    blobs: &impl BlobReadOperations,
    cache: &impl CacheReadOperations,
) -> Result<Option<(u64, u64)>, StorageError> {
    let hash = job.hash();
    if let Some(blob) = blobs.get_with_pathid(pathid)?
        && blob.version.matches_hash(hash)
    {
        let available_bytes = ByteRanges::single(0, blob.size)
            .intersection(&blob.available_ranges)
            .bytecount();
        return Ok(Some((available_bytes, blob.size)));
    }

    if let Some(file) = cache.file_at_pathid(pathid)?
        && file.version.matches_hash(hash)
    {
        return Ok(Some((0, file.size)));
    }

    Ok(None)
}

/// Report notable changes to the job table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum JobEvent {
    /// A new job was created.
    Created(PathId),

    /// A job was cancelled, because it's not necessary anymore.
    ///
    /// This meanns either that the job finished successfully or that
    /// something changed on the database to make it unnecessary.
    Cancelled(PathId, JobId),
}

pub(crate) struct Jobs {
    tx: broadcast::Sender<JobEvent>,
}

impl Jobs {
    pub(crate) fn new() -> Self {
        let (tx, _) = broadcast::channel(1024);

        Self { tx }
    }

    /// Subscribe to paths whose job changed.
    ///
    /// This reports created or cancelled events.
    pub(crate) fn subscribe(&self) -> broadcast::Receiver<JobEvent> {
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
    id_table: Table<'a, (), u64>,

    /// Buffer of events to send after the current transaction is
    /// committed.
    events: Vec<JobEvent>,
}

impl<'a> WritableOpenJob<'a> {
    pub(crate) fn new(
        tag: Tag,
        jobs: &'a Jobs,
        after_commit: &'a AfterCommit,
        job_table: Table<'a, PathId, Holder<JobTableEntry>>,
        id_table: Table<'a, (), u64>,
    ) -> Self {
        Self {
            tag,
            jobs,
            after_commit,
            job_table,
            id_table,
            events: vec![],
        }
    }
}

impl<'a> Drop for WritableOpenJob<'a> {
    fn drop(&mut self) {
        if self.events.is_empty() {
            return;
        }
        let events = std::mem::take(&mut self.events);
        let tx = self.jobs.tx.clone();
        self.after_commit.add(move || {
            for event in events {
                let _ = tx.send(event);
            }
        });
    }
}

/// Read-only operation for jobs on the database.
pub(crate) trait JobReadOperations {
    #[allow(dead_code)] // work in progress
    fn get_at_pathid(&self, pathid: PathId) -> Result<Option<JobTableEntry>, StorageError>;

    /// Return the pathid of all existing jobs
    fn all_jobs(&self) -> impl Iterator<Item = Result<(PathId, JobTableEntry), StorageError>>;
}

impl<JT> JobReadOperations for ReadableOpenJob<JT>
where
    JT: ReadableTable<PathId, Holder<'static, JobTableEntry>>,
{
    fn get_at_pathid(&self, pathid: PathId) -> Result<Option<JobTableEntry>, StorageError> {
        get_at_pathid(&self.job_table, pathid)
    }

    fn all_jobs(&self) -> impl Iterator<Item = Result<(PathId, JobTableEntry), StorageError>> {
        AllJobsIterator::new(&self.job_table)
    }
}

impl<'a> JobReadOperations for WritableOpenJob<'a> {
    fn get_at_pathid(&self, pathid: PathId) -> Result<Option<JobTableEntry>, StorageError> {
        get_at_pathid(&self.job_table, pathid)
    }

    fn all_jobs(&self) -> impl Iterator<Item = Result<(PathId, JobTableEntry), StorageError>> {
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

    /// Allocate and persist the next unique [JobId].
    fn next_job_id(&mut self) -> Result<JobId, StorageError> {
        let jobid = JobId(self.id_table.get(())?.map(|e| e.value()).unwrap_or(0) + 1);
        self.id_table.insert((), jobid.0)?;

        Ok(jobid)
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
        let existing = self.get_at_pathid(pathid)?;
        let same_job = match (&job, existing.as_ref().map(|e| &e.job)) {
            (None, None) => true,
            (Some(goal), Some(current)) => *goal == *current,
            _ => false,
        };
        if same_job {
            return Ok(false);
        }

        match job {
            Some(job) => {
                let jobid = self.next_job_id()?;

                log::trace!("[{}] Job #{jobid} for {pathid}: {job:?}", self.tag,);
                tree.insert_and_incref(
                    pathid,
                    &mut self.job_table,
                    pathid,
                    Holder::with_content(JobTableEntry::new(jobid, job))?,
                )?;
                self.events.push(JobEvent::Created(pathid));

                Ok(true)
            }
            None => {
                if let Some(existing) = existing {
                    log::trace!(
                        "[{}] Job #{} cancelled for {pathid}: {:?}",
                        self.tag,
                        existing.jobid,
                        existing.job
                    );

                    tree.remove_and_decref(pathid, &mut self.job_table, pathid)?;
                    self.events
                        .push(JobEvent::Cancelled(pathid, existing.jobid));

                    Ok(true)
                } else {
                    Ok(false)
                }
            }
        }
    }

    /// Reset the job for `pathid` so it is aborted and rescheduled.
    ///
    /// Overwrites the existing [JobTableEntry] with the same job and a
    /// new [JobId], setting `failure_count` to 0 and clearing `backoff`.
    ///
    /// Returns true if an entry existed at `pathid` and was updated.
    pub(crate) fn reset(&mut self, pathid: PathId) -> Result<bool, StorageError> {
        let Some(existing) = self.get_at_pathid(pathid)? else {
            return Ok(false);
        };
        let jobid = self.next_job_id()?;
        log::debug!(
            "[{}] Reset job #{} -> #{jobid} for {pathid}: {:?}",
            self.tag,
            existing.jobid,
            existing.job
        );
        self.job_table.insert(
            pathid,
            Holder::with_content(JobTableEntry::new(jobid, existing.job))?,
        )?;
        self.events.push(JobEvent::Created(pathid));

        Ok(true)
    }

    /// Cancel the job for `pathid` so it is aborted and not rescheduled.
    ///
    /// Overwrites the existing [JobTableEntry] with the same job and a
    /// new [JobId], setting `failure_count` to 1 and clearing `backoff`.
    ///
    /// Returns true if an entry existed at `pathid` and was updated.
    pub(crate) fn cancel(&mut self, pathid: PathId) -> Result<bool, StorageError> {
        let Some(existing) = self.get_at_pathid(pathid)? else {
            return Ok(false);
        };
        let jobid = self.next_job_id()?;
        log::debug!(
            "[{}] Cancel job #{} -> #{jobid} for {pathid}: {:?}",
            self.tag,
            existing.jobid,
            existing.job
        );
        self.job_table.insert(
            pathid,
            Holder::with_content(JobTableEntry {
                jobid,
                job: existing.job,
                failure_count: 1,
                backoff: None,
            })?,
        )?;
        self.events
            .push(JobEvent::Cancelled(pathid, existing.jobid));

        Ok(true)
    }

    /// Check a job reported as done, update the database.
    ///
    /// - If there is no job or if there is already another job, ignore the call. Given the
    ///   way jobs are automatically updated, it's very likely that a successful job is already
    ///   deleted or replaced at the time this method is called.
    /// - If the job is not really done, it is marked as abandoned.
    /// - If the job is done, but another job is necessary, create that new job immediately
    /// - If the job is really done, remove it
    ///
    /// Return true if something was changed on the database.
    pub(crate) fn mark_done(
        &mut self,
        tree: &mut WritableOpenTree,
        cache: &impl CacheReadOperations,
        blobs: &impl BlobReadOperations,
        marks: &impl super::mark::MarkReadOperations,
        pathid: PathId,
        jobid: JobId,
    ) -> Result<bool, StorageError> {
        if let Some(mut entry) = self.get_at_pathid(pathid)?
            && entry.jobid == jobid
        {
            let job = engine::build_job(tree, cache, blobs, marks, pathid)?;
            if job.as_ref().is_some_and(|job| *job == entry.job) {
                log::error!(
                    "[{}] Job #{jobid} for {pathid} reported as done, but still needed. Marking it abandoned: {:?}",
                    self.tag,
                    entry.job
                );
                entry.failure_count += 1;
                entry.backoff = None;
                self.job_table
                    .insert(pathid, Holder::with_content(entry)?)?;
            } else if job.is_some() {
                log::trace!("[{}] Job #{jobid} for {pathid} is to be replaced", self.tag);
                self.insert_or_delete(tree, pathid, job)?;
            } else {
                log::debug!("[{}] Job #{jobid} for {pathid} is done", self.tag);

                tree.remove_and_decref(pathid, &mut self.job_table, pathid)?;
            }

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
        jobid: JobId,
        backoff: Option<&UnixTime>,
    ) -> Result<bool, StorageError> {
        if let Some(mut entry) = self.get_at_pathid(pathid)?
            && entry.jobid == jobid
        {
            entry.failure_count += 1;
            entry.backoff = backoff.copied();
            match backoff {
                None => {
                    log::warn!(
                        "[{}] Job #{jobid} for {pathid} abandoned after try #{}",
                        self.tag,
                        entry.failure_count,
                    );
                }
                Some(backoff_until) => {
                    log::warn!(
                        "[{}] Job #{jobid} for {pathid} try #{} to be scheduled after {:?}",
                        self.tag,
                        entry.failure_count,
                        backoff_until,
                    );
                }
            }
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
    type Item = Result<(PathId, JobTableEntry), StorageError>;

    fn next(&mut self) -> Option<Self::Item> {
        match &mut self.iter {
            None => None,
            Some(Err(_)) => Some(Err(self.iter.take().unwrap().err().unwrap())),
            Some(Ok(range)) => match range.next() {
                None => None,
                Some(Err(err)) => Some(Err(err.into())),
                Some(Ok((key, value))) => {
                    let pathid = key.value();
                    let entry = value.value().parse().map_err(|e| e.into());
                    Some(entry.map(|e| (pathid, e)))
                }
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::arena::db::{ArenaDatabase, ArenaWriteTransaction};
    use crate::arena::types::Version;
    use crate::{Job, Mark};
    use assert_fs::TempDir;
    use realize_types::{Arena, ByteRanges, Hash, Path, Peer};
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

    fn all_job_ids(jobs: &impl JobReadOperations) -> Result<Vec<PathId>, StorageError> {
        jobs.all_jobs().map(|r| r.map(|(k, _)| k)).collect()
    }

    fn all_jobs(
        jobs: &impl JobReadOperations,
    ) -> Result<Vec<(PathId, JobTableEntry)>, StorageError> {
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
            self.create_file_with_mark(txn, path, Mark::Keep)
        }

        /// Create a file at `path` with the given mark.
        fn create_file_with_mark(
            &self,
            txn: &ArenaWriteTransaction,
            path: &Path,
            mark: Mark,
        ) -> anyhow::Result<PathId> {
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
            marks.set(&mut tree, &mut dirty, path, mark)?;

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

        /// Mark the download of `VERSION_1` at `path` as complete and verified.
        fn complete_download(
            &self,
            txn: &ArenaWriteTransaction,
            path: &Path,
        ) -> anyhow::Result<()> {
            let marks = txn.read_marks()?;
            let mut tree = txn.write_tree()?;
            let mut dirty = txn.write_dirty()?;
            let mut blobs = txn.write_blobs()?;
            blobs.create(&mut tree, &marks, path, &VERSION_1, 10)?;
            blobs.extend_cache_status(
                &tree,
                path,
                &Version::Indexed(VERSION_1),
                &ByteRanges::single(0, 10),
            )?;
            blobs.mark_verified(&tree, &mut dirty, path, &VERSION_1)?;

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

        /// Call `jobs.mark_done` on `pathid` and `jobid`.
        fn call_mark_done(
            &self,
            txn: &ArenaWriteTransaction,
            pathid: PathId,
            jobid: JobId,
        ) -> anyhow::Result<bool> {
            let marks = txn.read_marks()?;
            let mut tree = txn.write_tree()?;
            let cache = txn.read_cache()?;
            let blobs = txn.read_blobs()?;
            let mut jobs = txn.write_jobs()?;

            let changed = jobs.mark_done(&mut tree, &cache, &blobs, &marks, pathid, jobid)?;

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
            Some(JobTableEntry::new(JobId(1), download_job(&path, VERSION_1))),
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

        // The file has been updated, so the job should be updated with a new JobId.
        assert_eq!(true, fixture.call_setup(&txn, &path)?);
        let jobs = txn.read_jobs()?;
        assert_eq!(
            jobs.get(&txn.read_tree()?, &path)?,
            Some(JobTableEntry::new(JobId(2), download_job(&path, VERSION_2))),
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
            Some(JobTableEntry::new(JobId(1), download_job(&path, VERSION_1)))
        );

        assert_eq!(JobEvent::Created(pathid), rx.recv().await.unwrap());

        Ok(())
    }

    #[test]
    fn all_jobs_empty() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;

        let read_txn = fixture.db.begin_read()?;
        let read_jobs = read_txn.read_jobs()?;
        assert_eq!(all_job_ids(&read_jobs)?, vec![]);
        drop(read_jobs);
        drop(read_txn);

        let write_txn = fixture.db.begin_write()?;
        let read_jobs = write_txn.read_jobs()?;
        assert_eq!(all_job_ids(&read_jobs)?, vec![]);
        drop(read_jobs);

        let write_jobs = write_txn.write_jobs()?;
        assert_eq!(all_job_ids(&write_jobs)?, vec![]);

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

        let expected = vec![
            (
                pathid1,
                JobTableEntry::new(JobId(1), download_job(&path1, VERSION_1)),
            ),
            (
                pathid2,
                JobTableEntry::new(JobId(2), download_job(&path2, VERSION_1)),
            ),
        ];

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
    fn mark_done_removes_completed_job() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let mut sub = fixture.db.jobs().subscribe();
        let path = some_path();

        let txn = fixture.db.begin_write()?;
        let pathid = fixture.create_file(&txn, &path)?;
        txn.commit()?;
        assert_eq!(JobEvent::Created(pathid), sub.blocking_recv()?);

        let txn = fixture.db.begin_write()?;
        fixture.complete_download(&txn, &path)?;

        assert!(fixture.call_mark_done(&txn, pathid, JobId(1))?);
        assert_eq!(txn.read_jobs()?.get(&txn.read_tree()?, &path)?, None);
        assert_eq!(all_job_ids(&txn.read_jobs()?)?, vec![]);

        // Marking done again should return false.
        assert!(!fixture.call_mark_done(&txn, pathid, JobId(1))?);

        txn.commit()?;
        assert!(sub.is_empty());

        Ok(())
    }

    #[test]
    fn mark_done_abandons_job_still_needed() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let mut sub = fixture.db.jobs().subscribe();
        let path = some_path();
        let job = download_job(&path, VERSION_1);

        let txn = fixture.db.begin_write()?;
        let pathid = fixture.create_file(&txn, &path)?;
        txn.commit()?;
        assert_eq!(JobEvent::Created(pathid), sub.blocking_recv()?);

        // Reporting the job done when it is still needed marks it abandoned.
        let txn = fixture.db.begin_write()?;
        assert!(fixture.call_mark_done(&txn, pathid, JobId(1))?);
        assert_eq!(
            txn.read_jobs()?.get(&txn.read_tree()?, &path)?,
            Some(JobTableEntry {
                jobid: JobId(1),
                job: job.clone(),
                failure_count: 1,
                backoff: None,
            })
        );
        assert_eq!(all_job_ids(&txn.read_jobs()?)?, vec![pathid]);
        txn.commit()?;
        assert!(sub.is_empty());

        // If the job previously had a backoff, reporting it done while still
        // needed increments failure_count and clears backoff.
        let txn = fixture.db.begin_write()?;
        let backoff = UnixTime::from_secs(1000);
        assert!(
            txn.write_jobs()?
                .mark_failed(pathid, JobId(1), Some(&backoff))?
        );
        assert!(fixture.call_mark_done(&txn, pathid, JobId(1))?);
        assert_eq!(
            txn.read_jobs()?.get(&txn.read_tree()?, &path)?,
            Some(JobTableEntry {
                jobid: JobId(1),
                job,
                failure_count: 3,
                backoff: None,
            })
        );

        Ok(())
    }

    #[test]
    fn mark_done_replaces_job_when_another_is_needed() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let mut sub = fixture.db.jobs().subscribe();
        let path = some_path();

        let txn = fixture.db.begin_write()?;
        let pathid = fixture.create_file_with_mark(&txn, &path, Mark::Own)?;
        txn.commit()?;
        assert_eq!(JobEvent::Created(pathid), sub.blocking_recv()?);

        // Completing the download on an Own file makes a Realize job necessary next.
        let txn = fixture.db.begin_write()?;
        let backoff = UnixTime::from_secs(1000);
        assert!(
            txn.write_jobs()?
                .mark_failed(pathid, JobId(1), Some(&backoff))?
        );
        fixture.complete_download(&txn, &path)?;

        assert!(fixture.call_mark_done(&txn, pathid, JobId(1))?);
        assert_eq!(
            txn.read_jobs()?.get(&txn.read_tree()?, &path)?,
            Some(JobTableEntry::new(
                JobId(2),
                StorageJob::Realize {
                    pathid,
                    hash: VERSION_1,
                }
            ))
        );
        assert_eq!(all_job_ids(&txn.read_jobs()?)?, vec![pathid]);

        txn.commit()?;
        assert_eq!(JobEvent::Created(pathid), sub.blocking_recv()?);
        assert!(sub.is_empty());

        Ok(())
    }

    #[test]
    fn mark_done_replaces_job_when_file_updated() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let txn = fixture.db.begin_write()?;
        let path = some_path();
        let pathid = fixture.create_file(&txn, &path)?;
        fixture.call_setup(&txn, &path)?;

        fixture.update_file(&txn, &path)?;
        assert!(fixture.call_mark_done(&txn, pathid, JobId(1))?);
        assert_eq!(
            txn.read_jobs()?.get(&txn.read_tree()?, &path)?,
            Some(JobTableEntry::new(JobId(2), download_job(&path, VERSION_2)))
        );

        Ok(())
    }

    #[test]
    fn mark_done_ignores_nonexistent_job() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let txn = fixture.db.begin_write()?;

        assert!(!fixture.call_mark_done(&txn, PathId(999), JobId(1))?);

        Ok(())
    }

    #[test]
    fn mark_done_ignores_mismatched_job() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let txn = fixture.db.begin_write()?;
        let path = some_path();
        let pathid = fixture.create_file(&txn, &path)?;
        fixture.call_setup(&txn, &path)?;

        assert!(!fixture.call_mark_done(&txn, pathid, JobId(2))?);
        assert_eq!(
            txn.read_jobs()?.get(&txn.read_tree()?, &path)?,
            Some(JobTableEntry::new(JobId(1), download_job(&path, VERSION_1)))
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
        assert!(jobs.mark_failed(pathid, JobId(1), Some(&backoff1))?);
        assert_eq!(
            jobs.get(&txn.read_tree()?, &path)?,
            Some(JobTableEntry {
                jobid: JobId(1),
                job: job.clone(),
                failure_count: 1,
                backoff: Some(backoff1),
            })
        );

        // Second failure
        let backoff2 = UnixTime::from_secs(2000);
        assert!(jobs.mark_failed(pathid, JobId(1), Some(&backoff2))?);
        assert_eq!(
            jobs.get(&txn.read_tree()?, &path)?,
            Some(JobTableEntry {
                jobid: JobId(1),
                job,
                failure_count: 2,
                backoff: Some(backoff2),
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
        assert!(jobs.mark_failed(pathid, JobId(1), Some(&backoff1))?);
        assert_eq!(
            jobs.get(&txn.read_tree()?, &path)?,
            Some(JobTableEntry {
                jobid: JobId(1),
                job: job.clone(),
                failure_count: 1,
                backoff: Some(backoff1),
            })
        );

        let backoff2 = UnixTime::from_secs(2000);
        assert!(jobs.mark_failed(pathid, JobId(1), Some(&backoff2))?);
        assert_eq!(
            jobs.get(&txn.read_tree()?, &path)?,
            Some(JobTableEntry {
                jobid: JobId(1),
                job: job.clone(),
                failure_count: 2,
                backoff: Some(backoff2),
            })
        );

        // Third failure abandons the job while keeping it in the table with backoff=None.
        assert!(jobs.mark_failed(pathid, JobId(1), None)?);
        assert_eq!(
            jobs.get(&txn.read_tree()?, &path)?,
            Some(JobTableEntry {
                jobid: JobId(1),
                job,
                failure_count: 3,
                backoff: None,
            })
        );
        assert_eq!(all_job_ids(&jobs)?, vec![pathid]);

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
        assert!(!jobs.mark_failed(PathId(999), JobId(1), Some(&backoff))?);
        assert!(!jobs.mark_failed(PathId(999), JobId(1), None)?);

        // Mismatched job id
        assert!(!jobs.mark_failed(pathid, JobId(2), Some(&backoff))?);
        assert!(!jobs.mark_failed(pathid, JobId(2), None)?);

        assert_eq!(
            jobs.get(&txn.read_tree()?, &path)?,
            Some(JobTableEntry::new(JobId(1), download_job(&path, VERSION_1)))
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

        {
            let mut jobs = txn.write_jobs()?;
            assert_eq!(all_job_ids(&jobs)?, vec![pathid]);

            let backoff = UnixTime::from_secs(1000);
            assert!(jobs.mark_failed(pathid, JobId(1), Some(&backoff))?);
            assert_eq!(
                jobs.get(&txn.read_tree()?, &path)?,
                Some(JobTableEntry {
                    jobid: JobId(1),
                    job: job.clone(),
                    failure_count: 1,
                    backoff: Some(backoff),
                })
            );
        }

        fixture.complete_download(&txn, &path)?;
        assert!(fixture.call_mark_done(&txn, pathid, JobId(1))?);
        assert_eq!(txn.read_jobs()?.get(&txn.read_tree()?, &path)?, None);
        assert_eq!(all_job_ids(&txn.read_jobs()?)?, vec![]);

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

        {
            let backoff = UnixTime::from_secs(1000);
            let mut jobs = txn.write_jobs()?;
            assert!(jobs.mark_failed(pathid1, JobId(1), Some(&backoff))?);
            assert!(jobs.mark_failed(pathid2, JobId(2), None)?);

            assert_eq!(all_job_ids(&jobs)?, vec![pathid1, pathid2]);
            assert_eq!(
                jobs.get_at_pathid(pathid1)?,
                Some(JobTableEntry {
                    jobid: JobId(1),
                    job: job1.clone(),
                    failure_count: 1,
                    backoff: Some(backoff),
                })
            );
            assert_eq!(
                jobs.get_at_pathid(pathid2)?,
                Some(JobTableEntry {
                    jobid: JobId(2),
                    job: job2.clone(),
                    failure_count: 1,
                    backoff: None,
                })
            );
        }

        fixture.complete_download(&txn, &path1)?;
        assert!(fixture.call_mark_done(&txn, pathid1, JobId(1))?);
        let jobs = txn.read_jobs()?;
        assert_eq!(jobs.get_at_pathid(pathid1)?, None);
        assert_eq!(all_job_ids(&jobs)?, vec![pathid2]);
        assert_eq!(
            jobs.get_at_pathid(pathid2)?,
            Some(JobTableEntry {
                jobid: JobId(2),
                job: job2,
                failure_count: 1,
                backoff: None,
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

        assert_eq!(JobEvent::Created(pathid1), sub.blocking_recv()?);
        assert_eq!(JobEvent::Created(pathid2), sub.blocking_recv()?);
        assert_eq!(JobEvent::Created(pathid3), sub.blocking_recv()?);
        assert!(sub.is_empty());

        // Deleting a job also broadcasts its pathid.
        let txn = fixture.db.begin_write()?;
        let jobid1 = txn.read_jobs()?.get_at_pathid(pathid1)?.unwrap().jobid;
        fixture.delete_file(&txn, &path1)?;
        txn.commit()?;
        assert_eq!(JobEvent::Cancelled(pathid1, jobid1), sub.blocking_recv()?);
        assert!(sub.is_empty());

        // Recreating the same job assigns a new JobId.
        let txn = fixture.db.begin_write()?;
        fixture.create_file(&txn, &path1)?;
        txn.commit()?;
        assert_eq!(JobEvent::Created(pathid1), sub.blocking_recv()?);
        let txn = fixture.db.begin_read()?;
        assert_eq!(
            txn.read_jobs()?.get(&txn.read_tree()?, &path1)?,
            Some(JobTableEntry::new(
                JobId(4),
                download_job(&path1, VERSION_1)
            ))
        );

        Ok(())
    }

    #[tokio::test]
    async fn all_jobinfos_empty() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;

        assert_eq!(all_jobinfos(&fixture.db).await?, vec![]);

        Ok(())
    }

    #[tokio::test]
    async fn all_jobinfos_returns_only_external_jobs() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let path1 = Path::parse("file1")?;
        let path2 = Path::parse("file2")?;
        let path3 = Path::parse("file3")?;
        let internal_path = Path::parse("file4")?;

        let txn = fixture.db.begin_write()?;
        let pathid1 = fixture.create_file(&txn, &path1)?;
        let pathid2 = fixture.create_file(&txn, &path2)?;
        let pathid3 = fixture.create_file(&txn, &path3)?;
        let internal_pathid = fixture.create_file_with_mark(&txn, &internal_path, Mark::Own)?;
        fixture.complete_download(&txn, &internal_path)?;
        txn.commit()?;

        let backoff = UnixTime::from_secs(1234567890);
        let txn = fixture.db.begin_write()?;
        {
            let mut jobs = txn.write_jobs()?;
            assert!(jobs.mark_failed(pathid2, JobId(2), Some(&backoff))?);
            assert!(jobs.mark_failed(pathid3, JobId(3), None)?);
        }
        {
            let marks = txn.read_marks()?;
            let mut tree = txn.write_tree()?;
            let mut blobs = txn.write_blobs()?;
            blobs.create(&mut tree, &marks, &path2, &VERSION_1, 10)?;
            blobs.extend_cache_status(
                &tree,
                &path2,
                &Version::Indexed(VERSION_1),
                &ByteRanges::single(0, 4),
            )?;
        }
        txn.commit()?;

        // Verify the internal job exists in the job table.
        let txn = fixture.db.begin_read()?;
        assert!(matches!(
            txn.read_jobs()?.get_at_pathid(internal_pathid)?,
            Some(JobTableEntry {
                job: StorageJob::Realize { .. },
                ..
            })
        ));
        drop(txn);

        assert_eq!(
            all_jobinfos(&fixture.db).await?,
            vec![
                JobInfo {
                    arena: fixture.db.arena(),
                    pathid: pathid1,
                    jobid: JobId(1),
                    job: Job::Download(path1, VERSION_1),
                    failure_count: 0,
                    backoff: None,
                    availability: Some((0, 10))
                },
                JobInfo {
                    arena: fixture.db.arena(),
                    pathid: pathid2,
                    jobid: JobId(2),
                    job: Job::Download(path2, VERSION_1),
                    failure_count: 1,
                    backoff: Some(backoff),
                    availability: Some((4, 10))
                },
                JobInfo {
                    arena: fixture.db.arena(),
                    pathid: pathid3,
                    jobid: JobId(3),
                    job: Job::Download(path3, VERSION_1),
                    failure_count: 1,
                    backoff: None,
                    availability: Some((0, 10))
                },
            ]
        );

        Ok(())
    }

    #[tokio::test]
    async fn jobinfo_for_pathid_returns_external_job() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let path = some_path();

        let txn = fixture.db.begin_write()?;
        let pathid = fixture.create_file(&txn, &path)?;
        txn.commit()?;

        assert_eq!(
            jobinfo_for_pathid(&fixture.db, pathid).await?,
            Some(JobInfo {
                arena: fixture.db.arena(),
                pathid,
                jobid: JobId(1),
                job: Job::Download(path.clone(), VERSION_1),
                failure_count: 0,
                backoff: None,
                availability: Some((0, 10))
            })
        );

        // Failed job with backoff
        let backoff = UnixTime::from_secs(1234567890);
        let txn = fixture.db.begin_write()?;
        assert!(
            txn.write_jobs()?
                .mark_failed(pathid, JobId(1), Some(&backoff))?
        );
        txn.commit()?;

        assert_eq!(
            jobinfo_for_pathid(&fixture.db, pathid).await?,
            Some(JobInfo {
                arena: fixture.db.arena(),
                pathid,
                jobid: JobId(1),
                job: Job::Download(path.clone(), VERSION_1),
                failure_count: 1,
                backoff: Some(backoff),
                availability: Some((0, 10))
            })
        );

        // Abandoned job (failure_count > 0, backoff = None)
        let txn = fixture.db.begin_write()?;
        assert!(txn.write_jobs()?.mark_failed(pathid, JobId(1), None)?);
        txn.commit()?;

        assert_eq!(
            jobinfo_for_pathid(&fixture.db, pathid).await?,
            Some(JobInfo {
                arena: fixture.db.arena(),
                pathid,
                jobid: JobId(1),
                job: Job::Download(path, VERSION_1),
                failure_count: 2,
                backoff: None,
                availability: Some((0, 10))
            })
        );

        Ok(())
    }

    #[tokio::test]
    async fn jobinfo_byte_counts_from_blob_and_cache() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let path = some_path();

        let txn = fixture.db.begin_write()?;
        let pathid = fixture.create_file(&txn, &path)?;
        txn.commit()?;

        // Before a blob is created, total_bytes falls back to the cache entry.
        let info = jobinfo_for_pathid(&fixture.db, pathid).await?.unwrap();
        assert_eq!(info.availability, Some((0, 10)));

        // Empty blob for the matching hash reports total_bytes and 0 available.
        let txn = fixture.db.begin_write()?;
        {
            let marks = txn.read_marks()?;
            let mut tree = txn.write_tree()?;
            let mut blobs = txn.write_blobs()?;
            blobs.create(&mut tree, &marks, &path, &VERSION_1, 10)?;
        }
        txn.commit()?;

        let info = jobinfo_for_pathid(&fixture.db, pathid).await?.unwrap();
        assert_eq!(info.availability, Some((0, 10)));

        // Non-contiguous partial ranges are summed into available_bytes.
        let txn = fixture.db.begin_write()?;
        {
            let tree = txn.read_tree()?;
            let mut blobs = txn.write_blobs()?;
            blobs.extend_cache_status(
                &tree,
                &path,
                &Version::Indexed(VERSION_1),
                &ByteRanges::single(0, 3),
            )?;
            blobs.extend_cache_status(
                &tree,
                &path,
                &Version::Indexed(VERSION_1),
                &ByteRanges::single(6, 8),
            )?;
        }
        txn.commit()?;

        let info = jobinfo_for_pathid(&fixture.db, pathid).await?.unwrap();
        assert_eq!(info.availability, Some((5, 10)));

        // Complete (unverified) blob reports available_bytes == total_bytes.
        let txn = fixture.db.begin_write()?;
        {
            let tree = txn.read_tree()?;
            let mut blobs = txn.write_blobs()?;
            blobs.extend_cache_status(
                &tree,
                &path,
                &Version::Indexed(VERSION_1),
                &ByteRanges::single(0, 10),
            )?;
        }
        txn.commit()?;

        let info = jobinfo_for_pathid(&fixture.db, pathid).await?.unwrap();
        assert_eq!(info.availability, Some((10, 10)));

        // A blob with a different hash is ignored and falls back to the cache entry.
        let txn = fixture.db.begin_write()?;
        {
            let marks = txn.read_marks()?;
            let mut tree = txn.write_tree()?;
            let mut blobs = txn.write_blobs()?;
            blobs.create(&mut tree, &marks, &path, &VERSION_2, 99)?;
            blobs.extend_cache_status(
                &tree,
                &path,
                &Version::Indexed(VERSION_2),
                &ByteRanges::single(0, 50),
            )?;
        }
        txn.commit()?;

        let info = jobinfo_for_pathid(&fixture.db, pathid).await?.unwrap();
        assert_eq!(info.availability, Some((0, 10)));

        // A job with neither a matching blob nor a matching cache entry reports (0, 0).
        let orphan_path = Path::parse("orphan")?;
        let txn = fixture.db.begin_write()?;
        let orphan_pathid = {
            let mut tree = txn.write_tree()?;
            let mut jobs = txn.write_jobs()?;
            let pathid = tree.setup(&orphan_path)?;
            jobs.setup_job(
                &mut tree,
                pathid,
                Some(download_job(&orphan_path, VERSION_1)),
            )?;
            pathid
        };
        txn.commit()?;

        let info = jobinfo_for_pathid(&fixture.db, orphan_pathid)
            .await?
            .unwrap();
        assert_eq!(info.availability, None);

        Ok(())
    }

    #[tokio::test]
    async fn jobinfo_for_pathid_ignores_missing_and_internal_jobs() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let internal_path = some_path();

        let txn = fixture.db.begin_write()?;
        let internal_pathid = fixture.create_file_with_mark(&txn, &internal_path, Mark::Own)?;
        fixture.complete_download(&txn, &internal_path)?;
        txn.commit()?;

        // Verify the internal job exists in the job table.
        let txn = fixture.db.begin_read()?;
        assert!(matches!(
            txn.read_jobs()?.get_at_pathid(internal_pathid)?,
            Some(JobTableEntry {
                job: StorageJob::Realize { .. },
                ..
            })
        ));
        drop(txn);

        assert_eq!(
            jobinfo_for_pathid(&fixture.db, internal_pathid).await?,
            None
        );
        assert_eq!(jobinfo_for_pathid(&fixture.db, PathId(999)).await?, None);

        Ok(())
    }

    #[test]
    fn reset_replaces_entry_and_broadcasts_created() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let mut sub = fixture.db.jobs().subscribe();
        let path = some_path();
        let job = download_job(&path, VERSION_1);

        let txn = fixture.db.begin_write()?;
        let pathid = fixture.create_file(&txn, &path)?;
        txn.commit()?;
        assert_eq!(JobEvent::Created(pathid), sub.blocking_recv()?);

        // Fail the job with a backoff.
        let backoff = UnixTime::from_secs(1234567890);
        let txn = fixture.db.begin_write()?;
        assert!(
            txn.write_jobs()?
                .mark_failed(pathid, JobId(1), Some(&backoff))?
        );
        assert!(
            txn.write_jobs()?
                .mark_failed(pathid, JobId(1), Some(&backoff))?
        );
        txn.commit()?;

        // Reset allocates a new JobId, clears failure_count and backoff, and emits Created.
        let txn = fixture.db.begin_write()?;
        assert!(txn.write_jobs()?.reset(pathid)?);
        txn.commit()?;

        assert_eq!(JobEvent::Created(pathid), sub.blocking_recv()?);
        assert!(sub.is_empty());

        let txn = fixture.db.begin_read()?;
        assert_eq!(
            txn.read_jobs()?.get_at_pathid(pathid)?,
            Some(JobTableEntry {
                jobid: JobId(2),
                job: job.clone(),
                failure_count: 0,
                backoff: None,
            })
        );
        drop(txn);

        // Resetting a fresh job also allocates a new JobId and emits Created.
        let txn = fixture.db.begin_write()?;
        assert!(txn.write_jobs()?.reset(pathid)?);
        txn.commit()?;

        assert_eq!(JobEvent::Created(pathid), sub.blocking_recv()?);
        let txn = fixture.db.begin_read()?;
        assert_eq!(
            txn.read_jobs()?.get_at_pathid(pathid)?,
            Some(JobTableEntry {
                jobid: JobId(3),
                job,
                failure_count: 0,
                backoff: None,
            })
        );

        Ok(())
    }

    #[test]
    fn reset_ignores_nonexistent_job() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let sub = fixture.db.jobs().subscribe();

        let txn = fixture.db.begin_write()?;
        assert!(!txn.write_jobs()?.reset(PathId(999))?);
        txn.commit()?;

        assert!(sub.is_empty());

        Ok(())
    }

    #[test]
    fn cancel_replaces_entry_and_broadcasts_cancelled() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let mut sub = fixture.db.jobs().subscribe();
        let path = some_path();
        let job = download_job(&path, VERSION_1);

        let txn = fixture.db.begin_write()?;
        let pathid = fixture.create_file(&txn, &path)?;
        txn.commit()?;
        assert_eq!(JobEvent::Created(pathid), sub.blocking_recv()?);

        // Give the job failures and a backoff.
        let backoff = UnixTime::from_secs(1234567890);
        let txn = fixture.db.begin_write()?;
        assert!(
            txn.write_jobs()?
                .mark_failed(pathid, JobId(1), Some(&backoff))?
        );
        assert!(
            txn.write_jobs()?
                .mark_failed(pathid, JobId(1), Some(&backoff))?
        );
        txn.commit()?;

        // Cancel allocates a new JobId, sets failure_count = 1, clears backoff,
        // and emits Cancelled with the previous JobId.
        let txn = fixture.db.begin_write()?;
        assert!(txn.write_jobs()?.cancel(pathid)?);
        txn.commit()?;

        assert_eq!(JobEvent::Cancelled(pathid, JobId(1)), sub.blocking_recv()?);
        assert!(sub.is_empty());

        let txn = fixture.db.begin_read()?;
        assert_eq!(
            txn.read_jobs()?.get_at_pathid(pathid)?,
            Some(JobTableEntry {
                jobid: JobId(2),
                job,
                failure_count: 1,
                backoff: None,
            })
        );

        Ok(())
    }

    #[test]
    fn cancel_ignores_nonexistent_job() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let sub = fixture.db.jobs().subscribe();

        let txn = fixture.db.begin_write()?;
        assert!(!txn.write_jobs()?.cancel(PathId(999))?);
        txn.commit()?;

        assert!(sub.is_empty());

        Ok(())
    }

    #[tokio::test]
    async fn reset_job_and_cancel_job_by_path() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let mut sub = fixture.db.jobs().subscribe();
        let path = Path::parse("dir/file.txt")?;
        let no_job_path = Path::parse("nojob.txt")?;
        let missing_path = Path::parse("missing.txt")?;

        let txn = fixture.db.begin_write()?;
        let pathid = fixture.create_file(&txn, &path)?;
        fixture.create_file_with_mark(&txn, &no_job_path, Mark::Default)?;
        txn.commit()?;
        assert_eq!(JobEvent::Created(pathid), sub.recv().await?);

        // Missing path and path without a job return false without emitting events.
        assert!(!reset_job(&fixture.db, &missing_path).await?);
        assert!(!cancel_job(&fixture.db, &missing_path).await?);
        assert!(!reset_job(&fixture.db, &no_job_path).await?);
        assert!(!cancel_job(&fixture.db, &no_job_path).await?);
        assert!(sub.is_empty());

        // Cancel existing job.
        assert!(cancel_job(&fixture.db, &path).await?);
        assert_eq!(JobEvent::Cancelled(pathid, JobId(1)), sub.recv().await?);
        assert_eq!(
            jobinfo_for_pathid(&fixture.db, pathid).await?,
            Some(JobInfo {
                arena: fixture.db.arena(),
                pathid,
                jobid: JobId(2),
                job: Job::Download(path.clone(), VERSION_1),
                failure_count: 1,
                backoff: None,
                availability: Some((0, 10)),
            })
        );

        // Reset the cancelled job.
        assert!(reset_job(&fixture.db, &path).await?);
        assert_eq!(JobEvent::Created(pathid), sub.recv().await?);
        assert_eq!(
            jobinfo_for_pathid(&fixture.db, pathid).await?,
            Some(JobInfo {
                arena: fixture.db.arena(),
                pathid,
                jobid: JobId(3),
                job: Job::Download(path, VERSION_1),
                failure_count: 0,
                backoff: None,
                availability: Some((0, 10)),
            })
        );

        Ok(())
    }
}
