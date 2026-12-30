use super::db::AfterCommit;
use super::tree::{TreeExt, TreeLoc, TreeReadOperations};
use super::types::{FailedJobTableEntry, RetryJob};
use crate::arena::db::{BeforeCommit, Tag};
use crate::types::PathId;
use crate::{JobId, StorageError, utils::holder::Holder};
use realize_types::UnixTime;
use redb::{ReadableTable, Table};
use std::collections::HashSet;
use std::time::Duration;
#[cfg(test)]
use tokio::sync::broadcast;
use tokio::sync::watch;

pub(crate) struct Dirty {
    watch_tx: watch::Sender<u64>,
    _watch_rx: watch::Receiver<u64>,
    #[cfg(test)]
    dirty_tx: broadcast::Sender<PathId>,
}

impl Dirty {
    pub(crate) fn setup(log_table: &impl ReadableTable<u64, PathId>) -> Result<Self, StorageError> {
        let last_counter = highest_counter(log_table)?;
        let (watch_tx, watch_rx) = watch::channel(last_counter);

        Ok(Self {
            watch_tx,
            _watch_rx: watch_rx,
            #[cfg(test)]
            dirty_tx: broadcast::channel(1024).0,
        })
    }

    /// Watch for modification to the dirty tables.
    pub(crate) fn watch(&self) -> watch::Receiver<u64> {
        self.watch_tx.subscribe()
    }

    /// Subscribe to notification of dirty pathids.
    ///
    /// Notifications are sent just before a transaction is committed,
    /// so they're guaranteed to be there when the transaction ends,
    /// but there may be pathids reported from transactions that are
    /// never. This is very unsafe and only useful in tests.
    ///
    /// When at all possible, prefer using
    /// [WritableOpenDirty::dirty_pathid] instead.
    #[cfg(test)]
    pub(crate) fn subscribe(&self) -> broadcast::Receiver<PathId> {
        self.dirty_tx.subscribe()
    }
}

pub(crate) struct ReadableOpenDirty<DT, LT, FT>
where
    DT: ReadableTable<PathId, u64>,
    LT: ReadableTable<u64, PathId>,
    FT: ReadableTable<u64, Holder<'static, FailedJobTableEntry>>,
{
    table: DT,
    log_table: LT,
    failed_job_table: FT,
}

impl<DT, LT, FT> ReadableOpenDirty<DT, LT, FT>
where
    DT: ReadableTable<PathId, u64>,
    LT: ReadableTable<u64, PathId>,
    FT: ReadableTable<u64, Holder<'static, FailedJobTableEntry>>,
{
    pub(crate) fn new(dirty_table: DT, log_table: LT, failed_job_table: FT) -> Self {
        Self {
            table: dirty_table,
            log_table,
            failed_job_table,
        }
    }
}

pub(crate) struct WritableOpenDirty<'a> {
    tag: Tag,
    before_commit: &'a BeforeCommit,
    after_commit: &'a AfterCommit,
    dirty: &'a Dirty,
    table: Table<'a, PathId, u64>,
    log_table: Table<'a, u64, PathId>,
    failed_job_table: Table<'a, u64, Holder<'static, FailedJobTableEntry>>,
    counter_table: Table<'a, (), u64>,
    dirty_pathids: HashSet<PathId>,
}

impl<'a> WritableOpenDirty<'a> {
    pub(crate) fn new(
        tag: Tag,
        before_commit: &'a BeforeCommit,
        after_commit: &'a AfterCommit,
        dirty: &'a Dirty,
        dirty_table: Table<'a, PathId, u64>,
        log_table: Table<'a, u64, PathId>,
        failed_job_table: Table<'a, u64, Holder<FailedJobTableEntry>>,
        counter_table: Table<'a, (), u64>,
    ) -> Self {
        Self {
            tag,
            before_commit,
            after_commit,
            dirty,
            table: dirty_table,
            log_table,
            failed_job_table,
            counter_table,
            dirty_pathids: HashSet::new(),
        }
    }

    #[cfg(not(test))]
    fn send_pathids_for_tests(&self) {}

    #[cfg(test)]
    fn send_pathids_for_tests(&self) {
        let dirty_tx = self.dirty.dirty_tx.clone();
        let pathids = self.dirty_pathids.clone();
        self.before_commit.add(move |_| {
            for pathid in pathids {
                let _ = dirty_tx.send(pathid);
            }
            Ok(())
        });
    }
}

impl<'a> Drop for WritableOpenDirty<'a> {
    fn drop(&mut self) {
        if self.dirty_pathids.is_empty() {
            return;
        }
        self.send_pathids_for_tests();
        let pathids = std::mem::take(&mut self.dirty_pathids);
        self.before_commit.add(move |txn| {
            let mut tree = txn.write_tree()?;
            let cache = txn.read_cache()?;
            let blobs = txn.read_blobs()?;
            let marks = txn.read_marks()?;
            let mut jobs = txn.write_jobs()?;

            for pathid in pathids {
                jobs.setup(&mut tree, &cache, &blobs, &marks, pathid)?;
            }
            Ok(())
        });
    }
}

pub(crate) trait DirtyReadOperations {
    fn next_dirty(&self, start_counter: u64) -> Result<Option<(PathId, u64)>, StorageError>;
    #[allow(dead_code)] // for testing
    fn highest_counter(&self) -> Result<u64, StorageError>;
    fn get_pathid_for_counter(&self, counter: u64) -> Result<Option<PathId>, StorageError>;
    fn get_counter(&self, pathid: PathId) -> Result<Option<u64>, StorageError>;
    fn is_job_failed(&self, job_id: JobId) -> Result<bool, StorageError>;
    fn get_failed_jobs(&self) -> Result<Vec<(JobId, RetryJob)>, StorageError>;
    fn get_earliest_backoff(
        &self,
        lower_bound: Option<UnixTime>,
    ) -> Result<Option<(UnixTime, Vec<u64>)>, StorageError>;
}

impl<DT, LT, FT> DirtyReadOperations for ReadableOpenDirty<DT, LT, FT>
where
    DT: ReadableTable<PathId, u64>,
    LT: ReadableTable<u64, PathId>,
    FT: ReadableTable<u64, Holder<'static, FailedJobTableEntry>>,
{
    fn next_dirty(&self, start_counter: u64) -> Result<Option<(PathId, u64)>, StorageError> {
        next_dirty(&self.log_table, start_counter)
    }

    fn highest_counter(&self) -> Result<u64, StorageError> {
        highest_counter(&self.log_table)
    }

    fn get_pathid_for_counter(&self, counter: u64) -> Result<Option<PathId>, StorageError> {
        get_pathid_for_counter(&self.log_table, counter)
    }

    fn get_counter(&self, pathid: PathId) -> Result<Option<u64>, StorageError> {
        get_counter(&self.table, pathid)
    }

    fn is_job_failed(&self, job_id: JobId) -> Result<bool, StorageError> {
        is_job_failed(&self.failed_job_table, job_id)
    }

    fn get_failed_jobs(&self) -> Result<Vec<(JobId, RetryJob)>, StorageError> {
        get_failed_jobs(&self.failed_job_table)
    }

    fn get_earliest_backoff(
        &self,
        lower_bound: Option<UnixTime>,
    ) -> Result<Option<(UnixTime, Vec<u64>)>, StorageError> {
        get_earliest_backoff(&self.failed_job_table, lower_bound)
    }
}

impl<'a> DirtyReadOperations for WritableOpenDirty<'a> {
    fn next_dirty(&self, start_counter: u64) -> Result<Option<(PathId, u64)>, StorageError> {
        next_dirty(&self.log_table, start_counter)
    }

    fn highest_counter(&self) -> Result<u64, StorageError> {
        highest_counter(&self.log_table)
    }

    fn get_pathid_for_counter(&self, counter: u64) -> Result<Option<PathId>, StorageError> {
        get_pathid_for_counter(&self.log_table, counter)
    }

    fn get_counter(&self, pathid: PathId) -> Result<Option<u64>, StorageError> {
        get_counter(&self.table, pathid)
    }

    fn is_job_failed(&self, job_id: JobId) -> Result<bool, StorageError> {
        is_job_failed(&self.failed_job_table, job_id)
    }

    fn get_failed_jobs(&self) -> Result<Vec<(JobId, RetryJob)>, StorageError> {
        get_failed_jobs(&self.failed_job_table)
    }

    fn get_earliest_backoff(
        &self,
        lower_bound: Option<UnixTime>,
    ) -> Result<Option<(UnixTime, Vec<u64>)>, StorageError> {
        get_earliest_backoff(&self.failed_job_table, lower_bound)
    }
}

/// Extend [DirtyReadOperations] with convenience functions.
pub(crate) trait DirtyExt {
    fn get_jobs_waiting_for_peers(&self) -> Result<Vec<JobId>, StorageError>;
}
impl<T: DirtyReadOperations> DirtyExt for T {
    fn get_jobs_waiting_for_peers(&self) -> Result<Vec<JobId>, StorageError> {
        Ok(self
            .get_failed_jobs()?
            .iter()
            .filter(|(_, retry)| *retry == RetryJob::WhenPeerConnects)
            .map(|(id, _)| *id)
            .collect())
    }
}

impl<'a> WritableOpenDirty<'a> {
    pub(crate) fn mark_job_done(&mut self, job_id: JobId) -> Result<bool, StorageError> {
        if let Some(removed) = self.log_table.remove(job_id.as_u64())? {
            self.failed_job_table.remove(job_id.as_u64())?;
            self.table.remove(removed.value())?;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// Mark a job as failed with retry strategy.
    /// Returns the time after which the job will be retried, or None if abandoned.
    pub(crate) fn mark_job_failed(
        &mut self,
        job_id: JobId,
        retry_strategy: &dyn Fn(u32) -> Option<Duration>,
    ) -> Result<Option<UnixTime>, StorageError> {
        let pathid = match self.log_table.get(job_id.as_u64())? {
            Some(v) => v.value(),
            None => {
                return Ok(None);
            }
        };
        let counter = job_id.as_u64();
        let failure_count = if let Some(existing) = self.failed_job_table.get(counter)? {
            let existing = existing.value().parse()?;
            existing.failure_count + 1
        } else {
            1
        };

        match retry_strategy(failure_count) {
            None => {
                self.log_table.remove(counter)?;
                self.failed_job_table.remove(counter)?;
                self.table.remove(pathid)?;

                Ok(None)
            }
            Some(delay) => {
                let backoff_until = UnixTime::now().plus(delay);
                self.failed_job_table.insert(
                    counter,
                    Holder::with_content(FailedJobTableEntry {
                        failure_count,
                        retry: RetryJob::After(backoff_until.clone()),
                    })?,
                )?;

                Ok(Some(backoff_until))
            }
        }
    }

    /// Mark a job as waiting for peer connection.
    pub(crate) fn mark_job_missing_peers(&mut self, job_id: JobId) -> Result<(), StorageError> {
        let counter = job_id.as_u64();

        // This isn't considered a failure, but keep the existing failure count.
        let failure_count = if let Some(existing) = self.failed_job_table.get(counter)? {
            let existing = existing.value().parse()?;
            existing.failure_count
        } else {
            0
        };

        self.failed_job_table.insert(
            counter,
            Holder::with_content(FailedJobTableEntry {
                failure_count,
                retry: RetryJob::WhenPeerConnects,
            })?,
        )?;

        Ok(())
    }

    /// Delete a range of counters (for cleanup).
    pub(crate) fn delete_range(&mut self, beg: u64, end: u64) -> Result<(), StorageError> {
        if !(beg < end) {
            return Ok(());
        }

        for counter in beg..end {
            let prev = self.log_table.remove(counter)?;
            if let Some(prev) = prev {
                self.table.remove(prev.value())?;
            }
            self.failed_job_table.remove(counter)?;
        }

        Ok(())
    }

    /// Mark a tree location and all its children dirty.
    pub(crate) fn mark_dirty_recursive<'b, L: Into<TreeLoc<'b>>>(
        &mut self,
        tree: &impl TreeReadOperations,
        loc: L,
        reason: &'static str,
    ) -> Result<(), StorageError> {
        if let Some(start) = tree.resolve(loc)? {
            // Marking a directory does nothing, so let's skip marking
            // root. The other pathids, however, might be a file, at
            // least in some subsystems so should always be marked.
            if start != tree.root() {
                self.mark_dirty(start, reason)?;
            }
            for pathid in tree.recurse(start) {
                self.mark_dirty(pathid?, reason)?;
            }
        }

        Ok(())
    }

    /// Mark a path dirty.
    ///
    /// This does nothing if the path is already dirty.
    pub(crate) fn mark_dirty(
        &mut self,
        pathid: PathId,
        reason: &'static str,
    ) -> Result<(), StorageError> {
        self.dirty_pathids.insert(pathid);

        let last_counter = self.counter_table.get(())?.map(|e| e.value()).unwrap_or(0);
        let counter = last_counter + 1;
        log::debug!("[{}] Dirty pathid {pathid} ({reason}) #{counter}", self.tag);
        self.counter_table.insert((), counter)?;
        self.log_table.insert(counter, pathid)?;
        let prev = self.table.insert(pathid, counter)?;
        if let Some(prev) = prev {
            let counter = prev.value();
            self.log_table.remove(counter)?;
            self.failed_job_table.remove(counter)?;
        }
        let watch_tx = self.dirty.watch_tx.clone();
        self.after_commit.add(move || {
            let _ = watch_tx.send(counter);
        });

        Ok(())
    }

    /// Clear all dirty pathids in this instance.
    #[cfg(test)]
    pub(crate) fn clear_dirty(&mut self) {
        self.dirty_pathids.clear();
    }

    /// Return all pathids marked dirty in this instance.
    #[cfg(test)]
    pub(crate) fn dirty_pathids(&self) -> HashSet<PathId> {
        self.dirty_pathids.clone()
    }

    /// Return all paths marked dirty in this instance.
    #[cfg(test)]
    pub(crate) fn dirty_paths(
        &self,
        tree: &impl TreeReadOperations,
    ) -> Result<HashSet<realize_types::Path>, StorageError> {
        let mut ret = HashSet::new();
        for pathid in self.dirty_pathids.iter() {
            if let Ok(path) = tree.backtrack(*pathid) {
                ret.insert(path);
            }
        }

        Ok(ret)
    }
}

fn next_dirty(
    log_table: &impl ReadableTable<u64, PathId>,
    start_counter: u64,
) -> Result<Option<(PathId, u64)>, StorageError> {
    if let Some(entry) = (log_table.range(start_counter..)?).next() {
        let (key, value) = entry?;
        let counter = key.value();
        let pathid = value.value();
        return Ok(Some((pathid, counter)));
    }
    Ok(None)
}

fn highest_counter(log_table: &impl ReadableTable<u64, PathId>) -> Result<u64, StorageError> {
    Ok(log_table.last()?.map(|(k, _)| k.value()).unwrap_or(0))
}

fn get_pathid_for_counter(
    log_table: &impl ReadableTable<u64, PathId>,
    counter: u64,
) -> Result<Option<PathId>, StorageError> {
    if let Some(v) = log_table.get(counter)? {
        Ok(Some(v.value()))
    } else {
        Ok(None)
    }
}

fn get_counter(
    table: &impl ReadableTable<PathId, u64>,
    pathid: PathId,
) -> Result<Option<u64>, StorageError> {
    if let Some(entry) = table.get(pathid)? {
        Ok(Some(entry.value()))
    } else {
        Ok(None)
    }
}

fn is_job_failed(
    failed_job_table: &impl ReadableTable<u64, Holder<'static, FailedJobTableEntry>>,
    job_id: JobId,
) -> Result<bool, StorageError> {
    Ok(failed_job_table.get(job_id.as_u64())?.is_some())
}

fn get_failed_jobs(
    failed_job_table: &impl ReadableTable<u64, Holder<'static, FailedJobTableEntry>>,
) -> Result<Vec<(JobId, RetryJob)>, StorageError> {
    let mut jobs = vec![];
    for e in failed_job_table.iter()? {
        let (key, val) = e?;
        let counter = key.value();
        let entry = val.value().parse()?;
        jobs.push((JobId(counter), entry.retry));
    }
    Ok(jobs)
}

fn get_earliest_backoff(
    failed_job_table: &impl ReadableTable<u64, Holder<'static, FailedJobTableEntry>>,
    lower_bound: Option<UnixTime>,
) -> Result<Option<(UnixTime, Vec<u64>)>, StorageError> {
    let mut earliest_backoff = UnixTime::MAX;
    let mut counters = vec![];
    for e in failed_job_table.iter()? {
        let (key, val) = e?;
        let counter = key.value();
        let entry = val.value().parse()?;
        let backoff_until = match entry.retry {
            RetryJob::After(time) => time,
            RetryJob::WhenPeerConnects => {
                // Skip jobs that are waiting for peer connection
                continue;
            }
        };
        if let Some(lower_bound) = &lower_bound
            && backoff_until <= *lower_bound
        {
            continue;
        }
        if backoff_until > earliest_backoff {
            continue;
        }
        if backoff_until < earliest_backoff {
            earliest_backoff = backoff_until;
            counters.clear();
        }
        counters.push(counter);
    }
    Ok(if earliest_backoff < UnixTime::MAX {
        Some((earliest_backoff, counters))
    } else {
        None
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::arena::db::ArenaDatabase;
    use assert_fs::TempDir;
    use realize_types::{Arena, Path};
    use std::collections::HashSet;
    use std::sync::Arc;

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
    }

    fn all(dirty: &impl DirtyReadOperations) -> Result<Vec<(PathId, u64)>, StorageError> {
        let mut start = 0;
        let mut vec = vec![];
        while let Some((pathid, counter)) = dirty.next_dirty(start)? {
            vec.push((pathid, counter));
            start = counter + 1;
        }

        Ok(vec)
    }

    fn all_pathids(dirty: &impl DirtyReadOperations) -> Result<HashSet<PathId>, StorageError> {
        Ok(all(dirty)?.into_iter().map(|(i, _)| i).collect())
    }

    fn all_paths(
        dirty: &impl DirtyReadOperations,
        tree: &impl TreeReadOperations,
    ) -> Result<HashSet<Path>, StorageError> {
        Ok(all(dirty)?
            .into_iter()
            .filter_map(|(pathid, _)| tree.backtrack(pathid).ok())
            .collect())
    }

    #[test]
    fn read_txn_with_dirty() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let txn = fixture.db.begin_read()?;
        let dirty = txn.read_dirty()?;

        // just make sure it doesn't fail
        dirty.next_dirty(0)?;

        Ok(())
    }

    #[test]
    fn write_txn_with_dirty() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let txn = fixture.db.begin_write()?;
        let dirty = txn.read_dirty()?;

        // just make sure it doesn't fail
        dirty.next_dirty(0)?;

        Ok(())
    }

    #[test]
    fn write_dirty() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let txn = fixture.db.begin_write()?;
        let mut dirty = txn.write_dirty()?;

        dirty.mark_dirty(PathId(1), "test")?;

        Ok(())
    }

    #[test]
    fn mark() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let txn = fixture.db.begin_write()?;
        let mut tree = txn.write_tree()?;
        let path1 = tree.setup(Path::parse("path1")?)?;
        let path2 = tree.setup(Path::parse("path2")?)?;

        let mut dirty = txn.write_dirty()?;
        dirty.mark_dirty(path1, "test")?;
        dirty.mark_dirty(path2, "test")?;

        assert_eq!(vec![(path1, 1), (path2, 2)], all(&dirty)?);

        Ok(())
    }

    #[test]
    fn increase_counter() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let txn = fixture.db.begin_write()?;
        let mut dirty = txn.write_dirty()?;
        let mut tree = txn.write_tree()?;
        let path1 = tree.setup(Path::parse("path1")?)?;
        let path2 = tree.setup(Path::parse("path2")?)?;

        dirty.mark_dirty(path1, "test")?;
        dirty.mark_dirty(path2, "test")?;
        dirty.mark_dirty(path1, "test")?;
        dirty.mark_dirty(path1, "test")?; // dup; just increase counter

        // return path2 first, because its counter is lower
        assert_eq!(vec![(path2, 2), (path1, 4)], all(&dirty)?);

        Ok(())
    }

    #[test]
    fn test_mark_job_done() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let txn = fixture.db.begin_write()?;
        let mut tree = txn.write_tree()?;
        let mut dirty = txn.write_dirty()?;
        let path = tree.setup(Path::parse("test/path.txt")?)?;
        let job_id = JobId(1);

        // Mark path as dirty first
        dirty.mark_dirty(path, "test")?;

        // Verify it's dirty
        assert_eq!(HashSet::from([path]), all_pathids(&dirty)?);

        // Mark job as done
        let was_dirty = dirty.mark_job_done(job_id)?;
        assert!(was_dirty);

        // Verify path is no longer dirty
        assert_eq!(HashSet::new(), all_pathids(&dirty)?);

        // Mark job as done again (should return false)
        let was_dirty = dirty.mark_job_done(job_id)?;
        assert!(!was_dirty);

        Ok(())
    }

    #[test]
    fn test_mark_job_failed() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let txn = fixture.db.begin_write()?;
        let mut tree = txn.write_tree()?;
        let mut dirty = txn.write_dirty()?;
        let path = tree.setup(Path::parse("test/path.txt")?)?;
        let job_id = JobId(1);

        // Mark path as dirty first
        dirty.mark_dirty(path, "test")?;

        // Mark job as failed with retry strategy
        let retry_strategy = |attempt: u32| {
            if attempt < 3 {
                Some(Duration::from_secs(attempt as u64 * 10))
            } else {
                None
            }
        };
        let retry_after = dirty.mark_job_failed(job_id, &retry_strategy)?;
        assert!(retry_after.is_some());

        // Verify job is marked as failed
        assert!(dirty.is_job_failed(job_id)?);

        Ok(())
    }

    #[test]
    fn test_mark_job_missing_peers() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let txn = fixture.db.begin_write()?;
        let mut tree = txn.write_tree()?;
        let mut dirty = txn.write_dirty()?;
        let path = tree.setup(Path::parse("test/path.txt")?)?;
        let job_id = JobId(1);

        // First mark a path as dirty to create the job entry
        dirty.mark_dirty(path, "test")?;

        // Mark job as missing peers
        dirty.mark_job_missing_peers(job_id)?;

        // Verify job is waiting for peers
        let waiting_jobs = dirty.get_jobs_waiting_for_peers()?;
        assert_eq!(waiting_jobs, vec![JobId(1)]);

        Ok(())
    }

    #[test]
    fn test_next_dirty_path() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let txn = fixture.db.begin_write()?;
        let mut dirty = txn.write_dirty()?;
        let mut tree = txn.write_tree()?;
        let path1 = tree.setup(Path::parse("path1.txt")?)?;
        let path2 = tree.setup(Path::parse("path2.txt")?)?;

        // Mark multiple paths as dirty
        dirty.mark_dirty(path1, "test")?;
        dirty.mark_dirty(path2, "test")?;

        // Get next dirty path starting from counter 0
        let mut start_counter = 0;
        let result = dirty.next_dirty(start_counter)?;
        assert_eq!(result, Some((path1.clone(), 1)));
        start_counter = 2; // Start from counter 2 to get the next entry

        // Get next dirty path
        let result = dirty.next_dirty(start_counter)?;
        assert_eq!(result, Some((path2.clone(), 2)));
        start_counter = 3; // Start from counter 3 to get the next entry

        // No more dirty paths
        let result = dirty.next_dirty(start_counter)?;
        assert_eq!(result, None);

        Ok(())
    }

    #[test]
    fn test_get_path_for_counter() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let txn = fixture.db.begin_write()?;
        let mut dirty = txn.write_dirty()?;
        let mut tree = txn.write_tree()?;

        let path = tree.setup(Path::parse("test/path.txt")?)?;

        // Mark path as dirty
        dirty.mark_dirty(path, "test")?;

        // Get path for counter 1
        let result = dirty.get_pathid_for_counter(1)?;
        assert_eq!(result, Some(path.clone()));

        // Get path for non-existent counter
        let result = dirty.get_pathid_for_counter(999)?;
        assert_eq!(result, None);

        Ok(())
    }

    #[test]
    fn test_get_counter() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let txn = fixture.db.begin_write()?;
        let mut dirty = txn.write_dirty()?;
        let mut tree = txn.write_tree()?;
        let path = tree.setup(Path::parse("test/path.txt")?)?;

        // Mark path as dirty
        dirty.mark_dirty(path, "test")?;

        // Get counter for path
        let result = dirty.get_counter(path)?;
        assert_eq!(result, Some(1));

        // Get counter for non-existent path
        let result = dirty.get_counter(PathId(999))?;
        assert_eq!(result, None);

        Ok(())
    }

    #[test]
    fn test_is_job_failed() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let txn = fixture.db.begin_write()?;
        let mut dirty = txn.write_dirty()?;
        let mut tree = txn.write_tree()?;
        let path = tree.setup(Path::parse("test/path.txt")?)?;
        let job_id = JobId(1);

        // First mark a path as dirty to create the job entry
        dirty.mark_dirty(path, "test")?;

        // Job should not be failed initially
        assert!(!dirty.is_job_failed(job_id)?);

        // Mark job as failed
        let retry_strategy = |_| Some(Duration::from_secs(10));
        dirty.mark_job_failed(job_id, &retry_strategy)?;

        // Job should now be failed
        assert!(dirty.is_job_failed(job_id)?);

        Ok(())
    }

    #[test]
    fn test_get_earliest_backoff() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let txn = fixture.db.begin_write()?;
        let mut dirty = txn.write_dirty()?;
        let mut tree = txn.write_tree()?;
        let path1 = tree.setup(Path::parse("path1.txt")?)?;
        let path2 = tree.setup(Path::parse("path2.txt")?)?;
        let job_id1 = JobId(1);
        let job_id2 = JobId(2);

        // First mark paths as dirty to create the job entries
        dirty.mark_dirty(path1, "test")?;
        dirty.mark_dirty(path2, "test")?;

        // Mark jobs as failed with different retry times
        let retry_strategy = |attempt: u32| {
            if attempt < 3 {
                Some(Duration::from_secs(attempt as u64 * 10))
            } else {
                None
            }
        };

        dirty.mark_job_failed(job_id1, &retry_strategy)?;
        dirty.mark_job_failed(job_id2, &retry_strategy)?;

        // Get earliest backoff time
        let result = dirty.get_earliest_backoff(None)?;
        assert!(result.is_some());
        let (earliest_time, job_ids) = result.unwrap();
        assert_eq!(job_ids, vec![1, 2]);
        assert!(earliest_time > UnixTime::from_secs(0));

        Ok(())
    }

    #[test]
    fn test_get_jobs_waiting_for_peers() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let txn = fixture.db.begin_write()?;
        let mut dirty = txn.write_dirty()?;
        let mut tree = txn.write_tree()?;
        let path1 = tree.setup(Path::parse("path1.txt")?)?;
        let path2 = tree.setup(Path::parse("path2.txt")?)?;
        let job_id1 = JobId(1);
        let job_id2 = JobId(2);

        // First mark paths as dirty to create the job entries
        dirty.mark_dirty(path1, "test")?;
        dirty.mark_dirty(path2, "test")?;

        // Mark jobs as waiting for peers
        dirty.mark_job_missing_peers(job_id1)?;
        dirty.mark_job_missing_peers(job_id2)?;

        // Get jobs waiting for peers
        let waiting_jobs = dirty.get_jobs_waiting_for_peers()?;
        assert_eq!(waiting_jobs, vec![JobId(1), JobId(2)]);

        Ok(())
    }

    #[test]
    fn test_get_failed_jobs() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let txn = fixture.db.begin_write()?;
        let mut dirty = txn.write_dirty()?;
        let mut tree = txn.write_tree()?;
        let path1 = tree.setup(Path::parse("path1.txt")?)?;
        let path2 = tree.setup(Path::parse("path2.txt")?)?;
        let job_id1 = JobId(1);
        let job_id2 = JobId(2);

        // First mark paths as dirty to create the job entries
        dirty.mark_dirty(path1, "test")?;
        dirty.mark_dirty(path2, "test")?;

        // Mark jobs as waiting for peers
        dirty.mark_job_missing_peers(job_id1)?;
        let retry_strategy = |_| Some(Duration::from_secs(1));
        dirty.mark_job_failed(job_id2, &retry_strategy)?;

        let failed = dirty.get_failed_jobs()?;
        assert_eq!(
            vec![job_id1, job_id2],
            failed.iter().map(|(id, _)| *id).collect::<Vec<_>>()
        );
        assert!(matches!(failed[0].1, RetryJob::WhenPeerConnects));
        assert!(matches!(failed[1].1, RetryJob::After(_)));

        Ok(())
    }

    #[test]
    fn test_delete_range() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let txn = fixture.db.begin_write()?;
        let mut dirty = txn.write_dirty()?;
        let mut tree = txn.write_tree()?;
        let path1 = tree.setup(Path::parse("path1.txt")?)?;
        let path2 = tree.setup(Path::parse("path2.txt")?)?;
        let path3 = tree.setup(Path::parse("path3.txt")?)?;
        dirty.mark_dirty(path1, "test")?;
        dirty.mark_dirty(path2, "test")?;
        dirty.mark_dirty(path3, "test")?;

        dirty.delete_range(1, 3)?;

        // path 1 and 2 should have been deleted but not 3, as range
        // end is exclusive.
        assert_eq!(HashSet::from([path3]), all_pathids(&dirty)?);

        Ok(())
    }

    #[test]
    fn test_last_counter() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let txn = fixture.db.begin_write()?;
        let mut dirty = txn.write_dirty()?;
        let mut tree = txn.write_tree()?;
        let path1 = tree.setup(Path::parse("path1.txt")?)?;
        let path2 = tree.setup(Path::parse("path2.txt")?)?;

        assert_eq!(0, dirty.highest_counter()?);

        // Mark paths as dirty
        dirty.mark_dirty(path1, "test")?;
        dirty.mark_dirty(path2, "test")?;

        // Get last counter
        assert_eq!(2, dirty.highest_counter()?);

        Ok(())
    }

    #[test]
    fn test_job_lifecycle() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let txn = fixture.db.begin_write()?;
        let mut dirty = txn.write_dirty()?;
        let mut tree = txn.write_tree()?;
        let path = tree.setup(Path::parse("test/path.txt")?)?;
        let job_id = JobId(1);

        dirty.mark_dirty(path, "test")?;
        let counter = dirty.get_counter(path)?;
        assert_eq!(counter, Some(1));

        let retry_strategy = |_| Some(Duration::from_secs(10));
        dirty.mark_job_failed(job_id, &retry_strategy)?;
        assert!(dirty.is_job_failed(job_id)?);

        let was_dirty = dirty.mark_job_done(job_id)?;
        assert!(was_dirty);
        assert_eq!(HashSet::new(), all_pathids(&dirty)?);
        assert!(!dirty.is_job_failed(job_id)?);

        Ok(())
    }

    #[test]
    fn test_multiple_jobs() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let txn = fixture.db.begin_write()?;
        let mut dirty = txn.write_dirty()?;
        let mut tree = txn.write_tree()?;
        let path1 = tree.setup(Path::parse("test/path1.txt")?)?;
        let path2 = tree.setup(Path::parse("test/path2.txt")?)?;
        let job_id1 = JobId(1);
        let job_id2 = JobId(2);

        dirty.mark_dirty(path1, "test")?;
        dirty.mark_dirty(path2, "test")?;

        let counter1 = dirty.get_counter(path1)?;
        let counter2 = dirty.get_counter(path2)?;
        assert_eq!(counter1, Some(job_id1.as_u64()));
        assert_eq!(counter2, Some(job_id2.as_u64()));

        let retry_strategy = |_| Some(Duration::from_secs(10));
        dirty.mark_job_failed(job_id1, &retry_strategy)?;
        dirty.mark_job_failed(job_id2, &retry_strategy)?;
        assert!(dirty.is_job_failed(job_id1)?);
        assert!(dirty.is_job_failed(job_id2)?);

        dirty.mark_job_done(job_id1)?;

        assert!(!dirty.is_job_failed(job_id1)?);
        assert!(dirty.is_job_failed(job_id2)?);

        Ok(())
    }

    #[test]
    fn mark_dirty_recursive() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let txn = fixture.db.begin_write()?;
        {
            let mut tree = txn.write_tree()?;
            tree.setup(Path::parse("foo/bar/baz")?)?;
            tree.setup(Path::parse("foo/bar/qux/quux")?)?;
            tree.setup(Path::parse("waldo")?)?;

            let mut dirty = txn.write_dirty()?;
            dirty.mark_dirty_recursive(&tree, Path::parse("foo/bar")?, "test")?;
            assert_eq!(
                HashSet::from([
                    Path::parse("foo/bar")?,
                    Path::parse("foo/bar/baz")?,
                    Path::parse("foo/bar/qux")?,
                    Path::parse("foo/bar/qux/quux")?,
                ]),
                all_paths(&dirty, &tree)?
            );
            // foo and waldo are not dirty
        }

        Ok(())
    }

    #[test]
    fn mark_dirty_recursive_root() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let txn = fixture.db.begin_write()?;
        {
            let mut tree = txn.write_tree()?;
            tree.setup(Path::parse("foo/bar")?)?;
            tree.setup(Path::parse("baz")?)?;

            let mut dirty = txn.write_dirty()?;
            dirty.mark_dirty_recursive(&tree, tree.root(), "test")?;
            assert_eq!(
                HashSet::from([
                    Path::parse("foo")?,
                    Path::parse("foo/bar")?,
                    Path::parse("baz")?
                ]),
                all_paths(&dirty, &tree)?
            );
        }

        Ok(())
    }
}
