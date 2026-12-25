use crate::StorageError;
use crate::arena::blob::BlobReadOperations;
use crate::arena::cache::CacheReadOperations;
use crate::arena::db::Tag;
use crate::arena::engine;
use crate::arena::fs::TreeLoc;
use crate::arena::tree::{TreeExt, TreeReadOperations};
use crate::arena::types::JobTableEntry;
use crate::types::PathId;
use crate::utils::holder::Holder;
use redb::{ReadableTable, Table};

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
    job_table: Table<'a, PathId, Holder<'static, JobTableEntry>>,
}

impl<'a> WritableOpenJob<'a> {
    pub(crate) fn new(tag: Tag, job_table: Table<'a, PathId, Holder<JobTableEntry>>) -> Self {
        Self { tag, job_table }
    }
}

/// Read-only operation for jobs on the database.
pub(crate) trait JobReadOperations {
    #[allow(dead_code)] // work in progress
    fn get_at_pathid(&self, pathid: PathId) -> Result<Option<JobTableEntry>, StorageError>;
}

impl<JT> JobReadOperations for ReadableOpenJob<JT>
where
    JT: ReadableTable<PathId, Holder<'static, JobTableEntry>>,
{
    fn get_at_pathid(&self, pathid: PathId) -> Result<Option<JobTableEntry>, StorageError> {
        get_at_pathid(&self.job_table, pathid)
    }
}

impl<'a> JobReadOperations for WritableOpenJob<'a> {
    fn get_at_pathid(&self, pathid: PathId) -> Result<Option<JobTableEntry>, StorageError> {
        get_at_pathid(&self.job_table, pathid)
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
        tree: &impl TreeReadOperations,
        cache: &impl CacheReadOperations,
        blobs: &impl BlobReadOperations,
        marks: &impl super::mark::MarkReadOperations,
        pathid: PathId,
    ) -> Result<bool, StorageError> {
        let job = engine::build_job(tree, cache, blobs, marks, pathid)?;
        let current = match self.job_table.get(pathid)? {
            None => None,
            Some(guard) => Some(guard.value().parse()?.job),
        };
        if job == current {
            return Ok(false);
        }

        match job {
            Some(job) => {
                log::trace!(
                    "[{}] Job {} for {pathid}: {job:?}",
                    self.tag,
                    if current.is_some() {
                        "modified"
                    } else {
                        "added"
                    }
                );
                self.job_table
                    .insert(pathid, Holder::with_content(JobTableEntry::new(job))?)?;
            }
            None => {
                log::trace!("[{}] Job cancelled for {pathid}: {job:?}", self.tag,);

                self.job_table.remove(pathid)?;
            }
        }

        Ok(true)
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

#[cfg(test)]
mod tests {
    use crate::Job;
    use crate::Mark;
    use crate::arena::db::{ArenaDatabase, ArenaWriteTransaction};
    use crate::arena::types::StorageJob;
    use assert_fs::TempDir;
    use realize_types::{Arena, Hash, Path, Peer, UnixTime};
    use std::sync::Arc;

    use super::*;

    const VERSION_1: Hash = Hash([1u8; 32]);

    const VERSION_2: Hash = Hash([2u8; 32]);

    fn some_peer() -> Peer {
        Peer::from("remote")
    }

    fn some_time() -> UnixTime {
        UnixTime::from_secs(1234567890)
    }

    struct Fixture {
        db: Arc<ArenaDatabase>,
        _tempdir: TempDir,
        path: Path,
    }

    impl Fixture {
        fn setup() -> anyhow::Result<Self> {
            let _ = env_logger::try_init();
            let arena = Arena::from("myarena");
            let tempdir = TempDir::new()?;
            let db = ArenaDatabase::for_testing(arena, tempdir.path())?;
            let path = Path::parse("myfile")?;

            Ok(Self {
                db,
                path,
                _tempdir: tempdir,
            })
        }

        /// Create a file and mark it for download.
        fn create_file(&self, txn: &ArenaWriteTransaction) -> anyhow::Result<PathId> {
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
                self.path.clone(),
                some_time(),
                10,
                VERSION_1,
            )?;
            marks.set(&mut tree, &mut dirty, &self.path, Mark::Keep)?;

            Ok(tree.resolve(&self.path)?.unwrap())
        }

        /// Increase file version.
        fn update_file(&self, txn: &ArenaWriteTransaction) -> anyhow::Result<PathId> {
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
                &self.path,
                some_time(),
                10,
                &VERSION_2,
                &VERSION_1,
            )?;
            marks.set(&mut tree, &mut dirty, &self.path, Mark::Keep)?;

            Ok(tree.resolve(&self.path)?.unwrap())
        }

        /// Delete the file created by `create_file`.
        fn delete_file(&self, txn: &ArenaWriteTransaction) -> anyhow::Result<()> {
            let mut tree = txn.write_tree()?;
            let mut blobs = txn.write_blobs()?;
            let mut dirty = txn.write_dirty()?;
            let mut cache = txn.write_cache()?;
            cache.notify_dropped_or_removed(
                &mut tree,
                &mut blobs,
                &mut dirty,
                some_peer(),
                self.path.clone(),
                &VERSION_1,
                false,
            )?;

            Ok(())
        }

        /// Call `jobs.setup` on the file created by `create_file`.
        fn call_setup(&self, txn: &ArenaWriteTransaction) -> anyhow::Result<bool> {
            let marks = txn.read_marks()?;
            let tree = txn.read_tree()?;
            let cache = txn.read_cache()?;
            let blobs = txn.read_blobs()?;
            let mut jobs = txn.write_jobs()?;

            let pathid = tree.resolve(&self.path)?.unwrap();

            let changed = jobs.setup(&tree, &cache, &blobs, &marks, pathid)?;

            Ok(changed)
        }
    }

    #[test]
    fn setup_creates_job() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;

        let txn = fixture.db.begin_write()?;
        let pathid = fixture.create_file(&txn)?;
        assert_eq!(true, fixture.call_setup(&txn)?);

        let jobs = txn.read_jobs()?;
        assert_eq!(
            jobs.get_at_pathid(pathid)?,
            Some(JobTableEntry::new(StorageJob::External(Job::Download(
                fixture.path.clone(),
                VERSION_1
            ))))
        );

        Ok(())
    }

    #[test]
    fn setup_when_nothing_changed() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;

        let txn = fixture.db.begin_write()?;
        fixture.create_file(&txn)?;
        assert_eq!(true, fixture.call_setup(&txn)?);

        // No changes since the last call to setup, so setup should
        // return false.
        assert_eq!(false, fixture.call_setup(&txn)?);
        assert_eq!(false, fixture.call_setup(&txn)?);

        Ok(())
    }

    #[test]
    fn setup_deletes_job() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;

        let pathid;
        let txn = fixture.db.begin_write()?;
        {
            pathid = fixture.create_file(&txn)?;
            fixture.call_setup(&txn)?;
        }
        txn.commit()?;

        let txn = fixture.db.begin_write()?;
        fixture.delete_file(&txn)?;

        // The file has been deleted, so the job should be deleted as well.
        assert_eq!(true, fixture.call_setup(&txn)?);
        let jobs = txn.read_jobs()?;
        assert_eq!(jobs.get_at_pathid(pathid)?, None);

        Ok(())
    }

    #[test]
    fn setup_updates_job() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;

        let pathid;
        let txn = fixture.db.begin_write()?;
        {
            pathid = fixture.create_file(&txn)?;
            fixture.call_setup(&txn)?;
        }
        txn.commit()?;

        let txn = fixture.db.begin_write()?;
        fixture.update_file(&txn)?;

        // The file has been deleted, so the job should be deleted as well.
        assert_eq!(true, fixture.call_setup(&txn)?);
        let jobs = txn.read_jobs()?;
        assert_eq!(
            jobs.get_at_pathid(pathid)?,
            Some(JobTableEntry::new(StorageJob::External(Job::Download(
                fixture.path.clone(),
                VERSION_2 // new version
            ))))
        );

        Ok(())
    }

    #[tokio::test]
    async fn implicit_setup() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;

        let mut rx = fixture.db.dirty().subscribe();

        // A job is created automatically at the end of the
        // transaction and reported.
        let txn = fixture.db.begin_write()?;
        let pathid = { fixture.create_file(&txn)? };
        txn.commit()?;

        let txn = fixture.db.begin_read()?;
        let jobs = txn.read_jobs()?;
        assert_eq!(
            jobs.get_at_pathid(pathid)?,
            Some(JobTableEntry::new(StorageJob::External(Job::Download(
                fixture.path.clone(),
                VERSION_1
            ))))
        );

        assert_eq!(pathid, rx.recv().await.unwrap());

        Ok(())
    }
}
