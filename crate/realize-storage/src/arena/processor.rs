use super::db::ArenaDatabase;
use super::engine::Engine;
use super::types::{LruQueueId, StorageJob};
use crate::arena::blob::{BlobExt, BlobReadOperations};
use crate::arena::cache::CacheReadOperations;
use crate::arena::tree::TreeExt;
use crate::arena::types::BlobId;
use crate::types::PathId;
use crate::{JobId, JobStatus, StorageError, Version};
use realize_types::Hash;
use std::fs::File;
use std::path::PathBuf;
use std::sync::Arc;
use tokio_stream::StreamExt;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

pub(crate) struct StorageJobProcessor {
    db: Arc<ArenaDatabase>,
    engine: Arc<Engine>,
    tasks: TaskTracker,
}

impl StorageJobProcessor {
    pub(crate) fn new(
        db: Arc<ArenaDatabase>,
        engine: Arc<Engine>,
        tasks: TaskTracker,
    ) -> Arc<Self> {
        Arc::new(Self { db, engine, tasks })
    }

    pub(crate) async fn process_jobs(self: &Arc<Self>, shutdown: CancellationToken) {
        let mut stream = self.engine.job_stream();
        let tag = self.db.tag();
        while let Some((job_id, job)) = tokio::select!(
            _ = shutdown.cancelled() => {
                log::debug!("[{tag}] Job processor shutdown");
                return
            }
            ret = stream.next() => ret
        ) {
            if let Err(err) = self.process_and_report(job_id, job).await {
                log::debug!("[{tag}] Job #{job_id} Failed to report result: {err}",)
            }
        }
    }

    async fn process_and_report(
        self: &Arc<Self>,
        job_id: JobId,
        job: StorageJob,
    ) -> anyhow::Result<()> {
        let this = Arc::clone(self);
        self.tasks
            .spawn(async move {
                if !matches!(job, StorageJob::External(_)) {
                    log::info!("[{}] Job #{job_id} Starting {job:?}", this.db.tag());
                }
                if let Some(status) = process_job(&this.db, job).await {
                    this.engine
                        .job_finished(job_id, status.map_err(|e| e.into()))
                        .await?;
                }
                Ok::<(), anyhow::Error>(())
            })
            .await??;

        Ok(())
    }
}

pub(crate) async fn process_job(
    db: &Arc<ArenaDatabase>,
    job: StorageJob,
) -> Option<Result<JobStatus, StorageError>> {
    match job {
        StorageJob::External(_) => None,
        StorageJob::Unrealize {
            pathid,
            indexed_hash: hash,
        } => Some(unrealize(db, pathid, hash).await),
        StorageJob::Realize { pathid, hash } => Some(realize(db, pathid, hash).await),
        StorageJob::ProtectBlob(pathid) => Some(set_protected(db, pathid, true).await),
        StorageJob::UnprotectBlob(pathid) => Some(set_protected(db, pathid, false).await),
    }
}

async fn set_protected(
    db: &Arc<ArenaDatabase>,
    pathid: PathId,
    protected: bool,
) -> Result<JobStatus, StorageError> {
    db.write_with(move |txn| {
        {
            let tree = txn.read_tree()?;
            let mut blobs = txn.write_blobs()?;
            let mut dirty = txn.write_dirty()?;
            blobs.move_to_queue(
                &tree,
                &mut dirty,
                pathid,
                if protected {
                    LruQueueId::Protected
                } else {
                    LruQueueId::Cached
                },
            )?;
        }
        txn.commit()?;
        Ok(JobStatus::Done)
    })
    .await
}

/// Move a file from the filesystem to the cache.
///
/// Gives up and returns [JobStatus::Abandoned] if the current
/// versions in the cache or the current version in the index
/// don't match `hash`.
async fn unrealize(
    db: &Arc<ArenaDatabase>,
    pathid: PathId,
    hash: Hash,
) -> Result<JobStatus, StorageError> {
    let _guard = db.cache().inhibit_watcher();
    enum Ret {
        Abandon(&'static str),
        Continue(PathBuf, PathBuf),
    }
    let ret = db
        .write_with({
            let hash = hash.clone();

            move |txn| -> Result<Ret, StorageError> {
                let realpath: PathBuf;
                let cachepath: PathBuf;
                {
                    let mut tree = txn.write_tree()?;
                    let mut cache = txn.write_cache()?;
                    let indexed = match cache.index_entry_at_pathid(pathid)? {
                        Some(v) => v,
                        None => return Ok(Ret::Abandon("not_indexed")),
                    };
                    if indexed.hash != hash {
                        return Ok(Ret::Abandon("indexed_hash_mismatch"));
                    }
                    let mut blobs = txn.write_blobs()?;
                    let mut history = txn.write_history()?;
                    let mut dirty = txn.write_dirty()?;
                    let marks = txn.read_marks()?;
                    match cache.unrealize(
                        &mut tree,
                        &mut blobs,
                        &mut history,
                        &mut dirty,
                        &marks,
                        pathid,
                    ) {
                        Ok((s, d)) => {
                            realpath = s;
                            cachepath = d;
                        }
                        Err(StorageError::DatabaseOutdated(_)) => {
                            return Ok(Ret::Abandon("file_version_mismatch"));
                        }
                        Err(StorageError::NoPeers) => {
                            return Ok(Ret::Abandon("not_in_cache"));
                        }
                        Err(err) => return Err(err),
                    }
                }
                txn.commit()?;

                Ok(Ret::Continue(realpath, cachepath))
            }
        })
        .await?;
    let (realpath, cachepath) = match ret {
        Ret::Abandon(cause) => {
            return Ok(JobStatus::Abandoned(cause));
        }
        Ret::Continue(s, d) => (s, d),
    };

    let tag = db.tag();

    // Database changes are ready. Make the fs change.
    //
    // This is done *after* updating the database because if the
    // file is moved/deleted and the database is not updated it
    // would look like the user deleted the file, which then might
    // be propagated to other peers.
    //
    // We open a new write transaction to prevent other parts of
    // the code from running - especially cache eviction. The
    // check for existence is there to make sure the blob was not
    // already evicted.
    db.write_with(move |txn| -> Result<(), StorageError> {
        let blobs = txn.read_blobs()?;
        if blobs
            .get_with_blobid(BlobId::from_pathid(pathid))?
            .is_some_and(|b| b.version.matches_hash(&hash))
        {
            log::debug!("[{tag}] Rename {realpath:?} to {cachepath:?}");
            std::fs::rename(&realpath, cachepath)?;
        } else {
            log::debug!(
                "[{tag}] Drop {realpath:?} instead of unrealize (blob was evicted from cache)"
            );
            std::fs::remove_file(&realpath)?;
        }
        log::info!("[{tag}] Unrealized pathid {pathid} {hash} from {realpath:?}",);

        Ok(())
    })
    .await?;

    Ok(JobStatus::Done)
}

/// Move a file from the cache to the filesystem.
///
/// The file must have been fully downloaded and verified or the
/// move will fail.
///
/// Give up and return false if the current versions in the cache
/// don't match `cache_hash` and `index_hash`.
///
/// A `index_hash` value of `None` means that the file must not
/// exit. If it exists, realize gives up and returns false.
async fn realize(
    db: &Arc<ArenaDatabase>,
    pathid: PathId,
    hash: Hash,
) -> Result<JobStatus, StorageError> {
    let tag = db.tag();
    let _guard = db.cache().inhibit_watcher();
    let status = db
        .write_with(move |txn| -> Result<JobStatus, StorageError> {
            let source: PathBuf;
            let dest: PathBuf;
            {
                let mut tree = txn.write_tree()?;
                let mut cache = txn.write_cache()?;
                let entry = match cache.file_at_pathid(pathid)? {
                    Some(e) => e,
                    None => {
                        return Ok(JobStatus::Abandoned("cache_entry"));
                    }
                };
                if !entry.version.matches_hash(&hash) {
                    return Ok(JobStatus::Abandoned("cache_version"));
                }
                if entry.is_local() {
                    return Ok(JobStatus::Abandoned("already_realized"));
                }

                let mut blobs = txn.write_blobs()?;
                let blobinfo = match blobs.get(&tree, pathid)? {
                    Some(b) => b,
                    None => return Ok(JobStatus::Abandoned("no_blob")),
                };
                if !blobinfo.version.matches_hash(&hash) {
                    return Ok(JobStatus::Abandoned("blob_version"));
                }
                if !blobinfo.verified {
                    return Ok(JobStatus::Abandoned("not_verified"));
                }
                let mut history = txn.write_history()?;
                let mut dirty = txn.write_dirty()?;
                (source, dest) = cache.realize(
                    &mut tree,
                    &mut blobs,
                    &mut dirty,
                    blobinfo.blobid,
                    Version::Indexed(hash.clone()),
                )?;
                // TODO: should it be report_available?
                history.report_added(&tree.backtrack(pathid)?, None)?;

                if dest.exists() {
                    return Ok(JobStatus::Abandoned("file_exists"));
                }

                // Set mtime on source (best effort)
                let f = File::open(&source)?;
                let _ = f.set_modified(entry.mtime.as_system_time());
            }
            if let Some(parent) = dest.parent() {
                std::fs::create_dir_all(parent)?;
            }
            std::fs::rename(&source, &dest)?;
            let ret = txn.commit();
            if !ret.is_ok() {
                // Commit didn't work; try to revert the file change
                std::fs::rename(&dest, &source)?;
            }
            ret?;
            log::info!("[{tag}] Realized pathid {pathid} {hash} as {dest:?}");

            Ok(JobStatus::Done)
        })
        .await?;

    Ok(status)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::arena::fs::ArenaFilesystem;
    use crate::arena::index;
    use crate::arena::tree::TreeExt;
    use crate::arena::types::IndexedFile;
    use crate::utils::hash;
    use crate::{Blob, CacheStatus, Job, Mark, Notification};
    use assert_fs::TempDir;
    use assert_fs::fixture::ChildPath;
    use assert_fs::prelude::*;
    use realize_types::{Arena, Path, Peer, UnixTime};
    use tokio::io::AsyncReadExt;

    fn test_time() -> UnixTime {
        UnixTime::from_secs(1234567890)
    }

    struct Fixture {
        arena: Arena,
        db: Arc<ArenaDatabase>,
        cache: Arc<ArenaFilesystem>,
        root: ChildPath,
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
            let cache = ArenaFilesystem::new(Arc::clone(&db));

            let fixture = Self {
                arena,
                db,
                cache,
                root,
                _tempdir: tempdir,
            };
            Ok(fixture)
        }

        /// Create a test file in the filesystem and wait for it to be
        /// added to the index.
        async fn create_indexed_file(&self, path_str: &str, content: &str) -> anyhow::Result<Hash> {
            let child = self.root.child(path_str);
            child.write_str(content)?;

            let path = Path::parse(path_str)?;
            let m = child.path().metadata()?;
            let hash = hash::digest(content);
            index::add_file(&self.db, &path, m.len(), UnixTime::mtime(&m), hash.clone())?;

            Ok(hash)
        }

        fn add_to_cache(&self, path_str: &str, hash: &Hash, size: u64) -> anyhow::Result<()> {
            crate::arena::update::apply(
                &self.db,
                Peer::from("peer"),
                Notification::Add {
                    arena: self.arena,
                    index: 1,
                    path: Path::parse(path_str)?,
                    mtime: test_time(),
                    size,
                    hash: hash.clone(),
                },
            )?;

            Ok(())
        }

        fn set_mark(&self, path: &Path, mark: Mark) -> Result<(), StorageError> {
            let txn = self.db.begin_write()?;
            {
                let mut tree = txn.write_tree()?;
                let mut dirty = txn.write_dirty()?;
                txn.write_marks()?.set(&mut tree, &mut dirty, path, mark)?;
            }
            txn.commit()?;

            Ok(())
        }

        /// Check if a file exists in the filesystem
        fn file_exists(&self, path: &str) -> bool {
            self.root.join(path).exists()
        }

        fn find_in_index(&self, path_str: &str) -> Result<Option<IndexedFile>, StorageError> {
            index::indexed_file(&self.db, &Path::parse(path_str)?)
        }

        async fn open_blob(&self, path_str: &str) -> anyhow::Result<Blob> {
            Ok(self
                .cache
                .file_content(Path::parse(path_str)?)
                .await?
                .blob()
                .unwrap())
        }

        async fn read_blob_content(&self, path_str: &str) -> anyhow::Result<String> {
            let mut blob = self.open_blob(path_str).await?;
            let mut buf = String::new();
            blob.read_to_string(&mut buf).await?;

            Ok(buf)
        }

        fn pathid(&self, path: &Path) -> anyhow::Result<PathId> {
            let txn = self.db.begin_read()?;

            Ok(txn.read_tree()?.expect(path)?)
        }

        async fn process_job(&self, job: StorageJob) -> anyhow::Result<Option<JobStatus>> {
            let tag = self.db.tag();
            log::debug!("[{tag}] process_job({job:?})");
            let status = process_job(&self.db, job).await.transpose()?;
            log::debug!("[{tag}] -> {status:?}");
            Ok(status)
        }

        async fn unrealize(&self, path: Path, hash: Hash) -> anyhow::Result<JobStatus> {
            let pathid = self.pathid(&path)?;
            Ok(self
                .process_job(StorageJob::Unrealize {
                    pathid,
                    indexed_hash: hash,
                })
                .await?
                .unwrap())
        }

        async fn realize(&self, path: Path, hash: Hash) -> anyhow::Result<JobStatus> {
            let pathid = self.pathid(&path)?;
            Ok(self
                .process_job(StorageJob::Realize { pathid, hash })
                .await?
                .unwrap())
        }
    }

    #[tokio::test]
    async fn unrealize_success() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let hash = fixture
            .create_indexed_file("dir/test.txt", "foobar")
            .await?;
        fixture.add_to_cache("dir/test.txt", &hash, 6)?;
        let path = Path::parse("dir/test.txt")?;
        assert_eq!(JobStatus::Done, fixture.unrealize(path, hash).await?);
        assert!(fixture.find_in_index("dir/test.txt")?.is_none());
        assert!(!fixture.file_exists("dir/test.txt"));
        assert_eq!("foobar", fixture.read_blob_content("dir/test.txt").await?);

        Ok(())
    }

    #[tokio::test]
    async fn unrealize_not_in_cache() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;

        let hash = fixture.create_indexed_file("test.txt", "foobar").await?;

        let path = Path::parse("test.txt")?;
        assert!(matches!(
            fixture.unrealize(path, hash).await?,
            JobStatus::Abandoned(_)
        ));

        Ok(())
    }

    #[tokio::test]
    async fn unrealize_empty_file() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;

        let hash = fixture.create_indexed_file("test.txt", "").await?;
        fixture.add_to_cache("test.txt", &hash, 0)?;

        let path = Path::parse("test.txt")?;
        assert_eq!(JobStatus::Done, fixture.unrealize(path, hash).await?);

        assert!(fixture.find_in_index("test.txt")?.is_none());
        assert!(!fixture.file_exists("test.txt"));
        assert_eq!("", fixture.read_blob_content("test.txt").await?);

        Ok(())
    }

    #[tokio::test]
    async fn realize_new_file() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let path = Path::parse("dir/test.txt")?;
        fixture.set_mark(&path, Mark::Own)?;

        let hash = hash::digest("test");
        fixture.add_to_cache("dir/test.txt", &hash, 4)?;
        let pathid = fixture.pathid(&path)?;
        {
            let mut blob = fixture.cache.file_content(pathid).await?.blob().unwrap();
            blob.update(0, b"test").await?;
            assert!(blob.verify().await?);
        }

        assert_eq!(
            JobStatus::Done,
            fixture.realize(path.clone(), hash.clone()).await?
        );

        let realpath = path.within(&fixture.root);
        assert_eq!("test".to_string(), std::fs::read_to_string(&realpath)?);
        assert_eq!(test_time(), UnixTime::mtime(&realpath.metadata()?));

        let txn = fixture.db.begin_read()?;
        let cache = txn.read_cache()?;
        let tree = txn.read_tree()?;
        let blobs = txn.read_blobs()?;
        assert_eq!(CacheStatus::Missing, blobs.cache_status(&tree, pathid)?);
        let indexed = cache
            .index_entry_at_pathid(pathid)?
            .expect("must have been indexed");
        assert_eq!(hash, indexed.hash);
        assert_eq!(test_time(), indexed.mtime);

        Ok(())
    }

    #[tokio::test]
    async fn realize_skip_wrong_version() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let path = Path::parse("test.txt")?;
        fixture.set_mark(&path, Mark::Own)?;

        let hash = hash::digest("test");
        fixture.add_to_cache("test.txt", &hash, 4)?;
        let pathid = fixture.pathid(&path)?;
        {
            let mut blob = fixture.cache.file_content(pathid).await?.blob().unwrap();
            blob.update(0, b"test").await?;
            assert!(blob.verify().await?);
        }

        assert!(matches!(
            fixture
                .realize(path.clone(), hash::digest("something else"))
                .await?,
            JobStatus::Abandoned(_)
        ));

        Ok(())
    }

    #[tokio::test]
    async fn realize_skip_not_verified() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let path = Path::parse("test.txt")?;
        fixture.set_mark(&path, Mark::Own)?;

        let hash = hash::digest("test");
        fixture.add_to_cache("test.txt", &hash, 4)?;
        let pathid = fixture.pathid(&path)?;
        {
            let mut blob = fixture.cache.file_content(pathid).await?.blob().unwrap();
            blob.update(0, b"test").await?;
            blob.update_db().await?; // complete, but not verified
        }

        assert!(matches!(
            fixture
                .realize(path.clone(), hash::digest("something else"))
                .await?,
            JobStatus::Abandoned(_)
        ));

        Ok(())
    }

    #[tokio::test]
    async fn process_job_ignores_external() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let path = Path::parse("test.txt")?;
        let hash = hash::digest("test");

        assert_eq!(
            None,
            fixture
                .process_job(StorageJob::External(Job::Download(path, hash)))
                .await?
        );

        Ok(())
    }

    #[tokio::test]
    async fn process_job_protect_and_unprotect_blob() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let path = Path::parse("test.txt")?;
        let hash = hash::digest("test");
        fixture.add_to_cache("test.txt", &hash, 4)?;
        let pathid = fixture.pathid(&path)?;
        {
            let mut blob = fixture.cache.file_content(pathid).await?.blob().unwrap();
            blob.update(0, b"test").await?;
            blob.update_db().await?;
        }

        assert_eq!(
            Some(JobStatus::Done),
            fixture.process_job(StorageJob::ProtectBlob(pathid)).await?
        );
        {
            let txn = fixture.db.begin_read()?;
            let tree = txn.read_tree()?;
            let blobs = txn.read_blobs()?;
            assert_eq!(
                LruQueueId::Protected,
                blobs.get(&tree, pathid)?.unwrap().queue
            );
        }

        assert_eq!(
            Some(JobStatus::Done),
            fixture
                .process_job(StorageJob::UnprotectBlob(pathid))
                .await?
        );
        {
            let txn = fixture.db.begin_read()?;
            let tree = txn.read_tree()?;
            let blobs = txn.read_blobs()?;
            assert_eq!(LruQueueId::Cached, blobs.get(&tree, pathid)?.unwrap().queue);
        }

        Ok(())
    }
}
