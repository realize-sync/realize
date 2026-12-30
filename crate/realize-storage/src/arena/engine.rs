use super::blob::BlobExt;
use super::cache::CacheReadOperations;
use super::mark::MarkExt;
use super::tree::TreeExt;
use super::types::{CacheStatus, Job, LruQueueId, StorageJob};
use crate::arena::blob::BlobReadOperations;
use crate::arena::mark::MarkReadOperations;
use crate::arena::tree::TreeReadOperations;
use crate::types::PathId;
use crate::{Mark, StorageError};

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

// #[cfg(test)]
// mod tests {
//     use super::*;
//     use crate::Blob;
//     use crate::Notification;
//     use crate::arena::fs::ArenaFilesystem;
//     use crate::arena::index;
//     use crate::arena::mark;
//     use crate::arena::tree::TreeLoc;
//     use crate::arena::types::LruQueueId;
//     use crate::utils::hash;
//     use assert_fs::TempDir;
//     use futures::StreamExt as _;
//     use realize_types::{Arena, Hash, Path, Peer, UnixTime};
//     use std::sync::Arc;
//     use std::time::Duration;
//     use tokio::time;

//     fn test_hash() -> Hash {
//         Hash([1; 32])
//     }

//     /// Fixture for testing Engine.
//     struct EngineFixture {
//         arena: Arena,
//         db: Arc<ArenaDatabase>,
//         acache: Arc<ArenaFilesystem>,
//         engine: Arc<Engine>,
//         datadir: std::path::PathBuf,
//         _tempdir: TempDir,
//     }
//     impl EngineFixture {
//         async fn setup() -> anyhow::Result<EngineFixture> {
//             let _ = env_logger::try_init();

//             let tempdir = TempDir::new()?;
//             let arena = Arena::from("myarena");
//             let datadir = tempdir.path().join("data");
//             let db = ArenaDatabase::for_testing(arena, &datadir)?;
//             let acache = ArenaFilesystem::new(Arc::clone(&db));
//             let engine = Engine::new(Arc::clone(&db), |attempt| {
//                 if attempt < 3 {
//                     Some(Duration::from_secs(attempt as u64 * 10))
//                 } else {
//                     None
//                 }
//             });

//             Ok(Self {
//                 arena,
//                 db,
//                 acache,
//                 engine,
//                 datadir,
//                 _tempdir: tempdir,
//             })
//         }

//         /// Add a file to the cache for testing
//         fn add_file_to_cache<T>(&self, path: T) -> anyhow::Result<()>
//         where
//             T: AsRef<Path>,
//         {
//             self.add_file_to_cache_with_version(path, test_hash())
//         }

//         fn add_file_to_cache_with_version<T>(&self, path: T, hash: Hash) -> anyhow::Result<()>
//         where
//             T: AsRef<Path>,
//         {
//             let path = path.as_ref();
//             self.update_cache(Notification::Add {
//                 arena: self.arena,
//                 index: 1,
//                 path: path.clone(),
//                 mtime: UnixTime::from_secs(1234567890),
//                 size: 4,
//                 hash,
//             })
//         }

//         fn remove_file_from_cache<T>(&self, path: T) -> anyhow::Result<()>
//         where
//             T: AsRef<Path>,
//         {
//             let path = path.as_ref();
//             self.update_cache(Notification::Remove {
//                 arena: self.arena,
//                 index: 1,
//                 path: path.clone(),
//                 old_hash: test_hash(),
//             })
//         }

//         fn setup_file(&self, path: &Path, content: &str) -> anyhow::Result<(u64, UnixTime, Hash)> {
//             use crate::utils::hash;
//             let realpath = self.datadir.join(path.as_str());
//             if let Some(parent) = realpath.parent() {
//                 std::fs::create_dir_all(parent)?;
//             }
//             std::fs::write(&realpath, content)?;
//             let size = content.len() as u64;
//             let mtime = UnixTime::mtime(&realpath.metadata()?);
//             let hash = hash::digest(content);
//             Ok((size, mtime, hash))
//         }

//         fn add_file_to_index_with_version<T>(
//             &self,
//             path: T,
//             expected_hash: Hash,
//         ) -> anyhow::Result<()>
//         where
//             T: AsRef<Path>,
//         {
//             let path = path.as_ref();
//             // Create a file that matches the expected hash
//             let content = "test"; // Simple content for testing
//             let (size, mtime, actual_hash) = self.setup_file(path, content)?;

//             // If the provided hash matches our content, use it, otherwise create different content
//             let (final_size, final_mtime, _final_hash) = if actual_hash == expected_hash {
//                 (size, mtime, actual_hash)
//             } else {
//                 // Create content that should give us a different hash, but still create a valid file
//                 let alt_content = format!("test content for hash {:?}", expected_hash);
//                 self.setup_file(path, &alt_content)?
//             };

//             Ok(index::add_file(
//                 &self.db,
//                 path,
//                 final_size,
//                 final_mtime,
//                 expected_hash, // Use the expected hash from test
//             )?)
//         }

//         fn update_cache(&self, notification: Notification) -> anyhow::Result<()> {
//             let test_peer = Peer::from("other");
//             crate::arena::update::apply(&self.db, test_peer, notification)?;
//             Ok(())
//         }

//         fn lowest_counter(&self) -> anyhow::Result<Option<u64>> {
//             let txn = self.db.begin_read()?;
//             let dirty = txn.read_dirty()?;
//             Ok(dirty.next_dirty(0)?.map(|(_, c)| c))
//         }

//         fn mark_dirty<'b, L: Into<TreeLoc<'b>>>(&self, loc: L) -> anyhow::Result<()> {
//             let txn = self.db.begin_write()?;
//             {
//                 let mut dirty = txn.write_dirty()?;
//                 let tree = txn.read_tree()?;
//                 dirty.mark_dirty(tree.expect(loc)?, "test")?;
//             }
//             txn.commit()?;
//             Ok(())
//         }

//         fn pathid(&self, path: &Path) -> anyhow::Result<PathId> {
//             let txn = self.db.begin_read()?;

//             Ok(txn.read_tree()?.expect(path)?)
//         }
//     }

//     async fn next_with_timeout<T>(stream: &mut ReceiverStream<T>) -> anyhow::Result<Option<T>> {
//         let job = time::timeout(Duration::from_secs(3), stream.next()).await?;

//         Ok(job)
//     }

//     #[tokio::test]
//     async fn job_stream_new_file_to_keep() -> anyhow::Result<()> {
//         let fixture = EngineFixture::setup().await?;
//         let barfile = Path::parse("foo/bar.txt")?;
//         let mut job_stream = fixture.engine.job_stream();
//         mark::set_arena_mark(&fixture.db, Mark::Keep)?;
//         fixture.add_file_to_cache(&barfile)?;

//         let job = next_with_timeout(&mut job_stream).await?;
//         assert_eq!(
//             Some((
//                 JobId(1),
//                 StorageJob::External(Job::Download(barfile, test_hash()))
//             )),
//             job
//         );

//         Ok(())
//     }

//     #[tokio::test]
//     async fn multiple_job_streams() -> anyhow::Result<()> {
//         let fixture = EngineFixture::setup().await?;
//         let barfile = Path::parse("foo/bar.txt")?;

//         mark::set_arena_mark(&fixture.db, Mark::Keep)?;
//         let mut job_stream = fixture.engine.job_stream();
//         fixture.add_file_to_cache(&barfile)?;
//         let mut job_stream2 = fixture.engine.job_stream();

//         let goal_job = Some((
//             JobId(1),
//             StorageJob::External(Job::Download(barfile, test_hash())),
//         ));
//         assert_eq!(goal_job, next_with_timeout(&mut job_stream).await?);
//         assert_eq!(goal_job, next_with_timeout(&mut job_stream2).await?);

//         let mut job_stream3 = fixture.engine.job_stream();
//         assert_eq!(goal_job, next_with_timeout(&mut job_stream3).await?);

//         Ok(())
//     }

//     #[tokio::test]
//     async fn job_stream_new_file_set_to_keep_afterwards() -> anyhow::Result<()> {
//         let fixture = EngineFixture::setup().await?;
//         let foodir = Path::parse("foo")?;
//         let barfile = Path::parse("foo/bar.txt")?;
//         let mut job_stream = fixture.engine.job_stream();
//         mark::set(&fixture.db, &foodir, Mark::Keep)?;
//         fixture.add_file_to_cache(&barfile)?;

//         let job = next_with_timeout(&mut job_stream).await?;
//         // Counter is 2, because the job was created after the 2nd
//         // change only.
//         assert_eq!(
//             Some((
//                 JobId(2),
//                 StorageJob::External(Job::Download(barfile, test_hash()))
//             )),
//             job
//         );

//         // The entries before the job that have been deleted.
//         assert_eq!(Some(2), fixture.lowest_counter()?);

//         Ok(())
//     }

//     #[tokio::test]
//     async fn job_stream_file_to_keep_partially_downloaded() -> anyhow::Result<()> {
//         let fixture = EngineFixture::setup().await?;
//         let barfile = Path::parse("foo/bar.txt")?;

//         mark::set_arena_mark(&fixture.db, Mark::Keep)?;
//         fixture.add_file_to_cache(&barfile)?;
//         {
//             let mut blob = fixture.acache.file_content(&barfile).await?.blob().unwrap();
//             blob.update(0, b"te").await?;
//             blob.update_db().await?;
//         }

//         // The stream is created after downloading to be sure it sees
//         // the download.
//         let mut job_stream = fixture.engine.job_stream();

//         let job = next_with_timeout(&mut job_stream).await?;
//         assert_eq!(
//             Some((
//                 JobId(1),
//                 StorageJob::External(Job::Download(barfile, test_hash()))
//             )),
//             job
//         );

//         Ok(())
//     }

//     #[tokio::test]
//     async fn job_stream_file_to_keep_fully_downloaded() -> anyhow::Result<()> {
//         let fixture = EngineFixture::setup().await?;
//         let barfile = Path::parse("foo/bar.txt")?;

//         mark::set_arena_mark(&fixture.db, Mark::Keep)?;
//         fixture.add_file_to_cache(&barfile)?;
//         {
//             let mut blob = fixture.acache.file_content(&barfile).await?.blob().unwrap();
//             blob.update(0, b"test").await?;
//             blob.update_db().await?;
//         }

//         // The stream is created after downloading to be sure it sees
//         // the download.
//         let mut job_stream = fixture.engine.job_stream();

//         let job = next_with_timeout(&mut job_stream).await?;
//         assert_eq!(
//             Some((
//                 JobId(1),
//                 StorageJob::External(Job::Download(barfile, test_hash()))
//             )),
//             job
//         );

//         Ok(())
//     }

//     #[tokio::test]
//     async fn job_stream_file_to_keep_verified() -> anyhow::Result<()> {
//         let fixture = EngineFixture::setup().await?;
//         let barfile = Path::parse("foo/bar.txt")?;
//         let otherfile = Path::parse("foo/other.txt")?;

//         mark::set_arena_mark(&fixture.db, Mark::Keep)?;
//         fixture.add_file_to_cache_with_version(&barfile, hash::digest("test"))?;
//         {
//             let mut blob = fixture.acache.file_content(&barfile).await?.blob().unwrap();
//             blob.update(0, b"test").await?;
//             assert!(blob.verify().await?);
//         }

//         // The stream is created after downloading to be sure it sees
//         // the download.
//         let mut job_stream = fixture.engine.job_stream();

//         // Add something else for the stream to return, or it'll just
//         // hang forever.
//         fixture.add_file_to_cache(&otherfile)?;

//         let (job_id, job) = next_with_timeout(&mut job_stream).await?.unwrap();
//         // barfile has been skipped, because it is fully downloaded
//         assert_eq!(
//             job,
//             StorageJob::External(Job::Download(otherfile, test_hash()))
//         );

//         // The entries before the job that have been deleted.
//         assert_eq!(Some(job_id.as_u64()), fixture.lowest_counter()?);

//         Ok(())
//     }

//     #[tokio::test]
//     async fn job_stream_file_to_keep_already_removed() -> anyhow::Result<()> {
//         let fixture = EngineFixture::setup().await?;
//         let barfile = Path::parse("foo/bar.txt")?;
//         let otherfile = Path::parse("foo/other.txt")?;

//         mark::set_arena_mark(&fixture.db, Mark::Keep)?;
//         fixture.add_file_to_cache(&barfile)?;
//         fixture.remove_file_from_cache(&barfile)?;

//         // Add something else for the stream to return, or it'll just
//         // hang forever.
//         fixture.add_file_to_cache(&otherfile)?;

//         // The stream is created after the deletion to avoid race conditions.
//         let mut job_stream = fixture.engine.job_stream();

//         let job = next_with_timeout(&mut job_stream).await?.unwrap();
//         // 1 and 2 have been skipped; as they correspond to barfile
//         // creation and deletion.
//         assert_eq!(
//             (
//                 JobId(3),
//                 StorageJob::External(Job::Download(otherfile, test_hash()))
//             ),
//             job
//         );

//         // The entries before the job that have been deleted.
//         assert_eq!(Some(3), fixture.lowest_counter()?);

//         Ok(())
//     }

//     #[tokio::test]
//     async fn download_then_realize() -> anyhow::Result<()> {
//         let fixture = EngineFixture::setup().await?;
//         let foobar = Path::parse("foo/bar")?;

//         mark::set_arena_mark(&fixture.db, Mark::Own)?;
//         let hash = hash::digest("test");
//         fixture.add_file_to_cache_with_version(&foobar, hash.clone())?;

//         let mut job_stream = fixture.engine.job_stream();

//         let (job_id, job) = next_with_timeout(&mut job_stream).await?.unwrap();
//         assert_eq!(
//             StorageJob::External(Job::Download(foobar.clone(), hash.clone())),
//             job,
//         );
//         {
//             let mut blob = fixture.acache.file_content(&foobar).await?.blob().unwrap();
//             blob.update(0, b"test").await?;
//             assert!(blob.verify().await?);
//         }
//         fixture
//             .engine
//             .job_finished(job_id, Ok(JobStatus::Done))
//             .await?;

//         let (new_job_id, job) = next_with_timeout(&mut job_stream).await?.unwrap();
//         assert!(new_job_id > job_id);
//         assert_eq!(
//             StorageJob::Realize {
//                 pathid: fixture.pathid(&foobar)?,
//                 hash,
//             },
//             job
//         );

//         Ok(())
//     }

//     #[tokio::test]
//     async fn protect_then_download_then_realize() -> anyhow::Result<()> {
//         let fixture = EngineFixture::setup().await?;
//         let foobar = Path::parse("foo/bar")?;

//         let hash = hash::digest("test");
//         fixture.add_file_to_cache_with_version(&foobar, hash.clone())?;
//         {
//             let mut blob = fixture.acache.file_content(&foobar).await?.blob().unwrap();
//             blob.update(0, b"te").await?;
//         }
//         // blob is partially available, but unprotected, going from
//         // Mark::Default to Mark::Own triggers the need to:
//         //
//         // 1. set it protected
//         // 2. download the rest and verify it
//         // 3. realize it
//         //
//         // This test makes sure that the chain of events is correct.

//         mark::set(&fixture.db, &foobar, Mark::Own)?;

//         let pathid = fixture.pathid(&foobar)?;
//         let mut job_stream = fixture.engine.job_stream();
//         let (job_id, job) = next_with_timeout(&mut job_stream).await?.unwrap();
//         assert_eq!(StorageJob::ProtectBlob(pathid), job,);
//         let txn = fixture.db.begin_write()?;
//         {
//             let tree = txn.read_tree()?;
//             let mut dirty = txn.write_dirty()?;
//             txn.write_blobs()?
//                 .move_to_queue(&tree, &mut dirty, pathid, LruQueueId::Protected)?;
//         }
//         txn.commit()?;
//         fixture
//             .engine
//             .job_finished(job_id, Ok(JobStatus::Done))
//             .await?;

//         let (job_id, job) = next_with_timeout(&mut job_stream).await?.unwrap();
//         assert_eq!(
//             StorageJob::External(Job::Download(foobar, hash.clone())),
//             job,
//         );
//         {
//             let mut blob = Blob::open(&fixture.db, pathid)?;
//             blob.update(0, b"test").await?;
//             assert!(blob.verify().await?);
//         }
//         fixture
//             .engine
//             .job_finished(job_id, Ok(JobStatus::Done))
//             .await?;

//         let (new_job_id, job) = next_with_timeout(&mut job_stream).await?.unwrap();
//         assert!(new_job_id > job_id);
//         assert_eq!(
//             StorageJob::Realize {
//                 pathid: pathid,
//                 hash,
//             },
//             job
//         );

//         Ok(())
//     }

//     #[tokio::test]
//     async fn unrealize() -> anyhow::Result<()> {
//         let fixture = EngineFixture::setup().await?;
//         let foobar = Path::parse("foo/bar")?;

//         fixture.add_file_to_index_with_version(&foobar, test_hash())?;
//         fixture.add_file_to_cache_with_version(&foobar, test_hash())?;

//         // The same version is available both locally and remotely.
//         // Going from Mark::Default to Mark::Watch triggers unrealize.
//         mark::set(&fixture.db, &foobar, Mark::Watch)?;

//         let mut job_stream = fixture.engine.job_stream();

//         let (_, job) = next_with_timeout(&mut job_stream).await?.unwrap();
//         let pathid = fixture.pathid(&foobar)?;
//         assert_eq!(
//             StorageJob::Unrealize {
//                 pathid: pathid,
//                 indexed_hash: test_hash()
//             },
//             job
//         );

//         Ok(())
//     }

//     #[tokio::test]
//     async fn realize_verified_file_to_own_not_in_index() -> anyhow::Result<()> {
//         let fixture = EngineFixture::setup().await?;
//         let foobar = Path::parse("foo/bar")?;

//         mark::set_arena_mark(&fixture.db, Mark::Own)?;
//         let hash = hash::digest("test");
//         fixture.add_file_to_cache_with_version(&foobar, hash.clone())?;
//         {
//             let mut blob = fixture.acache.file_content(&foobar).await?.blob().unwrap();
//             blob.update(0, b"test").await?;
//             assert!(blob.verify().await?);
//         }

//         let mut job_stream = fixture.engine.job_stream();

//         let (_, job) = next_with_timeout(&mut job_stream).await?.unwrap();
//         let pathid = fixture.pathid(&foobar)?;
//         assert_eq!(
//             StorageJob::Realize {
//                 pathid: pathid,
//                 hash,
//             },
//             job
//         );

//         Ok(())
//     }

//     #[tokio::test]
//     async fn ignore_file_to_own_in_index_with_same_version() -> anyhow::Result<()> {
//         let fixture = EngineFixture::setup().await?;
//         let foobar = Path::parse("foo/bar")?;

//         mark::set_arena_mark(&fixture.db, Mark::Own)?;
//         fixture.add_file_to_cache_with_version(&foobar, Hash([1; 32]))?;
//         fixture.add_file_to_index_with_version(&foobar, Hash([1; 32]))?;

//         assert_eq!(None, fixture.engine.job_for_loc(&foobar).await?);

//         Ok(())
//     }

//     #[tokio::test]
//     async fn ignore_file_to_own_in_index_with_different_version() -> anyhow::Result<()> {
//         let fixture = EngineFixture::setup().await?;
//         let foobar = Path::parse("foo/bar")?;

//         mark::set_arena_mark(&fixture.db, Mark::Own)?;
//         fixture.add_file_to_cache_with_version(&foobar, Hash([1; 32]))?;
//         fixture.add_file_to_index_with_version(&foobar, Hash([2; 32]))?;

//         assert_eq!(None, fixture.engine.job_for_loc(&foobar).await?);

//         Ok(())
//     }

//     #[tokio::test]
//     async fn job_done() -> anyhow::Result<()> {
//         let fixture = EngineFixture::setup().await?;
//         let barfile = Path::parse("foo/bar.txt")?;
//         let otherfile = Path::parse("foo/other.txt")?;
//         let mut job_stream = fixture.engine.job_stream();
//         mark::set_arena_mark(&fixture.db, Mark::Keep)?;
//         fixture.add_file_to_cache(&barfile)?;
//         fixture.add_file_to_cache(&otherfile)?;

//         let (job_id, _) = next_with_timeout(&mut job_stream).await?.unwrap();
//         fixture
//             .engine
//             .job_finished(job_id, Ok(JobStatus::Done))
//             .await?;

//         // Any future stream won't return this job (even though the
//         // job isn't really done, since the file wasn't downloaded; this isn't checked).
//         let mut job_stream = fixture.engine.job_stream();
//         assert_eq!(
//             Some((
//                 JobId(2),
//                 StorageJob::External(Job::Download(otherfile, test_hash()))
//             )),
//             next_with_timeout(&mut job_stream).await?
//         );

//         // The dirty log entry that correspond to the job has been deleted.
//         assert_eq!(Some(2), fixture.lowest_counter()?);

//         Ok(())
//     }

//     #[tokio::test]
//     async fn job_abandoned() -> anyhow::Result<()> {
//         let fixture = EngineFixture::setup().await?;
//         let barfile = Path::parse("foo/bar.txt")?;
//         let otherfile = Path::parse("foo/other.txt")?;
//         let mut job_stream = fixture.engine.job_stream();
//         mark::set_arena_mark(&fixture.db, Mark::Keep)?;
//         fixture.add_file_to_cache(&barfile)?;
//         fixture.add_file_to_cache(&otherfile)?;

//         let (job_id, _) = next_with_timeout(&mut job_stream).await?.unwrap();
//         fixture
//             .engine
//             .job_finished(job_id, Ok(JobStatus::Abandoned("test")))
//             .await?;

//         // This is handled the same as job_done. The only difference,
//         // for now, is the logging.
//         let mut job_stream = fixture.engine.job_stream();
//         assert_eq!(
//             Some((
//                 JobId(2),
//                 StorageJob::External(Job::Download(otherfile, test_hash()))
//             )),
//             next_with_timeout(&mut job_stream).await?
//         );

//         assert_eq!(Some(2), fixture.lowest_counter()?);

//         Ok(())
//     }

//     #[tokio::test]
//     async fn job_done_but_file_modified_again() -> anyhow::Result<()> {
//         let fixture = EngineFixture::setup().await?;
//         let barfile = Path::parse("foo/bar.txt")?;
//         let mut job_stream = fixture.engine.job_stream();
//         mark::set_arena_mark(&fixture.db, Mark::Keep)?;
//         fixture.add_file_to_cache(&barfile)?;

//         let (job1_id, job1) = next_with_timeout(&mut job_stream).await?.unwrap();
//         assert_eq!(
//             StorageJob::External(Job::Download(barfile.clone(), test_hash())),
//             job1
//         );
//         assert_eq!(1, job1_id.as_u64());
//         fixture.mark_dirty(&barfile)?;

//         let (job2_id, job2) = next_with_timeout(&mut job_stream).await?.unwrap();
//         assert_eq!(
//             StorageJob::External(Job::Download(barfile.clone(), test_hash())),
//             job2
//         );
//         assert_eq!(2, job2_id.as_u64());

//         // Job1 is done, but that changes nothing, because the path has been modified afterwards
//         fixture
//             .engine
//             .job_finished(job1_id, Ok(JobStatus::Done))
//             .await?;
//         assert_eq!(Some(2), fixture.lowest_counter()?);

//         // Since the job wasn't really done, job2 is still returned by the next stream.
//         assert_eq!(
//             Some(2),
//             next_with_timeout(&mut fixture.engine.job_stream())
//                 .await?
//                 .map(|(id, _)| id.as_u64()),
//         );

//         // Marking job2 done erases the dirty mark.
//         fixture
//             .engine
//             .job_finished(job2_id, Ok(JobStatus::Done))
//             .await?;
//         assert_eq!(None, fixture.lowest_counter()?);

//         Ok(())
//     }

//     #[tokio::test]
//     async fn job_failed() -> anyhow::Result<()> {
//         let fixture = EngineFixture::setup().await?;
//         let barfile = Path::parse("foo/bar.txt")?;
//         let otherfile = Path::parse("foo/other.txt")?;
//         let mut job_stream = fixture.engine.job_stream();
//         mark::set_arena_mark(&fixture.db, Mark::Keep)?;
//         fixture.add_file_to_cache(&barfile)?;
//         fixture.add_file_to_cache(&otherfile)?;

//         let (job_id, job) = next_with_timeout(&mut job_stream).await?.unwrap();
//         assert_eq!(
//             StorageJob::External(Job::Download(barfile.clone(), test_hash())),
//             job
//         );
//         fixture
//             .engine
//             .job_finished(job_id, Err(anyhow::anyhow!("fake")))
//             .await?;

//         // barfile is still there
//         assert_eq!(Some(1), fixture.lowest_counter()?);

//         tokio::time::pause();
//         // After barfile failed, first return otherfile, because first
//         // attempts have priority, then try barfile twice before giving
//         // up. Everything happens immediately, because of
//         // tokio::time::pause(), but in normal state there's a delay
//         // between the attempts.
//         //
//         // Not using next_with_timeout because that wouldn't help with
//         // time paused.
//         let (_, job) = job_stream.next().await.unwrap();
//         assert_eq!(
//             StorageJob::External(Job::Download(otherfile.clone(), test_hash())),
//             job
//         );

//         // 2nd attempt
//         let (job_id, job) = job_stream.next().await.unwrap();
//         assert_eq!(
//             StorageJob::External(Job::Download(barfile.clone(), test_hash())),
//             job
//         );
//         fixture
//             .engine
//             .job_finished(job_id, Err(anyhow::anyhow!("fake")))
//             .await?;

//         // 3rd and last attempt
//         let (job_id, job) = job_stream.next().await.unwrap();
//         assert_eq!(
//             StorageJob::External(Job::Download(barfile.clone(), test_hash())),
//             job
//         );
//         fixture
//             .engine
//             .job_finished(job_id, Err(anyhow::anyhow!("fake")))
//             .await?;

//         // barfile is gone, otherfile is left
//         assert_eq!(Some(2), fixture.lowest_counter()?);

//         Ok(())
//     }

//     #[tokio::test]
//     async fn job_missing_peers_should_be_retried() -> anyhow::Result<()> {
//         let fixture = EngineFixture::setup().await?;
//         let barfile = Path::parse("foo/bar.txt")?;
//         let otherfile = Path::parse("foo/other.txt")?;
//         let mut job_stream = fixture.engine.job_stream();
//         mark::set_arena_mark(&fixture.db, Mark::Keep)?;
//         fixture.add_file_to_cache(&barfile)?;
//         fixture.add_file_to_cache(&otherfile)?;

//         let (job_id, job) = next_with_timeout(&mut job_stream).await?.unwrap();
//         assert_eq!(
//             StorageJob::External(Job::Download(barfile.clone(), test_hash())),
//             job
//         );
//         fixture.engine.job_missing_peers(job_id).await?;

//         // barfile is still there
//         assert_eq!(Some(1), fixture.lowest_counter()?);

//         let (_, job) = job_stream.next().await.unwrap();
//         assert_eq!(
//             StorageJob::External(Job::Download(otherfile.clone(), test_hash())),
//             job
//         );
//         fixture.engine.retry_jobs_missing_peers();

//         let (retry_job_id, retry_job) = next_with_timeout(&mut job_stream).await?.unwrap();
//         assert_eq!(
//             StorageJob::External(Job::Download(barfile.clone(), test_hash())),
//             retry_job
//         );
//         assert_eq!(job_id, retry_job_id);

//         Ok(())
//     }

//     #[tokio::test]
//     async fn new_stream_delays_failed_job() -> anyhow::Result<()> {
//         let fixture = EngineFixture::setup().await?;
//         let barfile = Path::parse("foo/bar.txt")?;
//         let otherfile = Path::parse("foo/other.txt")?;
//         let mut job_stream = fixture.engine.job_stream();
//         mark::set_arena_mark(&fixture.db, Mark::Keep)?;
//         fixture.add_file_to_cache(&barfile)?;
//         fixture.add_file_to_cache(&otherfile)?;

//         let (job_id, job) = next_with_timeout(&mut job_stream).await?.unwrap();
//         assert_eq!(
//             StorageJob::External(Job::Download(barfile.clone(), test_hash())),
//             job
//         );
//         fixture
//             .engine
//             .job_finished(job_id, Err(anyhow::anyhow!("fake")))
//             .await?;

//         // New stream starts with otherfile, because barfile is delayed.
//         // This is what happens after a restart as well.
//         let mut job_stream = fixture.engine.job_stream();

//         let (job_id, job) = next_with_timeout(&mut job_stream).await?.unwrap();
//         assert_eq!(
//             StorageJob::External(Job::Download(otherfile.clone(), test_hash())),
//             job
//         );
//         fixture
//             .engine
//             .job_finished(job_id, Err(anyhow::anyhow!("fake")))
//             .await?;

//         tokio::time::pause();

//         // 2nd attempt
//         let (job_id, job) = job_stream.next().await.unwrap();
//         assert_eq!(
//             StorageJob::External(Job::Download(barfile.clone(), test_hash())),
//             job
//         );

//         fixture
//             .engine
//             .job_finished(job_id, Err(anyhow::anyhow!("fake")))
//             .await?;

//         Ok(())
//     }

//     #[tokio::test]
//     async fn job_failed_then_path_modified() -> anyhow::Result<()> {
//         let fixture = EngineFixture::setup().await?;
//         let barfile = Path::parse("foo/bar.txt")?;
//         let otherfile = Path::parse("foo/other.txt")?;
//         let mut job_stream = fixture.engine.job_stream();
//         mark::set_arena_mark(&fixture.db, Mark::Keep)?;
//         fixture.add_file_to_cache(&barfile)?;
//         fixture.add_file_to_cache(&otherfile)?;

//         let (job_id, job) = next_with_timeout(&mut job_stream).await?.unwrap();
//         assert_eq!(
//             StorageJob::External(Job::Download(barfile.clone(), test_hash())),
//             job
//         );

//         fixture
//             .engine
//             .job_finished(job_id, Err(anyhow::anyhow!("fake")))
//             .await?;
//         assert_eq!(Some(1), fixture.lowest_counter()?);

//         // Modifying the path gets rid of the failed job.
//         fixture.mark_dirty(&barfile)?;
//         assert_eq!(Some(2), fixture.lowest_counter()?);

//         let (job_id, job) = next_with_timeout(&mut job_stream).await?.unwrap();
//         assert_eq!(
//             StorageJob::External(Job::Download(otherfile.clone(), test_hash())),
//             job
//         );

//         assert_eq!(2, job_id.as_u64());

//         let (job_id, job) = next_with_timeout(&mut job_stream).await?.unwrap();
//         assert_eq!(
//             StorageJob::External(Job::Download(barfile.clone(), test_hash())),
//             job
//         );

//         assert_eq!(3, job_id.as_u64());

//         Ok(())
//     }

//     #[tokio::test]
//     async fn job_failed_after_path_modified() -> anyhow::Result<()> {
//         let fixture = EngineFixture::setup().await?;
//         let barfile = Path::parse("foo/bar.txt")?;
//         let otherfile = Path::parse("foo/other.txt")?;
//         let mut job_stream = fixture.engine.job_stream();
//         mark::set_arena_mark(&fixture.db, Mark::Keep)?;
//         fixture.add_file_to_cache(&barfile)?;
//         fixture.add_file_to_cache(&otherfile)?;

//         let (job_id, job) = next_with_timeout(&mut job_stream).await?.unwrap();
//         assert_eq!(
//             StorageJob::External(Job::Download(barfile.clone(), test_hash())),
//             job
//         );

//         fixture.mark_dirty(&barfile)?;
//         fixture
//             .engine
//             .job_finished(job_id, Err(anyhow::anyhow!("fake")))
//             .await?; // This does nothing

//         assert_eq!(Some(2), fixture.lowest_counter()?);

//         let (job_id, job) = next_with_timeout(&mut job_stream).await?.unwrap();
//         assert_eq!(
//             StorageJob::External(Job::Download(otherfile.clone(), test_hash())),
//             job
//         );

//         assert_eq!(2, job_id.as_u64());

//         let (job_id, job) = next_with_timeout(&mut job_stream).await?.unwrap();
//         assert_eq!(
//             StorageJob::External(Job::Download(barfile.clone(), test_hash())),
//             job
//         );

//         assert_eq!(3, job_id.as_u64());

//         Ok(())
//     }

//     #[tokio::test]
//     async fn check_job_returns_same() -> anyhow::Result<()> {
//         let fixture = EngineFixture::setup().await?;
//         let barfile = Path::parse("foo/bar.txt")?;
//         let mut job_stream = fixture.engine.job_stream();
//         mark::set_arena_mark(&fixture.db, Mark::Keep)?;
//         fixture.add_file_to_cache(&barfile)?;

//         let (job_id, job) = next_with_timeout(&mut job_stream).await?.unwrap();
//         let same_job = fixture.engine.job_for_loc(&barfile).await?;
//         assert_eq!(Some((job_id, job)), same_job);

//         Ok(())
//     }

//     #[tokio::test]
//     async fn check_job_returns_updated() -> anyhow::Result<()> {
//         let fixture = EngineFixture::setup().await?;
//         let barfile = Path::parse("foo/bar.txt")?;
//         let mut job_stream = fixture.engine.job_stream();
//         mark::set_arena_mark(&fixture.db, Mark::Keep)?;
//         fixture.add_file_to_cache(&barfile)?;

//         let (job_id, job) = next_with_timeout(&mut job_stream).await?.unwrap();
//         fixture.mark_dirty(&barfile)?;
//         let (new_job_id, new_job) = fixture.engine.job_for_loc(&barfile).await?.unwrap();
//         assert_eq!(job, new_job);
//         assert!(new_job_id > job_id);

//         Ok(())
//     }

//     #[tokio::test]
//     async fn all_jobs_empty() -> anyhow::Result<()> {
//         let fixture = EngineFixture::setup().await?;

//         let jobs = fixture.engine.all_jobs().await?;
//         assert!(jobs.is_empty());

//         Ok(())
//     }

//     #[tokio::test]
//     async fn all_jobs_returns_pending_jobs() -> anyhow::Result<()> {
//         let fixture = EngineFixture::setup().await?;
//         let barfile = Path::parse("foo/bar.txt")?;
//         mark::set_arena_mark(&fixture.db, Mark::Keep)?;
//         fixture.add_file_to_cache(&barfile)?;

//         let jobs = fixture.engine.all_jobs().await?;
//         assert_eq!(1, jobs.len());
//         assert_eq!(
//             (
//                 JobId(1),
//                 StorageJob::External(Job::Download(barfile, test_hash())),
//                 None
//             ),
//             jobs[0]
//         );

//         Ok(())
//     }

//     #[tokio::test]
//     async fn all_jobs_returns_failed_jobs() -> anyhow::Result<()> {
//         let fixture = EngineFixture::setup().await?;
//         let barfile = Path::parse("foo/bar.txt")?;
//         mark::set_arena_mark(&fixture.db, Mark::Keep)?;
//         fixture.add_file_to_cache(&barfile)?;

//         let jobs = fixture.engine.all_jobs().await?;
//         assert_eq!(1, jobs.len());
//         let job_id = jobs[0].0;

//         fixture
//             .engine
//             .job_finished(job_id, Err(anyhow::anyhow!("fake error")))
//             .await?;

//         let jobs = fixture.engine.all_jobs().await?;
//         assert_eq!(1, jobs.len());
//         let (id, job, retry) = &jobs[0];
//         assert_eq!(job_id, *id);
//         assert!(matches!(job, StorageJob::External(Job::Download(..))));
//         assert!(retry.is_some());

//         Ok(())
//     }

//     #[tokio::test]
//     async fn all_jobs_multiple() -> anyhow::Result<()> {
//         let fixture = EngineFixture::setup().await?;
//         let barfile = Path::parse("foo/bar.txt")?;
//         let otherfile = Path::parse("foo/other.txt")?;
//         mark::set_arena_mark(&fixture.db, Mark::Keep)?;
//         fixture.add_file_to_cache(&barfile)?;
//         fixture.add_file_to_cache(&otherfile)?;

//         let mut jobs = fixture.engine.all_jobs().await?;
//         assert_eq!(2, jobs.len());
//         jobs.sort_by_key(|j| j.0.as_u64());

//         let job1_id = jobs[0].0;

//         fixture
//             .engine
//             .job_finished(job1_id, Err(anyhow::anyhow!("error")))
//             .await?;

//         let mut jobs = fixture.engine.all_jobs().await?;
//         assert_eq!(2, jobs.len());
//         jobs.sort_by_key(|j| j.0.as_u64());

//         assert!(jobs[0].2.is_some());
//         assert!(jobs[1].2.is_none());

//         Ok(())
//     }
// }
