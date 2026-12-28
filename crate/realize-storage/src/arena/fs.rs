use super::blob::BlobExt;
use super::cache::{CacheExt, CacheReadOperations};
use super::db::ArenaDatabase;
use super::peer::PeersReadOperations;
use super::tree::TreeExt;
use super::types::FileMetadata;
use super::update;
use crate::arena::notifier::{Notification, Progress};
use crate::arena::tree::TreeReadOperations;
use crate::arena::types::DirMetadata;
use crate::arena::xattr;
use crate::global::fs::FileContent;
use crate::types::{PartialInode, PathId};
use crate::{Blob, FileRealm};
use crate::{Inode, StorageError};
use realize_types::{Arena, Path, Peer};
use std::borrow::Cow;
use std::sync::Arc;
use tokio::runtime::Handle;

// TreeLoc is necessary to call ArenaCache methods
pub(crate) use super::tree::TreeLoc;

/// A per-arena cache of remote files.
///
/// This struct handles all cache operations for a specific arena.
/// It contains the arena's database and root pathid.
pub(crate) struct ArenaFilesystem {
    arena: Arena,
    db: Arc<ArenaDatabase>,
}

impl ArenaFilesystem {
    #[cfg(test)]
    #[allow(dead_code)]
    pub fn for_testing_single_arena(
        arena: realize_types::Arena,
        datadir: &std::path::Path,
    ) -> anyhow::Result<Arc<Self>> {
        ArenaFilesystem::for_testing(arena, datadir)
    }

    #[cfg(test)]
    pub fn for_testing(
        arena: realize_types::Arena,
        datadir: &std::path::Path,
    ) -> anyhow::Result<Arc<Self>> {
        let db = ArenaDatabase::for_testing(arena, datadir)?;

        Ok(ArenaFilesystem::new(Arc::clone(&db)))
    }

    /// Create a new ArenaCache from an arena, root pathid, database, and blob directory.
    pub(crate) fn new(db: Arc<ArenaDatabase>) -> Arc<Self> {
        Arc::new(Self {
            arena: db.arena(),
            db,
        })
    }

    pub(crate) fn arena(&self) -> Arena {
        self.arena
    }

    pub(crate) fn db(&self) -> &Arc<ArenaDatabase> {
        &self.db
    }

    pub(crate) async fn lookup(
        &self,
        loc: impl Into<ArenaFsLoc>,
    ) -> Result<(PartialInode, crate::arena::types::Metadata), StorageError> {
        let loc = loc.into();
        let (loc, metadata) = match self
            .db
            .read_with(move |txn| {
                let tree = txn.read_tree()?;
                let cache = txn.read_cache()?;
                let loc = loc.into_tree_loc(&cache)?;
                let metadata = cache
                    .metadata(&tree, loc.borrow())?
                    .ok_or(StorageError::NotFound)?;
                match tree.resolve(loc.borrow())? {
                    Some(pathid) => Ok(Ok((cache.map_to_inode(pathid)?, metadata))),
                    None => Ok(Err((loc, metadata))),
                }
            })
            .await?
        {
            Ok(found) => return Ok(found),
            Err(missing) => missing,
        };

        // We have a metadata, but no pathid to return. This
        // is possible if the file or dir exists on the fs,
        // but not in the cache. Add it to the cache and
        // assign it an ipath that can be returned.
        self.db
            .write_with(move |txn| {
                let inode = {
                    let mut tree = txn.write_tree()?;
                    let mut cache = txn.write_cache()?;
                    let mut blobs = txn.write_blobs()?;
                    let mut dirty = txn.write_dirty()?;
                    let pathid = match &metadata {
                        crate::Metadata::File(_) => {
                            cache.preindex(&mut tree, &mut blobs, &mut dirty, loc)?
                        }
                        crate::Metadata::Dir(_) => cache.mkdir(&mut tree, loc)?.0,
                    };
                    cache.map_to_inode(pathid)?
                };
                txn.commit()?;

                Ok((inode, metadata))
            })
            .await
    }

    pub(crate) async fn file_metadata(
        &self,
        loc: impl Into<ArenaFsLoc>,
    ) -> Result<FileMetadata, StorageError> {
        let loc = loc.into();
        self.db
            .read_with(move |txn| {
                let tree = txn.read_tree()?;
                let cache = txn.read_cache()?;
                cache.file_metadata(&tree, loc.into_tree_loc(&cache)?)
            })
            .await
    }

    pub(crate) async fn dir_metadata(
        &self,
        loc: impl Into<ArenaFsLoc>,
    ) -> Result<DirMetadata, StorageError> {
        let loc = loc.into();
        self.db
            .read_with(move |txn| {
                let tree = txn.read_tree()?;
                let cache = txn.read_cache()?;
                Ok(DirMetadata::modifiable(
                    cache.dir_mtime(&tree, loc.into_tree_loc(&cache)?)?,
                ))
            })
            .await
    }

    pub(crate) async fn metadata(
        &self,
        loc: impl Into<ArenaFsLoc>,
    ) -> Result<crate::arena::types::Metadata, StorageError> {
        let loc = loc.into();
        self.db
            .read_with(move |txn| {
                let tree = txn.read_tree()?;
                let cache = txn.read_cache()?;
                cache
                    .metadata(&tree, loc.into_tree_loc(&cache)?)?
                    .ok_or(StorageError::NotFound)
            })
            .await
    }

    pub(crate) async fn list_xattrs(
        &self,
        loc: impl Into<ArenaFsLoc>,
    ) -> Result<Vec<&'static str>, StorageError> {
        xattr::list_async(&self.db, loc).await
    }

    pub(crate) async fn get_xattr(
        &self,
        loc: impl Into<ArenaFsLoc>,
        xattr: &str,
    ) -> Result<String, StorageError> {
        xattr::get_async(&self.db, loc, xattr).await
    }

    pub(crate) async fn set_xattr(
        &self,
        loc: impl Into<ArenaFsLoc>,
        xattr: &str,
        value: Cow<'_, str>,
    ) -> Result<(), StorageError> {
        xattr::set_async(&self.db, loc, xattr, value).await
    }

    pub(crate) async fn readdir(
        &self,
        loc: impl Into<ArenaFsLoc>,
    ) -> Result<Vec<(String, PartialInode, crate::arena::types::Metadata)>, StorageError> {
        let loc = loc.into();
        let (mut ret, dir_pathid, no_pathid) = self
            .db
            .read_with(move |txn| {
                let mut ret = vec![];
                let mut no_pathid = vec![];
                let tree = txn.read_tree()?;
                let cache = txn.read_cache()?;
                let dir_pathid = tree.expect(loc.into_tree_loc(&cache)?)?;
                for res in cache.readdir(&tree, dir_pathid) {
                    let (name, pathid, metadata) = res?;
                    if let Some(pathid) = pathid {
                        ret.push((name, cache.map_to_inode(pathid)?, metadata));
                    } else {
                        no_pathid.push((name, metadata));
                    }
                }
                Ok((ret, dir_pathid, no_pathid))
            })
            .await?;

        if !no_pathid.is_empty() {
            let added = self
                .db
                .write_with(move |txn| {
                    let mut added = Vec::with_capacity(no_pathid.len());
                    {
                        let mut tree = txn.write_tree()?;
                        let mut cache = txn.write_cache()?;
                        let mut blobs = txn.write_blobs()?;
                        let mut dirty = txn.write_dirty()?;
                        for (name, metadata) in no_pathid {
                            let pathid = match metadata {
                                crate::Metadata::File(_) => cache.preindex(
                                    &mut tree,
                                    &mut blobs,
                                    &mut dirty,
                                    (dir_pathid, &name),
                                )?,
                                crate::Metadata::Dir(_) => {
                                    cache.mkdir(&mut tree, (dir_pathid, &name))?.0
                                }
                            };
                            added.push((name, cache.map_to_inode(pathid)?, metadata));
                        }
                    }
                    txn.commit()?;

                    Ok::<_, StorageError>(added)
                })
                .await?;
            ret.extend(added);
        }

        Ok(ret)
    }

    pub(crate) async fn peer_progress(&self, peer: Peer) -> Result<Option<Progress>, StorageError> {
        self.db
            .read_with(move |txn| txn.read_peers()?.progress(peer))
            .await
    }

    pub(crate) async fn unlink(&self, loc: impl Into<ArenaFsLoc>) -> Result<(), StorageError> {
        let loc = loc.into();
        self.db
            .write_with(move |txn| {
                {
                    let mut tree = txn.write_tree()?;
                    let mut blobs = txn.write_blobs()?;
                    let mut history = txn.write_history()?;
                    let mut dirty = txn.write_dirty()?;
                    let mut cache = txn.write_cache()?;

                    cache.unlink(
                        &mut tree,
                        &mut blobs,
                        &mut history,
                        &mut dirty,
                        loc.into_tree_loc(&cache)?,
                    )?;
                }
                txn.commit()?;

                Ok(())
            })
            .await
    }

    /// Create a local file with the given options.
    ///
    /// This call takes care of immediately registering the new file as modified.
    pub(crate) async fn create(
        &self,
        mut options: tokio::fs::OpenOptions,
        loc: impl Into<ArenaFsLoc>,
    ) -> Result<(PartialInode, tokio::fs::File), StorageError> {
        let loc = loc.into();
        self.db
            .write_with(move |txn| {
                let file = {
                    let mut tree = txn.write_tree()?;
                    let mut blobs = txn.write_blobs()?;
                    let mut dirty = txn.write_dirty()?;
                    let mut cache = txn.write_cache()?;

                    let loc = loc.into_tree_loc(&cache)?;
                    let pathid = tree.setup(loc.borrow())?;
                    let path = tree.backtrack(loc.borrow())?;

                    // Parent must exist in the cache, but might not exist on
                    // the filesystem.
                    if let Some(parent) = tree.parent(pathid)? {
                        match cache.metadata(&tree, parent)? {
                            Some(crate::arena::types::Metadata::Dir(_)) => {}
                            Some(crate::arena::types::Metadata::File(_)) => {
                                return Err(StorageError::NotADirectory);
                            }
                            None => {
                                return Err(StorageError::NotFound);
                            }
                        }
                    }
                    let realpath = path.within(cache.datadir());
                    if let Some(parent) = realpath.parent() {
                        std::fs::create_dir_all(parent)?;
                    }

                    // Create the file
                    options.create(true);
                    let file = Handle::current().block_on(options.open(realpath))?;

                    // Store it as modified file; don't add history entry yet.
                    cache.preindex(&mut tree, &mut blobs, &mut dirty, pathid)?;

                    (cache.map_to_inode(pathid)?, file)
                };
                txn.commit()?;

                Ok(file)
            })
            .await
    }

    pub(crate) async fn branch(
        &self,
        source: impl Into<ArenaFsLoc>,
        dest: impl Into<ArenaFsLoc>,
    ) -> Result<(PartialInode, FileMetadata), StorageError> {
        let source = source.into();
        let dest = dest.into();
        self.db
            .write_with(move |txn| {
                let result = {
                    let mut tree = txn.write_tree()?;
                    let mut blobs = txn.write_blobs()?;
                    let mut history = txn.write_history()?;
                    let mut dirty = txn.write_dirty()?;
                    let mut cache = txn.write_cache()?;

                    let (pathid, m) = cache.branch(
                        &mut tree,
                        &mut blobs,
                        &mut history,
                        &mut dirty,
                        source.into_tree_loc(&cache)?,
                        dest.into_tree_loc(&cache)?,
                    )?;

                    (cache.map_to_inode(pathid)?, m)
                };
                txn.commit()?;

                Ok(result)
            })
            .await
    }

    pub(crate) async fn rename(
        &self,
        source: impl Into<ArenaFsLoc>,
        dest: impl Into<ArenaFsLoc>,
        noreplace: bool,
    ) -> Result<(), StorageError> {
        let source = source.into();
        let dest = dest.into();
        self.db
            .write_with(move |txn| {
                {
                    let mut tree = txn.write_tree()?;
                    let mut blobs = txn.write_blobs()?;
                    let mut history = txn.write_history()?;
                    let mut dirty = txn.write_dirty()?;
                    let mut cache = txn.write_cache()?;

                    cache.rename(
                        &mut tree,
                        &mut blobs,
                        &mut history,
                        &mut dirty,
                        source.into_tree_loc(&cache)?,
                        dest.into_tree_loc(&cache)?,
                        noreplace,
                    )?;
                };
                txn.commit()?;

                Ok(())
            })
            .await
    }

    pub(crate) async fn update(
        &self,
        peer: Peer,
        notification: Notification,
    ) -> Result<(), StorageError> {
        update::apply_async(&self.db, peer, notification).await
    }

    /// Open a file for reading/writing.
    pub(crate) async fn file_content(
        &self,
        loc: impl Into<ArenaFsLoc>,
    ) -> Result<FileContent, StorageError> {
        let loc = loc.into();
        // Optimistically start with a read transaction, which may
        // need to be upgraded to a write transaction if a blob need
        // to be created.
        let pathid = match self
            .db
            .read_with({
                let db = Arc::clone(&self.db);
                move |txn| {
                    let tree = txn.read_tree()?;
                    let cache = txn.read_cache()?;
                    let loc = loc.into_tree_loc(&cache)?;
                    let pathid = tree.expect(loc.borrow())?;
                    if cache.file_entry_or_err(&tree, pathid)?.is_local() {
                        let path = tree.backtrack(loc)?;
                        let realpath = path.within(cache.datadir());
                        return Ok(Ok(FileContent::Local(realpath)));
                    }
                    let blobs = txn.read_blobs()?;
                    if let Some(info) = blobs.get_with_pathid(pathid)? {
                        return Ok(Ok(FileContent::Remote(Blob::open_with_info(&db, info)?)));
                    }
                    Ok(Err(pathid))
                }
            })
            .await?
        {
            Ok(content) => return Ok(content),
            Err(pathid) => pathid,
        };

        // Switch to a write transaction to create the blob. We need to read
        // the file entry again because it might have changed.
        self.db
            .write_with({
                let db = Arc::clone(&self.db);
                move |txn| {
                    let info = {
                        let mut cache = txn.write_cache()?;
                        cache.create_blob(
                            &mut txn.write_tree()?,
                            &mut txn.write_blobs()?,
                            &txn.read_marks()?,
                            pathid,
                        )?
                    };
                    txn.commit()?;

                    Ok(FileContent::Remote(Blob::open_with_info(&db, info)?))
                }
            })
            .await
    }

    /// Specifies the type of file (local or remote) and its cache status.
    pub(crate) async fn file_realm(
        &self,
        loc: impl Into<ArenaFsLoc>,
    ) -> Result<FileRealm, StorageError> {
        let loc = loc.into();
        self.db
            .read_with(move |txn| {
                let tree = txn.read_tree()?;
                let blobs = txn.read_blobs()?;
                let cache = txn.read_cache()?;
                cache.file_realm(&tree, &blobs, loc.into_tree_loc(&cache)?)
            })
            .await
    }

    /// Create a directory at the given path.
    pub(crate) async fn mkdir(
        &self,
        loc: impl Into<ArenaFsLoc>,
    ) -> Result<(PartialInode, DirMetadata), StorageError> {
        let loc = loc.into();
        self.db
            .write_with(move |txn| {
                let result = {
                    let mut tree = txn.write_tree()?;
                    let mut cache = txn.write_cache()?;
                    let loc = loc.into_tree_loc(&cache)?;
                    let (pathid, m) = cache.mkdir(&mut tree, loc)?;

                    (cache.map_to_inode(pathid)?, m)
                };
                txn.commit()?;

                Ok(result)
            })
            .await
    }

    /// Remove an empty directory at the given path.
    pub(crate) async fn rmdir(&self, loc: impl Into<ArenaFsLoc>) -> Result<(), StorageError> {
        let loc = loc.into();
        self.db
            .write_with(move |txn| {
                {
                    let mut tree = txn.write_tree()?;
                    let mut cache = txn.write_cache()?;
                    cache.rmdir(&mut tree, loc.into_tree_loc(&cache)?)?;
                }
                txn.commit()?;

                Ok(())
            })
            .await
    }

    /// Delete cached data, but keep protected file data.
    pub(crate) async fn empty_cache(&self) -> Result<(), StorageError> {
        self.db
            .write_with(|txn| {
                {
                    let mut blobs = txn.write_blobs()?;
                    let mut tree = txn.write_tree()?;
                    let mut dirty = txn.write_dirty()?;
                    blobs.empty_cache(&mut tree, &mut dirty)?;
                }
                txn.commit()?;

                Ok(())
            })
            .await
    }

    /// Delete archived files.
    pub(crate) async fn empty_trash(&self) -> Result<(), StorageError> {
        self.db
            .write_with(|txn| {
                {
                    let mut blobs = txn.write_blobs()?;
                    let mut tree = txn.write_tree()?;
                    let mut dirty = txn.write_dirty()?;
                    blobs.empty_trash(&mut tree, &mut dirty)?;
                }
                txn.commit()?;

                Ok(())
            })
            .await
    }
}

pub(crate) enum ArenaFsLoc {
    PathId(PathId),
    Inode(PartialInode),
    Path(Path),
    PathIdAndName(PathId, String),
    InodeAndName(PartialInode, String),
}

impl ArenaFsLoc {
    pub(crate) fn into_tree_loc(
        self,
        cache: &impl CacheReadOperations,
    ) -> Result<TreeLoc<'static>, StorageError> {
        Ok(match self {
            ArenaFsLoc::PathId(pathid) => TreeLoc::PathId(pathid),
            ArenaFsLoc::Path(path) => TreeLoc::Path(path),
            ArenaFsLoc::PathIdAndName(pathid, name) => TreeLoc::PathIdAndName(pathid, name.into()),
            ArenaFsLoc::Inode(inode) => TreeLoc::PathId(cache.map_to_pathid(inode)?),
            ArenaFsLoc::InodeAndName(inode, name) => {
                TreeLoc::PathIdAndName(cache.map_to_pathid(inode)?, name.into())
            }
        })
    }
}
impl From<PathId> for ArenaFsLoc {
    fn from(value: PathId) -> Self {
        ArenaFsLoc::PathId(value)
    }
}

impl From<Inode> for ArenaFsLoc {
    fn from(value: Inode) -> Self {
        ArenaFsLoc::Inode(value.partial())
    }
}

impl From<PartialInode> for ArenaFsLoc {
    fn from(value: PartialInode) -> Self {
        ArenaFsLoc::Inode(value)
    }
}

impl From<Path> for ArenaFsLoc {
    fn from(value: Path) -> Self {
        ArenaFsLoc::Path(value)
    }
}

impl From<&Path> for ArenaFsLoc {
    fn from(value: &Path) -> Self {
        ArenaFsLoc::Path(value.clone())
    }
}

impl From<(PathId, &str)> for ArenaFsLoc {
    fn from(value: (PathId, &str)) -> Self {
        ArenaFsLoc::PathIdAndName(value.0, value.1.to_string())
    }
}

impl From<(PathId, &String)> for ArenaFsLoc {
    fn from(value: (PathId, &String)) -> Self {
        ArenaFsLoc::PathIdAndName(value.0, value.1.to_string())
    }
}
impl From<(PathId, String)> for ArenaFsLoc {
    fn from(value: (PathId, String)) -> Self {
        ArenaFsLoc::PathIdAndName(value.0, value.1)
    }
}

impl From<(Inode, &str)> for ArenaFsLoc {
    fn from(value: (Inode, &str)) -> Self {
        ArenaFsLoc::InodeAndName(value.0.partial(), value.1.to_string())
    }
}

impl From<(Inode, &String)> for ArenaFsLoc {
    fn from(value: (Inode, &String)) -> Self {
        ArenaFsLoc::InodeAndName(value.0.partial(), value.1.to_string())
    }
}
impl From<(Inode, String)> for ArenaFsLoc {
    fn from(value: (Inode, String)) -> Self {
        ArenaFsLoc::InodeAndName(value.0.partial(), value.1)
    }
}

impl From<(PartialInode, &str)> for ArenaFsLoc {
    fn from(value: (PartialInode, &str)) -> Self {
        ArenaFsLoc::InodeAndName(value.0, value.1.to_string())
    }
}

impl From<(PartialInode, &String)> for ArenaFsLoc {
    fn from(value: (PartialInode, &String)) -> Self {
        ArenaFsLoc::InodeAndName(value.0, value.1.to_string())
    }
}
impl From<(PartialInode, String)> for ArenaFsLoc {
    fn from(value: (PartialInode, String)) -> Self {
        ArenaFsLoc::InodeAndName(value.0, value.1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use assert_fs::TempDir;
    use assert_fs::fixture::ChildPath;
    use assert_fs::prelude::*;
    use realize_types::{Hash, Path, Peer, UnixTime};

    fn test_peer() -> Peer {
        Peer::from("test")
    }

    struct Fixture {
        fs: Arc<ArenaFilesystem>,
        db: Arc<ArenaDatabase>,
        datadir: ChildPath,
        _tempdir: TempDir,
    }
    impl Fixture {
        fn setup() -> anyhow::Result<Fixture> {
            let _ = env_logger::try_init();
            let arena = Arena::from("myarena");
            let tempdir = TempDir::new()?;
            let datadir = tempdir.child(format!("{arena}"));
            datadir.create_dir_all()?;
            let fs = ArenaFilesystem::for_testing_single_arena(arena, datadir.path())?;
            let db = Arc::clone(&fs.db);
            Ok(Self {
                fs,
                db,
                datadir,
                _tempdir: tempdir,
            })
        }
    }

    #[tokio::test]
    async fn empty_cache_readdir() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;

        assert!(
            fixture
                .fs
                .readdir(fixture.db.tree().root())
                .await?
                .is_empty()
        );

        Ok(())
    }

    #[tokio::test]
    async fn lookup_in_cache() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let test_path = Path::parse("dir/test_file.txt")?;
        update::apply(
            &fixture.db,
            test_peer(),
            Notification::Add {
                arena: fixture.fs.arena(),
                index: 1,
                path: test_path.clone(),
                mtime: UnixTime::from_secs(1234567890),
                size: 1024,
                hash: Hash([1u8; 32]),
            },
        )?;

        // lookup should find the file and dir metadata in cache
        fixture.fs.lookup(&test_path).await.unwrap();
        fixture.fs.lookup(Path::parse("dir")?).await.unwrap();

        Ok(())
    }

    #[tokio::test]
    async fn lookup_not_found() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let nonexistent_path = Path::parse("nonexistent.txt")?;
        let result = fixture.fs.lookup(&nonexistent_path).await;
        assert!(matches!(result, Err(StorageError::NotFound)));

        Ok(())
    }

    #[tokio::test]
    async fn readdir_detects_new_files_and_dir() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let dir = Path::parse("localdir")?;
        fixture.fs.mkdir(&dir).await?;
        fixture
            .datadir
            .child("localdir/localfile1")
            .write_str(".")?;
        fixture
            .datadir
            .child("localdir/localfile2")
            .write_str("..")?;
        fixture
            .datadir
            .child("localdir/localfile3")
            .write_str("...")?;
        fixture
            .datadir
            .child("localdir/subdir/localfile4")
            .write_str("....")?;

        let dircontent = fixture.fs.readdir(&dir).await?;
        // the files should be returned, even though they haven't been indexed or assigned
        // pathids yet.
        assert_unordered::assert_eq_unordered!(
            vec![
                ("localfile1", false),
                ("localfile2", false),
                ("localfile3", false),
                ("subdir", true)
            ],
            dircontent
                .iter()
                .map(|(name, _, m)| (name.as_str(), m.is_dir()))
                .collect::<Vec<_>>()
        );
        // Make sure readdir and lookup are consistent
        for (name, inode, metadata) in dircontent {
            assert_eq!(
                fixture.fs.lookup(dir.join(&name)?).await.unwrap(),
                (inode, metadata)
            );
        }

        Ok(())
    }

    #[tokio::test]
    async fn lookup_detects_new_files_and_dir() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        fixture.datadir.child("localdir/localfile").write_str(".")?;

        let (localdir_inode, localdir_m) = fixture.fs.lookup(Path::parse("localdir")?).await?;
        assert!(localdir_inode != PartialInode::ZERO);
        assert!(localdir_m.is_dir());
        assert_eq!(
            localdir_m.mtime(),
            UnixTime::mtime(&fixture.datadir.child("localdir").metadata()?)
        );

        let (inode, localfile_m) = fixture.fs.lookup((localdir_inode, "localfile")).await?;
        assert!(inode != PartialInode::ZERO);
        assert!(localfile_m.is_file());
        assert_eq!(
            localfile_m.mtime(),
            UnixTime::mtime(&fixture.datadir.child("localdir/localfile").metadata()?)
        );

        Ok(())
    }
}
