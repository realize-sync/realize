use super::tree::{TreeExt, TreeLoc, TreeReadOperations};
use crate::StorageError;
use crate::arena::db::{BeforeCommit, Tag};
use crate::types::PathId;
use std::collections::HashSet;
#[cfg(test)]
use tokio::sync::broadcast;

pub(crate) struct Dirty {
    #[cfg(test)]
    dirty_tx: broadcast::Sender<PathId>,
}

impl Dirty {
    #[cfg(test)]
    pub(crate) fn new() -> Self {
        Self {
            dirty_tx: broadcast::channel(1024).0,
        }
    }

    #[cfg(not(test))]
    pub(crate) fn new() -> Self {
        Self {}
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

pub(crate) struct WritableOpenDirty<'a> {
    tag: Tag,
    #[allow(dead_code)]
    dirty: &'a Dirty,
    before_commit: &'a BeforeCommit,
    dirty_pathids: HashSet<PathId>,
}

impl<'a> WritableOpenDirty<'a> {
    pub(crate) fn new(tag: Tag, dirty: &'a Dirty, before_commit: &'a BeforeCommit) -> Self {
        Self {
            tag,
            dirty,
            before_commit,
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

impl<'a> WritableOpenDirty<'a> {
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

        log::debug!("[{}] Dirty pathid {pathid} ({reason})", self.tag);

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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::arena::db::ArenaDatabase;
    use assert_fs::TempDir;
    use assert_unordered::assert_eq_unordered;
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

    #[test]
    fn mark_dirty() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let txn = fixture.db.begin_write()?;
        let mut tree = txn.write_tree()?;
        let path1 = tree.setup(Path::parse("path1")?)?;
        let path2 = tree.setup(Path::parse("path2")?)?;

        let mut dirty = txn.write_dirty()?;
        dirty.mark_dirty(path1, "test")?;
        dirty.mark_dirty(path2, "test")?;

        assert_eq!(HashSet::from([path1, path2]), dirty.dirty_pathids());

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
            assert_eq_unordered!(
                HashSet::from([
                    Path::parse("foo/bar")?,
                    Path::parse("foo/bar/baz")?,
                    Path::parse("foo/bar/qux")?,
                    Path::parse("foo/bar/qux/quux")?,
                ]),
                dirty.dirty_paths(&tree)?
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
            assert_eq_unordered!(
                HashSet::from([
                    Path::parse("foo")?,
                    Path::parse("foo/bar")?,
                    Path::parse("baz")?
                ]),
                dirty.dirty_paths(&tree)?
            );
        }

        Ok(())
    }
}
