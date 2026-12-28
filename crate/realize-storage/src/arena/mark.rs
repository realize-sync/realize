#![allow(dead_code)] // work in progress

use std::sync::Arc;

use super::db::ArenaDatabase;
use super::dirty::WritableOpenDirty;
use super::tree::{TreeExt, TreeLoc, TreeReadOperations, WritableOpenTree};
use super::types::Mark;
use super::types::MarkTableEntry;
use crate::StorageError;
use crate::types::PathId;
use crate::utils::holder::Holder;
use redb::{ReadableTable, Table};

pub(crate) fn get<'a, L: Into<TreeLoc<'a>>>(
    db: &Arc<ArenaDatabase>,
    loc: L,
) -> Result<Mark, StorageError> {
    let txn = db.begin_read()?;

    txn.read_marks()?.get(&txn.read_tree()?, loc)
}

pub(crate) async fn get_async<'a, L: Into<TreeLoc<'a>>>(
    db: &Arc<ArenaDatabase>,
    loc: L,
) -> Result<Mark, StorageError> {
    let loc = loc.into().into_owned();
    db.read_with(move |txn| txn.read_marks()?.get(&txn.read_tree()?, loc))
        .await
}

pub(crate) fn set<'a, L: Into<TreeLoc<'a>>>(
    db: &Arc<ArenaDatabase>,
    loc: L,
    mark: Mark,
) -> Result<(), StorageError> {
    let txn = db.begin_write()?;
    {
        let mut marks = txn.write_marks()?;
        let mut tree = txn.write_tree()?;
        let mut dirty = txn.write_dirty()?;

        marks.set(&mut tree, &mut dirty, loc, mark)?;
    }
    txn.commit()?;
    Ok(())
}

pub(crate) async fn set_async<'a, L: Into<TreeLoc<'a>>>(
    db: &Arc<ArenaDatabase>,
    loc: L,
    mark: Mark,
) -> Result<(), StorageError> {
    let loc = loc.into().into_owned();
    db.write_with(move |txn| {
        {
            let mut marks = txn.write_marks()?;
            let mut tree = txn.write_tree()?;
            let mut dirty = txn.write_dirty()?;

            marks.set(&mut tree, &mut dirty, loc, mark)?;
        }
        txn.commit()?;
        Ok(())
    })
    .await
}

pub(crate) fn clear<'a, L: Into<TreeLoc<'a>>>(
    db: &Arc<ArenaDatabase>,
    loc: L,
) -> Result<(), StorageError> {
    let txn = db.begin_write()?;
    {
        let mut marks = txn.write_marks()?;
        let mut tree = txn.write_tree()?;
        let mut dirty = txn.write_dirty()?;

        marks.clear(&mut tree, &mut dirty, loc)?;
    }
    txn.commit()?;
    Ok(())
}

pub(crate) fn set_arena_mark(db: &Arc<ArenaDatabase>, mark: Mark) -> Result<(), StorageError> {
    let txn = db.begin_write()?;
    {
        let mut marks = txn.write_marks()?;
        let mut tree = txn.write_tree()?;
        let mut dirty = txn.write_dirty()?;
        let root = tree.root();

        marks.set(&mut tree, &mut dirty, root, mark)?;
    }
    txn.commit()?;
    Ok(())
}

pub(crate) async fn set_arena_mark_async(
    db: &Arc<ArenaDatabase>,
    mark: Mark,
) -> Result<(), StorageError> {
    db.write_with(move |txn| {
        {
            let mut marks = txn.write_marks()?;
            let mut tree = txn.write_tree()?;
            let mut dirty = txn.write_dirty()?;
            let root = tree.root();

            marks.set(&mut tree, &mut dirty, root, mark)?;
        }
        txn.commit()?;
        Ok(())
    })
    .await
}

pub(crate) fn get_arena_mark(db: &Arc<ArenaDatabase>) -> Result<Mark, StorageError> {
    let txn = db.begin_read()?;
    let root = txn.read_tree()?.root();
    let mark = txn.read_marks()?.get(&txn.read_tree()?, root)?;

    Ok(mark)
}

pub(crate) async fn get_arena_mark_async(db: &Arc<ArenaDatabase>) -> Result<Mark, StorageError> {
    db.read_with(|txn| {
        let tree = txn.read_tree()?;
        let root = tree.root();
        txn.read_marks()?.get(&tree, root)
    })
    .await
}
pub(crate) fn clear_arena_mark<'a, L: Into<TreeLoc<'a>>>(
    db: &Arc<ArenaDatabase>,
) -> Result<(), StorageError> {
    let txn = db.begin_write()?;
    {
        let mut marks = txn.write_marks()?;
        let mut tree = txn.write_tree()?;
        let mut dirty = txn.write_dirty()?;
        let root = tree.root();

        marks.clear(&mut tree, &mut dirty, root)?;
    }
    txn.commit()?;
    Ok(())
}

pub(crate) struct ReadableOpenMark<T>
where
    T: ReadableTable<PathId, Holder<'static, MarkTableEntry>>,
{
    table: T,
}

impl<T> ReadableOpenMark<T>
where
    T: ReadableTable<PathId, Holder<'static, MarkTableEntry>>,
{
    pub(crate) fn new(table: T) -> Self {
        Self { table }
    }
}

pub(crate) struct WritableOpenMark<'a> {
    table: Table<'a, PathId, Holder<'static, MarkTableEntry>>,
}

impl<'a> WritableOpenMark<'a> {
    pub(crate) fn new(table: Table<'a, PathId, Holder<MarkTableEntry>>) -> Self {
        Self { table }
    }
}

/// Read operations for marks. See also [MarkExt].
pub(crate) trait MarkReadOperations {
    /// Get the mark at the given pathid.
    ///
    /// [MarkExt::get] is usually more convenient, as it accepts paths as well as pathids.
    fn get_at_pathid(
        &self,
        tree: &impl TreeReadOperations,
        pathid: PathId,
    ) -> Result<(Mark, bool), StorageError>;
}

impl<T> MarkReadOperations for ReadableOpenMark<T>
where
    T: ReadableTable<PathId, Holder<'static, MarkTableEntry>>,
{
    fn get_at_pathid(
        &self,
        tree: &impl TreeReadOperations,
        pathid: PathId,
    ) -> Result<(Mark, bool), StorageError> {
        get_at_pathid(&self.table, tree, pathid)
    }
}

impl<'a> MarkReadOperations for WritableOpenMark<'a> {
    fn get_at_pathid(
        &self,
        tree: &impl TreeReadOperations,
        pathid: PathId,
    ) -> Result<(Mark, bool), StorageError> {
        get_at_pathid(&self.table, tree, pathid)
    }
}
/// Extend [MarkReadOperations] with convenience functions for working
/// with [Path].
pub(crate) trait MarkExt {
    /// Get the mark at the given location.
    ///
    /// If the location is a path, the path doesn't need to exist. The
    /// mark that's returned will be the mark of the last matching
    /// pathid in the path - or that of the area root.
    fn get<'a, L: Into<TreeLoc<'a>>>(
        &self,
        tree: &impl TreeReadOperations,
        loc: L,
    ) -> Result<Mark, StorageError>;

    /// Get the mark at the given location and whether it was set
    /// directly (true) or is derived (false).
    fn get_full<'a, L: Into<TreeLoc<'a>>>(
        &self,
        tree: &impl TreeReadOperations,
        loc: L,
    ) -> Result<(Mark, bool), StorageError>;
}
impl<T: MarkReadOperations> MarkExt for T {
    fn get<'a, L: Into<TreeLoc<'a>>>(
        &self,
        tree: &impl TreeReadOperations,
        loc: L,
    ) -> Result<Mark, StorageError> {
        let (mark, _) = self.get_at_pathid(tree, tree.resolve_partial(loc)?)?;

        Ok(mark)
    }

    fn get_full<'a, L: Into<TreeLoc<'a>>>(
        &self,
        tree: &impl TreeReadOperations,
        loc: L,
    ) -> Result<(Mark, bool), StorageError> {
        self.get_at_pathid(tree, tree.resolve_partial(loc)?)
    }
}

impl<'a> WritableOpenMark<'a> {
    /// Set a mark at the given location.
    ///
    /// If the location is a path, the path will be created if it doesn't already exist.
    pub(crate) fn set<'b, L: Into<TreeLoc<'b>>>(
        &mut self,
        tree: &mut WritableOpenTree,
        dirty: &mut WritableOpenDirty,
        loc: L,
        mark: Mark,
    ) -> Result<(), StorageError> {
        let pathid = tree.setup(loc)?;
        let old_mark = self.get(tree, pathid)?;
        tree.insert_and_incref(
            pathid,
            &mut self.table,
            pathid,
            Holder::with_content(MarkTableEntry { mark })?,
        )?;
        if old_mark != mark {
            dirty.mark_dirty_recursive(tree, pathid, "marked")?;
        }

        Ok(())
    }

    /// Clear a mark at the given location.
    ///
    /// If the location is a path, the path doesn't need to exist.
    pub(crate) fn clear<'b, L: Into<TreeLoc<'b>>>(
        &mut self,
        tree: &mut WritableOpenTree,
        dirty: &mut WritableOpenDirty,
        loc: L,
    ) -> Result<(), StorageError> {
        let pathid = match tree.resolve(loc)? {
            Some(pathid) => pathid,
            None => {
                // No mark to remove
                return Ok(());
            }
        };
        let old_mark = self.get_at_pathid(tree, pathid)?;
        let removed = tree.remove_and_decref(pathid, &mut self.table, pathid)?;
        if removed && old_mark != self.get_at_pathid(tree, pathid)? {
            dirty.mark_dirty_recursive(tree, pathid, "unmarked")?;
        }

        Ok(())
    }
}

fn get_at_pathid(
    mark_table: &impl ReadableTable<PathId, Holder<'static, MarkTableEntry>>,
    tree: &impl TreeReadOperations,
    pathid: PathId,
) -> Result<(Mark, bool), StorageError> {
    if let Some(e) = mark_table.get(pathid)? {
        return Ok((e.value().parse()?.mark, true));
    }

    for pathid in tree.ancestors(pathid) {
        let pathid = pathid?;
        if let Some(e) = mark_table.get(pathid)? {
            return Ok((e.value().parse()?.mark, false));
        }
    }

    Ok((Mark::default(), false))
}

#[cfg(test)]
mod tests {
    use assert_fs::TempDir;
    use realize_types::Arena;

    use super::*;
    use crate::arena::{db::ArenaDatabase, dirty::DirtyReadOperations};
    use realize_types::Path;
    use std::{collections::HashSet, sync::Arc};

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

    fn clear_dirty(dirty: &mut WritableOpenDirty) -> Result<(), StorageError> {
        dirty.delete_range(0, 999)
    }

    fn dirty_pathids(dirty: &impl DirtyReadOperations) -> Result<HashSet<PathId>, StorageError> {
        let mut start = 0;
        let mut pathids = HashSet::new();
        while let Some((pathid, counter)) = dirty.next_dirty(start)? {
            pathids.insert(pathid);
            start = counter + 1;
        }

        Ok(pathids)
    }

    fn dirty_paths(
        dirty: &impl DirtyReadOperations,
        tree: &impl TreeReadOperations,
    ) -> Result<HashSet<Path>, StorageError> {
        Ok(dirty_pathids(dirty)?
            .into_iter()
            .filter_map(|i| tree.backtrack(i).ok())
            .collect())
    }

    #[test]
    fn read_txn_with_mark_compiles() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let txn = fixture.db.begin_read()?;
        let mark = txn.read_marks()?;
        let tree = txn.read_tree()?;
        assert_eq!(Mark::default(), mark.get(&tree, tree.root())?);

        Ok(())
    }

    #[test]
    fn write_txn_with_mark_compiles() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let txn = fixture.db.begin_write()?;
        let mark = txn.read_marks()?;
        let tree = txn.read_tree()?;
        assert_eq!(Mark::default(), mark.get(&tree, tree.root())?);

        Ok(())
    }

    #[test]
    fn write_mark_compiles() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let txn = fixture.db.begin_write()?;
        let mut mark = txn.write_marks()?;
        let mut tree = txn.write_tree()?;
        mark.clear(&mut tree, &mut txn.write_dirty()?, Path::parse("foo/bar")?)?;

        Ok(())
    }

    #[test]
    fn default_mark() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let txn = fixture.db.begin_write()?;
        let mark = txn.write_marks()?;
        let tree = txn.write_tree()?;

        assert_eq!(Mark::Default, mark.get(&tree, tree.root())?);
        assert_eq!(
            Mark::Default,
            mark.get(&tree, Path::parse("some/file.txt")?)?
        );

        Ok(())
    }

    #[test]
    fn set_and_get_root_mark() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let txn = fixture.db.begin_write()?;
        let mut mark = txn.write_marks()?;
        let mut tree = txn.write_tree()?;
        let mut dirty = txn.write_dirty()?;
        let root = tree.root();
        assert_eq!(Mark::Default, mark.get(&tree, root)?);
        mark.set(&mut tree, &mut dirty, root, Mark::Keep)?;

        assert_eq!(Mark::Keep, mark.get(&tree, root)?);

        mark.set(&mut tree, &mut dirty, root, Mark::Own)?;
        assert_eq!(Mark::Own, mark.get(&tree, root)?);

        Ok(())
    }

    #[test]
    fn set_and_get_on_paths() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let txn = fixture.db.begin_write()?;
        let mut mark = txn.write_marks()?;
        let mut tree = txn.write_tree()?;
        let mut dirty = txn.write_dirty()?;

        assert_eq!(Mark::Default, mark.get(&tree, Path::parse("foo/bar")?)?);
        assert_eq!(Mark::Default, mark.get(&tree, Path::parse("foo/qux")?)?);

        mark.set(&mut tree, &mut dirty, Path::parse("foo/bar")?, Mark::Keep)?;
        mark.set(&mut tree, &mut dirty, Path::parse("foo/qux")?, Mark::Own)?;

        assert_eq!(Mark::Keep, mark.get(&tree, Path::parse("foo/bar")?)?);
        assert_eq!(Mark::Own, mark.get(&tree, Path::parse("foo/qux")?)?);

        // replace
        mark.set(&mut tree, &mut dirty, Path::parse("foo/bar")?, Mark::Watch)?;
        assert_eq!(Mark::Watch, mark.get(&tree, Path::parse("foo/bar")?)?);

        Ok(())
    }

    #[test]
    fn set_and_get_on_hierarchical() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let txn = fixture.db.begin_write()?;
        let mut mark = txn.write_marks()?;
        let mut tree = txn.write_tree()?;
        let mut dirty = txn.write_dirty()?;
        let root = tree.root();

        mark.set(&mut tree, &mut dirty, root, Mark::Keep)?;
        mark.set(&mut tree, &mut dirty, Path::parse("foo")?, Mark::Own)?;
        mark.set(&mut tree, &mut dirty, Path::parse("foo/bar")?, Mark::Watch)?;
        mark.set(&mut tree, &mut dirty, Path::parse("baz")?, Mark::Own)?;

        // from root
        assert_eq!(Mark::Keep, mark.get(&tree, Path::parse("qux")?)?);

        // from foo
        assert_eq!(Mark::Own, mark.get(&tree, Path::parse("foo")?)?);
        assert_eq!(Mark::Own, mark.get(&tree, Path::parse("foo/baz")?)?);

        // from foo/bar
        assert_eq!(Mark::Watch, mark.get(&tree, Path::parse("foo/bar")?)?);
        assert_eq!(Mark::Watch, mark.get(&tree, Path::parse("foo/bar/baz")?)?);

        // from baz
        assert_eq!(Mark::Own, mark.get(&tree, Path::parse("baz")?)?);
        assert_eq!(Mark::Own, mark.get(&tree, Path::parse("baz/waldo")?)?);

        Ok(())
    }

    #[test]
    fn clear() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let txn = fixture.db.begin_write()?;
        let mut mark = txn.write_marks()?;
        let mut tree = txn.write_tree()?;
        let mut dirty = txn.write_dirty()?;
        let root = tree.root();

        mark.set(&mut tree, &mut dirty, root, Mark::Keep)?;
        mark.set(&mut tree, &mut dirty, Path::parse("foo")?, Mark::Own)?;
        mark.set(&mut tree, &mut dirty, Path::parse("foo/bar")?, Mark::Watch)?;

        // from foo/bar
        assert_eq!(Mark::Watch, mark.get(&tree, Path::parse("foo/bar/baz")?)?);

        mark.clear(&mut tree, &mut dirty, Path::parse("foo/bar")?)?;

        // from foo
        assert_eq!(Mark::Own, mark.get(&tree, Path::parse("foo/bar/baz")?)?);

        mark.clear(&mut tree, &mut dirty, Path::parse("foo")?)?;

        // from root
        assert_eq!(Mark::Keep, mark.get(&tree, Path::parse("foo/bar/baz")?)?);

        mark.clear(&mut tree, &mut dirty, root)?;

        assert_eq!(Mark::Default, mark.get(&tree, Path::parse("foo/bar/baz")?)?);

        Ok(())
    }

    #[test]
    fn set_marks_dirty() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let txn = fixture.db.begin_write()?;
        let mut mark = txn.write_marks()?;
        let mut tree = txn.write_tree()?;
        let mut dirty = txn.write_dirty()?;
        let root = tree.root();

        tree.setup(Path::parse("foo/bar/baz")?)?;
        tree.setup(Path::parse("foo/qux/quux")?)?;
        tree.setup(Path::parse("waldo")?)?;

        mark.set(
            &mut tree,
            &mut dirty,
            Path::parse("foo/qux/quux")?,
            Mark::Keep,
        )?;

        assert_eq!(
            HashSet::from([Path::parse("foo/qux/quux")?]),
            dirty_paths(&dirty, &tree)?
        );
        clear_dirty(&mut dirty)?;

        mark.set(&mut tree, &mut dirty, Path::parse("foo")?, Mark::Own)?;
        assert_eq!(
            HashSet::from([
                Path::parse("foo")?,
                Path::parse("foo/qux")?,
                Path::parse("foo/qux/quux")?,
                Path::parse("foo/bar")?,
                Path::parse("foo/bar/baz")?,
            ]),
            dirty_paths(&dirty, &tree)?
        );
        clear_dirty(&mut dirty)?;

        mark.set(&mut tree, &mut dirty, root, Mark::Keep)?;
        assert_eq!(
            HashSet::from([
                Path::parse("foo")?,
                Path::parse("foo/qux")?,
                Path::parse("foo/qux/quux")?,
                Path::parse("foo/bar")?,
                Path::parse("foo/bar/baz")?,
                Path::parse("waldo")?,
            ]),
            dirty_paths(&dirty, &tree)?
        );

        Ok(())
    }

    #[test]
    fn clear_marks_dirty() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let txn = fixture.db.begin_write()?;
        let mut mark = txn.write_marks()?;
        let mut tree = txn.write_tree()?;
        let mut dirty = txn.write_dirty()?;

        tree.setup(Path::parse("foo/bar/baz")?)?;
        tree.setup(Path::parse("foo/qux/quux")?)?;

        mark.set(&mut tree, &mut dirty, Path::parse("foo/qux")?, Mark::Keep)?;
        clear_dirty(&mut dirty)?;

        mark.clear(&mut tree, &mut dirty, Path::parse("foo/qux")?)?;
        assert_eq!(
            HashSet::from([Path::parse("foo/qux")?, Path::parse("foo/qux/quux")?,]),
            dirty_paths(&dirty, &tree)?
        );

        Ok(())
    }

    #[test]
    fn clear_marks_dirty_root() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let txn = fixture.db.begin_write()?;
        let mut mark = txn.write_marks()?;
        let mut tree = txn.write_tree()?;
        let mut dirty = txn.write_dirty()?;
        let root = tree.root();

        tree.setup(Path::parse("foo/bar/baz")?)?;
        tree.setup(Path::parse("qux/quux")?)?;

        mark.set(&mut tree, &mut dirty, root, Mark::Keep)?;
        clear_dirty(&mut dirty)?;

        mark.clear(&mut tree, &mut dirty, root)?;
        assert_eq!(
            HashSet::from([
                Path::parse("foo")?,
                Path::parse("foo/bar")?,
                Path::parse("foo/bar/baz")?,
                Path::parse("qux")?,
                Path::parse("qux/quux")?,
            ]),
            dirty_paths(&dirty, &tree)?
        );

        Ok(())
    }

    #[test]
    fn clear_doesnt_mark_dirty_if_ineffective() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let txn = fixture.db.begin_write()?;
        let mut mark = txn.write_marks()?;
        let mut tree = txn.write_tree()?;
        let mut dirty = txn.write_dirty()?;

        tree.setup(Path::parse("foo/bar/baz")?)?;
        tree.setup(Path::parse("foo/qux/quux")?)?;

        // nothing to clear
        mark.clear(&mut tree, &mut dirty, Path::parse("foo/qux")?)?;
        assert_eq!(HashSet::new(), dirty_paths(&dirty, &tree)?);

        Ok(())
    }

    #[test]
    fn set_doesnt_mark_dirty_if_ineffective() -> anyhow::Result<()> {
        let fixture = Fixture::setup()?;
        let txn = fixture.db.begin_write()?;
        let mut mark = txn.write_marks()?;
        let mut tree = txn.write_tree()?;
        let mut dirty = txn.write_dirty()?;

        tree.setup(Path::parse("foo/bar/baz")?)?;
        tree.setup(Path::parse("foo/qux/quux")?)?;

        // This changes nothing; mark is already default
        mark.set(
            &mut tree,
            &mut dirty,
            Path::parse("foo/qux")?,
            Mark::default(),
        )?;
        assert_eq!(HashSet::new(), dirty_paths(&dirty, &tree)?);

        Ok(())
    }
}
