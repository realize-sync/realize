use crate::global::types::{ArenaTableEntry, PathTableEntry};
use crate::types::PathId;
use crate::utils::holder::Holder;
use crate::{Inode, StorageError};
use redb::{ReadOnlyTable, ReadableDatabase, Table, TableDefinition};
use std::sync::Arc;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::task::{self, JoinError};

/// Track current pathid range for each arena.
///
/// The current pathid is the last pathid that was allocated for the
/// arena.
///
/// Key: ()
/// Value: (PathId, PathId) (last pathid allocated, end of range)
const PATHID_RANGE_TABLE: TableDefinition<(), (PathId, PathId)> =
    TableDefinition::new("pathid_range");

/// Store arena definitions.
///
/// Key: arena name
/// Value: ArenaTableEntry
const ARENA_TABLE: TableDefinition<&str, Holder<ArenaTableEntry>> = TableDefinition::new("arena");

/// Tracks mapping of pathid to path and mtime for global directories
/// (non-arena).
///
/// This table stores the path and modification time for the root
/// pathid (1) as well as any intermediate directories, if arenas
/// contain slashes. (For example, if the arena is "documents/letters"
/// the intermediate directory "documents" is in path_table, but
/// "letters" isn't because it's an arena root and is in the arena
/// table.)
///
/// Key: &str (path or "" for root)
/// Value: PathTableEntry (pathid  and mtime)
const PATH_TABLE: TableDefinition<Inode, Holder<PathTableEntry>> = TableDefinition::new("path");

pub(crate) struct GlobalDatabase {
    db: redb::Database,

    /// An async semaphore that can be used to guard access to write
    /// transactions.
    ///
    /// Systematically locking this semaphore in async code before
    /// spawning a task on a blocking thread limits the number of
    /// threads blocked waiting to get write access to the database.
    write_sem: Arc<Semaphore>,
}

impl GlobalDatabase {
    pub fn new(db: redb::Database) -> Result<Arc<Self>, StorageError> {
        let txn = db.begin_write()?;
        {
            // Create tables so they can safely be queried in read
            // transactions in an empty database.
            txn.open_table(ARENA_TABLE)?;
            txn.open_table(PATHID_RANGE_TABLE)?;
            txn.open_table(PATH_TABLE)?;
        }
        txn.commit()?;

        Ok(Arc::new(Self {
            db,
            write_sem: Arc::new(Semaphore::new(1)),
        }))
    }

    /// Run blocking code that is given a write transaction.
    ///
    /// Using this helper instead of spawning blocking tasks avoids
    /// ending up with many blocking threads waiting for a write
    /// transaction. There is going to be at most one blocking thread
    /// used by callers of this helper at a time waiting for a write
    /// transaction.
    pub async fn write_with<T, F, E>(self: &Arc<Self>, task: F) -> Result<T, E>
    where
        F: FnOnce(GlobalWriteTransaction) -> Result<T, E>,
        F: Sync + Send + 'static,
        T: Send + 'static,
        E: From<JoinError> + From<StorageError> + Send + 'static,
    {
        let this = Arc::clone(&self);
        let write_sem = Arc::clone(&self.write_sem);
        let permit = write_sem.acquire_owned().await.unwrap();
        Ok(task::spawn_blocking(move || {
            let txn = GlobalWriteTransaction {
                inner: this
                    .db
                    .begin_write()
                    .map_err(|err| StorageError::from(err))?,
                permit: Some(permit),
            };

            task(txn)
        })
        .await??)
    }

    /// Run blocking code that is given a read transaction.
    #[allow(dead_code)]
    pub async fn read_with<T, F>(self: &Arc<Self>, task: F) -> Result<T, StorageError>
    where
        F: FnOnce(GlobalReadTransaction) -> Result<T, StorageError>,
        F: Sync + Send + 'static,
        T: Send + 'static,
    {
        let this = Arc::clone(&self);
        Ok(task::spawn_blocking(move || {
            let txn = this.begin_read()?;
            task(txn)
        })
        .await??)
    }

    /// Start a write transaction.
    ///
    /// This function waits to get a lock on the database, as there
    /// can only be one write transaction at a time. Use it carefully
    /// and commit or abort the transaction as soon as possible.
    ///
    /// When calling from async code, prefer calling `write_with`
    /// rather than spawning work on a blocking thread.
    #[allow(dead_code)]
    pub fn begin_write(&self) -> Result<GlobalWriteTransaction, StorageError> {
        Ok(GlobalWriteTransaction {
            inner: self.db.begin_write()?,
            permit: None,
        })
    }

    /// Start a read transaction.
    ///
    /// When calling from async code, prefer calling `read_with`
    /// is more convenient than spawning work on a blocking thread.
    #[allow(dead_code)]
    pub fn begin_read(&self) -> Result<GlobalReadTransaction, StorageError> {
        Ok(GlobalReadTransaction {
            inner: self.db.begin_read()?,
        })
    }
}

pub struct GlobalWriteTransaction {
    inner: redb::WriteTransaction,
    permit: Option<OwnedSemaphorePermit>,
}

impl GlobalWriteTransaction {
    /// Commit the changes.
    pub fn commit(self) -> Result<(), StorageError> {
        self.inner.commit()?;
        drop(self.permit);

        Ok(())
    }

    pub fn arena_table<'txn>(
        &'txn self,
    ) -> Result<Table<'txn, &'static str, Holder<'static, ArenaTableEntry>>, StorageError> {
        Ok(self.inner.open_table(ARENA_TABLE)?)
    }

    pub fn pathid_range_table<'txn>(
        &'txn self,
    ) -> Result<Table<'txn, (), (PathId, PathId)>, StorageError> {
        Ok(self.inner.open_table(PATHID_RANGE_TABLE)?)
    }

    pub fn path_table<'txn>(
        &'txn self,
    ) -> Result<Table<'txn, Inode, Holder<'static, PathTableEntry>>, StorageError> {
        Ok(self.inner.open_table(PATH_TABLE)?)
    }
}

pub struct GlobalReadTransaction {
    inner: redb::ReadTransaction,
}

impl GlobalReadTransaction {
    #[allow(dead_code)]
    pub fn arena_table(
        &self,
    ) -> Result<ReadOnlyTable<&'static str, Holder<'static, ArenaTableEntry>>, StorageError> {
        Ok(self.inner.open_table(ARENA_TABLE)?)
    }
}
