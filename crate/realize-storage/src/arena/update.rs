use crate::arena::db::{ArenaDatabase, ArenaWriteTransaction};
use crate::arena::index::{self};
use crate::{Notification, StorageError};
use realize_types::Peer;
use std::sync::Arc;

/// Apply `notification` to the given database.
///
/// The notification must be meant for this arena.
#[cfg(test)]
pub(crate) fn apply(
    db: &Arc<ArenaDatabase>,
    peer: Peer,
    notification: Notification,
) -> Result<(), StorageError> {
    let txn = db.begin_write()?;
    apply_in_txn(db, txn, peer, notification)
}

/// Apply `notification` to the given database asynchronously.
///
/// The notification must be meant for this arena.
pub(crate) async fn apply_async(
    db: &Arc<ArenaDatabase>,
    peer: Peer,
    notification: Notification,
) -> Result<(), StorageError> {
    db.write_with({
        let db = Arc::clone(db);
        move |txn| apply_in_txn(&db, txn, peer, notification)
    })
    .await
}

fn apply_in_txn(
    db: &ArenaDatabase,
    txn: ArenaWriteTransaction,
    peer: Peer,
    notification: Notification,
) -> Result<(), StorageError> {
    let tag = db.tag();
    log::trace!("[{tag}]@{peer} Notification: {notification:?}",);
    // UnrealCache::update, is responsible for dispatching properly
    assert_eq!(db.arena(), notification.arena());

    {
        let mut tree = txn.write_tree()?;
        let mut peers = txn.write_peers()?;
        let mut cache = txn.write_cache()?;
        let mut blobs = txn.write_blobs()?;
        let mut dirty = txn.write_dirty()?;
        if let Some(index) = notification.index() {
            peers.update_last_seen_notification(peer, index)?;
        }
        match notification {
            Notification::Add {
                path,
                mtime,
                size,
                hash,
                ..
            } => cache.notify_added(
                &mut tree, &mut blobs, &mut dirty, peer, path, mtime, size, hash,
            )?,
            Notification::Replace {
                path,
                mtime,
                size,
                hash,
                old_hash,
                ..
            } => {
                cache.notify_replaced(
                    &mut tree, &mut blobs, &mut dirty, peer, &path, mtime, size, &hash, &old_hash,
                )?;
            }

            Notification::Remove { path, old_hash, .. } => {
                cache.notify_dropped_or_removed(
                    &mut tree, &mut blobs, &mut dirty, peer, &path, &old_hash, false,
                )?;
            }
            Notification::Drop { path, old_hash, .. } => cache.notify_dropped_or_removed(
                &mut tree, &mut blobs, &mut dirty, peer, path, &old_hash, true,
            )?,
            Notification::CatchupStart(_) => cache.catchup_start(peer)?,
            Notification::Catchup {
                path,
                mtime,
                size,
                hash,
                ..
            } => cache.catchup(
                &mut tree, &mut blobs, &mut dirty, peer, path, mtime, size, hash,
            )?,
            Notification::CatchupComplete { .. } => {
                cache.catchup_complete(&mut tree, &mut blobs, &mut dirty, peer)?
            }
            Notification::Connected { uuid, .. } => peers.connected(peer, uuid)?,
            Notification::Branch {
                source, dest, hash, ..
            } => {
                let mut history = txn.write_history()?;
                if index::branch(
                    &mut cache,
                    &mut tree,
                    &mut blobs,
                    &mut history,
                    &mut dirty,
                    &source,
                    &dest,
                    &hash,
                )? {
                    log::debug!("[{tag}] branched {source} {hash} -> {dest}");
                } else {
                    log::debug!("[{tag}] rejected: branch {source} {hash} -> {dest}")
                }
            }
            Notification::Rename {
                source, dest, hash, ..
            } => {
                let mut history = txn.write_history()?;
                if index::rename(
                    &mut cache,
                    &mut tree,
                    &mut blobs,
                    &mut history,
                    &mut dirty,
                    &source,
                    &dest,
                    &hash,
                )? {
                    log::debug!("[{tag}] renamed {source} {hash} -> {dest}");
                } else {
                    log::debug!(
                        "[{tag}] rejected:
  rename {source} {hash} -> {dest}"
                    )
                }
            }
        }
    }
    txn.commit()?;
    Ok(())
}
