use realize_core::consensus::types::{JobAction, JobProgress};
use realize_storage::{Job, JobId};
use realize_types::Arena;
use std::sync::Arc;

/// Notifications broadcast by transfer.
#[derive(Debug, Clone, PartialEq)]
pub enum TransferNotification {
    /// Report a new job, in state [JobProgress::Pending].
    New {
        arena: Arena,
        job_id: JobId,
        job: Arc<Job>,
    },

    /// Start processing a pending job, which enters state
    /// [JobProgress::Running].
    Start { arena: Arena, job_id: JobId },

    /// Stop processing the job. [JobProgress] specifies the new job
    /// status, which might be a final status..
    Stop {
        arena: Arena,
        job_id: JobId,
        progress: JobProgress,
    },

    /// Report a specific action taken by the job.
    ///
    /// Any byte count progress previously reported should be
    /// considered invalid after this notification and until the next
    /// byte count update.
    UpdateAction {
        arena: Arena,
        job_id: JobId,
        action: JobAction,
    },

    /// Report bytecount update, such as for a copy or a download job.
    ///
    /// Not all jobs emit such updates.
    UpdateByteCount {
        arena: Arena,
        job_id: JobId,

        /// Current number of bytes.
        ///
        /// The first such update normally, but not necessarily has
        /// current_bytes set to 0.
        ///
        /// This value normally but not necessarily increases.
        current_bytes: u64,

        /// Total (expected) number of bytes.
        ///
        /// This value is normally, but not necessarily stable.
        total_bytes: u64,
    },
}

impl TransferNotification {
    /// A globally-unique identifier for the job.
    pub fn global_job_id(&self) -> (Arena, JobId) {
        (self.arena(), self.job_id())
    }

    pub fn arena(&self) -> Arena {
        match self {
            TransferNotification::New { arena, .. } => *arena,
            TransferNotification::Start { arena, .. } => *arena,
            TransferNotification::Stop { arena, .. } => *arena,
            TransferNotification::UpdateByteCount { arena, .. } => *arena,
            TransferNotification::UpdateAction { arena, .. } => *arena,
        }
    }

    pub fn job_id(&self) -> JobId {
        match self {
            TransferNotification::New { job_id, .. } => *job_id,
            TransferNotification::Start { job_id, .. } => *job_id,
            TransferNotification::Stop { job_id, .. } => *job_id,
            TransferNotification::UpdateByteCount { job_id, .. } => *job_id,
            TransferNotification::UpdateAction { job_id, .. } => *job_id,
        }
    }
}
