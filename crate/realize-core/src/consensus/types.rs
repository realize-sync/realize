use realize_storage::{JobId, JobStatus, PathId};
use realize_types::Arena;

/// States of jobs handled by [Transfer].
///
/// An unknown job is in state `Idle`.
///
/// When a job is picked up, it is immediately reported as `Pending`
/// and remains in that state while waiting to be processed.
///
/// If a pending job is dropped, such as when change to the database
/// made the job unnecessary, the previously pending job is reported
/// as `Idle`.
///
/// `Idle` is the default state; or both the start and end state.
///
/// Valid state transitions:
/// - `Idle` -> `Pending`
/// - `Pending` -> `Idle`
/// - `Pending` -> `Start`
/// - `Start` -> `Idle`
#[derive(Debug, Clone, PartialEq, Eq, Copy)]
pub enum TransferState {
    Idle,
    Pending,
    Running,
}

/// Notifications broadcast by [Transfer].
///
/// When a job is picked up, it is immediately reported as `Pending`
/// and remains in that state while waiting to be processed.
///
/// UpdateAction` and `UpdateByteCount` aren't really state
/// transitions. They're only sent while in `Running` state, so may
/// appear any time between `Start` and `Stop`.
#[derive(Debug, Clone, PartialEq)]
pub enum TransferNotification {
    /// Report a new job, in [TransferState::Pending] state.
    Pending {
        arena: Arena,
        job_id: JobId,
        pathid: PathId,
    },

    /// Report a new job, in [TransferState::Idle] state.
    Idle {
        arena: Arena,
        job_id: JobId,
        pathid: PathId,
    },

    /// Start processing a pending job, entering the [TransferState::Running] state.
    Start {
        arena: Arena,
        job_id: JobId,
        pathid: PathId,
    },

    /// Stop processing the job, entering the [TransferState::Idle].
    ///
    /// [JobStatus] specifies the new status of the job.
    Stop {
        arena: Arena,
        job_id: JobId,
        pathid: PathId,
        status: JobStatus,
    },

    /// Report a specific action taken by the job while in
    /// [TransferState::Running] state.
    ///
    /// Any byte count progress previously reported should be
    /// considered invalid after this notification and until the next
    /// byte count update.
    UpdateAction {
        arena: Arena,
        job_id: JobId,
        pathid: PathId,
        action: JobAction,
    },

    /// Report bytecount update, such as for a copy or a download job while
    /// in [TransferState::Running] state.
    ///
    /// Not all jobs emit such updates.
    UpdateByteCount {
        arena: Arena,
        job_id: JobId,
        pathid: PathId,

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
            TransferNotification::Pending { arena, .. } => *arena,
            TransferNotification::Idle { arena, .. } => *arena,
            TransferNotification::Start { arena, .. } => *arena,
            TransferNotification::Stop { arena, .. } => *arena,
            TransferNotification::UpdateByteCount { arena, .. } => *arena,
            TransferNotification::UpdateAction { arena, .. } => *arena,
        }
    }
    pub fn job_id(&self) -> JobId {
        match self {
            TransferNotification::Pending { job_id, .. } => *job_id,
            TransferNotification::Idle { job_id, .. } => *job_id,
            TransferNotification::Start { job_id, .. } => *job_id,
            TransferNotification::Stop { job_id, .. } => *job_id,
            TransferNotification::UpdateByteCount { job_id, .. } => *job_id,
            TransferNotification::UpdateAction { job_id, .. } => *job_id,
        }
    }
    pub fn pathid(&self) -> PathId {
        match self {
            TransferNotification::Pending { pathid, .. } => *pathid,
            TransferNotification::Idle { pathid, .. } => *pathid,
            TransferNotification::Start { pathid, .. } => *pathid,
            TransferNotification::Stop { pathid, .. } => *pathid,
            TransferNotification::UpdateByteCount { pathid, .. } => *pathid,
            TransferNotification::UpdateAction { pathid, .. } => *pathid,
        }
    }
}

/// An specific action taken by a job.
#[derive(Clone, Copy, Eq, PartialEq, Debug)]
pub enum JobAction {
    Download,
    Verify,
    Repair,
}
