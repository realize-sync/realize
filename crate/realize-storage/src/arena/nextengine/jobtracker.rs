use crate::types::PathId;
use crate::{JobId, StorageError};
use std::collections::HashMap;
use tokio_util::task::JoinMap;

/// Track processing jobs and associated information.
pub(super) struct JobTracker {
    job_map: HashMap<PathId, JobId>,
    join_map: JoinMap<PathId, Result<(), StorageError>>,
}

impl JobTracker {
    pub(super) fn new() -> Self {
        Self {
            job_map: HashMap::new(),
            join_map: JoinMap::new(),
        }
    }

    /// Cancel a specific job, if it is being processed.
    ///
    /// Return true if a job was cancelled
    pub(super) fn cancel(&mut self, pathid: PathId, jobid: JobId) -> bool {
        if self.is_processing(pathid, jobid) {
            self.cancel_for_path(pathid).is_some()
        } else {
            false
        }
    }

    /// Report the ids of all jobs being processed.
    pub(super) fn processing(&self) -> impl Iterator<Item = (PathId, JobId)> {
        self.job_map.iter().map(|(k, v)| (*k, *v))
    }

    /// Cancel any job processing `pathid`.
    ///
    /// Return the id of the job that was cancelled.
    pub(super) fn cancel_for_path(&mut self, pathid: PathId) -> Option<JobId> {
        let jobid = self.job_map.remove(&pathid);
        if jobid.is_some() && self.join_map.abort(&pathid) {
            jobid
        } else {
            None
        }
    }

    /// Checks whether a specific job is being processed.
    pub(super) fn is_processing(&self, pathid: PathId, id: JobId) -> bool {
        self.job_map.get(&pathid).is_some_and(|v| *v == id)
    }

    /// Schedule processing for the given job.
    ///
    /// Return the ID of the job that was just replaced, if any.
    pub(super) fn spawn<F>(&mut self, pathid: PathId, jobid: JobId, task: F) -> Option<JobId>
    where
        F: Future<Output = Result<(), StorageError>> + Send + 'static,
    {
        let replaced = self.job_map.insert(pathid, jobid);
        self.join_map.spawn(pathid, task);

        replaced
    }

    /// Wait for results from the next job.
    ///
    /// Results don't include cancellations.
    pub(super) async fn join_next(&mut self) -> Option<(PathId, JobId, Option<StorageError>)> {
        while let Some((pathid, result)) = self.join_map.join_next().await {
            if self.join_map.contains_key(&pathid) {
                // Task has already been replaced.
                continue;
            }

            let Some(jobid) = self.job_map.remove(&pathid) else {
                continue;
            };

            if result.as_ref().err().is_some_and(|err| err.is_cancelled()) {
                // Ignore cancellations
                continue;
            }

            let result = result.map_err(|e| e.into()).flatten();
            return Some((pathid, jobid, result.err()));
        }

        None
    }
}
