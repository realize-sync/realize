#![allow(refining_impl_trait)] // for capnp-rpc

use crate::output::{Output, StyledObjectExt};
use anyhow::Result;
use capnp::capability::Promise;
use console::StyledObject;
use core::fmt;
use indicatif::style::ProgressTracker;
use indicatif::{
    BinaryBytes, HumanDuration, MultiProgress, ProgressBar, ProgressDrawTarget, ProgressState,
    ProgressStyle,
};
use realize_core::rpc::control::control_capnp::job_status;
use realize_core::rpc::control::control_capnp::transfer;
use realize_core::rpc::control::control_capnp::transfer_notification;
use realize_core::rpc::control::control_capnp::{self, JobAction, TransferState};
use realize_types::{Arena, UnixTime};
use std::cell::RefCell;
use std::cmp;
use std::collections::BTreeMap;
use std::rc::Rc;
use std::time::{Duration, Instant};
use tokio::sync::watch;

pub(crate) mod cmd;

#[derive(Debug, Clone, Copy, Eq, PartialEq, Hash, Ord, PartialOrd)]
struct PathId(u64);

impl std::fmt::Display for PathId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Hash, Ord, PartialOrd)]
struct JobId(u64);

impl std::fmt::Display for JobId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

#[derive(Debug, Eq, PartialEq, Clone, Copy, Hash, clap::ValueEnum)]
pub(crate) enum TransferJobStatus {
    Pending,
    Cancelled,
    Failed,
    Download,
}

impl TransferJobStatus {
    fn as_str(&self) -> &'static str {
        match self {
            TransferJobStatus::Pending => "Pending",
            TransferJobStatus::Cancelled => "Cancelled",
            TransferJobStatus::Failed => "Failed",
            TransferJobStatus::Download => "Download",
        }
    }

    fn style<'a>(&self, output: &Output, text: &'a str) -> StyledObject<&'a str> {
        let styled = output.for_stdout(text);
        match self {
            TransferJobStatus::Pending | TransferJobStatus::Download => styled.progress(),
            TransferJobStatus::Cancelled => styled.error(),
            TransferJobStatus::Failed => styled.warn(),
        }
    }

    fn bar_style(&self, with_bytes: bool, retry: TransferRetry) -> ProgressStyle {
        let style = ProgressStyle::with_template(match (self, with_bytes) {
            (TransferJobStatus::Pending | TransferJobStatus::Download, false) => {
                "{prefix:>12.cyan.bold} {wide_msg}"
            }
            (TransferJobStatus::Failed, false) => "{prefix:>12.yellow.bold} {retry}{wide_msg}",
            (TransferJobStatus::Cancelled, false) => "{prefix:>12.red.bold} {wide_msg}",
            (TransferJobStatus::Pending | TransferJobStatus::Download, true) => {
                "{prefix:>12.cyan.bold} {percent:>3}% ({bytes}/{total_bytes}) {wide_msg}"
            }
            (TransferJobStatus::Failed, true) => {
                "{prefix:>12.yellow.bold} {percent:>3}% ({bytes}/{total_bytes}) {retry}{wide_msg}"
            }
            (TransferJobStatus::Cancelled, true) => {
                "{prefix:>12.red.bold} {percent:>3}% ({bytes}/{total_bytes}) {wide_msg}"
            }
        })
        .unwrap() // template strings are static and valid
        .progress_chars("=> ");
        if *self == TransferJobStatus::Failed {
            style.with_key("retry", RetryTracker::new(retry))
        } else {
            style
        }
    }
}

#[derive(Debug, Eq, PartialEq, Clone, Copy)]
enum TransferRetry {
    NotNeeded,
    Never,
    At(Instant),
    Unspecified,
}

impl TransferRetry {
    /// Retry after `duration` from now.
    fn after(duration: Duration) -> Self {
        if duration.is_zero() {
            TransferRetry::Unspecified
        } else {
            TransferRetry::At(Instant::now() + duration)
        }
    }

    /// Format the retry status relative to `now`.
    fn write_at(&self, now: Instant, w: &mut dyn fmt::Write) -> fmt::Result {
        match self {
            TransferRetry::At(deadline) => {
                let remaining = deadline.saturating_duration_since(now);
                if !remaining.is_zero() {
                    let rounded = if remaining.subsec_nanos() > 0 {
                        Duration::from_secs(remaining.as_secs().saturating_add(1))
                    } else {
                        remaining
                    };
                    write!(w, "retry in {:#} ", HumanDuration(rounded))?;
                } else {
                    w.write_str("will retry ")?;
                }
            }
            TransferRetry::Unspecified => {
                w.write_str("will retry ")?;
            }
            TransferRetry::NotNeeded | TransferRetry::Never => {}
        }

        Ok(())
    }
}

impl fmt::Display for TransferRetry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.write_at(Instant::now(), f)
    }
}

/// Tracks and formats the remaining retry duration for a progress bar.
#[derive(Clone)]
struct RetryTracker {
    retry: TransferRetry,
    now: Instant,
}

impl RetryTracker {
    fn new(retry: TransferRetry) -> Self {
        Self {
            retry,
            now: Instant::now(),
        }
    }
}

impl ProgressTracker for RetryTracker {
    fn clone_box(&self) -> Box<dyn ProgressTracker> {
        Box::new(self.clone())
    }

    fn tick(&mut self, _state: &ProgressState, now: Instant) {
        self.now = now;
    }

    fn reset(&mut self, _state: &ProgressState, now: Instant) {
        self.now = now;
    }

    fn write(&self, _state: &ProgressState, w: &mut dyn fmt::Write) {
        let _ = self.retry.write_at(self.now, w);
    }
}

/// File availability, in bytes.
#[derive(Debug, Eq, PartialEq, Clone, Copy)]
enum Availability {
    Unknown,
    Bytes { available: u64, total: u64 },
}
impl fmt::Display for Availability {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Availability::Bytes {
                available: avail,
                total,
            } if *total > 0 => {
                let percent = cmp::min(
                    ((*avail as f64) / (*total as f64) * 100.0).round() as u8,
                    100u8,
                );
                let total = BinaryBytes(*total);
                let avail = BinaryBytes(*avail);

                write!(f, " {percent:>3}% ({avail}/{total})")?;
            }
            _ => {}
        }

        Ok(())
    }
}

fn action_name(action: JobAction) -> &'static str {
    match action {
        JobAction::Download => "Download",
        JobAction::Verify => "Verify",
        JobAction::Repair => "Repair",
    }
}

/// Internal representation of a transfer job.
///
/// This is meant primarily for being displayed.
#[derive(Debug, Eq, PartialEq, Clone)]
struct TransferJob {
    arena: Arena,
    pathid: PathId,
    jobid: JobId,
    path: String,
    status: TransferJobStatus,
    action: Option<JobAction>,

    /// Whether this job will be retried.
    retry: TransferRetry,

    /// (available, total) bytes, if known
    availability: Availability,
}

impl TransferJob {
    /// Parse a job from a capnp message
    fn parse(job: control_capnp::job_info::Reader<'_>) -> Result<Self, capnp::Error> {
        let arena = Arena::from(job.get_arena()?.to_str()?);
        let path = job.get_job()?.get_path()?.to_str()?.to_string();
        let jobid = JobId(job.get_id());
        let pathid = PathId(job.get_pathid());
        let status = match job.get_state()? {
            TransferState::Idle | TransferState::Pending => {
                if job.get_failure_count() == 0 {
                    TransferJobStatus::Pending
                } else if job.get_backoff() == 0 {
                    TransferJobStatus::Cancelled
                } else {
                    TransferJobStatus::Failed
                }
            }
            TransferState::Running => TransferJobStatus::Download,
        };
        let retry = if job.get_failure_count() == 0 || job.get_state()? == TransferState::Running {
            TransferRetry::NotNeeded
        } else if job.get_backoff() == 0 {
            TransferRetry::Never
        } else {
            let backoff = UnixTime::from_secs(job.get_backoff());
            let now = UnixTime::now();

            if backoff > now {
                TransferRetry::after(backoff.duration_since(now))
            } else {
                TransferRetry::Unspecified
            }
        };
        let availability = if job.get_total_bytes() > 0 {
            Availability::Bytes {
                available: job.get_available_bytes(),
                total: job.get_total_bytes(),
            }
        } else {
            Availability::Unknown
        };

        Ok(Self {
            arena,
            jobid,
            pathid,
            path,
            status,
            action: None,
            retry,
            availability,
        })
    }

    /// Return the prefix label for this job.
    fn prefix(&self) -> &'static str {
        if self.status == TransferJobStatus::Download
            && let Some(action) = self.action
        {
            action_name(action)
        } else {
            self.status.as_str()
        }
    }

    /// Return the message (arena and path) for this job.
    fn message(&self) -> String {
        format!("[{}]/{}", self.arena, self.path)
    }

    /// Format the object for {Output}
    fn format(&self, output: &Output) -> String {
        format!(
            "{:>12}{} {}{}",
            self.status.style(output, self.prefix()),
            self.availability,
            self.retry,
            self.message(),
        )
    }

    /// Create a progress bar for the job and add it to `multi`.
    fn create_bar(&self, multi: &MultiProgress) -> ProgressBar {
        let bar = ProgressBar::with_draw_target(None, ProgressDrawTarget::hidden());
        let mut bar = multi.add(bar);
        self.update_bar(&mut bar);

        bar
    }

    /// Update the job's progress bar.
    fn update_bar(&self, bar: &mut ProgressBar) {
        if let Availability::Bytes { available, total } = &self.availability {
            bar.set_style(self.status.bar_style(true, self.retry));
            bar.set_length(*total);
            bar.set_position(*available);
        } else {
            bar.set_style(self.status.bar_style(false, self.retry));
            bar.unset_length();
        }
        bar.set_prefix(self.prefix());
        bar.set_message(self.message());
        if self.status == TransferJobStatus::Failed
            && matches!(self.retry, TransferRetry::At(deadline) if deadline > Instant::now())
        {
            bar.enable_steady_tick(Duration::from_millis(500));
        } else {
            bar.disable_steady_tick();
        }
    }
}

/// Available transfer jobs.
struct TransferJobs {
    jobs: BTreeMap<(Arena, PathId), TransferJob>,
}

impl TransferJobs {
    /// Parse a capnp list of jobs into a TransferJob.
    fn parse(
        list: capnp::struct_list::Reader<'_, control_capnp::job_info::Owned>,
    ) -> Result<Self, capnp::Error> {
        let mut jobs = BTreeMap::new();
        for i in 0..list.len() {
            let job = TransferJob::parse(list.get(i))?;
            jobs.insert((job.arena, job.pathid), job);
        }

        Ok(TransferJobs { jobs })
    }

    fn is_empty(&self) -> bool {
        self.jobs.is_empty()
    }

    fn contains_key(&self, key: &(Arena, PathId)) -> bool {
        self.jobs.contains_key(key)
    }

    /// Return all jobs, grouped by arena.
    fn iter(&self) -> impl Iterator<Item = &TransferJob> {
        self.jobs.values()
    }

    /// Remove a job.
    ///
    /// Returns true if a matching job was actually found and removed
    fn remove(&mut self, arena: Arena, pathid: PathId, jobid: JobId) -> bool {
        let key = (arena, pathid);
        if let Some(job) = self.jobs.get(&key)
            && job.jobid == jobid
        {
            self.jobs.remove(&key);

            true
        } else {
            false
        }
    }

    /// Get a [TransferJob] instance.
    ///
    /// Returns None if there is a job for `pathid` but its `jobid`
    /// doesn't match.
    fn get_mut(&mut self, arena: Arena, pathid: PathId, jobid: JobId) -> Option<&mut TransferJob> {
        let key = (arena, pathid);
        if let Some(existing) = self.jobs.get(&key)
            && existing.jobid == jobid
        {
            self.jobs.get_mut(&key)
        } else {
            None
        }
    }

    /// Add a job, but don't replace the current instance, if it matches..
    ///
    /// Return a reference to the [TransferJob] instance.
    fn add(&mut self, job: TransferJob) -> Option<&mut TransferJob> {
        let key = (job.arena, job.pathid);
        let keep = self.jobs.get(&key).is_some_and(|e| e.jobid == job.jobid);
        if !keep {
            self.jobs.insert(key.clone(), job);
        }

        self.jobs.get_mut(&key)
    }

    /// Add a job. Replace any existing job, even if it matches.
    ///
    /// Return a reference to the [TransferJob] instance.
    fn replace(&mut self, job: TransferJob) -> Option<&mut TransferJob> {
        let key = (job.arena, job.pathid);
        self.jobs.insert(key.clone(), job);

        self.jobs.get_mut(&key)
    }
}

// Fetch a specific job from `client`.
//
// The JobId must match.
async fn fetch_matching_job(
    client: &transfer::Client,
    arena: Arena,
    pathid: PathId,
    jobid: JobId,
) -> Result<Option<TransferJob>, capnp::Error> {
    let mut req = client.get_job_request();
    req.get().set_arena(arena.as_str());
    req.get().set_pathid(pathid.0);
    let res = req.send().promise.await?;
    let res = res.get()?;
    if res.has_job() {
        let job = res.get_job()?;
        if job.get_id() == jobid.0 {
            return Ok(Some(TransferJob::parse(res.get_job()?)?));
        }
    }

    Ok(None)
}

// Fetch a job for a patchfrom `client`.
async fn fetch_job(
    client: &transfer::Client,
    arena: Arena,
    pathid: PathId,
) -> Result<Option<TransferJob>, capnp::Error> {
    let mut req = client.get_job_request();
    req.get().set_arena(arena.as_str());
    req.get().set_pathid(pathid.0);
    let res = req.send().promise.await?;
    let res = res.get()?;
    if res.has_job() {
        return Ok(Some(TransferJob::parse(res.get_job()?)?));
    }

    Ok(None)
}

/// TransferServer::subscribe and use it to keep the [TransferJobs] up-to-date.
///
/// Returns a watcher that is updated whenever the [TransferJob]
/// instance is updated.
async fn subscribe(
    client: &transfer::Client,
    jobs: &Rc<RefCell<TransferJobs>>,
) -> anyhow::Result<watch::Receiver<()>> {
    let (tx, rx) = watch::channel(());
    let mut req = client.subscribe_request();
    req.get().set_subscriber(
        TransferJobsUpdater {
            client: client.clone(),
            jobs: Rc::clone(jobs),
            tx,
        }
        .as_client(),
    );
    req.send().promise.await?;

    Ok(rx)
}

/// A capnp TransferSubscriber that updates a [TransferJobs] instance.
struct TransferJobsUpdater {
    jobs: Rc<RefCell<TransferJobs>>,
    client: transfer::Client,
    tx: watch::Sender<()>,
}

impl TransferJobsUpdater {
    fn as_client(self) -> transfer::subscriber::Client {
        capnp_rpc::new_client(self)
    }

    /// Let watchers know that the job list has changed.
    fn notify_watchers(&self) {
        log::trace!("TransferSubscriber notify_watchers");
        let _ = self.tx.send(());
    }

    async fn modify_job(
        &self,
        arena: Arena,
        pathid: PathId,
        jobid: JobId,
        modify_fn: impl FnOnce(&mut TransferJob),
    ) -> Result<(), capnp::Error> {
        {
            let mut jobs_mut = self.jobs.borrow_mut();
            if let Some(job_mut) = jobs_mut.get_mut(arena, pathid, jobid) {
                modify_fn(job_mut);
                return Ok(());
            }
        }

        if let Some(fetched) = fetch_matching_job(&self.client, arena, pathid, jobid).await? {
            let mut jobs_mut = self.jobs.borrow_mut();
            if let Some(job_mut) = jobs_mut.add(fetched) {
                modify_fn(job_mut);
                return Ok(());
            }
        }
        Ok(())
    }

    async fn do_notify(
        &self,
        reader: transfer_notification::Reader<'_>,
    ) -> std::result::Result<(), capnp::Error> {
        use transfer_notification::Which;

        let arena = Arena::from(reader.get_arena()?.to_str()?);
        let pathid = PathId(reader.get_path_id());
        let jobid = JobId(reader.get_job_id());

        match reader.which()? {
            Which::Pending(_) => {
                log::trace!("TransferSubscriber RECV Pending {arena} {jobid}");
                self.modify_job(arena, pathid, jobid, |job_mut| {
                    job_mut.status = TransferJobStatus::Pending;
                    job_mut.action = None;
                    job_mut.retry = TransferRetry::NotNeeded;
                    self.notify_watchers();
                })
                .await?;
            }
            Which::Start(_) => {
                log::trace!("TransferSubscriber RECV Start {arena} {jobid}");
                self.modify_job(arena, pathid, jobid, |job_mut| {
                    job_mut.status = TransferJobStatus::Download;
                    job_mut.action = None;
                    job_mut.retry = TransferRetry::NotNeeded;
                    self.notify_watchers();
                })
                .await?;
            }
            Which::Stop(stop) => {
                log::trace!("TransferSubscriber RECV Stop {arena} {jobid}");
                match stop?.get_status()?.which()? {
                    job_status::Which::Done(_) => {
                        // TODO: report it as downloaded?
                        if self.jobs.borrow_mut().remove(arena, pathid, jobid) {
                            self.notify_watchers();
                        }
                    }
                    _ => {
                        // Reload to get failure_count and retry. The
                        // job may be gone or it may have been
                        // replaced.
                        if let Ok(Some(job)) = fetch_job(&self.client, arena, pathid).await {
                            self.jobs.borrow_mut().replace(job);
                            self.notify_watchers();
                        } else if self.jobs.borrow_mut().remove(arena, pathid, jobid) {
                            self.notify_watchers();
                        }
                    }
                }
            }
            Which::Idle(_) => {
                log::trace!("TransferSubscriber RECV Idle {arena} {jobid}");
                if self.jobs.borrow_mut().remove(arena, pathid, jobid) {
                    self.notify_watchers();
                }
            }
            Which::UpdateByteCount(update) => {
                let update = update?;
                log::trace!("TransferSubscriber RECV UpdateByteCount {arena} {jobid}");
                self.modify_job(arena, pathid, jobid, |job_mut| {
                    job_mut.availability = if update.get_total_bytes() > 0 {
                        Availability::Bytes {
                            available: update.get_current_bytes(),
                            total: update.get_total_bytes(),
                        }
                    } else {
                        Availability::Unknown
                    };
                    self.notify_watchers();
                })
                .await?;
            }
            Which::UpdateAction(update) => {
                let update = update?;
                let action = update.get_action()?;
                log::trace!("TransferSubscriber RECV UpdateAction {arena} {jobid}");
                self.modify_job(arena, pathid, jobid, |job_mut| {
                    if job_mut.status == TransferJobStatus::Download {
                        job_mut.action = Some(action);
                    }
                    self.notify_watchers();
                })
                .await?;
            }
        };

        Ok(())
    }
}

impl transfer::subscriber::Server for TransferJobsUpdater {
    fn reset(self: Rc<Self>, _: transfer::subscriber::ResetParams) -> Promise<(), capnp::Error> {
        Promise::from_future(async move {
            log::trace!("TransferSubscriber RECV RESET");

            let res = self.client.all_jobs_request().send().promise.await?;
            let mut jobs = TransferJobs::parse(res.get()?.get_jobs()?)?;
            std::mem::swap(&mut jobs, &mut self.jobs.borrow_mut());
            self.notify_watchers();

            Ok(())
        })
    }

    fn notify(
        self: Rc<Self>,
        params: transfer::subscriber::NotifyParams,
    ) -> Promise<(), capnp::Error> {
        Promise::from_future(async move {
            let reader = params.get()?.get_notification()?;
            if let Err(err) = self.do_notify(reader).await {
                log::error!("TransferSubscriber::notify failed: {err:?}");
                return Err(err);
            }

            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::output::OutputMode;
    use crate::testing::{OutputFixture, forced_style};
    use indicatif::{InMemoryTerm, TermLike};

    fn make_job(status: TransferJobStatus) -> TransferJob {
        TransferJob {
            arena: Arena::from("myarena"),
            pathid: PathId(1),
            jobid: JobId(10),
            path: "dir/foo".to_string(),
            status,
            action: None,
            retry: TransferRetry::NotNeeded,
            availability: Availability::Unknown,
        }
    }

    fn render_bar(job: &TransferJob) -> String {
        let term = InMemoryTerm::new(24, 80);
        let multi =
            MultiProgress::with_draw_target(ProgressDrawTarget::term_like(Box::new(term.clone())));
        let bar = job.create_bar(&multi);
        let contents = term.contents();
        bar.abandon();
        contents
    }

    fn render_list(job: &TransferJob) -> anyhow::Result<String> {
        let mut fixture = OutputFixture::setup(OutputMode::Normal)?;
        fixture.output.set_stdout_style(false);
        Ok(job.format(&fixture.output))
    }

    #[test]
    fn format_and_bar_consistent_pending() -> anyhow::Result<()> {
        let job = make_job(TransferJobStatus::Pending);
        let expected = "     Pending [myarena]/dir/foo";

        assert_eq!(render_list(&job)?, expected);
        assert_eq!(render_bar(&job), expected);

        Ok(())
    }

    #[test]
    fn format_and_bar_consistent_download_with_bytes() -> anyhow::Result<()> {
        let mut job = make_job(TransferJobStatus::Download);
        job.availability = Availability::Bytes {
            available: 1024 * 1024,
            total: 4 * 1024 * 1024,
        };
        let expected = "    Download  25% (1.00 MiB/4.00 MiB) [myarena]/dir/foo";

        assert_eq!(render_list(&job)?, expected);
        assert_eq!(render_bar(&job), expected);

        Ok(())
    }

    #[test]
    fn format_and_bar_consistent_download_with_action() -> anyhow::Result<()> {
        let mut job = make_job(TransferJobStatus::Download);
        job.action = Some(JobAction::Verify);
        job.availability = Availability::Bytes {
            available: 0,
            total: 2 * 1024 * 1024,
        };
        let expected = "      Verify   0% (0 B/2.00 MiB) [myarena]/dir/foo";

        assert_eq!(render_list(&job)?, expected);
        assert_eq!(render_bar(&job), expected);

        Ok(())
    }

    #[test]
    fn format_and_bar_consistent_failed_retry_after() -> anyhow::Result<()> {
        let mut job = make_job(TransferJobStatus::Failed);
        job.retry = TransferRetry::after(Duration::from_secs(300));
        let expected = "      Failed retry in 5m [myarena]/dir/foo";

        assert_eq!(render_list(&job)?, expected);
        assert_eq!(render_bar(&job), expected);

        Ok(())
    }

    #[test]
    fn format_and_bar_consistent_failed_will_retry_with_bytes() -> anyhow::Result<()> {
        let mut job = make_job(TransferJobStatus::Failed);
        job.retry = TransferRetry::Unspecified;
        job.availability = Availability::Bytes {
            available: 512 * 1024,
            total: 1024 * 1024,
        };
        let expected = "      Failed  50% (512.00 KiB/1.00 MiB) will retry [myarena]/dir/foo";

        assert_eq!(render_list(&job)?, expected);
        assert_eq!(render_bar(&job), expected);

        Ok(())
    }

    #[test]
    fn format_and_bar_consistent_cancelled_with_bytes() -> anyhow::Result<()> {
        let mut job = make_job(TransferJobStatus::Cancelled);
        job.retry = TransferRetry::Never;
        job.availability = Availability::Bytes {
            available: 4 * 1024 * 1024,
            total: 4 * 1024 * 1024,
        };
        let expected = "   Cancelled 100% (4.00 MiB/4.00 MiB) [myarena]/dir/foo";

        assert_eq!(render_list(&job)?, expected);
        assert_eq!(render_bar(&job), expected);

        Ok(())
    }

    #[test]
    fn format_styled_output() -> anyhow::Result<()> {
        let fixture = OutputFixture::setup(OutputMode::Normal)?;

        let pending = make_job(TransferJobStatus::Pending);
        let mut failed = make_job(TransferJobStatus::Failed);
        failed.retry = TransferRetry::after(Duration::from_secs(30));
        failed.availability = Availability::Bytes {
            available: 1024 * 1024,
            total: 4 * 1024 * 1024,
        };
        let mut cancelled = make_job(TransferJobStatus::Cancelled);
        cancelled.retry = TransferRetry::Never;

        fixture.output.print_info(pending.format(&fixture.output));
        fixture.output.print_info(failed.format(&fixture.output));
        fixture.output.print_info(cancelled.format(&fixture.output));

        fixture.expected.write_line(&format!(
            "{:>12} [myarena]/dir/foo",
            forced_style("Pending").cyan().bold()
        ))?;
        fixture.expected.write_line(&format!(
            "{:>12}  25% (1.00 MiB/4.00 MiB) retry in 30s [myarena]/dir/foo",
            forced_style("Failed").yellow().bold()
        ))?;
        fixture.expected.write_line(&format!(
            "{:>12} [myarena]/dir/foo",
            forced_style("Cancelled").red().bold()
        ))?;

        assert_eq!(fixture.expected(), fixture.actual());

        Ok(())
    }

    #[test]
    fn update_bar_updates_and_clears_retry() -> anyhow::Result<()> {
        let term = InMemoryTerm::new(24, 80);
        let multi =
            MultiProgress::with_draw_target(ProgressDrawTarget::term_like(Box::new(term.clone())));

        let mut job = make_job(TransferJobStatus::Download);
        let mut bar = job.create_bar(&multi);
        assert_eq!(term.contents(), "    Download [myarena]/dir/foo");

        job.status = TransferJobStatus::Failed;
        job.retry = TransferRetry::after(Duration::from_secs(300));
        job.availability = Availability::Bytes {
            available: 1024 * 1024,
            total: 4 * 1024 * 1024,
        };
        job.update_bar(&mut bar);
        assert_eq!(
            term.contents(),
            "      Failed  25% (1.00 MiB/4.00 MiB) retry in 5m [myarena]/dir/foo"
        );

        job.status = TransferJobStatus::Pending;
        job.retry = TransferRetry::NotNeeded;
        job.update_bar(&mut bar);
        assert_eq!(
            term.contents(),
            "     Pending  25% (1.00 MiB/4.00 MiB) [myarena]/dir/foo"
        );

        bar.abandon();
        Ok(())
    }

    #[test]
    fn availability_zero_total_displays_empty() -> anyhow::Result<()> {
        let avail = Availability::Bytes {
            available: 0,
            total: 0,
        };
        assert_eq!(avail.to_string(), "");

        Ok(())
    }

    #[test]
    fn transfer_retry_write_at_countdown() -> anyhow::Result<()> {
        let start = Instant::now();
        let retry = TransferRetry::At(start + Duration::from_secs(30));

        let format_at = |r: TransferRetry, at: Instant| -> anyhow::Result<String> {
            let mut s = String::new();
            r.write_at(at, &mut s)?;
            Ok(s)
        };

        assert_eq!(format_at(retry, start)?, "retry in 30s ");
        assert_eq!(
            format_at(retry, start + Duration::from_secs(10))?,
            "retry in 20s "
        );
        assert_eq!(
            format_at(retry, start + Duration::from_millis(29_500))?,
            "retry in 1s "
        );
        assert_eq!(
            format_at(retry, start + Duration::from_secs(30))?,
            "will retry "
        );
        assert_eq!(
            format_at(retry, start + Duration::from_secs(60))?,
            "will retry "
        );
        assert_eq!(format_at(TransferRetry::Unspecified, start)?, "will retry ");
        assert_eq!(format_at(TransferRetry::NotNeeded, start)?, "");
        assert_eq!(format_at(TransferRetry::Never, start)?, "");

        Ok(())
    }

    #[tokio::test]
    async fn bar_refreshes_retry_countdown() -> anyhow::Result<()> {
        let term = InMemoryTerm::new(24, 80);
        let multi =
            MultiProgress::with_draw_target(ProgressDrawTarget::term_like(Box::new(term.clone())));

        let mut job = make_job(TransferJobStatus::Failed);
        job.retry = TransferRetry::after(Duration::from_millis(1500));
        let bar = job.create_bar(&multi);

        assert_eq!(term.contents(), "      Failed retry in 2s [myarena]/dir/foo");

        let wait_for = |expected: &str| {
            let term = term.clone();
            let expected = expected.to_string();
            async move {
                tokio::time::timeout(Duration::from_secs(3), async {
                    while term.contents() != expected {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                })
                .await
                .map_err(|_| {
                    anyhow::anyhow!(
                        "timed out waiting for {:?}, got {:?}",
                        expected,
                        term.contents()
                    )
                })
            }
        };

        wait_for("      Failed retry in 1s [myarena]/dir/foo").await?;
        wait_for("      Failed will retry [myarena]/dir/foo").await?;

        bar.abandon();
        Ok(())
    }
}
