use crate::output::{Output, StyledObjectExt};
use anyhow::Result;
use console::StyledObject;
use core::fmt;
use indicatif::{HumanBytes, HumanDuration};
use realize_core::rpc::control::control_capnp::{self, TransferState};
use realize_types::{Arena, UnixTime};
use std::time::Duration;

pub(crate) mod cmd;

/// Internal representation of a transfer job.
///
/// This is meant primarily for being displayed.
#[derive(Debug, Eq, PartialEq, Clone)]
struct TransferJob {
    arena: Arena,
    path: String,
    status: TransferJobStatus,

    /// Whether this job will be retried.
    retry: TransferRetry,

    /// (available, total) bytes, if known
    availability: Availability,
}

#[derive(Debug, Eq, PartialEq, Clone, Copy, Hash, clap::ValueEnum)]
pub(crate) enum TransferJobStatus {
    Pending,
    Cancelled,
    Failed,
    Download,
}

impl TransferJobStatus {
    fn format(&self, output: &Output) -> StyledObject<&str> {
        match self {
            TransferJobStatus::Pending => output.for_stdout("Pending").progress(),
            TransferJobStatus::Cancelled => output.for_stdout("Cancelled").error(),
            TransferJobStatus::Failed => output.for_stdout("Failed").warn(),
            TransferJobStatus::Download => output.for_stdout("Download").progress(),
        }
    }
}

#[derive(Debug, Eq, PartialEq, Clone, Copy)]
enum TransferRetry {
    NotNeeded,
    Never,
    After(Duration),
    Unspecified,
}

impl fmt::Display for TransferRetry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TransferRetry::After(duration) => {
                write!(f, " retry after {}", HumanDuration(*duration))?;
            }
            TransferRetry::Unspecified => {
                f.write_str(" will retry")?;
            }
            _ => {}
        }

        Ok(())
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
            } => {
                let percent = (avail * 100) / total;
                let total = HumanBytes(*total);
                let avail = HumanBytes(*avail);

                write!(f, " {percent:>3}% [{avail}/{total}]")?;
            }
            Availability::Unknown => {}
        }

        Ok(())
    }
}

impl TransferJob {
    /// Parse a job from a capnp message
    fn parse(job: control_capnp::job_info::Reader<'_>) -> Result<Self> {
        let arena = Arena::from(job.get_arena()?.to_str()?);
        let path = job.get_job()?.get_path()?.to_str()?.to_string();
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
                TransferRetry::After(backoff.duration_since(now))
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
            path,
            status,
            retry,
            availability,
        })
    }

    /// Format the object for {Output}
    fn format(&self, output: &Output) -> String {
        format!(
            "{:<9} [{}]/{}{}{}",
            self.status.format(output),
            self.arena,
            self.path,
            self.retry,
            self.availability,
        )
    }
}
