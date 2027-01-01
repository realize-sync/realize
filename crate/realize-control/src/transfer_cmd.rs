use core::fmt;
use std::collections::HashSet;
use std::time::Duration;

use crate::output::{Output, OutputMode, StyledObjectExt};
use anyhow::Result;
use console::StyledObject;
use indicatif::{HumanBytes, HumanDuration};
use realize_core::rpc::control::client;
use realize_core::rpc::control::control_capnp::{self, TransferState};
use realize_types::{Arena, Path, UnixTime};

/// Execute the transfer start command
pub(crate) async fn execute_transfer_start(
    control: &control_capnp::control::Client,
    output: &Output,
) -> Result<i32> {
    let transfer = client::get_transfer(&control).await?;
    transfer.start_request().send().promise.await?;
    output.print_success("OK", "Transfer started");

    Ok(0)
}

/// Execute the transfer stop command
pub(crate) async fn execute_transfer_stop(
    control: &control_capnp::control::Client,
    output: &Output,
) -> Result<i32> {
    let transfer = client::get_transfer(&control).await?;
    transfer.shutdown_request().send().promise.await?;
    output.print_success("OK", "Transfer stopped");

    Ok(0)
}

/// Execute the transfer is_running command
pub(crate) async fn execute_transfer_is_running(
    control: &control_capnp::control::Client,
    output: &Output,
) -> Result<i32> {
    let transfer = client::get_transfer(&control).await?;
    let is_running_result = transfer.is_running_request().send().promise.await?;
    let is_running = is_running_result.get()?.get_running();
    output.print_info(format!("{}", is_running));
    if output.mode() == OutputMode::Quiet {
        if is_running { Ok(0) } else { Ok(10) }
    } else {
        Ok(0)
    }
}

/// Execute the transfer reset command
pub(crate) async fn execute_transfer_reset(
    control: &control_capnp::control::Client,
    path: &str,
    output: &Output,
) -> Result<i32> {
    let (arena, path) = parse_arena_path(path)?;
    let transfer = client::get_transfer(control).await?;
    let mut request = transfer.reset_job_request();
    request.get().set_arena(arena);
    request.get().set_path(path.as_str());
    let res = request.send().promise.await?;
    if res.get()?.get_found() {
        output.print_success("OK", format!("Transfer job reset"));
        Ok(0)
    } else {
        output.print_error(format!("No transfer job"));
        Ok(1)
    }
}

/// Execute the transfer cancel command
pub(crate) async fn execute_transfer_cancel(
    control: &control_capnp::control::Client,
    path: &str,
    output: &Output,
) -> Result<i32> {
    let (arena, path) = parse_arena_path(path)?;
    let transfer = client::get_transfer(control).await?;
    let mut request = transfer.cancel_job_request();
    request.get().set_arena(arena);
    request.get().set_path(path.as_str());
    let res = request.send().promise.await?;
    if res.get()?.get_found() {
        output.print_success("OK", format!("Transfer job cancelled"));
        Ok(0)
    } else {
        output.print_error(format!("No transfer job"));
        Ok(1)
    }
}

/// Parse a transfer job path in the format `"[{arena}]/{path}"`.
fn parse_arena_path(input: &str) -> Result<(&str, Path)> {
    let Some(rest) = input.strip_prefix('[') else {
        anyhow::bail!("Invalid path '{input}': expected format '[arena]/path'");
    };
    let Some((arena, path)) = rest.split_once("]/") else {
        anyhow::bail!("Invalid path '{input}': expected format '[arena]/path'");
    };
    if arena.is_empty() || arena.contains(['[', ']', '/']) || path.is_empty() {
        anyhow::bail!("Invalid path '{input}': expected format '[arena]/path'");
    }
    let path = Path::parse(path).map_err(|e| anyhow::anyhow!("Invalid path '{input}': {e}"))?;

    Ok((arena, path))
}

/// Execute the transfer list command
pub(crate) async fn execute_transfer_list(
    control: &control_capnp::control::Client,
    filter: &HashSet<TransferJobStatus>,
    output: &Output,
) -> Result<i32> {
    let transfer = client::get_transfer(&control).await?;
    let res = transfer.all_jobs_request().send().promise.await?;
    let jobs = res.get()?.get_jobs()?;
    if jobs.len() == 0 {
        output.print_info("No transfer jobs");
        return Ok(0);
    }

    for i in 0..jobs.len() {
        let job = TransferJob::parse(jobs.get(i))?;
        if filter.is_empty() || filter.contains(&job.status) {
            output.print_info(job.format(output));
        }
    }

    Ok(0)
}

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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::{OutputFixture, forced_style};
    use capnp::capability::Promise;
    use indicatif::TermLike;
    use realize_core::rpc::control::control_capnp::{control, transfer};
    use std::cell::RefCell;
    use std::rc::Rc;
    use tokio::task::LocalSet;

    #[derive(Debug, Clone, PartialEq, Eq)]
    enum RecordedCall {
        Reset(String, String),
        Cancel(String, String),
    }

    struct FakeTransferServer {
        found: bool,
        calls: Rc<RefCell<Vec<RecordedCall>>>,
    }

    #[allow(refining_impl_trait)] // for capnp-rpc
    impl transfer::Server for FakeTransferServer {
        fn reset_job(
            self: Rc<Self>,
            params: transfer::ResetJobParams,
            mut results: transfer::ResetJobResults,
        ) -> Promise<(), capnp::Error> {
            let result = (|| -> Result<(), capnp::Error> {
                let params = params.get()?;
                let arena = params.get_arena()?.to_str()?.to_string();
                let path = params.get_path()?.to_str()?.to_string();
                self.calls
                    .borrow_mut()
                    .push(RecordedCall::Reset(arena, path));
                results.get().set_found(self.found);
                Ok(())
            })();
            Promise::from_future(async move { result })
        }

        fn cancel_job(
            self: Rc<Self>,
            params: transfer::CancelJobParams,
            mut results: transfer::CancelJobResults,
        ) -> Promise<(), capnp::Error> {
            let result = (|| -> Result<(), capnp::Error> {
                let params = params.get()?;
                let arena = params.get_arena()?.to_str()?.to_string();
                let path = params.get_path()?.to_str()?.to_string();
                self.calls
                    .borrow_mut()
                    .push(RecordedCall::Cancel(arena, path));
                results.get().set_found(self.found);
                Ok(())
            })();
            Promise::from_future(async move { result })
        }
    }

    struct FakeControlServer {
        found: bool,
        calls: Rc<RefCell<Vec<RecordedCall>>>,
    }

    #[allow(refining_impl_trait)] // for capnp-rpc
    impl control::Server for FakeControlServer {
        fn transfer(
            self: Rc<Self>,
            _: control::TransferParams,
            mut results: control::TransferResults,
        ) -> Promise<(), capnp::Error> {
            let transfer_client = capnp_rpc::new_client(FakeTransferServer {
                found: self.found,
                calls: Rc::clone(&self.calls),
            });
            results.get().set_transfer(transfer_client);
            Promise::ok(())
        }
    }

    fn fake_control(found: bool) -> (control::Client, Rc<RefCell<Vec<RecordedCall>>>) {
        let calls = Rc::new(RefCell::new(Vec::new()));
        let client = capnp_rpc::new_client(FakeControlServer {
            found,
            calls: Rc::clone(&calls),
        });
        (client, calls)
    }

    #[test]
    fn parse_arena_path_valid() -> anyhow::Result<()> {
        assert_eq!(
            parse_arena_path("[myarena]/foo")?,
            ("myarena", Path::parse("foo")?)
        );
        assert_eq!(
            parse_arena_path("[myarena]/dir/sub/file.txt")?,
            ("myarena", Path::parse("dir/sub/file.txt")?)
        );
        assert_eq!(
            parse_arena_path("[my-arena_1]/dir [1]/file.bin")?,
            ("my-arena_1", Path::parse("dir [1]/file.bin")?)
        );

        Ok(())
    }

    #[test]
    fn parse_arena_path_invalid() -> anyhow::Result<()> {
        for invalid in [
            "",
            "myarena/foo",
            "[myarena]",
            "[myarena]foo",
            "[]/foo",
            "[myarena]/",
            "[[myarena]]/foo",
            "[my/arena]/foo",
            "[myarena]//foo",
            "[myarena]/foo/../bar",
            "[myarena]/foo/./bar",
            "[myarena]/foo/",
            "[myarena]/.",
        ] {
            assert!(
                parse_arena_path(invalid).is_err(),
                "expected '{invalid}' to be rejected"
            );
        }

        Ok(())
    }

    #[tokio::test]
    async fn execute_transfer_reset_found() -> anyhow::Result<()> {
        let local = LocalSet::new();
        local
            .run_until(async {
                let fixture = OutputFixture::setup(OutputMode::Normal)?;
                let (control, calls) = fake_control(true);

                let status =
                    execute_transfer_reset(&control, "[myarena]/dir/foo", &fixture.output).await?;

                assert_eq!(status, 0);
                assert_eq!(
                    *calls.borrow(),
                    vec![RecordedCall::Reset(
                        "myarena".to_string(),
                        "dir/foo".to_string()
                    )]
                );
                fixture.expected.write_line(&format!(
                    "{} Transfer job reset",
                    forced_style("OK").green().bold()
                ))?;
                assert_eq!(fixture.expected(), fixture.actual());

                Ok::<(), anyhow::Error>(())
            })
            .await
    }

    #[tokio::test]
    async fn execute_transfer_reset_not_found() -> anyhow::Result<()> {
        let local = LocalSet::new();
        local
            .run_until(async {
                let fixture = OutputFixture::setup(OutputMode::Normal)?;
                let (control, calls) = fake_control(false);

                let status =
                    execute_transfer_reset(&control, "[myarena]/dir/foo", &fixture.output).await?;

                assert_eq!(status, 1);
                assert_eq!(
                    *calls.borrow(),
                    vec![RecordedCall::Reset(
                        "myarena".to_string(),
                        "dir/foo".to_string()
                    )]
                );
                fixture.expected.write_line(&format!(
                    "{} No transfer job",
                    forced_style("ERROR").red().bold()
                ))?;
                assert_eq!(fixture.expected(), fixture.actual());

                Ok::<(), anyhow::Error>(())
            })
            .await
    }

    #[tokio::test]
    async fn execute_transfer_reset_invalid_path() -> anyhow::Result<()> {
        let local = LocalSet::new();
        local
            .run_until(async {
                let fixture = OutputFixture::setup(OutputMode::Normal)?;
                let (control, calls) = fake_control(true);

                let result =
                    execute_transfer_reset(&control, "myarena/dir/foo", &fixture.output).await;

                assert!(result.is_err());
                assert!(calls.borrow().is_empty());

                Ok::<(), anyhow::Error>(())
            })
            .await
    }

    #[tokio::test]
    async fn execute_transfer_cancel_found() -> anyhow::Result<()> {
        let local = LocalSet::new();
        local
            .run_until(async {
                let fixture = OutputFixture::setup(OutputMode::Normal)?;
                let (control, calls) = fake_control(true);

                let status =
                    execute_transfer_cancel(&control, "[myarena]/dir/foo", &fixture.output).await?;

                assert_eq!(status, 0);
                assert_eq!(
                    *calls.borrow(),
                    vec![RecordedCall::Cancel(
                        "myarena".to_string(),
                        "dir/foo".to_string()
                    )]
                );
                fixture.expected.write_line(&format!(
                    "{} Transfer job cancelled",
                    forced_style("OK").green().bold()
                ))?;
                assert_eq!(fixture.expected(), fixture.actual());

                Ok::<(), anyhow::Error>(())
            })
            .await
    }

    #[tokio::test]
    async fn execute_transfer_cancel_not_found() -> anyhow::Result<()> {
        let local = LocalSet::new();
        local
            .run_until(async {
                let fixture = OutputFixture::setup(OutputMode::Normal)?;
                let (control, calls) = fake_control(false);

                let status =
                    execute_transfer_cancel(&control, "[myarena]/dir/foo", &fixture.output).await?;

                assert_eq!(status, 1);
                assert_eq!(
                    *calls.borrow(),
                    vec![RecordedCall::Cancel(
                        "myarena".to_string(),
                        "dir/foo".to_string()
                    )]
                );
                fixture.expected.write_line(&format!(
                    "{} No transfer job",
                    forced_style("ERROR").red().bold()
                ))?;
                assert_eq!(fixture.expected(), fixture.actual());

                Ok::<(), anyhow::Error>(())
            })
            .await
    }

    #[tokio::test]
    async fn execute_transfer_cancel_invalid_path() -> anyhow::Result<()> {
        let local = LocalSet::new();
        local
            .run_until(async {
                let fixture = OutputFixture::setup(OutputMode::Normal)?;
                let (control, calls) = fake_control(true);

                let result =
                    execute_transfer_cancel(&control, "myarena/dir/foo", &fixture.output).await;

                assert!(result.is_err());
                assert!(calls.borrow().is_empty());

                Ok::<(), anyhow::Error>(())
            })
            .await
    }
}
