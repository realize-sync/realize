use crate::output::{Output, OutputMode, StyledObjectExt};
use anyhow::Result;
use indicatif::{HumanBytes, HumanDuration};
use realize_core::rpc::control::client;
use realize_core::rpc::control::control_capnp::{self, TransferState};
use realize_types::UnixTime;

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

/// Execute the transfer list command
pub(crate) async fn execute_transfer_list(
    control: &control_capnp::control::Client,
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
        let job = jobs.get(i);
        let arena = job.get_arena()?.to_str()?;
        let path = job.get_job()?.get_path()?.to_str()?;
        let status = match job.get_state()? {
            TransferState::Idle | TransferState::Pending => {
                if job.get_failure_count() == 0 {
                    output.for_stdout("Pending").progress()
                } else if job.get_backoff() == 0 {
                    output.for_stdout("Failed").error()
                } else {
                    output.for_stdout("Retry").warn()
                }
            }
            TransferState::Running => output.for_stdout("Download").progress(),
        };
        let backoff = UnixTime::from_secs(job.get_backoff());
        let now = UnixTime::now();
        let retry = if job.get_failure_count() == 0 || job.get_state()? == TransferState::Running {
            "".to_string()
        } else if backoff > now {
            format!(" retry in {}", HumanDuration(backoff.duration_since(now)))
        } else if backoff != UnixTime::ZERO {
            " will retry".to_string()
        } else {
            " abandoned".to_string()
        };
        let progress = if job.get_total_bytes() > 0 {
            let total = HumanBytes(job.get_total_bytes());
            let avail = HumanBytes(job.get_available_bytes());
            let percent = (job.get_available_bytes() * 100) / job.get_total_bytes();

            format!(" {percent:>3}% [{avail}/{total}]")
        } else {
            "".to_string()
        };

        output.print_info(format!("{status:<9} [{arena}]/{path}{retry}{progress}"));
    }

    Ok(0)
}
