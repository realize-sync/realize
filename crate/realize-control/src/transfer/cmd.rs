use crate::output::{Output, OutputMode};
use crate::transfer::{TransferJob, TransferJobStatus};
use crate::types::ArenaPath;
use anyhow::Result;
use realize_core::rpc::control::client;
use realize_core::rpc::control::control_capnp::{self};
use std::collections::HashSet;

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
    path: &ArenaPath,
    output: &Output,
) -> Result<i32> {
    let transfer = client::get_transfer(control).await?;
    let mut request = transfer.reset_job_request();
    request.get().set_arena(path.arena.as_str());
    request.get().set_path(path.path.as_str());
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
    path: &ArenaPath,
    output: &Output,
) -> Result<i32> {
    let transfer = client::get_transfer(control).await?;
    let mut request = transfer.cancel_job_request();
    request.get().set_arena(path.arena.as_str());
    request.get().set_path(path.path.as_str());
    let res = request.send().promise.await?;
    if res.get()?.get_found() {
        output.print_success("OK", format!("Transfer job cancelled"));
        Ok(0)
    } else {
        output.print_error(format!("No transfer job"));
        Ok(1)
    }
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
#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::{OutputFixture, forced_style};
    use capnp::capability::Promise;
    use indicatif::TermLike;
    use realize_core::rpc::control::control_capnp::{control, transfer};
    use realize_types::{Arena, Path};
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

    #[tokio::test]
    async fn execute_transfer_reset_found() -> anyhow::Result<()> {
        let local = LocalSet::new();
        local
            .run_until(async {
                let fixture = OutputFixture::setup(OutputMode::Normal)?;
                let (control, calls) = fake_control(true);
                let path = ArenaPath::new(Arena::from("myarena"), Path::parse("dir/foo")?);

                let status = execute_transfer_reset(&control, &path, &fixture.output).await?;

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
                let path = ArenaPath::new(Arena::from("myarena"), Path::parse("dir/foo")?);

                let status = execute_transfer_reset(&control, &path, &fixture.output).await?;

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
    async fn execute_transfer_cancel_found() -> anyhow::Result<()> {
        let local = LocalSet::new();
        local
            .run_until(async {
                let fixture = OutputFixture::setup(OutputMode::Normal)?;
                let (control, calls) = fake_control(true);
                let path = ArenaPath::new(Arena::from("myarena"), Path::parse("dir/foo")?);

                let status = execute_transfer_cancel(&control, &path, &fixture.output).await?;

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
                let path = ArenaPath::new(Arena::from("myarena"), Path::parse("dir/foo")?);

                let status = execute_transfer_cancel(&control, &path, &fixture.output).await?;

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
}
