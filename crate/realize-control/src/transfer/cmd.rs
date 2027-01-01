use crate::output::{Output, OutputMode};
use crate::transfer::{PathId, TransferJobStatus, TransferJobs};
use crate::types::ArenaPath;
use anyhow::Result;
use indicatif::{MultiProgress, ProgressBar, ProgressDrawTarget};
use realize_core::rpc::control::client;
use realize_core::rpc::control::control_capnp::control;
use realize_types::Arena;
use std::cell::RefCell;
use std::collections::{BTreeMap, HashSet};
use std::rc::Rc;

/// Execute the transfer start command
pub(crate) async fn execute_transfer_start(
    control: &control::Client,
    output: &Output,
) -> Result<i32> {
    let transfer = client::get_transfer(&control).await?;
    transfer.start_request().send().promise.await?;
    output.print_success("OK", "Transfer started");

    Ok(0)
}

/// Execute the transfer stop command
pub(crate) async fn execute_transfer_stop(
    control: &control::Client,
    output: &Output,
) -> Result<i32> {
    let transfer = client::get_transfer(&control).await?;
    transfer.shutdown_request().send().promise.await?;
    output.print_success("OK", "Transfer stopped");

    Ok(0)
}

/// Execute the transfer is_running command
pub(crate) async fn execute_transfer_is_running(
    control: &control::Client,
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
    control: &control::Client,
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
    control: &control::Client,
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
    control: &control::Client,
    filter: &HashSet<TransferJobStatus>,
    output: &Output,
) -> Result<i32> {
    let transfer = client::get_transfer(&control).await?;
    let res = transfer.all_jobs_request().send().promise.await?;
    let jobs = TransferJobs::parse(res.get()?.get_jobs()?)?;
    if jobs.is_empty() {
        output.print_info("No transfer jobs");
        return Ok(0);
    }

    for job in jobs.iter() {
        if filter.is_empty() || filter.contains(&job.status) {
            output.print_info(job.format(output));
        }
    }

    Ok(0)
}

/// Execute the transfer watch command
pub(crate) async fn execute_transfer_watch(
    control: &control::Client,
    draw_target: ProgressDrawTarget,
) -> Result<i32> {
    let transfer = client::get_transfer(&control).await?;
    let res = transfer.all_jobs_request().send().promise.await?;
    let jobs = Rc::new(RefCell::new(TransferJobs::parse(res.get()?.get_jobs()?)?));
    let mut tx = super::subscribe(&transfer, &jobs).await?;
    let multi = MultiProgress::with_draw_target(draw_target);
    let mut bars: BTreeMap<(Arena, PathId), ProgressBar> = BTreeMap::new();

    // Add initial bars.
    for job in jobs.borrow().iter() {
        let key = (job.arena, job.pathid);
        bars.insert(key, job.create_bar(&multi));
    }

    while let Ok(_) = tx.changed().await {
        let jobs = jobs.borrow();

        // Remove outdated bars.
        let finished = bars
            .keys()
            .filter(|key| !jobs.contains_key(key))
            .map(|key| *key)
            .collect::<Vec<_>>();
        for key in finished {
            if let Some(bar) = bars.remove(&key) {
                bar.finish_and_clear();
                multi.remove(&bar);
            }
        }

        // Add or update bars.
        for job in jobs.iter() {
            let key = (job.arena, job.pathid);
            if let Some(bar) = bars.get_mut(&key) {
                job.update_bar(bar);
            } else {
                bars.insert(key, job.create_bar(&multi));
            }
        }
    }
    bars.into_iter().for_each(|(_, bar)| bar.abandon());

    Ok(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::{OutputFixture, forced_style};
    use capnp::capability::Promise;
    use indicatif::{InMemoryTerm, TermLike};
    use realize_core::rpc::control::control_capnp::{
        JobAction, TransferState, control, job_info, transfer, transfer_notification,
    };
    use realize_types::{Arena, Path, UnixTime};
    use std::cell::RefCell;
    use std::collections::BTreeMap;
    use std::rc::Rc;
    use tokio::sync::oneshot;
    use tokio::task::{JoinHandle, LocalSet};

    #[derive(Debug, Clone, PartialEq, Eq)]
    enum RecordedCall {
        Reset(String, String),
        Cancel(String, String),
    }

    #[derive(Debug, Clone)]
    struct FakeJob {
        arena: String,
        pathid: u64,
        id: u64,
        path: String,
        state: TransferState,
        failure_count: u32,
        backoff: u64,
        available_bytes: u64,
        total_bytes: u64,
    }

    impl FakeJob {
        fn new(arena: &str, pathid: u64, id: u64, path: &str, state: TransferState) -> Self {
            Self {
                arena: arena.to_string(),
                pathid,
                id,
                path: path.to_string(),
                state,
                failure_count: 0,
                backoff: 0,
                available_bytes: 0,
                total_bytes: 0,
            }
        }

        fn with_bytes(mut self, available_bytes: u64, total_bytes: u64) -> Self {
            self.available_bytes = available_bytes;
            self.total_bytes = total_bytes;
            self
        }

        fn with_failure(mut self, failure_count: u32, backoff: u64) -> Self {
            self.failure_count = failure_count;
            self.backoff = backoff;
            self
        }

        fn fill(&self, mut builder: job_info::Builder<'_>) {
            builder.set_arena(&self.arena);
            builder.set_pathid(self.pathid);
            builder.set_id(self.id);
            builder.set_state(self.state);
            builder.set_failure_count(self.failure_count);
            builder.set_backoff(self.backoff);
            builder.set_available_bytes(self.available_bytes);
            builder.set_total_bytes(self.total_bytes);
            let mut job = builder.init_job();
            job.set_path(&self.path);
            job.set_hash(&[0u8; 32]);
        }
    }

    struct FakeTransferState {
        found: bool,
        calls: Vec<RecordedCall>,
        jobs: BTreeMap<(String, u64), FakeJob>,
        subscriber_tx: Option<oneshot::Sender<transfer::subscriber::Client>>,
    }

    struct FakeTransferServer {
        state: Rc<RefCell<FakeTransferState>>,
    }

    #[allow(refining_impl_trait)] // for capnp-rpc
    impl transfer::Server for FakeTransferServer {
        fn all_jobs(
            self: Rc<Self>,
            _: transfer::AllJobsParams,
            mut results: transfer::AllJobsResults,
        ) -> Promise<(), capnp::Error> {
            let state = self.state.borrow();
            let mut list = results.get().init_jobs(state.jobs.len() as u32);
            for (i, job) in state.jobs.values().enumerate() {
                job.fill(list.reborrow().get(i as u32));
            }
            Promise::ok(())
        }

        fn get_job(
            self: Rc<Self>,
            params: transfer::GetJobParams,
            mut results: transfer::GetJobResults,
        ) -> Promise<(), capnp::Error> {
            let result = (|| -> Result<(), capnp::Error> {
                let params = params.get()?;
                let arena = params.get_arena()?.to_str()?.to_string();
                let pathid = params.get_pathid();
                let state = self.state.borrow();
                if let Some(job) = state.jobs.get(&(arena, pathid)) {
                    job.fill(results.get().init_job());
                }
                Ok(())
            })();
            Promise::from_future(async move { result })
        }

        fn subscribe(
            self: Rc<Self>,
            params: transfer::SubscribeParams,
            _: transfer::SubscribeResults,
        ) -> Promise<(), capnp::Error> {
            let result = (|| -> Result<(), capnp::Error> {
                let subscriber = params.get()?.get_subscriber()?;
                if let Some(tx) = self.state.borrow_mut().subscriber_tx.take() {
                    let _ = tx.send(subscriber);
                }
                Ok(())
            })();
            Promise::from_future(async move { result })
        }

        fn reset_job(
            self: Rc<Self>,
            params: transfer::ResetJobParams,
            mut results: transfer::ResetJobResults,
        ) -> Promise<(), capnp::Error> {
            let result = (|| -> Result<(), capnp::Error> {
                let params = params.get()?;
                let arena = params.get_arena()?.to_str()?.to_string();
                let path = params.get_path()?.to_str()?.to_string();
                let mut state = self.state.borrow_mut();
                state.calls.push(RecordedCall::Reset(arena, path));
                results.get().set_found(state.found);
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
                let mut state = self.state.borrow_mut();
                state.calls.push(RecordedCall::Cancel(arena, path));
                results.get().set_found(state.found);
                Ok(())
            })();
            Promise::from_future(async move { result })
        }
    }

    struct FakeControlServer {
        state: Rc<RefCell<FakeTransferState>>,
    }

    #[allow(refining_impl_trait)] // for capnp-rpc
    impl control::Server for FakeControlServer {
        fn transfer(
            self: Rc<Self>,
            _: control::TransferParams,
            mut results: control::TransferResults,
        ) -> Promise<(), capnp::Error> {
            let transfer_client = capnp_rpc::new_client(FakeTransferServer {
                state: Rc::clone(&self.state),
            });
            results.get().set_transfer(transfer_client);
            Promise::ok(())
        }
    }

    fn fake_control(found: bool) -> (control::Client, Rc<RefCell<FakeTransferState>>) {
        let state = Rc::new(RefCell::new(FakeTransferState {
            found,
            calls: Vec::new(),
            jobs: BTreeMap::new(),
            subscriber_tx: None,
        }));
        let client = capnp_rpc::new_client(FakeControlServer {
            state: Rc::clone(&state),
        });
        (client, state)
    }

    struct WatchFixture {
        term: InMemoryTerm,
        state: Rc<RefCell<FakeTransferState>>,
        subscriber: Option<transfer::subscriber::Client>,
        watch_handle: JoinHandle<Result<i32>>,
    }

    impl WatchFixture {
        async fn start(initial_jobs: Vec<FakeJob>) -> anyhow::Result<Self> {
            let _ = env_logger::try_init();
            let (subscriber_tx, subscriber_rx) = oneshot::channel();
            let mut jobs = BTreeMap::new();
            for job in initial_jobs {
                jobs.insert((job.arena.clone(), job.pathid), job);
            }
            let state = Rc::new(RefCell::new(FakeTransferState {
                found: false,
                calls: Vec::new(),
                jobs,
                subscriber_tx: Some(subscriber_tx),
            }));
            let control: control::Client = capnp_rpc::new_client(FakeControlServer {
                state: Rc::clone(&state),
            });
            let term = InMemoryTerm::new(24, 80);
            let draw_target = ProgressDrawTarget::term_like(Box::new(term.clone()));
            let watch_handle = tokio::task::spawn_local(async move {
                execute_transfer_watch(&control, draw_target).await
            });
            let subscriber = subscriber_rx.await?;
            // Let execute_transfer_watch finish initial rendering and wait on tx.changed().
            tokio::task::yield_now().await;
            tokio::task::yield_now().await;

            Ok(Self {
                term,
                state,
                subscriber: Some(subscriber),
                watch_handle,
            })
        }

        fn add_server_job(&self, job: FakeJob) {
            self.state
                .borrow_mut()
                .jobs
                .insert((job.arena.clone(), job.pathid), job);
        }

        fn set_server_jobs(&self, jobs: Vec<FakeJob>) {
            let mut state = self.state.borrow_mut();
            state.jobs.clear();
            for job in jobs {
                state.jobs.insert((job.arena.clone(), job.pathid), job);
            }
        }

        async fn reset(&self) -> anyhow::Result<()> {
            let subscriber = self.subscriber.as_ref().expect("subscriber still open");
            subscriber.reset_request().send().await?;
            tokio::task::yield_now().await;
            tokio::task::yield_now().await;
            Ok(())
        }

        async fn notify(
            &self,
            arena: &str,
            pathid: u64,
            jobid: u64,
            build: impl FnOnce(transfer_notification::Builder<'_>),
        ) -> anyhow::Result<()> {
            let subscriber = self.subscriber.as_ref().expect("subscriber still open");
            let mut req = subscriber.notify_request();
            let mut notif = req.get().init_notification();
            notif.set_arena(arena);
            notif.set_path_id(pathid);
            notif.set_job_id(jobid);
            build(notif);
            req.send().await?;
            tokio::task::yield_now().await;
            tokio::task::yield_now().await;
            Ok(())
        }

        fn contents(&self) -> String {
            self.term.contents()
        }

        async fn finish(mut self) -> anyhow::Result<(i32, String)> {
            self.subscriber.take();
            let status = self.watch_handle.await??;
            Ok((status, self.term.contents()))
        }
    }

    #[tokio::test]
    async fn execute_transfer_reset_found() -> anyhow::Result<()> {
        let local = LocalSet::new();
        local
            .run_until(async {
                let fixture = OutputFixture::setup(OutputMode::Normal)?;
                let (control, state) = fake_control(true);
                let path = ArenaPath::new(Arena::from("myarena"), Path::parse("dir/foo")?);

                let status = execute_transfer_reset(&control, &path, &fixture.output).await?;

                assert_eq!(status, 0);
                assert_eq!(
                    state.borrow().calls,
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
                let (control, state) = fake_control(false);
                let path = ArenaPath::new(Arena::from("myarena"), Path::parse("dir/foo")?);

                let status = execute_transfer_reset(&control, &path, &fixture.output).await?;

                assert_eq!(status, 1);
                assert_eq!(
                    state.borrow().calls,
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
                let (control, state) = fake_control(true);
                let path = ArenaPath::new(Arena::from("myarena"), Path::parse("dir/foo")?);

                let status = execute_transfer_cancel(&control, &path, &fixture.output).await?;

                assert_eq!(status, 0);
                assert_eq!(
                    state.borrow().calls,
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
                let (control, state) = fake_control(false);
                let path = ArenaPath::new(Arena::from("myarena"), Path::parse("dir/foo")?);

                let status = execute_transfer_cancel(&control, &path, &fixture.output).await?;

                assert_eq!(status, 1);
                assert_eq!(
                    state.borrow().calls,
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
    async fn transfer_watch_displays_initial_jobs() -> anyhow::Result<()> {
        let local = LocalSet::new();
        local
            .run_until(async {
                let fixture = WatchFixture::start(vec![
                    FakeJob::new("myarena", 1, 10, "dir/foo", TransferState::Pending),
                    FakeJob::new("myarena", 2, 20, "dir/bar", TransferState::Running)
                        .with_bytes(1024 * 1024, 4 * 1024 * 1024),
                ])
                .await?;

                assert_eq!(
                    fixture.contents(),
                    "     Pending [myarena]/dir/foo\n    Download  25% (1.00 MiB/4.00 MiB) [myarena]/dir/bar"
                );

                let (status, final_contents) = fixture.finish().await?;
                assert_eq!(status, 0);
                assert_eq!(
                    final_contents,
                    "     Pending [myarena]/dir/foo\n    Download  25% (1.00 MiB/4.00 MiB) [myarena]/dir/bar"
                );

                Ok::<(), anyhow::Error>(())
            })
            .await
    }

    #[tokio::test]
    async fn transfer_watch_updates_job() -> anyhow::Result<()> {
        let local = LocalSet::new();
        local
            .run_until(async {
                let fixture = WatchFixture::start(vec![FakeJob::new(
                    "myarena",
                    1,
                    10,
                    "dir/foo",
                    TransferState::Pending,
                )])
                .await?;

                assert_eq!(fixture.contents(), "     Pending [myarena]/dir/foo");

                fixture
                    .notify("myarena", 1, 10, |mut n| n.set_start(()))
                    .await?;
                assert_eq!(fixture.contents(), "    Download [myarena]/dir/foo");

                fixture
                    .notify("myarena", 1, 10, |n| {
                        n.init_update_action().set_action(JobAction::Verify);
                    })
                    .await?;
                assert_eq!(fixture.contents(), "      Verify [myarena]/dir/foo");

                fixture
                    .notify("myarena", 1, 10, |n| {
                        let mut b = n.init_update_byte_count();
                        b.set_current_bytes(1024 * 1024);
                        b.set_total_bytes(4 * 1024 * 1024);
                    })
                    .await?;
                assert_eq!(
                    fixture.contents(),
                    "      Verify  25% (1.00 MiB/4.00 MiB) [myarena]/dir/foo"
                );

                fixture
                    .notify("myarena", 1, 10, |n| {
                        n.init_update_action().set_action(JobAction::Download);
                    })
                    .await?;
                fixture
                    .notify("myarena", 1, 10, |n| {
                        let mut b = n.init_update_byte_count();
                        b.set_current_bytes(2 * 1024 * 1024);
                        b.set_total_bytes(4 * 1024 * 1024);
                    })
                    .await?;
                assert_eq!(
                    fixture.contents(),
                    "    Download  50% (2.00 MiB/4.00 MiB) [myarena]/dir/foo"
                );

                let (status, _) = fixture.finish().await?;
                assert_eq!(status, 0);

                Ok::<(), anyhow::Error>(())
            })
            .await
    }

    #[tokio::test]
    async fn transfer_watch_adds_job_after_start() -> anyhow::Result<()> {
        let local = LocalSet::new();
        local
            .run_until(async {
                let fixture = WatchFixture::start(vec![FakeJob::new(
                    "myarena",
                    1,
                    10,
                    "dir/foo",
                    TransferState::Pending,
                )])
                .await?;

                assert_eq!(fixture.contents(), "     Pending [myarena]/dir/foo");

                fixture.add_server_job(FakeJob::new(
                    "myarena",
                    2,
                    20,
                    "dir/bar",
                    TransferState::Running,
                ));
                fixture
                    .notify("myarena", 2, 20, |mut n| n.set_start(()))
                    .await?;

                assert_eq!(
                    fixture.contents(),
                    "     Pending [myarena]/dir/foo\n    Download [myarena]/dir/bar"
                );

                fixture
                    .notify("myarena", 2, 20, |n| {
                        let mut b = n.init_update_byte_count();
                        b.set_current_bytes(1024 * 1024);
                        b.set_total_bytes(2 * 1024 * 1024);
                    })
                    .await?;

                assert_eq!(
                    fixture.contents(),
                    "     Pending [myarena]/dir/foo\n    Download  50% (1.00 MiB/2.00 MiB) [myarena]/dir/bar"
                );

                let (status, _) = fixture.finish().await?;
                assert_eq!(status, 0);

                Ok::<(), anyhow::Error>(())
            })
            .await
    }

    #[tokio::test]
    async fn transfer_watch_removes_job() -> anyhow::Result<()> {
        let local = LocalSet::new();
        local
            .run_until(async {
                let fixture = WatchFixture::start(vec![
                    FakeJob::new("myarena", 1, 10, "dir/foo", TransferState::Running),
                    FakeJob::new("myarena", 2, 20, "dir/bar", TransferState::Pending),
                ])
                .await?;

                assert_eq!(
                    fixture.contents(),
                    "    Download [myarena]/dir/foo\n     Pending [myarena]/dir/bar"
                );

                fixture
                    .notify("myarena", 1, 10, |n| {
                        n.init_stop().init_status().set_done(());
                    })
                    .await?;

                assert_eq!(fixture.contents(), "     Pending [myarena]/dir/bar");

                fixture.add_server_job(FakeJob::new(
                    "myarena",
                    3,
                    30,
                    "dir/baz",
                    TransferState::Running,
                ));
                fixture
                    .notify("myarena", 3, 30, |mut n| n.set_start(()))
                    .await?;

                assert_eq!(
                    fixture.contents(),
                    "     Pending [myarena]/dir/bar\n    Download [myarena]/dir/baz"
                );

                fixture
                    .notify("myarena", 2, 20, |mut n| n.set_idle(()))
                    .await?;

                assert_eq!(fixture.contents(), "    Download [myarena]/dir/baz");

                fixture
                    .notify("myarena", 3, 30, |n| {
                        n.init_stop().init_status().set_done(());
                    })
                    .await?;

                assert_eq!(fixture.contents(), "");

                let (status, _) = fixture.finish().await?;
                assert_eq!(status, 0);

                Ok::<(), anyhow::Error>(())
            })
            .await
    }

    #[tokio::test]
    async fn transfer_watch_failed_job_no_retry() -> anyhow::Result<()> {
        let local = LocalSet::new();
        local
            .run_until(async {
                let fixture = WatchFixture::start(vec![
                    FakeJob::new("myarena", 1, 10, "dir/foo", TransferState::Running),
                    FakeJob::new("myarena", 2, 20, "dir/bar", TransferState::Pending),
                ])
                .await?;

                assert_eq!(
                    fixture.contents(),
                    "    Download [myarena]/dir/foo\n     Pending [myarena]/dir/bar"
                );

                // The job failed and no backoff was set. Upon
                // receiving the stop notification, the subscriber
                // should reload the job, which should then appear as
                // cancelled because failure_count >0 and there's no
                // backoff.
                fixture
                    .state
                    .borrow_mut()
                    .jobs
                    .entry(("myarena".to_string(), 1))
                    .and_modify(|job| {
                        job.state = TransferState::Pending;
                        job.failure_count = 1;
                        job.backoff = 0;
                    });
                fixture
                    .notify("myarena", 1, 10, |n| {
                        n.init_stop().init_status().set_failed(());
                    })
                    .await?;

                assert_eq!(
                    fixture.contents(),
                    "   Cancelled [myarena]/dir/foo\n     Pending [myarena]/dir/bar"
                );

                let (status, _) = fixture.finish().await?;
                assert_eq!(status, 0);

                Ok::<(), anyhow::Error>(())
            })
            .await
    }

    #[tokio::test]
    async fn transfer_watch_cancelled_job() -> anyhow::Result<()> {
        let local = LocalSet::new();
        local
            .run_until(async {
                let fixture = WatchFixture::start(vec![
                    FakeJob::new("myarena", 1, 10, "dir/foo", TransferState::Running),
                    FakeJob::new("myarena", 2, 20, "dir/bar", TransferState::Pending),
                ])
                .await?;

                assert_eq!(
                    fixture.contents(),
                    "    Download [myarena]/dir/foo\n     Pending [myarena]/dir/bar"
                );

                // This simulates the user calling the 'transfer cancel' command,
                // which creates a new job that is immediately in cancelled state.
                fixture
                    .state
                    .borrow_mut()
                    .jobs
                    .entry(("myarena".to_string(), 1))
                    .and_modify(|job| {
                        job.id = 12;
                        job.state = TransferState::Idle;
                        job.failure_count = 1;
                        job.backoff = 0;
                    });
                fixture
                    .notify("myarena", 1, 10, |n| {
                        n.init_stop().init_status().set_failed(());
                    })
                    .await?;

                assert_eq!(
                    fixture.contents(),
                    "   Cancelled [myarena]/dir/foo\n     Pending [myarena]/dir/bar"
                );

                let (status, _) = fixture.finish().await?;
                assert_eq!(status, 0);

                Ok::<(), anyhow::Error>(())
            })
            .await
    }

    #[tokio::test]
    async fn transfer_watch_resets_jobs() -> anyhow::Result<()> {
        let local = LocalSet::new();
        local
            .run_until(async {
                let fixture = WatchFixture::start(vec![FakeJob::new(
                    "myarena",
                    1,
                    10,
                    "dir/foo",
                    TransferState::Pending,
                )])
                .await?;
                assert_eq!(fixture.contents(), "     Pending [myarena]/dir/foo");

                fixture.set_server_jobs(vec![
                    FakeJob::new("myarena", 2, 20, "dir/bar", TransferState::Running)
                        .with_bytes(512 * 1024, 1024 * 1024),
                ]);
                fixture.reset().await?;

                assert_eq!(
                    fixture.contents(),
                    "    Download  50% (512.00 KiB/1.00 MiB) [myarena]/dir/bar"
                );

                let (status, _) = fixture.finish().await?;
                assert_eq!(status, 0);

                Ok::<(), anyhow::Error>(())
            })
            .await
    }

    #[tokio::test]
    async fn transfer_watch_starts_empty() -> anyhow::Result<()> {
        let local = LocalSet::new();
        local
            .run_until(async {
                let fixture = WatchFixture::start(vec![]).await?;
                assert_eq!(fixture.contents(), "");

                fixture.add_server_job(FakeJob::new(
                    "myarena",
                    1,
                    10,
                    "dir/foo",
                    TransferState::Pending,
                ));
                fixture
                    .notify("myarena", 1, 10, |mut n| n.set_pending(()))
                    .await?;
                assert_eq!(fixture.contents(), "     Pending [myarena]/dir/foo");

                fixture
                    .notify("myarena", 1, 10, |n| {
                        n.init_stop().init_status().set_done(());
                    })
                    .await?;
                assert_eq!(fixture.contents(), "");

                let (status, _) = fixture.finish().await?;
                assert_eq!(status, 0);

                Ok::<(), anyhow::Error>(())
            })
            .await
    }

    #[tokio::test]
    async fn transfer_watch_failed_job_with_retry() -> anyhow::Result<()> {
        let local = LocalSet::new();
        local
            .run_until(async {
                let future_backoff = UnixTime::now().as_secs() + 305;
                let fixture = WatchFixture::start(vec![
                    FakeJob::new("myarena", 1, 10, "dir/foo", TransferState::Running)
                        .with_bytes(1024 * 1024, 4 * 1024 * 1024),
                    FakeJob::new("myarena", 2, 20, "dir/bar", TransferState::Pending)
                        .with_failure(1, 1),
                ])
                .await?;

                assert_eq!(
                    fixture.contents(),
                    "    Download  25% (1.00 MiB/4.00 MiB) [myarena]/dir/foo\n      Failed will retry [myarena]/dir/bar"
                );

                // Job 1 fails with a backoff in the future.
                fixture
                    .state
                    .borrow_mut()
                    .jobs
                    .entry(("myarena".to_string(), 1))
                    .and_modify(|job| {
                        job.state = TransferState::Pending;
                        job.failure_count = 1;
                        job.backoff = future_backoff;
                    });
                fixture
                    .notify("myarena", 1, 10, |n| {
                        n.init_stop().init_status().set_failed(());
                    })
                    .await?;

                assert_eq!(
                    fixture.contents(),
                    "      Failed  25% (1.00 MiB/4.00 MiB) retry in 5m [myarena]/dir/foo\n      Failed will retry [myarena]/dir/bar"
                );

                // When job 1 becomes pending again, retry info is cleared.
                fixture
                    .notify("myarena", 1, 10, |mut n| n.set_pending(()))
                    .await?;
                assert_eq!(
                    fixture.contents(),
                    "     Pending  25% (1.00 MiB/4.00 MiB) [myarena]/dir/foo\n      Failed will retry [myarena]/dir/bar"
                );

                // When job 2 starts running, retry info is cleared.
                fixture
                    .notify("myarena", 2, 20, |mut n| n.set_start(()))
                    .await?;
                assert_eq!(
                    fixture.contents(),
                    "     Pending  25% (1.00 MiB/4.00 MiB) [myarena]/dir/foo\n    Download [myarena]/dir/bar"
                );

                let (status, _) = fixture.finish().await?;
                assert_eq!(status, 0);

                Ok::<(), anyhow::Error>(())
            })
            .await
    }

    #[tokio::test]
    async fn execute_transfer_list_empty() -> anyhow::Result<()> {
        let local = LocalSet::new();
        local
            .run_until(async {
                let fixture = OutputFixture::setup(OutputMode::Normal)?;
                let (control, _) = fake_control(false);

                let status =
                    execute_transfer_list(&control, &HashSet::new(), &fixture.output).await?;

                assert_eq!(status, 0);
                fixture.expected.write_line("No transfer jobs")?;
                assert_eq!(fixture.expected(), fixture.actual());

                Ok::<(), anyhow::Error>(())
            })
            .await
    }

    #[tokio::test]
    async fn execute_transfer_list_formats_jobs() -> anyhow::Result<()> {
        let local = LocalSet::new();
        local
            .run_until(async {
                let mut fixture = OutputFixture::setup(OutputMode::Normal)?;
                fixture.output.set_stdout_style(false);
                let (control, state) = fake_control(false);
                let future_backoff = UnixTime::now().as_secs() + 305;
                {
                    let mut s = state.borrow_mut();
                    for job in [
                        FakeJob::new("myarena", 1, 10, "dir/pending", TransferState::Pending),
                        FakeJob::new("myarena", 2, 20, "dir/download", TransferState::Running)
                            .with_bytes(1024 * 1024, 4 * 1024 * 1024),
                        FakeJob::new("myarena", 3, 30, "dir/foo", TransferState::Pending)
                            .with_bytes(512 * 1024, 1024 * 1024)
                            .with_failure(1, future_backoff),
                        FakeJob::new("myarena", 4, 40, "dir/retry", TransferState::Pending)
                            .with_failure(1, 1),
                        FakeJob::new("myarena", 5, 50, "dir/cancelled", TransferState::Idle)
                            .with_failure(1, 0),
                    ] {
                        s.jobs.insert((job.arena.clone(), job.pathid), job);
                    }
                }

                let status =
                    execute_transfer_list(&control, &HashSet::new(), &fixture.output).await?;

                assert_eq!(status, 0);
                assert_eq!(
                    fixture.actual.contents(),
                    concat!(
                        "     Pending [myarena]/dir/pending\n",
                        "    Download  25% (1.00 MiB/4.00 MiB) [myarena]/dir/download\n",
                        "      Failed  50% (512.00 KiB/1.00 MiB) retry in 5m [myarena]/dir/foo\n",
                        "      Failed will retry [myarena]/dir/retry\n",
                        "   Cancelled [myarena]/dir/cancelled",
                    )
                );

                Ok::<(), anyhow::Error>(())
            })
            .await
    }

    #[tokio::test]
    async fn execute_transfer_list_filters_by_status() -> anyhow::Result<()> {
        let local = LocalSet::new();
        local
            .run_until(async {
                let mut fixture = OutputFixture::setup(OutputMode::Normal)?;
                fixture.output.set_stdout_style(false);
                let (control, state) = fake_control(false);
                {
                    let mut s = state.borrow_mut();
                    for job in [
                        FakeJob::new("myarena", 1, 10, "dir/pending", TransferState::Pending),
                        FakeJob::new("myarena", 2, 20, "dir/failed", TransferState::Pending)
                            .with_failure(1, 1),
                    ] {
                        s.jobs.insert((job.arena.clone(), job.pathid), job);
                    }
                }
                let filter = HashSet::from([TransferJobStatus::Failed]);

                let status = execute_transfer_list(&control, &filter, &fixture.output).await?;

                assert_eq!(status, 0);
                assert_eq!(
                    fixture.actual.contents(),
                    "      Failed will retry [myarena]/dir/failed"
                );

                Ok::<(), anyhow::Error>(())
            })
            .await
    }
}
