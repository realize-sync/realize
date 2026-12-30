#![allow(refining_impl_trait)]
use crate::tracker::JobInfo;
use crate::types::TransferNotification;
use capnp::capability::Promise;
use realize_core::consensus::types::{JobAction, JobProgress};
use realize_core::rpc::control::control_capnp;
use realize_core::rpc::control::control_capnp::transfer::subscriber::{NotifyParams, ResetParams};
use realize_core::rpc::control::control_capnp::transfer_notification;
use realize_storage::{Job, JobId};
use realize_types::{Arena, Hash, Path};
use std::rc::Rc;
use std::sync::Arc;
use tokio::sync::mpsc;

pub(crate) use realize_core::rpc::control::client::{connect, get_transfer};

/// Subscribe to transfer and get a stream of [TransferUpdates].
pub(crate) async fn subscribe_to_transfer(
    transfer: &control_capnp::transfer::Client,
) -> Result<mpsc::Receiver<TransferUpdates>, capnp::Error> {
    let (tx, rx) = mpsc::channel(10);
    let mut request = transfer.subscribe_request();
    request
        .get()
        .set_subscriber(TxTransferSubscriber::new(tx).as_client());
    request.send().promise.await?;

    Ok(rx)
}

/// List all jobs currently tracked by transfer.
pub(crate) async fn all_jobs(
    transfer: &control_capnp::transfer::Client,
) -> Result<Vec<JobInfo>, capnp::Error> {
    let res = transfer.all_jobs_request().send().promise.await?;
    let job_list = res.get()?.get_jobs()?;
    let mut job_vec = Vec::with_capacity(job_list.len() as usize);
    for i in 0..job_list.len() {
        job_vec.push(parse_job_info(job_list.get(i))?);
    }

    Ok(job_vec)
}

/// Updates to transfer, running in another process.
#[derive(Clone, PartialEq, Debug)]
pub(crate) enum TransferUpdates {
    /// Report the active jobs.
    ///
    /// This is the first update sent for every subscriber. Afterwards, [TransferNotification]s are
    /// sent as long as the channel isn't backlogged.
    ///
    /// If the channel is full, the process drops notification and send a reset containing all
    /// the currently active jobs. Jobs not on the new list should be considered finished with an unknown status.
    Reset(Vec<JobInfo>),

    /// Change to apply to the set of active jobs.
    ///
    /// [crate::tracker::JobInfoTracker] might help.
    Notify(TransferNotification),
}

/// A Transfer subscriber server that forwards Subscriber calls to a
/// channel.
pub(crate) struct TxTransferSubscriber {
    tx: mpsc::Sender<TransferUpdates>,
}

impl TxTransferSubscriber {
    pub(crate) fn new(tx: mpsc::Sender<TransferUpdates>) -> Self {
        Self { tx }
    }

    pub(crate) fn as_client(self) -> control_capnp::transfer::subscriber::Client {
        capnp_rpc::new_client(self)
    }
}

impl control_capnp::transfer::subscriber::Server for TxTransferSubscriber {
    fn reset(self: Rc<Self>, params: ResetParams) -> Promise<(), capnp::Error> {
        let tx = self.tx.clone();
        Promise::from_future(async move {
            let job_list = params.get().and_then(|p| p.get_jobs())?;
            let mut job_vec = Vec::with_capacity(job_list.len() as usize);
            for i in 0..job_list.len() {
                job_vec.push(parse_job_info(job_list.get(i))?);
            }
            tx.send(TransferUpdates::Reset(job_vec))
                .await
                .map_err(channel_closed)?;

            Ok(())
        })
    }

    fn notify(self: Rc<Self>, params: NotifyParams) -> Promise<(), capnp::Error> {
        let tx = self.tx.clone();
        Promise::from_future(async move {
            let reader = params.get().and_then(|p| p.get_notification())?;
            let n = parse_notification(reader)?;
            tx.send(TransferUpdates::Notify(n))
                .await
                .map_err(channel_closed)?;

            Ok(())
        })
    }
}

fn channel_closed<T>(_: mpsc::error::SendError<T>) -> capnp::Error {
    capnp::Error::failed("channel closed".to_string())
}

/// Convert capnp TransferNotification to rust.
fn parse_notification(
    reader: transfer_notification::Reader<'_>,
) -> Result<TransferNotification, capnp::Error> {
    let arena = parse_arena(reader.get_arena()?)?;
    let job_id = JobId(reader.get_job_id());

    match reader.which()? {
        transfer_notification::Which::New(new_reader) => {
            let job_reader = new_reader?.get_job()?;
            let job = parse_job(job_reader)?;

            Ok(TransferNotification::New {
                arena,
                job_id,
                job: Arc::new(job),
            })
        }
        transfer_notification::Which::Start(_) => Ok(TransferNotification::Start { arena, job_id }),
        transfer_notification::Which::Finish(update_reader_result) => {
            let update_reader = update_reader_result?;
            let progress_reader = update_reader.get_progress()?;
            let progress = parse_progress(progress_reader)?;

            Ok(TransferNotification::Stop {
                arena,
                job_id,
                progress,
            })
        }
        transfer_notification::Which::UpdateByteCount(reader) => {
            let reader = reader?;
            Ok(TransferNotification::UpdateByteCount {
                arena,
                job_id,
                current_bytes: reader.get_current_bytes(),
                total_bytes: reader.get_total_bytes(),
            })
        }
        transfer_notification::Which::UpdateAction(reader) => {
            let reader = reader?;
            let action = parse_action(reader.get_action()?)?.ok_or_else(|| {
                capnp::Error::failed("A JobAction must be set in UpdateAction".to_string())
            })?;

            Ok(TransferNotification::UpdateAction {
                arena,
                job_id,
                action,
            })
        }
    }
}

/// Convert capnp JobInfo to rust.
fn parse_job_info(reader: control_capnp::job_info::Reader<'_>) -> Result<JobInfo, capnp::Error> {
    let arena = parse_arena(reader.get_arena()?)?;
    let id = JobId(reader.get_id());
    let job_reader = reader.get_job()?;
    let job = parse_job(job_reader)?;
    let progress_reader = reader.get_progress()?;
    let progress = parse_progress(progress_reader)?;
    let action = parse_action(reader.get_action()?)?;
    let byte_progress = if reader.has_byte_progress() {
        let byte_progress_reader = reader.get_byte_progress()?;
        Some((
            byte_progress_reader.get_current(),
            byte_progress_reader.get_total(),
        ))
    } else {
        None
    };

    Ok(JobInfo {
        arena,
        id,
        job: Arc::new(job),
        progress,
        action,
        byte_progress,
    })
}

fn parse_job(job_reader: control_capnp::job::Reader<'_>) -> Result<Job, capnp::Error> {
    let path = parse_path(job_reader.get_path()?)?;
    let hash = parse_hash(job_reader.get_hash()?)?;

    Ok(Job::Download(path, hash))
}

fn parse_progress(
    progress_reader: control_capnp::job_progress::Reader<'_>,
) -> Result<JobProgress, capnp::Error> {
    match progress_reader.get_type()? {
        control_capnp::job_progress::Type::Pending => Ok(JobProgress::Pending),
        control_capnp::job_progress::Type::Running => Ok(JobProgress::Running),
        control_capnp::job_progress::Type::Done => Ok(JobProgress::Done),
        control_capnp::job_progress::Type::NoPeers => Ok(JobProgress::NoPeers),
        control_capnp::job_progress::Type::Abandoned => Ok(JobProgress::Abandoned),
        control_capnp::job_progress::Type::Cancelled => Ok(JobProgress::Cancelled),
        control_capnp::job_progress::Type::Failed => {
            let message = progress_reader.get_message()?.to_str()?.to_string();
            Ok(JobProgress::Failed(message))
        }
    }
}

fn parse_action(action: control_capnp::JobAction) -> Result<Option<JobAction>, capnp::Error> {
    match action {
        control_capnp::JobAction::None => Ok(None),
        control_capnp::JobAction::Download => Ok(Some(JobAction::Download)),
        control_capnp::JobAction::Verify => Ok(Some(JobAction::Verify)),
        control_capnp::JobAction::Repair => Ok(Some(JobAction::Repair)),
    }
}

fn parse_arena(reader: capnp::text::Reader<'_>) -> Result<Arena, capnp::Error> {
    Ok(Arena::from(reader.to_str()?))
}

fn parse_path(reader: capnp::text::Reader<'_>) -> Result<Path, capnp::Error> {
    Path::parse(reader.to_str()?).map_err(|e| capnp::Error::failed(e.to_string()))
}

fn parse_hash(hash: &[u8]) -> Result<Hash, capnp::Error> {
    let hash: [u8; 32] = hash
        .try_into()
        .map_err(|_| capnp::Error::failed("invalid hash".to_string()))?;

    Ok(Hash(hash))
}

#[cfg(test)]
mod tests {
    use super::*;
    use capnp::message::Builder;
    use capnp::serialize_packed;

    fn fill_notification(
        source: TransferNotification,
        mut dest: transfer_notification::Builder<'_>,
    ) {
        let arena = source.arena();
        let job_id = source.job_id();

        dest.set_arena(arena.as_str());
        dest.set_job_id(job_id.as_u64());
        match &source {
            TransferNotification::New { job, .. } => {
                fill_job(job, dest.reborrow().init_new().init_job());
            }
            TransferNotification::Start { .. } => {
                dest.reborrow().init_start();
            }
            TransferNotification::Stop { progress, .. } => {
                fill_progress(progress, dest.reborrow().init_finish().init_progress());
            }
            TransferNotification::UpdateAction { action, .. } => {
                let mut update = dest.reborrow().init_update_action();
                update.set_action(to_capnp_action(Some(action)));
            }
            TransferNotification::UpdateByteCount {
                current_bytes,
                total_bytes,
                ..
            } => {
                let mut update = dest.reborrow().init_update_byte_count();
                update.set_current_bytes(*current_bytes);
                update.set_total_bytes(*total_bytes);
            }
        }
    }

    fn fill_job_info(source: &JobInfo, mut dest: control_capnp::job_info::Builder<'_>) {
        dest.set_arena(source.arena.as_str());
        dest.set_id(source.id.as_u64());
        fill_job(&source.job, dest.reborrow().init_job());
        fill_progress(&source.progress, dest.reborrow().init_progress());
        dest.set_action(to_capnp_action(source.action.as_ref()));
        if let Some((current, total)) = source.byte_progress {
            let mut byte_progress = dest.init_byte_progress();
            byte_progress.set_current(current);
            byte_progress.set_total(total);
        }
    }

    fn fill_job(job: &Arc<Job>, mut builder: control_capnp::job::Builder<'_>) {
        builder.set_path(job.path().as_str());
        builder.set_hash(&job.hash().0);
    }

    fn fill_progress(
        source: &JobProgress,
        mut progress_builder: control_capnp::job_progress::Builder<'_>,
    ) {
        match source {
            JobProgress::Pending => {
                progress_builder.set_type(control_capnp::job_progress::Type::Pending);
            }
            JobProgress::Running => {
                progress_builder.set_type(control_capnp::job_progress::Type::Running);
            }
            JobProgress::Done => {
                progress_builder.set_type(control_capnp::job_progress::Type::Done);
            }
            JobProgress::NoPeers => {
                progress_builder.set_type(control_capnp::job_progress::Type::NoPeers);
            }
            JobProgress::Abandoned => {
                progress_builder.set_type(control_capnp::job_progress::Type::Abandoned);
            }
            JobProgress::Cancelled => {
                progress_builder.set_type(control_capnp::job_progress::Type::Cancelled);
            }
            JobProgress::Failed(msg) => {
                progress_builder.set_type(control_capnp::job_progress::Type::Failed);
                progress_builder.set_message(msg);
            }
        }
    }

    fn to_capnp_action(action: Option<&JobAction>) -> control_capnp::JobAction {
        match action {
            Some(JobAction::Download) => control_capnp::JobAction::Download,
            Some(JobAction::Verify) => control_capnp::JobAction::Verify,
            Some(JobAction::Repair) => control_capnp::JobAction::Repair,
            None => control_capnp::JobAction::None,
        }
    }

    fn create_test_notification() -> TransferNotification {
        let arena = Arena::from("test-arena");
        let job_id = JobId(123);
        let path = Path::parse("test/file.txt").unwrap();
        let hash = Hash([0x42; 32]);
        let job = Job::Download(path, hash);

        TransferNotification::New {
            arena,
            job_id,
            job: Arc::new(job),
        }
    }

    fn round_trip_test(original: TransferNotification) {
        let mut message = Builder::new_default();
        let mut builder = message.init_root::<transfer_notification::Builder>();
        fill_notification(original.clone(), builder.reborrow());

        let msg_reader = message.into_reader();
        let reader = msg_reader
            .get_root::<transfer_notification::Reader>()
            .unwrap();
        let parsed = parse_notification(reader).unwrap();

        assert_eq!(original, parsed);
    }

    #[test]
    fn parse_new_download_notification() {
        round_trip_test(create_test_notification());
    }

    #[test]
    fn parse_start_notification() {
        round_trip_test(TransferNotification::Start {
            arena: Arena::from("test-arena"),
            job_id: JobId(123),
        });
    }

    #[test]
    fn parse_update_byte_count_notification() {
        round_trip_test(TransferNotification::UpdateByteCount {
            arena: Arena::from("test-arena"),
            job_id: JobId(123),
            current_bytes: 42,
            total_bytes: 100,
        });
    }

    #[test]
    fn parse_all_job_actions() {
        let arena = Arena::from("test-arena");
        let job_id = JobId(123);

        for action in [JobAction::Download, JobAction::Verify, JobAction::Repair] {
            round_trip_test(TransferNotification::UpdateAction {
                arena,
                job_id,
                action,
            });
        }
    }

    #[test]
    fn parse_all_job_progress_states() {
        let arena = Arena::from("test-arena");
        let job_id = JobId(123);

        for progress in [
            JobProgress::Running,
            JobProgress::Done,
            JobProgress::Abandoned,
            JobProgress::Cancelled,
            JobProgress::Failed("Test error".to_string()),
        ] {
            round_trip_test(TransferNotification::Stop {
                arena,
                job_id,
                progress,
            });
        }
    }

    #[test]
    fn serialize_packed_round_trip() {
        let original = create_test_notification();

        let mut message = Builder::new_default();
        let mut builder = message.init_root::<transfer_notification::Builder>();
        fill_notification(original.clone(), builder.reborrow());

        let mut buffer = Vec::new();
        serialize_packed::write_message(&mut buffer, &message).unwrap();

        let message_reader =
            serialize_packed::read_message(&mut &buffer[..], capnp::message::ReaderOptions::new())
                .unwrap();
        let reader = message_reader
            .get_root::<transfer_notification::Reader>()
            .unwrap();
        let parsed = parse_notification(reader).unwrap();

        assert_eq!(original, parsed);
    }

    fn create_test_job_info() -> JobInfo {
        let arena = Arena::from("test-arena");
        let id = JobId(123);
        let path = Path::parse("test/file.txt").unwrap();
        let hash = Hash([0x42; 32]);
        let job = Job::Download(path, hash);

        JobInfo {
            arena,
            id,
            job: Arc::new(job),
            progress: JobProgress::Running,
            action: Some(JobAction::Download),
            byte_progress: Some((42, 100)),
        }
    }

    fn job_info_round_trip_test(original: JobInfo) {
        let mut message = Builder::new_default();
        let mut builder = message.init_root::<control_capnp::job_info::Builder>();
        fill_job_info(&original, builder.reborrow());

        let msg_reader = message.into_reader();
        let reader = msg_reader
            .get_root::<control_capnp::job_info::Reader>()
            .unwrap();
        let parsed = parse_job_info(reader).unwrap();

        assert_eq!(original, parsed);
    }

    #[test]
    fn parse_job_info_download() {
        job_info_round_trip_test(create_test_job_info());
    }

    #[test]
    fn parse_job_info_all_progress_states() {
        let arena = Arena::from("test-arena");
        let id = JobId(123);
        let path = Path::parse("test/file.txt").unwrap();
        let hash = Hash([0x42; 32]);
        let job = Job::Download(path, hash);

        for progress in [
            JobProgress::Pending,
            JobProgress::Running,
            JobProgress::Done,
            JobProgress::Abandoned,
            JobProgress::Cancelled,
            JobProgress::Failed("Test error".to_string()),
        ] {
            let job_info = JobInfo {
                arena,
                id,
                job: Arc::new(job.clone()),
                progress,
                action: Some(JobAction::Download),
                byte_progress: Some((42, 100)),
            };
            job_info_round_trip_test(job_info);
        }
    }

    #[test]
    fn parse_job_info_all_actions() {
        let arena = Arena::from("test-arena");
        let id = JobId(123);
        let path = Path::parse("test/file.txt").unwrap();
        let hash = Hash([0x42; 32]);
        let job = Job::Download(path, hash);

        for action in [JobAction::Download, JobAction::Verify, JobAction::Repair] {
            let job_info = JobInfo {
                arena,
                id,
                job: Arc::new(job.clone()),
                progress: JobProgress::Running,
                action: Some(action),
                byte_progress: Some((42, 100)),
            };
            job_info_round_trip_test(job_info);
        }
    }

    #[test]
    fn parse_job_info_no_action() {
        let arena = Arena::from("test-arena");
        let id = JobId(123);
        let path = Path::parse("test/file.txt").unwrap();
        let hash = Hash([0x42; 32]);
        let job = Job::Download(path, hash);

        let job_info = JobInfo {
            arena,
            id,
            job: Arc::new(job),
            progress: JobProgress::Pending,
            action: None,
            byte_progress: None,
        };
        job_info_round_trip_test(job_info);
    }
}
