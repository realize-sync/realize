use super::control_capnp::{self, transfer_notification};
use crate::consensus::types::{JobAction, TransferNotification, TransferState};
use realize_storage::{Job, JobInfo, JobStatus, SanityCheck, StorageError};
use realize_types::{Arena, Path, Peer};
use std::os::unix::ffi::OsStrExt;

pub(crate) fn fill_attr_error(
    err: StorageError,
    mut res: control_capnp::attr_error::Builder<'_>,
) -> Result<(), capnp::Error> {
    match err {
        StorageError::NoSuchAttribute => {
            res.set_no_such_attribute(());
        }
        StorageError::InvalidAttributeValue => {
            res.set_invalid_attribute_value(());
        }
        StorageError::UnknownArena(_) => {
            res.set_unknown_arena(());
        }
        StorageError::NotFound => {
            res.set_path_not_found(());
        }
        _ => {
            return Err(storage_err(err));
        }
    }

    Ok(())
}

/// Straightforward conversion from storage error to capnp error
/// that's just good enough to get started.
pub(crate) fn storage_err(err: StorageError) -> capnp::Error {
    capnp::Error::failed(format!("{err:?}"))
}

pub(crate) fn fill_issue(
    path: &std::path::Path,
    check: SanityCheck,
    mut dest: control_capnp::sanity_check_issue::Builder<'_>,
) {
    dest.set_path(path.as_os_str().as_bytes());
    dest.set_check(match check {
        SanityCheck::Exists => control_capnp::sanity_check_issue::Check::Exists,
        SanityCheck::ReadableDir => control_capnp::sanity_check_issue::Check::ReadableDir,
        SanityCheck::WritableDir => control_capnp::sanity_check_issue::Check::WritableDir,
        SanityCheck::SameDevice => control_capnp::sanity_check_issue::Check::SameDevice,
    });
}

pub(crate) fn fill_notification(
    source: &TransferNotification,
    mut dest: transfer_notification::Builder<'_>,
) {
    dest.set_arena(source.arena().as_str());
    dest.set_path_id(source.pathid().as_u64());
    dest.set_job_id(source.job_id().as_u64());
    match source {
        TransferNotification::Pending { .. } => {
            dest.set_pending(());
        }
        TransferNotification::Idle { .. } => {
            dest.set_idle(());
        }
        TransferNotification::Start { .. } => {
            dest.set_start(());
        }
        TransferNotification::Stop { status, .. } => {
            fill_job_status(status, dest.reborrow().init_stop().init_status());
        }
        TransferNotification::UpdateAction { action, .. } => {
            let mut update = dest.reborrow().init_update_action();
            update.set_action(match action {
                JobAction::Download => control_capnp::JobAction::Download,
                JobAction::Verify => control_capnp::JobAction::Verify,
                JobAction::Repair => control_capnp::JobAction::Repair,
            });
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

pub(crate) fn fill_job_status(
    status: &JobStatus,
    mut dest: control_capnp::job_status::Builder<'_>,
) {
    match status {
        JobStatus::Done => dest.set_done(()),
        JobStatus::Abandoned(reason) => dest.set_abandoned(reason),
        JobStatus::Cancelled => dest.set_cancelled(()),
        JobStatus::NoPeers => dest.set_no_peers(()),
        JobStatus::Failed => dest.set_failed(()),
    }
}

pub(crate) fn fill_job_info(
    source: &JobInfo,
    state: TransferState,
    mut dest: control_capnp::job_info::Builder<'_>,
) {
    dest.set_arena(source.arena.as_str());
    dest.set_pathid(source.pathid.as_u64());
    dest.set_id(source.jobid.as_u64());
    fill_job(&source.job, dest.reborrow().init_job());
    dest.set_state(fill_transfer_state(state));
    dest.set_failure_count(source.failure_count);
    dest.set_backoff(source.backoff.map(|t| t.as_secs()).unwrap_or(0));
    if let Some((avail, total)) = &source.availability {
        dest.set_total_bytes(*total);
        dest.set_available_bytes(*avail);
    }
}

pub(crate) fn fill_transfer_state(state: TransferState) -> control_capnp::TransferState {
    match state {
        TransferState::Idle => control_capnp::TransferState::Idle,
        TransferState::Pending => control_capnp::TransferState::Pending,
        TransferState::Running => control_capnp::TransferState::Running,
    }
}

pub(crate) fn fill_job(job: &Job, mut builder: control_capnp::job::Builder<'_>) {
    builder.set_path(job.path().as_str());
    builder.set_hash(&job.hash().0);
}

// These capnp parse_ functions are duplicates of these found in household.rs.
//
// TODO: consolidate these somewhere

pub(crate) fn parse_arena(reader: capnp::text::Reader<'_>) -> Result<Arena, capnp::Error> {
    Ok(Arena::from(reader.to_str()?))
}

pub(crate) fn parse_path(reader: capnp::text::Reader<'_>) -> Result<Path, capnp::Error> {
    Path::parse(reader.to_str()?).map_err(|e| capnp::Error::failed(e.to_string()))
}

pub(crate) fn parse_peer(reader: capnp::text::Reader<'_>) -> Result<Peer, capnp::Error> {
    Ok(Peer::from(reader.to_str()?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use realize_storage::{JobId, PathId};
    use realize_types::{Hash, UnixTime};
    use std::ffi::OsStr;
    use std::io;
    use std::path::Path as StdPath;

    #[test]
    fn fill_attr_error_maps_known_errors() -> anyhow::Result<()> {
        let cases = [
            (StorageError::NoSuchAttribute, "no_such_attribute"),
            (
                StorageError::InvalidAttributeValue,
                "invalid_attribute_value",
            ),
            (
                StorageError::UnknownArena(Arena::from("missing")),
                "unknown_arena",
            ),
            (StorageError::NotFound, "path_not_found"),
        ];

        for (err, expected) in cases {
            let mut message = capnp::message::Builder::new_default();
            let builder = message.init_root::<control_capnp::attr_error::Builder>();

            fill_attr_error(err, builder)?;

            let reader = message.get_root_as_reader::<control_capnp::attr_error::Reader>()?;
            let actual = match reader.which()? {
                control_capnp::attr_error::Which::NoSuchAttribute(()) => "no_such_attribute",
                control_capnp::attr_error::Which::InvalidAttributeValue(()) => {
                    "invalid_attribute_value"
                }
                control_capnp::attr_error::Which::UnknownArena(()) => "unknown_arena",
                control_capnp::attr_error::Which::PathNotFound(()) => "path_not_found",
            };
            assert_eq!(actual, expected);
        }

        Ok(())
    }

    #[test]
    fn fill_attr_error_returns_error_for_other_storage_errors() -> anyhow::Result<()> {
        let errors = [
            StorageError::PermissionDenied,
            StorageError::NotInAnArena,
            StorageError::Io(io::Error::new(io::ErrorKind::BrokenPipe, "pipe closed")),
        ];

        for err in errors {
            let expected_msg = format!("{err:?}");
            let mut message = capnp::message::Builder::new_default();
            let builder = message.init_root::<control_capnp::attr_error::Builder>();

            let capnp_err = fill_attr_error(err, builder).unwrap_err();

            assert_eq!(capnp_err.kind, capnp::ErrorKind::Failed);
            assert_eq!(capnp_err.extra, expected_msg);
        }

        Ok(())
    }

    #[test]
    fn storage_err_formats_storage_error() -> anyhow::Result<()> {
        let cases = [
            StorageError::NotFound,
            StorageError::UnknownArena(Arena::from("my_arena")),
            StorageError::InconsistentDatabase("corrupted index".to_string()),
        ];

        for err in cases {
            let expected = format!("{err:?}");

            let capnp_err = storage_err(err);

            assert_eq!(capnp_err.kind, capnp::ErrorKind::Failed);
            assert_eq!(capnp_err.extra, expected);
        }

        Ok(())
    }

    #[test]
    fn fill_issue_sets_check_and_path() -> anyhow::Result<()> {
        let cases = [
            (
                StdPath::new("/var/lib/realize/arena"),
                SanityCheck::Exists,
                control_capnp::sanity_check_issue::Check::Exists,
            ),
            (
                StdPath::new("/tmp/readable"),
                SanityCheck::ReadableDir,
                control_capnp::sanity_check_issue::Check::ReadableDir,
            ),
            (
                StdPath::new("/tmp/writable"),
                SanityCheck::WritableDir,
                control_capnp::sanity_check_issue::Check::WritableDir,
            ),
            (
                StdPath::new(""),
                SanityCheck::SameDevice,
                control_capnp::sanity_check_issue::Check::SameDevice,
            ),
        ];

        for (path, check, expected_check) in cases {
            let mut message = capnp::message::Builder::new_default();
            let builder = message.init_root::<control_capnp::sanity_check_issue::Builder>();

            fill_issue(path, check, builder);

            let reader =
                message.get_root_as_reader::<control_capnp::sanity_check_issue::Reader>()?;
            assert_eq!(reader.get_check()?, expected_check);
            assert_eq!(reader.get_path()?, path.as_os_str().as_bytes());
        }

        Ok(())
    }

    #[test]
    fn fill_issue_preserves_non_utf8_path() -> anyhow::Result<()> {
        let raw_bytes = b"/tmp/arena-\xff\xfe/dir";
        let path = StdPath::new(OsStr::from_bytes(raw_bytes));
        let mut message = capnp::message::Builder::new_default();
        let builder = message.init_root::<control_capnp::sanity_check_issue::Builder>();

        fill_issue(path, SanityCheck::Exists, builder);

        let reader = message.get_root_as_reader::<control_capnp::sanity_check_issue::Reader>()?;
        assert_eq!(
            reader.get_check()?,
            control_capnp::sanity_check_issue::Check::Exists
        );
        assert_eq!(reader.get_path()?, raw_bytes);

        Ok(())
    }

    #[test]
    fn fill_notification_state_transitions() -> anyhow::Result<()> {
        let cases = [
            (
                TransferNotification::Pending {
                    arena: Arena::from("arena1"),
                    job_id: JobId(0),
                    pathid: PathId(0),
                },
                "arena1",
                0,
                0,
                "pending",
            ),
            (
                TransferNotification::Idle {
                    arena: Arena::from("arena2"),
                    job_id: JobId(42),
                    pathid: PathId(123),
                },
                "arena2",
                42,
                123,
                "idle",
            ),
            (
                TransferNotification::Start {
                    arena: Arena::from("arena3"),
                    job_id: JobId(u64::MAX),
                    pathid: PathId(u64::MAX),
                },
                "arena3",
                u64::MAX,
                u64::MAX,
                "start",
            ),
        ];

        for (notif, expected_arena, expected_job_id, expected_path_id, expected_variant) in cases {
            let mut message = capnp::message::Builder::new_default();
            let builder = message.init_root::<transfer_notification::Builder>();

            fill_notification(&notif, builder);

            let reader = message.get_root_as_reader::<transfer_notification::Reader>()?;
            assert_eq!(reader.get_arena()?.to_str()?, expected_arena);
            assert_eq!(reader.get_job_id(), expected_job_id);
            assert_eq!(reader.get_path_id(), expected_path_id);
            let actual_variant = match reader.which()? {
                transfer_notification::Which::Pending(()) => "pending",
                transfer_notification::Which::Idle(()) => "idle",
                transfer_notification::Which::Start(()) => "start",
                _ => anyhow::bail!("unexpected notification variant"),
            };
            assert_eq!(actual_variant, expected_variant);
        }

        Ok(())
    }

    #[test]
    fn fill_notification_stop() -> anyhow::Result<()> {
        let statuses = [
            JobStatus::Done,
            JobStatus::Abandoned("corrupted blob"),
            JobStatus::Cancelled,
            JobStatus::NoPeers,
            JobStatus::Failed,
        ];

        for (i, status) in statuses.into_iter().enumerate() {
            let notif = TransferNotification::Stop {
                arena: Arena::from("arena1"),
                job_id: JobId(100 + i as u64),
                pathid: PathId(200 + i as u64),
                status: status.clone(),
            };
            let mut message = capnp::message::Builder::new_default();
            let builder = message.init_root::<transfer_notification::Builder>();

            fill_notification(&notif, builder);

            let reader = message.get_root_as_reader::<transfer_notification::Reader>()?;
            assert_eq!(reader.get_arena()?.to_str()?, "arena1");
            assert_eq!(reader.get_job_id(), 100 + i as u64);
            assert_eq!(reader.get_path_id(), 200 + i as u64);
            match reader.which()? {
                transfer_notification::Which::Stop(stop) => {
                    let status_reader = stop?.get_status()?;
                    match (status, status_reader.which()?) {
                        (JobStatus::Done, control_capnp::job_status::Which::Done(())) => {}
                        (
                            JobStatus::Abandoned(expected_reason),
                            control_capnp::job_status::Which::Abandoned(actual_reason),
                        ) => {
                            assert_eq!(actual_reason?.to_str()?, expected_reason);
                        }
                        (JobStatus::Cancelled, control_capnp::job_status::Which::Cancelled(())) => {
                        }
                        (JobStatus::NoPeers, control_capnp::job_status::Which::NoPeers(())) => {}
                        (JobStatus::Failed, control_capnp::job_status::Which::Failed(())) => {}
                        _ => anyhow::bail!("mismatched job status in stop notification"),
                    }
                }
                _ => anyhow::bail!("expected Stop notification"),
            }
        }

        Ok(())
    }

    #[test]
    fn fill_notification_update_action() -> anyhow::Result<()> {
        let cases = [
            (JobAction::Download, control_capnp::JobAction::Download),
            (JobAction::Verify, control_capnp::JobAction::Verify),
            (JobAction::Repair, control_capnp::JobAction::Repair),
        ];

        for (action, expected_action) in cases {
            let notif = TransferNotification::UpdateAction {
                arena: Arena::from("arena1"),
                job_id: JobId(7),
                pathid: PathId(70),
                action,
            };
            let mut message = capnp::message::Builder::new_default();
            let builder = message.init_root::<transfer_notification::Builder>();

            fill_notification(&notif, builder);

            let reader = message.get_root_as_reader::<transfer_notification::Reader>()?;
            assert_eq!(reader.get_arena()?.to_str()?, "arena1");
            assert_eq!(reader.get_job_id(), 7);
            assert_eq!(reader.get_path_id(), 70);
            match reader.which()? {
                transfer_notification::Which::UpdateAction(update) => {
                    assert_eq!(update?.get_action()?, expected_action);
                }
                _ => anyhow::bail!("expected UpdateAction notification"),
            }
        }

        Ok(())
    }

    #[test]
    fn fill_notification_update_byte_count() -> anyhow::Result<()> {
        let cases = [(0, 0), (512, 1024), (2048, 1024), (u64::MAX, u64::MAX)];

        for (current_bytes, total_bytes) in cases {
            let notif = TransferNotification::UpdateByteCount {
                arena: Arena::from("arena1"),
                job_id: JobId(9),
                pathid: PathId(90),
                current_bytes,
                total_bytes,
            };
            let mut message = capnp::message::Builder::new_default();
            let builder = message.init_root::<transfer_notification::Builder>();

            fill_notification(&notif, builder);

            let reader = message.get_root_as_reader::<transfer_notification::Reader>()?;
            assert_eq!(reader.get_arena()?.to_str()?, "arena1");
            assert_eq!(reader.get_job_id(), 9);
            assert_eq!(reader.get_path_id(), 90);
            match reader.which()? {
                transfer_notification::Which::UpdateByteCount(update) => {
                    let update = update?;
                    assert_eq!(update.get_current_bytes(), current_bytes);
                    assert_eq!(update.get_total_bytes(), total_bytes);
                }
                _ => anyhow::bail!("expected UpdateByteCount notification"),
            }
        }

        Ok(())
    }

    #[test]
    fn fill_job_status_maps_all_variants() -> anyhow::Result<()> {
        let cases = [
            JobStatus::Done,
            JobStatus::Abandoned("too many failures"),
            JobStatus::Abandoned(""),
            JobStatus::Cancelled,
            JobStatus::NoPeers,
            JobStatus::Failed,
        ];

        for status in cases {
            let mut message = capnp::message::Builder::new_default();
            let builder = message.init_root::<control_capnp::job_status::Builder>();

            fill_job_status(&status, builder);

            let reader = message.get_root_as_reader::<control_capnp::job_status::Reader>()?;
            match (&status, reader.which()?) {
                (JobStatus::Done, control_capnp::job_status::Which::Done(())) => {}
                (
                    JobStatus::Abandoned(expected),
                    control_capnp::job_status::Which::Abandoned(actual),
                ) => {
                    assert_eq!(actual?.to_str()?, *expected);
                }
                (JobStatus::Cancelled, control_capnp::job_status::Which::Cancelled(())) => {}
                (JobStatus::NoPeers, control_capnp::job_status::Which::NoPeers(())) => {}
                (JobStatus::Failed, control_capnp::job_status::Which::Failed(())) => {}
                _ => anyhow::bail!("unexpected job status for {status:?}"),
            }
        }

        Ok(())
    }

    #[test]
    fn fill_job_info_populates_all_fields() -> anyhow::Result<()> {
        let hash = Hash([0xab; 32]);
        let cases = [
            (
                JobInfo {
                    arena: Arena::from("arena1"),
                    pathid: PathId(0),
                    jobid: JobId(0),
                    job: Job::Download(Path::parse("file.bin")?, hash.clone()),
                    failure_count: 0,
                    backoff: None,
                    availability: None,
                },
                TransferState::Idle,
                control_capnp::TransferState::Idle,
                0,
            ),
            (
                JobInfo {
                    arena: Arena::from("arena2"),
                    pathid: PathId(42),
                    jobid: JobId(99),
                    job: Job::Download(Path::parse("dir/nested/file.bin")?, Hash([0x12; 32])),
                    failure_count: 3,
                    backoff: Some(UnixTime::from_secs(1_700_000_000)),
                    availability: Some((256, 1024)),
                },
                TransferState::Pending,
                control_capnp::TransferState::Pending,
                1_700_000_000,
            ),
            (
                JobInfo {
                    arena: Arena::from("arena3"),
                    pathid: PathId(u64::MAX),
                    jobid: JobId(u64::MAX),
                    job: Job::Download(Path::root(), Hash([0xff; 32])),
                    failure_count: u32::MAX,
                    backoff: Some(UnixTime::from_secs(u64::MAX)),
                    availability: Some((u64::MAX, u64::MAX)),
                },
                TransferState::Running,
                control_capnp::TransferState::Running,
                u64::MAX,
            ),
        ];

        for (info, state, expected_state, expected_backoff) in cases {
            let mut message = capnp::message::Builder::new_default();
            let builder = message.init_root::<control_capnp::job_info::Builder>();

            fill_job_info(&info, state, builder);

            let reader = message.get_root_as_reader::<control_capnp::job_info::Reader>()?;
            assert_eq!(reader.get_arena()?.to_str()?, info.arena.as_str());
            assert_eq!(reader.get_pathid(), info.pathid.as_u64());
            assert_eq!(reader.get_id(), info.jobid.as_u64());
            let job_reader = reader.get_job()?;
            assert_eq!(job_reader.get_path()?.to_str()?, info.job.path().as_str());
            assert_eq!(job_reader.get_hash()?, &info.job.hash().0);
            assert_eq!(reader.get_state()?, expected_state);
            assert_eq!(reader.get_failure_count(), info.failure_count);
            assert_eq!(reader.get_backoff(), expected_backoff);

            assert_eq!(
                if reader.get_total_bytes() != 0 {
                    Some((reader.get_available_bytes(), reader.get_total_bytes()))
                } else {
                    None
                },
                info.availability
            );
        }

        Ok(())
    }

    #[test]
    fn fill_job_info_backoff_handling() -> anyhow::Result<()> {
        let cases = [
            (None, 0),
            (Some(UnixTime::ZERO), 0),
            (
                Some(UnixTime::new(1_700_000_000, 999_999_999)),
                1_700_000_000,
            ),
        ];

        for (backoff, expected_secs) in cases {
            let info = JobInfo {
                arena: Arena::from("arena"),
                pathid: PathId(1),
                jobid: JobId(2),
                job: Job::Download(Path::parse("a")?, Hash([1; 32])),
                failure_count: 1,
                backoff,
                availability: Some((128, 512)),
            };
            let mut message = capnp::message::Builder::new_default();
            let builder = message.init_root::<control_capnp::job_info::Builder>();

            fill_job_info(&info, TransferState::Idle, builder);

            let reader = message.get_root_as_reader::<control_capnp::job_info::Reader>()?;
            assert_eq!(reader.get_backoff(), expected_secs);
        }

        Ok(())
    }

    #[test]
    fn fill_transfer_state_maps_all_variants() -> anyhow::Result<()> {
        assert_eq!(
            fill_transfer_state(TransferState::Idle),
            control_capnp::TransferState::Idle
        );
        assert_eq!(
            fill_transfer_state(TransferState::Pending),
            control_capnp::TransferState::Pending
        );
        assert_eq!(
            fill_transfer_state(TransferState::Running),
            control_capnp::TransferState::Running
        );

        Ok(())
    }

    #[test]
    fn fill_job_sets_path_and_hash() -> anyhow::Result<()> {
        let mut bytes = [0u8; 32];
        for (i, b) in bytes.iter_mut().enumerate() {
            *b = i as u8;
        }
        let cases = [
            Job::Download(Path::parse("dir/sub/file.txt")?, Hash(bytes)),
            Job::Download(Path::root(), Hash([0; 32])),
        ];

        for job in cases {
            let mut message = capnp::message::Builder::new_default();
            let builder = message.init_root::<control_capnp::job::Builder>();

            fill_job(&job, builder);

            let reader = message.get_root_as_reader::<control_capnp::job::Reader>()?;
            assert_eq!(reader.get_path()?.to_str()?, job.path().as_str());
            assert_eq!(reader.get_hash()?, &job.hash().0);
        }

        Ok(())
    }

    #[test]
    fn parse_arena_succeeds_for_valid_utf8() -> anyhow::Result<()> {
        let cases = ["my_arena", "", "aréna-日本語"];

        for name in cases {
            let reader = capnp::text::Reader(name.as_bytes());

            let arena = parse_arena(reader)?;

            assert_eq!(arena, Arena::from(name));
        }

        Ok(())
    }

    #[test]
    fn parse_arena_rejects_invalid_utf8() -> anyhow::Result<()> {
        let reader = capnp::text::Reader(&[0xff, 0xfe]);

        let err = parse_arena(reader).unwrap_err();

        assert!(matches!(
            err.kind,
            capnp::ErrorKind::TextContainsNonUtf8Data(_)
        ));

        Ok(())
    }

    #[test]
    fn parse_path_succeeds_for_valid_paths() -> anyhow::Result<()> {
        let cases = [
            ("", Path::root()),
            ("file.txt", Path::parse("file.txt")?),
            ("a/b/c.bin", Path::parse("a/b/c.bin")?),
            ("dir/café/ファイル", Path::parse("dir/café/ファイル")?),
        ];

        for (raw, expected) in cases {
            let reader = capnp::text::Reader(raw.as_bytes());

            let path = parse_path(reader)?;

            assert_eq!(path, expected);
        }

        Ok(())
    }

    #[test]
    fn parse_path_rejects_invalid_paths() -> anyhow::Result<()> {
        let invalid = [
            "/leading/slash",
            "trailing/slash/",
            "double//slash",
            ".",
            "..",
            "./foo",
            "foo/./bar",
            "foo/../bar",
            "foo/..",
        ];

        for raw in invalid {
            let reader = capnp::text::Reader(raw.as_bytes());

            let err = parse_path(reader).unwrap_err();

            assert_eq!(err.kind, capnp::ErrorKind::Failed);
        }

        Ok(())
    }

    #[test]
    fn parse_path_rejects_invalid_utf8() -> anyhow::Result<()> {
        let reader = capnp::text::Reader(&[0xff, 0xfe]);

        let err = parse_path(reader).unwrap_err();

        assert!(matches!(
            err.kind,
            capnp::ErrorKind::TextContainsNonUtf8Data(_)
        ));

        Ok(())
    }

    #[test]
    fn parse_peer_succeeds_for_valid_utf8() -> anyhow::Result<()> {
        let cases = ["peer-a", "", "peer-αβγ"];

        for name in cases {
            let reader = capnp::text::Reader(name.as_bytes());

            let peer = parse_peer(reader)?;

            assert_eq!(peer, Peer::from(name));
        }

        Ok(())
    }

    #[test]
    fn parse_peer_rejects_invalid_utf8() -> anyhow::Result<()> {
        let reader = capnp::text::Reader(&[0xff, 0xfe]);

        let err = parse_peer(reader).unwrap_err();

        assert!(matches!(
            err.kind,
            capnp::ErrorKind::TextContainsNonUtf8Data(_)
        ));

        Ok(())
    }
}
