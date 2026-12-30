//! Tests of the OOM score raise (Linux): real children of the spawner
//! thread, then the parts of the raise in this process. The parts never
//! write the OOM score file of this process: a raise of the test process
//! could not be undone.

use std::ffi::CString;
use std::io::Write;
use std::time::Duration;

use super::*;
use crate::worker::executor::supervisor::{
    wait_for_exit, ChildExit, ReapedExit, SpawnedChild, Spawner, SpawnerStopReport,
};
use perennial_core_model::core::child_command::ChildCommand;
use perennial_core_model::model_test_support::test_dir::TestDir;
use perennial_core_store::test_support::{LogCapture, SCRIPT_SHELL};

const TEST_WAIT: Duration = Duration::from_secs(10);

/// The exit code of [`waiting_child`].
const WAITING_CHILD_EXIT: i32 = 8;

/// A bash child that waits for the end of its socket, then exits
/// [`WAITING_CHILD_EXIT`]. The spawner appends the socket descriptor, so
/// the script reads it as `$0`.
fn waiting_child() -> ChildCommand {
    ChildCommand {
        program: SCRIPT_SHELL.into(),
        args: vec![
            "-c".into(),
            format!(r#"dd bs=1 count=1 <&"$0" >/dev/null 2>&1; exit {WAITING_CHILD_EXIT}"#).into(),
        ],
    }
}

/// Close the parent end, so the child exits, and return its exit.
async fn close_and_wait(child: SpawnedChild) -> ChildExit {
    let SpawnedChild {
        socket, mut exit, ..
    } = child;
    drop(socket);
    wait_for_exit(&mut exit, TEST_WAIT).await
}

/// The value of this process, which a child inherits when it does not
/// raise its own. Panics when it is already the raised value: a child
/// could then not show a raise.
fn worker_score_below_the_raise() -> i16 {
    let worker = held_oom_score_adj(ScoreHolder::ThisProcess);
    assert!(
        worker < CHILD_OOM_SCORE_ADJ,
        "this test process has oom_score_adj {worker}: a child that inherits it cannot show \
         a raise to {CHILD_OOM_SCORE_ADJ}"
    );
    worker
}

/// A task child (`spawn`) and the handler child (`spawn_exec`) hold the
/// raised OOM score, the spawner logs no failure, and this process, the
/// worker of the test, keeps its own value.
#[tokio::test]
async fn a_spawned_child_holds_the_raised_oom_score_and_the_worker_keeps_its_own() {
    let worker_before = worker_score_below_the_raise();
    let capture = LogCapture::new();
    let _guard = capture.set_default();
    let spawner = Spawner::start().unwrap();
    let handle = spawner.handle();
    let task_child = handle.spawn(waiting_child()).await.unwrap();
    let handler_child = handle.spawn_exec(waiting_child()).await.unwrap();

    let held = [
        held_oom_score_adj(ScoreHolder::Child(task_child.pid)),
        held_oom_score_adj(ScoreHolder::Child(handler_child.pid)),
    ];
    let worker_after = held_oom_score_adj(ScoreHolder::ThisProcess);

    assert_eq!(held, [CHILD_OOM_SCORE_ADJ; 2]);
    assert_eq!(worker_after, worker_before);
    for child in [task_child, handler_child] {
        assert_eq!(
            close_and_wait(child).await,
            ChildExit::Reaped(ReapedExit::ExitedWith(WAITING_CHILD_EXIT))
        );
    }
    assert_eq!(spawner.stop(TEST_WAIT), SpawnerStopReport::AllReaped);
    let failures = capture.lines_starting(tracing::Level::WARN, "Child pid=");
    assert!(failures.is_empty(), "{failures:?}");
}

/// The text that a child writes.
fn score_text() -> Vec<u8> {
    CHILD_OOM_SCORE_ADJ.to_string().into_bytes()
}

#[test]
fn a_raise_that_writes_the_whole_value_is_raised() {
    let dir = TestDir::new();
    let file = dir.path().join("oom_score_adj");
    std::fs::write(&file, b"").unwrap();
    let path = CString::new(file.display().to_string()).unwrap();

    assert_eq!(raise_own_score(&path, &score_text()), ChildOomScore::Raised);
    assert_eq!(std::fs::read(&file).unwrap(), score_text());
}

#[test]
fn a_raise_whose_file_does_not_open_names_the_errno() {
    let dir = TestDir::new();
    let path = CString::new(dir.path().join("missing").display().to_string()).unwrap();

    assert_eq!(
        raise_own_score(&path, &score_text()),
        ChildOomScore::OpenFailed {
            errno: libc::ENOENT
        }
    );
}

/// `/dev/full` opens for writing and refuses every write with `ENOSPC`.
#[test]
fn a_raise_whose_write_fails_names_the_errno() {
    assert_eq!(
        raise_own_score(c"/dev/full", &score_text()),
        ChildOomScore::WriteFailed {
            errno: libc::ENOSPC
        }
    );
}

#[test]
fn every_score_reads_back_from_its_record() {
    let scores = [
        ChildOomScore::Raised,
        ChildOomScore::OpenFailed {
            errno: libc::EACCES,
        },
        ChildOomScore::WriteFailed { errno: libc::EROFS },
        ChildOomScore::WriteIncomplete,
    ];
    for score in scores {
        assert_eq!(decode(encode(score).bytes()), Ok(score));
    }
}

#[test]
fn bytes_that_form_no_record_are_a_report_loss() {
    let mut longer = encode(ChildOomScore::WriteFailed { errno: libc::EIO })
        .bytes()
        .to_vec();
    longer.push(0);
    let cases: [(&[u8], ReportLoss); 5] = [
        (&[], ReportLoss::Empty),
        (b"X", ReportLoss::NotARecord { length: 1 }),
        (&[RECORD_RAISED, 0], ReportLoss::NotARecord { length: 2 }),
        (
            &[RECORD_OPEN_FAILED, 1, 2],
            ReportLoss::NotARecord { length: 3 },
        ),
        (
            &longer,
            ReportLoss::NotARecord {
                length: RECORD_CAPACITY + 1,
            },
        ),
    ];
    for (bytes, loss) in cases {
        assert_eq!(decode(bytes), Err(loss), "{bytes:?}");
    }
}

#[test]
fn a_report_pipe_with_no_record_reads_as_empty() {
    assert_eq!(ReportPipe::open().unwrap().read(), Err(ReportLoss::Empty));
}

#[test]
fn a_report_pipe_reads_the_record_that_it_holds() {
    let pipe = ReportPipe::open().unwrap();
    let score = ChildOomScore::OpenFailed {
        errno: libc::EACCES,
    };
    let mut writer = std::fs::File::from(pipe.write.try_clone().unwrap());
    writer.write_all(encode(score).bytes()).unwrap();
    drop(writer);

    assert_eq!(pipe.read(), Ok(score));
}

#[test]
fn a_raised_child_logs_nothing() {
    let capture = LogCapture::new();
    let _guard = capture.set_default();
    let mut raises = OomScoreRaises::default();

    raises.note(11, Ok(ChildOomScore::Raised));

    assert!(capture.events().is_empty(), "{:?}", capture.events());
}

/// The first failure is logged with its pid and its cause; later failures
/// of the same spawner are not, whatever their kind.
#[test]
fn only_the_first_failed_raise_of_a_spawner_is_logged() {
    let capture = LogCapture::new();
    let _guard = capture.set_default();
    let mut raises = OomScoreRaises::default();

    raises.note(11, Ok(ChildOomScore::Raised));
    raises.note(
        12,
        Ok(ChildOomScore::OpenFailed {
            errno: libc::EACCES,
        }),
    );
    raises.note(13, Err(ReportLoss::Empty));
    raises.note(14, Ok(ChildOomScore::WriteFailed { errno: libc::EROFS }));

    let logged = capture.lines_starting(tracing::Level::WARN, "Child pid=");
    assert_eq!(logged.len(), 1, "{logged:?}");
    assert_eq!(logged[0].field("pid"), Some("12"));
    let cause = io::Error::from_raw_os_error(libc::EACCES).to_string();
    assert!(logged[0].message.contains(&cause), "{logged:?}");
    assert_eq!(capture.events().len(), 1, "{:?}", capture.events());
}

#[test]
fn a_first_report_loss_is_logged_with_its_cause() {
    let capture = LogCapture::new();
    let _guard = capture.set_default();
    let mut raises = OomScoreRaises::default();

    raises.note(21, Err(ReportLoss::ReadFailed { errno: libc::EIO }));
    raises.note(22, Err(ReportLoss::Empty));

    let logged = capture.lines_starting(tracing::Level::WARN, "Child pid=21 gave no report");
    assert_eq!(logged.len(), 1, "{:?}", capture.events());
    let cause = io::Error::from_raw_os_error(libc::EIO).to_string();
    assert!(logged[0].message.contains(&cause), "{logged:?}");
    assert_eq!(capture.events().len(), 1, "{:?}", capture.events());
}

#[test]
fn a_worker_value_at_the_limit_keeps_the_children_preferred() {
    let adj = WORKER_OOM_SCORE_ADJ_WEAKENS_CHILDREN_ABOVE;
    assert_eq!(
        judge_worker_score(Ok(adj)),
        WorkerScoreVerdict::ChildrenPreferred { adj },
    );
    assert_eq!(
        judge_worker_score(Ok(0)),
        WorkerScoreVerdict::ChildrenPreferred { adj: 0 },
    );
    assert_eq!(
        judge_worker_score(Ok(-997)),
        WorkerScoreVerdict::ChildrenPreferred { adj: -997 },
    );
}

#[test]
fn a_worker_value_above_the_limit_weakens_the_children() {
    let adj = WORKER_OOM_SCORE_ADJ_WEAKENS_CHILDREN_ABOVE + 1;
    assert_eq!(
        judge_worker_score(Ok(adj)),
        WorkerScoreVerdict::ChildrenWeakened { adj },
    );
    assert_eq!(
        judge_worker_score(Ok(992)),
        WorkerScoreVerdict::ChildrenWeakened { adj: 992 },
    );
}

#[test]
fn a_worker_value_that_cannot_be_read_is_not_read() {
    assert_eq!(
        judge_worker_score(Err("read: denied".to_owned())),
        WorkerScoreVerdict::NotRead {
            cause: "read: denied".to_owned()
        },
    );
}

#[test]
fn a_missing_score_file_is_a_read_error_naming_the_path() {
    let error = read_worker_score("/nonexistent/oom_score_adj").expect_err("no such file");
    assert!(error.contains("/nonexistent/oom_score_adj"), "{error}");
}
