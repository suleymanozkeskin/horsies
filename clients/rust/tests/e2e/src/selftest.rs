//! Self-tests of the harness: each check fails on a planted bad value, and passes on a good one (so a check that always
//! passes or always fails is found). Tests of the ledger checks run on a scratch database; the tests of the launcher run
//! plain processes.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::time::Duration;

use chrono::{DateTime, TimeZone, Utc};
use perennial::{BuiltInCode, EndedBy, Origin, RunId, WakeUpEndCode};

use crate::harness::{
    RangeOutcome, Scenario, WorkerExit, try_wait_until, wait_until, when_range_open,
};
use crate::invariants::{
    self, AttemptSpan, LOSS_ATTEMPT_CODES, SpanEnd, WORKER_LIVED_ON_CODES, body_key,
    check_body_starts, check_body_starts_after_crash, check_effects_once,
    check_effects_once_after_crash, check_lost_spans, check_span_sequence, check_tokens_grow,
    effect_set, is_wake_up_loss, same_origin,
};
use crate::ledger::{self, BodyAttempt, GateAnswer, StoppableGateAnswer};

fn at(second: u32) -> DateTime<Utc> {
    match Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, second).single() {
        Some(time) => time,
        None => panic!("{second} is not a second of a minute"),
    }
}

fn span(number: u32, claimed: u32, began: u32, ended: u32, end: SpanEnd) -> AttemptSpan {
    AttemptSpan {
        number,
        worker: "worker-1".to_owned(),
        claimed_at: at(claimed),
        began_at: Some(at(began)),
        over_at: Some(at(ended)),
        end,
    }
}

fn lost(ended_by: EndedBy) -> SpanEnd {
    SpanEnd::EndedByEngine {
        code: perennial::AttemptEndCode::BuiltIn(BuiltInCode::AttemptLostWithWorker),
        ended_by,
    }
}

fn facts(attempt: u32, token: u64) -> BodyAttempt {
    BodyAttempt {
        operation_key: "operation".to_owned(),
        attempt,
        fencing_token: token,
    }
}

async fn scratch(label: &str) -> Scenario {
    match Scenario::start("unused-worker-binary", label).await {
        Ok(scenario) => scenario,
        Err(error) => panic!("the scratch scenario {label}: {error}"),
    }
}

async fn plant_start(url: &str, body: &str, key: &str, attempt: u32, token: u64) {
    ledger::record_start_at(url, body, key, &facts(attempt, token))
        .await
        .expect("a planted start");
}

async fn plant_effect(url: &str, effect: &str, key: &str, attempt: u32) {
    ledger::apply_effect_at(url, effect, key, &facts(attempt, u64::from(attempt)))
        .await
        .expect("a planted effect");
}

// --- waits

#[tokio::test]
#[should_panic(expected = "the planted state: not reached within")]
async fn wait_until_fails_when_the_state_is_never_reached() {
    let never = async || None::<()>;
    wait_until(never, Duration::from_millis(300), "the planted state").await;
}

#[tokio::test]
async fn wait_until_gives_the_value_once_it_is_reached() {
    let mut reads = 0;
    let third_read = async || {
        reads += 1;
        (reads >= 3).then_some(reads)
    };
    assert_eq!(
        wait_until(third_read, Duration::from_secs(10), "the third read").await,
        3
    );
    assert_eq!(
        try_wait_until(async || None::<()>, Duration::from_millis(100)).await,
        None
    );
}

struct Planted(bool);

impl RangeOutcome for Planted {
    fn is_id_range_not_open(&self) -> bool {
        self.0
    }
}

#[tokio::test]
async fn when_range_open_makes_the_call_again_while_the_id_range_is_closed() {
    let mut calls = 0;
    let closed_twice = async || {
        calls += 1;
        Planted(calls <= 2)
    };
    let last = when_range_open(closed_twice).await;
    assert!(!last.is_id_range_not_open());
    assert_eq!(calls, 3);
}

// --- the ledger

#[tokio::test]
async fn a_second_apply_of_a_key_is_kept_as_a_repeat_and_a_gate_answers() {
    let scenario = scratch("st_ledger").await;
    let url = scenario.url.clone();
    plant_effect(&url, "ship", "A", 1).await;
    plant_effect(&url, "ship", "A", 2).await;
    assert_eq!(ledger::effects(&url).await.expect("effects").len(), 1);
    let repeats = ledger::repeats(&url).await.expect("repeats");
    assert_eq!(repeats.len(), 1);
    assert_eq!(repeats[0].attempt, 2);
    assert_eq!(
        ledger::wait_gate_at(&url, "g", Duration::from_millis(300))
            .await
            .expect("a closed gate"),
        GateAnswer::TimedOut(ledger::GateTimedOut {
            gate: "g".to_owned()
        })
    );
    ledger::open_gate(&url, "g").await.expect("open");
    ledger::open_gate(&url, "g")
        .await
        .expect("open again: no conflict");
    assert_eq!(
        ledger::wait_gate_at(&url, "g", Duration::from_secs(5))
            .await
            .expect("an open gate"),
        GateAnswer::Open
    );
    let stopped = ledger::wait_gate_or_stop_at(&url, "closed", Duration::from_secs(5), || true)
        .await
        .expect("a stop");
    assert_eq!(
        stopped,
        StoppableGateAnswer::Stopped(ledger::GateStopped {
            gate: "closed".to_owned()
        })
    );
    let open = ledger::wait_gate_or_stop_at(&url, "g", Duration::from_secs(5), || true)
        .await
        .expect("an open gate");
    assert_eq!(open, StoppableGateAnswer::Open);
    scenario.finish().expect("no leak");
}

#[tokio::test]
async fn the_ledger_reads_give_the_starts_effects_and_times_in_order() {
    let scenario = scratch("st_reads").await;
    let url = scenario.url.clone();
    plant_start(&url, "reserve", "A", 1, 10).await;
    plant_start(&url, "reserve", "A", 2, 11).await;
    plant_start(&url, "ship", "A", 1, 12).await;
    plant_effect(&url, "reserve", "A", 2).await;
    let starts = ledger::body_starts(&url, None).await.expect("starts");
    assert_eq!(
        starts
            .iter()
            .map(|start| (start.body.as_str(), start.attempt))
            .collect::<Vec<_>>(),
        vec![("reserve", 1), ("reserve", 2), ("ship", 1)]
    );
    assert_eq!(
        ledger::body_starts(&url, Some("ship"))
            .await
            .expect("starts of ship")
            .len(),
        1
    );
    assert_eq!(
        ledger::start_times(&url, "reserve").await.expect("times")["A"].len(),
        2
    );
    assert!(
        ledger::effect_times(&url, "reserve")
            .await
            .expect("effect times")
            .contains_key("A")
    );
    scenario.finish().expect("no leak");
}

// --- invariants on the ledger

#[tokio::test]
#[should_panic(expected = "effects: applied")]
async fn effects_once_fails_on_a_missing_effect() {
    let scenario = scratch("st_eff_missing").await;
    plant_effect(&scenario.url, "reserve", "A", 1).await;
    check_effects_once(&scenario.url, &effect_set(&[("reserve", &["A", "B"])])).await;
}

#[tokio::test]
#[should_panic(expected = "effects applied a second time")]
async fn effects_once_fails_on_an_effect_applied_twice() {
    let scenario = scratch("st_eff_twice").await;
    plant_effect(&scenario.url, "reserve", "A", 1).await;
    plant_effect(&scenario.url, "reserve", "A", 2).await;
    check_effects_once(&scenario.url, &effect_set(&[("reserve", &["A"])])).await;
}

#[tokio::test]
async fn effects_once_passes_on_the_expected_effects() {
    let scenario = scratch("st_eff_ok").await;
    plant_effect(&scenario.url, "reserve", "A", 1).await;
    plant_effect(&scenario.url, "ship", "A", 1).await;
    check_effects_once(
        &scenario.url,
        &effect_set(&[("reserve", &["A"]), ("ship", &["A"]), ("refund", &[])]),
    )
    .await;
    scenario.finish().expect("no leak");
}

#[tokio::test]
#[should_panic(expected = "body starts:")]
async fn body_starts_fail_on_an_extra_start() {
    let scenario = scratch("st_starts_extra").await;
    plant_start(&scenario.url, "ship", "A", 1, 1).await;
    plant_start(&scenario.url, "ship", "A", 2, 2).await;
    let expected: BTreeMap<_, _> = [(body_key("ship", "A"), 1)].into_iter().collect();
    check_body_starts(&scenario.url, &expected).await;
}

#[tokio::test]
async fn body_starts_pass_on_the_exact_counts() {
    let scenario = scratch("st_starts_ok").await;
    plant_start(&scenario.url, "ship", "A", 1, 1).await;
    plant_start(&scenario.url, "ship", "A", 2, 2).await;
    let expected: BTreeMap<_, _> = [(body_key("ship", "A"), 2)].into_iter().collect();
    check_body_starts(&scenario.url, &expected).await;
    scenario.finish().expect("no leak");
}

#[tokio::test]
#[should_panic(expected = "do not strictly grow")]
async fn tokens_grow_fails_on_equal_fencing_tokens() {
    let scenario = scratch("st_tokens_equal").await;
    plant_start(&scenario.url, "ship", "A", 1, 5).await;
    plant_start(&scenario.url, "ship", "A", 2, 5).await;
    check_tokens_grow(&scenario.url, "ship", &[]).await;
}

#[tokio::test]
#[should_panic(expected = "repeat an attempt")]
async fn tokens_grow_fails_on_a_repeated_attempt_number() {
    let scenario = scratch("st_tokens_attempt").await;
    plant_start(&scenario.url, "ship", "A", 1, 5).await;
    plant_start(&scenario.url, "ship", "A", 1, 6).await;
    check_tokens_grow(&scenario.url, "ship", &[]).await;
}

#[tokio::test]
async fn tokens_grow_passes_on_growing_tokens() {
    let scenario = scratch("st_tokens_ok").await;
    plant_start(&scenario.url, "ship", "A", 1, 5).await;
    plant_start(&scenario.url, "ship", "A", 2, 6).await;
    check_tokens_grow(&scenario.url, "ship", &[]).await;
    scenario.finish().expect("no leak");
}

fn lost_at(entries: &[(&str, &str, &[u32])]) -> invariants::LostAttempts {
    entries
        .iter()
        .map(|(body, key, attempts)| {
            (
                body_key(body, key),
                attempts.iter().copied().collect::<BTreeSet<u32>>(),
            )
        })
        .collect()
}

#[tokio::test]
#[should_panic(expected = "does not follow a lost attempt")]
async fn effects_after_a_crash_fail_on_a_repeat_with_no_lost_attempt() {
    let scenario = scratch("st_crash_eff_bad").await;
    plant_effect(&scenario.url, "ship", "A", 1).await;
    plant_effect(&scenario.url, "ship", "A", 2).await;
    let _repeats = check_effects_once_after_crash(
        &scenario.url,
        &effect_set(&[("ship", &["A"])]),
        &lost_at(&[]),
    )
    .await;
}

#[tokio::test]
async fn effects_after_a_crash_allow_a_repeat_that_follows_a_lost_attempt() {
    let scenario = scratch("st_crash_eff_ok").await;
    plant_effect(&scenario.url, "ship", "A", 1).await;
    plant_effect(&scenario.url, "ship", "A", 2).await;
    let repeats = check_effects_once_after_crash(
        &scenario.url,
        &effect_set(&[("ship", &["A"])]),
        &lost_at(&[("ship", "A", &[1])]),
    )
    .await;
    assert_eq!(repeats, 1);
    scenario.finish().expect("no leak");
}

#[tokio::test]
#[should_panic(expected = "extra without a lost body attempt")]
async fn starts_after_a_crash_fail_on_an_extra_start_with_no_lost_attempt() {
    let scenario = scratch("st_crash_starts_bad").await;
    plant_start(&scenario.url, "ship", "A", 1, 1).await;
    plant_start(&scenario.url, "ship", "A", 2, 2).await;
    let normal: BTreeMap<_, _> = [(body_key("ship", "A"), 1)].into_iter().collect();
    let _extra =
        check_body_starts_after_crash(&scenario.url, &normal, &lost_at(&[]), &BTreeSet::new())
            .await;
}

#[tokio::test]
async fn starts_after_a_crash_allow_an_extra_start_for_a_lost_attempt() {
    let scenario = scratch("st_crash_starts_ok").await;
    plant_start(&scenario.url, "ship", "A", 1, 1).await;
    plant_start(&scenario.url, "ship", "A", 2, 2).await;
    let normal: BTreeMap<_, _> = [(body_key("ship", "A"), 1)].into_iter().collect();
    let extra = check_body_starts_after_crash(
        &scenario.url,
        &normal,
        &lost_at(&[("ship", "A", &[1])]),
        &BTreeSet::new(),
    )
    .await;
    assert_eq!(extra, 1);
    scenario.finish().expect("no leak");
}

#[tokio::test]
#[should_panic(expected = "has no body start")]
async fn starts_after_a_crash_fail_when_a_lost_attempt_has_no_retry_start() {
    let scenario = scratch("st_crash_retry").await;
    plant_start(&scenario.url, "ship", "A", 1, 1).await;
    let normal: BTreeMap<_, _> = [(body_key("ship", "A"), 1)].into_iter().collect();
    let _extra = check_body_starts_after_crash(
        &scenario.url,
        &normal,
        &lost_at(&[("ship", "A", &[1])]),
        &BTreeSet::new(),
    )
    .await;
}

// --- invariants on attempts

#[test]
fn an_attempt_sequence_in_order_passes() {
    check_span_sequence(
        &[
            span(1, 0, 1, 5, SpanEnd::Failed),
            span(2, 6, 7, 9, SpanEnd::Completed),
        ],
        "planted",
    );
}

#[test]
#[should_panic(expected = "before the attempt before it ended")]
fn an_attempt_sequence_fails_when_a_retry_is_claimed_before_the_attempt_before_it_ended() {
    check_span_sequence(
        &[
            span(1, 0, 1, 5, SpanEnd::Failed),
            span(2, 4, 6, 9, SpanEnd::Completed),
        ],
        "planted",
    );
}

#[test]
#[should_panic(expected = "before its claim")]
fn an_attempt_sequence_fails_when_a_body_began_before_its_claim() {
    check_span_sequence(&[span(1, 3, 2, 5, SpanEnd::Completed)], "planted");
}

#[test]
#[should_panic(expected = "before it began")]
fn an_attempt_sequence_fails_when_an_attempt_ended_before_it_began() {
    check_span_sequence(&[span(1, 0, 4, 3, SpanEnd::Completed)], "planted");
}

#[test]
#[should_panic(expected = "follows attempt")]
fn an_attempt_sequence_fails_when_the_numbers_go_back() {
    check_span_sequence(
        &[
            span(2, 0, 1, 2, SpanEnd::Failed),
            span(1, 3, 4, 5, SpanEnd::Completed),
        ],
        "planted",
    );
}

#[test]
#[should_panic(expected = "is not ended")]
fn an_attempt_sequence_fails_on_an_open_attempt() {
    let open = AttemptSpan {
        over_at: None,
        end: SpanEnd::Open,
        ..span(1, 0, 1, 2, SpanEnd::Completed)
    };
    check_span_sequence(&[open], "planted");
}

fn retry_on_other_worker() -> AttemptSpan {
    let mut second = span(2, 6, 7, 9, SpanEnd::Completed);
    second.worker = "worker-2".to_owned();
    second
}

#[test]
fn a_lost_attempt_then_a_retry_gives_one_loss() {
    let spans = [
        span(1, 0, 1, 5, lost(EndedBy::Recovery)),
        retry_on_other_worker(),
    ];
    assert_eq!(check_lost_spans(&spans, "worker-1", "planted", true), 1);
}

#[test]
#[should_panic(expected = "was not gone")]
fn a_retry_after_a_recovery_loss_on_the_same_worker_fails() {
    check_span_sequence(
        &[
            span(1, 0, 1, 5, lost(EndedBy::Recovery)),
            span(2, 6, 7, 9, SpanEnd::Completed),
        ],
        "planted",
    );
}

/// An attempt on worker 1 that recovery ended with `code`, and the next one on the same worker.
fn retried_on_the_same_worker(code: BuiltInCode) -> [AttemptSpan; 2] {
    let end = SpanEnd::EndedByEngine {
        code: perennial::AttemptEndCode::BuiltIn(code),
        ended_by: EndedBy::Recovery,
    };
    [span(1, 0, 1, 5, end), span(2, 6, 7, 9, SpanEnd::Completed)]
}

#[test]
fn a_worker_that_lived_on_may_run_the_next_attempt() {
    for code in WORKER_LIVED_ON_CODES {
        check_span_sequence(&retried_on_the_same_worker(code), "planted");
    }
}

#[test]
#[should_panic(expected = "was not gone")]
fn a_retry_on_the_worker_that_stopped_under_the_attempt_fails() {
    check_span_sequence(
        &retried_on_the_same_worker(BuiltInCode::AttemptLostAtWorkerShutdown),
        "planted",
    );
}

#[test]
fn every_loss_code_says_whether_the_worker_is_gone() {
    let gone: Vec<BuiltInCode> = LOSS_ATTEMPT_CODES
        .into_iter()
        .filter(|code| !WORKER_LIVED_ON_CODES.contains(code))
        .collect();
    assert_eq!(
        gone,
        [
            BuiltInCode::AttemptLostWithWorker,
            BuiltInCode::AttemptLostAtWorkerShutdown,
            BuiltInCode::AttemptLostSeatLeaseExpired,
        ]
    );
}

#[test]
#[should_panic(expected = "loss not ended by recovery")]
fn a_loss_that_the_worker_wrote_fails() {
    check_lost_spans(
        &[
            span(1, 0, 1, 5, lost(EndedBy::Worker)),
            span(2, 6, 7, 9, SpanEnd::Completed),
        ],
        "worker-1",
        "planted",
        true,
    );
}

#[test]
#[should_panic(expected = "the killed worker is worker-2")]
fn a_loss_on_another_worker_fails() {
    check_lost_spans(
        &[
            span(1, 0, 1, 5, lost(EndedBy::Recovery)),
            retry_on_other_worker(),
        ],
        "worker-2",
        "planted",
        true,
    );
}

#[test]
#[should_panic(expected = "the last attempt is a loss")]
fn a_last_attempt_that_is_a_loss_fails() {
    check_lost_spans(
        &[span(1, 0, 1, 5, lost(EndedBy::Recovery))],
        "worker-1",
        "planted",
        true,
    );
}

#[test]
#[should_panic(expected = "an earlier attempt is not ended")]
fn an_earlier_attempt_that_was_released_at_a_drain_fails() {
    check_lost_spans(
        &[
            span(1, 0, 1, 5, SpanEnd::ReleasedAtDrain),
            span(2, 6, 7, 9, SpanEnd::Completed),
        ],
        "worker-1",
        "planted",
        true,
    );
}

#[test]
fn the_wake_up_ends_split_into_progress_and_loss_as_the_catalog_says() {
    let progress = [
        WakeUpEndCode::Suspended,
        WakeUpEndCode::ReArmed,
        WakeUpEndCode::Yielded,
        WakeUpEndCode::WorkflowRunEnded,
        WakeUpEndCode::QuarantinedWorkflowRun,
        WakeUpEndCode::NewSegment,
        WakeUpEndCode::WorkerShutdownDrainBound,
    ];
    let losses = [
        WakeUpEndCode::CrashedAloneInFreshChildProcess,
        WakeUpEndCode::MemoryLimitAloneInFreshChildProcess,
        WakeUpEndCode::TimeLimitAloneInOwnCode,
        WakeUpEndCode::WorkerLost,
        WakeUpEndCode::NotHeldByWorker,
        WakeUpEndCode::LostWithSharedChildProcess,
        WakeUpEndCode::KilledAsNeighbourOfBlockedLoop,
        WakeUpEndCode::BlockedSharedEventLoop,
        WakeUpEndCode::StuckChildKilled,
        WakeUpEndCode::EndNotRecorded,
        WakeUpEndCode::LostInReusedChildProcess,
        WakeUpEndCode::TimeLimitOnSharedSeat,
        WakeUpEndCode::TimeLimitInDatabaseCall,
        WakeUpEndCode::KilledAsNeighbourOfStuckOccupant,
        WakeUpEndCode::SeatOccupantLeaseExpired,
        WakeUpEndCode::SeatDefect,
        WakeUpEndCode::DatabaseCallFailed,
        WakeUpEndCode::DatabaseStatementRefused,
        WakeUpEndCode::RecordUnreadable,
        WakeUpEndCode::ResultRefusedByValueCodec,
    ];
    assert_eq!(
        progress.len() + losses.len(),
        27,
        "the catalog has 27 wake-up end codes"
    );
    assert!(progress.iter().all(|code| !is_wake_up_loss(*code)));
    assert!(losses.iter().all(|code| is_wake_up_loss(*code)));
    assert_eq!(
        invariants::attempt_code_for_wake_up(WakeUpEndCode::WorkerLost),
        Some(BuiltInCode::AttemptLostWithWorker)
    );
    assert_eq!(
        invariants::attempt_code_for_wake_up(WakeUpEndCode::Suspended),
        None
    );
}

#[test]
fn two_origins_are_the_same_only_when_every_field_is_the_same() {
    let run = |text: &str| match text.parse::<perennial::WorkflowRunId>() {
        Ok(id) => RunId::Workflow(id),
        Err(error) => panic!("{text}: {error}"),
    };
    let _unused = run;
    let by_caller = Origin::SentByCaller;
    assert!(same_origin(&by_caller, &Origin::SentByCaller));
    let fire = |schedule: &str, second: u32| Origin::ScheduledFire {
        schedule: schedule.to_owned(),
        fire_time: at(second),
    };
    assert!(same_origin(&fire("a", 1), &fire("a", 1)));
    assert!(!same_origin(&fire("a", 1), &fire("a", 2)));
    assert!(!same_origin(&fire("a", 1), &fire("b", 1)));
    assert!(!same_origin(&by_caller, &fire("a", 1)));
}

// --- the launcher

fn plain_workers(scenario: &Scenario, folder: &Path) -> crate::harness::Workers {
    crate::harness::Workers::new("unused".into(), scenario.url.clone(), folder.to_path_buf())
}

fn folder(label: &str) -> std::path::PathBuf {
    let path = std::env::temp_dir().join(format!(
        "perennial-e2e-selftest-{}-{label}",
        std::process::id()
    ));
    std::fs::create_dir_all(&path).expect("a log folder");
    path
}

#[tokio::test]
async fn the_launcher_reads_the_exit_code_the_log_and_the_children_of_a_process() {
    let scenario = scratch("st_launch").await;
    let logs = folder("launch");
    let mut workers = plain_workers(&scenario, &logs);
    let exits = workers
        .start_program(
            "exits",
            Path::new("/bin/sh"),
            &["-c", "echo said-this; exit 7"],
            &[],
        )
        .expect("start");
    let exit = {
        let process = workers.get(exits);
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while process.alive().expect("poll") && std::time::Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(50));
        }
        process.terminate().expect("the exit of a finished process")
    };
    assert_eq!(exit, WorkerExit::Code(7));
    assert!(
        workers.get(exits).log_tail().contains("said-this"),
        "{}",
        workers.get(exits).log_tail()
    );
    assert!(workers.close().expect("close").is_empty());
    let _removed = std::fs::remove_dir_all(&logs);
    scenario.finish().expect("no leak");
}

#[tokio::test]
async fn kill_tree_ends_a_worker_and_every_process_below_it() {
    let scenario = scratch("st_kill").await;
    let logs = folder("kill");
    let mut workers = plain_workers(&scenario, &logs);
    let tree = workers
        .start_program(
            "tree",
            Path::new("/bin/sh"),
            &["-c", "sleep 300 & sleep 300 & wait"],
            &[],
        )
        .expect("start");
    let process = workers.get(tree);
    let children = {
        let read = async || {
            let found = process_children(process);
            (found.len() >= 2).then_some(found)
        };
        wait_until(read, Duration::from_secs(10), "two children").await
    };
    assert_eq!(
        process.kill_tree().expect("the kill"),
        WorkerExit::Signal(libc::SIGKILL)
    );
    assert!(
        process
            .leaked_children()
            .expect("the leak check")
            .is_empty(),
        "children {children:?} survived the kill of the tree"
    );
    assert!(workers.close().expect("close").is_empty());
    let _removed = std::fs::remove_dir_all(&logs);
    scenario.finish().expect("no leak");
}

fn process_children(process: &mut crate::harness::WorkerProcess) -> BTreeSet<u32> {
    process.descendants().expect("the children")
}

#[tokio::test]
async fn the_leak_check_finds_a_child_that_outlives_its_worker_and_close_names_it() {
    let scenario = scratch("st_leak").await;
    let logs = folder("leak");
    let mut workers = plain_workers(&scenario, &logs);
    // The shell starts a long child and ends after two seconds: the child outlives the worker.
    let leaker = workers
        .start_program(
            "leaker",
            Path::new("/bin/sh"),
            &["-c", "sleep 300 & sleep 2"],
            &[],
        )
        .expect("start");
    let process = workers.get(leaker);
    let read = async || {
        let found = process_children(process);
        (found.len() >= 2).then_some(found)
    };
    let seen = wait_until(
        read,
        Duration::from_secs(10),
        "the two children of the worker",
    )
    .await;
    let ended = async || (!process.alive().expect("poll")).then_some(());
    wait_until(ended, Duration::from_secs(30), "the end of the worker").await;
    let leaked = process.leaked_children().expect("the leak check");
    assert_eq!(
        leaked.len(),
        1,
        "the long child outlives the worker; seen {seen:?}, leaked {leaked:?}"
    );
    let problems = workers.close().expect("close");
    assert_eq!(problems.len(), 1, "{problems:?}");
    assert!(problems[0].contains("left child processes"), "{problems:?}");
    let _removed = std::fs::remove_dir_all(&logs);
    scenario.finish().expect("no leak");
}

// --- the bounds and the faults of the mix

#[test]
fn the_recovery_bounds_follow_from_the_named_liveness_constants() {
    use crate::liveness::{
        BEAT_INTERVAL, CHILD_KILL_WAIT, DEATH_SPAN, LIVENESS_MARGIN, REAPER_PASS_INTERVAL,
        RECOVERY_BOUND, SELF_STOP_AFTER,
    };
    // The death span of the core: self_stop_after + beat_interval + child kill wait + liveness_margin.
    assert_eq!(
        SELF_STOP_AFTER + BEAT_INTERVAL + CHILD_KILL_WAIT + LIVENESS_MARGIN,
        DEATH_SPAN
    );
    assert_eq!(DEATH_SPAN, Duration::from_secs(10));
    assert_eq!(REAPER_PASS_INTERVAL, Duration::from_secs(30));
    // helpers: the death span, three reaper passes, the boot of the new worker.
    assert_eq!(RECOVERY_BOUND, Duration::from_secs(10 + 3 * 30 + 30));
    // mix: the death span, two reaper passes, the boot of the new worker.
    assert_eq!(
        crate::mix::RECOVERY_BOUND,
        Duration::from_secs(10 + 2 * 30 + 30)
    );
}

#[test]
fn the_loss_codes_of_the_scenarios_are_the_process_loss_codes_and_the_child_crash() {
    use crate::programs::common::LOSS_CODES;
    for code in perennial::PROCESS_LOSS_CODES {
        assert!(
            LOSS_CODES.contains(code),
            "{code:?} is a process loss code that the scenarios do not retry"
        );
    }
    assert!(LOSS_CODES.contains(&BuiltInCode::AttemptCrashedItsChildProcess));
    let distinct: BTreeSet<String> = LOSS_CODES
        .iter()
        .map(|code| code.text().to_owned())
        .collect();
    assert_eq!(
        distinct.len(),
        LOSS_CODES.len(),
        "a loss code is listed twice"
    );
    assert_eq!(LOSS_CODES.len(), perennial::PROCESS_LOSS_CODES.len() + 1);
}

#[tokio::test]
async fn kill_child_kills_a_child_of_the_worker_and_refuses_a_process_that_is_not_one() {
    let scenario = scratch("st_kill_child").await;
    let logs = folder("kill_child");
    let mut workers = plain_workers(&scenario, &logs);
    let tree = workers
        .start_program(
            "tree",
            Path::new("/bin/sh"),
            &["-c", "sleep 300 & wait"],
            &[],
        )
        .expect("start");
    let process = workers.get(tree);
    let read = async || {
        let found = process_children(process);
        (!found.is_empty()).then_some(found)
    };
    let children = wait_until(read, Duration::from_secs(10), "a child of the worker").await;
    let child = *children.iter().next().expect("a child");
    crate::mix::kill_child(process, child);
    let gone = async || {
        let table_has_child = process_children(process).contains(&child);
        (!table_has_child).then_some(())
    };
    wait_until(gone, Duration::from_secs(10), "the child gone").await;
    let refusal = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        crate::mix::kill_child(process, std::process::id())
    }));
    assert!(
        refusal.is_err(),
        "kill_child signalled the test process, which is no child of the worker"
    );
    let _exit = process.kill_tree().expect("the kill of the tree");
    assert!(workers.close().expect("close").is_empty());
    let _removed = std::fs::remove_dir_all(&logs);
    scenario.finish().expect("no leak");
}

// --- the effect ledger fence and the attempt starts

#[tokio::test]
async fn refusals_pass_on_a_refused_stale_write() {
    let scenario = scratch("st_refusals").await;
    plant_effect(&scenario.url, "ship", "A", 2).await;
    ledger::apply_effect_at(&scenario.url, "ship", "A", &facts(1, 1))
        .await
        .expect("a stale write");
    let refused = invariants::check_refusals(&scenario.url, &[("ship", "A", 1)]).await;
    assert_eq!(refused.len(), 1);
    scenario.finish().expect("no leak");
}

#[tokio::test]
#[should_panic(expected = "refused stale writes differ")]
async fn refusals_fail_when_a_refusal_is_missing() {
    let scenario = scratch("st_refusals_missing").await;
    invariants::check_refusals(&scenario.url, &[("ship", "A", 1)]).await;
}

#[tokio::test]
#[should_panic(expected = "is not an attempt of the run")]
async fn attempt_starts_fail_when_a_body_start_names_no_attempt() {
    let scenario = scratch("st_attempt_starts").await;
    plant_start(&scenario.url, "ship", "A", 2, 6).await;
    let starts = invariants::ledger_starts(&scenario.url, Some("ship")).await;
    invariants::check_attempt_starts(&starts, &[], "planted");
}
