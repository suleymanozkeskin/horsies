//! The order of an arrival (a signal or the end request) and the items of the
//! members of one wait, when one wake-up finds them all. An arrival after the
//! item that completes the members stays in the buffer, as its sender read; an
//! arrival before it answers a wait for all. An arrival is never left in the
//! buffer beside a wait that is still open for it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use uuid::Uuid;

use super::calls_tests::{end_member, execute, park, pass, state_member};
use super::tests::{
    count, end_command, finish_step_tasks, fixture, request, send, turn, until_hour, waits_for_ask,
    BodyFuture,
};
use super::{request_end, SignalDelivery, SignalMatchKey};
use crate::broker::core_rows::StatementLog;
use crate::workflow_engine::durable::waits::{
    SignalArrival, WaitAllAnswer, WaitFirstAnswer, WaitMember,
};
use crate::workflow_engine::durable::{
    DurableBodyError, DurableBodyResult, DurableContext, DurableTaskRequest, DurableTurnOutcome,
};
use crate::workflow_engine::port_tests::support::GraphTestHarness;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Wait {
    First,
    All,
}

/// The arrival that the wait names beside its members.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Arrival {
    Signal,
    EndRequest,
}

/// What ended a wait.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Winner {
    Members,
    Arrival,
    Time,
}

/// The code of a run: the wait for `tasks` task steps and the change members
/// `changes` beside `arrival`, and then a wait for `arrival` alone.
#[derive(Debug, Clone)]
struct Case {
    wait: Wait,
    arrival: Arrival,
    tasks: usize,
    changes: Vec<WaitMember>,
}

type Winners = Arc<Mutex<Vec<Winner>>>;

impl Arrival {
    fn member(self) -> SignalArrival {
        match self {
            Self::Signal => SignalArrival::Declared {
                name: "approval".to_owned(),
                match_key: SignalMatchKey::NoKey,
            },
            Self::EndRequest => SignalArrival::EndRequest,
        }
    }

    /// Sends the arrival to `run`, and gives the delivery that its sender read.
    async fn sent_to(self, h: &GraphTestHarness, run: Uuid) -> SignalDelivery {
        match self {
            Self::Signal => {
                let _accepted = send(h, request(h, run, "dur.sig", "approval", b"1"))
                    .await
                    .expect("the signal is accepted");
            }
            Self::EndRequest => {
                let command = end_command(h, run, Duration::from_secs(3_600));
                let _recorded = request_end(&h.pool, StatementLog::Off, None, None, &command)
                    .await
                    .expect("the end request is recorded");
            }
        }
        let code = count(
            h,
            "SELECT accept_answer::bigint FROM perennial.perennial_workflow_run_signals \
             WHERE workflow_run_id = $1",
            run,
        )
        .await;
        i16::try_from(code)
            .ok()
            .and_then(SignalDelivery::from_db_code)
            .expect("the delivery of the arrival")
    }
}

fn winner_of_first(answer: &WaitFirstAnswer) -> Winner {
    match answer {
        WaitFirstAnswer::StepEnded { .. } | WaitFirstAnswer::Changed { .. } => Winner::Members,
        WaitFirstAnswer::SignalReceived { .. } | WaitFirstAnswer::EndRequested { .. } => {
            Winner::Arrival
        }
        WaitFirstAnswer::TimeReached { .. } => Winner::Time,
    }
}

fn winner_of_all(answer: &WaitAllAnswer) -> Winner {
    match answer {
        WaitAllAnswer::AllEnded { .. } => Winner::Members,
        WaitAllAnswer::EarlySignal { .. } | WaitAllAnswer::EarlyEndRequest { .. } => {
            Winner::Arrival
        }
        WaitAllAnswer::TimeReached { .. } => Winner::Time,
    }
}

async fn waits_twice(
    ctx: &mut DurableContext,
    case: Case,
    winners: Winners,
) -> Result<DurableBodyResult, DurableBodyError> {
    let mut members = case.changes;
    for _task in 0..case.tasks {
        let step = ctx
            .start_task(DurableTaskRequest::new("t.echo", b"1".to_vec()))
            .await?;
        members.push(WaitMember::Step(step));
    }
    let arrival = case.arrival.member();
    let winner = match case.wait {
        Wait::First => {
            members.push(WaitMember::Signal(arrival.clone()));
            winner_of_first(&ctx.wait_first(&members, until_hour()).await?)
        }
        Wait::All => {
            let early = std::slice::from_ref(&arrival);
            winner_of_all(&ctx.wait_all(&members, early, until_hour()).await?)
        }
    };
    winners.lock().expect("winners").push(winner);
    let next = ctx
        .wait_first(&[WaitMember::Signal(arrival)], until_hour())
        .await?;
    winners
        .lock()
        .expect("winners")
        .push(winner_of_first(&next));
    Ok(DurableBodyResult::Completed(b"null".to_vec()))
}

fn code_of(
    case: &Case,
    winners: &Winners,
) -> impl for<'a> FnOnce(&'a mut DurableContext) -> BodyFuture<'a> {
    let (case, winners) = (case.clone(), Arc::clone(winners));
    move |ctx| Box::pin(waits_twice(ctx, case, winners))
}

/// A run of `case` that stands in its first wait.
async fn run_in_its_wait(h: &GraphTestHarness, case: &Case) -> Uuid {
    let run = h.start_graph("dur.sig", 1, b"{}").await;
    park(h, code_of(case, &Winners::default())).await;
    run
}

/// Runs the next wake-up of `case`: what ended each of its waits, and how the
/// wake-up ended.
async fn next_wake_up(h: &GraphTestHarness, case: &Case) -> (Vec<Winner>, DurableTurnOutcome) {
    let winners = Winners::default();
    let report = turn(h, code_of(case, &winners)).await;
    let winners = winners.lock().expect("winners").clone();
    (winners, report.outcome)
}

/// The members won, and the arrival was in the buffer for the next wait.
async fn assert_the_arrival_waited_in_the_buffer(h: &GraphTestHarness, case: &Case) {
    let (winners, outcome) = next_wake_up(h, case).await;
    assert_eq!(winners, [Winner::Members, Winner::Arrival], "{case:?}");
    assert!(
        matches!(outcome, DurableTurnOutcome::Completed { .. }),
        "{case:?}: {outcome:?}"
    );
}

/// The arrival won, so the next wait for it stands open.
async fn assert_the_arrival_answered_the_wait(h: &GraphTestHarness, case: &Case) {
    let (winners, outcome) = next_wake_up(h, case).await;
    assert_eq!(winners, [Winner::Arrival], "{case:?}");
    assert!(
        matches!(outcome, DurableTurnOutcome::Suspend { .. }),
        "{case:?}: {outcome:?}"
    );
}

#[tokio::test]
async fn an_arrival_after_the_last_member_end_stays_in_the_buffer() {
    for (wait, tasks) in [(Wait::First, 1), (Wait::All, 2)] {
        for arrival in [Arrival::Signal, Arrival::EndRequest] {
            let h = fixture().await;
            let case = Case {
                wait,
                arrival,
                tasks,
                changes: Vec::new(),
            };
            let run = run_in_its_wait(&h, &case).await;
            finish_step_tasks(&h, tasks).await;
            let delivery = arrival.sent_to(&h, run).await;
            assert_eq!(delivery, SignalDelivery::Buffered, "{case:?}");
            assert_the_arrival_waited_in_the_buffer(&h, &case).await;
            h.teardown().await;
        }
    }
}

#[tokio::test]
async fn an_arrival_before_the_last_member_end_answers_a_wait_for_all() {
    for arrival in [Arrival::Signal, Arrival::EndRequest] {
        let h = fixture().await;
        let case = Case {
            wait: Wait::All,
            arrival,
            tasks: 2,
            changes: Vec::new(),
        };
        let run = run_in_its_wait(&h, &case).await;
        finish_step_tasks(&h, 1).await;
        let delivery = arrival.sent_to(&h, run).await;
        assert_eq!(delivery, SignalDelivery::Delivered, "{case:?}");
        finish_step_tasks(&h, 1).await;
        assert_the_arrival_answered_the_wait(&h, &case).await;
        h.teardown().await;
    }
}

/// A run of `dur.peer` that waits for its signal `ask`.
async fn waiting_peer(h: &GraphTestHarness) -> Uuid {
    let peer = h.start_graph("dur.peer", 1, b"{}").await;
    park(h, |ctx| Box::pin(waits_for_ask(ctx))).await;
    peer
}

#[tokio::test]
async fn a_signal_after_the_change_that_completes_the_members_stays_in_the_buffer() {
    for wait in [Wait::First, Wait::All] {
        let h = fixture().await;
        let peer = waiting_peer(&h).await;
        let case = Case {
            wait,
            arrival: Arrival::Signal,
            tasks: 0,
            changes: vec![end_member(&h, peer)],
        };
        let run = run_in_its_wait(&h, &case).await;
        let _accepted = send(&h, request(&h, peer, "dur.peer", "ask", b"1"))
            .await
            .expect("the peer takes its signal");
        let _ended = turn(&h, |ctx| Box::pin(waits_for_ask(ctx))).await;
        assert_eq!(pass(&h).await, 1, "the end of the peer reaches the run");
        let delivery = case.arrival.sent_to(&h, run).await;
        assert_eq!(delivery, SignalDelivery::Buffered, "{case:?}");
        assert_the_arrival_waited_in_the_buffer(&h, &case).await;
        h.teardown().await;
    }
}

/// The run saw the state of the peer already, so the change item is no answer.
/// The sender of the signal cannot know that: it reads that the signal waits in
/// the buffer. The wait is still open, and takes it.
#[tokio::test]
async fn a_change_item_that_is_no_answer_leaves_a_later_signal_to_the_open_wait() {
    for wait in [Wait::First, Wait::All] {
        let h = fixture().await;
        let peer = waiting_peer(&h).await;
        let case = Case {
            wait,
            arrival: Arrival::Signal,
            tasks: 0,
            changes: vec![state_member(&h, peer, 1)],
        };
        let run = run_in_its_wait(&h, &case).await;
        execute(
            &h,
            "INSERT INTO perennial.perennial_run_change_notices \
                 (target_id, noticed_at, value_name_id, target_kind, fact_kind) \
             VALUES ($1, perennial.perennial_now(), 0, 2, 2)",
            peer,
        )
        .await;
        assert_eq!(pass(&h).await, 1, "the notice reaches the run");
        let delivery = case.arrival.sent_to(&h, run).await;
        assert_eq!(delivery, SignalDelivery::Buffered, "{case:?}");
        assert_the_arrival_answered_the_wait(&h, &case).await;
        let registrations = count(
            &h,
            "SELECT count(*) FROM perennial.perennial_run_change_waiters WHERE waiter_run_id = $1",
            run,
        )
        .await;
        assert_eq!(registrations, 0, "{case:?}: the ended wait is registered");
        h.teardown().await;
    }
}
