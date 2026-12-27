//! Tests of the next due time that a lingering wake-up reads: the earliest
//! of the `until` bound of its wait, the deadline of the run and its end
//! window. A linger commits nothing, so one wake-up runs its body again for
//! each case, as the host does after a wake.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;
use std::time::Duration;

use uuid::Uuid;

use super::tests::DurableFixture;
use super::waits::{WaitMember, WaitUntil};
use super::*;
use crate::broker::claims::{has_due_unclaimed_wake_up, WakeUpClaimRouteInput};
use crate::broker::core_rows::StatementLog;
use crate::broker::registries::ExecutionMode;
use crate::workflow_engine::graph_runtime::GraphTimerTarget;
use crate::workflow_engine::wake_up::BegunWakeUp;

/// The most time between the write of a due time and the statement that
/// reads it. It is far below the distance between two due times of a case,
/// so it never hides which of them the statement gave.
const READ_DELAY: Duration = Duration::from_secs(60);

/// The body of the tests: one queued step, which is open and in flight, and
/// a wait for it with the bound `until`.
async fn wait_for_a_step(
    ctx: &mut DurableContext,
    until: WaitUntil,
) -> Result<DurableBodyResult, DurableBodyError> {
    let step = ctx
        .start_task(DurableTaskRequest::new("work.echo", b"1".to_vec()))
        .await?;
    let _answer = ctx.wait_all(&[WaitMember::Step(step)], &[], until).await?;
    Ok(DurableBodyResult::Completed(b"null".to_vec()))
}

/// Runs the body of `begun` up to its linger, and returns the next due time
/// that the linger statement read.
async fn next_due_of_linger(fx: &DurableFixture, begun: &BegunWakeUp, until: WaitUntil) -> NextDue {
    linger_turn(fx, begun, until, StatementLog::Off).await
}

/// As [`next_due_of_linger`], with the statement log `log` for the statements
/// of the turn.
async fn linger_turn(
    fx: &DurableFixture,
    begun: &BegunWakeUp,
    until: WaitUntil,
    log: StatementLog,
) -> NextDue {
    let options = DurableRunOptions {
        linger: LingerWindow::open_for(READ_DELAY),
        ..DurableRunOptions::for_test_url(fx.db.url())
    };
    let report = run_durable_wake_up(Arc::clone(&fx.pool), log, begun, &options, move |ctx| {
        Box::pin(wait_for_a_step(ctx, until))
    })
    .await
    .expect("the body runs up to its wait");
    let DurableTurnOutcome::Lingering {
        wait: LingerWait::AwaitedInFlight { next_due },
        ..
    } = report.outcome
    else {
        panic!("the wake-up did not linger: {:?}", report.outcome);
    };
    next_due
}

/// Sets the deadline and the end window of `run`, in seconds from now;
/// `None` clears one.
async fn set_run_timers(
    fx: &DurableFixture,
    run: Uuid,
    deadline: Option<f64>,
    end_window: Option<f64>,
) {
    let changed = fx
        .db
        .client()
        .execute(
            "UPDATE horsies.horsies_workflow_runs \
             SET deadline = horsies.horsies_now() + $2::float8 * interval '1 second', \
                 end_window_ends_at = horsies.horsies_now() + $3::float8 * interval '1 second' \
             WHERE id = $1",
            &[&run, &deadline, &end_window],
        )
        .await
        .expect("set the timers of the run");
    assert_eq!(changed, 1, "the run has one row");
}

/// Each of the three times is the next due time when it is the earliest.
#[tokio::test]
async fn a_linger_reads_the_earliest_of_the_wait_bound_the_deadline_and_the_end_window() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let wait_bound = Duration::from_secs(3_600);
    let until = WaitUntil::Bound(GraphTimerTarget::after_duration(wait_bound));
    // The deadline and the end window in seconds, and the earliest time.
    for (deadline, end_window, earliest) in [
        (None, None, wait_bound),
        (Some(1_800.0), None, Duration::from_secs(1_800)),
        (Some(1_800.0), Some(900.0), Duration::from_secs(900)),
        (Some(7_200.0), Some(7_200.0), wait_bound),
    ] {
        set_run_timers(&fx, run, deadline, end_window).await;
        let next_due = next_due_of_linger(&fx, &begun, until).await;
        assert!(
            matches!(next_due, NextDue::DueIn(left) if left <= earliest && left + READ_DELAY > earliest),
            "deadline {deadline:?}, end window {end_window:?}: {next_due:?}, not {earliest:?}"
        );
    }
}

/// A wait with no bound, in a run with no deadline and no end window, has no
/// due time.
#[tokio::test]
async fn a_linger_of_a_run_with_no_bound_and_no_timer_reads_no_due_time() {
    let fx = DurableFixture::new().await;
    let _run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let next_due = next_due_of_linger(&fx, &begun, WaitUntil::NoTimeBound).await;
    assert_eq!(next_due, NextDue::NoDueTime);
}

/// The turns of the test that counts the prepares of the leaf statements of
/// a wake-up: more than the connections of the pool of the fixture times the
/// most forms of one statement.
const TURNS: u64 = 40;

/// The statements of a turn up to its linger that name a leaf of the run and
/// that a connection holds prepared, each with the count of its forms: the
/// read of the run row runs with and without the row lock.
const HELD_STATEMENTS: [(&str, u64); 4] = [
    (super::linger::READ_LINGER, 1),
    ("durable_load_run_row", 2),
    ("durable_waits_load_open_wait", 1),
    ("durable_load_active_segment_outcomes", 1),
];

/// A turn of a wake-up runs statements that name the leaves of its run, and a
/// connection holds each of them prepared for those leaves. Many turns of one
/// run prepare each statement at least once, and at most once for each form
/// and each connection of the pool: not once for each turn.
#[tokio::test]
async fn the_leaf_statements_of_a_turn_are_prepared_once_for_a_connection() {
    let fx = DurableFixture::new().await;
    let _run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;

    for _turn in 0..TURNS {
        let _next_due = next_due_of_linger(&fx, &begun, WaitUntil::NoTimeBound).await;
    }

    let connections =
        u64::try_from(fx.pool.status().max_size).expect("the size of the pool fits u64");
    for (statement, forms) in HELD_STATEMENTS {
        let prepared = fx.pool.leaf_statements_prepared_of(statement);
        let most = connections * forms;
        assert!(
            most < TURNS,
            "{statement}: the test has more turns than {most} prepares can explain"
        );
        assert!(
            (1..=most).contains(&prepared),
            "{statement}: {prepared} prepares for {TURNS} turns, with {forms} forms on at most \
             {connections} connections"
        );
    }
}

/// The texts of the held statements ([`HELD_STATEMENTS`]) that the first two
/// turns of `begun` up to their linger send, each with its statement name,
/// read from the statement log of the turns. The first turn writes the steps
/// of the body. The second turn finds them in the record, and only such a
/// turn reads the outcomes of the segment.
async fn held_statement_texts(fx: &DurableFixture, begun: &BegunWakeUp) -> Vec<(String, String)> {
    let capture = crate::test_support::LogCapture::new();
    let _installed = capture.set_default();
    for _turn in ["writes the steps", "finds the steps in the record"] {
        let _next_due = linger_turn(fx, begun, WaitUntil::NoTimeBound, StatementLog::Info).await;
    }
    assert_eq!(
        capture.events_past_bound(),
        0,
        "the capture kept every event"
    );
    let mut texts: Vec<(String, String)> = capture
        .events()
        .into_iter()
        .filter(|event| event.target == "horsies.sql")
        .filter_map(|event| {
            let name = event.field("statement")?.to_owned();
            HELD_STATEMENTS
                .iter()
                .any(|(held, _forms)| *held == name)
                .then_some((name, event.message))
        })
        .collect();
    texts.sort();
    texts.dedup();
    texts
}

/// A connection keeps the plan that the server made at the first use of a
/// held statement: perhaps for leaves with no row. For each held statement of
/// a turn, the plan for any values reads no leaf of the run as a whole: for
/// the leaves of a new run with no statistics, and for the same leaves with
/// statistics.
#[tokio::test]
async fn the_kept_plans_of_the_leaf_statements_of_a_turn_read_no_leaf_as_a_whole() {
    use crate::test_support::queue_plans::{plan_in_a_core_session, whole_relation_reads};

    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let texts = held_statement_texts(&fx, &begun).await;
    for (held, _forms) in HELD_STATEMENTS {
        assert!(
            texts.iter().any(|(name, _sql)| name == held),
            "the turn sent no {held}: {texts:?}"
        );
    }

    let client = fx.db.connect().await;
    let run_leaf: String = client
        .query_one(
            "SELECT c.relname::text FROM horsies.horsies_workflow_runs r \
             JOIN pg_class c ON c.oid = r.tableoid WHERE r.id = $1",
            &[&run],
        )
        .await
        .expect("the leaf of the run")
        .get(0);
    // The leaves of one run differ only in the name of their table: each
    // name ends with the class and the period of the run.
    let of_the_run = run_leaf
        .strip_prefix("horsies_workflow_runs")
        .expect("the leaf of the run is a leaf of horsies_workflow_runs")
        .to_owned();
    for statistics in [false, true] {
        if statistics {
            let leaves = client
                .query(
                    "SELECT c.relname::text FROM pg_class c \
                     WHERE c.relnamespace = 'horsies'::regnamespace AND c.relkind = 'r' \
                       AND right(c.relname, length($1)) = $1",
                    &[&of_the_run],
                )
                .await
                .expect("the leaves of the run");
            for leaf in &leaves {
                let name: String = leaf.get(0);
                client
                    .batch_execute(&format!("ANALYZE horsies.{name}"))
                    .await
                    .expect("the statistics of a leaf of the run");
            }
        }
        for (name, sql) in &texts {
            let plan = plan_in_a_core_session(&client, sql).await;
            let whole: Vec<&str> = whole_relation_reads(&plan)
                .into_iter()
                .filter(|line| line.contains(of_the_run.as_str()))
                .collect();
            assert!(
                whole.is_empty(),
                "{name}, statistics {statistics}: it reads a whole leaf {whole:?}: {plan:#?}"
            );
        }
    }
}

/// Runs a child run and waits for it.
async fn wait_for_a_child(ctx: &mut DurableContext) -> Result<DurableBodyResult, DurableBodyError> {
    let child = DurableChildRequest::new("dur.child", b"1".to_vec());
    let _outcome = ctx.run_child(child).await?;
    Ok(DurableBodyResult::Completed(b"null".to_vec()))
}

/// A wake-up lingers for a child run whose wake-up is due, and suspends for one that
/// is due only later: its end cannot come within the linger time.
#[tokio::test]
async fn a_wake_up_lingers_only_for_a_child_run_that_can_run_now() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let turn = || async {
        let options = DurableRunOptions {
            linger: LingerWindow::open_for(READ_DELAY),
            ..DurableRunOptions::for_test_url(fx.db.url())
        };
        let pool = Arc::clone(&fx.pool);
        run_durable_wake_up(pool, StatementLog::Off, &begun, &options, |ctx| {
            Box::pin(wait_for_a_child(ctx))
        })
        .await
        .expect("the body runs up to its wait")
        .outcome
    };
    let now = turn().await;
    assert!(
        matches!(now, DurableTurnOutcome::Lingering { .. }),
        "{now:?}"
    );
    let moved = fx
        .db
        .client()
        .execute(
            "UPDATE horsies.horsies_wake_up_queue SET due_at = due_at + interval '1 hour' \
             WHERE workflow_run_id <> $1",
            &[&run],
        )
        .await
        .expect("move the child run to a later time");
    assert_eq!(moved, 1, "the child run has one entry");
    let later = turn().await;
    assert!(
        matches!(later, DurableTurnOutcome::Suspend { .. }),
        "{later:?}"
    );
}

/// The check that asks a lingering wake-up for its seat: a waiting due run counts,
/// a run that the worker holds and a claimed run do not.
#[tokio::test]
async fn a_due_run_is_unclaimed_until_a_worker_holds_or_claims_it() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let routes = [WakeUpClaimRouteInput {
        route_id: fx.parent_route_id,
        workflow_version_id: fx.parent_vid,
        queue_id: fx.queue_id,
        queue_priority: 50,
        execution_mode: ExecutionMode::Isolated,
    }];
    let is_due = |held: Vec<Uuid>| {
        let (pool, routes) = (Arc::clone(&fx.pool), &routes);
        async move {
            has_due_unclaimed_wake_up(&pool, StatementLog::Off, routes, &held)
                .await
                .expect("the due check")
        }
    };
    assert!(is_due(Vec::new()).await);
    assert!(!is_due(vec![run]).await, "the claim skips a held run");
    let _begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    assert!(!is_due(Vec::new()).await, "a claimed run is not unclaimed");
}

/// Phase 1 reuses its locked open-wait read instead of querying a third time
/// and skips hook-owner reads (`end_hooks_read_run_facts` / `end_hooks_read_version_hooks`)
/// when no step declares end hooks.
#[tokio::test]
async fn phase1_reuses_locked_open_wait_and_skips_hook_owner_reads_when_no_hooks() {
    let fx = DurableFixture::new().await;
    let _run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let capture = crate::test_support::LogCapture::new();
    {
        let _installed = capture.set_default();
        let _next_due = linger_turn(&fx, &begun, WaitUntil::NoTimeBound, StatementLog::Info).await;
    }
    let count = |name: &str| {
        capture
            .events()
            .iter()
            .filter(|event| event.target == "horsies.sql")
            .filter(|event| event.field("statement") == Some(name))
            .count()
    };
    assert_eq!(
        count("durable_waits_load_open_wait"),
        2,
        "phase 1 must read open wait twice (pre-lock + post-lock), not 3 times"
    );
    assert_eq!(
        count("end_hooks_read_run_facts"),
        0,
        "phase 1 with no hooked steps must skip end_hooks_read_run_facts"
    );
    assert_eq!(
        count("end_hooks_read_version_hooks"),
        0,
        "phase 1 with no hooked steps must skip end_hooks_read_version_hooks"
    );
}
