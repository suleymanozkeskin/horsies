//! Races of signal-or-start: the end of the key's run against the call, two
//! calls on one ended key, the call against the end of the run it signals, the
//! call against a holder of the limit key lock of its start, a repeat against
//! its first copy that still commits, and a recorded call whose key moves at
//! every try.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::{Arc, Mutex};

use tokio_postgres::Client;
use uuid::Uuid;

use super::harness::{count, run_lock_key, wait_until_blocked_by, Holder, LockWait};
use super::support::{checkout_statement, durable, pid_in, until_hour};
use perennial_core_db::db::{IsolationLevel, ParameterType, TypedStatement};
use perennial_core_durable::durable::recorded_calls::{
    DurableSignalOrStartRequest, RecordedSignalOrStart,
};
use perennial_core_durable::durable::waits::{SignalArrival, WaitMember};
use perennial_core_durable::durable::{
    DeferredCallCause, DurableBodyError, DurableBodyResult, DurableContext, DurableTurnOutcome,
};
use perennial_core_durable::durable_test_support::graph_harness::{
    DurableBodyFuture, GraphTestHarness, HarnessConfig,
};
use perennial_core_model::core::declarations::{
    RunLimitBinding, RunLimitDeclaration, RunLimitScope, RunLimitWhenFull,
};
use perennial_core_model::core::defaults::{LOCK_NS_LIMIT_KEY, SIGNAL_OR_START_TRIES};
use perennial_core_model::core::task::send_types::SendOnce;
use perennial_core_store::broker::core_rows::{checkout_batch, execute_in, StatementLog};
use perennial_core_store::broker::repeat_signal::{repeat_signal_or_start, SignalOrStartRepaired};
use perennial_core_store::history::enqueue::DeclaredRunLimitBinding;
use perennial_core_store::history::identity::keys::workflow_key_digest;
use perennial_core_store::history::identity::uuid7::mint_workflow_id;
use perennial_core_store::workflow_engine::signals::{
    commit_signal_tx, prepare_signal_or_start, signal_or_start, signal_or_start_in_tx,
    PreparedSignalOrStart, SignalDedup, SignalMatchKey, SignalOrStartAnswer, SignalOrStartError,
    SignalOrStartRefusal, SignalOrStartRequest, SignalOrStartTry, SignalSendAnswer, SignalSender,
};
use perennial_core_store::workflow_engine::start::{prepare_workflow_start, WorkflowStartItem};
use perennial_core_store::workflow_engine::start_statement::StartWorkflowError;

/// The durable function that makes recorded calls.
const CALLER: &str = "dur.caller";
/// The durable function that the key's runs are runs of.
const PEER: &str = "dur.peer";
/// The signal of [`PEER`]; its buffer holds every signal of these tests.
const ASK: &str = "ask";
/// A durable function of the run limit [`TWO_PLACES`], with the signal [`ASK`].
const LIMITED: &str = "dur.limited";
/// The run limit of [`LIMITED`]: its one key holds two places.
const TWO_PLACES: &str = "races.two_places";

async fn fixture() -> GraphTestHarness {
    let two_places = RunLimitBinding {
        limit_name: TWO_PLACES.to_owned(),
        scope: RunLimitScope::WholeLimit,
    };
    // `LIMITED` comes after the observed definitions are listed: a function of
    // a run limit that observes itself is refused at the registration.
    let cfg = HarnessConfig::default()
        .with_workflow(durable(CALLER).with_signal("approval", 2))
        .with_workflow(durable(PEER).with_signal(ASK, 16))
        .observing_all_definitions()
        .with_workflow(
            durable(LIMITED)
                .with_signal(ASK, 16)
                .with_run_limit(two_places),
        )
        .with_run_limit(RunLimitDeclaration {
            name: TWO_PLACES.to_owned(),
            initial_max_open: 2,
            place_reuse: None,
            when_full: RunLimitWhenFull::Wait,
            key_field: None,
            scope: RunLimitScope::WholeLimit,
        });
    GraphTestHarness::new(cfg).await
}

fn keyed_item(h: &GraphTestHarness, key: &str, keep_seconds: u64) -> WorkflowStartItem {
    let mut item = WorkflowStartItem::new(PEER, Some(1), h.workflow_class_id, b"{}".to_vec());
    item.once = Some(SendOnce::new(key, keep_seconds).expect("a key"));
    item
}

/// A caller's signal-or-start of `key`; each call has its own new run id.
fn app_call(h: &GraphTestHarness, key: &str, keep_seconds: u64) -> PreparedSignalOrStart {
    call_of(&keyed_item(h, key, keep_seconds))
}

/// A caller's signal-or-start with the start `item`.
fn call_of(item: &WorkflowStartItem) -> PreparedSignalOrStart {
    let start = prepare_workflow_start(item, &Default::default()).expect("a start");
    prepare_signal_or_start(
        SignalOrStartRequest {
            start,
            signal_name: ASK.to_owned(),
            payload: b"1".to_vec(),
            match_key: SignalMatchKey::NoKey,
            dedup: SignalDedup::ByRequestId,
        },
        SignalSender::Caller,
    )
    .expect("a valid call")
}

/// Starts the first run of `key` with its signal; returns the run.
async fn first_run_of_key(h: &GraphTestHarness, key: &str, keep_seconds: u64) -> Uuid {
    started_by(h, &app_call(h, key, keep_seconds)).await
}

/// Runs a call whose key is free; returns the run that it started.
async fn started_by(h: &GraphTestHarness, call: &PreparedSignalOrStart) -> Uuid {
    match signal_or_start(&h.pool, StatementLog::Off, None, None, call)
        .await
        .expect("the first call")
    {
        SignalOrStartAnswer::StartedWithSignal {
            workflow_run_id, ..
        } => workflow_run_id,
        other @ (SignalOrStartAnswer::StartedByEarlierCopy { .. }
        | SignalOrStartAnswer::SignaledOpenRun { .. }) => {
            panic!("expected a start, got {other:?}")
        }
    }
}

/// Runs the run end function in the holder's open transaction (the run end
/// of a wake-up: the run row, then lock X of the run).
async fn end_run_in_holder(h: &GraphTestHarness, holder: &Holder, run: Uuid) {
    let status: String = holder
        .query(
            "SELECT write_status FROM perennial.perennial_end_workflow_run($1, $2, 7::smallint)",
            &[&run, &h.workflow_class_id],
        )
        .await
        .first()
        .map(|row| row.get(0))
        .expect("one status row");
    assert_eq!(status, "ENDED", "the end of {run}");
}

/// Deletes a key row, as the sweep of the expired key rows does.
static DELETE_KEY_ROW: TypedStatement = TypedStatement::new(
    "races_delete_key_row",
    "DELETE FROM perennial.perennial_idempotency_keys WHERE key_digest = $1",
    &[ParameterType::Uuid],
);

async fn key_names(observer: &Client, key_digest: Uuid) -> (Uuid, i16) {
    let row = observer
        .query_one(
            "SELECT subject_id, state FROM perennial.perennial_idempotency_keys WHERE key_digest = $1",
            &[&key_digest],
        )
        .await
        .expect("the key row");
    (row.get(0), row.get(1))
}

async fn call_after_the_end_of_the_keys_run(
    keep_seconds: u64,
) -> (
    GraphTestHarness,
    Uuid,
    PreparedSignalOrStart,
    Result<SignalOrStartAnswer, SignalOrStartError>,
) {
    let h = fixture().await;
    let run = first_run_of_key(&h, "window", keep_seconds).await;
    let holder = Holder::connect(h.db.url()).await;
    let observer = h.db.connect().await;
    holder.begin().await;
    end_run_in_holder(&h, &holder, run).await;
    let call = app_call(&h, "window", keep_seconds);
    let (answer, ()) = tokio::join!(
        signal_or_start(&h.pool, StatementLog::Off, None, None, &call),
        async {
            let _waiting = wait_until_blocked_by(&observer, holder.pid(), LockWait::Advisory).await;
            holder.commit().await;
        }
    );
    (h, run, call, answer)
}

#[tokio::test]
async fn a_call_that_waits_for_the_end_of_the_keys_run_starts_a_new_run_when_the_window_is_0() {
    let (h, ended, call, answer) = call_after_the_end_of_the_keys_run(0).await;
    let new_run = call.start.workflow_run_id;
    assert!(
        matches!(answer, Ok(SignalOrStartAnswer::StartedWithSignal { workflow_run_id, .. }) if workflow_run_id == new_run),
        "got {answer:?}"
    );
    assert_ne!(new_run, ended);
    let observer = h.db.connect().await;
    assert_eq!(key_names(&observer, call.key_digest).await, (new_run, 1));
    h.teardown().await;
}

#[tokio::test]
async fn a_call_that_waits_for_the_end_of_the_keys_run_is_refused_inside_the_window() {
    let (h, ended, call, answer) = call_after_the_end_of_the_keys_run(86_400).await;
    assert!(
        matches!(
            answer,
            Err(SignalOrStartError::Refused(SignalOrStartRefusal::KeyRunEndedInsideWindow { workflow_run_id, .. }))
                if workflow_run_id == ended
        ),
        "got {answer:?}"
    );
    let observer = h.db.connect().await;
    let new_runs = count(
        &observer,
        "SELECT count(*) FROM perennial.perennial_workflow_runs WHERE id = $1",
        &[&call.start.workflow_run_id],
    )
    .await;
    assert_eq!(new_runs, 0, "a refused call writes nothing");
    assert_eq!(key_names(&observer, call.key_digest).await, (ended, 2));
    h.teardown().await;
}

#[tokio::test]
async fn of_two_calls_on_one_ended_key_one_starts_the_run_and_the_other_tries_again_and_signals_it()
{
    let h = fixture().await;
    let ended = first_run_of_key(&h, "two-calls", 0).await;
    let closer = Holder::connect(h.db.url()).await;
    closer.begin().await;
    end_run_in_holder(&h, &closer, ended).await;
    closer.commit().await;
    let observer = h.db.connect().await;
    let (call_a, call_b) = (app_call(&h, "two-calls", 0), app_call(&h, "two-calls", 0));
    let deadline = h.pool.caller_work_deadline();
    let mut conn = checkout_batch(&h.pool, checkout_statement(), deadline)
        .await
        .expect("a connection");
    let mut tx = conn
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let pid_a = pid_in(&mut tx, deadline).await;
    let started = match signal_or_start_in_tx(&mut tx, StatementLog::Off, None, &call_a, deadline)
        .await
        .expect("call A")
    {
        SignalOrStartTry::Written(SignalOrStartAnswer::StartedWithSignal {
            workflow_run_id,
            ..
        }) => workflow_run_id,
        other @ (SignalOrStartTry::Written(
            SignalOrStartAnswer::StartedByEarlierCopy { .. }
            | SignalOrStartAnswer::SignaledOpenRun { .. },
        )
        | SignalOrStartTry::NothingWritten(_)
        | SignalOrStartTry::KeyMoved) => panic!("call A: expected a start, got {other:?}"),
    };
    let (answer_b, ()) = tokio::join!(
        signal_or_start(&h.pool, StatementLog::Off, None, None, &call_b),
        async {
            let _waiting = wait_until_blocked_by(&observer, pid_a, LockWait::Advisory).await;
            commit_signal_tx(tx, deadline).await.expect("commit call A");
        }
    );
    assert!(
        matches!(
            answer_b,
            Ok(SignalOrStartAnswer::SignaledOpenRun { workflow_run_id, signal: SignalSendAnswer::Accepted { .. }, .. })
                if workflow_run_id == started
        ),
        "call B: {answer_b:?}"
    );
    let signals = count(
        &observer,
        "SELECT count(*) FROM perennial.perennial_workflow_run_signals WHERE workflow_run_id = $1",
        &[&started],
    )
    .await;
    assert_eq!(signals, 2, "both calls signalled the one new run");
    assert_eq!(key_names(&observer, call_a.key_digest).await, (started, 1));
    drop(conn);
    h.teardown().await;
}

#[tokio::test]
async fn a_run_end_that_waits_for_a_call_signalling_its_run_records_the_signal_as_not_consumed() {
    let h = fixture().await;
    let run = first_run_of_key(&h, "open", 3_600).await;
    let observer = h.db.connect().await;
    let ender = Holder::connect(h.db.url()).await;
    let call = app_call(&h, "open", 3_600);
    let deadline = h.pool.caller_work_deadline();
    let mut conn = checkout_batch(&h.pool, checkout_statement(), deadline)
        .await
        .expect("a connection");
    let mut tx = conn
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let pid_call = pid_in(&mut tx, deadline).await;
    let signalled = signal_or_start_in_tx(&mut tx, StatementLog::Off, None, &call, deadline)
        .await
        .expect("the call");
    assert!(
        matches!(signalled, SignalOrStartTry::Written(SignalOrStartAnswer::SignaledOpenRun { workflow_run_id, .. }) if workflow_run_id == run),
        "got {signalled:?}"
    );
    ender.begin().await;
    let ((), ()) = tokio::join!(end_run_in_holder(&h, &ender, run), async {
        let _waiting = wait_until_blocked_by(&observer, pid_call, LockWait::AnyLock).await;
        commit_signal_tx(tx, deadline)
            .await
            .expect("commit the call");
    });
    ender.commit().await;
    let not_consumed = count(
        &observer,
        "SELECT count(*) FROM perennial.perennial_workflow_run_events WHERE workflow_run_id = $1 AND kind = 4",
        &[&run],
    )
    .await;
    assert_eq!(not_consumed, 2, "the first signal and the call's signal");
    let inbox = count(
        &observer,
        "SELECT count(*) FROM perennial.perennial_workflow_run_inbox WHERE workflow_run_id = $1",
        &[&run],
    )
    .await;
    assert_eq!(inbox, 0, "the end leaves no inbox item");
    drop(conn);
    h.teardown().await;
}

// ---------------------------------------------------------------------------
// The limit key lock of the start
// ---------------------------------------------------------------------------

/// The holder has the limit key lock of the start, as a keyed start of the
/// same key has it before it locks the key row. The call waits for that lock:
/// the holder can lock the key row, so the two never wait for each other.
#[tokio::test]
async fn a_call_that_waits_for_the_limit_key_lock_of_its_start_holds_no_key_row() {
    let h = fixture().await;
    let limited = {
        let mut item =
            WorkflowStartItem::new(LIMITED, Some(1), h.workflow_class_id, b"{}".to_vec());
        item.once = Some(SendOnce::new("limited", 0).expect("a key"));
        item.declared_run_limit = Some(DeclaredRunLimitBinding::whole(TWO_PLACES));
        item
    };
    let ended = started_by(&h, &call_of(&limited)).await;
    let holder = Holder::connect(h.db.url()).await;
    holder.begin().await;
    end_run_in_holder(&h, &holder, ended).await;
    holder.commit().await;
    let observer = h.db.connect().await;
    let call = call_of(&limited);
    holder.begin().await;
    let limit_key = holder
        .query(
            "SELECT pg_advisory_xact_lock($1, perennial.perennial_run_limit_lock_key(run_limit_id, limit_key_digest)) \
             FROM perennial.perennial_workflow_runs WHERE id = $2 AND run_limit_id IS NOT NULL",
            &[&LOCK_NS_LIMIT_KEY, &ended],
        )
        .await;
    assert_eq!(limit_key.len(), 1, "the limit key of the ended run");
    let (answer, key_rows) = tokio::join!(
        signal_or_start(&h.pool, StatementLog::Off, None, None, &call),
        async {
            let _waiting = wait_until_blocked_by(&observer, holder.pid(), LockWait::Advisory).await;
            let free = holder
                .query(
                    "SELECT subject_id FROM perennial.perennial_idempotency_keys \
                     WHERE key_digest = $1 FOR UPDATE SKIP LOCKED",
                    &[&call.key_digest],
                )
                .await;
            holder.rollback().await;
            free.len()
        }
    );
    assert_eq!(
        key_rows, 1,
        "the call waits for the limit key lock and holds the key row"
    );
    assert!(
        matches!(answer, Ok(SignalOrStartAnswer::StartedWithSignal { workflow_run_id, .. }) if workflow_run_id == call.start.workflow_run_id),
        "got {answer:?}"
    );
    h.teardown().await;
}

// ---------------------------------------------------------------------------
// A repeat beside its first copy that still commits
// ---------------------------------------------------------------------------

/// What happens before the repeat runs while the first copy is open.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum KeyRowAtCommit {
    /// It names the run that the first copy started.
    NamesTheNewRun,
    /// It is gone, as after the run ended and the sweep deleted its key row.
    Deleted,
    /// The workflow of the call is renamed in the registry so the repeat's
    /// start check is refused before its root start lock.
    WorkflowUnregistered,
}

/// Runs the first copy of `call` in a transaction of the test, which commits
/// when the repeat of the call waits for it; returns the repeat's answer.
async fn repeat_beside_its_first_copy(
    h: &GraphTestHarness,
    call: &PreparedSignalOrStart,
    key_row: KeyRowAtCommit,
) -> Result<SignalOrStartRepaired, SignalOrStartError> {
    let observer = h.db.connect().await;
    let deadline = h.pool.caller_work_deadline();
    let mut conn = checkout_batch(&h.pool, checkout_statement(), deadline)
        .await
        .expect("a connection");
    let mut tx = conn
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let first_copy = pid_in(&mut tx, deadline).await;
    let first = signal_or_start_in_tx(&mut tx, StatementLog::Off, None, call, deadline)
        .await
        .expect("the first copy");
    assert!(
        matches!(
            first,
            SignalOrStartTry::Written(SignalOrStartAnswer::StartedWithSignal { .. })
        ),
        "the free key starts the run: {first:?}"
    );
    match key_row {
        KeyRowAtCommit::NamesTheNewRun => {}
        KeyRowAtCommit::Deleted => {
            let statement = DELETE_KEY_ROW.bind().value(&call.key_digest).finish();
            let deleted = execute_in(&mut tx, StatementLog::Off, &statement, deadline)
                .await
                .expect("delete the key row");
            assert_eq!(deleted, 1, "the key row of the first copy");
        }
        KeyRowAtCommit::WorkflowUnregistered => {
            let rename = format!(
                "SET session_replication_role = replica; \
                 UPDATE perennial.perennial_workflows SET name = 'dur.peer.gone' WHERE name = '{PEER}'; \
                 RESET session_replication_role"
            );
            observer
                .batch_execute(&rename)
                .await
                .expect("rename the workflow in the registry");
        }
    }
    let (repeat, ()) = tokio::join!(
        repeat_signal_or_start(&h.pool, StatementLog::Off, None, None, call),
        async {
            let _waiting = wait_until_blocked_by(&observer, first_copy, LockWait::Advisory).await;
            commit_signal_tx(tx, deadline)
                .await
                .expect("commit the first copy");
        }
    );
    repeat
}

/// Asserts that the repeat found its first copy, which started one run.
async fn assert_first_copy_found(
    h: &GraphTestHarness,
    call: &PreparedSignalOrStart,
    repeat: &Result<SignalOrStartRepaired, SignalOrStartError>,
) {
    let new_run = call.start.workflow_run_id;
    assert!(
        matches!(
            repeat,
            Ok(SignalOrStartRepaired {
                first_call_committed: true,
                answer: SignalOrStartAnswer::StartedByEarlierCopy { workflow_run_id, .. },
            }) if *workflow_run_id == new_run
        ),
        "got {repeat:?}"
    );
    let signals = count(
        &h.db.connect().await,
        "SELECT count(*) FROM perennial.perennial_workflow_run_signals WHERE workflow_run_id = $1",
        &[&new_run],
    )
    .await;
    assert_eq!(signals, 1, "the repeat writes no signal");
}

#[tokio::test]
async fn a_repeat_that_waits_for_the_commit_of_its_first_copy_answers_that_copy() {
    let h = fixture().await;
    let call = app_call(&h, "in-flight", 0);
    let repeat = repeat_beside_its_first_copy(&h, &call, KeyRowAtCommit::NamesTheNewRun).await;
    assert_first_copy_found(&h, &call, &repeat).await;
    h.teardown().await;
}

#[tokio::test]
async fn a_repeat_that_meets_the_new_run_of_its_first_copy_and_no_key_row_answers_that_copy() {
    let h = fixture().await;
    let call = app_call(&h, "in-flight-swept", 0);
    let repeat = repeat_beside_its_first_copy(&h, &call, KeyRowAtCommit::Deleted).await;
    assert_first_copy_found(&h, &call, &repeat).await;
    h.teardown().await;
}

/// The workflow is unregistered while the first copy of a signal-or-start
/// commits: the repeat's start check fails before its lock, waits on the root
/// start lock of the first copy, and answers that copy instead of a final
/// `WorkflowVersionNotRegistered`.
#[tokio::test]
async fn a_repeat_whose_workflow_is_unregistered_while_its_first_copy_commits_answers_that_copy() {
    let h = fixture().await;
    let call = app_call(&h, "in-flight-unregistered", 0);
    let repeat =
        repeat_beside_its_first_copy(&h, &call, KeyRowAtCommit::WorkflowUnregistered).await;
    assert_first_copy_found(&h, &call, &repeat).await;
    let other = app_call(&h, "after-unregister", 0);
    let refused = repeat_signal_or_start(&h.pool, StatementLog::Off, None, None, &other).await;
    assert!(
        matches!(
            refused,
            Err(SignalOrStartError::Start(
                StartWorkflowError::WorkflowVersionNotRegistered { .. }
            ))
        ),
        "a call with no first copy still gets WorkflowVersionNotRegistered: {refused:?}"
    );
    h.teardown().await;
}

// ---------------------------------------------------------------------------
// A recorded call whose key moves at every try
// ---------------------------------------------------------------------------

type Seen = Arc<Mutex<Vec<Result<RecordedSignalOrStart, DeferredCallCause>>>>;

async fn calls_then_waits(
    ctx: &mut DurableContext,
    start: WorkflowStartItem,
    seen: Seen,
) -> Result<DurableBodyResult, DurableBodyError> {
    let call = DurableSignalOrStartRequest {
        start,
        signal_name: ASK.to_owned(),
        payload: b"2".to_vec(),
        match_key: SignalMatchKey::NoKey,
        dedup: SignalDedup::ByRequestId,
    };
    match ctx.signal_or_start(call).await {
        Ok(recorded) => seen.lock().expect("seen").push(Ok(recorded)),
        Err(DurableBodyError::CallDeferred { step_seq, cause }) => {
            seen.lock().expect("seen").push(Err(cause));
            return Err(DurableBodyError::CallDeferred { step_seq, cause });
        }
        Err(other) => return Err(other),
    }
    let approval = WaitMember::Signal(SignalArrival::Declared {
        name: "approval".to_owned(),
        match_key: SignalMatchKey::NoKey,
    });
    ctx.wait_first(&[approval], until_hour()).await?;
    Ok(DurableBodyResult::Completed(b"null".to_vec()))
}

fn caller_turn(
    start: &WorkflowStartItem,
    seen: &Seen,
) -> impl for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> {
    let (start, seen) = (start.clone(), Arc::clone(seen));
    move |ctx| Box::pin(calls_then_waits(ctx, start, seen))
}

/// The runs that the key names one after another: every one has its own
/// lock key, apart from the caller's and from each other. The last is the
/// key's real run, so the call after the moves finds an open run.
async fn moved_runs(observer: &Client, caller: Uuid, real: Uuid) -> Vec<Uuid> {
    let mut keys = vec![
        run_lock_key(observer, caller).await,
        run_lock_key(observer, real).await,
    ];
    let mut runs = Vec::new();
    let moves = usize::try_from(SIGNAL_OR_START_TRIES).expect("a small count");
    while runs.len() + 1 < moves {
        let run = mint_workflow_id().expect("a run id");
        let key = run_lock_key(observer, run).await;
        if !keys.contains(&key) {
            keys.push(key);
            runs.push(run);
        }
    }
    runs.push(real);
    runs
}

/// Moves the key once per try of the recorded call. Each try reads the key
/// with no lock, takes lock X of the run it read (held at session scope by
/// the first of `sessions`, which gates the first try at lock X of `first`),
/// and locks the key row. The mover writes the next run into the key row
/// while the try waits at lock X, lets the try go on to the key row lock,
/// gates the next try at lock X of the next run with the other session, and
/// commits: the locked read differs from the try's first read at every try.
async fn move_the_key_at_every_try(
    mut sessions: [Holder; 2],
    observer: &Client,
    key_digest: Uuid,
    first: Uuid,
    runs: &[Uuid],
) {
    let mut gated = first;
    for (index, next) in runs.iter().enumerate() {
        let (mover, rest) = sessions.split_at_mut(1);
        let (mover, gate) = (&mover[0], &rest[0]);
        let _try_waits = wait_until_blocked_by(observer, mover.pid(), LockWait::Advisory).await;
        mover.begin().await;
        let moved = mover
            .execute(
                "UPDATE perennial.perennial_idempotency_keys SET subject_id = $2 WHERE key_digest = $1",
                &[&key_digest, next],
            )
            .await;
        assert_eq!(moved, 1, "the key row");
        mover.unlock_run_session(gated).await;
        let _locks_key = wait_until_blocked_by(observer, mover.pid(), LockWait::Row).await;
        if index + 1 < runs.len() {
            gate.lock_run_session(*next).await;
        }
        mover.commit().await;
        gated = *next;
        sessions.swap(0, 1);
    }
}

#[tokio::test]
async fn a_recorded_signal_or_start_whose_key_moves_at_every_try_is_deferred_and_records_nothing() {
    let h = fixture().await;
    let real = first_run_of_key(&h, "moving", 3_600).await;
    let caller = h.start_graph(CALLER, 1, b"{}").await;
    let observer = h.db.connect().await;
    let start = keyed_item(&h, "moving", 3_600);
    let key_digest = workflow_key_digest(PEER, "moving");
    let runs = moved_runs(&observer, caller, real).await;
    let seen: Seen = Arc::new(Mutex::new(Vec::new()));
    let sessions = [
        Holder::connect(h.db.url()).await,
        Holder::connect(h.db.url()).await,
    ];
    sessions[0].lock_run_session(real).await;
    let (deferred, ()) = tokio::join!(
        h.durable_turn_of(CALLER, caller_turn(&start, &seen)),
        move_the_key_at_every_try(sessions, &observer, key_digest, real, &runs)
    );
    assert!(
        matches!(deferred.outcome, DurableTurnOutcome::Yield { .. }),
        "got {:?}",
        deferred.outcome
    );
    assert_eq!(
        seen.lock().expect("seen").as_slice(),
        [Err(DeferredCallCause::KeyMovedDuringCall {
            tries: SIGNAL_OR_START_TRIES
        })]
    );
    let recorded = "SELECT count(*) FROM perennial.perennial_workflow_run_steps \
                    WHERE workflow_run_id = $1 AND kind = 12";
    assert_eq!(count(&observer, recorded, &[&caller]).await, 0);
    let signals =
        "SELECT count(*) FROM perennial.perennial_workflow_run_signals WHERE workflow_run_id = $1";
    assert_eq!(
        count(&observer, signals, &[&real]).await,
        1,
        "no signal of the call"
    );

    let made = h.durable_turn_of(CALLER, caller_turn(&start, &seen)).await;
    assert!(
        matches!(made.outcome, DurableTurnOutcome::Suspend { .. }),
        "got {:?}",
        made.outcome
    );
    assert!(matches!(
        seen.lock().expect("seen").last(),
        Some(Ok(RecordedSignalOrStart::SignaledOpenRun { workflow_run_id, .. })) if *workflow_run_id == real
    ));
    assert_eq!(count(&observer, recorded, &[&caller]).await, 1);
    assert_eq!(count(&observer, signals, &[&real]).await, 2);
    h.teardown().await;
}
