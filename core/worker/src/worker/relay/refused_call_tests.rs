//! Live PostgreSQL tests of the feed event of a refused held call: it commits
//! with the answer in one transaction, once for each call, and it names the
//! definition of the call, or why it has none.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use tokio_postgres::Client;
use uuid::Uuid;

use super::{relay_same_db_commands, RelayPassReport};
use perennial_core_db::db::{IsolationLevel, TypedStatement};
use perennial_core_model::core::config::app_databases::AppDatabaseName;
use perennial_core_model::core::defaults::RELAY_BATCH;
use perennial_core_model::core::task::send_types::SendOnce;
use perennial_core_model::events::{
    HeldCallReasonNotice, HeldCallRefusalNotice, HeldCallRunNotice, HeldCallVerbNotice,
    RunRefNotice,
};
use perennial_core_store::broker::core_rows::{checkout_batch, StatementLog};
use perennial_core_store::broker::enqueue_task::{send_task, NoticeDrain, SendMode};
use perennial_core_store::broker::outbox::{
    send_in_caller_tx, CallerSendOutcome, COMMAND_PAYLOAD_VERSION,
};
use perennial_core_store::feed::event::{FeedEvent, HeldCallDefinition, HeldCallRefused};
use perennial_core_store::feed::support::{feed_fixture, pending_typed_events, PLAIN_TASK};
use perennial_core_store::history::enqueue::{
    prepare_task_send, PrepareSendConfig, PreparedTaskSend, TaskSendItem,
};
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;

static TEST_CHECKOUT: TypedStatement =
    TypedStatement::new("refused_call_tests_checkout", "SELECT 1", &[]);

/// The one key of the calls of these tests.
const KEY: &str = "taken-key";

/// The feed events of refused held calls that no sequencer moved yet.
async fn refused_events(fx: &TaskSendFixture) -> Vec<HeldCallRefused> {
    pending_typed_events(fx.pool.url())
        .await
        .into_iter()
        .filter_map(|event| match event {
            FeedEvent::HeldCallRefused(refused) => Some(refused),
            FeedEvent::TaskRun(_)
            | FeedEvent::WorkflowRun(_)
            | FeedEvent::ChildProcessIncident(_)
            | FeedEvent::ScheduleFireRefused(_)
            | FeedEvent::TaskPlacementChanged(_) => None,
        })
        .collect()
}

async fn relay(fx: &TaskSendFixture) -> RelayPassReport {
    relay_same_db_commands(&fx.core, StatementLog::Off, None, None, RELAY_BATCH)
        .await
        .expect("a relay pass")
}

async fn session(fx: &TaskSendFixture) -> Client {
    perennial_core_store::test_support::connect(fx.pool.url()).await
}

/// A send of the plain task under [`KEY`] with `input`.
async fn keyed_send(fx: &TaskSendFixture, input: &[u8]) -> PreparedTaskSend {
    let mut item = TaskSendItem::new(PLAIN_TASK, fx.period_14d_class, input.to_vec());
    item.task_run_id = Some(fx.mint_id_at_db_now().await);
    item.sent_at = Some(fx.db_now().await);
    item.once = Some(SendOnce::new(KEY, 3_600).expect("a key"));
    prepare_task_send(&item, &PrepareSendConfig::default()).expect("a valid send")
}

/// Sends a run under [`KEY`], then holds a send of another input under the same
/// key in a caller transaction that commits. Answers the id of the held call.
async fn hold_a_conflicting_send(fx: &TaskSendFixture) -> Uuid {
    let holder = keyed_send(fx, b"first").await;
    let _sent = send_task(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &holder,
        SendMode::Fresh,
    )
    .await
    .expect("the run that holds the key");
    let held = keyed_send(fx, b"second").await;
    let deadline = fx.core.caller_work_deadline();
    let mut conn = checkout_batch(&fx.core, &TEST_CHECKOUT, deadline)
        .await
        .expect("a connection");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let outcome = send_in_caller_tx(
        &mut tx,
        StatementLog::Off,
        AppDatabaseName::parse("main").expect("a name"),
        &held,
        SendMode::Fresh,
        deadline,
    )
    .await
    .expect("hold the send");
    assert!(matches!(outcome, CallerSendOutcome::Deferred { .. }));
    tx.commit(deadline).await.expect("commit the caller");
    held.task_run_id
}

/// Whether the command row of `call` has its answer.
async fn is_answered(client: &Client, call: Uuid) -> bool {
    let state: i16 = client
        .query_one(
            "SELECT state FROM perennial.perennial_caller_commands WHERE command_id = $1",
            &[&call],
        )
        .await
        .expect("read the command row")
        .get(0);
    state == 2
}

#[tokio::test]
async fn a_refused_held_send_writes_its_answer_and_one_event_in_one_transaction() {
    let fx = feed_fixture().await;
    let call = hold_a_conflicting_send(&fx).await;
    let report = relay(&fx).await;
    assert_eq!((report.applied, report.refused.len()), (0, 1), "{report:?}");
    let events = refused_events(&fx).await;
    let [event] = events.as_slice() else {
        panic!("one event for one refused call: {events:?}");
    };
    assert_eq!(event.call, call);
    assert_eq!(event.verb, HeldCallVerbNotice::Send);
    assert_eq!(
        event.run,
        HeldCallRunNotice::Run {
            run: RunRefNotice::Task { id: call }
        }
    );
    assert_eq!(
        event.definition,
        HeldCallDefinition::Task {
            name: PLAIN_TASK.to_owned()
        }
    );
    assert_eq!(event.item, None);
    assert_eq!(
        event.refusal,
        HeldCallRefusalNotice::Reason {
            code: HeldCallReasonNotice::KeyConflict
        }
    );
    let client = session(&fx).await;
    let same_transaction: i64 = client
        .query_one(
            "SELECT count(*) FROM perennial.perennial_caller_commands c \
             JOIN perennial.perennial_feed_pending p \
               ON (p.xact_id % 4294967296) = c.xmin::text::bigint \
             WHERE c.command_id = $1 AND c.state = 2",
            &[&call],
        )
        .await
        .expect("compare the writing transactions")
        .get(0);
    assert_eq!(
        same_transaction, 1,
        "the answer and the event have one writer"
    );
}

#[tokio::test]
async fn a_second_relay_pass_writes_no_second_event() {
    let fx = feed_fixture().await;
    let _call = hold_a_conflicting_send(&fx).await;
    assert_eq!(relay(&fx).await.refused.len(), 1);
    let second = relay(&fx).await;
    assert_eq!((second.applied, second.refused.len()), (0, 0), "{second:?}");
    assert_eq!(refused_events(&fx).await.len(), 1);
}

/// The write of the event fails, so the transaction rolls back: the answer is
/// not stored without its event. The next pass writes both.
#[tokio::test]
async fn a_try_that_rolls_back_writes_no_answer_and_no_event() {
    let fx = feed_fixture().await;
    let call = hold_a_conflicting_send(&fx).await;
    let client = session(&fx).await;
    client
        .batch_execute(
            "CREATE FUNCTION public.refuse_feed() RETURNS trigger LANGUAGE plpgsql \
             AS $$ BEGIN RAISE EXCEPTION 'the test refuses the event'; END $$; \
             CREATE TRIGGER refuse_feed BEFORE INSERT ON perennial.perennial_feed_pending \
             FOR EACH ROW EXECUTE FUNCTION public.refuse_feed()",
        )
        .await
        .expect("refuse the writes of the feed");
    let failed = relay(&fx).await;
    assert_eq!((failed.applied, failed.refused.len()), (0, 0), "{failed:?}");
    assert_eq!(failed.failed.len(), 1, "{failed:?}");
    client
        .batch_execute("DROP TRIGGER refuse_feed ON perennial.perennial_feed_pending")
        .await
        .expect("take the refusal back");
    assert!(!is_answered(&client, call).await, "the call stays queued");
    assert_eq!(refused_events(&fx).await, Vec::new());
    assert_eq!(relay(&fx).await.refused.len(), 1);
    assert!(is_answered(&client, call).await);
    assert_eq!(refused_events(&fx).await.len(), 1);
}

/// Queues a held command of `kind` whose payload does not read.
async fn queue_unreadable(client: &Client, fx: &TaskSendFixture, kind: i16) -> Uuid {
    let call = fx.mint_id_at_db_now().await;
    let payload: &[u8] = &[COMMAND_PAYLOAD_VERSION];
    let _queued = client
        .execute(
            "INSERT INTO perennial.perennial_caller_commands \
             (command_id, queued_at, kind, state, payload) \
             VALUES ($1, perennial.perennial_now(), $2, 1, $3)",
            &[&call, &kind, &payload],
        )
        .await
        .expect("queue the command");
    call
}

#[tokio::test]
async fn a_held_call_whose_payload_does_not_read_is_named_not_readable() {
    let fx = feed_fixture().await;
    let client = session(&fx).await;
    let send = queue_unreadable(&client, &fx, 3).await;
    let signal = queue_unreadable(&client, &fx, 2).await;
    let batch = queue_unreadable(&client, &fx, 6).await;
    assert_eq!(relay(&fx).await.refused.len(), 3);
    let events = refused_events(&fx).await;
    let of_call = |call: Uuid| {
        events
            .iter()
            .find(|event| event.call == call)
            .unwrap_or_else(|| panic!("no event of the call {call}: {events:?}"))
    };
    for event in &events {
        assert_eq!(event.definition, HeldCallDefinition::NotReadable);
        assert_eq!(
            event.refusal,
            HeldCallRefusalNotice::Reason {
                code: HeldCallReasonNotice::CallNotReadable
            }
        );
    }
    assert_eq!(
        of_call(send).run,
        HeldCallRunNotice::Run {
            run: RunRefNotice::Task { id: send }
        },
        "a send makes the run of its call id"
    );
    assert_eq!(of_call(signal).run, HeldCallRunNotice::NotReadable);
    assert_eq!(of_call(batch).run, HeldCallRunNotice::RunsOfBatch);
}
