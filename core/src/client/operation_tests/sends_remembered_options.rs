//! Tests of a send whose left-out options come from what the process remembers of the
//! registry, when a deploy changes them: every copy of one call writes one set of options
//! or nothing, and a repeat looks for the first copy where that copy is.
//!
//! The key of the task runs is the id with the retention class. So a repeat that looks
//! with another class than its first copy does not find it, and writes the run again.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use futures::FutureExt;
use serde_json::{json, Value};
use tokio::time::Instant;
use uuid::Uuid;

use crate::client::operation_tests::wire_sends_test_support::{
    call, call_giving_up_soon, client_under, run_of, slot, task, task_item, task_runs_of, whole,
};
use crate::client::operation_tests::wire_support::{answered, refused};
use crate::client::ClientCore;
use perennial_core_db::db::send_defaults_cache::TaskSendDefaults;
use perennial_core_durable::durable::operation_tests::repair::{FaultScript, Step};
use perennial_core_model::caught_future::{caught, Panicked};
use perennial_core_model::core::declarations::{
    RetentionClassDeclaration, RetentionFamily, RetentionKind,
};
use perennial_core_model::core::fault_seam::FaultSeam;
use perennial_core_model::core::task::SendOnce;
use perennial_core_model::refusal::{
    DefectCause, Failure, Refusal, RefusalCode, RefusalKind, WhyUnknown,
};
use perennial_core_operations::client_calls::give_up::GiveUpAfter;
use perennial_core_operations::client_calls::give_up::RepairCounts;
use perennial_core_operations::operations::commands::test_kit::{
    defect_of, seam_of, LostReplyHooks,
};
use perennial_core_operations::operations::dispatch::Dispatched;
use perennial_core_operations::operations::repair::{
    dispatch_within_bound, dispatch_within_bound_or_build_again, CallBound,
};
use perennial_core_operations::operations::repeat::Repeat;
use perennial_core_operations::operations::sends::task_send::made_with::MadeWith;
use perennial_core_operations::operations::sends::task_send::{SendTask, SendTaskBatch};
use perennial_core_operations::operations::wire::families::sends::resolve::task_send_defaults;
use perennial_core_operations::operations::wire::WireReply;
use perennial_core_operations::operations::{
    dispatch, CallMode, CallName, CoreOperation, LostReplyRepair,
};
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::enqueue_task::SendItemOutcome;
use perennial_core_store::broker::registries::register_worker;
use perennial_core_store::history::enqueue::{
    OptionSource, PrepareSendConfig, TaskSendBatch, TaskSendItem,
};
use perennial_core_store::history::identity::uuid7::mint_task_id_at;
use perennial_core_store::test_support::registries::empty_request;
use perennial_core_store::test_support::registry_reads::{
    end_the_deploy, END_OF_A_REGISTRATION_SQL,
};
use perennial_core_store::test_support::sql;
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_store::test_support::LogCapture;

/// The task of the fixture that every test sends.
const PLAIN_TASK: &str = "plain_task";

/// A time above the window in which a first copy with a young id can still start (300
/// seconds).
pub(super) const PAST_THE_WINDOW_OF_AN_ID: Duration = Duration::from_secs(360);

/// The bound of the call that loses every reply: 0.3 seconds, so the test is short. The
/// call needs only one try inside it.
const SHORT_BOUND: GiveUpAfter = GiveUpAfter::from_micros(300_000);

/// More tries than a call makes inside [`SHORT_BOUND`]: the pause between two tries grows.
const TRIES_OF_THE_SCRIPT: usize = 64;

/// The bound of a call that makes one repeat: 10 seconds, far above the pause before the
/// second try. The test ends when the repeat answers, not when the bound passes.
const BOUND_WITH_A_REPEAT: GiveUpAfter = GiveUpAfter::from_micros(10_000_000);

/// The arguments of a send of [`PLAIN_TASK`] that names no priority and no retention.
fn send_with_left_out_options(input: &[u8]) -> Value {
    let mut item = task_item(whole(input));
    item["priority"] = Value::Null;
    item["retention"] = Value::Null;
    json!({ "task": task(PLAIN_TASK), "item": item })
}

/// A client whose replies `hooks` loses.
fn client_losing_replies(fixture: &TaskSendFixture, hooks: &Arc<LostReplyHooks>) -> ClientCore {
    client_under(fixture.pool.url(), seam_of(hooks))
}

/// One send, so that the pool of `client` remembers the defaults of the task. Gives the
/// retention class of its run.
async fn class_that_the_client_remembers(fixture: &TaskSendFixture, client: &ClientCore) -> i16 {
    let input = b"{}";
    let (sent, _) = answered(
        call(
            client,
            "send_task",
            send_with_left_out_options(input),
            input,
        )
        .await,
    );
    class_of(fixture, run_of(&sent["item"])).await
}

/// The retention class of the one task run with the id `run`.
async fn class_of(fixture: &TaskSendFixture, run: Uuid) -> i16 {
    sql::query_scalar("SELECT retention_class_id FROM perennial.perennial_task_runs WHERE id = $1")
        .bind(run)
        .fetch_one(&fixture.pool)
        .await
        .expect("read the class of the run")
}

/// A deploy that gives [`PLAIN_TASK`] the retention class `class`.
async fn deploy_the_class(fixture: &TaskSendFixture, class: i16) {
    let changed = sql::query(
        "UPDATE perennial.perennial_task_names SET retention_class_id = $1 WHERE name = 'plain_task'",
    )
    .bind(class)
    .execute(&fixture.pool)
    .await
    .expect("the deploy of the class");
    assert_eq!(changed.rows_affected(), 1, "the deploy changed the task");
    end_the_deploy(&fixture.pool).await;
}

/// The answer of `reply`, or a panic that names the defect that the call met.
pub(super) fn answer_of(reply: std::thread::Result<WireReply>, what: &str) -> Value {
    match reply {
        Ok(reply) => answered(reply).0,
        Err(payload) => panic!("{what} met a defect: {:?}", defect_of(payload).cause),
    }
}

/// Calls the operation `op` of the call `lost` with `args` and `values` while every reply
/// of it is lost, until the call gives up. Then repeats the lost call by its text. Gives
/// the answer of the repeat.
pub(super) async fn lost_and_repeated(
    client: &ClientCore,
    hooks: &LostReplyHooks,
    (lost, op): (CallName, &str),
    args: Value,
    values: &[u8],
) -> Value {
    let text = text_of_the_lost_call(client, hooks, (lost, op), args, values).await;
    repeated_by_its_text(client, &text).await
}

/// Calls the operation `op` of the call `lost` with `args` and `values` while every reply
/// of it is lost, until the call gives up. Gives the text of the lost call.
pub(super) async fn text_of_the_lost_call(
    client: &ClientCore,
    hooks: &LostReplyHooks,
    (lost, op): (CallName, &str),
    args: Value,
    values: &[u8],
) -> Vec<u8> {
    hooks.arm_until_give_up(lost);
    let unknown = refused(call_giving_up_soon(client, op, args, values).await);
    assert_eq!(unknown["class"], "OutcomeUnknown", "{unknown}");
    unknown["lost_call"]["text"]
        .as_str()
        .expect("the lost call text")
        .as_bytes()
        .to_vec()
}

/// The answer of the repeat of the lost call with the text `text`.
pub(super) async fn repeated_by_its_text(client: &ClientCore, text: &[u8]) -> Value {
    let args = json!({ "lost": whole(text) });
    let reply = AssertUnwindSafe(call(client, "repeat", args, text))
        .catch_unwind()
        .await;
    answer_of(reply, "the repeat")
}

/// Gives [`PLAIN_TASK`] stored options that do not read. From here on, a read of the defaults of
/// the task is a defect, so a call that answers did not read them.
async fn break_the_stored_options(fixture: &TaskSendFixture) {
    let unreadable = sql::query(
        "UPDATE perennial.perennial_task_options SET options = '\\xff'::bytea \
         WHERE options_id = (SELECT options_id FROM perennial.perennial_task_names \
                             WHERE name = 'plain_task')",
    )
    .execute(&fixture.pool)
    .await
    .expect("the stored options of the task are changed");
    assert_eq!(unreadable.rows_affected(), 1, "the options of the task");
    let on = Connected::for_test_url(fixture.pool.url()).await;
    let read = task_send_defaults(&on, SendTask::CALL, PLAIN_TASK, &[]).await;
    let Err(Failure::Defect(defect)) = read else {
        panic!("a read of the defaults of the task is a defect now: {read:?}");
    };
    assert!(
        matches!(defect.cause, DefectCause::StoredValueCorrupt { .. }),
        "{defect:?}"
    );
}

/// The first copy of a send with remembered options committed, and its reply was lost.
/// After that the stored options of the task do not read. The repeat answers with the run of
/// the first copy. So it looks for the first copy before it reads the registry, and it reads
/// the registry only when it must write.
#[tokio::test]
async fn the_repeat_of_a_lost_send_finds_its_first_copy_before_it_reads_the_registry() {
    let fixture = TaskSendFixture::new().await;
    let hooks = Arc::new(LostReplyHooks::default());
    let client = client_losing_replies(&fixture, &hooks);
    let _remembered = class_that_the_client_remembers(&fixture, &client).await;
    let input = b"{\"n\":3}";
    let lost = (SendTask::CALL, "send_task");
    let args = send_with_left_out_options(input);
    let text = text_of_the_lost_call(&client, &hooks, lost, args, input).await;
    break_the_stored_options(&fixture).await;

    let answer = repeated_by_its_text(&client, &text).await;

    assert_eq!(answer["first_call_committed"], true, "{answer}");
    let run = run_of(&answer["repaired"]["answer"]["item"]);
    assert_eq!(task_runs_of(&fixture, run).await, 1, "one run of the call");
}

/// A deploy changed the retention class of the task after the client remembered the old
/// one. The send writes its run in the new class, and its reply is lost until the call
/// gives up. The repeat of the lost call finds that run: one run with the id exists.
#[tokio::test]
async fn the_repeat_of_a_lost_send_finds_the_run_that_was_written_in_the_class_of_a_deploy() {
    let fixture = TaskSendFixture::new().await;
    let hooks = Arc::new(LostReplyHooks::default());
    let client = client_losing_replies(&fixture, &hooks);
    let remembered = class_that_the_client_remembers(&fixture, &client).await;
    assert_ne!(remembered, fixture.forever_class, "the deploy changes it");
    deploy_the_class(&fixture, fixture.forever_class).await;
    let input = b"{\"n\":1}";
    let lost = (SendTask::CALL, "send_task");

    let args = send_with_left_out_options(input);
    let answer = lost_and_repeated(&client, &hooks, lost, args, input).await;

    assert_eq!(answer["first_call_committed"], true, "{answer}");
    let run = run_of(&answer["repaired"]["answer"]["item"]);
    assert_eq!(task_runs_of(&fixture, run).await, 1, "one run of the call");
    assert_eq!(class_of(&fixture, run).await, fixture.forever_class);
}

/// The arguments of a batch of two sends of [`PLAIN_TASK`] that name no priority and no
/// retention. Their inputs are the values `{}{}`.
fn batch_with_left_out_options() -> Value {
    let item = |offset: usize| {
        let mut item = task_item(slot(offset, 2));
        item["priority"] = Value::Null;
        item["retention"] = Value::Null;
        item
    };
    json!({ "task": task(PLAIN_TASK), "items": [item(0), item(2)] })
}

/// As for one send: the first copy of a batch committed, and then the stored options of its task
/// do not read. The repeat answers with the run of each item, so a batch too looks for its first
/// copy before it reads the registry.
#[tokio::test]
async fn the_repeat_of_a_lost_send_batch_finds_its_first_copy_before_it_reads_the_registry() {
    let fixture = TaskSendFixture::new().await;
    let hooks = Arc::new(LostReplyHooks::default());
    let client = client_losing_replies(&fixture, &hooks);
    let _remembered = class_that_the_client_remembers(&fixture, &client).await;
    let lost = (SendTaskBatch::CALL, "send_task_batch");
    let args = batch_with_left_out_options();
    let text = text_of_the_lost_call(&client, &hooks, lost, args, b"{}{}").await;
    break_the_stored_options(&fixture).await;

    let answer = repeated_by_its_text(&client, &text).await;

    assert_eq!(answer["first_call_committed"], true, "{answer}");
    let items = answer["repaired"]["answer"]["items"]
        .as_array()
        .expect("the items of the batch");
    assert_eq!(items.len(), 2, "{answer}");
    for item in items {
        let runs = task_runs_of(&fixture, run_of(item)).await;
        assert_eq!(runs, 1, "one run of the item");
    }
}

/// As for one send: the batch writes its runs in the class of the deploy, and the repeat
/// of the lost batch finds each of them. One run exists for each item.
#[tokio::test]
async fn the_repeat_of_a_lost_send_batch_finds_the_runs_that_were_written_in_the_class_of_a_deploy()
{
    let fixture = TaskSendFixture::new().await;
    let hooks = Arc::new(LostReplyHooks::default());
    let client = client_losing_replies(&fixture, &hooks);
    let remembered = class_that_the_client_remembers(&fixture, &client).await;
    assert_ne!(remembered, fixture.forever_class, "the deploy changes it");
    deploy_the_class(&fixture, fixture.forever_class).await;
    let lost = (SendTaskBatch::CALL, "send_task_batch");

    let args = batch_with_left_out_options();
    let answer = lost_and_repeated(&client, &hooks, lost, args, b"{}{}").await;

    assert_eq!(answer["first_call_committed"], true, "{answer}");
    let items = answer["repaired"]["answer"]["items"]
        .as_array()
        .expect("the items of the batch");
    assert_eq!(items.len(), 2, "{answer}");
    for item in items {
        let run = run_of(item);
        assert_eq!(task_runs_of(&fixture, run).await, 1, "one run of the item");
        assert_eq!(class_of(&fixture, run).await, fixture.forever_class);
    }
}

/// Makes each new task run of the database a deploy: the transaction that writes the run
/// gives [`PLAIN_TASK`] the retention class `class`. So the registry changes after the
/// statement of a send compared it, and before the next try of the same call.
async fn deploy_the_class_with_the_next_run(fixture: &TaskSendFixture, class: i16) {
    let function = format!(
        "CREATE FUNCTION public.deploy_with_the_run() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN \
             UPDATE perennial.perennial_task_names SET retention_class_id = {class} \
             WHERE name = 'plain_task'; \
             {END_OF_A_REGISTRATION_SQL}; \
             RETURN NULL; \
         END $$"
    );
    let trigger =
        "CREATE TRIGGER deploy_with_the_run AFTER INSERT ON perennial.perennial_task_runs \
                   FOR EACH ROW EXECUTE FUNCTION public.deploy_with_the_run()";
    for statement in [function.as_str(), trigger] {
        let _made = sql::query(statement)
            .execute(&fixture.pool)
            .await
            .expect("the deploy with the next run");
    }
}

/// The first try of a send commits its run, and its reply is lost. A deploy changes the
/// retention class of the task before the second try of the same call. The second try
/// finds the run of the first one: the call answers, and one run with the id exists.
#[tokio::test]
async fn the_second_try_of_a_send_finds_its_run_after_a_deploy_between_the_tries() {
    let fixture = TaskSendFixture::new().await;
    let hooks = Arc::new(LostReplyHooks::default());
    let client = client_losing_replies(&fixture, &hooks);
    let remembered = class_that_the_client_remembers(&fixture, &client).await;
    assert_ne!(remembered, fixture.forever_class, "the deploy changes it");
    deploy_the_class_with_the_next_run(&fixture, fixture.forever_class).await;
    let input = b"{\"n\":2}";
    hooks.arm(SendTask::CALL);

    let reply = AssertUnwindSafe(call(
        &client,
        "send_task",
        send_with_left_out_options(input),
        input,
    ))
    .catch_unwind()
    .await;

    let answer = answer_of(reply, "the send");
    assert!(
        hooks.still_armed().is_empty(),
        "the reply of the first try was lost"
    );
    let deployed: i16 = sql::query_scalar(
        "SELECT retention_class_id FROM perennial.perennial_task_names WHERE name = 'plain_task'",
    )
    .fetch_one(&fixture.pool)
    .await
    .expect("the class of the task");
    assert_eq!(deployed, fixture.forever_class, "the deploy took place");
    let run = run_of(&answer["item"]);
    assert_eq!(task_runs_of(&fixture, run).await, 1, "one run of the call");
    assert_eq!(
        class_of(&fixture, run).await,
        remembered,
        "the class that the first try wrote"
    );
}

/// An item of [`PLAIN_TASK`] that names no option, filled with `defaults`. The id of its
/// run is of the time `made_at`, and `key` is its key.
fn item_filled_with(
    defaults: &TaskSendDefaults,
    made_at: DateTime<Utc>,
    key: Option<&str>,
) -> TaskSendItem {
    let class = defaults
        .retention_class_id
        .expect("the task has a retention class");
    let mut item = TaskSendItem::new(PLAIN_TASK, class, b"{}".to_vec());
    item.task_run_id = Some(mint_task_id_at(made_at.timestamp_millis()).expect("an id"));
    item.priority = defaults.priority_of(None, None);
    item.priority_source = OptionSource::Definition;
    item.retention_source = OptionSource::Definition;
    item.max_attempts = defaults.max_attempts;
    item.once = key.map(|key| SendOnce::new(key, 3600).expect("a key"));
    item
}

/// A send of [`PLAIN_TASK`] that names no option, made with the defaults that the registry
/// has now: what a client makes from the defaults that its pool remembers. The id of its
/// run is of the time `made_at`, and `key` is its key.
async fn send_made_with_the_defaults_of_now(
    on: &Connected,
    made_at: DateTime<Utc>,
    key: Option<&str>,
) -> SendTask {
    let defaults = task_send_defaults(on, SendTask::CALL, PLAIN_TASK, &[])
        .await
        .expect("the defaults of the task");
    let item = item_filled_with(&defaults, made_at, key);
    let made_with = MadeWith::of([&item], defaults);
    SendTask::prepare_remembered(&item, &PrepareSendConfig::default(), made_with)
        .expect("a valid send")
}

/// The log line of a send whose one statement wrote nothing.
const SEND_WROTE_NOTHING: &str = "the one statement of a send wrote nothing";

/// Why the one statement of a call wrote nothing, for each line `wrote_nothing` that
/// `capture` saw.
pub(super) fn causes_of_no_write(capture: &LogCapture, wrote_nothing: &str) -> Vec<String> {
    capture
        .lines_starting(tracing::Level::DEBUG, wrote_nothing)
        .iter()
        .filter_map(|event| event.field("why").map(str::to_owned))
        .collect()
}

/// A send that was made with remembered options, and its key exists. The statement
/// writes nothing for that cause. The registry still gives the options, so the
/// transaction of the same value answers with the run of the key. The call asks for no
/// new build: on this path a new build is a defect.
#[tokio::test]
async fn a_send_with_remembered_options_whose_key_exists_is_answered_by_its_transaction() {
    let fixture = TaskSendFixture::new().await;
    let on = Connected::for_test_url(fixture.pool.url()).await;
    let now = fixture.db_now().await;
    let no_faults = FaultSeam::Production;
    let warm = send_made_with_the_defaults_of_now(&on, now, None).await;
    let _knows_the_class = dispatch(&on, warm, CallMode::FIRST_FROM_APP, &no_faults)
        .await
        .expect("the send that warms the pool");
    let first = send_made_with_the_defaults_of_now(&on, now, Some("order-1")).await;
    let first_run = first.task_run_id().uuid();
    let sent = dispatch(&on, first, CallMode::FIRST_FROM_APP, &no_faults)
        .await
        .expect("the first send of the key");
    assert!(
        matches!(sent.item, SendItemOutcome::Sent { .. }),
        "{sent:?}"
    );
    let again = send_made_with_the_defaults_of_now(&on, now, Some("order-1")).await;
    let capture = LogCapture::new();
    let installed = capture.set_default();

    let replayed = dispatch(&on, again, CallMode::FIRST_FROM_APP, &no_faults).await;

    drop(installed);
    assert_eq!(
        causes_of_no_write(&capture, SEND_WROTE_NOTHING),
        ["AtTheServer"]
    );
    let replayed = replayed.expect("the send of a key that exists");
    assert!(
        matches!(
            replayed.item,
            SendItemOutcome::Replayed { task_run_id, .. } if task_run_id == first_run
        ),
        "{replayed:?}"
    );
}

/// A batch that was made with remembered options and that the one statement does not
/// serve: two of its items have a key. No statement compared the options, so a read of
/// the registry does, and the transaction of the same value sends the items. The call
/// asks for no new build: on this path a new build is a defect.
#[tokio::test]
async fn a_batch_with_remembered_options_that_the_statement_does_not_serve_takes_its_transaction() {
    let fixture = TaskSendFixture::new().await;
    let on = Connected::for_test_url(fixture.pool.url()).await;
    let now = fixture.db_now().await;
    let defaults = task_send_defaults(&on, SendTaskBatch::CALL, PLAIN_TASK, &[])
        .await
        .expect("the defaults of the task");
    let items = vec![
        item_filled_with(&defaults, now, Some("order-1")),
        item_filled_with(&defaults, now, Some("order-2")),
    ];
    let made_with = MadeWith::of(&items, defaults);
    let config = PrepareSendConfig::default();
    let batch = SendTaskBatch::prepare_remembered(&TaskSendBatch::new(items), &config, made_with)
        .expect("a valid batch");
    let capture = LogCapture::new();
    let installed = capture.set_default();

    let sent = dispatch(&on, batch, CallMode::FIRST_FROM_APP, &FaultSeam::Production).await;

    drop(installed);
    assert_eq!(
        causes_of_no_write(&capture, SEND_WROTE_NOTHING),
        ["NotAsked(SeveralKeys)"]
    );
    let sent = sent.expect("the batch is sent");
    assert_eq!(sent.items.len(), 2, "{sent:?}");
    assert!(
        sent.items
            .iter()
            .all(|item| matches!(item, SendItemOutcome::Sent { .. })),
        "{sent:?}"
    );
}

/// Calls `op` while every try loses its reply before it writes, until the call gives
/// up. Gives the text of the lost call.
pub(super) async fn lost_before_any_write<O: CoreOperation>(on: &Connected, op: O) -> String {
    let LostReplyRepair::Repeat(lost) = op.lost_reply() else {
        panic!("the call is repaired by its record");
    };
    let text = lost.text().as_str().to_owned();
    let steps = vec![Step::LoseReplyWithoutWriting; TRIES_OF_THE_SCRIPT];
    let faults = FaultSeam::TestRuntime(FaultScript::new(steps, lost));
    let counts = RepairCounts::default();
    let within = CallBound {
        bound: SHORT_BOUND,
        started: Instant::now(),
        counts: &counts,
    };
    let refusal =
        match dispatch_within_bound(on, op, CallMode::FIRST_FROM_APP, &faults, &within).await {
            Err(refusal) => refusal,
            Ok(_answer) => panic!("the call answered, and every reply of it is lost"),
        };
    assert!(
        matches!(refusal.kind, RefusalKind::OutcomeUnknown { .. }),
        "the call knows nothing of its write: {refusal:?}"
    );
    text
}

/// The refusal of the repeat of the lost call with the text `text`.
pub(super) async fn refusal_of_the_repeat(on: &Connected, text: &str) -> Refusal {
    let repeat = Repeat::of_text(text).expect("the text of the lost call");
    let call = dispatch(on, repeat, CallMode::FIRST_FROM_APP, &FaultSeam::Production);
    match call.await {
        Err(refusal) => refusal,
        Ok(answer) => panic!("the repeat must write nothing, and it answered {answer:?}"),
    }
}

/// A send was made with the priority that the client remembered. Its reply was lost and
/// it wrote nothing. A deploy changes the priority of the queue. The repeat of the lost
/// call writes no run with the old priority: no statement compared it with the registry.
/// While the first copy can still arrive, the outcome stays unknown, and the reason
/// names the options. When no first copy can commit any more, the answer is that the
/// first call did not commit.
#[tokio::test]
async fn the_repeat_of_a_lost_send_writes_no_option_that_the_registry_has_no_more() {
    let fixture = TaskSendFixture::new().await;
    let on = Connected::for_test_url(fixture.pool.url()).await;
    let send = send_made_with_the_defaults_of_now(&on, fixture.db_now().await, None).await;
    let run = send.task_run_id().uuid();
    deploy_another_priority(&fixture).await;
    let text = lost_before_any_write(&on, send).await;
    assert_eq!(task_runs_of(&fixture, run).await, 0, "no try wrote");

    let while_young = refusal_of_the_repeat(&on, &text).await;

    assert!(
        matches!(
            &while_young.kind,
            RefusalKind::OutcomeUnknown {
                why: WhyUnknown::RepeatRefusedFirstMayArrive {
                    refusal: RefusalCode::OptionsOfDefinitionDiffer,
                    ..
                },
                ..
            }
        ),
        "{while_young:?}"
    );
    assert_eq!(task_runs_of(&fixture, run).await, 0, "the repeat wrote");

    let _later = fixture.advance_clock(PAST_THE_WINDOW_OF_AN_ID).await;
    let when_old = refusal_of_the_repeat(&on, &text).await;

    assert_eq!(
        when_old.kind,
        RefusalKind::RepeatRefusedFirstCallNotCommitted,
        "{when_old:?}"
    );
    assert_eq!(
        task_runs_of(&fixture, run).await,
        0,
        "the last repeat wrote"
    );
}

/// A deploy that gives each queue another priority.
async fn deploy_another_priority(fixture: &TaskSendFixture) {
    let deployed = sql::query("UPDATE perennial.perennial_queues SET priority = priority + 1")
        .execute(&fixture.pool)
        .await
        .expect("the deploy of the priority");
    assert!(deployed.rows_affected() >= 1, "the deploy changed a queue");
    end_the_deploy(&fixture.pool).await;
}

/// The first try of a send that was made with remembered options loses its reply before it
/// writes. A deploy changed the priority of the queue, and no first copy can commit any
/// more. The repeat inside the call finds no run and other options in the registry: it
/// writes nothing and asks the call for a new build, as a first copy does after a deploy.
/// The call then builds its send again with a read of the registry.
#[tokio::test]
async fn a_repeat_inside_its_call_that_finds_no_run_and_other_options_asks_for_a_new_build() {
    let fixture = TaskSendFixture::new().await;
    let on = Connected::for_test_url(fixture.pool.url()).await;
    let send = send_made_with_the_defaults_of_now(&on, fixture.db_now().await, None).await;
    let run = send.task_run_id().uuid();
    deploy_another_priority(&fixture).await;
    let _later = fixture.advance_clock(PAST_THE_WINDOW_OF_AN_ID).await;
    let LostReplyRepair::Repeat(lost) = send.lost_reply() else {
        panic!("a send is repaired by its record");
    };
    let script = FaultScript::new(vec![Step::LoseReplyWithoutWriting], lost);
    let hooks: Arc<FaultScript> = Arc::clone(&script);
    let faults = FaultSeam::TestRuntime(hooks);
    let counts = RepairCounts::default();
    let within = CallBound {
        bound: BOUND_WITH_A_REPEAT,
        started: Instant::now(),
        counts: &counts,
    };

    let dispatched =
        dispatch_within_bound_or_build_again(&on, send, CallMode::FIRST_FROM_APP, &faults, &within)
            .await;

    assert!(
        matches!(dispatched, Dispatched::BuildAgain),
        "{dispatched:?}"
    );
    assert_eq!(
        script.tries(),
        2,
        "the first copy, whose reply was lost, and one repeat"
    );
    assert_eq!(task_runs_of(&fixture, run).await, 0, "no copy wrote");
}

/// A send that was made with remembered options runs where no call builds it again, and
/// a deploy changed an option. The send takes no other options and writes nothing: that
/// path must never get such a send, so the call is a defect.
#[tokio::test]
async fn a_send_made_with_remembered_options_writes_nothing_where_no_call_builds_it_again() {
    let fixture = TaskSendFixture::new().await;
    let on = Connected::for_test_url(fixture.pool.url()).await;
    let send = send_made_with_the_defaults_of_now(&on, fixture.db_now().await, None).await;
    let run = send.task_run_id().uuid();
    deploy_another_priority(&fixture).await;

    let call = caught(dispatch(
        &on,
        send,
        CallMode::FIRST_FROM_APP,
        &FaultSeam::Production,
    ))
    .await;

    let text = match call {
        Err(Panicked(text)) => text,
        Ok(answered) => panic!("the call must be a defect, and it answered {answered:?}"),
    };
    assert!(text.contains("NewBuildAskedWhereNoneFollows"), "{text}");
    assert_eq!(task_runs_of(&fixture, run).await, 0, "nothing is written");
}

/// The arguments of a send of [`PLAIN_TASK`] that names a retention of 30 days.
fn send_kept_for_30_days(input: &[u8]) -> Value {
    let mut item = task_item(whole(input));
    item["retention"] = json!({ "kind": "days", "days": 30 });
    json!({ "task": task(PLAIN_TASK), "item": item })
}

/// A client remembers the class of a retention that its caller names. A failover loses the
/// class, and another app registers a class of one day. The next send with the same
/// retention writes no run into the class of one day: it is refused.
#[tokio::test]
async fn a_send_that_names_its_retention_never_writes_into_another_class_after_a_failover() {
    let fixture = TaskSendFixture::new().await;
    let client = client_under(fixture.pool.url(), FaultSeam::Production);
    let input = b"{}";
    let sent = call(&client, "send_task", send_kept_for_30_days(input), input).await;
    let (sent, _) = answered(sent);
    let remembered = class_of(&fixture, run_of(&sent["item"])).await;
    assert_eq!(remembered, fixture.period_30d_class);
    sql::raw_sql(&format!(
        "DELETE FROM perennial.perennial_partition_ranges WHERE retention_class_id = {remembered}; \
         DELETE FROM perennial.perennial_retention_classes WHERE retention_class_id = {remembered}"
    ))
    .execute(&fixture.pool)
    .await
    .expect("lose the class");
    let mut other_app = empty_request("another-app");
    other_app.retention_classes = vec![RetentionClassDeclaration {
        family: RetentionFamily::Task,
        kind: RetentionKind::Period { days: 1 },
    }];
    let mut connection = perennial_core_store::test_support::connect(fixture.pool.url()).await;
    let _ids = register_worker(&mut connection, &other_app)
        .await
        .expect("another app registers");
    let runs = "SELECT count(*) FROM perennial.perennial_task_runs";
    let before: i64 = sql::query_scalar(runs)
        .fetch_one(&fixture.pool)
        .await
        .expect("count");

    let reply =
        call_giving_up_soon(&client, "send_task", send_kept_for_30_days(input), input).await;

    assert_eq!(refused(reply)["code"], "ID_RANGE_NOT_OPEN");
    let after: i64 = sql::query_scalar(runs)
        .fetch_one(&fixture.pool)
        .await
        .expect("count");
    assert_eq!(after, before, "no run is written");
}
