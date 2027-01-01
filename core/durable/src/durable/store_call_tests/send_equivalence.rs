//! Each way of a send leaves the same rows: the one statement in its form for one item and in its form for a list ([`super::send_in_one_statement`]), and the transaction ([`super::enqueue_task`]).

use chrono::{DateTime, TimeZone, Utc};
use futures::future::join_all;
use perennial_core_db::db::send_defaults_cache::{
    NoTarget, QueueOfTask, RouteOnQueue, RunLimitOfTask, TaskSendDefaults,
};
use perennial_core_db::db::{CheckoutClass, CorePool};
use perennial_core_model::core::task::DeadlineScope;
use perennial_core_model::core::SendOnce;
use perennial_core_model::wire::scalars::latest_readable_time;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::{
    send_task_batch_with_lineage, NoticeDrain, SendItemOutcome, SendMode, SendTaskError,
    SendTaskLineage,
};
use perennial_core_store::broker::pools::{
    open_pools_of_one_for_test_url, transaction_mode_core_pool_for_test_url,
};
use perennial_core_store::broker::round_trip_ceilings::{
    SEND_OF_A_GROUP_STATEMENTS, SEND_OF_ONE_ITEM_STATEMENTS,
};
use perennial_core_store::broker::send_in_one_statement::{
    send_in_one_statement, NotAsked, NotWritten, OneStatementRequest, OneStatementSend,
    StatementForm,
};
use perennial_core_store::broker::waiting_sends::{send_one_item, SendOfOneItem};
use perennial_core_store::history::enqueue::{
    prepare_task_send_batch, DeclaredRunLimitBinding, PrepareSendConfig, PreparedTaskSend,
    PreparedTaskSendBatch, TaskSendBatch, TaskSendDeadline, TaskSendDue, TaskSendItem,
    TaskSendTrace,
};
use perennial_core_store::test_support::owed_notices::send_every_owed_notice;
use perennial_core_store::test_support::registry_reads::{
    defaults_of, of_an_older_registry, END_OF_A_REGISTRATION_SQL,
};
use perennial_core_store::test_support::route_doorbells::RouteDoorbells;
use perennial_core_store::test_support::schema_rules::short_test_of;
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_store::test_support::ReceivedNotice;
use std::sync::Arc;
use std::time::Duration;
use uuid::Uuid;

const LOG: StatementLog = StatementLog::Off;

const DRAIN: NoticeDrain<'static> = NoticeDrain::LeaveInOutbox;

/// The ways of a send.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Way {
    /// The statement, in the form that the count of the items gives.
    OneStatement,
    /// The statement in its form for a list, also for one item.
    ListForm,
    Transaction,
}

fn prepared(items: Vec<TaskSendItem>) -> PreparedTaskSendBatch {
    let config = PrepareSendConfig::default();
    prepare_task_send_batch(&TaskSendBatch::new(items), &config).expect("a valid send")
}

fn plain(fx: &TaskSendFixture) -> TaskSendItem {
    TaskSendItem::new("plain_task", fx.period_14d_class, b"{\"n\":1}".to_vec())
}

fn sent(answer: OneStatementSend) -> Vec<SendItemOutcome> {
    match answer {
        OneStatementSend::Sent(answer) => answer.items,
        OneStatementSend::NotWritten(why) => panic!("the statement sends it: {why:?}"),
    }
}

/// Sends `batch` on `way`, which must send it.
async fn send(
    fx: &TaskSendFixture,
    way: Way,
    batch: &PreparedTaskSendBatch,
) -> Vec<SendItemOutcome> {
    match way {
        Way::OneStatement => sent(try_statement(fx, batch, &fx.plain_task, None).await),
        Way::ListForm => sent(try_form(fx, batch, &fx.plain_task, StatementForm::List).await),
        Way::Transaction => {
            send_task_batch_with_lineage(&fx.core, LOG, DRAIN, batch, None, SendMode::Fresh)
                .await
                .expect("the transaction sends it")
                .items
        }
    }
}

async fn asked(fx: &TaskSendFixture, request: OneStatementRequest<'_>) -> OneStatementSend {
    send_in_one_statement(&fx.core, LOG, DRAIN, request)
        .await
        .expect("the statement answers")
}

/// Sends `batch`, runs of `plain_task`, with the statement. `made_with` is what a read of the
/// registry gave for that task.
async fn try_statement(
    fx: &TaskSendFixture,
    batch: &PreparedTaskSendBatch,
    made_with: &TaskSendDefaults,
    lineage: Option<SendTaskLineage>,
) -> OneStatementSend {
    let request = OneStatementRequest {
        items: &batch.items,
        made_with,
        lineage,
        mode: SendMode::Fresh,
        form: StatementForm::ByCount,
    };
    asked(fx, request).await
}

async fn try_form(
    fx: &TaskSendFixture,
    batch: &PreparedTaskSendBatch,
    made_with: &TaskSendDefaults,
    form: StatementForm,
) -> OneStatementSend {
    let request = OneStatementRequest {
        items: &batch.items,
        made_with,
        lineage: None,
        mode: SendMode::Fresh,
        form,
    };
    asked(fx, request).await
}

const FORMS: [StatementForm; 2] = [StatementForm::ByCount, StatementForm::List];

/// A send of the transaction, so that the pool knows the retention classes.
async fn warm(fx: &TaskSendFixture) {
    for class in [fx.period_14d_class, fx.period_30d_class, fx.forever_class] {
        let item = TaskSendItem::new("plain_task", class, b"0".to_vec());
        let _sent = send(fx, Way::Transaction, &prepared(vec![item])).await;
    }
}

/// A send of the transaction for the items of each case, so that every route has the row of
/// its priority: the form for one item writes only when that row exists.
async fn warm_the_route_priorities(fx: &TaskSendFixture) {
    for (_name, items) in cases(fx, "priorities") {
        let _sent = send(fx, Way::Transaction, &prepared(items)).await;
    }
}

/// The rows of the runs `ids`, as text, in the order of `ids`. An id, a key and an instant
/// of the call are left out; the relations between them are in it.
async fn rows_of(fx: &TaskSendFixture, ids: &[Uuid]) -> String {
    let client = perennial_core_store::test_support::connect(fx.pool.url()).await;
    client
        .query_one(
            "SELECT jsonb_pretty(jsonb_agg(jsonb_build_object( \
                'run', to_jsonb(t) - '{id,sent_at,due_at,answer_due_at,deadline,request_digest,key_digest,key_text,trace_id}'::text[] \
                    || jsonb_build_object( \
                        'due_named', CASE WHEN t.due_at = '2100-01-01Z' THEN true \
                                          ELSE t.due_at >= t.sent_at - interval '1 minute' END, \
                        'due_after', round(extract(epoch FROM t.due_at - t.sent_at) / 600), \
                        'deadline_after', CASE WHEN t.deadline = '2100-01-01Z' THEN -1 \
                                               ELSE extract(epoch FROM t.deadline - t.due_at) END, \
                        'answer_is_due', t.answer_due_at = t.due_at, \
                        'has_key', t.key_digest IS NOT NULL, \
                        'has_trace', t.trace_id IS NOT NULL, \
                        'has_digest', t.request_digest IS NOT NULL), \
                'entry', to_jsonb(q) - '{task_run_id,due_at,deadline}'::text[] \
                    || jsonb_build_object( \
                        'due_as_run', q.due_at = t.due_at, \
                        'deadline_as_run', q.deadline IS NOT DISTINCT FROM t.deadline), \
                'key', to_jsonb(k) - '{key_digest,subject_id,request_digest}'::text[] \
                    || jsonb_build_object( \
                        'of_run', k.subject_id = t.id, \
                        'digest_of_run', k.request_digest = t.request_digest), \
                'route_priority', EXISTS (SELECT 1 FROM perennial.perennial_route_priorities p \
                    WHERE p.route_id = t.route_id AND p.priority = t.priority)) \
                ORDER BY array_position($1::uuid[], t.id))) \
             FROM perennial.perennial_task_runs t \
             LEFT JOIN perennial.perennial_attempt_queue q ON q.task_run_id = t.id \
             LEFT JOIN perennial.perennial_idempotency_keys k ON k.key_digest = t.key_digest \
             WHERE t.id = ANY($1::uuid[])",
            &[&ids],
        )
        .await
        .expect("read the rows")
        .get::<_, Option<String>>(0)
        .unwrap_or_default()
}

/// The feed groups, the feed events and the notices that the database holds, and the text
/// of the notices in order.
async fn events_and_notices(fx: &TaskSendFixture) -> (i64, i64, Vec<(String, String)>) {
    let client = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let row = client
        .query_one(
            "SELECT count(*), coalesce(sum(event_count), 0)::int8 FROM perennial.perennial_feed_pending",
            &[],
        )
        .await
        .expect("count the events");
    let notices = client
        .query(
            "SELECT channel, payload FROM perennial.perennial_notice_outbox ORDER BY id",
            &[],
        )
        .await
        .expect("read the notices")
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    (row.get(0), row.get(1), notices)
}

/// The instant that some cases name.
fn far() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2100, 1, 1, 0, 0, 0)
        .single()
        .expect("an instant")
}

/// An answer without its id and its instants.
fn shape_of(outcome: &SendItemOutcome) -> String {
    match outcome {
        SendItemOutcome::Sent {
            due_at,
            deadline,
            route_id,
            limit,
            ..
        } => format!(
            "route {route_id}, {limit:?}, deadline after {:?}",
            deadline.map(|deadline| match deadline == far() {
                true => "named".to_owned(),
                false => format!("{}", deadline - *due_at),
            })
        ),
        SendItemOutcome::Replayed { .. } => panic!("a new send is no replay: {outcome:?}"),
    }
}

/// The items of each case; `tag` makes the keys of the two ways differ.
fn cases(fx: &TaskSendFixture, tag: &str) -> Vec<(&'static str, Vec<TaskSendItem>)> {
    let far = far();
    let hour = Duration::from_secs(3_600);
    let keyed = |once| TaskSendItem {
        once: Some(once),
        ..plain(fx)
    };
    let timed = |due, deadline| TaskSendItem {
        due,
        deadline: Some(deadline),
        ..plain(fx)
    };
    let after = |duration, scope| TaskSendDeadline::AfterDue { duration, scope };
    let every = DeadlineScope::BeforeEveryAttempt;
    let first = DeadlineScope::BeforeFirstAttempt;
    let traced = TaskSendItem {
        trace: Some(TaskSendTrace {
            trace_id: Uuid::from_u128(7),
            trace_carrier: "00-1-2-01".to_owned(),
        }),
        priority: 9,
        max_attempts: 3,
        ..plain(fx)
    };
    let elsewhere = TaskSendItem {
        queue_override: Some("secondary".to_owned()),
        ..plain(fx)
    };
    let kept = TaskSendItem {
        retention_class_id: fx.forever_class,
        ..plain(fx)
    };
    let with_key = SendOnce::new(format!("k-{tag}"), 3_600).expect("a key");
    let for_ever = SendOnce::forever(format!("f-{tag}")).expect("a key");
    let delayed = timed(TaskSendDue::AfterDelay(hour), after(hour * 2, every));
    let many = vec![
        plain(fx),
        traced.clone(),
        kept.clone(),
        delayed.clone(),
        keyed(SendOnce::forever(format!("m-{tag}")).expect("a key")),
    ];
    vec![
        ("plain", vec![plain(fx)]),
        ("traced, with its own options", vec![traced]),
        ("in a class that is kept for ever", vec![kept]),
        ("with a key and a window", vec![keyed(with_key)]),
        ("with a key for ever", vec![keyed(for_ever)]),
        ("after a delay, with a deadline", vec![delayed]),
        (
            "at an instant, with a deadline",
            vec![timed(TaskSendDue::At(far), after(hour, first))],
        ),
        (
            "now, with a named deadline",
            vec![timed(
                TaskSendDue::Immediate,
                TaskSendDeadline::At {
                    instant: far,
                    scope: first,
                },
            )],
        ),
        ("on a queue that the task may use", vec![elsewhere]),
        ("many together", many),
    ]
}

/// A listener on the doorbell of every route. The notices that earlier sends owe are sent
/// first, so it hears only the doorbells of later sends.
async fn listen_to_the_doorbells(fx: &TaskSendFixture) -> RouteDoorbells {
    send_every_owed_notice(&fx.pool).await;
    RouteDoorbells::listen(fx.pool.url()).await
}

/// The doorbells that rang since the last read, in the order of their commits. The notices
/// that the sends owe are sent first, so the doorbells of every way of a send are in the
/// answer.
async fn rung(fx: &TaskSendFixture, doorbells: &mut RouteDoorbells) -> Vec<ReceivedNotice> {
    send_every_owed_notice(&fx.pool).await;
    doorbells.rung().await
}

/// What one send leaves: the rows of its runs, its answers, the feed groups and events
/// that it adds, and the doorbells that a listener hears from it.
type Left = (String, Vec<String>, (i64, i64), Vec<ReceivedNotice>);

/// Sends `items` on `way` and gives what the send leaves, and the notices that its commit
/// owes in the outbox.
async fn left_by(
    fx: &TaskSendFixture,
    doorbells: &mut RouteDoorbells,
    way: Way,
    items: Vec<TaskSendItem>,
) -> (Left, Vec<ReceivedNotice>) {
    let batch = prepared(items);
    let ids: Vec<Uuid> = batch.items.iter().map(|item| item.task_run_id).collect();
    let (groups, events, owed_before) = events_and_notices(fx).await;
    let answers = send(fx, way, &batch).await;
    let (groups_after, events_after, owed_after) = events_and_notices(fx).await;
    let owed = owed_after[owed_before.len()..].to_vec();
    let left = (
        rows_of(fx, &ids).await,
        answers.iter().map(shape_of).collect::<Vec<String>>(),
        (groups_after - groups, events_after - events),
        rung(fx, doorbells).await,
    );
    (left, owed)
}

/// Each way leaves the same rows, answers and feed events, and a listener hears the same
/// doorbells from each. The form for one item owes no notice: its doorbell rings with the
/// send. Every other form owes what the transaction owes.
#[tokio::test]
async fn each_send_leaves_the_same_rows_on_each_way() {
    let fx = TaskSendFixture::new().await;
    warm(&fx).await;
    warm_the_route_priorities(&fx).await;
    let mut doorbells = listen_to_the_doorbells(&fx).await;
    let mut different = Vec::new();
    let on_other_ways = cases(&fx, "long").into_iter().zip(cases(&fx, "list"));
    for ((name, short), ((_, long), (_, list))) in
        cases(&fx, "short").into_iter().zip(on_other_ways)
    {
        let one_item = short.len() == 1;
        let (by_statement, owed_by_statement) =
            left_by(&fx, &mut doorbells, Way::OneStatement, short).await;
        let (by_list, owed_by_list) = left_by(&fx, &mut doorbells, Way::ListForm, list).await;
        let (by_transaction, owed_by_transaction) =
            left_by(&fx, &mut doorbells, Way::Transaction, long).await;
        let owed_as_expected = match one_item {
            true => owed_by_statement.is_empty(),
            false => owed_by_statement == owed_by_transaction,
        };
        assert!(
            !by_transaction.3.is_empty(),
            "{name}: a send rings a doorbell"
        );
        if by_statement != by_transaction
            || by_list != by_transaction
            || owed_by_list != owed_by_transaction
            || !owed_as_expected
        {
            different.push(format!(
                "{name}:\n{by_statement:#?}\n{by_list:#?}\n{by_transaction:#?}\nowed: \
                 {owed_by_statement:?} / {owed_by_list:?} / {owed_by_transaction:?}"
            ));
        }
    }
    assert!(different.is_empty(), "{}", different.join("\n"));
}

/// A send of one item that writes nothing rings no doorbell: its second statement finds no
/// entry of the run. That holds for the first pair of a connection, which runs in sequence,
/// and for a later pair, which goes in one round trip. The count of the pool says which of
/// the two forms ran.
#[tokio::test]
async fn a_send_of_one_item_that_writes_nothing_rings_no_doorbell() {
    let fx = TaskSendFixture::new().await;
    warm(&fx).await;
    let mut doorbells = listen_to_the_doorbells(&fx).await;
    let made_with = of_an_older_registry(&fx.plain_task);
    let nothing = OneStatementSend::NotWritten(NotWritten::AtTheServer);

    for (form, round_trips) in [("in sequence", 2), ("in one round trip", 1)] {
        let before = fx.core.statements_sent();
        let answer = try_statement(&fx, &prepared(vec![plain(&fx)]), &made_with, None).await;

        assert_eq!(answer, nothing, "{form}");
        assert_eq!(fx.core.statements_sent() - before, round_trips, "{form}");
        assert_eq!(
            rung(&fx, &mut doorbells).await,
            Vec::<ReceivedNotice>::new(),
            "{form}"
        );
    }
}

/// How many routes have a row for the priority `priority`.
async fn routes_with_priority(fx: &TaskSendFixture, priority: i16) -> i64 {
    let client = perennial_core_store::test_support::connect(fx.pool.url()).await;
    client
        .query_one(
            "SELECT count(*) FROM perennial.perennial_route_priorities WHERE priority = $1",
            &[&priority],
        )
        .await
        .expect("count the route priorities")
        .get(0)
}

/// The first send of one item to a route with a new priority: the statement finds no row of
/// the route and the priority, so it writes nothing, with a key and without one. The
/// transaction writes that row with its send, and the statement writes each send after it.
/// A claim reads only routes with such a row, so an entry without one would never be claimed.
#[tokio::test]
async fn the_form_for_one_item_writes_only_when_the_route_has_its_priority() {
    let fx = TaskSendFixture::new().await;
    warm(&fx).await;
    let nothing = OneStatementSend::NotWritten(NotWritten::AtTheServer);
    let key = SendOnce::new("new-priority", 3_600).expect("a key");
    for (priority, once) in [(41, None), (42, Some(key))] {
        let item = TaskSendItem {
            priority,
            ..plain(&fx)
        };
        let first = prepared(vec![TaskSendItem {
            once,
            ..item.clone()
        }]);

        let answer = try_statement(&fx, &first, &fx.plain_task, None).await;

        assert_eq!(answer, nothing, "priority {priority}");
        assert_eq!(rows_of(&fx, &[first.items[0].task_run_id]).await, "");
        assert_eq!(routes_with_priority(&fx, priority).await, 0);
        let _by_transaction = send(&fx, Way::Transaction, &first).await;
        assert_eq!(routes_with_priority(&fx, priority).await, 1);
        let _by_statement = send(&fx, Way::OneStatement, &prepared(vec![item])).await;
    }
}

/// Each row of a send passes the short test of its table, on each way of the send: the
/// row rule function returns after that test and does not read every rule. A row that fails it
/// is as right, and it costs the server more at each send.
#[tokio::test]
async fn each_row_of_a_send_passes_the_short_test_of_its_table() {
    let fx = TaskSendFixture::new().await;
    warm(&fx).await;
    warm_the_route_priorities(&fx).await;
    for (tag, way) in [
        ("short", Way::OneStatement),
        ("list", Way::ListForm),
        ("long", Way::Transaction),
    ] {
        for (_name, items) in cases(&fx, tag) {
            let _sent = send(&fx, way, &prepared(items)).await;
        }
    }
    let client = perennial_core_store::test_support::connect(fx.pool.url()).await;
    for (table, kind) in [
        (
            "perennial_task_runs",
            "the task run of a send of an app with no run limit",
        ),
        (
            "perennial_attempt_queue",
            "the waiting entry of a send of an app",
        ),
    ] {
        let short_test = short_test_of(&client, table, kind).await;
        let row = client
            .query_one(
                &format!(
                    "SELECT count(*), count(*) FILTER (WHERE ({short_test}) IS NOT TRUE) \
                     FROM perennial.{table}"
                ),
                &[],
            )
            .await
            .expect("test the rows");
        let (rows, failed): (i64, i64) = (row.get(0), row.get(1));
        assert!(rows > 30, "{table} has the rows of the sends: {rows}");
        assert_eq!(failed, 0, "{table}: rows that fail `{short_test}`");
    }
}

/// A change of the registry by a registration: what it changes, and the SQL of it.
const CHANGES: [(&str, &str); 3] = [
    (
        "the priority of the queue",
        "UPDATE perennial.perennial_queues SET priority = priority + 1",
    ),
    (
        "the retention class of the task",
        "UPDATE perennial.perennial_task_names t SET retention_class_id = c.retention_class_id \
         FROM perennial.perennial_retention_classes c \
         WHERE t.name = 'plain_task' AND c.family = 1 AND c.kind = 2",
    ),
    (
        "the stored options of the task",
        "WITH copy AS ( \
             INSERT INTO perennial.perennial_task_options (options_id, options_digest, options) \
             SELECT max(options_id) + 1, gen_random_uuid(), '{}' FROM perennial.perennial_task_options \
             RETURNING options_id \
         ) UPDATE perennial.perennial_task_names t SET options_id = copy.options_id \
         FROM copy WHERE t.name = 'plain_task'",
    ),
];

/// Sends one `plain_task` in each form with the ids of `read`, which the registry does not give
/// any more: nothing is written.
async fn assert_each_form_writes_nothing(fx: &TaskSendFixture, read: &TaskSendDefaults, why: &str) {
    for form in FORMS {
        let batch = prepared(vec![plain(fx)]);
        let before = events_and_notices(fx).await;
        let answer = try_form(fx, &batch, read, form).await;
        let nothing = OneStatementSend::NotWritten(NotWritten::AtTheServer);
        assert_eq!(answer, nothing, "{why}, {form:?}");
        assert_eq!(rows_of(fx, &[batch.items[0].task_run_id]).await, "");
        assert_eq!(events_and_notices(fx).await, before);
    }
}

/// A registration changed the registry after the read that made the send: each form writes
/// nothing. A send that is made with a read after the change is written.
#[tokio::test]
async fn a_change_of_the_registry_after_its_read_writes_nothing() {
    let fx = TaskSendFixture::new().await;
    warm(&fx).await;
    let client = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let mut read = fx.plain_task.clone();
    for (changed, sql) in CHANGES {
        client
            .batch_execute(&format!("{sql}; {END_OF_A_REGISTRATION_SQL}"))
            .await
            .expect("the change of a registration");
        assert_each_form_writes_nothing(&fx, &read, changed).await;

        read = defaults_of(&client, "plain_task").await;
        for form in FORMS {
            let batch = prepared(vec![plain(&fx)]);
            let answer = try_form(&fx, &batch, &read, form).await;
            assert!(
                matches!(answer, OneStatementSend::Sent(_)),
                "{changed}, {form:?}: {answer:?}"
            );
        }
    }
}

/// A failover lost the last registration, and the next one gave the ids of its task to another
/// task. A process that read the lost registration sends nothing: the ids, the options and the
/// route are the same numbers, and the digest is another one.
#[tokio::test]
async fn a_send_writes_no_id_that_another_task_has_after_a_failover() {
    let fx = TaskSendFixture::new().await;
    warm(&fx).await;
    let client = perennial_core_store::test_support::connect(fx.pool.url()).await;
    client
        .batch_execute(&format!(
            "UPDATE perennial.perennial_task_names SET name = 'another_task' \
             WHERE name = 'plain_task'; {END_OF_A_REGISTRATION_SQL}"
        ))
        .await
        .expect("another task has the ids");
    let now = defaults_of(&client, "another_task").await;
    let the_same_numbers = TaskSendDefaults {
        registry: fx.plain_task.registry,
        task_name: Arc::clone(&fx.plain_task.task_name),
        ..now.clone()
    };
    assert_eq!(the_same_numbers, fx.plain_task);
    assert_ne!(now.registry, fx.plain_task.registry);

    assert_each_form_writes_nothing(&fx, &fx.plain_task, "another task has the ids").await;
}

/// A send that the server must not write: the reason, and the items.
fn refused_at_the_server(fx: &TaskSendFixture) -> Vec<(&'static str, Vec<TaskSendItem>)> {
    let past = TaskSendDeadline::At {
        instant: Utc::now() - chrono::Duration::hours(1),
        scope: DeadlineScope::BeforeFirstAttempt,
    };
    vec![
        (
            "a deadline that passed, beside a good item",
            vec![
                plain(fx),
                TaskSendItem {
                    deadline: Some(past),
                    ..plain(fx)
                },
            ],
        ),
        (
            "one item with a deadline that passed",
            vec![TaskSendItem {
                deadline: Some(past),
                ..plain(fx)
            }],
        ),
        (
            "a value over the limit of the cluster",
            vec![TaskSendItem {
                plain_input: format!("\"{}\"", "v".repeat(1_048_576)).into_bytes(),
                ..plain(fx)
            }],
        ),
    ]
}

#[tokio::test]
async fn a_send_that_the_rules_refuse_writes_nothing_and_goes_to_the_transaction() {
    let fx = TaskSendFixture::new().await;
    warm(&fx).await;
    for (name, items) in refused_at_the_server(&fx) {
        let batch = prepared(items);
        let ids: Vec<Uuid> = batch.items.iter().map(|item| item.task_run_id).collect();
        for form in FORMS {
            let answer = try_form(&fx, &batch, &fx.plain_task, form).await;
            let refused = OneStatementSend::NotWritten(NotWritten::AtTheServer);
            assert_eq!(answer, refused, "{name}, {form:?}");
        }
        assert_eq!(rows_of(&fx, &ids).await, "", "{name}");
        let by_transaction =
            send_task_batch_with_lineage(&fx.core, LOG, DRAIN, &batch, None, SendMode::Fresh).await;
        assert!(by_transaction.is_err(), "{name}: {by_transaction:?}");
    }
}

#[tokio::test]
async fn a_key_that_exists_writes_nothing_and_the_transaction_answers_the_replay() {
    let fx = TaskSendFixture::new().await;
    warm(&fx).await;
    let keyed = || {
        prepared(vec![TaskSendItem {
            once: Some(SendOnce::new("one", 3_600).expect("a key")),
            ..plain(&fx)
        }])
    };
    let first = send(&fx, Way::OneStatement, &keyed()).await;
    let again = keyed();
    for form in FORMS {
        let answer = try_form(&fx, &again, &fx.plain_task, form).await;
        let refused = OneStatementSend::NotWritten(NotWritten::AtTheServer);
        assert_eq!(answer, refused, "{form:?}");
    }
    let replayed =
        send_task_batch_with_lineage(&fx.core, LOG, DRAIN, &again, None, SendMode::Fresh)
            .await
            .expect("the replay");
    match (&first[0], &replayed.items[0]) {
        (
            SendItemOutcome::Sent { task_run_id, .. },
            SendItemOutcome::Replayed {
                task_run_id: replayed,
                ..
            },
        ) => assert_eq!(task_run_id, replayed),
        other => panic!("a send and its replay: {other:?}"),
    }
}

#[tokio::test]
async fn the_client_asks_no_server_for_a_send_that_the_statement_cannot_write() {
    let fx = TaskSendFixture::new().await;
    let not_asked = |why| OneStatementSend::NotWritten(NotWritten::NotAsked(why));
    let batch = prepared(vec![plain(&fx)]);
    let cold = try_statement(&fx, &batch, &fx.plain_task, None).await;
    assert_eq!(cold, not_asked(NotAsked::ClassNotRead));
    warm(&fx).await;
    let keyed = |key: &str| TaskSendItem {
        once: Some(SendOnce::new(key, 1).expect("a key")),
        ..plain(&fx)
    };
    let limited = TaskSendItem {
        declared_run_limit: Some(DeclaredRunLimitBinding::whole("wait_whole")),
        ..plain(&fx)
    };
    let far = TaskSendItem {
        due: TaskSendDue::AfterDelay(Duration::from_secs(400 * 366 * 86_400)),
        ..plain(&fx)
    };
    let read = || fx.plain_task.clone();
    let of_a_limited_task = TaskSendDefaults {
        run_limit: RunLimitOfTask::Limited,
        ..read()
    };
    let with_no_route = TaskSendDefaults {
        own_queue: QueueOfTask {
            route: RouteOnQueue::NotRegistered,
            ..fx.plain_task.own_queue
        },
        ..read()
    };
    let no_target = NotAsked::NoTarget;
    let cases = [
        (NotAsked::SeveralKeys, read(), vec![keyed("a"), keyed("b")]),
        (NotAsked::RunLimit, read(), vec![limited]),
        (NotAsked::OutOfRange, read(), vec![far]),
        (
            no_target(NoTarget::TaskHasARunLimit),
            of_a_limited_task,
            vec![plain(&fx)],
        ),
        (
            no_target(NoTarget::NoRouteOnTheQueue),
            with_no_route.clone(),
            vec![plain(&fx)],
        ),
        (
            no_target(NoTarget::NoRouteOnTheQueue),
            with_no_route,
            vec![plain(&fx), plain(&fx)],
        ),
    ];
    let by_a_run = SendTaskLineage::SentByTaskRun {
        task_run_id: batch.items[0].task_run_id,
    };
    let answer = try_statement(&fx, &batch, &fx.plain_task, Some(by_a_run)).await;
    assert_eq!(answer, not_asked(NotAsked::OtherOrigin));
    for (why, made_with, items) in cases {
        let before = fx.core.statements_sent();
        let answer = try_statement(&fx, &prepared(items), &made_with, None).await;
        assert_eq!(answer, not_asked(why));
        assert_eq!(fx.core.statements_sent(), before, "{why:?}");
    }
}

/// A time later than the latest one that every client reads.
#[derive(Debug, Clone, Copy)]
enum LateTime {
    DueTime,
    Deadline,
}

/// A send with one such time.
struct LateSend {
    /// What gives the run its late time.
    given_by: &'static str,
    late: LateTime,
    item: TaskSendItem,
}

fn years(count: u64) -> Duration {
    Duration::from_secs(count * 365 * 86_400)
}

/// One send for each way in which a late time comes.
fn late_sends(fx: &TaskSendFixture) -> [LateSend; 5] {
    let latest = latest_readable_time();
    let just_after = latest + chrono::Duration::microseconds(1);
    let scope = DeadlineScope::BeforeFirstAttempt;
    let after_due = |duration| Some(TaskSendDeadline::AfterDue { duration, scope });
    let late_send = |given_by, late, due, deadline| LateSend {
        given_by,
        late,
        item: TaskSendItem {
            due,
            deadline,
            ..plain(fx)
        },
    };
    let (after, at) = (TaskSendDue::AfterDelay, TaskSendDue::At);
    let (due_time, deadline) = (LateTime::DueTime, LateTime::Deadline);
    let named = TaskSendDeadline::At {
        instant: just_after,
        scope,
    };
    [
        late_send("a delay", due_time, after(years(240)), None),
        late_send("a named due time", due_time, at(just_after), None),
        late_send(
            "a length after a delay",
            deadline,
            after(years(120)),
            after_due(years(120)),
        ),
        late_send(
            "a length after a named due time",
            deadline,
            at(latest),
            after_due(Duration::from_micros(1)),
        ),
        late_send(
            "a named deadline",
            deadline,
            TaskSendDue::Immediate,
            Some(named),
        ),
    ]
}

/// The latest time that every client reads is in the year 2255. Each form of the statement
/// writes nothing for an item with a later time, whatever gives that time, with a key and with no
/// key. Then the transaction names the refusal.
#[tokio::test]
async fn a_send_with_a_time_that_not_every_client_reads_is_refused_on_each_way() {
    let fx = TaskSendFixture::new().await;
    warm(&fx).await;
    let nothing = OneStatementSend::NotWritten(NotWritten::AtTheServer);
    let mut written = Vec::new();
    for LateSend {
        given_by,
        late,
        item,
    } in late_sends(&fx)
    {
        let keyed = TaskSendItem {
            once: Some(SendOnce::new("late", 3_600).expect("a key")),
            ..item.clone()
        };
        for (key, item) in [("no key", item), ("a key", keyed)] {
            let batch = prepared(vec![item]);
            for form in FORMS {
                let answer = try_form(&fx, &batch, &fx.plain_task, form).await;
                if answer != nothing {
                    written.push((given_by, key, form, answer));
                }
            }
            let refused =
                send_task_batch_with_lineage(&fx.core, LOG, DRAIN, &batch, None, SendMode::Fresh)
                    .await;
            let as_expected = match late {
                LateTime::DueTime => {
                    matches!(refused, Err(SendTaskError::DueTimeOverMaximum { .. }))
                }
                LateTime::Deadline => {
                    matches!(refused, Err(SendTaskError::DeadlineOverMaximum { .. }))
                }
            };
            assert!(as_expected, "{given_by}, {key}: {refused:?}");
        }
    }
    assert!(
        written.is_empty(),
        "sends that a form did not leave to the transaction: {written:#?}"
    );
}

/// The bound of each form is that time itself: a send that is due then is written, and so is one
/// with a deadline of that time. A delay of 220 years ends before it, so each form writes that
/// send too.
#[tokio::test]
async fn a_send_up_to_the_latest_time_that_every_client_reads_is_written_in_each_form() {
    let fx = TaskSendFixture::new().await;
    warm(&fx).await;
    let latest = latest_readable_time();
    let scope = DeadlineScope::BeforeFirstAttempt;
    let minute = Duration::from_secs(60);
    let after_due = TaskSendDeadline::AfterDue {
        duration: minute,
        scope,
    };
    let named = TaskSendDeadline::At {
        instant: latest,
        scope,
    };
    let cases = [
        (TaskSendDue::At(latest), None),
        (TaskSendDue::At(latest - minute), Some(after_due)),
        (TaskSendDue::AfterDelay(years(220)), Some(named)),
    ];
    for form in FORMS {
        for (due, deadline) in cases {
            let item = TaskSendItem {
                due,
                deadline,
                ..plain(&fx)
            };

            let items = sent(try_form(&fx, &prepared(vec![item]), &fx.plain_task, form).await);

            let [SendItemOutcome::Sent {
                due_at, deadline, ..
            }] = items.as_slice()
            else {
                panic!("one sent item: {items:?}");
            };
            assert_eq!(deadline.unwrap_or(*due_at), latest, "{form:?}, {due:?}");
        }
    }
}

/// What the statement does at an isolation level.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AtTheLevel {
    Sends,
    WritesNothing,
}

/// The default isolation levels of a database, with what the statement does at each.
const LEVELS: [(&str, AtTheLevel); 3] = [
    ("read committed", AtTheLevel::Sends),
    ("repeatable read", AtTheLevel::WritesNothing),
    ("serializable", AtTheLevel::WritesNothing),
];

/// A pool as behind PgBouncer in transaction mode on the database of `fx`, whose default
/// isolation level is `level` from now on. The pool sets nothing on a session, so a
/// statement that runs alone on it has that level. The pool made one send with the
/// transaction, so it knows the retention class of [`plain`].
async fn pool_at_default_level(fx: &TaskSendFixture, level: &str) -> CorePool {
    let client = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let database: String = client
        .query_one("SELECT quote_ident(current_database())", &[])
        .await
        .expect("the name of the database")
        .get(0);
    client
        .batch_execute(&format!(
            "ALTER DATABASE {database} SET default_transaction_isolation = '{level}'"
        ))
        .await
        .expect("set the default level of the database");
    let pool = transaction_mode_core_pool_for_test_url(fx.pool.url(), 2);
    let known = prepared(vec![plain(fx)]);
    let _sent = send_task_batch_with_lineage(&pool, LOG, DRAIN, &known, None, SendMode::Fresh)
        .await
        .expect("the transaction sends at each default level");
    pool
}

/// Sends `count` items with the statement in `form` at each default level of [`LEVELS`],
/// on a pool that sets nothing on its sessions. At READ COMMITTED the statement sends.
/// Above READ COMMITTED it writes nothing, and the transaction sends the same items.
async fn assert_the_form_writes_only_at_read_committed(form: StatementForm, count: usize) {
    let fx = TaskSendFixture::new().await;
    for (level, expected) in LEVELS {
        let pool = pool_at_default_level(&fx, level).await;
        let batch = prepared((0..count).map(|_item| plain(&fx)).collect());
        let ids: Vec<Uuid> = batch.items.iter().map(|item| item.task_run_id).collect();
        let request = OneStatementRequest {
            items: &batch.items,
            made_with: &fx.plain_task,
            lineage: None,
            mode: SendMode::Fresh,
            form,
        };
        let answer = send_in_one_statement(&pool, LOG, DRAIN, request)
            .await
            .expect("the statement answers");
        match expected {
            AtTheLevel::Sends => {
                assert!(
                    matches!(answer, OneStatementSend::Sent(_)),
                    "{level}: {answer:?}"
                );
            }
            AtTheLevel::WritesNothing => {
                let not_written = OneStatementSend::NotWritten(NotWritten::AtTheServer);
                assert_eq!(answer, not_written, "{level}");
                assert_eq!(rows_of(&fx, &ids).await, "", "{level}");
                let by_transaction =
                    send_task_batch_with_lineage(&pool, LOG, DRAIN, &batch, None, SendMode::Fresh)
                        .await
                        .expect("the transaction sends the items");
                let sent = |item: &SendItemOutcome| matches!(item, SendItemOutcome::Sent { .. });
                assert!(by_transaction.items.iter().all(sent), "{level}");
            }
        }
        pool.close();
    }
}

/// The form for one item sends only at READ COMMITTED.
#[tokio::test]
async fn the_form_for_one_item_writes_only_at_read_committed() {
    assert_the_form_writes_only_at_read_committed(StatementForm::ByCount, 1).await;
}

/// The form for a list sends only at READ COMMITTED.
#[tokio::test]
async fn the_form_for_a_list_writes_only_at_read_committed() {
    assert_the_form_writes_only_at_read_committed(StatementForm::List, 2).await;
}

/// On a pool for a transaction pooler a send of one item is one statement that owes the
/// notice of its route in the outbox. No second statement goes with it: no doorbell rings
/// before a drain sends the owed notice.
#[tokio::test]
async fn a_send_of_one_item_on_a_pool_for_a_transaction_pooler_owes_its_notice() {
    let fx = TaskSendFixture::new().await;
    let pool = pool_at_default_level(&fx, "read committed").await;
    let mut doorbells = listen_to_the_doorbells(&fx).await;
    let batch = prepared(vec![plain(&fx)]);
    let request = OneStatementRequest {
        items: &batch.items,
        made_with: &fx.plain_task,
        lineage: None,
        mode: SendMode::Fresh,
        form: StatementForm::ByCount,
    };
    let round_trips_before = pool.statements_sent();

    let answer = send_in_one_statement(&pool, LOG, DRAIN, request)
        .await
        .expect("the statement answers");

    assert!(matches!(answer, OneStatementSend::Sent(_)), "{answer:?}");
    assert_eq!(pool.statements_sent() - round_trips_before, 1);
    assert_eq!(
        doorbells.rung().await,
        Vec::<ReceivedNotice>::new(),
        "no doorbell rings yet"
    );
    let (_groups, _events, owed) = events_and_notices(&fx).await;
    assert_eq!(owed.len(), 1, "{owed:?}");
    assert_eq!(owed[0].1, "send");
    assert_eq!(rung(&fx, &mut doorbells).await, owed);
    pool.close();
}

/// The sends of the cases with one item and no key, each a call of its own.
fn sends_of_one_item(fx: &TaskSendFixture) -> (Vec<&'static str>, Vec<Arc<PreparedTaskSend>>) {
    cases(fx, "one")
        .into_iter()
        .filter(|(_name, items)| matches!(items.as_slice(), [item] if item.once.is_none()))
        .flat_map(|(name, items)| {
            prepared(items)
                .items
                .into_iter()
                .map(move |item| (name, item))
        })
        .map(|(name, item)| (name, Arc::new(item)))
        .unzip()
}

/// Sends that wait for the one connection of a client go in one group: a send of each case
/// with one item and no key. Each of them leaves the rows and has the answer that the
/// transaction gives the same send, and the group writes one event for each.
#[tokio::test]
async fn each_send_of_a_group_leaves_the_rows_that_it_leaves_alone() {
    let fx = TaskSendFixture::new().await;
    let pools = open_pools_of_one_for_test_url(fx.pool.url());
    warm(&fx).await;
    for class in [fx.period_14d_class, fx.forever_class] {
        let item = TaskSendItem::new("plain_task", class, b"0".to_vec());
        let known = prepared(vec![item]);
        let _knows_the_class =
            send_task_batch_with_lineage(pools.main(), LOG, DRAIN, &known, None, SendMode::Fresh)
                .await
                .expect("the transaction sends");
    }
    let (names, alone) = sends_of_one_item(&fx);
    assert!(names.len() >= 7, "{names:?}");
    let mut shapes_alone = Vec::new();
    for item in &alone {
        let batch = PreparedTaskSendBatch {
            total_stored_bytes: item.stored_bytes(),
            items: vec![item.as_ref().clone()],
        };
        // The transaction writes a route priority that is missing.
        shapes_alone.extend(
            send(&fx, Way::Transaction, &batch)
                .await
                .iter()
                .map(shape_of),
        );
    }
    let (_names, together) = sends_of_one_item(&fx);
    let (_groups, events_before, owed_before) = events_and_notices(&fx).await;
    let sent_before = pools.main().sent_by_name().so_far();

    let held = pools.main().checkout(CheckoutClass::Batch).await;
    let mut calls = Box::pin(join_all(together.iter().map(|item| {
        let send = SendOfOneItem {
            item,
            made_with: &fx.plain_task,
            lineage: None,
        };
        send_one_item(&pools, LOG, send)
    })));
    let first_poll = futures::poll!(tokio::task::unconstrained(calls.as_mut()));
    assert!(first_poll.is_pending(), "every send waits");
    drop(held);
    let answers = calls.await;

    let statements = pools.main().sent_by_name().since(&sent_before);
    assert_eq!(statements.get(SEND_OF_A_GROUP_STATEMENTS[0]), Some(&1));
    assert_eq!(statements.get(SEND_OF_ONE_ITEM_STATEMENTS[0]), None);
    for (((name, alone), together), (shape, answer)) in names
        .iter()
        .zip(&alone)
        .zip(&together)
        .zip(shapes_alone.iter().zip(answers))
    {
        let outcome = sent(answer.expect("the group is written")).remove(0);
        assert_eq!(&shape_of(&outcome), shape, "{name}");
        assert_eq!(
            rows_of(&fx, &[together.task_run_id]).await,
            rows_of(&fx, &[alone.task_run_id]).await,
            "{name}"
        );
    }
    let (_groups, events, owed) = events_and_notices(&fx).await;
    assert_eq!(events - events_before, together.len() as i64);
    assert_eq!(owed.len(), owed_before.len(), "a group owes no notice");
}
