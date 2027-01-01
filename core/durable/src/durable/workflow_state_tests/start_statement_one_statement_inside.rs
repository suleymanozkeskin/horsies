//! The statement for the start of one run and the transaction leave the same rows, and the statement writes nothing where the transaction must answer ([`super::one_statement`]).

use crate::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};
use chrono::{DateTime, TimeZone, Utc};
use perennial_core_db::db::statement_sites::{SiteWatch, WatchWork};
use perennial_core_db::db::CorePool;
use perennial_core_model::core::declarations::{
    RetentionClassDeclaration, RetentionFamily, RetentionKind, RunLimitBinding,
    RunLimitDeclaration, RunLimitScope, RunLimitWhenFull, WorkflowForm, WorkflowRunDeadline,
};
use perennial_core_model::core::SendOnce;
use perennial_core_model::wire::scalars::latest_readable_time;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::NoticeDrain;
use perennial_core_store::broker::pools::{
    core_pool_for_test_url, transaction_mode_core_pool_for_test_url,
};
use perennial_core_store::history::enqueue::DeclaredRunLimitBinding;
use perennial_core_store::test_support::owed_notices::send_every_owed_notice;
use perennial_core_store::test_support::route_doorbells::RouteDoorbells;
use perennial_core_store::test_support::sql::TestPool;
use perennial_core_store::test_support::ReceivedNotice;
use perennial_core_store::workflow_engine::start::{
    prepare_workflow_start, PrepareWorkflowStartConfig, PreparedWorkflowStart,
    WorkflowStartDeadline, WorkflowStartDue, WorkflowStartItem, WorkflowStartTrace,
};
use perennial_core_store::workflow_engine::start_statement::{
    start_in_one_statement, start_workflow, ClassCompare, NotAsked, NotWritten, OneStatementStart,
    StartLimitDisposition, StartLineage, StartMode, StartWorkflowError, StartWorkflowItemOutcome,
};
use std::time::Duration;
use uuid::Uuid;

const LOG: StatementLog = StatementLog::Off;

const DRAIN: NoticeDrain<'static> = NoticeDrain::LeaveInOutbox;

/// A graph with no run deadline.
const GRAPH: &str = "wf.main";

/// A durable function with no run deadline.
const FUNCTION: &str = "fn.main";

/// A graph whose version has a run deadline of [`VERSION_DEADLINE`] after the due time.
const TIMED: &str = "wf.timed";

/// A graph whose version has a run limit.
const LIMITED: &str = "wf.limited";

/// The run limit of [`LIMITED`].
const LIMIT: &str = "one_at_a_time";

/// The run deadline of the version of [`TIMED`]: a value of the test.
const VERSION_DEADLINE: Duration = Duration::from_secs(600);

/// The harness of the tests, and its workflow class that is kept for ever.
struct Started {
    h: GraphTestHarness,
    forever_class: i16,
}

/// A harness with the four workflows of the tests and a second workflow class, which is
/// kept for ever. One start by the transaction in each class lets the pool read the class.
async fn started() -> Started {
    let limit = RunLimitDeclaration {
        name: LIMIT.to_owned(),
        initial_max_open: 1,
        place_reuse: None,
        when_full: RunLimitWhenFull::Refuse,
        key_field: None,
        scope: RunLimitScope::WholeLimit,
    };
    let limited = WorkflowSpecConfig::graph(LIMITED).with_run_limit(RunLimitBinding {
        limit_name: LIMIT.to_owned(),
        scope: RunLimitScope::WholeLimit,
    });
    let function = WorkflowSpecConfig {
        form: WorkflowForm::DurableFunction,
        ..WorkflowSpecConfig::graph(FUNCTION)
    };
    let timed = WorkflowSpecConfig::graph(TIMED)
        .with_run_deadline(WorkflowRunDeadline::AfterDue(VERSION_DEADLINE));
    let config = HarnessConfig::default()
        .with_run_limit(limit)
        .with_workflow(function)
        .with_workflow(timed)
        .with_workflow(limited)
        .with_workflow_class_below(RetentionKind::Forever);
    let h = GraphTestHarness::new(config).await;
    let forever = RetentionClassDeclaration {
        family: RetentionFamily::Workflow,
        kind: RetentionKind::Forever,
    };
    let forever_class = *h
        .ids
        .retention_classes
        .get(&forever)
        .expect("the class that is kept for ever");
    for class in [h.workflow_class_id, forever_class] {
        let item = WorkflowStartItem::new(GRAPH, Some(1), class, b"0".to_vec());
        let _warm = by_transaction(&h.pool, &prepared(&item))
            .await
            .expect("a start by the transaction");
    }
    Started { h, forever_class }
}

fn prepared(item: &WorkflowStartItem) -> PreparedWorkflowStart {
    prepare_workflow_start(item, &PrepareWorkflowStartConfig::default()).expect("a valid start")
}

async fn by_transaction(
    pool: &CorePool,
    start: &PreparedWorkflowStart,
) -> Result<StartWorkflowItemOutcome, StartWorkflowError> {
    start_workflow(pool, LOG, DRAIN, start, StartMode::Fresh)
        .await
        .map(|answer| answer.item)
}

async fn by_statement(
    pool: &CorePool,
    start: &PreparedWorkflowStart,
    lineage: StartLineage,
) -> OneStatementStart {
    start_in_one_statement(pool, LOG, DRAIN, start, lineage, ClassCompare::NotCompared)
        .await
        .expect("the statement answers")
}

/// The ways of a start.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Way {
    Statement,
    Transaction,
}

impl Way {
    /// The word of this way in the key of a case ([`cases`]): each way sends a key of its
    /// own, so that the second start is no repeat of the first.
    const fn tag(self) -> &'static str {
        match self {
            Self::Statement => "statement",
            Self::Transaction => "transaction",
        }
    }
}

/// The instant that some cases name as their due time.
fn far() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2100, 1, 1, 0, 0, 0)
        .single()
        .expect("an instant")
}

/// The instant that one case names as its deadline.
fn far_deadline() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2100, 1, 2, 0, 0, 0)
        .single()
        .expect("an instant")
}

/// An instant long before each call.
fn long_ago() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2020, 1, 1, 0, 0, 0)
        .single()
        .expect("an instant")
}

/// The start of each case; `tag` makes the keys of the two ways differ.
fn cases(started: &Started, tag: &str) -> Vec<(&'static str, WorkflowStartItem)> {
    let class = started.h.workflow_class_id;
    let plain =
        |workflow: &str| WorkflowStartItem::new(workflow, Some(1), class, b"{\"n\":1}".to_vec());
    let hour = Duration::from_secs(3_600);
    let trace = |trace_id: Uuid| WorkflowStartTrace {
        trace_id,
        trace_carrier: "00-1-2-01".to_owned(),
    };
    let with_key = SendOnce::new(format!("k-{tag}"), 3_600).expect("a key");
    let for_ever = SendOnce::forever(format!("f-{tag}")).expect("a key");
    vec![
        ("a graph", plain(GRAPH)),
        ("a durable function", plain(FUNCTION)),
        (
            "in a class that is kept for ever",
            WorkflowStartItem {
                retention_class_id: started.forever_class,
                ..plain(GRAPH)
            },
        ),
        (
            "with a key and a window",
            WorkflowStartItem {
                once: Some(with_key),
                ..plain(GRAPH)
            },
        ),
        (
            "with a key for ever",
            WorkflowStartItem {
                once: Some(for_ever),
                ..plain(FUNCTION)
            },
        ),
        (
            "after a delay",
            WorkflowStartItem {
                due: WorkflowStartDue::AfterDelay(hour),
                ..plain(GRAPH)
            },
        ),
        (
            "at an instant",
            WorkflowStartItem {
                due: WorkflowStartDue::At(far()),
                ..plain(GRAPH)
            },
        ),
        (
            "at an instant in the past",
            WorkflowStartItem {
                due: WorkflowStartDue::At(long_ago()),
                ..plain(GRAPH)
            },
        ),
        ("the deadline of a version with a length", plain(TIMED)),
        (
            "a named deadline",
            WorkflowStartItem {
                deadline: WorkflowStartDeadline::At(far_deadline()),
                ..plain(GRAPH)
            },
        ),
        (
            "a deadline after the due time",
            WorkflowStartItem {
                due: WorkflowStartDue::AfterDelay(hour),
                deadline: WorkflowStartDeadline::AfterDue(hour * 2),
                ..plain(FUNCTION)
            },
        ),
        (
            "no deadline on a version with a length",
            WorkflowStartItem {
                deadline: WorkflowStartDeadline::NoDeadline,
                ..plain(TIMED)
            },
        ),
        (
            "a priority of its own",
            WorkflowStartItem {
                priority_override: Some(9),
                ..plain(GRAPH)
            },
        ),
        (
            "a trace",
            WorkflowStartItem {
                trace: Some(trace(Uuid::from_u128(7))),
                ..plain(FUNCTION)
            },
        ),
        (
            "a trace id of zero",
            WorkflowStartItem {
                trace: Some(trace(Uuid::nil())),
                ..plain(GRAPH)
            },
        ),
    ]
}

/// The rows of the run `id`, as text: the run, its wake-up entry and its key row. An id,
/// a digest and an instant of the call are left out; the relations between them are in it.
/// The key text holds one fixed word in the place of the tag of `way`, which is the only
/// part of the key that differs between the two ways.
async fn rows_of(h: &GraphTestHarness, id: Uuid, way: Way) -> String {
    h.db.client()
        .query_one(
            "SELECT jsonb_pretty(jsonb_build_object( \
                'run', to_jsonb(r) - '{id,root_workflow_run_id,request_digest,key_digest,key_text,trace_id, \
                        run_trace_id,run_span_id,started_at,due_at,answer_due_at,deadline}'::text[] \
                    || jsonb_build_object( \
                        'root_is_the_run', r.root_workflow_run_id = r.id, \
                        'due', CASE WHEN r.due_at = '2100-01-01Z' THEN 'the named instant' \
                                    ELSE round(extract(epoch FROM r.due_at - r.started_at) / 600)::text END, \
                        'answer_due_is_the_due', r.answer_due_at = r.due_at, \
                        'deadline', CASE WHEN r.deadline IS NULL THEN 'none' \
                                         WHEN r.deadline = '2100-01-02Z' THEN 'the named instant' \
                                         ELSE (r.deadline - r.due_at)::text END, \
                        'key_text', replace(encode(r.key_text, 'hex'), \
                                            encode(convert_to($2, 'UTF8'), 'hex'), '(the tag of the way)'), \
                        'trace', coalesce(r.trace_id::text, 'none'), \
                        'run_trace_is_the_trace', r.run_trace_id = r.trace_id, \
                        'run_trace_is_made', r.run_trace_id <> '00000000-0000-0000-0000-000000000000'::uuid, \
                        'has_run_span', r.run_span_id IS NOT NULL), \
                'entry', (SELECT to_jsonb(q) - '{workflow_run_id,due_at}'::text[] \
                            || jsonb_build_object('due_is_the_due_of_the_run', q.due_at = r.due_at) \
                          FROM perennial.perennial_wake_up_queue q WHERE q.workflow_run_id = r.id), \
                'key', (SELECT to_jsonb(k) - '{key_digest,subject_id,request_digest}'::text[] \
                            || jsonb_build_object('names_the_run', k.subject_id = r.id, \
                                                  'has_the_digest_of_the_run', k.request_digest = r.request_digest) \
                        FROM perennial.perennial_idempotency_keys k WHERE k.key_digest = r.key_digest) \
             ))::text \
             FROM perennial.perennial_workflow_runs r WHERE r.id = $1",
            &[&id, &way.tag()],
        )
        .await
        .expect("the rows of the run")
        .get(0)
}

/// The count of the feed groups, the count of their events, and the notices owed.
async fn events_and_notices(h: &GraphTestHarness) -> (i64, i64, Vec<(String, String)>) {
    let client = h.db.client();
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

/// The deadline of an answer in the words that [`rows_of`] has for the run row: none, the
/// instant that a case names ([`far_deadline`]), or its length after the due time of the
/// answer. No form holds the clock of the start, so two starts of one case give one text.
fn deadline_in_words(deadline: Option<DateTime<Utc>>, due_at: DateTime<Utc>) -> String {
    match deadline {
        None => "none".to_owned(),
        Some(named) if named == far_deadline() => "the named instant".to_owned(),
        Some(after) => format!("{:?} after due", after.signed_duration_since(due_at)),
    }
}

/// The answer of a start with its id and its instants left out.
fn shape_of(outcome: &StartWorkflowItemOutcome) -> String {
    match outcome {
        StartWorkflowItemOutcome::Started {
            workflow_version_id,
            version,
            form,
            due_at,
            deadline,
            route_id,
            limit,
            ..
        } => {
            let deadline = deadline_in_words(*deadline, *due_at);
            format!(
                "started version {workflow_version_id}/{version} {form:?} on route {route_id}, \
                 {limit:?}, deadline {deadline}"
            )
        }
        StartWorkflowItemOutcome::Replayed { .. } => {
            panic!("a new start is no replay: {outcome:?}")
        }
    }
}

/// The due time and the deadline that the answer of a new start names.
fn instants_of(
    outcome: &StartWorkflowItemOutcome,
) -> (Option<DateTime<Utc>>, Option<DateTime<Utc>>) {
    match outcome {
        StartWorkflowItemOutcome::Started {
            due_at, deadline, ..
        } => (Some(*due_at), *deadline),
        StartWorkflowItemOutcome::Replayed { .. } => {
            panic!("a new start is no replay: {outcome:?}")
        }
    }
}

/// The due time that the run row `id` keeps for its first answer, and its deadline.
async fn instants_of_the_row(
    h: &GraphTestHarness,
    id: Uuid,
) -> (Option<DateTime<Utc>>, Option<DateTime<Utc>>) {
    let row = h
        .db
        .client()
        .query_one(
            "SELECT answer_due_at, deadline FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&id],
        )
        .await
        .expect("the instants of the run");
    (row.get(0), row.get(1))
}

/// The doorbells of the starts of a harness: a listener on every route, and the pool that
/// sends the owed notices.
struct Doorbells {
    drains: TestPool,
    heard: RouteDoorbells,
}

impl Doorbells {
    /// Listens on every route of `h`. The notices that earlier starts owe are sent first, so
    /// it hears only the doorbells of later starts.
    async fn of(h: &GraphTestHarness) -> Self {
        let drains = TestPool::connect(h.db.url())
            .await
            .expect("a pool for the drains");
        send_every_owed_notice(&drains).await;
        let heard = RouteDoorbells::listen(h.db.url()).await;
        Self { drains, heard }
    }

    /// The doorbells that rang since the last read, after a drain of the owed notices.
    async fn rung(&mut self) -> Vec<ReceivedNotice> {
        send_every_owed_notice(&self.drains).await;
        self.heard.rung().await
    }

    /// Ends the sessions, so that the database can be dropped.
    async fn close(self) {
        drop(self.heard);
        self.drains.close().await;
    }
}

/// What one start leaves: the rows of its run, its answer, the feed groups and events
/// that it adds, and the doorbells that a listener hears from it.
type Left = (String, String, (i64, i64), Vec<ReceivedNotice>);

/// Starts `item` on `way`, which must write it, and gives what the start leaves, and the
/// count of the notices that its commit owes in the outbox.
async fn left_by(
    started: &Started,
    doorbells: &mut Doorbells,
    way: Way,
    item: &WorkflowStartItem,
) -> (Left, usize) {
    let h = &started.h;
    let start = prepared(item);
    let (groups, events, owed_before) = events_and_notices(h).await;
    let outcome = match way {
        Way::Transaction => by_transaction(&h.pool, &start)
            .await
            .expect("the transaction starts it"),
        Way::Statement => match by_statement(&h.pool, &start, StartLineage::Caller).await {
            OneStatementStart::Started(answer) => answer.item,
            OneStatementStart::NotWritten(why) => panic!("the statement starts it: {why:?}"),
        },
    };
    // The two ways start at two times, so what this function gives holds no instant of a
    // call. The instants of the answer are compared here, with the run row of the same start.
    assert_eq!(
        instants_of(&outcome),
        instants_of_the_row(h, start.workflow_run_id).await,
        "{way:?}: the answer names the due time and the deadline of its run row"
    );
    let (groups_after, events_after, owed_after) = events_and_notices(h).await;
    let left = (
        rows_of(h, start.workflow_run_id, way).await,
        shape_of(&outcome),
        (groups_after - groups, events_after - events),
        doorbells.rung().await,
    );
    (left, owed_after.len() - owed_before.len())
}

/// Each case leaves the same run, wake-up entry, key row, feed event and answer on both
/// ways, and a listener hears the same doorbell from each. The statement owes no notice in
/// the outbox, and the transaction owes one.
#[tokio::test]
async fn each_start_leaves_the_same_rows_on_both_ways() {
    let started = started().await;
    let mut doorbells = Doorbells::of(&started.h).await;
    let mut different = Vec::new();
    let for_the_transaction = cases(&started, Way::Transaction.tag());
    for ((name, item), (_, other)) in cases(&started, Way::Statement.tag())
        .iter()
        .zip(&for_the_transaction)
    {
        let (by_statement, owed_by_statement) =
            left_by(&started, &mut doorbells, Way::Statement, item).await;
        let (by_transaction, owed_by_transaction) =
            left_by(&started, &mut doorbells, Way::Transaction, other).await;
        assert_eq!(by_transaction.2, (1, 1), "{name}: one feed event");
        assert_eq!(by_transaction.3.len(), 1, "{name}: one doorbell");
        assert_eq!(
            (owed_by_statement, owed_by_transaction),
            (0, 1),
            "{name}: only the transaction owes a notice"
        );
        if by_statement != by_transaction {
            different.push(format!("{name}:\n{by_statement:#?}\n{by_transaction:#?}"));
        }
    }
    assert!(different.is_empty(), "{}", different.join("\n"));
    doorbells.close().await;
    started.h.teardown().await;
}

/// A start that writes nothing rings no doorbell: its second statement finds no entry of the
/// run. That holds for the first pair of a connection, which runs in sequence, and for a
/// later pair, which goes in one round trip. The count of the pool says which form ran.
#[tokio::test]
async fn a_start_that_writes_nothing_rings_no_doorbell() {
    let started = started().await;
    let h = &started.h;
    let mut doorbells = Doorbells::of(h).await;
    let limited = WorkflowStartItem::new(LIMITED, Some(1), h.workflow_class_id, b"{}".to_vec());
    let nothing = OneStatementStart::NotWritten(NotWritten::AtTheServer);

    for (form, round_trips) in [("in sequence", 2), ("in one round trip", 1)] {
        let before = h.pool.statements_sent();
        let answer = by_statement(&h.pool, &prepared(&limited), StartLineage::Caller).await;

        assert_eq!(answer, nothing, "{form}");
        assert_eq!(h.pool.statements_sent() - before, round_trips, "{form}");
        assert_eq!(
            doorbells.rung().await,
            Vec::<ReceivedNotice>::new(),
            "{form}"
        );
    }
    doorbells.close().await;
    started.h.teardown().await;
}

/// The server refuses the statement that rings the doorbell: the start answers as before, its
/// run is written, no doorbell rings, and nothing is owed that a drain could send. The claim
/// poll of a worker finds such a run.
#[tokio::test]
async fn a_start_whose_doorbell_is_refused_still_starts_its_run() {
    let started = started().await;
    let h = &started.h;
    let mut doorbells = Doorbells::of(h).await;
    let item = WorkflowStartItem::new(GRAPH, Some(1), h.workflow_class_id, b"{}".to_vec());
    let start = prepared(&item);
    let watch = SiteWatch::install(
        h.db.name(),
        WatchWork::RefuseEach {
            statement: "wf_ring_doorbell_of_one_run".to_owned(),
        },
    );
    watch.count_from_now();

    let answer = by_statement(&h.pool, &start, StartLineage::Caller).await;

    assert!(watch.acted(), "the server refused the second statement");
    drop(watch);
    assert!(
        matches!(answer, OneStatementStart::Started(_)),
        "{answer:?}"
    );
    let (_groups, _events, owed) = events_and_notices(h).await;
    assert_eq!(owed, Vec::<(String, String)>::new(), "nothing is owed");
    assert_eq!(doorbells.rung().await, Vec::<ReceivedNotice>::new());
    let waiting: i64 =
        h.db.client()
            .query_one(
                "SELECT count(*) FROM perennial.perennial_wake_up_queue \
             WHERE workflow_run_id = $1 AND state = 1",
                &[&start.workflow_run_id],
            )
            .await
            .expect("the entry of the run")
            .get(0);
    assert_eq!(waiting, 1, "the entry waits for a claim");
    doorbells.close().await;
    started.h.teardown().await;
}

/// On a pool for a transaction pooler a start is one statement that owes the notice of its
/// route in the outbox. No second statement goes with it: no doorbell rings before a drain
/// sends the owed notice.
#[tokio::test]
async fn a_start_on_a_pool_for_a_transaction_pooler_owes_its_notice() {
    let started = started().await;
    let h = &started.h;
    let pool = transaction_mode_core_pool_for_test_url(h.db.url(), 2);
    let item = WorkflowStartItem::new(GRAPH, Some(1), h.workflow_class_id, b"{}".to_vec());
    let _knows_the_class = by_transaction(&pool, &prepared(&item))
        .await
        .expect("a start by the transaction");
    let mut doorbells = Doorbells::of(h).await;
    let before = pool.statements_sent();

    let answer = by_statement(&pool, &prepared(&item), StartLineage::Caller).await;

    assert!(
        matches!(answer, OneStatementStart::Started(_)),
        "{answer:?}"
    );
    assert_eq!(pool.statements_sent() - before, 1);
    assert_eq!(
        doorbells.heard.rung().await,
        Vec::<ReceivedNotice>::new(),
        "no doorbell rings yet"
    );
    let (_groups, _events, owed) = events_and_notices(h).await;
    assert_eq!(owed.len(), 1, "{owed:?}");
    assert_eq!(doorbells.rung().await, owed);
    pool.close();
    doorbells.close().await;
    started.h.teardown().await;
}

/// A start that the client does not ask the server for sends no statement: the pool
/// counts no round trip.
#[tokio::test]
async fn a_start_that_is_not_asked_sends_no_statement() {
    let started = started().await;
    let h = &started.h;
    let class = h.workflow_class_id;
    let plain = WorkflowStartItem::new(GRAPH, Some(1), class, b"{}".to_vec());
    let of_a_run = StartLineage::StartedByTaskRun {
        task_run_id: Uuid::from_u128(1),
    };
    let unread_class = core_pool_for_test_url(h.db.url());
    let knows_the_class: &CorePool = &h.pool;
    let not_asked: [(NotAsked, &CorePool, WorkflowStartItem, StartLineage); 5] = [
        (
            NotAsked::OtherOrigin,
            knows_the_class,
            plain.clone(),
            of_a_run,
        ),
        (
            NotAsked::RunLimit,
            knows_the_class,
            WorkflowStartItem {
                declared_run_limit: Some(DeclaredRunLimitBinding::whole(LIMIT)),
                ..WorkflowStartItem::new(LIMITED, Some(1), class, b"{}".to_vec())
            },
            StartLineage::Caller,
        ),
        (
            NotAsked::NoVersionNamed,
            knows_the_class,
            WorkflowStartItem::new(GRAPH, None, class, b"{}".to_vec()),
            StartLineage::Caller,
        ),
        (
            NotAsked::ClassNotRead,
            &unread_class,
            plain.clone(),
            StartLineage::Caller,
        ),
        (
            NotAsked::OutOfRange,
            knows_the_class,
            WorkflowStartItem {
                due: WorkflowStartDue::AfterDelay(Duration::from_nanos(1_500)),
                ..plain
            },
            StartLineage::Caller,
        ),
    ];
    for (why, pool, item, lineage) in not_asked {
        let before = pool.statements_sent();
        let answer = by_statement(pool, &prepared(&item), lineage).await;
        assert_eq!(
            answer,
            OneStatementStart::NotWritten(NotWritten::NotAsked(why)),
            "{why:?}"
        );
        assert_eq!(pool.statements_sent(), before, "{why:?}");
    }
    unread_class.close();
    started.h.teardown().await;
}

/// The count of the workflow runs of the database.
async fn runs(h: &GraphTestHarness) -> i64 {
    h.db.client()
        .query_one(
            "SELECT count(*) FROM perennial.perennial_workflow_runs",
            &[],
        )
        .await
        .expect("count the runs")
        .get(0)
}

/// A start that the server does not write takes one round trip and leaves no run, on a
/// connection that rang the doorbell of a start before. The transaction then gives the
/// answer or the refusal of the start.
#[tokio::test]
async fn a_start_that_the_server_does_not_write_leaves_no_run_and_the_transaction_answers() {
    let started = started().await;
    let h = &started.h;
    let class = h.workflow_class_id;
    let plain = |workflow: &str, version: i16| {
        WorkflowStartItem::new(workflow, Some(version), class, b"{}".to_vec())
    };
    let key = || SendOnce::new("taken", 3_600).expect("a key");
    let first = WorkflowStartItem {
        once: Some(key()),
        ..plain(GRAPH, 1)
    };
    let first = by_transaction(&h.pool, &prepared(&first))
        .await
        .expect("the first start of the key");
    let StartWorkflowItemOutcome::Started {
        workflow_run_id: run_of_the_key,
        ..
    } = first
    else {
        panic!("the first start of the key is new: {first:?}");
    };
    // The first pair of a connection runs in sequence. This start is that pair.
    let warm = by_statement(&h.pool, &prepared(&plain(GRAPH, 1)), StartLineage::Caller).await;
    assert!(matches!(warm, OneStatementStart::Started(_)), "{warm:?}");
    let same_call = WorkflowStartItem {
        once: Some(key()),
        ..plain(GRAPH, 1)
    };
    let other_call = WorkflowStartItem {
        once: Some(key()),
        ..WorkflowStartItem::new(GRAPH, Some(1), class, b"{\"other\":1}".to_vec())
    };
    let not_after_due = WorkflowStartItem {
        deadline: WorkflowStartDeadline::At(long_ago()),
        ..plain(GRAPH, 1)
    };
    let not_written = [
        ("a version that is not registered", plain(GRAPH, 2)),
        ("a run limit that only the registry has", plain(LIMITED, 1)),
        ("a key that exists, the same call", same_call),
        ("a key that exists, another call", other_call),
        ("a deadline that is not after the due time", not_after_due),
    ];
    let mut answers = Vec::new();
    for (name, item) in &not_written {
        let start = prepared(item);
        let (before, runs_before) = (h.pool.statements_sent(), runs(h).await);
        let answer = by_statement(&h.pool, &start, StartLineage::Caller).await;
        assert_eq!(
            answer,
            OneStatementStart::NotWritten(NotWritten::AtTheServer),
            "{name}"
        );
        assert_eq!(h.pool.statements_sent() - before, 1, "{name}");
        assert_eq!(runs(h).await, runs_before, "{name}");
        answers.push(by_transaction(&h.pool, &start).await);
    }
    let [unregistered, limited, replayed, conflict, deadline] = answers.as_slice() else {
        panic!("five answers");
    };
    assert!(
        matches!(
            unregistered,
            Err(StartWorkflowError::WorkflowVersionNotRegistered { .. })
        ),
        "{unregistered:?}"
    );
    assert!(
        matches!(
            limited,
            Err(StartWorkflowError::RunLimitOfDefinitionDiffers { .. })
        ),
        "{limited:?}"
    );
    assert!(
        matches!(
            replayed,
            Ok(StartWorkflowItemOutcome::Replayed { workflow_run_id, .. })
                if *workflow_run_id == run_of_the_key
        ),
        "{replayed:?}"
    );
    assert!(
        matches!(conflict, Err(StartWorkflowError::KeyConflict { .. })),
        "{conflict:?}"
    );
    assert!(
        matches!(
            deadline,
            Err(StartWorkflowError::DeadlineNotAfterDueTime { .. })
        ),
        "{deadline:?}"
    );
    started.h.teardown().await;
}

/// The time of a start that not every client reads.
#[derive(Debug, Clone, Copy)]
enum LateTime {
    DueTime,
    Deadline,
}

/// A start with one such time.
struct LateStart {
    /// What gives the run its late time.
    given_by: &'static str,
    late: LateTime,
    item: WorkflowStartItem,
}

/// One start for each way in which a late time comes, in the retention class `class`.
fn late_starts(class: i16) -> [LateStart; 6] {
    let latest = latest_readable_time();
    let minute = chrono::Duration::minutes(1);
    let years = |count: u64| Duration::from_secs(count * 365 * 86_400);
    let late_start = |given_by, late, workflow: &str, due, deadline| LateStart {
        given_by,
        late,
        item: WorkflowStartItem {
            due,
            deadline,
            ..WorkflowStartItem::new(workflow, Some(1), class, b"{}".to_vec())
        },
    };
    let now = WorkflowStartDue::Immediate;
    let (after, at) = (WorkflowStartDue::AfterDelay, WorkflowStartDue::At);
    let (no_deadline, of_version) = (
        WorkflowStartDeadline::NoDeadline,
        WorkflowStartDeadline::OfVersion,
    );
    let (after_due, ends_at) = (WorkflowStartDeadline::AfterDue, WorkflowStartDeadline::At);
    let (due_time, deadline) = (LateTime::DueTime, LateTime::Deadline);
    let just_before = at(latest - minute);
    [
        late_start("a delay", due_time, GRAPH, after(years(240)), no_deadline),
        late_start(
            "a named due time",
            due_time,
            GRAPH,
            at(latest + minute),
            no_deadline,
        ),
        late_start(
            "a length after a delay",
            deadline,
            GRAPH,
            after(years(200)),
            after_due(years(200)),
        ),
        late_start(
            "a length after a named due time",
            deadline,
            GRAPH,
            just_before,
            after_due(VERSION_DEADLINE),
        ),
        late_start(
            "a named deadline",
            deadline,
            GRAPH,
            now,
            ends_at(latest + minute),
        ),
        late_start(
            "the run deadline of the version",
            deadline,
            TIMED,
            just_before,
            of_version,
        ),
    ]
}

/// The latest time that every client reads is in the year 2255. The statement writes no run with
/// a later time, whatever gives that time, and the transaction names the refusal. So the start of
/// a process that took the statement and one that took the transaction have one answer.
#[tokio::test]
async fn a_start_with_a_time_that_not_every_client_reads_is_refused_on_both_ways() {
    let started = started().await;
    let pool = &started.h.pool;
    let starts = late_starts(started.h.workflow_class_id);
    let mut written = Vec::new();
    for start in &starts {
        match by_statement(pool, &prepared(&start.item), StartLineage::Caller).await {
            OneStatementStart::NotWritten(NotWritten::AtTheServer) => {}
            other => written.push((start.given_by, other)),
        }
    }
    assert!(
        written.is_empty(),
        "starts that the statement did not leave to the transaction: {written:#?}"
    );
    for start in &starts {
        let refused = by_transaction(pool, &prepared(&start.item)).await;
        let as_expected = match start.late {
            LateTime::DueTime => {
                matches!(refused, Err(StartWorkflowError::DueTimeOverMaximum { .. }))
            }
            LateTime::Deadline => {
                matches!(refused, Err(StartWorkflowError::DeadlineOverMaximum { .. }))
            }
        };
        assert!(as_expected, "{}: {refused:?}", start.given_by);
    }
    started.h.teardown().await;
}

/// The bound of the statement is that time itself: a run that is due then is written, and so is
/// one whose version gives it a deadline of that time.
#[tokio::test]
async fn a_start_with_the_latest_time_that_every_client_reads_is_written() {
    let started = started().await;
    let latest = latest_readable_time();
    for (workflow, due) in [(GRAPH, latest), (TIMED, latest - VERSION_DEADLINE)] {
        let item = WorkflowStartItem {
            due: WorkflowStartDue::At(due),
            ..WorkflowStartItem::new(
                workflow,
                Some(1),
                started.h.workflow_class_id,
                b"{}".to_vec(),
            )
        };

        let answer = by_statement(&started.h.pool, &prepared(&item), StartLineage::Caller).await;

        assert!(
            matches!(answer, OneStatementStart::Started(_)),
            "{workflow}: {answer:?}"
        );
    }
    started.h.teardown().await;
}

/// A start with an id that exists is refused as the transaction refuses it, and the
/// statement names the id.
#[tokio::test]
async fn a_start_with_an_id_that_exists_is_a_conflict_of_the_run_id() {
    let started = started().await;
    let h = &started.h;
    let item = WorkflowStartItem::new(GRAPH, Some(1), h.workflow_class_id, b"{}".to_vec());
    let start = prepared(&item);
    let first = by_statement(&h.pool, &start, StartLineage::Caller).await;
    assert!(matches!(first, OneStatementStart::Started(_)), "{first:?}");

    let (caller, compare) = (StartLineage::Caller, ClassCompare::NotCompared);
    let again = start_in_one_statement(&h.pool, LOG, DRAIN, &start, caller, compare).await;

    assert!(
        matches!(
            again,
            Err(StartWorkflowError::WorkflowRunIdConflict { workflow_run_id })
                if workflow_run_id == start.workflow_run_id
        ),
        "{again:?}"
    );
    started.h.teardown().await;
}

/// The versions of the harness have the class of the harness. A start in another class
/// writes no run when the statement compares the class, and the same start writes its run
/// when the statement does not. A compared class that the version has is written.
#[tokio::test]
async fn a_compared_class_is_written_only_when_the_version_has_it() {
    let started = started().await;
    let h = &started.h;
    let caller = StartLineage::Caller;
    let start_in = |class: i16| {
        prepared(&WorkflowStartItem::new(
            GRAPH,
            Some(1),
            class,
            b"{}".to_vec(),
        ))
    };
    let compare = ClassCompare::WithTheRegistry;

    let other = start_in(started.forever_class);
    let runs_before = runs(h).await;
    let refused = start_in_one_statement(&h.pool, LOG, DRAIN, &other, caller, compare)
        .await
        .expect("the statement answers");
    assert_eq!(
        refused,
        OneStatementStart::NotWritten(NotWritten::AtTheServer)
    );
    assert_eq!(runs(h).await, runs_before, "no run is written");

    let not_compared = by_statement(&h.pool, &other, caller).await;
    assert!(
        matches!(not_compared, OneStatementStart::Started(_)),
        "{not_compared:?}"
    );

    let same = start_in(h.workflow_class_id);
    let written = start_in_one_statement(&h.pool, LOG, DRAIN, &same, caller, compare)
        .await
        .expect("the statement answers");
    assert!(
        matches!(written, OneStatementStart::Started(_)),
        "{written:?}"
    );
    started.h.teardown().await;
}

/// The answer of the statement is the answer that the stored facts of the run give: an
/// unlimited start, on the route of the wake-ups of its version.
#[tokio::test]
async fn the_answer_of_the_statement_names_the_run_its_version_and_its_route() {
    let started = started().await;
    let h = &started.h;
    let item = WorkflowStartItem::new(FUNCTION, Some(1), h.workflow_class_id, b"{}".to_vec());
    let start = prepared(&item);

    let answer = by_statement(&h.pool, &start, StartLineage::Caller).await;

    let OneStatementStart::Started(answer) = answer else {
        panic!("the statement starts it: {answer:?}");
    };
    let stored = h
        .db
        .client()
        .query_one(
            "SELECT r.workflow_version_id, wv.version, r.form, r.due_at, r.deadline, r.answer_route_id \
             FROM perennial.perennial_workflow_runs r \
             JOIN perennial.perennial_workflow_versions wv USING (workflow_version_id) WHERE r.id = $1",
            &[&start.workflow_run_id],
        )
        .await
        .expect("the run of the start");
    let form: i16 = stored.get(2);
    assert_eq!(
        answer.item,
        StartWorkflowItemOutcome::Started {
            workflow_run_id: start.workflow_run_id,
            workflow_version_id: stored.get(0),
            version: stored.get(1),
            form: WorkflowForm::from_i16(form).expect("a form"),
            due_at: stored.get(3),
            deadline: stored.get(4),
            route_id: stored.get(5),
            limit: StartLimitDisposition::Unlimited,
        }
    );
    assert_eq!(form, WorkflowForm::DurableFunction.as_i16());
    started.h.teardown().await;
}
