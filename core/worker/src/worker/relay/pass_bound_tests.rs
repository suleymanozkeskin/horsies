//! Live PostgreSQL tests of the time that one call of an outbox takes from the
//! others: a batch of many items needs as many statements as a batch of few,
//! and a call that needs more time than its transaction has, or that a full
//! server refuses at each try, waits alone. An applied call whose outbox row
//! cannot be deleted now keeps no other call waiting.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::ops::Range;

use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{
    relay_app_outbox, relay_outbox, PassLimits, RelayFailure, RelayInputs, RelayPassReport,
    RelayWalk,
};
use perennial_core_db::db::{CheckoutClass, CorePool};
use perennial_core_durable::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};
use perennial_core_model::core::config::app_databases::AppDatabaseName;
use perennial_core_model::core::declarations::{
    RunLimitBinding, RunLimitDeclaration, RunLimitScope, RunLimitWhenFull,
};
use perennial_core_model::core::defaults::RELAY_BATCH;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::outbox::call_names::{
    encode_outbox_start_batch, encode_outbox_task_send, encode_outbox_task_send_batch,
    OutboxRetention, OutboxStartItem, OutboxTaskItem,
};
use perennial_core_store::broker::outbox::{
    ensure_app_outbox_schema, outbox_start_item_of, AppOutbox, CallerCommandKind, FIXTURE_RETENTION,
};
use perennial_core_store::broker::pools::{
    session_core_pool_for_test_url, session_core_pool_for_test_url_with_timeout,
};
use perennial_core_store::history::enqueue::{
    prepare_task_send, DeclaredRunLimitBinding, PrepareSendConfig, TaskSendItem,
};
use perennial_core_store::test_support::TestDatabase;
use perennial_core_store::workflow_engine::start::{prepare_workflow_start, WorkflowStartItem};

/// A task and a workflow that run one order at a time: each item of a batch
/// has a key of the run limit of its own.
const TASK: &str = "t.of_an_order";
const WORKFLOW: &str = "wf.of_an_order";
const LIMIT: &str = "one.run.for.each.order";
const KEY_FIELD: &str = "order";

/// The items of a small and of a large batch.
const FEW: usize = 2;
const MANY: usize = 40;

/// The deadline of one transaction of a relay in the test of a slow call: long
/// enough for a normal call on a loaded host.
const SHORT_DEADLINE_SECONDS: u32 = 3;

/// A Perennial database, and a separate app database with an outbox. The test
/// runs each relay pass.
struct World {
    h: GraphTestHarness,
    app_db: TestDatabase,
    app_pool: CorePool,
    outbox: AppOutbox,
}

fn config() -> HarnessConfig {
    let limit = RunLimitDeclaration {
        name: LIMIT.to_owned(),
        initial_max_open: 1,
        place_reuse: None,
        when_full: RunLimitWhenFull::Wait,
        key_field: Some(KEY_FIELD.to_owned()),
        scope: RunLimitScope::InputField,
    };
    let binding = || RunLimitBinding {
        limit_name: LIMIT.to_owned(),
        scope: RunLimitScope::InputField,
    };
    let workflow = WorkflowSpecConfig::graph(WORKFLOW)
        .with_run_limit(binding())
        .with_step_definitions(Vec::new());
    HarnessConfig::default()
        .with_run_limit(limit)
        .with_task(TASK, Some(binding()))
        .with_workflow(workflow)
}

impl World {
    async fn new() -> Self {
        let h = GraphTestHarness::new(config()).await;
        let app_db = TestDatabase::create_empty().await;
        let app_pool = session_core_pool_for_test_url(app_db.url(), 2);
        let orders = AppDatabaseName::parse("orders").expect("a database name");
        let outbox = AppOutbox::in_public_schema_without_notice(orders);
        ensure_app_outbox_schema(&app_pool, &outbox, StatementLog::Off)
            .await
            .expect("install the outbox");
        Self {
            h,
            app_db,
            app_pool,
            outbox,
        }
    }

    /// Queues one row of `kind` in a caller's transaction of its own.
    async fn queue(&self, command_id: Uuid, kind: CallerCommandKind, payload: Vec<u8>) {
        let kind = kind.to_db_code();
        let queued = self
            .app_db
            .client()
            .execute(
                "INSERT INTO public.perennial_app_outbox (command_id, kind, payload) \
                 VALUES ($1, $2, $3)",
                &[&command_id, &kind, &payload],
            )
            .await
            .expect("queue the call");
        assert_eq!(queued, 1);
    }

    /// Queues the send of `order`; gives its command id.
    async fn queue_send(&self, order: usize) -> Uuid {
        let send = send_of(&self.h, order);
        let payload = encode_outbox_task_send(&send).expect("a payload");
        let kind = CallerCommandKind::TaskSend;
        self.queue(send.task_run_id, kind, payload).await;
        send.task_run_id
    }

    /// Queues one send batch of `orders`; gives the runs of its items. The
    /// first run is the command id.
    async fn queue_send_batch(&self, orders: Range<usize>) -> Vec<Uuid> {
        let sends: Vec<OutboxTaskItem> = orders.map(|order| send_of(&self.h, order)).collect();
        let payload = encode_outbox_task_send_batch(&sends).expect("a payload");
        let runs: Vec<Uuid> = sends.iter().map(|send| send.task_run_id).collect();
        let kind = CallerCommandKind::TaskSendBatch;
        self.queue(runs[0], kind, payload).await;
        runs
    }

    /// Queues one start batch of `orders`.
    async fn queue_start_batch(&self, orders: Range<usize>) {
        let starts: Vec<OutboxStartItem> = orders.map(|order| start_of(&self.h, order)).collect();
        let payload = encode_outbox_start_batch(&starts).expect("a payload");
        let kind = CallerCommandKind::WorkflowStartBatch;
        self.queue(starts[0].workflow_run_id, kind, payload).await;
    }

    /// The first pass of a new walk, with the connections of `perennial`.
    async fn pass(&self, perennial: &CorePool) -> RelayPassReport {
        let (app, outbox, log) = (&self.app_pool, &self.outbox, StatementLog::Off);
        relay_app_outbox(perennial, app, outbox, log, None, None, RELAY_BATCH)
            .await
            .expect("a relay pass")
    }

    /// The first pass of a new walk, with `relay_pool` in place of the relay's pool on the
    /// app database.
    async fn pass_through(&self, relay_pool: &CorePool) -> RelayPassReport {
        let (perennial, outbox, log) = (&self.h.pool, &self.outbox, StatementLog::Off);
        relay_app_outbox(perennial, relay_pool, outbox, log, None, None, RELAY_BATCH)
            .await
            .expect("a relay pass")
    }

    /// A relay pool as a worker has it: one connection. Its deadlines are short.
    fn relay_pool(&self) -> CorePool {
        session_core_pool_for_test_url_with_timeout(self.app_db.url(), 1, SHORT_DEADLINE_SECONDS)
    }

    /// The next pass of `walk`.
    async fn pass_of(&self, walk: &mut RelayWalk) -> RelayPassReport {
        let inputs = RelayInputs {
            log: StatementLog::Off,
            notice_pump: None,
            codec: None,
        };
        let limits = PassLimits {
            stop: &CancellationToken::new(),
            most_tries: RELAY_BATCH,
        };
        let source = (&self.app_pool, &self.outbox);
        relay_outbox(&self.h.pool, source, inputs, limits, walk)
            .await
            .expect("a relay pass")
    }

    /// The commands in the outbox, oldest first.
    async fn queued(&self) -> Vec<Uuid> {
        self.app_db
            .client()
            .query(
                "SELECT command_id FROM public.perennial_app_outbox ORDER BY queued_at, command_id",
                &[],
            )
            .await
            .expect("read the outbox")
            .iter()
            .map(|row| row.get(0))
            .collect()
    }

    /// How many of `runs` exist.
    async fn runs_that_exist(&self, runs: &[Uuid]) -> usize {
        let found: i64 = self
            .h
            .db
            .client()
            .query_one(
                "SELECT count(*) FROM perennial.perennial_task_runs WHERE id = ANY($1)",
                &[&runs],
            )
            .await
            .expect("count the runs")
            .get(0);
        usize::try_from(found).expect("a count")
    }

    /// Runs `body` (PL/pgSQL) before the insert of the queue entry of `run`.
    async fn before_the_entry_of(&self, run: Uuid, body: &str) {
        let sql = format!(
            "CREATE FUNCTION pass_bound_test_entry() RETURNS trigger LANGUAGE plpgsql AS $$ \
             BEGIN {body}; RETURN NEW; END $$; \
             CREATE TRIGGER pass_bound_test_entry BEFORE INSERT ON perennial.perennial_attempt_queue \
             FOR EACH ROW WHEN (NEW.task_run_id = '{run}') \
             EXECUTE FUNCTION pass_bound_test_entry();"
        );
        self.h
            .db
            .client()
            .batch_execute(&sql)
            .await
            .expect("the trigger of the test");
    }

    async fn let_the_entries_through(&self) {
        self.h
            .db
            .client()
            .batch_execute("DROP FUNCTION pass_bound_test_entry() CASCADE")
            .await
            .expect("drop the trigger of the test");
    }

    async fn teardown(self) {
        self.app_pool.close();
        self.h.teardown().await;
        self.app_db.drop().await;
    }
}

fn input_of(order: usize) -> Vec<u8> {
    format!("{{\"{KEY_FIELD}\":{order}}}").into_bytes()
}

fn limit_of(order: usize) -> DeclaredRunLimitBinding {
    DeclaredRunLimitBinding::input_field(LIMIT, KEY_FIELD, order.to_string().as_bytes())
}

/// The send of `order`, which names its queue and its retention, and no
/// priority.
fn send_of(h: &GraphTestHarness, order: usize) -> OutboxTaskItem {
    let item = TaskSendItem::new(TASK, h.task_class_id, input_of(order));
    let send = prepare_task_send(&item, &PrepareSendConfig::default()).expect("a valid send");
    OutboxTaskItem {
        task_run_id: send.task_run_id,
        task_name: send.task_name,
        queue_override: Some("default".to_owned()),
        priority: None,
        retention: FIXTURE_RETENTION,
        encoded_input: send.encoded_input,
        sent_at: send.sent_at,
        due: send.due,
        deadline: send.deadline,
        once: None,
        declared_run_limit: Some(limit_of(order)),
        trace: None,
    }
}

/// The start of `order`. Every second order names no retention, so its run
/// takes the class of its version.
fn start_of(h: &GraphTestHarness, order: usize) -> OutboxStartItem {
    let mut item = WorkflowStartItem::new(WORKFLOW, Some(1), h.workflow_class_id, input_of(order));
    item.declared_run_limit = Some(limit_of(order));
    let start = prepare_workflow_start(&item, &Default::default()).expect("a valid start");
    let retention = match order % 2 {
        0 => FIXTURE_RETENTION,
        _ => OutboxRetention::NotSet,
    };
    outbox_start_item_of(&start, retention)
}

/// The commands of `failures`, in pass order.
fn commands(failures: &[RelayFailure]) -> Vec<Uuid> {
    failures.iter().map(|failed| failed.command_id).collect()
}

// ---------------------------------------------------------------------------
// The statements of a batch
// ---------------------------------------------------------------------------

/// Relays the one queued call; gives the statements that the relay sent to the
/// Perennial database.
async fn statements_of_the_queued_call(world: &World) -> u64 {
    let pool = &world.h.pool;
    let before = pool.statements_sent();
    let pass = world.pass(pool).await;
    assert_eq!((pass.applied, pass.refused.len()), (1, 0), "{pass:?}");
    pool.statements_sent() - before
}

#[tokio::test]
async fn the_relay_of_a_send_batch_sends_as_many_statements_for_many_items_as_for_few() {
    let world = World::new().await;
    // The first batch fills the caches of the pool.
    let _runs = world.queue_send_batch(0..FEW).await;
    let _with_empty_caches = statements_of_the_queued_call(&world).await;

    let _runs = world.queue_send_batch(100..100 + FEW).await;
    let few = statements_of_the_queued_call(&world).await;
    let runs = world.queue_send_batch(200..200 + MANY).await;
    let many = statements_of_the_queued_call(&world).await;

    assert_eq!(many, few, "the statements of {MANY} and of {FEW} sends");
    assert_eq!(world.runs_that_exist(&runs).await, MANY);
    world.teardown().await;
}

#[tokio::test]
async fn the_relay_of_a_start_batch_sends_as_many_statements_for_many_items_as_for_few() {
    let world = World::new().await;
    // The first batch fills the caches of the pool.
    world.queue_start_batch(0..FEW).await;
    let _with_empty_caches = statements_of_the_queued_call(&world).await;

    world.queue_start_batch(100..100 + FEW).await;
    let few = statements_of_the_queued_call(&world).await;
    world.queue_start_batch(200..200 + MANY).await;
    let many = statements_of_the_queued_call(&world).await;

    assert_eq!(many, few, "the statements of {MANY} and of {FEW} starts");
    world.teardown().await;
}

// ---------------------------------------------------------------------------
// A call that cannot be applied now
// ---------------------------------------------------------------------------

/// The insert of one entry of the batch takes longer than a transaction of the
/// relay may take.
#[tokio::test]
async fn a_batch_that_runs_out_of_its_time_stays_queued_and_the_call_behind_it_is_applied() {
    let world = World::new().await;
    let slow_batch = world.queue_send_batch(0..FEW).await;
    let behind = world.queue_send(10).await;
    let longer_than_the_deadline = format!("PERFORM pg_sleep({SHORT_DEADLINE_SECONDS} * 20)");
    world
        .before_the_entry_of(slow_batch[1], &longer_than_the_deadline)
        .await;
    let url = world.h.db.url();
    let pool = session_core_pool_for_test_url_with_timeout(url, 2, SHORT_DEADLINE_SECONDS);

    let slow = world.pass(&pool).await;
    assert_eq!(slow.applied, 1, "the call behind the batch: {slow:?}");
    assert_eq!(commands(&slow.ran_out_of_time), [slow_batch[0]]);
    assert_eq!(world.queued().await, [slow_batch[0]]);
    assert_eq!(world.runs_that_exist(&[behind]).await, 1);
    assert_eq!(world.runs_that_exist(&slow_batch).await, 0);

    world.let_the_entries_through().await;
    let fast = world.pass(&pool).await;
    assert_eq!(fast.applied, 1, "{fast:?}");
    assert_eq!(world.runs_that_exist(&slow_batch).await, FEW);
    pool.close();
    world.teardown().await;
}

/// The apply of one call needs more memory than the server has. The relay
/// cannot tell this from a server without memory for any call.
#[tokio::test]
async fn a_failure_that_ends_the_pass_at_each_try_of_one_call_never_keeps_the_next_call_waiting() {
    let world = World::new().await;
    let refused = world.queue_send(0).await;
    let behind = world.queue_send(1).await;
    let out_of_memory = "RAISE EXCEPTION 'out of memory' USING ERRCODE = '53200'";
    world.before_the_entry_of(refused, out_of_memory).await;
    let stopped_at = |pass: &RelayPassReport| {
        let failure = pass.stopped_by_retryable_failure.as_ref();
        failure.map(|failed| failed.command_id)
    };
    let mut walk = RelayWalk::default();

    let first = world.pass_of(&mut walk).await;
    assert_eq!(stopped_at(&first), Some(refused), "{first:?}");
    assert_eq!(first.applied, 0, "{first:?}");
    assert!(
        !first.asks_for_another_pass(),
        "the server has a pause until the next wake: {first:?}"
    );
    walk.note_wake();
    let second = world.pass_of(&mut walk).await;
    assert_eq!(second.applied, 1, "the call behind it: {second:?}");
    assert_eq!(world.runs_that_exist(&[behind]).await, 1);
    assert!(
        second.asks_for_another_pass(),
        "the refused call has its turn again: {second:?}"
    );
    let third = world.pass_of(&mut walk).await;
    assert_eq!(stopped_at(&third), Some(refused), "{third:?}");

    world.let_the_entries_through().await;
    let last = world.pass(&world.h.pool).await;
    assert_eq!(last.applied, 1, "{last:?}");
    assert!(world.queued().await.is_empty());
    world.teardown().await;
}

// ---------------------------------------------------------------------------
// An applied call whose outbox row cannot be deleted now
// ---------------------------------------------------------------------------

/// What holds the delete of one outbox row.
#[derive(Clone, Copy, Debug)]
enum Holds {
    /// Another session has the lock of the row.
    RowLock,
    /// A trigger of the user sleeps in the delete. It waits for no lock.
    Trigger,
}

impl Holds {
    /// The statements of the session that holds the delete of `row`.
    fn sql(self, row: Uuid) -> String {
        match self {
            Self::RowLock => format!(
                "BEGIN; SELECT 1 FROM public.perennial_app_outbox WHERE command_id = '{row}' \
                 FOR UPDATE"
            ),
            Self::Trigger => format!(
                "CREATE FUNCTION hold_the_delete() RETURNS trigger LANGUAGE plpgsql AS \
                 $$ BEGIN PERFORM pg_sleep(600); RETURN OLD; END $$; \
                 CREATE TRIGGER hold_the_delete BEFORE DELETE ON public.perennial_app_outbox \
                 FOR EACH ROW WHEN (OLD.command_id = '{row}') \
                 EXECUTE FUNCTION hold_the_delete()"
            ),
        }
    }

    const fn end_sql(self) -> &'static str {
        match self {
            Self::RowLock => "ROLLBACK",
            Self::Trigger => "DROP FUNCTION hold_the_delete() CASCADE",
        }
    }
}

/// The relay applies and deletes the rows behind the held one in the same pass, and a call
/// that comes later in the next pass. The held row is deleted when nothing holds it, with no
/// second apply.
async fn a_held_delete_keeps_no_other_call_waiting(holds: Holds) {
    let world = World::new().await;
    let relay_pool = world.relay_pool();
    let held = world.queue_send(1).await;
    let behind = world.queue_send(2).await;
    let holder = world.app_db.connect().await;
    holder
        .batch_execute(&holds.sql(held))
        .await
        .expect("hold the delete of one row");

    let first = world.pass_through(&relay_pool).await;
    assert_eq!(commands(&first.ran_out_of_time), [held], "{first:?}");
    assert_eq!(world.queued().await, [held], "{holds:?}: {first:?}");
    let later = world.queue_send(3).await;
    let second = world.pass_through(&relay_pool).await;
    assert_eq!(world.queued().await, [held], "{holds:?}: {second:?}");
    assert_eq!(world.runs_that_exist(&[held, behind, later]).await, 3);

    holder
        .batch_execute(holds.end_sql())
        .await
        .expect("let the delete through");
    let last = world.pass_through(&relay_pool).await;
    assert_eq!(
        (last.applied, last.already_applied_cleaned),
        (0, 1),
        "{last:?}"
    );
    assert!(world.queued().await.is_empty());
    relay_pool.close();
    world.teardown().await;
}

#[tokio::test]
async fn an_applied_row_that_another_session_locks_keeps_no_other_call_waiting() {
    a_held_delete_keeps_no_other_call_waiting(Holds::RowLock).await;
}

#[tokio::test]
async fn an_applied_row_whose_delete_waits_in_a_trigger_keeps_no_other_call_waiting() {
    a_held_delete_keeps_no_other_call_waiting(Holds::Trigger).await;
}

/// Another session takes the outbox and does not commit: the relay cannot take it. When that
/// session is gone, the next pass has a connection at once and relays.
#[tokio::test]
async fn a_relay_that_waited_for_the_owner_of_its_outbox_works_in_the_next_pass() {
    let world = World::new().await;
    let relay_pool = world.relay_pool();
    let run = world.queue_send(1).await;
    let holder = world.app_db.connect().await;
    holder
        .batch_execute(
            "BEGIN; INSERT INTO public.perennial_app_outbox_owner (installation_id) \
             VALUES (gen_random_uuid())",
        )
        .await
        .expect("take the outbox and do not commit");
    let (perennial, outbox, log) = (&world.h.pool, &world.outbox, StatementLog::Off);
    let waited = relay_app_outbox(perennial, &relay_pool, outbox, log, None, None, RELAY_BATCH)
        .await
        .expect_err("the owner is not known within the deadline");
    assert!(waited.ran_out_of_time(), "{waited:?}");
    let place = relay_pool
        .checkout(CheckoutClass::Batch)
        .await
        .expect("the one connection is free while the other session holds the owner row");

    holder.batch_execute("ROLLBACK").await.expect("roll back");
    drop(place);
    let next = world.pass_through(&relay_pool).await;
    assert_eq!(next.applied, 1, "{next:?}");
    assert_eq!(world.runs_that_exist(&[run]).await, 1);
    relay_pool.close();
    world.teardown().await;
}

/// One call costs the app database two statements: the page of the outbox and the delete.
#[tokio::test]
async fn the_relay_of_one_call_sends_two_statements_to_the_app_database() {
    let world = World::new().await;
    let relay_pool = world.relay_pool();
    // The first pass takes the outbox.
    let _run = world.queue_send(1).await;
    let _taken = world.pass_through(&relay_pool).await;
    let _run = world.queue_send(2).await;
    let before = relay_pool.statements_sent();
    let pass = world.pass_through(&relay_pool).await;
    assert_eq!(pass.applied, 1, "{pass:?}");
    assert_eq!(relay_pool.statements_sent() - before, 2);
    relay_pool.close();
    world.teardown().await;
}
