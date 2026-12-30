//! Live PostgreSQL tests of a group of task sends: a group costs what one send
//! costs, no command is lost or applied twice where a relay stops, and each command
//! has the answer that it has alone.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use uuid::Uuid;

use super::pass_bound_tests::{commands, send_of, World};
use super::{
    apply_outbox_row_to_perennial, fetch_app_outbox_page, relay_app_outbox, OutboxApplyOutcome,
    PassPosition, RelayLockMeeting, RelayPassReport,
};
use perennial_core_model::core::defaults::{LOCK_NS_APP_OUTBOX_RELAY, RELAY_BATCH};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::outbox::call_names::{encode_outbox_task_send, OutboxOnce};
use perennial_core_store::broker::outbox::CallerCommandKind;

/// The sends of a full page.
const PAGE: usize = RELAY_BATCH;
/// The sends of a small group.
const SMALL: usize = 5;

/// A `once` key of the test.
fn key(number: u128) -> OutboxOnce {
    OutboxOnce {
        key_digest: Some(Uuid::from_u128(0xabc0_0000 + number)),
        encoded_text: b"\x00a key of the test".to_vec(),
        keep_micros: Some(600_000_000),
    }
}

impl World {
    /// Queues the sends of `orders`, each in a caller's transaction of its own.
    async fn queue_sends(&self, orders: std::ops::Range<usize>) -> Vec<Uuid> {
        let mut runs = Vec::with_capacity(orders.len());
        for order in orders {
            runs.push(self.queue_send(order).await);
        }
        runs
    }

    /// Queues the send of `order` with the `once` key `number`.
    async fn queue_keyed_send(&self, order: usize, number: u128) -> Uuid {
        let mut send = send_of(&self.h, order);
        send.once = Some(key(number));
        let payload = encode_outbox_task_send(&send).expect("a payload");
        self.queue(send.task_run_id, CallerCommandKind::TaskSend, payload)
            .await;
        send.task_run_id
    }

    /// Queues a send of a task that is not registered.
    async fn queue_refused_send(&self, order: usize) -> Uuid {
        let mut send = send_of(&self.h, order);
        send.task_name = "t.not_registered".to_owned();
        let payload = encode_outbox_task_send(&send).expect("a payload");
        self.queue(send.task_run_id, CallerCommandKind::TaskSend, payload)
            .await;
        send.task_run_id
    }

    async fn group_pass(&self) -> RelayPassReport {
        self.pass(&self.h.pool).await
    }

    /// Passes that try one command each, until the outbox is empty: no groups.
    async fn relay_one_by_one(&self) {
        for _ in 0..PAGE {
            let (app, outbox) = (&self.app_pool, &self.outbox);
            let log = StatementLog::Off;
            let pass = relay_app_outbox(&self.h.pool, app, outbox, log, None, None, 1)
                .await
                .expect("a relay pass");
            assert_eq!(pass.total_processed(), 1, "{pass:?}");
            if self.queued().await.is_empty() {
                return;
            }
        }
        panic!("the outbox holds more commands than a page");
    }

    /// Each applied command with its answer, by its id.
    async fn answers(&self) -> Vec<(Uuid, i16, Vec<u8>)> {
        self.h
            .db
            .client()
            .query(
                "SELECT command_id, answer, answer_detail \
                 FROM perennial.perennial_caller_commands WHERE state = 2 ORDER BY command_id",
                &[],
            )
            .await
            .expect("read the answers")
            .iter()
            .map(|row| (row.get(0), row.get(1), row.get(2)))
            .collect()
    }

    /// The transactions that applied the commands `ids`.
    async fn apply_transactions(&self, ids: &[Uuid]) -> i64 {
        self.h
            .db
            .client()
            .query_one(
                "SELECT count(DISTINCT xmin::text) FROM perennial.perennial_caller_commands \
                 WHERE command_id = ANY($1) AND state = 2",
                &[&ids],
            )
            .await
            .expect("count the transactions")
            .get(0)
    }

    async fn run_on_perennial(&self, sql: &str) {
        let client = self.h.db.client();
        client
            .batch_execute(sql)
            .await
            .expect("the SQL of the test");
    }

    async fn run_on_app(&self, sql: &str) {
        let client = self.app_db.client();
        client
            .batch_execute(sql)
            .await
            .expect("the SQL of the test");
    }
}

// ---------------------------------------------------------------------------
// The cost
// ---------------------------------------------------------------------------

/// The statements of one pass on the Perennial database and on the app database.
async fn statements_of_a_pass(world: &World, sends: usize) -> (u64, u64) {
    let (perennial, app) = (&world.h.pool, &world.app_pool);
    let before = (perennial.statements_sent(), app.statements_sent());
    let pass = world.group_pass().await;
    assert_eq!((pass.applied, pass.refused.len()), (sends, 0), "{pass:?}");
    (
        perennial.statements_sent() - before.0,
        app.statements_sent() - before.1,
    )
}

#[tokio::test]
async fn the_relay_of_a_page_of_sends_sends_as_many_statements_as_for_two_sends() {
    let world = World::new().await;
    // The first pass fills the caches of the pools.
    let _runs = world.queue_sends(0..2).await;
    let _with_empty_caches = statements_of_a_pass(&world, 2).await;

    let _runs = world.queue_sends(10..12).await;
    let two = statements_of_a_pass(&world, 2).await;
    let runs = world.queue_sends(100..100 + PAGE).await;
    let page = statements_of_a_pass(&world, PAGE).await;

    assert_eq!(page, two, "the statements of {PAGE} and of 2 sends");
    assert_eq!(world.apply_transactions(&runs).await, 1);
    assert_eq!(world.runs_that_exist(&runs).await, PAGE);
    assert!(world.queued().await.is_empty());
    world.teardown().await;
}

// ---------------------------------------------------------------------------
// No command lost, none applied twice
// ---------------------------------------------------------------------------

/// The connection is lost in the commit, before the server commits.
#[tokio::test]
async fn a_group_whose_commit_is_lost_is_applied_once_by_the_next_try() {
    let world = World::new().await;
    let runs = world.queue_sends(0..SMALL).await;
    // The first commit that wrote a queue entry ends its connection; a sequence
    // keeps its value when the transaction does not commit.
    world
        .run_on_perennial(
            "CREATE SEQUENCE group_test_commits; \
             CREATE FUNCTION group_test_lose() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
                 IF nextval('group_test_commits') = 1 THEN \
                     PERFORM pg_terminate_backend(pg_backend_pid()); \
                 END IF; RETURN NULL; END $$; \
             CREATE CONSTRAINT TRIGGER group_test_lose \
             AFTER INSERT ON perennial.perennial_attempt_queue \
             DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION group_test_lose()",
        )
        .await;

    let first = world.group_pass().await;
    let second = world.group_pass().await;
    let applied = first.applied + second.applied;
    assert_eq!(applied, SMALL, "{first:?}, {second:?}");
    let fired = world.h.db.client();
    let fired = fired
        .query_one("SELECT last_value FROM group_test_commits", &[])
        .await
        .expect("read the sequence");
    assert!(fired.get::<_, i64>(0) > 1, "the fault fired");
    assert_eq!(world.runs_that_exist(&runs).await, SMALL);
    assert!(world.queued().await.is_empty());
    world.teardown().await;
}

/// The group is committed and its outbox rows cannot be deleted, as when the relay
/// stops between the two.
#[tokio::test]
async fn a_committed_group_whose_rows_were_not_deleted_is_not_applied_again() {
    let world = World::new().await;
    let runs = world.queue_sends(0..SMALL).await;
    world
        .run_on_app(
            "CREATE FUNCTION group_test_keep() RETURNS trigger LANGUAGE plpgsql AS $$ \
             BEGIN RAISE EXCEPTION 'the rows stay'; END $$; \
             CREATE TRIGGER group_test_keep BEFORE DELETE ON public.perennial_app_outbox \
             FOR EACH ROW EXECUTE FUNCTION group_test_keep()",
        )
        .await;

    let kept = world.group_pass().await;
    assert_eq!(commands(&kept.failed), runs, "each delete failed: {kept:?}");
    assert_eq!(world.queued().await, runs);
    assert_eq!(world.runs_that_exist(&runs).await, SMALL);
    let answers = world.answers().await;

    world
        .run_on_app("DROP FUNCTION group_test_keep() CASCADE")
        .await;
    let cleaned = world.group_pass().await;
    assert_eq!(
        (cleaned.applied, cleaned.already_applied_cleaned),
        (0, SMALL),
        "{cleaned:?}"
    );
    assert_eq!(world.answers().await, answers);
    assert!(world.queued().await.is_empty());
    world.teardown().await;
}

/// Another relay applied the first commands of the page and stopped.
#[tokio::test]
async fn a_group_with_commands_that_are_applied_already_applies_only_the_others() {
    let world = World::new().await;
    let runs = world.queue_sends(0..SMALL).await;
    let (app, log) = (&world.app_pool, StatementLog::Off);
    let page = fetch_app_outbox_page(app, &world.outbox, log, PassPosition::Start, PAGE)
        .await
        .expect("a page")
        .into_rows();
    for row in &page[..2] {
        let source = (app, &world.outbox);
        let applied = apply_outbox_row_to_perennial(&world.h.pool, source, log, None, None, row)
            .await
            .expect("the apply of one row");
        assert_eq!(applied, OutboxApplyOutcome::Applied);
    }

    let pass = world.group_pass().await;
    assert_eq!(
        (pass.applied, pass.already_applied_cleaned),
        (SMALL - 2, 2),
        "{pass:?}"
    );
    assert_eq!(world.runs_that_exist(&runs).await, SMALL);
    assert!(world.queued().await.is_empty());
    world.teardown().await;
}

#[tokio::test]
async fn a_group_leaves_its_commands_to_the_relay_that_holds_the_relay_lock() {
    let world = World::new().await;
    let runs = world.queue_sends(0..SMALL).await;
    let name = world.outbox.database().as_str();
    let hold = format!(
        "BEGIN; SELECT pg_advisory_xact_lock({LOCK_NS_APP_OUTBOX_RELAY}, hashtext('{name}'))"
    );
    world.run_on_perennial(&hold).await;

    let met = world.group_pass().await;
    assert_eq!(met.total_processed(), 0, "{met:?}");
    assert_eq!(
        met.relay_lock,
        RelayLockMeeting::HeldByAnotherRelay {
            command_id: runs[0]
        }
    );
    world.run_on_perennial("ROLLBACK").await;
    let free = world.group_pass().await;
    assert_eq!(free.applied, SMALL, "{free:?}");
    world.teardown().await;
}

// ---------------------------------------------------------------------------
// Each command has its own answer
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_refused_command_is_refused_alone_wherever_it_stands_in_its_group() {
    let world = World::new().await;
    for (round, refused_at) in [0, SMALL / 2, SMALL - 1].into_iter().enumerate() {
        let mut accepted = Vec::new();
        let mut refused = Uuid::nil();
        for place in 0..SMALL {
            let order = round * 100 + place;
            if place == refused_at {
                refused = world.queue_refused_send(order).await;
            } else {
                accepted.push(world.queue_send(order).await);
            }
        }
        let pass = world.group_pass().await;
        assert_eq!(
            (pass.applied, pass.refused.len()),
            (SMALL - 1, 1),
            "refused at {refused_at}: {pass:?}"
        );
        assert_eq!(world.runs_that_exist(&accepted).await, SMALL - 1);
        assert_eq!(world.runs_that_exist(&[refused]).await, 0);
        assert!(world.queued().await.is_empty());
    }
    world.teardown().await;
}

#[tokio::test]
async fn a_key_that_comes_twice_in_a_page_makes_one_run_and_one_replay() {
    let world = World::new().await;
    let first = world.queue_keyed_send(1, 7).await;
    let between = world.queue_send(2).await;
    let again = world.queue_keyed_send(1, 7).await;
    let behind = world.queue_send(3).await;

    let pass = world.group_pass().await;
    assert_eq!((pass.applied, pass.replayed), (3, 1), "{pass:?}");
    assert_eq!(world.runs_that_exist(&[first, between, behind]).await, 3);
    assert_eq!(world.runs_that_exist(&[again]).await, 0);
    world.teardown().await;
}

/// The relay applies the commands before and behind a call of another kind in their
/// order: two groups, and the start between them.
#[tokio::test]
async fn a_start_between_sends_is_applied_between_their_groups() {
    let world = World::new().await;
    let before = world.queue_sends(0..2).await;
    world.queue_start_batch(10..12).await;
    let behind = world.queue_sends(20..22).await;
    let page = world.queued().await;

    let pass = world.group_pass().await;
    assert_eq!(pass.applied, 5, "{pass:?}");
    let in_apply_order: Vec<Uuid> = world
        .h
        .db
        .client()
        .query(
            "SELECT command_id FROM perennial.perennial_caller_commands \
             ORDER BY xmin::text::bigint, command_id",
            &[],
        )
        .await
        .expect("read the commands")
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(in_apply_order, page);
    assert_eq!(world.apply_transactions(&before).await, 1);
    assert_eq!(world.apply_transactions(&behind).await, 1);
    world.teardown().await;
}

/// Another session holds a lock that the entry of one command needs.
#[tokio::test]
async fn a_held_lock_holds_up_its_command_and_not_its_group() {
    let world = World::new().await;
    let runs = world.queue_sends(0..SMALL).await;
    let locked = runs[2];
    world
        .before_the_entry_of(locked, "PERFORM pg_advisory_xact_lock(3112)")
        .await;
    world
        .run_on_perennial("BEGIN; SELECT pg_advisory_xact_lock(3112)")
        .await;

    let held_up = world.group_pass().await;
    assert_eq!(held_up.applied, SMALL - 1, "{held_up:?}");
    assert_eq!(commands(&held_up.ran_out_of_time), [locked]);
    assert_eq!(world.queued().await, [locked]);

    world.run_on_perennial("ROLLBACK").await;
    let last = world.group_pass().await;
    assert_eq!(last.applied, 1, "{last:?}");
    assert_eq!(world.runs_that_exist(&runs).await, SMALL);
    world.teardown().await;
}

/// The next number of a sequence that is the same at each run (xorshift).
fn next_number(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state
}

/// Queues a page of sends of mixed forms: plain, with a key that comes again with
/// the same or another input, refused, and batches.
async fn queue_a_mixed_page(world: &World, seed: u64) {
    let mut state = seed;
    for place in 0..PAGE / 2 {
        let order = place % 7;
        match next_number(&mut state) % 5 {
            0 | 1 => {
                let _run = world.queue_send(order).await;
            }
            2 => {
                let number = u128::from(next_number(&mut state) % 4);
                let _run = world.queue_keyed_send(order, number).await;
            }
            3 => {
                let _run = world.queue_refused_send(order).await;
            }
            _ => {
                let _runs = world.queue_send_batch(order..order + 3).await;
            }
        }
    }
}

/// Copies the outbox of `from` to `to`.
async fn copy_the_outbox(from: &World, to: &World) {
    let rows = from
        .app_db
        .client()
        .query(
            "SELECT command_id, queued_at, kind, payload FROM public.perennial_app_outbox",
            &[],
        )
        .await
        .expect("read the outbox");
    for row in rows {
        let (id, queued_at): (Uuid, chrono::DateTime<chrono::Utc>) = (row.get(0), row.get(1));
        let (kind, payload): (i16, Vec<u8>) = (row.get(2), row.get(3));
        let copied = to
            .app_db
            .client()
            .execute(
                "INSERT INTO public.perennial_app_outbox (command_id, queued_at, kind, payload) \
                 VALUES ($1, $2, $3, $4)",
                &[&id, &queued_at, &kind, &payload],
            )
            .await
            .expect("copy a row");
        assert_eq!(copied, 1);
    }
}

#[tokio::test]
async fn a_mixed_page_has_the_same_answers_in_groups_as_one_by_one() {
    let (grouped, alone) = (World::new().await, World::new().await);
    for seed in [3_112, 77, 20_261_230] {
        queue_a_mixed_page(&grouped, seed).await;
        copy_the_outbox(&grouped, &alone).await;
        let pass = grouped.group_pass().await;
        assert_eq!(pass.total_processed(), PAGE / 2, "seed {seed}: {pass:?}");
        alone.relay_one_by_one().await;
        assert_eq!(
            grouped.answers().await,
            alone.answers().await,
            "seed {seed}"
        );
    }
    grouped.teardown().await;
    alone.teardown().await;
}
