//! The sequencer on PostgreSQL: dense positions, the tried lock, a failed
//! transaction, a missing counter row (the loss that the counter row seed
//! guards), the doorbell notice, and the batch.

use chrono::Utc;
use uuid::Uuid;

use super::health::read_pending;
use super::sequencer::{
    claim_whole_look, sequence_once, sequence_until_idle, summarise_pages, GroupsLeft, IdleStop,
    PageSummary, SequenceBatch, SequenceScope, SequencerAnswer, SequencerAnswerOutsideCatalog,
    SequencerError, SequencerOutcome, WholeLookClaim,
};
use super::support::{
    counter_next_position, event_of, feed_fixture, pending_groups, sequenced_groups, write_group,
};
use crate::broker::core_rows::StatementLog;
use crate::history::ddl::runtime_names::feed_leaf_name;
use crate::test_support::owed_notices::send_every_owed_notice;
use crate::test_support::queue_plans::PLANNERS;
use perennial_core_db::db::KEPT_SESSION_SETUP_SQL;
use perennial_core_model::core::defaults::FEED_WHOLE_TABLE_INTERVAL_SECS;
use perennial_core_model::events::feed_codes::FeedEventKind;

async fn write_n_groups(client: &tokio_postgres::Client, count: usize) {
    for _ in 0..count {
        write_group(
            client,
            &[event_of(
                FeedEventKind::TaskRunSent,
                Uuid::new_v4(),
                Utc::now(),
            )],
        )
        .await;
    }
}

#[test]
fn a_sequencer_batch_is_one_to_the_design_maximum() {
    assert!(SequenceBatch::new(0).is_err());
    assert!(SequenceBatch::new(1).is_ok());
    assert!(SequenceBatch::new(100_000).is_ok());
    assert!(SequenceBatch::new(100_001).is_err());
}

#[test]
fn a_batch_halves_to_one_and_doubles_to_the_design_maximum() {
    let mut batch = SequenceBatch::DESIGN;
    for _ in 0..20 {
        batch = batch.halved();
    }
    assert_eq!(Ok(batch), SequenceBatch::new(1));
    for _ in 0..20 {
        batch = batch.doubled();
    }
    assert_eq!(batch, SequenceBatch::DESIGN);
}

#[test]
fn every_answer_of_the_sequence_function_is_one_closed_outcome() {
    assert_eq!(
        SequencerAnswer::from_stored(-2, 0),
        Ok(SequencerAnswer::CounterRowMissing)
    );
    assert_eq!(
        SequencerAnswer::from_stored(-1, 0),
        Ok(SequencerAnswer::AnotherSequencerRuns)
    );
    assert_eq!(
        SequencerAnswer::from_stored(0, 0),
        Ok(SequencerAnswer::NothingPending)
    );
    assert_eq!(
        SequencerAnswer::from_stored(0, 1),
        Err(SequencerAnswerOutsideCatalog {
            answer: 0,
            groups_left: 1
        })
    );
    assert_eq!(
        SequencerAnswer::from_stored(7, 1),
        Ok(SequencerAnswer::Moved {
            groups: 7,
            left: GroupsLeft::AfterItsPlace
        })
    );
    assert_eq!(
        SequencerAnswer::from_stored(-3, 0),
        Err(SequencerAnswerOutsideCatalog {
            answer: -3,
            groups_left: 0
        })
    );
}

#[tokio::test]
async fn a_sequencer_moves_every_pending_group_with_dense_positions_and_the_next_has_nothing_to_move(
) {
    let fx = feed_fixture().await;
    let observer = crate::test_support::connect(fx.pool.url()).await;
    write_n_groups(&observer, 5).await;
    let moved = sequence_once(
        &fx.core,
        StatementLog::Off,
        SequenceBatch::DESIGN,
        SequenceScope::FromTheLastPass,
        None,
    )
    .await
    .expect("the sequencer");
    assert_eq!(
        moved,
        SequencerOutcome::Moved {
            groups: 5,
            last_position: 5,
            left: GroupsLeft::None
        },
        "the last position is the position of the fifth group"
    );
    let positions: Vec<i64> = sequenced_groups(&observer)
        .await
        .iter()
        .map(|(position, _, _)| *position)
        .collect();
    assert_eq!(positions, vec![1, 2, 3, 4, 5]);
    assert_eq!(pending_groups(&observer).await, 0);
    assert_eq!(counter_next_position(&observer).await, Some(6));
    let again = sequence_once(
        &fx.core,
        StatementLog::Off,
        SequenceBatch::DESIGN,
        SequenceScope::FromTheLastPass,
        None,
    )
    .await
    .expect("the sequencer");
    assert_eq!(again, SequencerOutcome::NothingPending);
}

#[tokio::test]
async fn a_sequencer_that_finds_the_lock_held_writes_nothing_and_the_next_one_moves_the_groups() {
    let fx = feed_fixture().await;
    let observer = crate::test_support::connect(fx.pool.url()).await;
    write_n_groups(&observer, 3).await;
    let holder = crate::test_support::connect(fx.pool.url()).await;
    holder
        .batch_execute("BEGIN; SELECT pg_advisory_xact_lock(1213354831, 0)")
        .await
        .expect("the holder takes the sequencer lock");
    let tried = sequence_once(
        &fx.core,
        StatementLog::Off,
        SequenceBatch::DESIGN,
        SequenceScope::FromTheLastPass,
        None,
    )
    .await
    .expect("the sequencer");
    assert_eq!(tried, SequencerOutcome::AnotherSequencerRuns);
    assert_eq!(pending_groups(&observer).await, 3);
    assert!(sequenced_groups(&observer).await.is_empty());
    holder.batch_execute("ROLLBACK").await.expect("release");
    let moved = sequence_once(
        &fx.core,
        StatementLog::Off,
        SequenceBatch::DESIGN,
        SequenceScope::FromTheLastPass,
        None,
    )
    .await
    .expect("the sequencer");
    assert!(
        matches!(moved, SequencerOutcome::Moved { groups: 3, .. }),
        "{moved:?}"
    );
}

#[tokio::test]
async fn with_no_counter_row_every_pending_group_stays_pending_and_the_row_makes_them_move() {
    let fx = feed_fixture().await;
    let observer = crate::test_support::connect(fx.pool.url()).await;
    observer
        .batch_execute("DELETE FROM perennial.perennial_feed_counter")
        .await
        .expect("remove the counter row");
    write_n_groups(&observer, 4).await;
    let first = sequence_once(
        &fx.core,
        StatementLog::Off,
        SequenceBatch::DESIGN,
        SequenceScope::FromTheLastPass,
        None,
    )
    .await
    .expect("the sequencer");
    assert_eq!(first, SequencerOutcome::CounterRowMissing);
    assert_eq!(pending_groups(&observer).await, 4, "no group was deleted");
    assert!(sequenced_groups(&observer).await.is_empty());
    observer
        .batch_execute(
            "INSERT INTO perennial.perennial_feed_counter (next_position, dropped_below, pending_from, open_xact_ids, whole_look_at) VALUES (1, 1, 0, '{}', '-infinity')",
        )
        .await
        .expect("seed the counter row");
    let moved = sequence_once(
        &fx.core,
        StatementLog::Off,
        SequenceBatch::DESIGN,
        SequenceScope::FromTheLastPass,
        None,
    )
    .await
    .expect("the sequencer");
    assert!(
        matches!(moved, SequencerOutcome::Moved { groups: 4, .. }),
        "{moved:?}"
    );
    assert_eq!(sequenced_groups(&observer).await.len(), 4);
}

#[tokio::test]
async fn a_failed_sequencer_transaction_leaves_every_group_pending_and_the_counter_unchanged() {
    let fx = feed_fixture().await;
    let observer = crate::test_support::connect(fx.pool.url()).await;
    write_n_groups(&observer, 3).await;
    // A leaf that refuses every insert: the sequencer statement fails inside
    // its transaction.
    let leaf = feed_leaf_name(1).expect("a leaf name");
    observer
        .batch_execute(&format!(
            "ALTER TABLE perennial.{} ADD CONSTRAINT feed_test_refuses CHECK (position < 0)",
            leaf.as_str()
        ))
        .await
        .expect("make the leaf refuse inserts");
    let failed = sequence_once(
        &fx.core,
        StatementLog::Off,
        SequenceBatch::DESIGN,
        SequenceScope::FromTheLastPass,
        None,
    )
    .await;
    assert!(
        matches!(failed, Err(SequencerError::NotCommitted(_))),
        "got {failed:?}"
    );
    let check = crate::test_support::connect(fx.pool.url()).await;
    assert_eq!(pending_groups(&check).await, 3);
    assert_eq!(counter_next_position(&check).await, Some(1));
    check
        .batch_execute(&format!(
            "ALTER TABLE perennial.{} DROP CONSTRAINT feed_test_refuses",
            leaf.as_str()
        ))
        .await
        .expect("restore the leaf");
    let moved = sequence_once(
        &fx.core,
        StatementLog::Off,
        SequenceBatch::DESIGN,
        SequenceScope::FromTheLastPass,
        None,
    )
    .await
    .expect("the sequencer");
    assert!(
        matches!(moved, SequencerOutcome::Moved { groups: 3, .. }),
        "{moved:?}"
    );
}

#[tokio::test]
async fn a_sequencer_that_moves_groups_owes_one_doorbell_notice_and_one_that_moves_none_owes_none()
{
    let fx = feed_fixture().await;
    let observer = crate::test_support::connect(fx.pool.url()).await;
    write_n_groups(&observer, 6).await;
    let before: i64 = observer
        .query_one(
            "SELECT count(*) FROM perennial.perennial_notice_outbox WHERE channel = $1",
            &[&perennial_core_model::core::defaults::FEED_DOORBELL_CHANNEL],
        )
        .await
        .expect("count")
        .get(0);
    let moved = sequence_once(
        &fx.core,
        StatementLog::Off,
        SequenceBatch::DESIGN,
        SequenceScope::FromTheLastPass,
        None,
    )
    .await
    .expect("the sequencer");
    assert!(
        matches!(moved, SequencerOutcome::Moved { groups: 6, .. }),
        "{moved:?}"
    );
    let payloads: Vec<String> = observer
        .query(
            "SELECT payload FROM perennial.perennial_notice_outbox WHERE channel = $1",
            &[&perennial_core_model::core::defaults::FEED_DOORBELL_CHANNEL],
        )
        .await
        .expect("read the outbox")
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(before, 0);
    assert_eq!(
        payloads,
        vec!["6".to_owned()],
        "one notice, the last position"
    );
    let none = sequence_once(
        &fx.core,
        StatementLog::Off,
        SequenceBatch::DESIGN,
        SequenceScope::FromTheLastPass,
        None,
    )
    .await
    .expect("the sequencer");
    assert_eq!(none, SequencerOutcome::NothingPending);
    let after: i64 = observer
        .query_one(
            "SELECT count(*) FROM perennial.perennial_notice_outbox WHERE channel = $1",
            &[&perennial_core_model::core::defaults::FEED_DOORBELL_CHANNEL],
        )
        .await
        .expect("count")
        .get(0);
    assert_eq!(after, 1, "a sequencer that moved nothing owes no notice");
    send_every_owed_notice(&fx.pool).await;
}

#[tokio::test]
async fn a_batch_takes_whole_writing_transactions_oldest_first_and_their_groups_stay_contiguous() {
    let fx = feed_fixture().await;
    let observer = crate::test_support::connect(fx.pool.url()).await;
    let mut writer = crate::test_support::connect(fx.pool.url()).await;
    for _ in 0..3 {
        let tx = writer.transaction().await.expect("begin");
        write_group(
            &tx,
            &[event_of(
                FeedEventKind::TaskRunSent,
                Uuid::new_v4(),
                Utc::now(),
            )],
        )
        .await;
        write_group(
            &tx,
            &[event_of(
                FeedEventKind::WorkflowRunEvent,
                Uuid::new_v4(),
                Utc::now(),
            )],
        )
        .await;
        tx.commit().await.expect("commit");
    }
    let batch = SequenceBatch::new(2).expect("a batch of 2");
    let first = sequence_once(
        &fx.core,
        StatementLog::Off,
        batch,
        SequenceScope::FromTheLastPass,
        None,
    )
    .await
    .expect("the sequencer");
    assert_eq!(
        first,
        SequencerOutcome::Moved {
            groups: 4,
            last_position: 4,
            left: GroupsLeft::AfterItsPlace
        },
        "2 transactions, 2 groups each"
    );
    let groups = sequenced_groups(&observer).await;
    assert_eq!(groups.len(), 4);
    assert_eq!(
        groups[0].1, groups[1].1,
        "the two groups of one transaction are adjacent"
    );
    assert_eq!(groups[2].1, groups[3].1);
    assert!(groups[0].1 < groups[2].1, "oldest transaction first");
    assert_eq!(pending_groups(&observer).await, 2);
}

#[tokio::test]
async fn sequencing_until_idle_counts_the_moved_groups_and_stops_when_nothing_is_pending() {
    let fx = feed_fixture().await;
    let observer = crate::test_support::connect(fx.pool.url()).await;
    write_n_groups(&observer, 7).await;
    let batch = SequenceBatch::new(2).expect("a batch of 2");
    let idle = sequence_until_idle(&fx.core, StatementLog::Off, batch, None)
        .await
        .expect("sequence until idle");
    assert_eq!(idle.groups_moved, 7);
    assert_eq!(idle.stopped_by, IdleStop::NothingPending);
    assert_eq!(
        idle.passes, 5,
        "four passes of up to 2, then one that finds none"
    );
}

#[tokio::test]
async fn the_install_writes_the_counter_row_so_a_group_before_any_registration_is_sequenced() {
    use crate::broker::migrations::{install_schema_on, InstallLockPlan};
    use crate::test_support::TestDatabase;
    use perennial_core_model::core::client_family::ClientFamily;

    let database = TestDatabase::create_empty().await;
    let pool = crate::broker::pools::core_pool_for_test_url(database.url());
    install_schema_on(
        &pool,
        ClientFamily::Rust,
        InstallLockPlan::fleet(),
        StatementLog::Off,
    )
    .await
    .expect("install the baseline");
    let client = database.client();
    assert_eq!(
        counter_next_position(client).await,
        Some(1),
        "the install holds the one counter row at position 1"
    );
    let dropped_below: i64 = client
        .query_one(
            "SELECT dropped_below FROM perennial.perennial_feed_counter",
            &[],
        )
        .await
        .expect("read the counter row")
        .get(0);
    assert_eq!(dropped_below, 1);
    let answer: i32 = client
        .query_one(
            "SELECT moved FROM perennial.perennial_feed_sequence(10, 1000000, false)",
            &[],
        )
        .await
        .expect("sequence an empty feed")
        .get(0);
    assert_eq!(answer, 0, "no pending group, and the row is not missing");
}

/// The writing transactions of [`write_interleaved_groups`], and the groups of each.
const TRANSACTIONS: i32 = 100;
const GROUPS_EACH: i32 = 3;
/// The transactions that one sequence of these tests takes.
const TAKEN: i32 = 60;

/// Leaves [`GROUPS_EACH`] groups of each of [`TRANSACTIONS`] transactions pending, each with
/// other bytes. The rows of one transaction are not beside each other in the table.
async fn write_interleaved_groups(client: &tokio_postgres::Client) {
    client
        .batch_execute(&format!(
            "INSERT INTO perennial.perennial_feed_pending (xact_id, seq, event_count, events) \
             SELECT 1 + g % {TRANSACTIONS}, nextval('perennial.perennial_feed_pending_seq'), 1, \
                    overlay(decode(repeat('00', 58), 'hex') PLACING int8send(g) FROM 3 FOR 8) \
             FROM generate_series(1, {TRANSACTIONS} * {GROUPS_EACH}) g"
        ))
        .await
        .expect("write the groups of many transactions");
}

/// Many moved groups whose dead rows no vacuum has removed, on pages with a summary.
const MOVED_GROUPS: i64 = 20_000;

/// The pages of `perennial_feed_pending` that the open transaction of `session` has read.
async fn pages_read(session: &tokio_postgres::Client) -> i64 {
    session
        .query_one(
            "SELECT pg_stat_get_xact_blocks_fetched('perennial.perennial_feed_pending'::regclass)",
            &[],
        )
        .await
        .expect("the pages that the transaction read")
        .get(0)
}

/// A pass and a look begin after the moved groups: the pages that hold only their dead rows
/// are not read after a summary, with no vacuum, whatever scans the session allows.
#[tokio::test]
async fn a_pass_and_a_look_skip_the_pages_of_the_moved_groups() {
    let fx = feed_fixture().await;
    let writer = crate::test_support::connect(fx.pool.url()).await;
    writer
        .batch_execute(&format!(
            "ALTER TABLE perennial.perennial_feed_pending SET (autovacuum_enabled = off); \
             UPDATE perennial.perennial_feed_counter SET pending_from = pending_from - 60000; \
             INSERT INTO perennial.perennial_feed_pending (xact_id, seq, event_count, events) \
             SELECT pending_from + g, g, 1, decode(repeat('00', 58), 'hex') \
             FROM generate_series(1, {MOVED_GROUPS}) g, perennial.perennial_feed_counter"
        ))
        .await
        .expect("write many groups");
    let moved = sequence_once(
        &fx.core,
        StatementLog::Off,
        SequenceBatch::DESIGN,
        SequenceScope::FromTheLastPass,
        None,
    )
    .await
    .expect("the sequencer");
    assert!(
        matches!(moved, SequencerOutcome::Moved { groups: 20_000, .. }),
        "{moved:?}"
    );
    let summary = summarise_pages(&fx.core, StatementLog::Off).await;
    assert_eq!(summary.expect("summarise the pages"), PageSummary::Made);
    write_n_groups(&writer, 3).await;
    let pages: i64 = writer
        .query_one(
            "SELECT pg_relation_size('perennial.perennial_feed_pending') / 8192",
            &[],
        )
        .await
        .expect("the size of the table")
        .get(0);
    assert!(pages > 200, "the dead rows stand on {pages} pages");
    // Without statistics, and with them.
    for (planner, statistics) in PLANNERS.iter().map(|planner| (planner, "SELECT 1")).chain(
        PLANNERS
            .iter()
            .map(|planner| (planner, "ANALYZE perennial.perennial_feed_pending")),
    ) {
        writer
            .batch_execute(statistics)
            .await
            .expect("set the statistics");
        let session = crate::test_support::connect(fx.pool.url()).await;
        session
            .batch_execute(&format!("{KEPT_SESSION_SETUP_SQL}; {planner}; BEGIN"))
            .await
            .expect("begin in a session of the core");
        let look = session
            .query_one(
                "SELECT groups FROM perennial.perennial_feed_waiting(100000, 60)",
                &[],
            )
            .await
            .expect("look");
        let by_the_look = pages_read(&session).await;
        let pass = session
            .query_one(
                "SELECT moved, groups_left FROM perennial.perennial_feed_sequence(100000, 1000000, false)",
                &[],
            )
            .await
            .expect("sequence");
        let by_the_pass = pages_read(&session).await - by_the_look;
        session.batch_execute("ROLLBACK").await.expect("roll back");
        assert_eq!(look.get::<_, i64>(0), 3, "{planner}");
        assert_eq!(
            (pass.get::<_, i32>(0), pass.get::<_, i16>(1)),
            (3, 0),
            "{planner}"
        );
        // A summary stands for 8 pages, and the look reads the table three times at most.
        assert!(
            by_the_look <= 40 && by_the_pass <= 60,
            "{planner}, {statistics}: the look read {by_the_look} pages and the pass {by_the_pass}, of {pages}"
        );
    }
}

/// A transaction that is open while later ones move writes groups that no pass has seen. They
/// move after its commit, although their id is below the ids that moved.
#[tokio::test]
async fn the_groups_of_a_transaction_that_commits_late_still_move() {
    let fx = feed_fixture().await;
    let observer = crate::test_support::connect(fx.pool.url()).await;
    let mut late = crate::test_support::connect(fx.pool.url()).await;
    let open = late.transaction().await.expect("begin");
    let event = event_of(FeedEventKind::TaskRunSent, Uuid::new_v4(), Utc::now());
    write_group(&open, &[event]).await;
    write_n_groups(&observer, 4).await;
    let first = sequence_until_idle(&fx.core, StatementLog::Off, SequenceBatch::DESIGN, None)
        .await
        .expect("sequence the later ones");
    assert_eq!(first.groups_moved, 4);
    open.commit().await.expect("commit late");
    let second = sequence_until_idle(&fx.core, StatementLog::Off, SequenceBatch::DESIGN, None)
        .await
        .expect("sequence the late one");
    assert_eq!(second.groups_moved, 1);
    assert_eq!(pending_groups(&observer).await, 0);
}

/// A transaction that stays open does not hold the later groups back, however many ids pass.
#[tokio::test]
async fn an_open_transaction_does_not_hold_back_groups_far_above_its_id() {
    let fx = feed_fixture().await;
    let observer = crate::test_support::connect(fx.pool.url()).await;
    let mut old = crate::test_support::connect(fx.pool.url()).await;
    let open = old.transaction().await.expect("begin");
    let event = event_of(FeedEventKind::TaskRunSent, Uuid::new_v4(), Utc::now());
    write_group(&open, &[event]).await;
    // The first window of the pass ends below the open transaction: it holds no group.
    observer
        .batch_execute(
            "UPDATE perennial.perennial_feed_counter SET pending_from = pending_from - 150000",
        )
        .await
        .expect("a place more than one window below");
    for round in 1..=2 {
        write_n_groups(&observer, 1).await;
        let moved = sequence_until_idle(&fx.core, StatementLog::Off, SequenceBatch::DESIGN, None)
            .await
            .expect("sequence beside the open transaction");
        assert_eq!(moved.groups_moved, 1, "round {round}");
    }
    let place = observer
        .query_one(
            "SELECT pending_from > $1, $1 = ANY (open_xact_ids) FROM perennial.perennial_feed_counter",
            &[&open
                .query_one("SELECT pg_current_xact_id()::text::bigint", &[])
                .await
                .expect("the open id")
                .get::<_, i64>(0)],
        )
        .await
        .expect("the place");
    assert_eq!(
        (place.get(0), place.get(1)),
        (true, true),
        "the place is above the open id"
    );
    open.commit().await.expect("commit");
    let late = sequence_until_idle(&fx.core, StatementLog::Off, SequenceBatch::DESIGN, None)
        .await
        .expect("sequence the late group");
    assert_eq!(late.groups_moved, 1);
}

/// The positions and the transactions of the feed, in the order of the positions.
async fn moved_transactions(client: &tokio_postgres::Client) -> Vec<i64> {
    let groups = sequenced_groups(client).await;
    let positions: Vec<i64> = groups.iter().map(|(position, _, _)| *position).collect();
    let dense: Vec<i64> = (1..).take(groups.len()).collect();
    assert_eq!(positions, dense, "each group has one position");
    groups.iter().map(|(_, xact_id, _)| *xact_id).collect()
}

/// A bound that cuts between two transactions that were open at the last pass: the second one
/// stays remembered, and moves with the next pass.
#[tokio::test]
async fn a_batch_that_ends_among_the_open_transactions_leaves_the_others_for_the_next_pass() {
    let fx = feed_fixture().await;
    let observer = crate::test_support::connect(fx.pool.url()).await;
    let mut first = crate::test_support::connect(fx.pool.url()).await;
    let mut second = crate::test_support::connect(fx.pool.url()).await;
    let first_open = first.transaction().await.expect("begin");
    let event = || event_of(FeedEventKind::TaskRunSent, Uuid::new_v4(), Utc::now());
    write_group(&first_open, &[event()]).await;
    let second_open = second.transaction().await.expect("begin");
    write_group(&second_open, &[event()]).await;
    write_n_groups(&observer, 1).await;
    let all = SequenceBatch::DESIGN;
    let one = SequenceBatch::new(1).expect("a batch of 1");
    let mut moved = Vec::new();
    let mut pass = async |batch| {
        let scope = SequenceScope::FromTheLastPass;
        let outcome = sequence_once(&fx.core, StatementLog::Off, batch, scope, None)
            .await
            .expect("the sequencer");
        match outcome {
            SequencerOutcome::Moved { groups, .. } => moved.push(groups),
            SequencerOutcome::NothingPending
            | SequencerOutcome::AnotherSequencerRuns
            | SequencerOutcome::CounterRowMissing => panic!("a pass moved nothing: {outcome:?}"),
        }
    };
    pass(all).await;
    first_open.commit().await.expect("commit");
    second_open.commit().await.expect("commit");
    write_n_groups(&observer, 1).await;
    for _ in 0..3 {
        pass(one).await;
    }
    assert_eq!(moved, [1, 1, 1, 1]);
    assert_eq!(pending_groups(&observer).await, 0);
    let order = moved_transactions(&observer).await;
    assert!(
        order[1] < order[2] && order[2] < order[0] && order[0] < order[3],
        "{order:?}"
    );
}

/// The number of workers does not change how often the whole table is read: of the claims at one
/// moment, one is given, and none while a sequencer runs.
#[tokio::test]
async fn one_claim_of_the_cluster_gets_the_whole_look_of_an_interval() {
    let fx = feed_fixture().await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    let claim = || claim_whole_look(&fx.core, StatementLog::Off);
    client
        .batch_execute("BEGIN; SELECT pg_advisory_xact_lock(1213354831, 0)")
        .await
        .expect("hold the lock of the sequencer");
    assert_eq!(claim().await.expect("claim"), WholeLookClaim::NotGiven);
    client.batch_execute("ROLLBACK").await.expect("release");
    let due = async || {
        let pending = read_pending(&fx.core, StatementLog::Off).await;
        pending.expect("look").whole_look_due
    };
    assert!(due().await, "no look was made yet");
    let mut given = 0;
    for _ in 0..5 {
        match claim().await.expect("claim") {
            WholeLookClaim::Given => given += 1,
            WholeLookClaim::NotGiven => {}
        }
    }
    assert_eq!((given, due().await), (1, false));
    client
        .batch_execute(&format!(
            "UPDATE perennial.perennial_feed_counter \
             SET whole_look_at = whole_look_at - interval '{FEED_WHOLE_TABLE_INTERVAL_SECS} s'"
        ))
        .await
        .expect("let the interval pass");
    assert!(due().await);
    assert_eq!(claim().await.expect("claim"), WholeLookClaim::Given);
}

/// The dump of a server with higher transaction ids holds more groups than a pass takes: each
/// pass over the whole table asks for the next one, until all have moved.
#[tokio::test]
async fn the_groups_of_a_dump_move_with_passes_over_the_whole_table_one_after_the_other() {
    let fx = feed_fixture().await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    client
        .batch_execute(
            "INSERT INTO perennial.perennial_feed_pending (xact_id, seq, event_count, events) \
             SELECT 5000000000 + g, g, 1, decode(repeat('00', 58), 'hex') FROM generate_series(1, 5) g; \
             UPDATE perennial.perennial_feed_counter SET pending_from = 5000000001",
        )
        .await
        .expect("the rows of the dump");
    let batch = SequenceBatch::new(2).expect("a batch of 2");
    let mut answers = Vec::new();
    for _ in 0..3 {
        let scope = SequenceScope::WholeTable;
        match sequence_once(&fx.core, StatementLog::Off, batch, scope, None)
            .await
            .expect("the sequencer")
        {
            SequencerOutcome::Moved { groups, left, .. } => answers.push((groups, left)),
            other @ (SequencerOutcome::NothingPending
            | SequencerOutcome::AnotherSequencerRuns
            | SequencerOutcome::CounterRowMissing) => panic!("a pass moved nothing: {other:?}"),
        }
    }
    let more = GroupsLeft::WithIdsOfAnotherServer;
    assert_eq!(answers, [(2, more), (2, more), (1, GroupsLeft::None)]);
    write_n_groups(&client, 1).await;
    let new = sequence_until_idle(&fx.core, StatementLog::Off, batch, None)
        .await
        .expect("sequence a group of this server");
    assert_eq!(new.groups_moved, 1);
}

/// The index holds the transaction id in steps of 8,192. A pass that begins or ends beside the
/// border of a step takes exactly the groups from its place on, also on pages with a summary.
#[tokio::test]
async fn a_pass_takes_the_groups_beside_a_border_of_the_index_exactly() {
    const STEP: i64 = 8_192;
    let fx = feed_fixture().await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    let beside_borders: Vec<i64> = (1..=3)
        .flat_map(|step| [step * STEP - 1, step * STEP, step * STEP + 1])
        .collect();
    for place in &beside_borders {
        client
            .batch_execute(
                "TRUNCATE perennial.perennial_feed_pending; \
                 TRUNCATE perennial.perennial_feed_events",
            )
            .await
            .expect("begin with no group");
        client
            .execute(
                "INSERT INTO perennial.perennial_feed_pending (xact_id, seq, event_count, events) \
                 SELECT id, id, 1, decode(repeat('00', 58), 'hex') FROM unnest($1::bigint[]) id",
                &[&beside_borders],
            )
            .await
            .expect("write the groups");
        client
            .execute(
                "SELECT brin_summarize_new_values('perennial.perennial_feed_pending_pages')",
                &[],
            )
            .await
            .expect("summarise the pages");
        // The first group was open at the last pass.
        let open = vec![beside_borders[0]];
        client
            .execute(
                "UPDATE perennial.perennial_feed_counter \
                 SET next_position = 1, pending_from = $1, open_xact_ids = $2",
                &[place, &open],
            )
            .await
            .expect("set the place");
        let _moved = client
            .query_one(
                "SELECT moved FROM perennial.perennial_feed_sequence(100000, 1000000, false)",
                &[],
            )
            .await
            .expect("sequence");
        let expected: Vec<i64> = beside_borders
            .iter()
            .copied()
            .filter(|id| id >= place || open.contains(id))
            .collect();
        assert_eq!(
            moved_transactions(&client).await,
            expected,
            "from the place {place}"
        );
    }
}

/// A vacuum holds this lock on its table. The summary gives up at once and does not wait: a
/// session that waits for an autovacuum makes PostgreSQL cancel it.
#[tokio::test]
async fn a_summary_gives_up_while_a_vacuum_holds_its_lock_and_is_made_after_it() {
    let fx = feed_fixture().await;
    let vacuum = crate::test_support::connect(fx.pool.url()).await;
    vacuum
        .batch_execute(
            "BEGIN; LOCK TABLE perennial.perennial_feed_pending IN SHARE UPDATE EXCLUSIVE MODE",
        )
        .await
        .expect("take the lock of a vacuum");
    // The lock is never released while the call runs, so an answer proves that it did not wait.
    let beside = summarise_pages(&fx.core, StatementLog::Off).await;
    assert_eq!(beside.expect("an answer"), PageSummary::LockHeld);
    vacuum.batch_execute("ROLLBACK").await.expect("end it");
    let after = summarise_pages(&fx.core, StatementLog::Off).await;
    assert_eq!(after.expect("an answer"), PageSummary::Made);
}

/// The summary has the rights of its caller, and only the owner of the index has the right for it.
/// The workers connect as that owner. A change of the function that gives it to others fails here.
#[tokio::test]
async fn a_role_that_does_not_own_the_schema_cannot_summarise_its_pages() {
    let fx = feed_fixture().await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    // A role belongs to the whole server: each one has a name of its own, and goes with the
    // rollback.
    let role = format!("feed_outsider_{}", Uuid::new_v4().simple());
    let may_enter = format!("GRANT USAGE ON SCHEMA perennial TO {role}");
    let may_read = format!("{may_enter}; GRANT SELECT ON ALL TABLES IN SCHEMA perennial TO {role}");
    let may_write = format!("{may_enter}; GRANT ALL ON ALL TABLES IN SCHEMA perennial TO {role}");
    for grants in [String::new(), may_read, may_write] {
        client
            .batch_execute(&format!(
                "BEGIN; CREATE ROLE {role}; {grants}; SET LOCAL ROLE {role}"
            ))
            .await
            .expect("take the role");
        let refused = client
            .query_one("SELECT perennial.perennial_feed_summarise_pages()", &[])
            .await
            .expect_err("only the owner may summarise");
        assert_eq!(
            refused.code().map(tokio_postgres::error::SqlState::code),
            Some("42501"),
            "{grants}: {refused:?}"
        );
        client.batch_execute("ROLLBACK").await.expect("end it");
    }
}

/// The bytes end a pass between two transactions, and one transaction moves with any bound.
#[tokio::test]
async fn a_pass_ends_after_the_transaction_that_reaches_its_bytes() {
    let fx = feed_fixture().await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    write_n_groups(&client, 4).await;
    let bytes: i64 = client
        .query_one(
            "SELECT sum(octet_length(events)) FROM perennial.perennial_feed_pending",
            &[],
        )
        .await
        .expect("the bytes of four groups")
        .get(0);
    let mut answers = Vec::new();
    for bound in [bytes / 4 + 1, 1, bytes] {
        let row = client
            .query_one(
                "SELECT moved, groups_left FROM perennial.perennial_feed_sequence(100, $1, false)",
                &[&bound],
            )
            .await
            .expect("sequence");
        answers.push((row.get::<_, i32>(0), row.get::<_, i16>(1)));
    }
    assert_eq!(answers, [(2, 1), (1, 1), (1, 0)]);
}

/// A database that was restored on a server with lower transaction ids: a new group stands
/// below the place of the last pass. The pass over the whole table moves it, and the passes
/// after that see new groups again.
#[tokio::test]
async fn a_group_below_the_place_of_the_last_pass_moves_with_the_pass_over_the_whole_table() {
    let fx = feed_fixture().await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    client
        .batch_execute(
            "UPDATE perennial.perennial_feed_counter SET pending_from = pending_from + 5000000000",
        )
        .await
        .expect("the place of another server");
    write_n_groups(&client, 2).await;
    let pass = |scope| {
        sequence_once(
            &fx.core,
            StatementLog::Off,
            SequenceBatch::DESIGN,
            scope,
            None,
        )
    };
    let whole = pass(SequenceScope::WholeTable)
        .await
        .expect("the whole table");
    assert!(
        matches!(whole, SequencerOutcome::Moved { groups: 2, .. }),
        "{whole:?}"
    );
    write_n_groups(&client, 1).await;
    let next = pass(SequenceScope::FromTheLastPass)
        .await
        .expect("the next pass");
    assert!(
        matches!(next, SequencerOutcome::Moved { groups: 1, .. }),
        "{next:?}"
    );
}

/// Two sequences move the groups in the order of the transactions and, in one transaction, in
/// the order of its writes, whatever the order of the rows in the table. The first one takes
/// the groups of the oldest transactions, and all groups of each.
#[tokio::test]
async fn the_groups_get_their_positions_by_transaction_and_place_across_two_batches() {
    let fx = feed_fixture().await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    write_interleaved_groups(&client).await;
    let expected: Vec<(i64, Vec<u8>)> = client
        .query(
            "SELECT xact_id, events FROM perennial.perennial_feed_pending ORDER BY xact_id, seq",
            &[],
        )
        .await
        .expect("read the pending groups")
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();

    let mut moved = Vec::new();
    for _batch in 0..2 {
        let row = client
            .query_one(
                "SELECT moved FROM perennial.perennial_feed_sequence($1, 1000000, true)",
                &[&TAKEN],
            )
            .await
            .expect("sequence");
        moved.push(row.get::<_, i32>(0));
    }

    let left = TRANSACTIONS - TAKEN;
    assert_eq!(moved, [TAKEN * GROUPS_EACH, left * GROUPS_EACH]);
    let sequenced = client
        .query(
            "SELECT position, xact_id, events FROM perennial.perennial_feed_events ORDER BY position",
            &[],
        )
        .await
        .expect("read the sequenced groups");
    let positions: Vec<i64> = sequenced.iter().map(|row| row.get(0)).collect();
    let groups: Vec<(i64, Vec<u8>)> = sequenced
        .iter()
        .map(|row| (row.get(1), row.get(2)))
        .collect();
    let count = i64::from(TRANSACTIONS * GROUPS_EACH);
    assert_eq!(positions, (1..=count).collect::<Vec<i64>>());
    assert_eq!(groups, expected);
    assert_eq!(pending_groups(&client).await, 0);
}
