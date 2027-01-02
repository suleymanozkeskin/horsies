//! Live PostgreSQL tests of the read that gives phase 1 the signals of an open
//! wait: the signals that it gives, and the rows and the index that it reads.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};
use tokio_postgres::{Client, SimpleQueryMessage};
use uuid::Uuid;

use super::{signals_of_wait, Phase1Wait};
use crate::durable::frontier::LeafNames;
use crate::durable::waits::store::tests::leaves_of;
use crate::durable::waits::EarlyLook;
use crate::durable_test_support::graph_harness::{GraphTestHarness, HarnessConfig};
use crate::durable_test_support::run_end::durable_spec;
use perennial_core_db::db::{IsolationLevel, ParameterType, Transaction, TypedStatement};
use perennial_core_db::db_test_support::errors::test_deadline;
use perennial_core_store::broker::claims::load_retention_classes_on;
use perennial_core_store::broker::core_rows::{checkout_batch, query_unnamed_in, StatementLog};
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::history::identity::uuid7::mint_workflow_id;
use perennial_core_store::test_support::partitions::covered_workflow_range;
use perennial_core_store::test_support::LogCapture;
use perennial_core_store::workflow_engine::leaf_answer::LeafAnswer;
use perennial_core_store::workflow_engine::signals::matching::{
    OpenSignalWait, OpenWaitKind, SignalMember, UnconsumedSignal,
};
use perennial_core_store::workflow_engine::signals::{
    prepare_signal, send_signal, SignalDedup, SignalMatchKey, SignalSendAnswer, SignalSendRequest,
    SignalSender,
};

/// The durable function that receives the signals, and the signals that it takes.
const RECEIVER: &str = "dur.receiver";
const APPROVAL: &str = "approval";
const ASK: &str = "ask";
const BUFFER_LIMIT: i32 = 8;
/// The index of the unconsumed signals, on the partitioned table.
const UNCONSUMED_INDEX: &str = "perennial_workflow_run_signals_buffered";
/// The signals that the run received and consumed before the read.
const CONSUMED_SIGNALS: i32 = 2_000;
/// The other runs of the leaf, each with one buffered signal. From 1,000 such
/// runs upward (PostgreSQL 18), a read of the names in one scan that orders by
/// `signal_seq` takes the primary key.
const OTHER_RUNS: i32 = 3_000;

/// A wait of the run consumed the signal.
const CONSUME: &str =
    "UPDATE perennial.perennial_workflow_run_signals SET consumed_by_step_seq = 1 \
     WHERE workflow_run_id = $1 AND signal_seq = $2";
const ARRIVE_ONE_HOUR_LATER: &str = "UPDATE perennial.perennial_workflow_run_signals \
     SET arrived_at = arrived_at + interval '1 hour' \
     WHERE workflow_run_id = $1 AND signal_seq = $2";

static TEST_CHECKOUT: TypedStatement =
    TypedStatement::new("signal_read_test_checkout", "SELECT 1", &[]);

/// What the copies of a stored signal are ([`Receiver::store_copies`]).
#[derive(Debug, Clone, Copy)]
enum Copies {
    ConsumedByTheRun,
    BufferedInOtherRuns,
}

/// A run that receives signals, and the facts that a read of them needs.
struct Receiver {
    h: GraphTestHarness,
    run: WorkflowRunLocation,
    leaves: LeafNames,
    observer: Client,
}

impl Receiver {
    /// Starts the run. Its signals leaf is never analyzed until a test does it.
    async fn new() -> Self {
        let spec = durable_spec(RECEIVER)
            .with_signal(APPROVAL, BUFFER_LIMIT)
            .with_signal(ASK, BUFFER_LIMIT);
        let h = GraphTestHarness::new(HarnessConfig::default().with_workflow(spec)).await;
        let class_id = h.workflow_class_id;
        let run = WorkflowRunLocation {
            workflow_run_id: h.start_graph(RECEIVER, 1, b"{}").await,
            retention_class_id: class_id,
        };
        let deadline = test_deadline();
        let mut conn = checkout_batch(&h.pool, &TEST_CHECKOUT, deadline)
            .await
            .expect("a pool connection");
        let classes =
            load_retention_classes_on(&mut conn, StatementLog::Off, &[class_id], deadline)
                .await
                .expect("the retention class of the run");
        let leaves = leaves_of(run.workflow_run_id, class_id, classes[&class_id]);
        let observer = h.db.connect().await;
        observer
            .batch_execute(&format!(
                "ALTER TABLE perennial.{} SET (autovacuum_enabled = false)",
                leaves.signals_leaf
            ))
            .await
            .expect("keep the leaf unanalyzed");
        Self {
            h,
            run,
            leaves,
            observer,
        }
    }

    /// The run receives one signal; gives its row.
    async fn receives(&self, name: &str, match_key: SignalMatchKey) -> UnconsumedSignal {
        let prepared = prepare_signal(
            SignalSendRequest {
                target: self.run,
                expected:
                    perennial_core_store::workflow_engine::expected_run::ExpectedWorkflowRun::named(
                        RECEIVER.to_owned(),
                    ),
                signal_name: name.to_owned(),
                payload: b"1".to_vec(),
                match_key,
                dedup: SignalDedup::ByRequestId,
                request_id: mint_workflow_id().expect("a request id"),
            },
            SignalSender::Caller,
        )
        .expect("a valid signal");
        let sent = send_signal(&self.h.pool, StatementLog::Off, None, None, &prepared)
            .await
            .expect("the signal is accepted");
        let SignalSendAnswer::Accepted { signal_seq, .. } = sent else {
            panic!("expected an accepted signal, got {sent:?}");
        };
        let row = self
            .observer
            .query_one(
                "SELECT signal_name_id, match_key_digest, arrived_at \
                 FROM perennial.perennial_workflow_run_signals \
                 WHERE workflow_run_id = $1 AND signal_seq = $2",
                &[&self.run.workflow_run_id, &signal_seq],
            )
            .await
            .expect("the signal row");
        UnconsumedSignal {
            signal_seq,
            name_id: row.get(0),
            match_key_digest: row.get(1),
            arrived_at: row.get(2),
        }
    }

    /// Runs `statement` on the row of `signal`.
    async fn change(&self, signal: &UnconsumedSignal, statement: &str) {
        let written = self
            .observer
            .execute(statement, &[&self.run.workflow_run_id, &signal.signal_seq])
            .await
            .expect("change the signal row");
        assert_eq!(written, 1);
    }

    /// Writes `count` copies of the row of `signal`, each with its own sequence.
    async fn store_copies(&self, signal: &UnconsumedSignal, copies: Copies, count: i32) {
        let (run, consumed_by, answer, buffered) = match copies {
            Copies::ConsumedByTheRun => ("sg.workflow_run_id", "1", "1", "NULL"),
            // The ids keep the time of the run's id, so the rows belong to its leaf.
            Copies::BufferedInOtherRuns => (
                "(left(sg.workflow_run_id::text, 24) || lpad(to_hex(n), 12, '0'))::uuid",
                "NULL",
                "2",
                "1",
            ),
        };
        let class_id = self.run.retention_class_id;
        let _covered = covered_workflow_range(&self.h.pool, class_id, signal.arrived_at).await;
        let written = self
            .observer
            .execute(
                &format!(
                    "INSERT INTO perennial.perennial_workflow_run_signals ( \
                         workflow_run_id, dedup_digest, request_id, payload_digest, signal_seq, \
                         arrived_at, signal_name_id, consumed_by_step_seq, retention_class_id, \
                         accept_answer, buffered_count, payload \
                     ) \
                     SELECT {run}, gen_random_uuid(), sg.request_id, sg.payload_digest, \
                            nextval('perennial.perennial_workflow_run_signal_seq'), sg.arrived_at, \
                            sg.signal_name_id, {consumed_by}::integer, sg.retention_class_id, \
                            {answer}::smallint, {buffered}::smallint, sg.payload \
                     FROM perennial.perennial_workflow_run_signals sg \
                     CROSS JOIN generate_series(1, $3::integer) AS n \
                     WHERE sg.workflow_run_id = $1 AND sg.signal_seq = $2"
                ),
                &[&self.run.workflow_run_id, &signal.signal_seq, &count],
            )
            .await
            .expect("store the copies");
        assert_eq!(i32::try_from(written), Ok(count));
    }

    /// The signals that phase 1 reads for `wait`, oldest first, and the rows of
    /// the signals leaf that the read fetched.
    async fn read(&self, log: StatementLog, wait: &OpenSignalWait) -> (Vec<UnconsumedSignal>, i64) {
        let deadline = test_deadline();
        let mut conn = checkout_batch(&self.h.pool, &TEST_CHECKOUT, deadline)
            .await
            .expect("a pool connection");
        let mut tx = conn
            .begin(IsolationLevel::ReadCommitted, deadline)
            .await
            .expect("the transaction of phase 1");
        let phase1 = Phase1Wait {
            run: self.run,
            leaves: &self.leaves,
            wake_up_generation: 1,
            db_now: Utc::now(),
            items: &[],
            settled_items: 0,
            look: &EarlyLook::default(),
        };
        let before = rows_fetched(&mut tx, &self.leaves.signals_leaf).await;
        let read = signals_of_wait(&mut tx, log, &phase1, wait, deadline)
            .await
            .expect("the signals of the wait");
        let LeafAnswer::Answered(mut signals) = read else {
            panic!("the leaf of the signals is there: {read:?}");
        };
        let after = rows_fetched(&mut tx, &self.leaves.signals_leaf).await;
        let _ended = tx.rollback(deadline).await;
        signals.sort_by_key(|signal| signal.signal_seq);
        (signals, after - before)
    }

    /// The plan of the one statement that the read for `wait` runs, for any
    /// values of its parameters.
    async fn generic_plan(&self, wait: &OpenSignalWait) -> Vec<String> {
        let capture = LogCapture::new();
        {
            let _capturing = capture.set_default();
            let _read = self.read(StatementLog::Info, wait).await;
        }
        let statements: Vec<String> = capture
            .events()
            .into_iter()
            .filter(|event| event.target == "perennial.sql")
            .map(|event| event.message)
            .collect();
        let [statement] = statements.as_slice() else {
            panic!("the read runs one statement: {statements:?}");
        };
        // The simple query protocol: the statement's parameters stay unbound.
        self.observer
            .simple_query(&format!("EXPLAIN (GENERIC_PLAN, COSTS OFF) {statement}"))
            .await
            .expect("explain the statement of the read")
            .iter()
            .filter_map(|message| {
                // `SimpleQueryMessage` is non-exhaustive: only its rows are read.
                let SimpleQueryMessage::Row(row) = message else {
                    return None;
                };
                row.get(0).map(str::to_owned)
            })
            .collect()
    }

    /// The name of the index of the signals leaf that is a part of
    /// [`UNCONSUMED_INDEX`].
    async fn unconsumed_index_of_the_leaf(&self) -> String {
        self.observer
            .query_one(
                "SELECT c.relname::text FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid \
                 WHERE i.indrelid = ('perennial.' || $1::text)::regclass \
                   AND ('perennial.' || $2::text)::regclass \
                       IN (SELECT relid FROM pg_partition_ancestors(i.indexrelid))",
                &[&self.leaves.signals_leaf, &UNCONSUMED_INDEX],
            )
            .await
            .expect("the leaf has its part of the index")
            .get(0)
    }

    /// Asserts that the read for `wait` gives `expected`, fetches at most one
    /// row for each signal member, and scans the leaf only by the index of the
    /// unconsumed signals.
    async fn assert_reads_no_consumed_signal(
        &self,
        wait: &OpenSignalWait,
        expected: &[UnconsumedSignal],
    ) {
        let (signals, fetched) = self.read(StatementLog::Off, wait).await;
        assert_eq!(signals, expected);
        let members = i64::try_from(wait.signal_members.len()).expect("a count of members");
        assert!(
            fetched <= members,
            "the read fetched {fetched} rows for {members} signal members"
        );
        let index = self.unconsumed_index_of_the_leaf().await;
        let plan = self.generic_plan(wait).await;
        let text = plan.join("\n");
        let of_the_leaf = format!(" on {} ", self.leaves.signals_leaf);
        let by_the_index = format!("Index Scan using {index}{of_the_leaf}");
        let scans: Vec<&String> = plan
            .iter()
            .filter(|line| line.contains(&of_the_leaf))
            .collect();
        assert!(
            !scans.is_empty(),
            "the plan names no scan of the leaf\n{text}"
        );
        assert!(
            scans.iter().all(|line| line.contains(&by_the_index)),
            "a scan of the leaf does not use {index}\n{text}"
        );
    }
}

/// The rows of `leaf` that the session of `tx` fetched and did not report to the
/// shared statistics yet. Earlier transactions of the session can be in the
/// count, so a test takes the difference of two counts in one transaction.
async fn rows_fetched(tx: &mut Transaction<'_>, leaf: &str) -> i64 {
    let rows = query_unnamed_in(
        tx,
        StatementLog::Off,
        "signal_read_test_rows_fetched",
        "SELECT seq_tup_read + idx_tup_fetch AS fetched FROM pg_stat_xact_user_tables \
         WHERE schemaname = 'perennial' AND relname = $1",
        &[ParameterType::Text],
        &[&leaf],
        test_deadline(),
    )
    .await
    .expect("the rows that the session fetched");
    rows[0].try_get("fetched").expect("a count of rows")
}

/// An open wait for first with one signal member for each of `signals`: it takes
/// the name and the match key of that signal.
fn wait_for(signals: &[UnconsumedSignal], due_at: Option<DateTime<Utc>>) -> OpenSignalWait {
    OpenSignalWait {
        step_seq: 1,
        kind: OpenWaitKind::WaitFirst,
        due_at,
        signal_members: signals
            .iter()
            .map(|signal| SignalMember {
                name_id: signal.name_id,
                match_key_digest: signal.match_key_digest,
            })
            .collect(),
        work_members: Vec::new(),
        change_targets: Vec::new(),
    }
}

fn key(text: &str) -> SignalMatchKey {
    SignalMatchKey::Key(text.to_owned())
}

#[tokio::test]
async fn phase_one_reads_the_oldest_signal_in_time_of_each_name_and_match_key() {
    let receiver = Receiver::new().await;
    let consumed = receiver.receives(APPROVAL, SignalMatchKey::NoKey).await;
    receiver.change(&consumed, CONSUME).await;
    let oldest = receiver.receives(APPROVAL, SignalMatchKey::NoKey).await;
    let younger = receiver.receives(APPROVAL, SignalMatchKey::NoKey).await;
    let of_east = receiver.receives(APPROVAL, key("east")).await;
    let _of_west = receiver.receives(APPROVAL, key("west")).await;
    let ask = receiver.receives(ASK, SignalMatchKey::NoKey).await;
    let members = [oldest, of_east, ask];

    let (signals, _) = receiver
        .read(StatementLog::Off, &wait_for(&members, None))
        .await;
    assert_eq!(signals, members, "the oldest one of each member");

    let until_east = wait_for(&members, Some(of_east.arrived_at));
    let (signals, _) = receiver.read(StatementLog::Off, &until_east).await;
    assert_eq!(
        signals,
        [oldest],
        "a signal that arrived at the time of the wait is late"
    );

    receiver.change(&oldest, ARRIVE_ONE_HOUR_LATER).await;
    let (signals, _) = receiver.read(StatementLog::Off, &until_east).await;
    assert_eq!(
        signals,
        [younger],
        "the clock of the server stepped back after the oldest one arrived"
    );

    let no_member = wait_for(&[], None);
    assert_eq!(
        receiver.read(StatementLog::Off, &no_member).await,
        (Vec::new(), 0),
        "a wait with no signal member reads nothing"
    );
}

/// The wait of the two tests below, and the two signals that it finds: one of
/// each name. No signal has the match key of its third member.
async fn wait_beside_two_signals(receiver: &Receiver) -> (OpenSignalWait, [UnconsumedSignal; 2]) {
    let found = [
        receiver.receives(APPROVAL, SignalMatchKey::NoKey).await,
        receiver.receives(ASK, SignalMatchKey::NoKey).await,
    ];
    let mut wait = wait_for(&found, None);
    wait.signal_members.push(SignalMember {
        name_id: found[0].name_id,
        match_key_digest: Some(Uuid::from_u128(1)),
    });
    (wait, found)
}

#[tokio::test]
async fn phase_one_reads_no_consumed_signal_of_a_leaf_that_was_never_analyzed() {
    let receiver = Receiver::new().await;
    let (wait, found) = wait_beside_two_signals(&receiver).await;
    receiver
        .store_copies(&found[0], Copies::ConsumedByTheRun, CONSUMED_SIGNALS)
        .await;
    let rows_by_statistics: f32 = receiver
        .observer
        .query_one(
            "SELECT reltuples FROM pg_class WHERE oid = ('perennial.' || $1::text)::regclass",
            &[&receiver.leaves.signals_leaf],
        )
        .await
        .expect("the statistics of the leaf")
        .get(0);
    assert!(rows_by_statistics < 0.0, "the leaf was never analyzed");
    receiver
        .assert_reads_no_consumed_signal(&wait, &found)
        .await;
}

#[tokio::test]
async fn phase_one_reads_no_consumed_signal_when_the_statistics_are_older_than_the_signals() {
    let receiver = Receiver::new().await;
    let (wait, found) = wait_beside_two_signals(&receiver).await;
    receiver
        .store_copies(&found[0], Copies::BufferedInOtherRuns, OTHER_RUNS)
        .await;
    receiver
        .observer
        .batch_execute(&format!(
            "ANALYZE perennial.{}",
            receiver.leaves.signals_leaf
        ))
        .await
        .expect("analyze the leaf before the run receives its signals");
    receiver
        .store_copies(&found[0], Copies::ConsumedByTheRun, CONSUMED_SIGNALS)
        .await;
    receiver
        .assert_reads_no_consumed_signal(&wait, &found)
        .await;
}
