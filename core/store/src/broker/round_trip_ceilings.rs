//! The signed round trip ceilings of the hot and read paths.
//!
//! A round trip is one statement sent to the server and its answer: `BEGIN`,
//! `COMMIT`, `SAVEPOINT` and `RELEASE` count. Two statements that go to the
//! server together, each with its own answer, are one round trip: a send of
//! one item and the statement that rings its doorbell. At 33 ms per round trip the
//! count is the latency of a path on a remote database, which a local
//! benchmark cannot see. Each constant below is the most round trips that one
//! call of its path may take on a warm pool, with the reason for the number.
//! A ceiling moves only with an owner-recorded reason. The tests in
//! `tests.rs` count the statements of one call of each path and fail above
//! its ceiling.
#![cfg_attr(
    not(test),
    allow(
        clippy::unwrap_used,
        clippy::wildcard_enum_match_arm,
        clippy::large_futures,
        clippy::large_stack_frames,
        unused_macros,
        reason = "test helpers, open to the tests of another crate"
    )
)]

#[cfg(test)]
mod tests;

/// A count of round trips.
pub type RoundTrips = u64;

// Each ceiling is the count that the path takes with a warm pool (the
// retention classes of the pool are cached, the statements of the connection
// are prepared). A count that rises above its ceiling is a defect of the
// change, or a ceiling that moves with an owner-recorded reason.

/// A send on the own pool with no run limit and no key conflict, of 1 or of 1,000
/// items: one statement in autocommit. For one item a second statement goes to the
/// server in the same round trip ([`SEND_OF_ONE_ITEM_STATEMENTS`]). 0.8.2 needs 1 for
/// one item too.
pub const SEND_ONE_UNKEYED: RoundTrips = 1;

/// The statements of a send of one item on a pool that keeps its sessions, in the order
/// of the server: the send, and the statement that rings the doorbell of its route after
/// the commit of the send. Both run in autocommit, so each is a transaction of its own:
/// the first writes the send, and the second writes nothing. No drain of owed notices
/// follows. Through a transaction pooler the send is the first statement alone, and it
/// owes its notice.
///
/// The first send of one item on a connection sends the two one after the other: it reads
/// the answer of the send before it prepares the second statement, so that prepare can
/// delay no answer. The pool counts two round trips for that send, and the prepare is one
/// more exchange with the server, as at the first run of every statement on a connection.
/// The connection then holds the prepared form, and each later send goes in one round
/// trip.
pub const SEND_OF_ONE_ITEM_STATEMENTS: [&str; 2] =
    ["enqueue_send_one_item", "enqueue_ring_doorbell_of_one_run"];

/// A send of one keyed item whose key is new: one statement of its own
/// ([`SEND_ONE_KEYED_ITEM_STATEMENT`]) in the place of the first one. 0.8.2 needs 1.
pub const SEND_ONE_KEYED: RoundTrips = 1;

/// The statement of a send of one item with no key, by its name.
pub const SEND_ONE_ITEM_STATEMENT: &str = SEND_OF_ONE_ITEM_STATEMENTS[0];

/// The statement of a send of one item with a key, by its name.
pub const SEND_ONE_KEYED_ITEM_STATEMENT: &str = "enqueue_send_one_keyed_item";

/// The statement of a send of one item with no key whose route is not known to have its
/// priority, by its name: the call names the priority or the queue. It looks for the row of the
/// route and the priority, which the statement of the usual send ([`SEND_ONE_ITEM_STATEMENT`])
/// does not.
pub const SEND_ONE_ITEM_WITH_ITS_PRIORITY_STATEMENT: &str =
    "enqueue_send_one_item_with_its_priority";

/// The nodes in the plan of the send of one item with no key and the priority of its queue, on
/// PostgreSQL 18. The server starts and ends each node at each send, also one that finds no row,
/// so a new node needs a promise.
pub const SEND_ONE_ITEM_PLAN_NODES: usize = 17;

/// The statement that rings the doorbell of the route of a send of one item, by its name.
/// On a pool that keeps its sessions it goes to the server with each statement of a send
/// of one item, also with one that writes nothing.
pub const RING_DOORBELL_STATEMENT: &str = SEND_OF_ONE_ITEM_STATEMENTS[1];

/// The read of the defaults of a task from the registry, by the name of its statement.
pub(crate) const TASK_DEFAULTS_READ: &str = "wire_task_send_defaults";

/// The statements of a send of one item by a client whose pool remembers the options,
/// each with its count: the two statements of the send ([`SEND_OF_ONE_ITEM_STATEMENTS`]),
/// and nothing else.
pub const SEND_OF_A_WARM_CLIENT: [(&str, RoundTrips); 2] =
    [(SEND_ONE_ITEM_STATEMENT, 1), (RING_DOORBELL_STATEMENT, 1)];

/// As [`SEND_OF_A_WARM_CLIENT`], for a send that names another priority than the one of its
/// queue, when an earlier send gave the route that priority.
pub const SEND_WITH_ITS_PRIORITY: [(&str, RoundTrips); 2] = [
    (SEND_ONE_ITEM_WITH_ITS_PRIORITY_STATEMENT, 1),
    (RING_DOORBELL_STATEMENT, 1),
];

/// The statements of the first send of one item by a new client process, each with its count:
/// the read of the options of the task, and then those of each later send
/// ([`SEND_OF_A_WARM_CLIENT`]).
///
/// That read also says what kind of retention class the task has, so the pool knows whether the
/// class has id ranges. And the registration gave the route of the task the priority of its
/// queue. Without either of them the transaction would write this send: 13 statements in all.
pub const FIRST_SEND_OF_A_CLIENT: [(&str, RoundTrips); 3] = [
    (TASK_DEFAULTS_READ, 1),
    (SEND_ONE_ITEM_STATEMENT, 1),
    (RING_DOORBELL_STATEMENT, 1),
];

/// The statement that sends one item by the function of the schema, by its name
/// (`send_in_one_statement::by_function`).
pub const SEND_ONE_ITEM_BY_FUNCTION_STATEMENT: &str = "enqueue_send_one_item_by_function";

/// The statements of a send of one item, with no key and no run limit, in a transaction of
/// the caller, on the connection of the caller. A client whose pool remembers the options sends
/// none on its own pool. The statements of the send transaction took 8 there, and 4 on the pool.
pub const SEND_IN_A_CALLER_TRANSACTION: [&str; 1] = [SEND_ONE_ITEM_BY_FUNCTION_STATEMENT];

/// The statements of a send of one item, with no key and no run limit, by a queued attempt,
/// each with its count: the read of the options, because an attempt makes one try and cannot
/// build its call again, and the function, whose commit holds the claim of the attempt. The
/// transaction took 13 with that read.
pub const SEND_OF_AN_ATTEMPT: [(&str, RoundTrips); 2] = [
    (TASK_DEFAULTS_READ, 1),
    (SEND_ONE_ITEM_BY_FUNCTION_STATEMENT, 1),
];

/// The statements of the first send of a client after a deploy changed the registry that
/// its pool remembers, each with its count. The two statements of the send go twice: the
/// first send compares the digest of the registry and writes nothing, and the second one
/// writes the send that the call builds again. The read of the defaults goes twice: the
/// first one shows that the registry has another digest, and the second one is the read
/// of the new build. No statement of a transaction goes. The sends after it are
/// [`SEND_OF_A_WARM_CLIENT`] again.
pub const SEND_AFTER_A_DEPLOY: [(&str, RoundTrips); 3] = [
    (SEND_ONE_ITEM_STATEMENT, 2),
    (RING_DOORBELL_STATEMENT, 2),
    (TASK_DEFAULTS_READ, 2),
];

/// The statements of a send of one item by a client with remembered options, when the
/// key of the item exists, each with its count; 14 in all.
///
/// The two statements of the send go once: the send writes nothing for the key. The read
/// of the defaults of the task shows that the registry still gives the options, so the
/// same send goes on to the transaction and the call builds no second one. The
/// transaction answers with the run of the key: `BEGIN`; the clock and the settings; the
/// period ranges; their admission; the task registration; the attempt route; the route
/// priority; the insert of the key, which meets the key that exists; the lock of that
/// key, which gives its run; the wait for replication; `COMMIT`. It writes no run.
pub const SEND_WHOSE_KEY_EXISTS: [(&str, RoundTrips); 14] = [
    (SEND_ONE_KEYED_ITEM_STATEMENT, 1),
    (RING_DOORBELL_STATEMENT, 1),
    (TASK_DEFAULTS_READ, 1),
    ("begin", 1),
    ("enqueue_read_clock_and_settings", 1),
    ("enqueue_resolve_period_ranges", 1),
    ("enqueue_admit_id_ranges", 1),
    ("enqueue_load_task_registrations", 1),
    ("enqueue_load_attempt_routes", 1),
    ("enqueue_upsert_route_priorities", 1),
    ("enqueue_insert_idempotency_keys", 1),
    ("enqueue_lock_conflicting_keys", 1),
    ("enqueue_commit_waits_for_replication", 1),
    ("commit", 1),
];

/// The statements of the first send of one item to a route with a priority that no send to
/// that route had, by a client with remembered options, each with its count; 14 in all. That
/// happens once in the life of a database for a route and a priority. It does not happen for the
/// priority of the queue of a task: the registration gives that one to the route of the task.
///
/// The two statements of the send go once: the send reads the row of the route and the
/// priority, finds none and writes nothing. The read of the defaults of the task shows that
/// the registry still has its digest, so the same send goes on to the transaction, which
/// writes that row with the send. The sends after it are [`SEND_WITH_ITS_PRIORITY`].
pub const FIRST_SEND_OF_A_ROUTE_PRIORITY: [(&str, RoundTrips); 14] = [
    (SEND_ONE_ITEM_WITH_ITS_PRIORITY_STATEMENT, 1),
    (RING_DOORBELL_STATEMENT, 1),
    (TASK_DEFAULTS_READ, 1),
    ("begin", 1),
    ("enqueue_read_clock_and_settings", 1),
    ("enqueue_resolve_period_ranges", 1),
    ("enqueue_admit_id_ranges", 1),
    ("enqueue_load_task_registrations", 1),
    ("enqueue_load_attempt_routes", 1),
    ("enqueue_upsert_route_priorities", 1),
    ("enqueue_insert_task_runs_and_feed", 1),
    ("enqueue_insert_attempt_queue_batch", 1),
    ("enqueue_owe_send_notices", 1),
    ("commit", 1),
];

/// What one send of an app writes to a table: rows, and entries in the indexes of the table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Written {
    pub table: &'static str,
    pub rows: i64,
    pub index_entries: i64,
}

/// What one plain send writes, with a route priority that exists already, without its
/// notice ([`NOTICE_OWED_BY_ONE_SEND`], [`NOTICE_RUNG_WITH_ONE_SEND`]). Each write has a
/// promise: the run row is the lasting record; the queue entry is found by the claim order
/// and by its run; the feed event tells the change in commit order. A new row or index
/// entry here needs a promise too.
pub const ONE_SEND_WRITES: [Written; 4] = [
    Written {
        table: "perennial_task_runs",
        rows: 1,
        index_entries: 1,
    },
    Written {
        table: "perennial_attempt_queue",
        rows: 1,
        index_entries: 2,
    },
    Written {
        table: "perennial_feed_pending",
        rows: 1,
        index_entries: 0,
    },
    Written {
        table: "perennial_route_priorities",
        rows: 0,
        index_entries: 0,
    },
];

/// The notice of a send whose commit owes it: a send by the transaction, a send of a
/// list, and each send through a transaction pooler. The notice wakes a worker; a drain
/// sends it after the commit and deletes the row.
pub const NOTICE_OWED_BY_ONE_SEND: Written = Written {
    table: "perennial_notice_outbox",
    rows: 1,
    index_entries: 1,
};

/// The notice of a send of one item by its statement on a pool that keeps its sessions:
/// no row. The second statement of the send rings the doorbell
/// ([`SEND_OF_ONE_ITEM_STATEMENTS`]).
pub const NOTICE_RUNG_WITH_ONE_SEND: Written = Written {
    table: "perennial_notice_outbox",
    rows: 0,
    index_entries: 0,
};

/// The statements of a group of sends that waited for a connection together
/// (`broker::waiting_sends`), in the order of the server: the statement for a list, and the
/// statement that rings the doorbell of each route of the group after its commit. The rules
/// are those of a send of one item ([`SEND_OF_ONE_ITEM_STATEMENTS`]): each is a transaction
/// of its own, the second writes nothing, no drain of owed notices follows, and the first
/// group of a connection takes two round trips.
pub const SEND_OF_A_GROUP_STATEMENTS: [&str; 2] = [
    "enqueue_send_in_one_statement",
    "enqueue_ring_doorbells_of_a_group",
];

/// A group of 2 to 32 sends on a connection that rang the doorbells of a group before.
pub const SEND_OF_A_GROUP: RoundTrips = 1;

/// A send of one unkeyed item by the transaction, which answers every send that the
/// one statement does not write: `BEGIN`; the clock and the settings; the
/// period ranges of the item; their admission; the task registration; the
/// attempt route; the route priority; the task run row with its feed event;
/// the attempt queue row; the route notices owed; `COMMIT`. The retention
/// class read is served from the cache of the pool.
pub(crate) const SEND_BY_TRANSACTION_UNKEYED: RoundTrips = 11;

/// A send of one keyed item by the transaction: the unkeyed send and the statement that
/// takes the key.
pub(crate) const SEND_BY_TRANSACTION_KEYED: RoundTrips = 12;

/// A claim on queues and a cluster with no permit pool: one statement in
/// autocommit. It locks the live worker row, claims the due attempts, and
/// sets `synchronous_commit = off` for its own commit.
pub(crate) const CLAIM_UNCAPPED: RoundTrips = 1;

/// A claim on a queue with one permit pool: the autocommit statement that
/// finds the pool and claims nothing; `BEGIN`; the pools with their first free
/// stripes (locked); the take, which locks the worker row, claims and
/// consumes the stripes; `COMMIT`.
pub(crate) const CLAIM_ONE_CAPPED_POOL: RoundTrips = 5;

/// A claim on capped queues that have no due entry: the one statement that finds the pool
/// looks for due entries without a lock, and it finds none.
pub(crate) const CLAIM_CAPPED_NOTHING_DUE: RoundTrips = 1;

/// A claim while every permit of its queues, or of the cluster, is taken: the same statement
/// reads the free permits first, and no entry of a queue.
pub(crate) const CLAIM_WITHOUT_A_PERMIT: RoundTrips = 1;

/// The input read before the begin of a plain attempt: one statement of the
/// leaf of its retention class and period. The class is cached.
pub(crate) const INPUT_READ_PLAIN: RoundTrips = 1;

/// The input read before the begin of a step attempt: the same one statement,
/// with the root of the owning workflow run joined in.
pub const INPUT_READ_STEP: RoundTrips = 1;

/// The begin of a plain attempt: the batch update in autocommit. The
/// classification of an attempt that the update did not begin runs in a
/// transaction of its own, after it.
pub(crate) const BEGIN_PLAIN: RoundTrips = 1;

/// The begin of a step attempt: `BEGIN`; the shared lock of the owning
/// workflow run (it must come before the state of the run is read); the
/// batch update, which reads the state of the owning run in the same
/// statement; `COMMIT`.
pub const BEGIN_STEP: RoundTrips = 4;

/// The end batch of one item, plain, limited, a retry or a step: the end function in
/// autocommit, which takes the locks and checks the leaves itself.
pub const END_BATCH_ONE_ITEM: RoundTrips = 1;

/// The scans of the leaf of a workflow run by an end batch of its steps, however many
/// they are: the read of its facts.
pub const READS_OF_A_RUN_BY_ITS_STEP_ENDS: i64 = 1;

/// The scans of the leaves of the task runs by an end batch of steps: the queue entry of
/// a step holds its number.
pub const READS_OF_THE_TASK_RUNS_BY_STEP_ENDS: i64 = 0;

/// The same end on a session that is not at READ COMMITTED: the end function, which
/// writes nothing; `BEGIN`; the end function; `COMMIT`.
pub(crate) const END_BATCH_AT_ANOTHER_LEVEL: RoundTrips = 4;

/// The first read of a wait for a task run that is live, with the definition
/// check: the probe of the attempt queue joins the task name.
pub const TYPED_WAIT_LIVE: RoundTrips = 1;

/// The first read of a wait for a task run that ended, class found first: the
/// live probe, and the end row of its leaf joined with the run row and the
/// task name.
pub const TYPED_WAIT_ENDED: RoundTrips = 2;

/// A start of one workflow run by an app that names its version, with no run
/// limit and no key conflict: one statement in autocommit
/// (`workflow_engine::start_statement::one_statement`). It takes the call lock
/// and the root start lock, admits the id range, and writes the route
/// priority, the key, the run with its feed event and its wake-up entry. A second
/// statement goes to the server in the same round trip ([`START_OF_ONE_RUN_STATEMENTS`]).
/// The transaction took 10 for it.
pub const WORKFLOW_START_ONE_RUN: RoundTrips = 1;

/// The statements of a start of one workflow run on a pool that keeps its sessions, in the
/// order of the server: the start, and the statement that rings the doorbell of its route
/// after the commit of the start. The rules are those of a send of one item
/// ([`SEND_OF_ONE_ITEM_STATEMENTS`]): each is a transaction of its own, the second writes
/// nothing, and no drain of owed notices follows. Through a transaction pooler the start is
/// the first statement alone, and it owes its notice. The first start of one run on a
/// connection sends the two one after the other, in two round trips.
pub const START_OF_ONE_RUN_STATEMENTS: [&str; 2] = [
    "wf_start_one_run_in_one_statement",
    "wf_ring_doorbell_of_one_run",
];

/// The statement of the start of one workflow run, by its name.
pub(crate) const START_ONE_RUN_STATEMENT: &str = START_OF_ONE_RUN_STATEMENTS[0];

/// The statement that rings the doorbell of the route of a start of one run, by its name. On
/// a pool that keeps its sessions it goes to the server with each statement of a start of one
/// run, also with one that writes nothing.
pub(crate) const RING_DOORBELL_OF_A_START_STATEMENT: &str = START_OF_ONE_RUN_STATEMENTS[1];

/// The read of the retention class of a workflow version from the registry, by the name
/// of its statement.
pub(crate) const CLASS_OF_VERSION_READ: &str = "wire_workflow_default_retention";

/// The statements of a start of one run that names no retention, by a client whose pool
/// remembers the class of the version, each with its count: the one statement with the
/// statement that rings its doorbell, and nothing else.
pub const START_OF_A_WARM_CLIENT: [(&str, RoundTrips); 2] = [
    (START_ONE_RUN_STATEMENT, 1),
    (RING_DOORBELL_OF_A_START_STATEMENT, 1),
];

/// The statements of the first start of one run by a new client process, each with its count:
/// the read of the retention class of the version, and then those of each later start
/// ([`START_OF_A_WARM_CLIENT`]). That read also says what kind of class it is. Without it the
/// transaction would write this start: 12 statements in all.
pub const FIRST_START_OF_A_CLIENT: [(&str, RoundTrips); 3] = [
    (CLASS_OF_VERSION_READ, 1),
    (START_ONE_RUN_STATEMENT, 1),
    (RING_DOORBELL_OF_A_START_STATEMENT, 1),
];

/// The statements of the first start of a client after a deploy changed the retention
/// class of the version that its pool remembers, each with its count. The statement of
/// the start goes twice: the first one compares the remembered class and writes nothing,
/// and the second one writes the start that the call builds again. The statement that rings
/// the doorbell goes with each of them. The read of the class
/// goes twice: the first one shows that the registry gives another class, and the second
/// one is the read of the new build, which also says what kind of class it is. The starts
/// after it are [`START_OF_A_WARM_CLIENT`] again.
pub const START_AFTER_A_DEPLOY: [(&str, RoundTrips); 3] = [
    (START_ONE_RUN_STATEMENT, 2),
    (RING_DOORBELL_OF_A_START_STATEMENT, 2),
    (CLASS_OF_VERSION_READ, 2),
];

/// Every other workflow start of one item: `BEGIN`, the clock and settings,
/// the period ranges, the workflow versions, the root start id locks, the
/// admission of the ranges, the route priorities, the inserts, the notices
/// owed, `COMMIT`. One statement writes a run: its row, its queue entry and
/// its feed event. The retention class read is served from the cache of the
/// pool.
pub const WORKFLOW_START_BY_TRANSACTION: RoundTrips = 10;

/// Phase 1 of the first wake-up of a durable run, on a connection that holds the statements of
/// the leaves: `BEGIN`, the reads up to the lock of the run in one write, the lock with the
/// reads behind it in one write, the step limit of the segment, `COMMIT`. A pool for a
/// transaction pooler sends the same 11 statements one by one: 13 round trips.
pub const PHASE_ONE_OF_A_FIRST_WAKE_UP: RoundTrips = 5;

/// The claim of a due wake-up with no permit pool: one statement in
/// autocommit.
pub const WAKE_UP_CLAIM: RoundTrips = 1;

/// The begin of a claimed wake-up: one call of the begin function in
/// autocommit.
pub const WAKE_UP_BEGIN: RoundTrips = 1;

/// The first read of a wait for a workflow run that is live, with the
/// definition check on the run read: `BEGIN`; the wake-up queue probe; the
/// leaf read in a savepoint; the leaves of the run; `ROLLBACK`.
pub const TYPED_WORKFLOW_WAIT_LIVE: RoundTrips = 7;

/// The same read of a workflow run that ended: the class list read, and the
/// end cause of the run.
pub const TYPED_WORKFLOW_WAIT_ENDED: RoundTrips = 9;

/// The read of one published value of a workflow run, class found first: one
/// statement that reads the run row, the publish row, the step and its stored
/// value.
pub const PUBLISHED_WORKFLOW_VALUE_READ: RoundTrips = 1;
