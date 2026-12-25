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

#[cfg(test)]
mod tests;

/// A count of round trips.
pub(crate) type RoundTrips = u64;

// Each ceiling is the count that the path takes with a warm pool (the
// retention classes of the pool are cached, the statements of the connection
// are prepared). A count that rises above its ceiling is a defect of the
// change, or a ceiling that moves with an owner-recorded reason.

/// A send on the own pool with no run limit and no key conflict, of 1 or of 1,000
/// items: one statement in autocommit. For one item a second statement goes to the
/// server in the same round trip ([`SEND_OF_ONE_ITEM_STATEMENTS`]). 0.8.2 needs 1 for
/// one item too.
pub(crate) const SEND_ONE_UNKEYED: RoundTrips = 1;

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
pub(crate) const SEND_OF_ONE_ITEM_STATEMENTS: [&str; 2] =
    ["enqueue_send_one_item", "enqueue_ring_doorbell_of_one_run"];

/// A send of one keyed item whose key is new: the same one statement. 0.8.2 needs 1.
pub(crate) const SEND_ONE_KEYED: RoundTrips = 1;

/// What one send of an app writes to a table: rows, and entries in the indexes of the table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Written {
    pub(crate) table: &'static str,
    pub(crate) rows: i64,
    pub(crate) index_entries: i64,
}

/// What one plain send writes, with a route priority that exists already, without its
/// notice ([`NOTICE_OWED_BY_ONE_SEND`], [`NOTICE_RUNG_WITH_ONE_SEND`]). Each write has a
/// promise: the run row is the lasting record; the queue entry is found by the claim order
/// and by its run; the feed event tells the change in commit order. A new row or index
/// entry here needs a promise too.
pub(crate) const ONE_SEND_WRITES: [Written; 4] = [
    Written {
        table: "horsies_task_runs",
        rows: 1,
        index_entries: 1,
    },
    Written {
        table: "horsies_attempt_queue",
        rows: 1,
        index_entries: 2,
    },
    Written {
        table: "horsies_feed_pending",
        rows: 1,
        index_entries: 0,
    },
    Written {
        table: "horsies_route_priorities",
        rows: 0,
        index_entries: 0,
    },
];

/// The notice of a send whose commit owes it: a send by the transaction, a send of a
/// list, and each send through a transaction pooler. The notice wakes a worker; a drain
/// sends it after the commit and deletes the row.
pub(crate) const NOTICE_OWED_BY_ONE_SEND: Written = Written {
    table: "horsies_notice_outbox",
    rows: 1,
    index_entries: 1,
};

/// The notice of a send of one item by its statement on a pool that keeps its sessions:
/// no row. The second statement of the send rings the doorbell
/// ([`SEND_OF_ONE_ITEM_STATEMENTS`]).
pub(crate) const NOTICE_RUNG_WITH_ONE_SEND: Written = Written {
    table: "horsies_notice_outbox",
    rows: 0,
    index_entries: 0,
};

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
pub(crate) const INPUT_READ_STEP: RoundTrips = 1;

/// The begin of a plain attempt: the batch update in autocommit. The
/// classification of an attempt that the update did not begin runs in a
/// transaction of its own, after it.
pub(crate) const BEGIN_PLAIN: RoundTrips = 1;

/// The begin of a step attempt: `BEGIN`; the shared lock of the owning
/// workflow run (it must come before the state of the run is read); the
/// batch update, which reads the state of the owning run in the same
/// statement; `COMMIT`.
pub(crate) const BEGIN_STEP: RoundTrips = 4;

/// The end batch of one item, plain, limited, a retry or a step: the end function in
/// autocommit, which takes the locks and checks the leaves itself.
pub(crate) const END_BATCH_ONE_ITEM: RoundTrips = 1;

/// The same end on a session that is not at READ COMMITTED: the end function, which
/// writes nothing; `BEGIN`; the end function; `COMMIT`.
pub(crate) const END_BATCH_AT_ANOTHER_LEVEL: RoundTrips = 4;

/// The first read of a wait for a task run that is live, with the definition
/// check: the probe of the attempt queue joins the task name.
pub(crate) const TYPED_WAIT_LIVE: RoundTrips = 1;

/// The first read of a wait for a task run that ended, class found first: the
/// live probe, and the end row of its leaf joined with the run row and the
/// task name.
pub(crate) const TYPED_WAIT_ENDED: RoundTrips = 2;

/// A workflow start of one item: `BEGIN`, the clock and settings, the period
/// ranges, the workflow versions, the root start id locks, the admission of
/// the ranges, the route priorities, the inserts, the notices owed, `COMMIT`.
/// One statement writes a run: its row, its queue entry and its feed event.
/// The retention class read is served from the cache of the pool.
pub(crate) const WORKFLOW_START: RoundTrips = 10;

/// The claim of a due wake-up with no permit pool: one statement in
/// autocommit.
pub(crate) const WAKE_UP_CLAIM: RoundTrips = 1;

/// The begin of a claimed wake-up: one call of the begin function in
/// autocommit.
pub(crate) const WAKE_UP_BEGIN: RoundTrips = 1;

/// The first read of a wait for a workflow run that is live, with the
/// definition check on the run read: `BEGIN`; the wake-up queue probe; the
/// leaf read in a savepoint; the leaves of the run; `ROLLBACK`.
pub(crate) const TYPED_WORKFLOW_WAIT_LIVE: RoundTrips = 7;

/// The same read of a workflow run that ended: the class list read, and the
/// end cause of the run.
pub(crate) const TYPED_WORKFLOW_WAIT_ENDED: RoundTrips = 9;

/// The read of one published value of a workflow run, class found first: one
/// statement that reads the run row, the publish row, the step and its stored
/// value.
pub(crate) const PUBLISHED_WORKFLOW_VALUE_READ: RoundTrips = 1;
