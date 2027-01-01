//! Locked engine constants and default values for Perennial.
//!
//! These constants mirror the baseline schema CHECK constraints, protocol wire
//! bounds, and runtime defaults across core and client implementations.

use crate::core::ByteSize;

// ---------------------------------------------------------------------------
// Storage, values & identifier limits
// ---------------------------------------------------------------------------

/// Minimum cluster `stored_value_limit` (1 KiB): the bound of the
/// registry, in this unsigned form.
pub const STORED_VALUE_MIN_BYTES: u64 =
    crate::core::declarations::STORED_VALUE_MIN_BYTES.unsigned_abs();

/// Maximum encoded size of a single stored user value (255 MiB).
///
/// `pg_dump` writes a row as one line of at most 1 GiB, with each `bytea` as hex, so
/// two bytes for each stored byte. A run row holds two values: its input, and its
/// result or error with the wrapper margin. `scripts/stored_value_ceiling.py`
/// writes this number into the schema, the specification and the pages.
///
/// A build also refuses to read a value above its own ceiling. So the migration that
/// raises this number raises the lowest compatible schema version too: an older
/// worker never runs on a database with larger values.
pub const STORED_VALUE_MAXIMUM: usize = 267_386_880;

/// The longest `give_up_after`, in whole microseconds: the core counts it in 64 bits.
pub const GIVE_UP_AFTER_MAXIMUM_MICROSECONDS: u64 = u64::MAX;

/// Extra byte margin reserved for engine wrapper envelopes around stored values (1 MiB).
pub const STORED_VALUE_WRAPPER_MARGIN: usize = 1_048_576;

/// A run row fits one line of `pg_dump`. `COPY ... TO stdout` builds the whole row as
/// text in one buffer of at most 1 GiB - 1 bytes (`MaxAllocSize` of PostgreSQL), and
/// writes each `bytea` as hex: two characters for each byte. A larger row can be stored
/// and read, but the table can then not be dumped. The row holds two stored values: the
/// input, and the result or the error with its wrapper. A larger ceiling, or a third
/// stored value in the row, fails the build here and not the backup of a user.
const _: () = {
    let line_maximum: u64 = (1 << 30) - 1;
    let two_values = 2 * (2 * STORED_VALUE_MAXIMUM + STORED_VALUE_WRAPPER_MARGIN) as u64;
    // The CHECKs of `perennial_workflow_runs` bound its other long columns.
    let quarantine_detail = 2 * 65_536;
    let key_text = 2 * 1_024;
    // Each character of a text can get an escape character.
    let trace_carrier = 2 * 4_096;
    // Fewer than 100 columns of ids, times and numbers. The longest text of one is a
    // UUID: 36 characters, and the tab after it.
    let short_columns = 100 * 37;
    let other_columns = quarantine_detail + key_text + trace_carrier + short_columns;
    assert!(two_values + other_columns <= line_maximum);
};

/// A step row fits one line of `pg_dump` too, by the same rule: it holds the static input
/// of the step, and its result or error with its wrapper.
const _: () = {
    let line_maximum: u64 = (1 << 30) - 1;
    let two_values = 2 * (2 * STORED_VALUE_MAXIMUM + STORED_VALUE_WRAPPER_MARGIN) as u64;
    // The lists of a wait have one entry for each member. The largest entry is the one of
    // another run: its id (a UUID), its fact (a small number) and its value name (a number
    // of at most 10 digits), each with its comma.
    let wait_lists = WAIT_MEMBER_MAXIMUM as u64 * (37 + 6 + 11);
    // Fewer than 100 columns of ids, times and numbers, as in a run row.
    let short_columns = 100 * 37;
    assert!(two_values + wait_lists + short_columns <= line_maximum);
};

/// The most bytes that one statement may send as parameters, and one row of
/// a result may carry, on a connection that goes back to its pool. A payload of
/// exactly the limit keeps the connection.
///
/// Engine tuning. A lower limit closes more connections, and the next large
/// send pays for a new one; a higher limit lets the pool keep more memory.
/// Correctness does not depend on it.
///
/// What a kept connection saves (PostgreSQL 18.7 on the same Linux x86_64 host,
/// one `bytea` parameter, median): the first send of 5 MiB takes 10 to 11 ms and
/// a later one 2 ms, of 7.5 MiB 13 to 19 ms and 3 ms. A new connection takes 5 ms
/// more.
pub const PAYLOAD_LIMIT: ByteSize = ByteSize::from_mebibytes(8);

/// Default cluster `stored_value_limit`: at most [`PAYLOAD_LIMIT`].
///
/// Engine tuning: a value that stays below it, together with the ids of its
/// statement, travels on a connection that goes back to its pool. A larger limit
/// is correct; each larger value then costs a new connection, and the memory of its
/// copies in the worker, the child and PostgreSQL.
pub const DEFAULT_STORED_VALUE_LIMIT_BYTES: u64 = PAYLOAD_LIMIT.size_bytes();

/// Maximum encoded size of a single recorded step value (1 MiB).
pub const RECORDED_VALUE_MAXIMUM: usize = 1_048_576;

/// Maximum encoded byte length of `perennial_workflow_runs.quarantine_detail` (64 KiB).
pub const QUARANTINE_DETAIL_MAXIMUM: usize = 65_536;

/// Maximum UTF-8 byte length of stored task attempt error messages (64 KiB).
pub const ERROR_MESSAGE_MAXIMUM: usize = 65_536;

/// Maximum encoded byte length of `perennial_child_process_incidents.suspects` (64 KiB).
pub const INCIDENT_SUSPECTS_MAXIMUM: usize = 65_536;

/// Maximum UTF-8 byte length of a JSON trace carrier (4 KiB).
pub const TRACE_CARRIER_MAXIMUM: usize = 4_096;

/// Maximum plain UTF-8 byte length of an idempotency or run-limit key.
pub const KEY_TEXT_PLAIN_MAXIMUM: usize = 255;

/// Maximum encoded byte length of a codec-wrapped key stored in the database.
pub const KEY_TEXT_STORED_MAXIMUM: usize = 1_024;

/// Maximum plain UTF-8 byte length of a signal match key.
pub const MATCH_KEY_PLAIN_MAXIMUM: usize = 255;

/// Maximum encoded byte length of a codec-wrapped signal match key.
pub const MATCH_KEY_STORED_MAXIMUM: usize = 1_024;

/// Maximum plain UTF-8 byte length of a signal dedup key.
pub const DEDUP_KEY_PLAIN_MAXIMUM: usize = 255;

/// Maximum UTF-8 byte length of an operator command reason.
pub const OPERATOR_REASON_MAXIMUM: usize = 1_024;

/// Maximum byte length of a caller command answer detail: the stored bound of
/// `perennial_caller_commands.answer_detail` (check
/// `perennial_caller_commands_detail_length`). A batch answer of 1,000 items is
/// 17,014 bytes.
pub const COMMAND_ANSWER_DETAIL_MAXIMUM: usize = 32_768;

/// Maximum UTF-8 byte length of a queue name: the stored bound of
/// `perennial_queues.name` (check `perennial_queues_name_length`, 1 to 255 bytes),
/// the bound of every other registered name ([`DEFINITION_NAME_MAX_BYTES`]). No
/// notification channel carries the queue name.
pub const QUEUE_NAME_MAX_BYTES: usize = 255;

/// Maximum UTF-8 byte length of registry definition names (tasks, workflows, schedules, etc.).
pub const DEFINITION_NAME_MAX_BYTES: usize = 255;

/// Maximum UTF-8 byte length of a user-declared error code.
pub const DECLARED_ERROR_CODE_MAX_BYTES: usize = 64;

// ---------------------------------------------------------------------------
// Partitions, retention & pinned-leaf purge
// ---------------------------------------------------------------------------

/// Maximum finite retention period in whole days (50 years): the bound of
/// the registry, in this unsigned form.
pub const RETENTION_PERIOD_MAXIMUM_DAYS: u16 =
    crate::core::declarations::RETENTION_PERIOD_MAXIMUM.unsigned_abs();

/// Target number of leaf partitions per retention period (`leaf_days = max(1, ceil(days / 16))`).
pub const LEAVES_PER_PERIOD: u16 = 16;

/// Number of whole future leaves that each retention class needs ahead of the
/// current one: the health check `FUTURE_ID_RANGES` fails below it.
pub const LEAF_LEAD_TIME_REQUIRED_LEAVES: u16 = 2;

/// Number of future leaf widths pre-created ahead of the current instant: one
/// more than [`LEAF_LEAD_TIME_REQUIRED_LEAVES`]. At a leaf boundary the first
/// leaf ahead becomes the current leaf, and the required count is still ahead
/// until the next coverage pass creates the last leaf.
pub const LEAF_LEAD_TIME_LEAVES: u16 = LEAF_LEAD_TIME_REQUIRED_LEAVES + 1;

/// Maximum tolerated client clock skew in seconds (5 minutes).
pub const MAX_CLIENT_CLOCK_SKEW_SECS: i64 = 300;

/// Default retention window for `perennial_worker_states` snapshots in days.
pub const DEFAULT_WORKER_SNAPSHOT_DAYS: u16 = 7;

/// Default retention window for `perennial_child_process_incidents` records in days.
pub const DEFAULT_INCIDENT_RECORD_DAYS: u16 = 30;

/// Default retention window for caller and operator request records in days.
pub const DEFAULT_REQUEST_RECORD_DAYS: u16 = 1;

/// Maximum allowed cluster operational retention window in days (5 years).
pub const CLUSTER_WINDOW_MAX_DAYS: u16 =
    crate::core::declarations::MAX_CLUSTER_WINDOW_DAYS.unsigned_abs();

/// Retention duration for `perennial_schedule_fire_refusals` records in days.
pub const SCHEDULE_REFUSAL_KEEP_DAYS: u16 = 30;

/// Minimum leaf relation size in 8 KiB pages before partition maintenance runs `ANALYZE`.
pub const LEAF_ANALYZE_PAGES_TRIGGER: u32 = 32;

/// The longest time between two purge or drop passes of a database that counts as time for retention. A longer one is a
/// step of the server clock ahead, or a time in which no worker ran, and retention does not count it. Engine tuning:
/// passes run each [`PURGE_PASS_INTERVAL_SECS`]. It is the most that a record can go before its retention ends by one
/// step of the clock. A smaller value lowers that; a shorter stop of all workers then makes records live longer.
pub const RETENTION_CLOCK_TRUSTED_SECS: u64 = 3_600;

/// Interval between pinned-leaf purge passes in seconds.
pub const PURGE_PASS_INTERVAL_SECS: u64 = 60;

/// Maximum workflow root trees purged per purge transaction.
pub const PURGE_TREES_PER_BATCH: u32 = 64;

/// Maximum workflow runs locked and purged per purge transaction.
pub const PURGE_WORKFLOW_RUNS_PER_BATCH: u32 = 256;

/// Maximum workflow-owned task runs purged per purge transaction.
pub const PURGE_TASK_RUNS_PER_BATCH: u32 = 2_048;

/// Maximum plain task runs purged per purge transaction.
pub const PURGE_FAMILY1_RUNS_PER_BATCH: u32 = 512;

/// Maximum purge transactions executed per pinned range per pass tick.
pub const PURGE_MAX_BATCHES_PER_PASS: u32 = 32;

/// Per-transaction `statement_timeout` applied to purge batches in seconds.
pub const PURGE_TX_STATEMENT_TIMEOUT_SECS: u64 = 10;

/// Maximum rows of one ended run deleted per purge transaction, once the server
/// cancelled the delete of the whole run. Engine tuning: a larger count needs
/// fewer transactions for a run with many rows. A count that does not fit
/// [`PURGE_TX_STATEMENT_TIMEOUT_SECS`] is cancelled and halved, so every run is
/// deleted whatever the value is.
pub const PURGE_ROWS_PER_DELETE: u32 = 100_000;

/// Deleted-row threshold that triggers a non-blocking `VACUUM (TRUNCATE ON)` on a pinned leaf.
pub const PURGE_VACUUM_ROW_THRESHOLD: u64 = 10_000;

// ---------------------------------------------------------------------------
// Queues, batching, retries, delays & run limits
// ---------------------------------------------------------------------------

/// Maximum number of items in a single `send_batch` or `start_batch` request, and in one
/// `start_steps` call of a durable body to the core.
pub const BATCH_ITEM_MAXIMUM: usize = 1_000;

/// Maximum number of items returned per list page (`1..=1,000`).
pub const PAGE_MAXIMUM: usize = 1_000;

/// Default declared concurrent batches across the cluster.
pub const DEFAULT_BATCHES_AT_ONCE: u32 = 4;

/// Maximum declared concurrent batches across the cluster: the bound of the
/// registry, in this unsigned form.
pub const BATCHES_AT_ONCE_MAXIMUM: u32 =
    crate::core::declarations::BATCHES_AT_ONCE_MAXIMUM.unsigned_abs();

/// Default shared lock table entries reserved for non-perennial applications.
pub const DEFAULT_LOCK_ENTRIES_FOR_OTHER_APPS: u32 = 1_000;

/// Maximum attempt ends committed in a single end-batch transaction.
pub const END_BATCH_MAXIMUM: usize = 64;

/// The most entries that one page of a list of task runs looks at: the open entries of a live
/// list, and the runs of a list with a filter.
pub const LIVE_SCAN_MAXIMUM: usize = 10_000;

/// Delay in seconds before releasing a claimed entry whose task body is absent on the worker.
pub const NO_BODY_RELEASE_DELAY_SECS: u64 = 5;

/// Refresh interval in seconds for the process-local registry cache.
pub const REGISTRY_REFRESH_INTERVAL_SECS: u64 = 10;

/// Minimum total attempts configured on a task run.
pub const MAX_ATTEMPTS_MIN: u16 = 1;

/// Maximum total attempts configured on a task run (`smallint` storage ceiling).
pub const MAX_ATTEMPTS_MAX: u16 = 32_767;

/// Maximum `max_open` places per run-limit key: the bound of the registry,
/// in this unsigned form.
pub const RUN_LIMIT_MAXIMUM: u32 = crate::core::declarations::RUN_LIMIT_MAXIMUM.unsigned_abs();

/// Maximum run-limit keys processed per grow-pass transaction.
pub const GROW_BATCH: usize = 64;

/// The most caller commands or app-DB outbox rows that one relay pass tries,
/// and the rows of one outbox page read. The next pass goes on behind them.
/// Engine tuning: a larger value reads fewer pages, and no call depends on it.
pub const RELAY_BATCH: usize = 64;

/// Connections of the relay pool of one separate app database on a worker.
/// The relay holds at most one connection to an app database at a time: it
/// reads the outbox batch, then deletes each relayed row, one statement after
/// the other.
pub const APP_OUTBOX_RELAY_CONNECTIONS: u32 = 1;

/// Owed-notice channel notifying workers that a held caller command is queued.
pub const RELAY_NOTICE_CHANNEL: &str = "perennial_relay";

/// Owed-notice payload written on [`RELAY_NOTICE_CHANNEL`].
pub const RELAY_NOTICE_PAYLOAD: &str = "command";

/// Owed-notice channel that wakes the workers for the runs that wait for a
/// pass: the waiters of a changed run, and a run that arrives at its run
/// limit when it is due.
pub const WAITING_RUNS_NOTICE_CHANNEL: &str = "perennial_waiting_runs";

/// Owed-notice payload written on [`WAITING_RUNS_NOTICE_CHANNEL`] with the
/// change of a run that a durable function run waits for.
pub const RUN_CHANGED_NOTICE_PAYLOAD: &str = "change";

/// Owed-notice payload written on [`WAITING_RUNS_NOTICE_CHANNEL`] with a
/// limited run that a worker arrives at its limit: a run of a caller's
/// transaction, or a delayed run.
pub const RUN_TO_ARRIVE_NOTICE_PAYLOAD: &str = "arrival";

// ---------------------------------------------------------------------------
// Workflows, live output, schedules & event feed
// ---------------------------------------------------------------------------

/// Maximum nesting depth of a workflow run tree (root = 0).
pub const WORKFLOW_TREE_DEPTH_MAXIMUM: u16 = 32;

/// Maximum number of nodes in a single graph workflow shape.
pub const GRAPH_NODE_COUNT_MAXIMUM: usize = 10_000;

/// Maximum combinator nesting depth of a single graph join tree (root combinator = 1).
pub const GRAPH_JOIN_TREE_MAX_DEPTH: usize = 16;

/// Maximum total items (combinators plus leaf step edges) in a single graph join tree.
pub const GRAPH_JOIN_TREE_MAX_NODES: usize = 16_384;

/// Default maximum steps executed per durable workflow segment.
pub const DEFAULT_MAX_STEPS_PER_SEGMENT: u32 = 1_000;

/// Upper bound on `max_steps_per_segment` for durable workflows.
pub const MAX_STEPS_PER_SEGMENT_MAXIMUM: u32 = 10_000;

/// Maximum number of items in the list of a `start_steps`, over all its calls to the core.
/// Source: each item is a step, and the whole list stands in one segment, so it can never be
/// above [`MAX_STEPS_PER_SEGMENT_MAXIMUM`].
pub const START_STEPS_ITEM_MAXIMUM: usize = MAX_STEPS_PER_SEGMENT_MAXIMUM as usize;

/// Maximum number of members in a single `wait_all`, `wait_first`, or change-target list.
pub const WAIT_MEMBER_MAXIMUM: usize = 10_000;

/// Maximum step handles accepted by a single `stop_steps` call.
pub const STOP_STEPS_MAXIMUM: usize = 1_000;

/// Maximum buffered signals per `(workflow_run_id, signal_name)`.
pub const SIGNAL_BUFFER_LIMIT_MAXIMUM: u32 =
    crate::core::declarations::MAX_SIGNAL_BUFFER_LIMIT.unsigned_abs();

/// Maximum number of end hooks attached to one run or step.
pub const HOOKS_PER_SUBJECT_MAXIMUM: usize = 8;

/// Maximum distinct target runs locked in a single frontier transaction. A wait
/// on more other runs opens first, and the wake-ups that follow settle its
/// members in groups of this size.
pub const FRONTIER_TARGETS_MAXIMUM: usize = 64;

/// Maximum target runs that one statement confirms for a wait on many other
/// runs. Engine tuning: the statement holds a share lock on the row of each
/// target until it ends, so a larger value makes the writers of these rows wait
/// longer, and a smaller value takes more round trips. The members are settled
/// the same way for every value.
pub const TARGETS_CONFIRMED_AT_ONCE: usize = 1_000;

/// Maximum retry attempts on key-transition races in `signal_or_start`.
pub const SIGNAL_OR_START_TRIES: u32 = 8;

/// Maximum change notices that one change-waiter pass transaction delivers.
pub const CHANGE_NOTICE_BATCH: usize = 16;

/// Maximum waiter rows, over all its notices, that one change-waiter pass
/// transaction delivers.
pub const CHANGE_WAITER_BATCH: usize = 64;

/// Maximum entries in one workflow version's role definition list.
pub const WORKFLOW_DEFINITION_LIST_MAXIMUM: usize = 1_000;

/// Maximum node ids listed in an `EndJoinNotMet` diagnostic.
pub const END_JOIN_NOT_MET_CAP: usize = 100;

/// Maximum byte length of one live task output chunk (64 KiB).
pub const OUTPUT_CHUNK_BYTES_MAXIMUM: usize = 65_536;

/// Maximum chunks returned by a single `wait_output` call.
pub const OUTPUT_READ_CHUNKS_MAXIMUM: usize = 1_000;

/// Maximum bytes returned by a single `wait_output` call (4 MiB).
pub const OUTPUT_READ_BYTES_MAXIMUM: usize = 4_194_304;

/// Maximum fire times returned by a single `fire_times` preview call.
pub const FIRE_TIMES_READ_MAXIMUM: usize = 10_000;

/// Minimum retention period for event feed leaves in days.
pub const FEED_KEEP_DAYS: u16 = 7;

/// Maximum events packed into a single feed group row.
pub const FEED_GROUP_EVENTS_MAXIMUM: usize = 1_000;

/// Maximum byte length of a single feed event's `data` field.
pub const FEED_EVENT_DATA_MAXIMUM: usize = 1_024;

/// Maximum UTF-8 byte length of a single feed event's `reason` field.
pub const FEED_REASON_MAXIMUM: usize = 1_024;

/// Maximum pending transactions sequenced per feed sequencer transaction, and the span of
/// transaction ids that it looks at. Engine tuning. Measured with PostgreSQL 18.7 and groups of
/// one event: a pass that moves 100,000 groups takes 0.4 to 0.6 s and writes 26 MB of WAL. A
/// smaller value moves a long backlog in more transactions; every group moves with any value.
pub const FEED_SEQUENCE_BATCH: usize = 100_000;

/// The packed events after which a feed sequencer transaction takes no further writing
/// transaction, in bytes (32 MiB). Engine tuning: it bounds the memory, the temporary files and
/// the WAL of one transaction when groups are large (one group holds up to 2 MB). A smaller value
/// moves large groups in more transactions; one writing transaction moves with any value.
pub const FEED_SEQUENCE_BYTES: u64 = 32 * 1024 * 1024;

/// How often the feed sequencer looks at the whole pending table and not only from the place that
/// the last pass left, in seconds. Engine tuning: such a look finds a group whose transaction id is
/// below that place, which only a database restored on another server has. A longer time makes such
/// a group reach the feed later.
pub const FEED_WHOLE_TABLE_INTERVAL_SECS: u64 = 60;

/// Shortest time between two summaries of the new pending pages by one feed sequencer loop, in
/// milliseconds. Engine tuning. A longer time makes a pass read more pages of moved groups; every
/// group moves with any value. Measured with PostgreSQL 18.7 and 20,000 groups per second: one
/// summary takes 2.3 ms on average and writes 6 kB of WAL.
pub const FEED_SUMMARY_INTERVAL_MS: u64 = 1_000;

/// Shortest time between two looks of a feed sequencer at the pending groups, in milliseconds.
pub const FEED_SEQUENCE_INTERVAL_MS: u64 = 100;

/// Number of feed positions covered by each `perennial_feed_events` leaf partition (2^26).
pub const FEED_LEAF_POSITIONS: u64 = 67_108_864;

/// Number of empty feed leaves pre-created ahead of the current counter.
pub const FEED_LEAVES_AHEAD: u32 = 2;

/// Maximum feed group rows fetched per reader poll page.
pub const FEED_PAGE_ROWS: usize = 1_000;

/// Maximum cadence in seconds for asynchronous feed reader position saves.
pub const FEED_POSITION_SAVE_INTERVAL_SECS: u64 = 10;

/// Minimum `max_lag` duration for a registered feed reader in seconds (1 minute).
pub const FEED_READER_MIN_LAG_SECS: u64 = 60;

/// The notification channel on which the feed sequencer rings its doorbell: one
/// notice per sequencer transaction that moved groups; the payload is the last
/// position of the transaction.
pub const FEED_DOORBELL_CHANNEL: &str = "perennial_feed_sequenced";

/// The most events that one window of a feed read holds (the API bound). A
/// window holds whole groups, and a group holds at most this many events, so
/// the first group of a window always fits.
pub const FEED_PAGE_EVENTS_MAXIMUM: usize = 1_000;

// ---------------------------------------------------------------------------
// Worker liveness, wake-up budgets & monitoring
// ---------------------------------------------------------------------------

/// Default interval between worker liveness beats in microseconds (30 s).
pub const DEFAULT_BEAT_INTERVAL_MICROS: u64 = 30_000_000;

/// Default claim lease duration in microseconds (60 s).
pub const DEFAULT_CLAIM_LEASE_MICROS: u64 = 60_000_000;

/// Default silence duration after which a worker stops itself in microseconds (120 s).
pub const DEFAULT_SELF_STOP_AFTER_MICROS: u64 = 120_000_000;

/// Default safety margin added to the worker death span in microseconds (30 s).
pub const DEFAULT_LIVENESS_MARGIN_MICROS: u64 = 30_000_000;

/// Default shutdown drain wait limit in microseconds (25 s). The stop after the drain takes
/// under 0.5 s with a database that answers, so the whole stop fits into the 30 s that
/// Kubernetes and a Kamal role wait before they kill a container.
pub const DEFAULT_SHUTDOWN_WAIT_LIMIT_MICROS: u64 = 25_000_000;

/// Default total time limit for one workflow wake-up in microseconds (60 s).
pub const DEFAULT_WAKE_UP_TIME_LIMIT_MICROS: u64 = 60_000_000;

/// Default time slice budget for one workflow wake-up turn in microseconds (10 s).
pub const DEFAULT_WAKE_UP_TIME_SLICE_MICROS: u64 = 10_000_000;

/// Default linger window after a wake-up slice in microseconds (2 s).
pub const DEFAULT_WAKE_UP_LINGER_MICROS: u64 = 2_000_000;

/// Maximum number of elements in monitoring snapshot diagnostic arrays.
pub const MONITORING_LIST_CAP: usize = 64;

/// Maximum queue ids recorded in a single `perennial_worker_states` snapshot row.
pub const WORKER_SNAPSHOT_QUEUES_MAXIMUM: usize = 100;

/// Duration in microseconds the worker parent waits for child exit after `SIGKILL`.
pub const CHILD_KILL_WAIT_MICROS: u64 = 5_000_000;

/// A worker is live while its latest state snapshot is at most this many seconds old.
/// `RecoveryConfig::worker_state_snapshot_interval_micros` is capped at half this window.
pub const WORKER_STATE_LIVE_WINDOW_SECONDS: u64 = 120;

/// Maximum age in microseconds of a claimed task whose lease is renewed before expiry.
pub const MAX_CLAIM_RENEW_AGE_MICROS: u64 = 180_000_000;

// ---------------------------------------------------------------------------
// Pre-decode text form byte caps (all 9 wire kinds)
// ---------------------------------------------------------------------------

/// Maximum UTF-8 bytes accepted when parsing a `TaskRunId` text form.
pub const TEXT_FORM_MAX_TASK_RUN_ID: usize = 128;

/// Maximum UTF-8 bytes accepted when parsing a `WorkflowRunId` text form.
pub const TEXT_FORM_MAX_WORKFLOW_RUN_ID: usize = 128;

/// Maximum UTF-8 bytes accepted when parsing a `QuarantineId` text form.
pub const TEXT_FORM_MAX_QUARANTINE_ID: usize = 128;

/// Maximum UTF-8 bytes accepted when parsing a `WorkerId` text form.
pub const TEXT_FORM_MAX_WORKER_ID: usize = 64;

/// Maximum UTF-8 bytes accepted when parsing a `ChildProcessIncidentId` text form.
pub const TEXT_FORM_MAX_CHILD_PROCESS_INCIDENT_ID: usize = 64;

/// Maximum UTF-8 bytes accepted when parsing a `FeedPosition` text form.
pub const TEXT_FORM_MAX_FEED_POSITION: usize = 64;

/// Maximum UTF-8 bytes accepted when parsing a `ChangeToken` text form.
pub const TEXT_FORM_MAX_CHANGE_TOKEN: usize = 256;

/// Maximum UTF-8 bytes accepted when parsing a `PageCursor` text form (1 KiB).
pub const TEXT_FORM_MAX_PAGE_CURSOR: usize = 1_024;

/// Maximum UTF-8 bytes accepted when parsing a `DeferredCall` text form (32 KiB).
pub const TEXT_FORM_MAX_DEFERRED_CALL: usize = 32_768;

/// Maximum UTF-8 bytes accepted when parsing an `OutcomeUnknown` text form (344 MiB).
pub const TEXT_FORM_MAX_OUTCOME_UNKNOWN: usize = 360_710_144;

// ---------------------------------------------------------------------------
// Two-integer transaction advisory lock namespaces (`key1` of `pg_advisory_xact_lock*`)
// ---------------------------------------------------------------------------

/// Advisory lock namespace for workflow run serialization (`0x48525347`).
pub const LOCK_NS_WORKFLOW_RUN: i32 = 1_213_354_823;

/// Advisory lock namespace for graph shape registration (`0x48525348`).
pub const LOCK_NS_SHAPE: i32 = 1_213_354_824;

/// Advisory lock namespace for partition id-range admission and closing (`0x48525349`).
pub const LOCK_NS_ID_RANGE: i32 = 1_213_354_825;

/// Advisory lock namespace for root workflow start idempotency (`0x4852534A`).
pub const LOCK_NS_ROOT_START_ID: i32 = 1_213_354_826;

/// Advisory lock namespace for feed registry and leaf drop decisions (`0x4852534B`).
pub const LOCK_NS_FEED_REGISTRY: i32 = 1_213_354_827;

/// Advisory lock namespace for run-limit key serialization (`0x4852534C`).
pub const LOCK_NS_LIMIT_KEY: i32 = 1_213_354_828;

/// Advisory lock namespace for exclusive registry registration ordering (`0x4852534D`).
pub const LOCK_NS_REGISTRY_ORDER: i32 = 1_213_354_829;

/// Advisory lock namespace for separate app-database outbox call locking (`0x4852534E`).
pub const LOCK_NS_APP_OUTBOX_CALL: i32 = 1_213_354_830;

/// Advisory lock namespace for the non-blocking feed sequencer leader lock (`0x4852534F`).
pub const LOCK_NS_FEED_SEQUENCER: i32 = 1_213_354_831;

/// Advisory lock namespace for the relay lock of a separate app database's
/// outbox, in the Perennial database (`0x48525350`); second key:
/// `hashtext(<app database name>)`. Tried first in the transaction that
/// applies an outbox row, and never waited for.
pub const LOCK_NS_APP_OUTBOX_RELAY: i32 = 1_213_354_832;

/// Advisory lock namespace for the partition DDL lock (`0x48525351`); the
/// second key is `hashtext(<relation name>)`. Tried and never waited for: the
/// creation of a leaf, of a class partition or of a feed leaf takes it on the
/// relation it creates (transaction lock), and the concurrent detach of a
/// leaf takes it on the parent of the leaf (session lock), because the server
/// allows one pending detach for each parent.
pub const LOCK_NS_PARTITION_DDL: i32 = 1_213_354_833;

/// Advisory lock namespace serializing worker registration (shared) against
/// later schema migrations (exclusive over the live-worker check and commit)
/// (`0x48525352`); second key is `0`. Worker beats never take this lock.
pub const LOCK_NS_SCHEMA_REGISTRATION: i32 = 1_213_354_834;

/// Advisory lock namespace of the open database step of a workflow run
/// (`0x48525353`); second key: `perennial_workflow_run_lock_key(run)`. Only a
/// database step takes it, from the open of its attempt to its commit. It keeps
/// the body of a step apart from the body of the same run on a session that a
/// lost worker left open.
pub const LOCK_NS_DATABASE_STEP: i32 = 1_213_354_835;

/// Class id of the call lock, the advisory lock (LOCK_NS_CALL, hashtext(id)) with the first run id
/// of a call (or the command id of a direct task rerun). Each copy holds it to the end of its
/// commit:
/// - A copy that writes in one statement tries it. When another copy holds it, the statement
///   writes nothing, and the send goes on in a transaction.
/// - A copy in a transaction, a repeat too, waits for it in its first statement.
/// - A refused repeat tries it (send) or waits for it (task rerun) after its rollback: a lock
///   that is taken says that another copy runs and can still commit.
///
/// Two ids with one hash share a lock: then a copy waits for the end of another call, or a
/// refused repeat cannot tell for a moment. Both answers stay right.
pub const LOCK_NS_CALL: i32 = 1_213_354_836;

/// The most rows that one count of the fleet reads. A count that finds more
/// stops at this value: a gauge never grows with the rows of a table.
pub const FLEET_COUNT_LIMIT: i64 = 100_000;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn storage_and_text_form_bounds_are_consistent() {
        const _: () = assert!(STORED_VALUE_MIN_BYTES <= DEFAULT_STORED_VALUE_LIMIT_BYTES);
        const _: () = assert!(DEFAULT_STORED_VALUE_LIMIT_BYTES <= STORED_VALUE_MAXIMUM as u64);
        const _: () = assert!(RECORDED_VALUE_MAXIMUM <= STORED_VALUE_MAXIMUM);
        // Base64url expansion of (STORED_VALUE_MAXIMUM + STORED_VALUE_WRAPPER_MARGIN) fits under 344 MiB.
        let raw_envelope_max = (STORED_VALUE_MAXIMUM + STORED_VALUE_WRAPPER_MARGIN) as u64;
        let base64_max = raw_envelope_max.div_ceil(3) * 4;
        assert!(base64_max + 64 < TEXT_FORM_MAX_OUTCOME_UNKNOWN as u64);
        assert_eq!(FEED_LEAF_POSITIONS, 1_u64 << 26);
        assert_eq!(MAX_ATTEMPTS_MIN, 1);
        assert_eq!(MAX_ATTEMPTS_MAX, i16::MAX as u16);
        assert_eq!(OUTPUT_CHUNK_BYTES_MAXIMUM, 65_536);
        assert_eq!(FEED_READER_MIN_LAG_SECS, 60);
        assert_eq!(FEED_KEEP_DAYS, 7);
        assert_eq!(SCHEDULE_REFUSAL_KEEP_DAYS, 30);
        assert_eq!(CLUSTER_WINDOW_MAX_DAYS, 1_825);
        assert_eq!(RUN_LIMIT_MAXIMUM, 10_000);
        assert_eq!(WAIT_MEMBER_MAXIMUM, 10_000);
        assert_eq!(START_STEPS_ITEM_MAXIMUM, 10_000);
        assert_eq!(WORKFLOW_TREE_DEPTH_MAXIMUM, 32);
        assert_eq!(HOOKS_PER_SUBJECT_MAXIMUM, 8);
    }

    #[test]
    fn worker_timing_defaults_satisfy_ordering_invariants() {
        const {
            assert!(DEFAULT_SELF_STOP_AFTER_MICROS > DEFAULT_BEAT_INTERVAL_MICROS);
            assert!(
                DEFAULT_WAKE_UP_TIME_LIMIT_MICROS
                    > DEFAULT_WAKE_UP_TIME_SLICE_MICROS + DEFAULT_WAKE_UP_LINGER_MICROS
            );
        }
    }

    #[test]
    fn advisory_lock_namespaces_are_contiguous_and_distinct() {
        let namespaces = [
            LOCK_NS_WORKFLOW_RUN,
            LOCK_NS_SHAPE,
            LOCK_NS_ID_RANGE,
            LOCK_NS_ROOT_START_ID,
            LOCK_NS_FEED_REGISTRY,
            LOCK_NS_LIMIT_KEY,
            LOCK_NS_REGISTRY_ORDER,
            LOCK_NS_APP_OUTBOX_CALL,
            LOCK_NS_FEED_SEQUENCER,
            LOCK_NS_APP_OUTBOX_RELAY,
            LOCK_NS_PARTITION_DDL,
            LOCK_NS_SCHEMA_REGISTRATION,
        ];
        assert_eq!(namespaces[0], 0x4852_5347);
        assert_eq!(namespaces[namespaces.len() - 1], 0x4852_5352);
        for pair in namespaces.windows(2) {
            assert_eq!(pair[1], pair[0] + 1);
        }
    }
}
