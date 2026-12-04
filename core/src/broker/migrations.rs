//! The schema install: the embedded migration chain, its bookkeeping in
//! [`MIGRATIONS_TABLE`], and the install lock, on the statement layer
//! ([`crate::db`]).
//!
//! The bookkeeping table is horsies' own, so the install never collides with
//! the migration runner of an application on the same database.
//!
//! The embedded chain:
//! - Version 1000 is the baseline schema: every file of
//!   `core/baseline/`, in the order of `baseline_sql_files!`
//!   below, concatenated with no separator, with one SHA-384 checksum over the
//!   UTF-8 bytes of the result. It creates [`MIGRATIONS_TABLE`], the 0.x guard
//!   row of `horsies_schema_version` and the empty `horsies_client_family`
//!   table itself. The Python package reads the same files through
//!   `horsies._core` ([`BASELINE_SQL_FILE_TEXTS`]).
//! - Each later version is one file of `core/migrations/`
//!   ([`LATER_MIGRATION_FILES`]), with the SHA-384 checksum of its text. Its
//!   text writes no family row and does not publish the history readers.
//!   Version 1001 (`1001_lifecycle_record.sql`) adds the phase record of each attempt
//!   and the event table of the workflow runs (`horsies_workflow_events`).
//!   Version 1002 (`1002_workflow_start_command_fingerprint.sql`) adds the
//!   start command fingerprint of each top-level workflow run, which a start
//!   with an existing id compares. Version 1003 (`1003_attempt_cancelled.sql`)
//!   adds the attempt outcome `CANCELLED`: the cancel of a RUNNING task
//!   records its attempt and sends the cancel notice to its worker. Version
//!   1004 (`1004_worker_profile_name.sql`) adds the name of the worker
//!   profile to each worker snapshot. Version 1005
//!   (`1005_claim_generation_by_status.sql`) adds the CHECK that a CLAIMED or
//!   RUNNING task row holds its claim generation (`claimed_at`). Version 1006
//!   (`1006_typescript_client_family.sql`) adds the client family
//!   `TYPESCRIPT` to the CHECK of the family row. Version 1007
//!   (`1007_sub_workflow_failed_code.sql`) writes the code text
//!   `SUB_WORKFLOW_FAILED` in the two SQL functions that write the error of a
//!   failed sub-workflow node. Version 1008
//!   (`1008_retry_policy_keys_and_custom_category.sql`) replaces the
//!   validation functions of the retry policy of a workflow node (the keys
//!   `intervals_seconds` and `retry_for`) and the monitoring functions that
//!   hold the code category of a custom code (`CUSTOM`). Version 1009
//!   (`1009_outputless_plain_result.sql`) stores the plain envelope
//!   `{"__h_task_result__":true,"ok":null,"err":null}` as the result of a
//!   COMPLETED workflow with no output node. Version 1010
//!   (`1010_terminalization_miss_claim_generation.sql`) answers `LOST_CLAIM`
//!   for the miss of a terminal write fenced on its claim generation when
//!   history holds an end of its class from another claim generation. Version
//!   1011 (`1011_run_claim_states.sql`) adds `horsies_run_claim_states`, the
//!   claim state of each run that a worker holds. Version 1012
//!   (`1012_release_line.sql`) adds the release line (`horsies_release_line`),
//!   its write fence and its transitions, records the release line and the
//!   bounds of each worker in its liveness row, and gives the producer
//!   functions the writer's release line. Version 1013
//!   (`1013_installation.sql`) adds the installation id of the database
//!   (`horsies_installation`) and its reset (`horsies_reset_installation`).
//!   Version 1014 (`1014_key_horizon.sql`) admits a key reservation window
//!   up to 1825 days, in the key claim and in the CHECK of the table (added
//!   `NOT VALID`); version 1015 (`1015_key_horizon_validate.sql`) validates
//!   that CHECK in its own transaction.
//!   Version 1016 (`1016_release_unstarted_attempt.sql`) adds
//!   `horsies_release_unstarted_attempt`, the release of an attempt whose
//!   child ran no task code, from CLAIMED or from RUNNING with no
//!   finalizing marker.
//!   Version 1017 (`1017_workflow_settle_ended_node.sql`) adds
//!   `horsies_workflow_settle_ended_node`, the settle of a RUNNING node of a
//!   CANCELLED or EXPIRED workflow whose task or child workflow has ended. It
//!   replaces four functions in place with their arguments and results:
//!   `horsies_workflow_phase2_record_raise` fails the node of a record at the
//!   attempt bound when its workflow has ended, and `horsies_start_attempt`,
//!   `horsies_workflow_claimed_tasks_settle` and
//!   `horsies_workflow_task_stop_before_start` stop a task of an EXPIRED
//!   workflow as one of a CANCELLED workflow.
//!   Version 1018 (`1018_start_refusal.sql`) charges a start refused for
//!   good: the claimed-row rule `CHARGE` of `horsies_finish_failed_attempt`
//!   and `horsies_charge_refused_start`; and gives
//!   `horsies_release_unstarted_attempt` a reclaim delay.
//!   Version 1019 (`1019_send_in.sql`) adds
//!   `horsies_send_in`, the send of a task in a transaction that the caller
//!   owns, the answers of commands (`horsies_command_answers`), their read
//!   (`horsies_command_result`) and their cleanup
//!   (`horsies_command_answer_cleanup`), and replaces
//!   `horsies_key_reservation_claim` in place: it reads a found reservation
//!   `FOR KEY SHARE`.
//!   Version 1020 (`1020_worker_capabilities.sql`) adds the capability of
//!   each live worker (`horsies_worker_capabilities`, named from its
//!   liveness row with each take), its drain flag, and
//!   `horsies_release_unregistered_claims`, the return of claims of task
//!   names that the claiming worker does not register while a live worker
//!   can run them, and the task names that a claim skips
//!   (`p_skip_task_names` of `horsies_claim`).
//!   Version 1021 (`1021_rerun_in.sql`) adds the rerun of a terminal task
//!   in a transaction that the caller owns: the read with the write fence
//!   and the installation check (`horsies_rerun_in_read`), the new task
//!   (`horsies_rerun_in`), the recorded refusal of a source
//!   (`horsies_rerun_in_refusal`) and the read of a rerun's answer
//!   (`horsies_rerun_command_result`); `horsies_command_answers` gains the
//!   columns `answer_detail` and `source_task_id`, and its answer shape CHECK
//!   admits the answers of the kind `TASK_RERUN` (added `NOT VALID`). Version 1022
//!   (`1022_rerun_in_validate.sql`) validates that CHECK.
//!   Version 1023 (`1023_history_leaf_detached.sql`) replaces
//!   `horsies_require_history_leaf` in place with its arguments and result: a
//!   move to history whose leaf is detached, or whose detach is pending, is
//!   refused with `55H01` (transient) before its insert, in place of the
//!   `23514` (permanent) of partition routing.
//!   Version 1024 (`1024_advance_self_healing.sql`) gives an advance of the
//!   release line the means to recover by itself: `horsies_release_line`
//!   gains `holder_free_seen_at` (the first read of a worker that found the
//!   request with no holder), with the CHECK
//!   `horsies_release_line_advance_records` (added `NOT VALID`); the record of
//!   a refused advance migration (`migration_failed_at`,
//!   `migration_failed_version`, `migration_failed_sqlstate`,
//!   `migration_failure`) is part of the table since version 1012; the
//!   request, the start of the migrations, the settle and the withdraw keep
//!   them in shape; and `horsies_release_line_records` (their read),
//!   `horsies_withdraw_abandoned_line_advance` (the withdraw after the
//!   abandonment grace) and `horsies_record_line_migration_failure` are new.
//!   Version 1025 (`1025_advance_self_healing_validate.sql`) validates that
//!   CHECK.
//!   Version 1026 (`1026_claim_local_taken.sql`) gives the claim what is
//!   taken on the claiming worker: `horsies_claim` takes the slots or seats
//!   of each budget that are taken on the worker (`p_local_taken`; a budget
//!   is taken by the greater of it and the rows in flight) and the tasks
//!   that a child of the worker runs or may still run (`p_live_task_ids`),
//!   whose rows `horsies_claim_plan` and `horsies_claim_candidates` neither
//!   plan nor take.
//!   Version 1027 (`1027_commit_waits_for_replication.sql`) makes each answer
//!   that reports an earlier commit and writes no row commit with a wait for
//!   synchronous replication: `horsies_commit_waits_for_replication` (new)
//!   writes one WAL record, and the miss classifier, the admin cancel, the
//!   node apply, the send, the task row insert, the two command reads, the
//!   first line settle, the pause and the resume call it in those answers.
//!   Version 1028 (`1028_schedule_refused_fires.sql`) adds the nullable
//!   columns `refused_slot_at` and `refused_fires` to `horsies_schedule_state`:
//!   the slot whose fires the database refused last, and how many fires of it
//!   were refused.
//!   Version 1029 (`1029_command_read_waits_for_a_found_commit.sql`) makes
//!   the two command reads call it only in the answers that found a commit
//!   (`ANSWER`, `TASK`): `NOT_RECORDED` takes no transaction id and writes
//!   no WAL.
//!   Version 1030 (`1030_history_leaf_losses.sql`) adds the table
//!   `horsies_task_history_leaf_losses` and makes
//!   `horsies_create_partition_leaf` create again a cataloged leaf whose
//!   relation is gone: the catalog row moves to the loss table, and the
//!   answer is `RECREATED_AFTER_LOSS`.
//!   Version 1031 (`1031_history_readers_refuse_a_missing_leaf.sql`) makes
//!   each published history reader refuse a leaf that it names and whose
//!   relation is gone with `55H01` (transient), in place of the `42P01`
//!   (permanent) of the failed probe: `horsies_render_history_reader` puts
//!   the leaf probes of each reader in one block that turns
//!   `undefined_table` into `55H01`, and `horsies_history_reader_stamp`
//!   moves to renderer version 3. Its transaction publishes the readers.
//!   Version 1032 (`1032_workflow_child_starts_defer.sql`) adds
//!   `horsies_workflow_child_starts_defer`: in the caller's transaction, the
//!   owed child starts of one workflow that the unit does not take go back
//!   to READY with no child, so a later unit, workflow recovery (case 1.5)
//!   or a resume starts them.
//!   Version 1033 (`1033_no_capable_worker_grace.sql`) adds the nullable
//!   column `no_capable_worker_since` to `horsies_tasks`; the return of
//!   unregistered claims (`horsies_release_unregistered_claims`, two more
//!   arguments) sends a row that no live worker can run back to its queue
//!   for a declared grace (`AWAITING_CAPABLE_WORKER`), with a wait that grows
//!   to a cap, and the start (`horsies_start_attempt`) ends that wait.
//!   Version 1034 (`1034_notices_after_the_commit.sql`) makes every write
//!   owe its notices in `horsies_notice_outbox` (`horsies_owe_notice`) in
//!   place of `pg_notify`, and adds the drain `horsies_send_owed_notices`,
//!   which sends them after the commit in a transaction that does not wait
//!   for the synchronous standbys.
//!   Version 1035 (`1035_run_tables.sql`) gives the six workflow tables their
//!   run names (`horsies_runs`, `horsies_graph_nodes`, `horsies_run_events`,
//!   `horsies_run_phase2_pending`, `horsies_run_phase2_quarantine`,
//!   `horsies_run_recovery_failures`) with their columns, constraints and
//!   indexes; maps the run states `PENDING` and `RUNNING` to `ACTIVE`;
//!   replaces the boolean `is_subworkflow` with the text `node_kind`; and
//!   creates again every function that reads them.
//!   Version 1036 (`1036_run_function_names.sql`) gives the SQL functions,
//!   their row type and the notify channels their run names
//!   (`horsies_workflow_<rest>` is `horsies_run_<rest>`; `workflow_done` is
//!   `horsies_run_done`, `horsies_workflow_status` is `horsies_run_status`)
//!   and creates again every function whose text names them.
//!   Version 1037 (`1037_task_origin.sql`) replaces the boolean
//!   `is_workflow_task` of the live and history task rows with the text
//!   `task_origin`, adds the run link, the schedule slot pair and the CHECKs
//!   by origin, renames four terminalization kinds and the rerun answer
//!   `WORKFLOW_TASK`, and creates again every function that reads them.
//!   Version 1038 (`1038_allow_failed_only.sql`) gives readiness the
//!   tolerance `ONLY` per dependency, and gives the start functions and the
//!   monitoring run read the tolerance kind and list of each node in place
//!   of the boolean.
//!   Version 1039 (`1039_run_action_records.sql`) creates the action entries
//!   of a run (`horsies_run_actions`) and the action declarations of the
//!   nodes (`horsies_graph_node_actions`), replaces the event kind CHECK of
//!   `horsies_run_events`, adds the index `idx_horsies_runs_actions_phase`
//!   and the two cancel-policy columns of `horsies_runs` with their CHECKs
//!   and their value on each cancelled run, and makes `horsies_run_cancel`
//!   write them.
//!   Versions 1030 to 1039 are the migrations of release line 3
//!   ([`RELEASE_LINE_START_MIGRATION_VERSION`]): each runs only in the
//!   advance to line 3.
//!
//! The released text of a migration never changes: a database that applied
//! another text of it is refused ([`SchemaRefusal::MigrationEdited`]), so a
//! schema change is a new migration. [`migration_sql_file_texts`] gives every
//! file of the chain, in run order, to the test harnesses of both clients.
//!
//! The install ([`install_schema_on`]):
//! 1. Read the state of the current schema on a session-work connection, with
//!    no lock: one statement on an empty database, two otherwise, and a third
//!    on a database that holds this build's chain (whether its history
//!    readers exist). A bookkeeping whose newest version is above the chain
//!    also gets a read of the stored release line, and, on this build's own
//!    line, a read of the rows at or below this build's newest version
//!    ([`state_above_chain`]).
//! 2. Decide. A database that holds this build's chain and this client's
//!    family gets no lock and no write. So does a database that holds this
//!    build's chain followed by later migrations while the stored release
//!    line is this build's line and does not migrate (`SETTLED` at it, or
//!    an advance requested from it): they are migrations of a later build
//!    of the same line ([`LaterMigrations::OfOwnLine`]), which keep its
//!    contract, and the install never applies, changes or checks them. A
//!    database that this build does not know is refused with a
//!    [`SchemaRefusal`] (later migrations under any other stored line with
//!    [`SchemaRefusal::SchemaNewer`]), and a database of another client
//!    family is refused; neither is changed.
//! 3. Otherwise take the install lock on a session-work connection. On it,
//!    read the stored release line again before any migration, with the
//!    decision of the first operation ([`line_verdict_under_install_lock`]):
//!    another installer may have settled another line during the wait, and
//!    that line refuses this install. Then read the state again on it
//!    (another installer may have finished during the wait), and act until
//!    the state is current or refused:
//!    - each pending migration runs in its own READ COMMITTED transaction
//!      with its bookkeeping row, except on an empty database: there one
//!      transaction runs migrations 1000 through 1012, each with its
//!      bookkeeping row ([`chain_transactions`]). So a first install that
//!      stops leaves an empty database, or the release line table, and never
//!      a horsies schema without it: only a build before the release line
//!      leaves that, or a first `horsies upgrade` from such a build that
//!      stopped. A stop after migration 1010 or 1011 is the only one that
//!      no release leaves ([`schema_end_before_the_line`]): the install of a
//!      first operation completes it, as the upgrade would
//!      ([`pre_line_worker_read`]). After the text of migration 1000 its
//!      transaction also publishes the history readers
//!      (`horsies_publish_history_readers`), and the transaction of the
//!      first migration that admits this
//!      client's family also writes this client's family row when the
//!      database has none ([`family_row_at`]). The transaction of the last
//!      migration that the install applies, when the release line table
//!      exists by then, also writes the first release line row, settled at
//!      this build's line, when the table holds none ([`line_settle_at`]).
//!      A migration that declares
//!      index steps first gives its exact indexes their form outside a
//!      transaction (concurrent builds), and after its transaction commits
//!      the retired indexes are dropped concurrently ([`apply_chain`]);
//!    - a database that holds this build's chain with a history reader
//!      missing or no family row (an install that stopped before the
//!      publication; an install of another family that stopped before the
//!      migration that admits its family, completed by this install; or a
//!      reader or the family row removed out of band) gets the readers
//!      published in one READ COMMITTED transaction, then this client's
//!      family row (Python `CompleteInstall`).
//! 4. Release the lock and check the release.
//!
//! The release line check of a first operation
//! (`crate::broker::release_line::check_line_at_first_operation`) takes the
//! same lock in share mode, for one transaction
//! ([`read_line_under_install_lock`]), when its read before the lock found no
//! settled line and refused the process: the reader waits until no install
//! holds the lock, and excludes every install while it reads. Its tries
//! back off with jitter from 25 ms to 250 ms; a process that installs waits
//! at most [`INSTALL_LOCK_WAIT`], a process that does not install at most
//! the request bound of its handle.
//!
//! A deadlock (SQLSTATE 40P01) runs the whole install again, at most
//! [`INSTALL_MAX_ATTEMPTS`] runs in all.
//!
//! Migration locking: each migration declares how it locks the tables that
//! a live worker reads and writes ([`MigrationLocking`]). Its transaction
//! first sets `lock_timeout` (`SET LOCAL`), so a DDL that waits behind a
//! long reader does not keep the fleet's beats and sends queued behind it:
//! - `Online`: the smallest outage tolerance of the live workers (the
//!   liveness rows whose advisory lock is held) and the installer's caller
//!   work bound ([`online_lock_wait`]);
//! - `Exclusive`: the installer's caller work bound
//!   ([`exclusive_lock_wait`]).
//!
//! `lock_timeout` bounds each lock wait of the transaction, not the
//! transaction: a migration with k statements that wait for a lock can wait
//! up to k times the wait, and the install runs at most
//! [`INSTALL_MAX_ATTEMPTS`] times. Each wait is at least 1 ms, since
//! PostgreSQL reads 0 as no limit. A transaction that meets its wait (SQLSTATE 55P03) rolls back, and the
//! whole install runs again, as after a deadlock; after the last run the
//! install fails with [`SchemaInstallError::LockWaitExhausted`].
//!
//! Contract change: each migration also declares whether a build of the
//! line before it keeps working on the migrated database
//! ([`ContractChange`]). The lock mode and the contract change are two
//! facts: an `Online` migration can still need an advance. A migration that
//! is `Exclusive` or `NeedsAdvance` runs only inside a release line advance
//! ([`AdvanceRule::OnlyInAnAdvance`]). Such a migration pending on a
//! database settled at this build's own release line is a defect of the
//! release: the install panics before the migration runs
//! ([`AdvanceAdmission::ReleaseDefect`]).

use std::ops::Range;
use std::sync::OnceLock;
use std::time::Duration;

use rand::RngExt;
use sha2::{Digest, Sha256, Sha384};
use tokio::time::{sleep, Instant};
use tokio_postgres::error::SqlState;

use crate::broker::client_family::{
    recorded_family_from, ClientFamily, RecordedFamily, UnknownStoredFamily, RECORD_CLIENT_FAMILY,
};
use crate::broker::core_rows::{
    column, execute_in, one_row, query_in, query_on, RowDecodeError, StatementLog,
};
use crate::broker::error::{BrokerError, InstallLockFailure};
use crate::broker::release_line::upgrade::database::{read_lineless_workers_on, ReadFailure};
use crate::broker::release_line::{
    line_stage_of_rows, line_verdict_under_install_lock, read_line_in, read_line_on,
    upgrade_settle_under_install_lock, InstallLineVerdict, LineReadError, LineReading, LineRole,
    LineStage, LockedLineReadError, LockedLineVerdict, ReleaseLine, ReleaseLineRefusal, StoredLine,
    WorkerListReach, RELEASE_LINE, RELEASE_LINE_STAGE,
};
use crate::db::{
    CheckoutClass, CorePool, IsolationLevel, NotSentCause, ParameterType, PooledConnection,
    RefusalCause, RollbackOutcome, Row, SqlScript, StatementFailure, Transaction, TypedStatement,
    WorkDeadline,
};
use crate::fault_harness_build::{AppendedMigration, FAULT_HARNESS_BUILD};
pub(crate) mod proof;
use proof::{InstallLockHeld, SchemaChange};

/// Name of the horsies-owned migrations bookkeeping table.
pub const MIGRATIONS_TABLE: &str = "horsies_migrations";

/// Version of the baseline schema migration.
pub const BASELINE_MIGRATION_VERSION: i64 = 1000;

/// Declares the baseline file list once. From one list of file names it
/// builds `BASELINE_SQL_FILES` (the names), `BASELINE_SQL_FILE_TEXTS` (each
/// name with its text) and `BASELINE_SQL` (the texts, concatenated with no
/// separator), so the names and the migration text cannot differ. The files
/// of `core/baseline/` are the single source; the core includes
/// them by relative path and keeps no copy.
macro_rules! baseline_sql_files {
    ($($file:literal),+ $(,)?) => {
        /// The file names of migration 1000, in the order they run.
        #[cfg(test)]
        pub(crate) const BASELINE_SQL_FILES: &[&str] = &[$($file),+];

        /// The files of migration 1000 as `(file name, text)` pairs, in the
        /// order they run. The Python package reads its migration 1000
        /// through these (`horsies._core.baseline_sql_files`).
        pub const BASELINE_SQL_FILE_TEXTS: &[(&str, &str)] = &[
            $(($file, include_str!(concat!("../../baseline/", $file)))),+
        ];

        /// Migration 1000: the files of `BASELINE_SQL_FILES`, in that
        /// order, concatenated with no separator.
        const BASELINE_SQL: &str = concat!(
            $(include_str!(concat!("../../baseline/", $file))),+
        );
    };
}

// The files of `core/baseline/`, in the order they run. A file
// added to the folder without a line here fails
// `baseline_file_list_is_the_whole_folder`.
baseline_sql_files!(
    "0001_tables.sql",
    "0002_indexes.sql",
    "0003_interim_functions.sql",
    "0004_lifecycle_functions.sql",
    "0005_workflow_functions.sql",
    "0006_history_functions.sql",
    "0007_scheduler_monitoring_functions.sql",
    "0008_history_maintenance_functions.sql",
);

/// Version of the migration that adds the phase record of each attempt and
/// the events of each workflow run
/// (`core/migrations/1001_lifecycle_record.sql`).
pub(crate) const LIFECYCLE_RECORD_MIGRATION_VERSION: i64 = 1001;

/// Version of the migration that adds the start command fingerprint of each
/// top-level workflow run
/// (`core/migrations/1002_workflow_start_command_fingerprint.sql`).
pub(crate) const START_COMMAND_FINGERPRINT_MIGRATION_VERSION: i64 = 1002;

/// Version of the migration that adds the cancelled attempt of a running task
/// and the cancel notice to its worker
/// (`core/migrations/1003_attempt_cancelled.sql`).
pub(crate) const ATTEMPT_CANCELLED_MIGRATION_VERSION: i64 = 1003;

/// Version of the migration that adds the name of the worker profile to
/// each worker snapshot (`core/migrations/1004_worker_profile_name.sql`).
pub(crate) const WORKER_PROFILE_NAME_MIGRATION_VERSION: i64 = 1004;

/// Version of the migration that adds the CHECK that a CLAIMED or RUNNING
/// task row holds its claim generation
/// (`core/migrations/1005_claim_generation_by_status.sql`).
pub(crate) const CLAIM_GENERATION_BY_STATUS_MIGRATION_VERSION: i64 = 1005;

/// Version of the migration that adds the client family `TYPESCRIPT` to the
/// CHECK of the family row
/// (`core/migrations/1006_typescript_client_family.sql`).
pub(crate) const TYPESCRIPT_CLIENT_FAMILY_MIGRATION_VERSION: i64 = 1006;

/// Version of the migration that writes the code text `SUB_WORKFLOW_FAILED`
/// in the SQL functions that write the error of a failed sub-workflow node
/// (`core/migrations/1007_sub_workflow_failed_code.sql`).
pub(crate) const SUB_WORKFLOW_FAILED_CODE_MIGRATION_VERSION: i64 = 1007;

/// Version of the migration that replaces the retry policy validation of a
/// workflow node (keys `intervals_seconds`, `retry_for`) and the monitoring
/// functions of the code category `CUSTOM`
/// (`core/migrations/1008_retry_policy_keys_and_custom_category.sql`).
pub(crate) const RETRY_POLICY_KEYS_AND_CUSTOM_CATEGORY_MIGRATION_VERSION: i64 = 1008;

/// Version of the migration that stores the plain envelope as the result of
/// a COMPLETED workflow with no output node
/// (`core/migrations/1009_outputless_plain_result.sql`).
pub(crate) const OUTPUTLESS_PLAIN_RESULT_MIGRATION_VERSION: i64 = 1009;

/// Version of the migration whose miss classification compares the claim
/// generation of the history row
/// (`core/migrations/1010_terminalization_miss_claim_generation.sql`).
pub(crate) const TERMINALIZATION_MISS_CLAIM_GENERATION_MIGRATION_VERSION: i64 = 1010;

/// Version of the migration that adds the claim state of each run that a
/// worker holds (`core/migrations/1011_run_claim_states.sql`).
pub(crate) const RUN_CLAIM_STATES_MIGRATION_VERSION: i64 = 1011;

/// Version of the migration that adds the release line, its write fence and
/// the release line of each live worker
/// (`core/migrations/1012_release_line.sql`).
pub(crate) const RELEASE_LINE_MIGRATION_VERSION: i64 = 1012;

/// The newest migration of the newest release before the release line:
/// migration 1009, horsies 0.8.2. Horsies 0.8.0 ends at migration 1000 and
/// 0.8.1 at migration 1006. A release applies every migration of the chain
/// up to its newest one, so a schema with no release line table whose newest
/// migration is at or below this version can be a database of a release
/// ([`schema_end_before_the_line`]).
pub(crate) const NEWEST_MIGRATION_OF_A_RELEASE_BEFORE_THE_LINE: i64 =
    OUTPUTLESS_PLAIN_RESULT_MIGRATION_VERSION;

const _: () =
    assert!(NEWEST_MIGRATION_OF_A_RELEASE_BEFORE_THE_LINE < RELEASE_LINE_MIGRATION_VERSION);

/// Version of the migration that adds the installation id of the database
/// and its reset (`core/migrations/1013_installation.sql`).
pub(crate) const INSTALLATION_MIGRATION_VERSION: i64 = 1013;

/// The migration that admits a key reservation window up to 1825 days
/// (`core/migrations/1014_key_horizon.sql`).
pub(crate) const KEY_HORIZON_MIGRATION_VERSION: i64 = 1014;

/// The migration that validates the key reservation window CHECK of
/// migration 1014 (`core/migrations/1015_key_horizon_validate.sql`).
pub(crate) const KEY_HORIZON_VALIDATE_MIGRATION_VERSION: i64 = 1015;

/// Version of the migration that adds the release of an attempt whose child
/// ran no task code (`core/migrations/1016_release_unstarted_attempt.sql`).
pub(crate) const RELEASE_UNSTARTED_ATTEMPT_MIGRATION_VERSION: i64 = 1016;

/// Version of the migration that adds the settle of a RUNNING node of an
/// ended workflow (`core/migrations/1017_workflow_settle_ended_node.sql`).
pub(crate) const WORKFLOW_SETTLE_ENDED_NODE_MIGRATION_VERSION: i64 = 1017;
/// Version of the migration that charges a start refused for good and gives
/// the release of an unstarted attempt its reclaim delay
/// (`core/migrations/1018_start_refusal.sql`).
pub(crate) const START_REFUSAL_MIGRATION_VERSION: i64 = 1018;
/// Version of the migration that adds the send of a task in the caller's
/// transaction and the answers of commands (`core/migrations/1019_send_in.sql`).
pub(crate) const SEND_IN_MIGRATION_VERSION: i64 = 1019;
/// Version of the migration that adds the capability of each live worker
/// and the return of unregistered claims
/// (`core/migrations/1020_worker_capabilities.sql`).
pub(crate) const WORKER_CAPABILITIES_MIGRATION_VERSION: i64 = 1020;
/// Version of the migration that adds the rerun of a terminal task in the
/// caller's transaction as a command (`core/migrations/1021_rerun_in.sql`).
pub(crate) const RERUN_IN_MIGRATION_VERSION: i64 = 1021;
/// The migration that validates the answer shape CHECK of migration 1021
/// (`core/migrations/1022_rerun_in_validate.sql`).
pub(crate) const RERUN_IN_VALIDATE_MIGRATION_VERSION: i64 = 1022;
/// Version of the migration whose leaf check refuses a move into a
/// detached leaf with `55H01`
/// (`core/migrations/1023_history_leaf_detached.sql`).
pub(crate) const HISTORY_LEAF_DETACHED_MIGRATION_VERSION: i64 = 1023;
/// Version of the migration that adds the abandonment grace of an advance
/// request and the record of a failed advance migration
/// (`core/migrations/1024_advance_self_healing.sql`).
pub(crate) const ADVANCE_SELF_HEALING_MIGRATION_VERSION: i64 = 1024;
/// The migration that validates the CHECK of migration 1024
/// (`core/migrations/1025_advance_self_healing_validate.sql`).
pub(crate) const ADVANCE_SELF_HEALING_VALIDATE_MIGRATION_VERSION: i64 = 1025;
/// Version of the migration that gives the claim the slots or seats that are
/// taken on the claiming worker and its live tasks
/// (`core/migrations/1026_claim_local_taken.sql`).
pub(crate) const CLAIM_LOCAL_TAKEN_MIGRATION_VERSION: i64 = 1026;
/// Version of the migration that makes each answer that reports an earlier
/// commit wait for synchronous replication at its own commit
/// (`core/migrations/1027_commit_waits_for_replication.sql`).
pub(crate) const COMMIT_WAITS_FOR_REPLICATION_MIGRATION_VERSION: i64 = 1027;
/// Version of the migration that adds the count of refused fires of a
/// schedule slot to `horsies_schedule_state`
/// (`core/migrations/1028_schedule_refused_fires.sql`).
pub(crate) const SCHEDULE_REFUSED_FIRES_MIGRATION_VERSION: i64 = 1028;
/// Version of the migration that makes the command reads wait for
/// synchronous replication only in the answers that found a commit
/// (`core/migrations/1029_command_read_waits_for_a_found_commit.sql`).
pub(crate) const COMMAND_READ_WAITS_FOR_A_FOUND_COMMIT_MIGRATION_VERSION: i64 = 1029;
/// Version of the migration that creates again a cataloged history or
/// heartbeat leaf whose relation is gone and keeps the record of the loss
/// (`core/migrations/1030_history_leaf_losses.sql`).
pub(crate) const HISTORY_LEAF_LOSSES_MIGRATION_VERSION: i64 = 1030;
/// Version of the migration that makes each published history reader refuse
/// a leaf whose relation is gone with `55H01`
/// (`core/migrations/1031_history_readers_refuse_a_missing_leaf.sql`).
pub(crate) const HISTORY_READERS_REFUSE_A_MISSING_LEAF_MIGRATION_VERSION: i64 = 1031;
/// Version of the migration that adds the deferral of owed child starts to
/// a later unit (`core/migrations/1032_workflow_child_starts_defer.sql`).
pub(crate) const WORKFLOW_CHILD_STARTS_DEFER_MIGRATION_VERSION: i64 = 1032;
/// Version of the migration that lets a claimed row that no live worker can
/// run wait for one for a declared grace
/// (`core/migrations/1033_no_capable_worker_grace.sql`).
pub(crate) const NO_CAPABLE_WORKER_GRACE_MIGRATION_VERSION: i64 = 1033;
/// Version of the migration that makes each write owe its notices in
/// `horsies_notice_outbox` and adds the drain that sends them after the
/// commit (`core/migrations/1034_notices_after_the_commit.sql`).
pub(crate) const NOTICES_AFTER_THE_COMMIT_MIGRATION_VERSION: i64 = 1034;
/// Version of the migration that renames the workflow tables to the run
/// tables, maps the run states to `ACTIVE` and stores the node kind
/// (`core/migrations/1035_run_tables.sql`).
pub(crate) const RUN_TABLES_MIGRATION_VERSION: i64 = 1035;
/// Version of the migration that gives the SQL functions, their row type and
/// the notify channels their run names
/// (`core/migrations/1036_run_function_names.sql`).
pub(crate) const RUN_FUNCTION_NAMES_MIGRATION_VERSION: i64 = 1036;
/// Version of the migration that stores the closed task origin in place of
/// the boolean `is_workflow_task` (`core/migrations/1037_task_origin.sql`).
pub(crate) const TASK_ORIGIN_MIGRATION_VERSION: i64 = 1037;
/// Version of the migration that gives readiness the failure tolerance
/// `ONLY` and gives the start functions and the monitoring run read the
/// tolerance kind and list of each node
/// (`core/migrations/1038_allow_failed_only.sql`).
pub(crate) const ALLOW_FAILED_ONLY_MIGRATION_VERSION: i64 = 1038;

/// Version of the migration that creates the action entries of a run and
/// the action declarations of the nodes, and gives each run that a cancel
/// ended its cancel policy (`core/migrations/1039_run_action_records.sql`).
pub(crate) const RUN_ACTION_RECORDS_MIGRATION_VERSION: i64 = 1039;
/// Version of the first migration of this build's release line (line 3):
/// the first migration after the chain of the deploy point
/// `durable-execution-checkpoint-1`, whose chain ends at 1029 on line 2. A
/// database that holds this migration is past the line before this build's,
/// so every migration from it to [`RUN_ACTION_RECORDS_MIGRATION_VERSION`] runs only
/// inside the advance to line 3. The run-table migration
/// ([`RUN_TABLES_MIGRATION_VERSION`]) is a later migration of the line.
pub(crate) const RELEASE_LINE_START_MIGRATION_VERSION: i64 = HISTORY_LEAF_LOSSES_MIGRATION_VERSION;

/// The files of `core/migrations/`, one per migration after the baseline,
/// in apply order: the version of the migration, the file name and the text.
/// The core includes them by relative path and keeps no copy. A file added to
/// the folder without a line here fails
/// `later_migration_list_is_the_whole_folder`.
pub(crate) const LATER_MIGRATION_FILES: [(i64, &str, &str); 39] = [
    (
        LIFECYCLE_RECORD_MIGRATION_VERSION,
        "1001_lifecycle_record.sql",
        include_str!("../../migrations/1001_lifecycle_record.sql"),
    ),
    (
        START_COMMAND_FINGERPRINT_MIGRATION_VERSION,
        "1002_workflow_start_command_fingerprint.sql",
        include_str!("../../migrations/1002_workflow_start_command_fingerprint.sql"),
    ),
    (
        ATTEMPT_CANCELLED_MIGRATION_VERSION,
        "1003_attempt_cancelled.sql",
        include_str!("../../migrations/1003_attempt_cancelled.sql"),
    ),
    (
        WORKER_PROFILE_NAME_MIGRATION_VERSION,
        "1004_worker_profile_name.sql",
        include_str!("../../migrations/1004_worker_profile_name.sql"),
    ),
    (
        CLAIM_GENERATION_BY_STATUS_MIGRATION_VERSION,
        "1005_claim_generation_by_status.sql",
        include_str!("../../migrations/1005_claim_generation_by_status.sql"),
    ),
    (
        TYPESCRIPT_CLIENT_FAMILY_MIGRATION_VERSION,
        "1006_typescript_client_family.sql",
        include_str!("../../migrations/1006_typescript_client_family.sql"),
    ),
    (
        SUB_WORKFLOW_FAILED_CODE_MIGRATION_VERSION,
        "1007_sub_workflow_failed_code.sql",
        include_str!("../../migrations/1007_sub_workflow_failed_code.sql"),
    ),
    (
        RETRY_POLICY_KEYS_AND_CUSTOM_CATEGORY_MIGRATION_VERSION,
        "1008_retry_policy_keys_and_custom_category.sql",
        include_str!("../../migrations/1008_retry_policy_keys_and_custom_category.sql"),
    ),
    (
        OUTPUTLESS_PLAIN_RESULT_MIGRATION_VERSION,
        "1009_outputless_plain_result.sql",
        include_str!("../../migrations/1009_outputless_plain_result.sql"),
    ),
    (
        TERMINALIZATION_MISS_CLAIM_GENERATION_MIGRATION_VERSION,
        "1010_terminalization_miss_claim_generation.sql",
        include_str!("../../migrations/1010_terminalization_miss_claim_generation.sql"),
    ),
    (
        RUN_CLAIM_STATES_MIGRATION_VERSION,
        "1011_run_claim_states.sql",
        include_str!("../../migrations/1011_run_claim_states.sql"),
    ),
    (
        RELEASE_LINE_MIGRATION_VERSION,
        "1012_release_line.sql",
        include_str!("../../migrations/1012_release_line.sql"),
    ),
    (
        INSTALLATION_MIGRATION_VERSION,
        "1013_installation.sql",
        include_str!("../../migrations/1013_installation.sql"),
    ),
    (
        KEY_HORIZON_MIGRATION_VERSION,
        "1014_key_horizon.sql",
        include_str!("../../migrations/1014_key_horizon.sql"),
    ),
    (
        KEY_HORIZON_VALIDATE_MIGRATION_VERSION,
        "1015_key_horizon_validate.sql",
        include_str!("../../migrations/1015_key_horizon_validate.sql"),
    ),
    (
        RELEASE_UNSTARTED_ATTEMPT_MIGRATION_VERSION,
        "1016_release_unstarted_attempt.sql",
        include_str!("../../migrations/1016_release_unstarted_attempt.sql"),
    ),
    (
        WORKFLOW_SETTLE_ENDED_NODE_MIGRATION_VERSION,
        "1017_workflow_settle_ended_node.sql",
        include_str!("../../migrations/1017_workflow_settle_ended_node.sql"),
    ),
    (
        START_REFUSAL_MIGRATION_VERSION,
        "1018_start_refusal.sql",
        include_str!("../../migrations/1018_start_refusal.sql"),
    ),
    (
        SEND_IN_MIGRATION_VERSION,
        "1019_send_in.sql",
        include_str!("../../migrations/1019_send_in.sql"),
    ),
    (
        WORKER_CAPABILITIES_MIGRATION_VERSION,
        "1020_worker_capabilities.sql",
        include_str!("../../migrations/1020_worker_capabilities.sql"),
    ),
    (
        RERUN_IN_MIGRATION_VERSION,
        "1021_rerun_in.sql",
        include_str!("../../migrations/1021_rerun_in.sql"),
    ),
    (
        RERUN_IN_VALIDATE_MIGRATION_VERSION,
        "1022_rerun_in_validate.sql",
        include_str!("../../migrations/1022_rerun_in_validate.sql"),
    ),
    (
        HISTORY_LEAF_DETACHED_MIGRATION_VERSION,
        "1023_history_leaf_detached.sql",
        include_str!("../../migrations/1023_history_leaf_detached.sql"),
    ),
    (
        ADVANCE_SELF_HEALING_MIGRATION_VERSION,
        "1024_advance_self_healing.sql",
        include_str!("../../migrations/1024_advance_self_healing.sql"),
    ),
    (
        ADVANCE_SELF_HEALING_VALIDATE_MIGRATION_VERSION,
        "1025_advance_self_healing_validate.sql",
        include_str!("../../migrations/1025_advance_self_healing_validate.sql"),
    ),
    (
        CLAIM_LOCAL_TAKEN_MIGRATION_VERSION,
        "1026_claim_local_taken.sql",
        include_str!("../../migrations/1026_claim_local_taken.sql"),
    ),
    (
        COMMIT_WAITS_FOR_REPLICATION_MIGRATION_VERSION,
        "1027_commit_waits_for_replication.sql",
        include_str!("../../migrations/1027_commit_waits_for_replication.sql"),
    ),
    (
        SCHEDULE_REFUSED_FIRES_MIGRATION_VERSION,
        "1028_schedule_refused_fires.sql",
        include_str!("../../migrations/1028_schedule_refused_fires.sql"),
    ),
    (
        COMMAND_READ_WAITS_FOR_A_FOUND_COMMIT_MIGRATION_VERSION,
        "1029_command_read_waits_for_a_found_commit.sql",
        include_str!("../../migrations/1029_command_read_waits_for_a_found_commit.sql"),
    ),
    (
        HISTORY_LEAF_LOSSES_MIGRATION_VERSION,
        "1030_history_leaf_losses.sql",
        include_str!("../../migrations/1030_history_leaf_losses.sql"),
    ),
    (
        HISTORY_READERS_REFUSE_A_MISSING_LEAF_MIGRATION_VERSION,
        "1031_history_readers_refuse_a_missing_leaf.sql",
        include_str!("../../migrations/1031_history_readers_refuse_a_missing_leaf.sql"),
    ),
    (
        WORKFLOW_CHILD_STARTS_DEFER_MIGRATION_VERSION,
        "1032_workflow_child_starts_defer.sql",
        include_str!("../../migrations/1032_workflow_child_starts_defer.sql"),
    ),
    (
        NO_CAPABLE_WORKER_GRACE_MIGRATION_VERSION,
        "1033_no_capable_worker_grace.sql",
        include_str!("../../migrations/1033_no_capable_worker_grace.sql"),
    ),
    (
        NOTICES_AFTER_THE_COMMIT_MIGRATION_VERSION,
        "1034_notices_after_the_commit.sql",
        include_str!("../../migrations/1034_notices_after_the_commit.sql"),
    ),
    (
        RUN_TABLES_MIGRATION_VERSION,
        "1035_run_tables.sql",
        include_str!("../../migrations/1035_run_tables.sql"),
    ),
    (
        RUN_FUNCTION_NAMES_MIGRATION_VERSION,
        "1036_run_function_names.sql",
        include_str!("../../migrations/1036_run_function_names.sql"),
    ),
    (
        TASK_ORIGIN_MIGRATION_VERSION,
        "1037_task_origin.sql",
        include_str!("../../migrations/1037_task_origin.sql"),
    ),
    (
        ALLOW_FAILED_ONLY_MIGRATION_VERSION,
        "1038_allow_failed_only.sql",
        include_str!("../../migrations/1038_allow_failed_only.sql"),
    ),
    (
        RUN_ACTION_RECORDS_MIGRATION_VERSION,
        "1039_run_action_records.sql",
        include_str!("../../migrations/1039_run_action_records.sql"),
    ),
];

/// Every SQL file of the embedded chain, in run order, with the version of
/// its migration: the files of migration 1000
/// ([`BASELINE_SQL_FILE_TEXTS`]), then the file of each later migration
/// ([`LATER_MIGRATION_FILES`]). The text of one migration is its files,
/// concatenated in this order with no separator. A test harness installs
/// the schema of this build by running every text in this order; the
/// Python package reads the list through `horsies._core`
/// (`migration_sql_files`). Pure.
pub fn migration_sql_file_texts() -> Vec<(i64, &'static str, &'static str)> {
    BASELINE_SQL_FILE_TEXTS
        .iter()
        .map(|(name, text)| (BASELINE_MIGRATION_VERSION, *name, *text))
        .chain(LATER_MIGRATION_FILES.iter().copied())
        .chain(FAULT_HARNESS_MIGRATION.as_ref().map(|migration| {
            (
                migration.version,
                migration.script.name(),
                migration.script.sql(),
            )
        }))
        .collect()
}

/// The tables file of the baseline.
#[cfg(test)]
pub(crate) const BASELINE_TABLES_SQL: &str = include_str!("../../baseline/0001_tables.sql");
/// The interim functions file of the baseline.
#[cfg(test)]
pub(crate) const BASELINE_INTERIM_FUNCTIONS_SQL: &str =
    include_str!("../../baseline/0003_interim_functions.sql");

/// Bytes of a SHA-384 checksum.
const CHECKSUM_BYTES: usize = 48;

/// Whether the transaction of a migration also writes this client's family
/// row. The install decides it from the families that the migrations of the
/// chain admit ([`family_row_at`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FamilyRow {
    /// After the text and the bookkeeping row, the transaction writes the
    /// row of this family when the table has none ([`RECORD_CLIENT_FAMILY`]).
    Written(ClientFamily),
    /// The transaction writes no family row.
    NotWritten,
}

/// The family row of the transaction of the migration at `position` of
/// `chain`, in the install of a client of family `own`. Pure.
///
/// One rule for every client family: the transaction of the first migration
/// of `chain` whose `admitted_families` holds `own` writes the row, after
/// the text that makes the CHECK `horsies_client_family_family_known` admit
/// the value; no other transaction writes it. So the row commits with that
/// migration, or neither commits.
///
/// No transaction writes the row when `chain` has no such migration (the
/// chain of an earlier build), or when an install applies `chain` from a
/// later position (a database that passed that migration with no row): the
/// install then writes the row after the chain (`CompleteInstall`).
fn family_row_at(chain: &[EmbeddedMigration], position: usize, own: ClientFamily) -> FamilyRow {
    let first_admitting = chain
        .iter()
        .position(|migration| migration.admitted_families.contains(&own));
    match first_admitting {
        Some(admitting) if admitting == position => FamilyRow::Written(own),
        Some(_) | None => FamilyRow::NotWritten,
    }
}

/// Whether the transaction of a migration also writes the release line
/// row. The install decides it from the position of the migration in the
/// chain that it applies and from the read of the stored line under the
/// install lock ([`line_settle_at`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LineSettle {
    /// After the family row, the transaction writes the first row `SETTLED`
    /// at this line when the table holds none ([`SETTLE_FIRST_LINE`]).
    FirstLine(ReleaseLine),
    /// After the family row, the transaction settles the advance that
    /// migrates to this line ([`SETTLE_LINE_ADVANCE`]).
    Advance(ReleaseLine),
    /// The transaction writes no release line row.
    NotWritten,
}

/// Which settle the last migration of an install carries, from the read of
/// the stored line under the install lock ([`check_line_under_lock`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ChainSettle {
    /// The first row, settled at this line, when the table holds none: an
    /// install at the first operation of a process, or an upgrade into a
    /// database with no line or at its own line.
    FirstLine(ReleaseLine),
    /// The settle of the advance that migrates to this line: an upgrade
    /// that found `MIGRATING` to its own line.
    Advance(ReleaseLine),
}

/// What the read of the stored line under the install lock admits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum InstallLineRule {
    /// The install at the first operation of a process in this role: the
    /// decision of the first operation ([`line_verdict_under_install_lock`]).
    FirstOperation(LineRole),
    /// The install of `horsies upgrade` of this build
    /// ([`upgrade_settle_under_install_lock`]): it also installs into a
    /// schema before the release line, and runs the advance migrations of
    /// `MIGRATING` to its own line.
    Upgrade,
}

/// The release line row of the transaction of the migration at `position`
/// of `chain`, for the settle `settle` of the install. Pure.
///
/// - [`ChainSettle::FirstLine`]: the transaction of the last migration of
///   `chain` writes the row, when migration 1012 (the one that creates the
///   table) is at or before it; no other transaction writes it. So a
///   database that an install brought to the end of the chain holds the line
///   of the installing build, the line commits with the last migration, and
///   a database whose install stopped after migration 1012 holds no row
///   until the next install reaches the end of the chain. A chain that ends
///   before migration 1012 writes no row.
/// - [`ChainSettle::Advance`]: the transaction of the last migration of
///   `chain` settles the advance, so the settled line, the fence and the
///   schema of the line commit together.
fn line_settle_at(chain: &[EmbeddedMigration], position: usize, settle: ChainSettle) -> LineSettle {
    let last = position + 1 == chain.len();
    match settle {
        ChainSettle::Advance(to) => match last {
            true => LineSettle::Advance(to),
            false => LineSettle::NotWritten,
        },
        ChainSettle::FirstLine(own) => {
            let creates_the_table = chain
                .iter()
                .position(|migration| migration.version == RELEASE_LINE_MIGRATION_VERSION);
            match creates_the_table {
                Some(creating) if creating <= position && last => LineSettle::FirstLine(own),
                Some(_) | None => LineSettle::NotWritten,
            }
        }
    }
}

/// The first transaction of an apply of the chain.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FirstTransaction {
    /// The apply starts at migration 1000 (position 0), so the database has
    /// no bookkeeping table: a first install. Its first transaction runs the
    /// positions `0..end`, migrations 1000 through 1012, which creates the
    /// release line table. A first install that stops leaves an empty
    /// database, or the release line table, and never a horsies schema
    /// without it: the stored state of a build before the release line,
    /// or of a first `horsies upgrade` from one that stopped.
    ThroughReleaseLine { end: usize },
    /// The apply starts after migration 1000, or the chain does not hold
    /// migration 1012 (the chain of a build before the release line): each
    /// migration runs in a transaction of its own.
    OneMigration,
}

/// The [`FirstTransaction`] of an apply of `chain` from position `first`.
/// Pure.
fn first_transaction(chain: &[EmbeddedMigration], first: usize) -> FirstTransaction {
    let creating = chain
        .iter()
        .position(|migration| migration.version == RELEASE_LINE_MIGRATION_VERSION);
    match (first, creating) {
        (0, Some(creating)) => FirstTransaction::ThroughReleaseLine { end: creating + 1 },
        (_, Some(_) | None) => FirstTransaction::OneMigration,
    }
}

/// The transactions of an apply of `chain` from position `first`, in
/// order: one range of chain positions per transaction. The first is
/// [`first_transaction`]; each later migration runs in a transaction of its
/// own. No range when `first` is at or after the end of `chain`. Pure.
///
/// # Panics
///
/// When a migration of a transaction that runs more than one migration
/// declares index steps: they run outside a transaction, before and after
/// the transaction of their migration. The migrations of the embedded chain
/// through 1012 declare none (the assertion after this function).
fn chain_transactions(chain: &[EmbeddedMigration], first: usize) -> Vec<Range<usize>> {
    match first_transaction(chain, first) {
        FirstTransaction::ThroughReleaseLine { end } => {
            let shared = &chain[..end];
            assert!(
                shared.iter().all(declares_no_index_step),
                "a migration of the first transaction of a first install (migrations 1000 \
                 through 1012) declares index steps, which run outside a transaction",
            );
            std::iter::once(0..end)
                .chain(one_migration_each(end, chain.len()))
                .collect()
        }
        FirstTransaction::OneMigration => one_migration_each(first, chain.len()).collect(),
    }
}

/// One transaction for each position from `from` up to `to` (not
/// included). Pure.
fn one_migration_each(from: usize, to: usize) -> impl Iterator<Item = Range<usize>> {
    (from..to).map(|position| position..position + 1)
}

/// Whether `migration` declares no exact and no retired index. Pure.
fn declares_no_index_step(migration: &EmbeddedMigration) -> bool {
    migration.exact_indexes.is_empty() && migration.retired_indexes.is_empty()
}

/// Whether the migrations of [`MIGRATION_SOURCES`] from 1000 through 1012
/// declare no index step, and 1012 is in the chain: the first transaction
/// of a first install runs them ([`FirstTransaction::ThroughReleaseLine`]).
const fn first_install_declares_no_index_step() -> bool {
    let mut position = 0;
    while position < MIGRATION_SOURCES.len() {
        let source = &MIGRATION_SOURCES[position];
        let steps = !source.exact_indexes.is_empty() || !source.retired_indexes.is_empty();
        match (steps, source.version == RELEASE_LINE_MIGRATION_VERSION) {
            (true, _) => return false,
            (false, true) => return true,
            (false, false) => position += 1,
        }
    }
    false
}

const _: () = assert!(first_install_declares_no_index_step());

/// What the newest migration of a schema with the migration bookkeeping
/// table and no release line table says about the install that left it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SchemaEndBeforeTheLine {
    /// A release before the release line applies the migration, or this
    /// build's chain does not hold it before migration 1012: a database of
    /// a release, or one that no install of this build's chain explains.
    /// Only `horsies upgrade` installs into it.
    AReleaseApplies,
    /// A migration of this build's chain after
    /// [`NEWEST_MIGRATION_OF_A_RELEASE_BEFORE_THE_LINE`] and before migration
    /// 1012 ([`migrations_only_a_chain_with_the_line_applies`]): no release
    /// applies it. A first install of this build commits migrations 1000
    /// through 1012 in one transaction ([`chain_transactions`]), so the
    /// schema is a first `horsies upgrade` from a release before the release
    /// line that stopped after this migration committed.
    FirstUpgradeStopped,
}

/// The migrations of `chain` that no release before the release line
/// applies and that run before the release line table exists: after
/// [`NEWEST_MIGRATION_OF_A_RELEASE_BEFORE_THE_LINE`] and before
/// [`RELEASE_LINE_MIGRATION_VERSION`], in chain order. Migrations 1010 and
/// 1011 of the embedded chain. Pure.
pub(crate) fn migrations_only_a_chain_with_the_line_applies(
    chain: &[EmbeddedMigration],
) -> impl Iterator<Item = i64> + '_ {
    chain
        .iter()
        .map(|migration| migration.version)
        .filter(|version| {
            *version > NEWEST_MIGRATION_OF_A_RELEASE_BEFORE_THE_LINE
                && *version < RELEASE_LINE_MIGRATION_VERSION
        })
}

/// The [`SchemaEndBeforeTheLine`] of a schema with no release line table
/// whose newest migration recorded as succeeded is `newest`, for this
/// build's `chain`. Pure.
pub(crate) fn schema_end_before_the_line(
    chain: &[EmbeddedMigration],
    newest: i64,
) -> SchemaEndBeforeTheLine {
    match migrations_only_a_chain_with_the_line_applies(chain).any(|version| version == newest) {
        true => SchemaEndBeforeTheLine::FirstUpgradeStopped,
        false => SchemaEndBeforeTheLine::AReleaseApplies,
    }
}

/// Whether the transaction of a migration publishes the history readers
/// (`horsies_publish_history_readers`, baseline `0008`) after its text.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ReaderPublication {
    /// The transaction publishes the readers after the text, so the readers
    /// of a recorded version are the readers of its text. Migration 1000
    /// creates the leaf catalog, the static forever leaf and the publication
    /// function, so a recorded version 1000 always has them. Migration 1031
    /// changes the rendered text of the readers (renderer version 3), so its
    /// readers refuse a missing leaf from its commit on, before any coverage
    /// pass. Migration 1037 changes the columns that the provenance reader
    /// returns and drops it; its transaction publishes the readers again.
    PublishedWithMigration,
    /// The migration does not change the readers or what they read.
    NotPublished,
}

/// How a migration locks the tables that a live worker reads and writes.
/// Each migration of the chain declares one ([`MigrationSource::locking`]).
///
/// The rule is about what the text does to a table that exists before the
/// migration, not about the size of the table: a full read of a table under
/// ACCESS EXCLUSIVE is `Exclusive` also when the table holds one row.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MigrationLocking {
    /// Changes that hold ACCESS EXCLUSIVE on an existing table only for a
    /// catalog change (a nullable column with no default, or a column with
    /// a constant default, which PostgreSQL 11 and later keep in the
    /// catalog with no rewrite and no scan; a function replaced or added; a
    /// new table), and concurrent index steps. Runs
    /// beside live workers; each lock wait of its transaction is at most
    /// the online lock wait ([`online_lock_wait`]).
    Online,
    /// A table rewrite, or a full read of an existing table under ACCESS
    /// EXCLUSIVE: a CHECK added and validated in one transaction (a CHECK
    /// added `NOT VALID` and validated in the same transaction is read
    /// under the ACCESS EXCLUSIVE lock of the ADD, which the transaction
    /// keeps). A new one is a contract change, so it runs only inside a
    /// release line advance; each lock wait of its transaction is at most
    /// the installer's caller work bound ([`exclusive_lock_wait`]).
    Exclusive,
}

/// Whether a build of the release line before a migration keeps working on
/// the database that the migration leaves. Each migration of the chain
/// declares one ([`MigrationSource::contract`]); the lock mode is a separate
/// fact ([`MigrationLocking`]).
///
/// The value comes from the migration header and, for a released
/// migration, from its release notes. Pinned for each migration by
/// `each_migration_declares_its_contract_change`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ContractChange {
    /// A build of the line before the migration reads and writes the
    /// migrated database as before: the migration adds a table, a column
    /// that no write of the earlier build must name, or a function, replaces
    /// a function with the same argument list and result, or validates a
    /// constraint that is already in force for new rows.
    Compatible,
    /// A build of the line before the migration fails or is refused on the
    /// migrated database: the migration drops or renames a function form, a
    /// row type, a channel or a call value that an earlier build uses, adds
    /// a constraint to an existing table, or changes the form of stored
    /// values. It runs only inside a release line advance. The migrations of
    /// 0.8.1 and 0.8.2 (1001 to 1009) were released as stop-all upgrades, the
    /// form of an advance before the release line existed. A migration of a
    /// new release line that no deploy point of the line before holds (1030
    /// to 1034, from [`RELEASE_LINE_START_MIGRATION_VERSION`]) is
    /// `NeedsAdvance` too: it runs in the advance to its line.
    NeedsAdvance,
}

/// Where a pending migration may run, from its lock mode and its contract
/// change ([`advance_rule`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AdvanceRule {
    /// At every stage of the stored release line, beside live workers of
    /// this build's line.
    AnyStage,
    /// Only where the stored line is not settled at this build's own line
    /// ([`advance_admission`]).
    OnlyInAnAdvance,
}

/// The [`AdvanceRule`] of a migration that locks as `locking` and changes
/// the contract as `contract`: an `Exclusive` lock or a `NeedsAdvance`
/// contract change runs only inside an advance. Pure.
fn advance_rule(locking: MigrationLocking, contract: ContractChange) -> AdvanceRule {
    match (locking, contract) {
        (MigrationLocking::Online, ContractChange::Compatible) => AdvanceRule::AnyStage,
        (MigrationLocking::Online, ContractChange::NeedsAdvance) => AdvanceRule::OnlyInAnAdvance,
        (
            MigrationLocking::Exclusive,
            ContractChange::Compatible | ContractChange::NeedsAdvance,
        ) => AdvanceRule::OnlyInAnAdvance,
    }
}

/// One migration of the embedded chain, as written in the source.
struct MigrationSource {
    version: i64,
    description: &'static str,
    script: SqlScript,
    /// How the text locks the existing tables. Pinned for each migration by
    /// `each_migration_declares_how_it_locks`.
    locking: MigrationLocking,
    /// Whether a build of the line before the migration keeps working on the
    /// migrated database.
    contract: ContractChange,
    /// The client families whose value the CHECK
    /// `horsies_client_family_family_known` admits from this migration on
    /// and not before it: the families that the text of this migration adds
    /// to the CHECK. Each client family is in the list of one migration of
    /// the chain. The install writes the family row of a client in the
    /// transaction of this migration ([`family_row_at`]).
    admitted_families: &'static [ClientFamily],
    readers: ReaderPublication,
    /// The indexes that the migration gives their declared form outside a
    /// transaction, before its transaction ([`install_exact_indexes`]). The
    /// columns they read exist before the migration: a migration that adds
    /// a column and indexes it is two migrations.
    exact_indexes: &'static [ExactIndex],
    /// The indexes that the migration retires, dropped outside a transaction
    /// after its bookkeeping row commits ([`remove_retired_indexes`]).
    retired_indexes: &'static [RetiredIndex],
}

/// The embedded chain, in apply order: the baseline, then the migrations of
/// [`LATER_MIGRATION_FILES`]. The Python client installs through the core,
/// so both clients apply the same chain.
const MIGRATION_SOURCES: [MigrationSource; 40] = [
    // The baseline creates horsies_client_family with the CHECK
    // horsies_client_family_family_known: family IN ('PYTHON', 'RUST')
    // (baseline `0001_tables.sql`). Online: it runs on an empty database
    // only, so it changes no existing table.
    MigrationSource {
        version: BASELINE_MIGRATION_VERSION,
        description: "baseline",
        script: SqlScript::new("migration_1000_baseline", BASELINE_SQL),
        admitted_families: &[ClientFamily::Python, ClientFamily::Rust],
        readers: ReaderPublication::PublishedWithMigration,
        locking: MigrationLocking::Online,
        contract: ContractChange::Compatible,
        exact_indexes: &[],
        retired_indexes: &[],
    },
    // The new columns are nullable and the new constraints on the existing
    // tables are CHECKs. The indexes that the migration builds are on its new
    // table, which no other session can write before the commit, so they are
    // built in the migration transaction: no exact or retired index step.
    // Exclusive: each new CHECK reads horsies_tasks and horsies_task_attempts
    // under ACCESS EXCLUSIVE.
    MigrationSource {
        version: LATER_MIGRATION_FILES[0].0,
        description: "lifecycle record",
        script: SqlScript::new(
            "migration_1001_lifecycle_record",
            LATER_MIGRATION_FILES[0].2,
        ),
        admitted_families: &[],
        readers: ReaderPublication::NotPublished,
        locking: MigrationLocking::Exclusive,
        contract: ContractChange::NeedsAdvance,
        exact_indexes: &[],
        retired_indexes: &[],
    },
    // The new columns are nullable and the new constraint is a CHECK. The
    // migration builds no index: the start reads the workflow row by its
    // primary key. Exclusive: the new CHECK reads horsies_workflows under
    // ACCESS EXCLUSIVE.
    MigrationSource {
        version: LATER_MIGRATION_FILES[1].0,
        description: "workflow start command fingerprint",
        script: SqlScript::new(
            "migration_1002_workflow_start_command_fingerprint",
            LATER_MIGRATION_FILES[1].2,
        ),
        admitted_families: &[],
        readers: ReaderPublication::NotPublished,
        locking: MigrationLocking::Exclusive,
        contract: ContractChange::NeedsAdvance,
        exact_indexes: &[],
        retired_indexes: &[],
    },
    // The migration adds no column and builds no index: it replaces two CHECKs
    // of horsies_task_attempts and the function horsies_cancel_task, and adds
    // the read horsies_cancelled_runs. Exclusive: each new CHECK reads
    // horsies_task_attempts under ACCESS EXCLUSIVE.
    MigrationSource {
        version: LATER_MIGRATION_FILES[2].0,
        description: "attempt cancelled",
        script: SqlScript::new(
            "migration_1003_attempt_cancelled",
            LATER_MIGRATION_FILES[2].2,
        ),
        admitted_families: &[],
        readers: ReaderPublication::NotPublished,
        locking: MigrationLocking::Exclusive,
        contract: ContractChange::NeedsAdvance,
        exact_indexes: &[],
        retired_indexes: &[],
    },
    // The new column is nullable and the new constraint is a CHECK. The
    // migration builds no index: the reads take a snapshot by its worker and
    // its time. Exclusive: the new CHECK reads horsies_worker_states under
    // ACCESS EXCLUSIVE.
    MigrationSource {
        version: LATER_MIGRATION_FILES[3].0,
        description: "worker profile name",
        script: SqlScript::new(
            "migration_1004_worker_profile_name",
            LATER_MIGRATION_FILES[3].2,
        ),
        admitted_families: &[],
        readers: ReaderPublication::NotPublished,
        locking: MigrationLocking::Exclusive,
        contract: ContractChange::NeedsAdvance,
        exact_indexes: &[],
        retired_indexes: &[],
    },
    // The migration adds no column and builds no index: it adds one CHECK to
    // horsies_tasks. A CLAIMED or RUNNING row with no claim generation stops
    // it with SQLSTATE 23514, and nothing of it stays. Exclusive: the row
    // check and the new CHECK read horsies_tasks under ACCESS EXCLUSIVE.
    MigrationSource {
        version: LATER_MIGRATION_FILES[4].0,
        description: "claim generation by status",
        script: SqlScript::new(
            "migration_1005_claim_generation_by_status",
            LATER_MIGRATION_FILES[4].2,
        ),
        admitted_families: &[],
        readers: ReaderPublication::NotPublished,
        locking: MigrationLocking::Exclusive,
        contract: ContractChange::NeedsAdvance,
        exact_indexes: &[],
        retired_indexes: &[],
    },
    // The migration adds no column and builds no index: it replaces the CHECK
    // of horsies_client_family with family IN ('PYTHON', 'RUST',
    // 'TYPESCRIPT'). Its text does not write or change the family row.
    // Exclusive: the new CHECK reads horsies_client_family (one row at most)
    // under ACCESS EXCLUSIVE.
    MigrationSource {
        version: LATER_MIGRATION_FILES[5].0,
        description: "typescript client family",
        script: SqlScript::new(
            "migration_1006_typescript_client_family",
            LATER_MIGRATION_FILES[5].2,
        ),
        admitted_families: &[ClientFamily::TypeScript],
        readers: ReaderPublication::NotPublished,
        locking: MigrationLocking::Exclusive,
        contract: ContractChange::NeedsAdvance,
        exact_indexes: &[],
        retired_indexes: &[],
    },
    // The migration adds no column and builds no index: it replaces
    // horsies_task_error_envelope and horsies_workflow_child_node_result in
    // place, with the code text SUB_WORKFLOW_FAILED. It writes no row.
    // Online: no table lock.
    MigrationSource {
        version: LATER_MIGRATION_FILES[6].0,
        description: "sub-workflow failed code",
        script: SqlScript::new(
            "migration_1007_sub_workflow_failed_code",
            LATER_MIGRATION_FILES[6].2,
        ),
        admitted_families: &[],
        readers: ReaderPublication::NotPublished,
        locking: MigrationLocking::Online,
        contract: ContractChange::NeedsAdvance,
        exact_indexes: &[],
        retired_indexes: &[],
    },
    // The migration adds no column, builds no index and changes no CHECK: it
    // replaces nine functions in place (each keeps its argument list and its
    // result), and it writes no row. Online: no table lock.
    MigrationSource {
        version: LATER_MIGRATION_FILES[7].0,
        description: "retry policy keys and custom category",
        script: SqlScript::new(
            "migration_1008_retry_policy_keys_and_custom_category",
            LATER_MIGRATION_FILES[7].2,
        ),
        admitted_families: &[],
        readers: ReaderPublication::NotPublished,
        locking: MigrationLocking::Online,
        contract: ContractChange::NeedsAdvance,
        exact_indexes: &[],
        retired_indexes: &[],
    },
    // The migration adds no column, builds no index and changes no CHECK: it
    // replaces four functions in place, drops
    // horsies_workflow_outputless_result and writes no row. Online: no
    // table lock.
    MigrationSource {
        version: LATER_MIGRATION_FILES[8].0,
        description: "outputless plain result",
        script: SqlScript::new(
            "migration_1009_outputless_plain_result",
            LATER_MIGRATION_FILES[8].2,
        ),
        admitted_families: &[],
        readers: ReaderPublication::NotPublished,
        locking: MigrationLocking::Online,
        contract: ContractChange::NeedsAdvance,
        exact_indexes: &[],
        retired_indexes: &[],
    },
    // The migration adds no column, builds no index and changes no CHECK: it
    // replaces horsies_terminalization_miss in place and writes no row.
    // Online: no table lock.
    MigrationSource {
        version: LATER_MIGRATION_FILES[9].0,
        description: "terminalization miss claim generation",
        script: SqlScript::new(
            "migration_1010_terminalization_miss_claim_generation",
            LATER_MIGRATION_FILES[9].2,
        ),
        admitted_families: &[],
        readers: ReaderPublication::NotPublished,
        locking: MigrationLocking::Online,
        contract: ContractChange::Compatible,
        exact_indexes: &[],
        retired_indexes: &[],
    },
    // The migration adds no column, builds no index and changes no CHECK: it
    // adds one function, horsies_run_claim_states, and writes no row.
    // Online: no table lock.
    MigrationSource {
        version: LATER_MIGRATION_FILES[10].0,
        description: "run claim states",
        script: SqlScript::new(
            "migration_1011_run_claim_states",
            LATER_MIGRATION_FILES[10].2,
        ),
        admitted_families: &[],
        readers: ReaderPublication::NotPublished,
        locking: MigrationLocking::Online,
        contract: ContractChange::Compatible,
        exact_indexes: &[],
        retired_indexes: &[],
    },
    // The migration builds no index and publishes no reader. It creates the
    // one-row table horsies_release_line with no row (the install writes the
    // row in the transaction of the last migration it applies:
    // `line_settle_at`), adds four nullable columns and three CHECKs (NOT
    // VALID, then validated) to horsies_worker_liveness, adds the functions
    // of the line, and replaces horsies_take_worker_liveness,
    // horsies_unheld_worker_owners and the seven producer functions with new
    // signatures (DROP, then CREATE). Exclusive: the validation of the three
    // CHECKs reads horsies_worker_liveness under the ACCESS EXCLUSIVE lock of
    // the ADD COLUMN.
    MigrationSource {
        version: LATER_MIGRATION_FILES[11].0,
        description: "release line",
        script: SqlScript::new("migration_1012_release_line", LATER_MIGRATION_FILES[11].2),
        admitted_families: &[],
        readers: ReaderPublication::NotPublished,
        locking: MigrationLocking::Exclusive,
        contract: ContractChange::NeedsAdvance,
        exact_indexes: &[],
        retired_indexes: &[],
    },
    // The migration builds no index and publishes no reader. It creates the
    // one-row table horsies_installation, writes its row (an id from
    // gen_random_uuid()), and adds horsies_reset_installation. Online: it
    // changes no existing table.
    MigrationSource {
        version: LATER_MIGRATION_FILES[12].0,
        description: "installation",
        script: SqlScript::new("migration_1013_installation", LATER_MIGRATION_FILES[12].2),
        admitted_families: &[],
        readers: ReaderPublication::NotPublished,
        locking: MigrationLocking::Online,
        contract: ContractChange::Compatible,
        exact_indexes: &[],
        retired_indexes: &[],
    },
    // The migration builds no index, publishes no reader and writes no row.
    // It replaces horsies_key_reservation_claim in place (the window bound)
    // and replaces the CHECK horsies_key_reservations_window_range (dropped,
    // then added NOT VALID; migration 1015 validates it). Online: the DROP
    // and the ADD ... NOT VALID hold ACCESS EXCLUSIVE for a catalog change
    // only; no row is read.
    MigrationSource {
        version: LATER_MIGRATION_FILES[13].0,
        description: "key horizon",
        script: SqlScript::new("migration_1014_key_horizon", LATER_MIGRATION_FILES[13].2),
        admitted_families: &[],
        readers: ReaderPublication::NotPublished,
        locking: MigrationLocking::Online,
        contract: ContractChange::NeedsAdvance,
        exact_indexes: &[],
        retired_indexes: &[],
    },
    // The migration builds no index, publishes no reader and writes no row.
    // It validates the CHECK horsies_key_reservations_window_range of
    // migration 1014, in its own transaction. Online: VALIDATE CONSTRAINT
    // reads the rows under SHARE UPDATE EXCLUSIVE, which keyed sends pass.
    MigrationSource {
        version: LATER_MIGRATION_FILES[14].0,
        description: "key horizon validate",
        script: SqlScript::new(
            "migration_1015_key_horizon_validate",
            LATER_MIGRATION_FILES[14].2,
        ),
        admitted_families: &[],
        readers: ReaderPublication::NotPublished,
        locking: MigrationLocking::Online,
        contract: ContractChange::Compatible,
        exact_indexes: &[],
        retired_indexes: &[],
    },
    // The migration adds no column, builds no index and changes no CHECK: it
    // adds one function, horsies_release_unstarted_attempt, and writes no
    // row. Online: no table lock.
    MigrationSource {
        version: LATER_MIGRATION_FILES[15].0,
        description: "release unstarted attempt",
        script: SqlScript::new(
            "migration_1016_release_unstarted_attempt",
            LATER_MIGRATION_FILES[15].2,
        ),
        admitted_families: &[],
        readers: ReaderPublication::NotPublished,
        locking: MigrationLocking::Online,
        contract: ContractChange::Compatible,
        exact_indexes: &[],
        retired_indexes: &[],
    },
    // The migration adds no column, builds no index and changes no CHECK: it
    // adds one function, horsies_workflow_settle_ended_node, replaces four
    // functions in place with their arguments and results, and writes no
    // row. Online: no table lock.
    MigrationSource {
        version: LATER_MIGRATION_FILES[16].0,
        description: "workflow settle ended node",
        script: SqlScript::new(
            "migration_1017_workflow_settle_ended_node",
            LATER_MIGRATION_FILES[16].2,
        ),
        admitted_families: &[],
        readers: ReaderPublication::NotPublished,
        locking: MigrationLocking::Online,
        contract: ContractChange::Compatible,
        exact_indexes: &[],
        retired_indexes: &[],
    },
    // The migration adds no column, builds no index and changes no CHECK: it
    // replaces horsies_finish_failed_attempt in place (the rule CHARGE), adds
    // horsies_charge_refused_start, and drops and adds
    // horsies_release_unstarted_attempt with its reclaim delay. It writes no
    // row. Online: no table lock.
    MigrationSource {
        version: LATER_MIGRATION_FILES[17].0,
        description: "start refusal",
        script: SqlScript::new("migration_1018_start_refusal", LATER_MIGRATION_FILES[17].2),
        admitted_families: &[],
        readers: ReaderPublication::NotPublished,
        locking: MigrationLocking::Online,
        contract: ContractChange::NeedsAdvance,
        exact_indexes: &[],
        retired_indexes: &[],
    },
    // The migration changes no existing table: it adds the table
    // horsies_command_answers with its index (built in the transaction on
    // the new, empty table) and three functions, replaces
    // horsies_key_reservation_claim in place (the lock of a found
    // reservation), and writes no row. Online: no lock on an existing table;
    // CREATE OR REPLACE FUNCTION locks only the function row of the catalog.
    MigrationSource {
        version: LATER_MIGRATION_FILES[18].0,
        description: "send in",
        script: SqlScript::new("migration_1019_send_in", LATER_MIGRATION_FILES[18].2),
        admitted_families: &[],
        readers: ReaderPublication::NotPublished,
        locking: MigrationLocking::Online,
        contract: ContractChange::Compatible,
        exact_indexes: &[],
        retired_indexes: &[],
    },
    // The migration adds the table horsies_worker_capabilities, three
    // columns to horsies_worker_liveness (two nullable with no default, and
    // draining NOT NULL with the constant default false, which PostgreSQL 11
    // and later keep in the catalog with no rewrite and no scan), and
    // functions; it builds no index and adds no CHECK to an existing table.
    // It replaces horsies_take_worker_liveness, horsies_claim,
    // horsies_claim_candidates and horsies_claim_plan with new signatures
    // (DROP, then CREATE). Online: the ACCESS EXCLUSIVE of the ADD COLUMN is
    // a catalog change only.
    MigrationSource {
        version: LATER_MIGRATION_FILES[19].0,
        description: "worker capabilities",
        script: SqlScript::new(
            "migration_1020_worker_capabilities",
            LATER_MIGRATION_FILES[19].2,
        ),
        admitted_families: &[],
        readers: ReaderPublication::NotPublished,
        locking: MigrationLocking::Online,
        contract: ContractChange::NeedsAdvance,
        exact_indexes: &[],
        retired_indexes: &[],
    },
    // The migration builds no index, publishes no reader and writes no row.
    // It adds the nullable columns answer_detail and source_task_id (no
    // default) to horsies_command_answers, replaces the CHECK
    // horsies_command_answers_answer_shape (dropped, then added NOT VALID;
    // migration 1022 validates it) and adds four functions. Online: the ADD
    // COLUMN, the DROP and the ADD ... NOT VALID hold ACCESS EXCLUSIVE for a
    // catalog change only; no row is read.
    MigrationSource {
        version: LATER_MIGRATION_FILES[20].0,
        description: "rerun in",
        script: SqlScript::new("migration_1021_rerun_in", LATER_MIGRATION_FILES[20].2),
        admitted_families: &[],
        readers: ReaderPublication::NotPublished,
        locking: MigrationLocking::Online,
        contract: ContractChange::NeedsAdvance,
        exact_indexes: &[],
        retired_indexes: &[],
    },
    // The migration builds no index, publishes no reader and writes no row.
    // It validates the CHECK horsies_command_answers_answer_shape of
    // migration 1021, in its own transaction. Online: VALIDATE CONSTRAINT
    // reads the rows under SHARE UPDATE EXCLUSIVE, which writers pass.
    MigrationSource {
        version: LATER_MIGRATION_FILES[21].0,
        description: "rerun in validate",
        script: SqlScript::new(
            "migration_1022_rerun_in_validate",
            LATER_MIGRATION_FILES[21].2,
        ),
        admitted_families: &[],
        readers: ReaderPublication::NotPublished,
        locking: MigrationLocking::Online,
        contract: ContractChange::Compatible,
        exact_indexes: &[],
        retired_indexes: &[],
    },
    // The migration builds no index, publishes no reader and writes no row.
    // It replaces horsies_require_history_leaf in place with its arguments
    // and result. Online: no table lock.
    MigrationSource {
        version: LATER_MIGRATION_FILES[22].0,
        description: "history leaf detached",
        script: SqlScript::new(
            "migration_1023_history_leaf_detached",
            LATER_MIGRATION_FILES[22].2,
        ),
        admitted_families: &[],
        readers: ReaderPublication::NotPublished,
        locking: MigrationLocking::Online,
        contract: ContractChange::Compatible,
        exact_indexes: &[],
        retired_indexes: &[],
    },
    // The migration builds no index, publishes no reader and writes no row.
    // It adds one nullable column (no default) to horsies_release_line,
    // adds the CHECK horsies_release_line_advance_records NOT VALID
    // (migration 1025 validates it), replaces four functions of the line in
    // place and adds three.
    // Online: the ADD COLUMN and the ADD ... NOT VALID hold ACCESS EXCLUSIVE
    // for a catalog change only; no row is read.
    MigrationSource {
        version: LATER_MIGRATION_FILES[23].0,
        description: "advance self healing",
        script: SqlScript::new(
            "migration_1024_advance_self_healing",
            LATER_MIGRATION_FILES[23].2,
        ),
        admitted_families: &[],
        readers: ReaderPublication::NotPublished,
        locking: MigrationLocking::Online,
        contract: ContractChange::NeedsAdvance,
        exact_indexes: &[],
        retired_indexes: &[],
    },
    // The migration builds no index, publishes no reader and writes no row.
    // It validates the CHECK horsies_release_line_advance_records of
    // migration 1024, in its own transaction. Online: VALIDATE CONSTRAINT
    // reads the one row under SHARE UPDATE EXCLUSIVE, which writers pass.
    MigrationSource {
        version: LATER_MIGRATION_FILES[24].0,
        description: "advance self healing validate",
        script: SqlScript::new(
            "migration_1025_advance_self_healing_validate",
            LATER_MIGRATION_FILES[24].2,
        ),
        admitted_families: &[],
        readers: ReaderPublication::NotPublished,
        locking: MigrationLocking::Online,
        contract: ContractChange::Compatible,
        exact_indexes: &[],
        retired_indexes: &[],
    },
    // The migration changes no table, builds no index, publishes no reader
    // and writes no row. It replaces horsies_claim, horsies_claim_candidates
    // and horsies_claim_plan with new signatures (DROP, then CREATE).
    // Online: a function replacement locks only catalog rows.
    MigrationSource {
        version: LATER_MIGRATION_FILES[25].0,
        description: "claim local taken",
        script: SqlScript::new(
            "migration_1026_claim_local_taken",
            LATER_MIGRATION_FILES[25].2,
        ),
        admitted_families: &[],
        readers: ReaderPublication::NotPublished,
        locking: MigrationLocking::Online,
        contract: ContractChange::NeedsAdvance,
        exact_indexes: &[],
        retired_indexes: &[],
    },
    // The migration changes no table, builds no index, publishes no reader
    // and writes no row. It creates horsies_commit_waits_for_replication and
    // replaces ten functions in place (CREATE OR REPLACE, same arguments and
    // result). Online: a function replacement locks only catalog rows.
    MigrationSource {
        version: LATER_MIGRATION_FILES[26].0,
        description: "commit waits for replication",
        script: SqlScript::new(
            "migration_1027_commit_waits_for_replication",
            LATER_MIGRATION_FILES[26].2,
        ),
        admitted_families: &[],
        readers: ReaderPublication::NotPublished,
        locking: MigrationLocking::Online,
        contract: ContractChange::Compatible,
        exact_indexes: &[],
        retired_indexes: &[],
    },
    // The migration adds two nullable columns with no default and no CHECK
    // to horsies_schedule_state; it builds no index, publishes no reader,
    // writes no row and changes no function. Online: ADD COLUMN of a
    // nullable column with no default is a catalog change with no scan.
    MigrationSource {
        version: LATER_MIGRATION_FILES[27].0,
        description: "schedule refused fires",
        script: SqlScript::new(
            "migration_1028_schedule_refused_fires",
            LATER_MIGRATION_FILES[27].2,
        ),
        admitted_families: &[],
        readers: ReaderPublication::NotPublished,
        locking: MigrationLocking::Online,
        contract: ContractChange::Compatible,
        exact_indexes: &[],
        retired_indexes: &[],
    },
    // The migration changes no table, builds no index, publishes no reader
    // and writes no row. It replaces horsies_command_result and
    // horsies_rerun_command_result in place (CREATE OR REPLACE, same
    // arguments and result). Online: a function replacement locks only
    // catalog rows.
    MigrationSource {
        version: LATER_MIGRATION_FILES[28].0,
        description: "command read waits for a found commit",
        script: SqlScript::new(
            "migration_1029_command_read_waits_for_a_found_commit",
            LATER_MIGRATION_FILES[28].2,
        ),
        admitted_families: &[],
        readers: ReaderPublication::NotPublished,
        locking: MigrationLocking::Online,
        contract: ContractChange::Compatible,
        exact_indexes: &[],
        retired_indexes: &[],
    },
    // The migration creates the table horsies_task_history_leaf_losses and
    // replaces horsies_create_partition_leaf in place (CREATE OR REPLACE,
    // same arguments and result); it changes no existing table, builds no
    // index on one, publishes no reader and writes no row. Online: a new
    // table and a function replacement lock only catalog rows.
    // NeedsAdvance: a migration of this build's release line
    // (RELEASE_LINE_START_MIGRATION_VERSION), which runs only in the advance
    // to line 3.
    MigrationSource {
        version: LATER_MIGRATION_FILES[29].0,
        description: "history leaf losses",
        script: SqlScript::new(
            "migration_1030_history_leaf_losses",
            LATER_MIGRATION_FILES[29].2,
        ),
        admitted_families: &[],
        readers: ReaderPublication::NotPublished,
        locking: MigrationLocking::Online,
        contract: ContractChange::NeedsAdvance,
        exact_indexes: &[],
        retired_indexes: &[],
    },
    // The migration replaces horsies_render_history_reader and
    // horsies_history_reader_stamp in place (CREATE OR REPLACE, same
    // arguments and result); it changes no table and builds no index. Its
    // transaction publishes the readers with the new renderer: without the
    // publication the readers of renderer version 2 would stay until the
    // next coverage pass. Online: a function replacement locks only catalog
    // rows, and the publication rewrites the manifest rows and the readers
    // under the publication lock.
    // NeedsAdvance: a migration of this build's release line
    // (RELEASE_LINE_START_MIGRATION_VERSION), which runs only in the advance
    // to line 3.
    MigrationSource {
        version: LATER_MIGRATION_FILES[30].0,
        description: "history readers refuse a missing leaf",
        script: SqlScript::new(
            "migration_1031_history_readers_refuse_a_missing_leaf",
            LATER_MIGRATION_FILES[30].2,
        ),
        admitted_families: &[],
        readers: ReaderPublication::PublishedWithMigration,
        locking: MigrationLocking::Online,
        contract: ContractChange::NeedsAdvance,
        exact_indexes: &[],
        retired_indexes: &[],
    },
    // The migration changes no table, builds no index, publishes no reader
    // and writes no row. It adds one function,
    // horsies_workflow_child_starts_defer. Online: CREATE FUNCTION locks only
    // catalog rows.
    // NeedsAdvance: a migration of this build's release line
    // (RELEASE_LINE_START_MIGRATION_VERSION), which runs only in the advance
    // to line 3.
    MigrationSource {
        version: LATER_MIGRATION_FILES[31].0,
        description: "workflow child starts defer",
        script: SqlScript::new(
            "migration_1032_workflow_child_starts_defer",
            LATER_MIGRATION_FILES[31].2,
        ),
        admitted_families: &[],
        readers: ReaderPublication::NotPublished,
        locking: MigrationLocking::Online,
        contract: ContractChange::NeedsAdvance,
        exact_indexes: &[],
        retired_indexes: &[],
    },
    // The migration adds one nullable column with no default and no CHECK
    // to horsies_tasks, replaces horsies_release_unregistered_claims (DROP
    // and CREATE: two more arguments, one more result column) and
    // horsies_start_attempt (CREATE OR REPLACE, same arguments and result);
    // it builds no index, publishes no reader and writes no row. Online: ADD
    // COLUMN of a nullable column with no default is a catalog change with
    // no scan, and a function change locks only catalog rows.
    MigrationSource {
        version: LATER_MIGRATION_FILES[32].0,
        description: "no capable worker grace",
        script: SqlScript::new(
            "migration_1033_no_capable_worker_grace",
            LATER_MIGRATION_FILES[32].2,
        ),
        admitted_families: &[],
        readers: ReaderPublication::NotPublished,
        locking: MigrationLocking::Online,
        contract: ContractChange::NeedsAdvance,
        exact_indexes: &[],
        retired_indexes: &[],
    },
    // The migration creates two UNLOGGED tables and a sequence, which no
    // other session can write before the commit; their primary key index
    // is built in the migration transaction: no exact or retired index
    // step. It publishes no reader and writes no row. It creates
    // horsies_owe_notice and horsies_send_owed_notices and replaces eleven
    // functions in place (CREATE OR REPLACE, same arguments and result).
    // Online: new objects and function replacements lock no existing table.
    // NeedsAdvance: a migration of this build's release line
    // (RELEASE_LINE_START_MIGRATION_VERSION), which runs only in the advance
    // to line 3.
    MigrationSource {
        version: LATER_MIGRATION_FILES[33].0,
        description: "notices after the commit",
        script: SqlScript::new(
            "migration_1034_notices_after_the_commit",
            LATER_MIGRATION_FILES[33].2,
        ),
        admitted_families: &[],
        readers: ReaderPublication::NotPublished,
        locking: MigrationLocking::Online,
        contract: ContractChange::NeedsAdvance,
        exact_indexes: &[],
        retired_indexes: &[],
    },
    // The migration renames six tables with their columns, constraints and
    // indexes, writes ACTIVE into each PENDING or RUNNING run, changes the
    // type of is_subworkflow (a rewrite of horsies_graph_nodes and its
    // indexes), adds CHECKs and creates functions again. It publishes no
    // reader. Exclusive: the renames, the type changes and the new CHECKs
    // take ACCESS EXCLUSIVE on the six tables.
    MigrationSource {
        version: LATER_MIGRATION_FILES[34].0,
        description: "run tables",
        script: SqlScript::new("migration_1035_run_tables", LATER_MIGRATION_FILES[34].2),
        admitted_families: &[],
        readers: ReaderPublication::NotPublished,
        locking: MigrationLocking::Exclusive,
        contract: ContractChange::NeedsAdvance,
        exact_indexes: &[],
        retired_indexes: &[],
    },
    // The migration renames the row type of the advance and the functions
    // whose name says "workflow" (and two whose "run" is a claim), and
    // creates again every function whose text names a renamed function, the
    // type or a renamed notify channel. It publishes no reader. Online: a
    // rename and a function change the catalog only; no table is read or
    // written.
    MigrationSource {
        version: LATER_MIGRATION_FILES[35].0,
        description: "run function names",
        script: SqlScript::new(
            "migration_1036_run_function_names",
            LATER_MIGRATION_FILES[35].2,
        ),
        admitted_families: &[],
        readers: ReaderPublication::NotPublished,
        locking: MigrationLocking::Online,
        contract: ContractChange::NeedsAdvance,
        exact_indexes: &[],
        retired_indexes: &[],
    },
    // The migration rewrites horsies_tasks and every history leaf (the
    // origin type change), reads every row for the new CHECKs and the foreign
    // key, and builds two indexes inside its transaction under the same lock.
    // Its transaction publishes the history readers again: the provenance
    // reader returns the origin.
    MigrationSource {
        version: LATER_MIGRATION_FILES[36].0,
        description: "task origin",
        script: SqlScript::new("migration_1037_task_origin", LATER_MIGRATION_FILES[36].2),
        admitted_families: &[],
        readers: ReaderPublication::PublishedWithMigration,
        locking: MigrationLocking::Exclusive,
        contract: ContractChange::NeedsAdvance,
        exact_indexes: &[],
        retired_indexes: &[],
    },
    // The migration replaces the readiness function, and drops and creates
    // the five start functions and the monitoring run read with new
    // arguments and result columns: catalog changes only. A build before it
    // calls the old start forms and selects the old monitoring column, so it
    // runs only inside an advance.
    MigrationSource {
        version: LATER_MIGRATION_FILES[37].0,
        description: "allow failed only",
        script: SqlScript::new(
            "migration_1038_allow_failed_only",
            LATER_MIGRATION_FILES[37].2,
        ),
        admitted_families: &[],
        readers: ReaderPublication::NotPublished,
        locking: MigrationLocking::Online,
        contract: ContractChange::NeedsAdvance,
        exact_indexes: &[],
        retired_indexes: &[],
    },
    // The migration creates two tables (each with its indexes, built in the
    // migration transaction), validates the replaced event kind CHECK of
    // horsies_run_events and four new CHECKs of horsies_runs, builds an
    // index on horsies_runs inside its transaction under the same lock,
    // writes the cancel policy of each cancelled run, and replaces
    // horsies_run_cancel in place. It publishes no reader. Exclusive: the
    // CHECK validations and the index build read the two tables under
    // ACCESS EXCLUSIVE and SHARE. NeedsAdvance: constraints added to
    // existing tables.
    MigrationSource {
        version: LATER_MIGRATION_FILES[38].0,
        description: "run action records",
        script: SqlScript::new(
            "migration_1039_run_action_records",
            LATER_MIGRATION_FILES[38].2,
        ),
        admitted_families: &[],
        readers: ReaderPublication::NotPublished,
        locking: MigrationLocking::Exclusive,
        contract: ContractChange::NeedsAdvance,
        exact_indexes: &[],
        retired_indexes: &[],
    },
];

/// The text of the `Exclusive` migration of a fault harness build variant
/// ([`crate::fault_harness_build`]): a CHECK that always holds, added to
/// `horsies_tasks` without `NOT VALID`, so it reads every row under ACCESS
/// EXCLUSIVE. Never in a published build.
const FAULT_HARNESS_EXCLUSIVE_SQL: &str = "ALTER TABLE horsies_tasks \
     ADD CONSTRAINT horsies_fault_harness_exclusive CHECK (id IS NOT NULL);\n";

/// The text of the `Online` migration of a fault harness build variant of
/// the same line: a nullable column with no default added to
/// `horsies_tasks`, a catalog change under ACCESS EXCLUSIVE that reads no
/// row and changes the row type of the table. The contract check classes an
/// added nullable column as no contract change, so a release with it keeps
/// the line (`tools/contract-check`, the test of this column). Never in a
/// published build.
const FAULT_HARNESS_ONLINE_SQL: &str =
    "ALTER TABLE horsies_tasks ADD COLUMN horsies_fault_harness_note text;\n";

/// The version of the migration that a fault harness build variant appends:
/// one above the newest migration of the chain.
const FAULT_HARNESS_MIGRATION_VERSION: i64 =
    LATER_MIGRATION_FILES[LATER_MIGRATION_FILES.len() - 1].0 + 1;

/// The migration that a fault harness build variant appends to the chain
/// ([`crate::fault_harness_build`]); `None` in every published build. It
/// builds no index, publishes no reader, writes no row and admits no client
/// family.
const FAULT_HARNESS_MIGRATION: Option<MigrationSource> =
    match FAULT_HARNESS_BUILD.appended_migration() {
        AppendedMigration::None => None,
        AppendedMigration::Exclusive => Some(MigrationSource {
            version: FAULT_HARNESS_MIGRATION_VERSION,
            description: "fault harness exclusive",
            script: SqlScript::new(
                "migration_fault_harness_exclusive",
                FAULT_HARNESS_EXCLUSIVE_SQL,
            ),
            admitted_families: &[],
            readers: ReaderPublication::NotPublished,
            locking: MigrationLocking::Exclusive,
            contract: ContractChange::Compatible,
            exact_indexes: &[],
            retired_indexes: &[],
        }),
        AppendedMigration::Online => Some(MigrationSource {
            version: FAULT_HARNESS_MIGRATION_VERSION,
            description: "fault harness online",
            script: SqlScript::new("migration_fault_harness_online", FAULT_HARNESS_ONLINE_SQL),
            admitted_families: &[],
            readers: ReaderPublication::NotPublished,
            locking: MigrationLocking::Online,
            contract: ContractChange::Compatible,
            exact_indexes: &[],
            retired_indexes: &[],
        }),
    };

/// The most rows that one state read returns: `horsies_` table names, and
/// bookkeeping rows (Python `CATALOG_NAME_LIMIT`).
pub(crate) const CATALOG_ROW_LIMIT: i64 = 64;

// A full read of CATALOG_ROW_LIMIT bookkeeping rows holds more rows than the
// chain (with the one migration a fault harness build variant may append),
// so a truncated read is never taken for a start of the chain.
const _: () = assert!(((MIGRATION_SOURCES.len() + 1) as i64) < CATALOG_ROW_LIMIT);

/// One migration of the embedded chain with its checksum: SHA-384 of the
/// UTF-8 bytes of its text, the form the bookkeeping row stores.
#[derive(Debug)]
pub(crate) struct EmbeddedMigration {
    version: i64,
    description: &'static str,
    script: SqlScript,
    admitted_families: &'static [ClientFamily],
    readers: ReaderPublication,
    locking: MigrationLocking,
    contract: ContractChange,
    exact_indexes: &'static [ExactIndex],
    retired_indexes: &'static [RetiredIndex],
    checksum: [u8; CHECKSUM_BYTES],
}

impl EmbeddedMigration {
    fn from_source(source: &MigrationSource) -> EmbeddedMigration {
        let mut checksum = [0_u8; CHECKSUM_BYTES];
        checksum.copy_from_slice(Sha384::digest(source.script.sql().as_bytes()).as_slice());
        EmbeddedMigration {
            version: source.version,
            description: source.description,
            script: source.script,
            admitted_families: source.admitted_families,
            readers: source.readers,
            locking: source.locking,
            contract: source.contract,
            exact_indexes: source.exact_indexes,
            retired_indexes: source.retired_indexes,
            checksum,
        }
    }

    pub(crate) fn version(&self) -> i64 {
        self.version
    }
}

/// The embedded chain with its checksums, in apply order: the migrations of
/// [`MIGRATION_SOURCES`], then the one of a fault harness build variant when
/// the build carries one ([`FAULT_HARNESS_MIGRATION`]).
pub(crate) fn embedded_migrations() -> &'static [EmbeddedMigration] {
    static MIGRATIONS: OnceLock<Vec<EmbeddedMigration>> = OnceLock::new();
    MIGRATIONS.get_or_init(|| {
        MIGRATION_SOURCES
            .iter()
            .chain(FAULT_HARNESS_MIGRATION.as_ref())
            .map(EmbeddedMigration::from_source)
            .collect()
    })
}

/// Highest embedded migration version expected by this binary.
pub fn expected_schema_version() -> i64 {
    newest_version(embedded_migrations())
}

fn newest_version(chain: &[EmbeddedMigration]) -> i64 {
    chain
        .last()
        .map(EmbeddedMigration::version)
        .expect("the embedded horsies migration chain is non-empty")
}

/// The versions of the embedded chain, in apply order.
fn shipped_versions() -> Vec<i64> {
    embedded_migrations()
        .iter()
        .map(EmbeddedMigration::version)
        .collect()
}

/// The versions of the migrations of the embedded chain that run only in an
/// advance ([`advance_rule`] gives [`AdvanceRule::OnlyInAnAdvance`]: an
/// `Exclusive` lock or a `NeedsAdvance` contract change), in apply order.
/// The contract snapshot lists each one (`migration <version> ADVANCE`), so
/// the line rule of the contract check and the admission of the install read
/// one set. Pure.
pub fn advance_migration_versions() -> Vec<i64> {
    embedded_migrations()
        .iter()
        .filter(
            |migration| match advance_rule(migration.locking, migration.contract) {
                AdvanceRule::OnlyInAnAdvance => true,
                AdvanceRule::AnyStage => false,
            },
        )
        .map(EmbeddedMigration::version)
        .collect()
}

// ---- Migration locking ----

/// The shortest lock wait of a migration transaction. PostgreSQL reads
/// `lock_timeout = 0` as no limit, and a worker whose outage tolerance is
/// `none()` records 0, so a computed wait of 0 becomes this floor.
const LOCK_WAIT_FLOOR: Duration = Duration::from_millis(1);

/// The longest `lock_timeout` that PostgreSQL accepts: `INT_MAX`
/// milliseconds (its GUC bound). A longer caller work bound is set as this.
const LOCK_WAIT_SERVER_MAXIMUM: Duration = Duration::from_millis(i32::MAX as u64);

/// The `lock_timeout` of one migration transaction: whole milliseconds,
/// [`LOCK_WAIT_FLOOR`] to [`LOCK_WAIT_SERVER_MAXIMUM`]. Built only by
/// [`online_lock_wait`] and [`exclusive_lock_wait`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct MigrationLockWait(Duration);

impl MigrationLockWait {
    /// The wait of `wait`, in whole milliseconds, held inside the bounds of
    /// the type. Pure.
    fn within_bounds(wait: Duration) -> MigrationLockWait {
        let millis = u64::try_from(wait.as_millis()).unwrap_or(u64::MAX);
        let whole = Duration::from_millis(millis);
        MigrationLockWait(whole.clamp(LOCK_WAIT_FLOOR, LOCK_WAIT_SERVER_MAXIMUM))
    }

    /// The wait as a duration.
    pub(crate) fn duration(self) -> Duration {
        self.0
    }

    /// The value of `lock_timeout`: the whole milliseconds with the unit.
    pub(crate) fn setting(self) -> String {
        format!("{}ms", self.0.as_millis())
    }
}

/// The outage tolerances of the live workers. A live worker is a row of
/// `horsies_worker_liveness` whose advisory lock a session of the database
/// holds; a row whose lock is free belongs to a worker that ended and waits
/// for the sweep, and does not count.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LiveWorkerTolerances {
    /// No row has a held lock.
    NoLiveWorker,
    /// Every live worker recorded its tolerance; `smallest` is the smallest
    /// (0 for `none()`).
    Recorded { smallest: Duration },
    /// A live worker recorded no tolerance: a row of a build before
    /// migration 1012, or a database before it. Its tolerance is not known,
    /// so the wait is the floor.
    NotRecorded,
}

/// The lock wait of an `Online` migration: the smallest of the live
/// workers' outage tolerances and the installer's caller work bound,
/// at least [`LOCK_WAIT_FLOOR`]. While the DDL waits in the lock queue,
/// beats and sends queue behind it; the wait fits in every live worker's
/// tolerance and does not outlast one unit of caller work. Pure.
fn online_lock_wait(live: LiveWorkerTolerances, caller_work_bound: Duration) -> MigrationLockWait {
    let smallest = match live {
        LiveWorkerTolerances::NoLiveWorker => caller_work_bound,
        LiveWorkerTolerances::Recorded { smallest } => smallest.min(caller_work_bound),
        LiveWorkerTolerances::NotRecorded => Duration::ZERO,
    };
    MigrationLockWait::within_bounds(smallest)
}

/// The lock wait of an `Exclusive` migration: the installer's caller work
/// bound. During an advance no worker holds a task, but producers may hold
/// a transaction; a wait longer than their deadline would turn each send
/// into a failure, so the DDL gives up first. Pure.
pub(crate) fn exclusive_lock_wait(caller_work_bound: Duration) -> MigrationLockWait {
    MigrationLockWait::within_bounds(caller_work_bound)
}

/// Whether migration 1012 (which creates `horsies_release_line` and the
/// recorded tolerance of each worker) is applied before a position of a
/// chain.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ReleaseLineSchema {
    /// Migration 1012 is at or after the position, or not in the chain.
    NotYetCreated,
    /// Migration 1012 is before the position.
    Created,
}

/// The [`ReleaseLineSchema`] before the migration at `position` of `chain`.
/// Pure.
fn release_line_schema_at(chain: &[EmbeddedMigration], position: usize) -> ReleaseLineSchema {
    let creating = chain
        .iter()
        .position(|migration| migration.version == RELEASE_LINE_MIGRATION_VERSION);
    match creating {
        Some(creating) if creating < position => ReleaseLineSchema::Created,
        Some(_) | None => ReleaseLineSchema::NotYetCreated,
    }
}

/// The form of `horsies_worker_liveness` before a migration of the chain,
/// which decides how the live workers' tolerances are read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LivenessShape {
    /// Before migration 1000: no table, so no live worker.
    NoTable,
    /// From migration 1000 up to migration 1012: no recorded tolerance.
    WithoutTolerance,
    /// After migration 1012: the column `outage_tolerance_ms`.
    WithTolerance,
}

/// The [`LivenessShape`] before the migration at `position` of `chain`.
/// Position 0 is migration 1000. Pure.
fn liveness_shape_at(chain: &[EmbeddedMigration], position: usize) -> LivenessShape {
    match (position, release_line_schema_at(chain, position)) {
        (0, _) => LivenessShape::NoTable,
        (_, ReleaseLineSchema::Created) => LivenessShape::WithTolerance,
        (_, ReleaseLineSchema::NotYetCreated) => LivenessShape::WithoutTolerance,
    }
}

/// The tolerances of one read of the live workers: the count of live
/// workers, the count of them with no recorded tolerance, and the smallest
/// recorded tolerance in milliseconds. Pure.
///
/// Errors: the reason when the counts break the read's contract (a count
/// below 0, more workers with no tolerance than live workers, live workers
/// that all recorded one with no smallest, or a smallest below 0).
fn live_worker_tolerances(
    live_workers: i64,
    not_recorded: i64,
    smallest_recorded_ms: Option<i64>,
) -> Result<LiveWorkerTolerances, String> {
    match (live_workers, not_recorded, smallest_recorded_ms) {
        (0, 0, None) => Ok(LiveWorkerTolerances::NoLiveWorker),
        (live, absent, _) if live > 0 && absent > 0 && absent <= live => {
            Ok(LiveWorkerTolerances::NotRecorded)
        }
        (live, 0, Some(smallest)) if live > 0 && smallest >= 0 => {
            Ok(LiveWorkerTolerances::Recorded {
                smallest: Duration::from_millis(smallest.unsigned_abs()),
            })
        }
        (live, absent, smallest) => Err(format!(
            "{live} live workers, {absent} with no recorded tolerance, smallest recorded \
             tolerance {smallest:?} ms"
        )),
    }
}

/// Whether a migration of [`AdvanceRule::OnlyInAnAdvance`] may run for the
/// stored release line.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AdvanceAdmission {
    /// The stored line is not settled at this build's own line: no line
    /// yet, an advance (a `MIGRATING` advance to this line runs its
    /// migrations here), or another line.
    Admitted,
    /// The stored line is settled at this build's own line: the build ships
    /// an `Exclusive` or a `NeedsAdvance` migration without a new release
    /// line (the contract check refuses a new `Exclusive` one). A defect of
    /// the release, not an outcome.
    ReleaseDefect,
}

/// The [`AdvanceAdmission`] of a pending migration of
/// [`AdvanceRule::OnlyInAnAdvance`] for the stored `stage`, in a build of
/// line `own`. Pure.
fn advance_admission(stage: LineStage, own: ReleaseLine) -> AdvanceAdmission {
    match stage {
        LineStage::Settled { line } if line == own => AdvanceAdmission::ReleaseDefect,
        LineStage::NotSettled
        | LineStage::Settled { .. }
        | LineStage::AdvanceRequested { .. }
        | LineStage::Migrating { .. } => AdvanceAdmission::Admitted,
    }
}

// ---- The install lock ----

/// The name whose digest is the install lock key (Python
/// `PostgresBroker._schema_advisory_key`, `clients/python/horsies/core/brokers/postgres.py`).
const INSTALL_LOCK_NAME: &str = "horsies:schema:v1";

/// The longest an installer waits for another installer's lock, then
/// refuses with a retryable [`InstallLockFailure::WaitBoundReached`]. The
/// release line check of a first operation of a process that installs waits
/// for an install as long ([`read_line_under_install_lock`]); the check of a
/// process that does not install waits at most the request bound of its
/// handle (`crate::broker::release_line::check_line_at_first_operation`).
pub const INSTALL_LOCK_WAIT: Duration = Duration::from_secs(300);

/// The pause between two tries of the install lock by an installer. Each
/// try is a `pg_try_advisory_lock`, so a waiting installer holds no
/// snapshot.
const INSTALL_LOCK_POLL: Duration = Duration::from_millis(25);

/// The shortest pause between two tries of the install lock in share mode
/// ([`read_line_under_install_lock`]): the first pause, and the floor of
/// every later one ([`SharedTryPauses`]).
const SHARED_TRY_SHORTEST_PAUSE: Duration = Duration::from_millis(25);

/// The longest pause between two tries of the install lock in share mode:
/// the ceiling of the pauses doubles up to it ([`SharedTryPauses`]).
const SHARED_TRY_LONGEST_PAUSE: Duration = Duration::from_millis(250);

/// The most runs of the whole install: the first run, and one more after
/// each deadlock (Python `_SCHEMA_INIT_MAX_ATTEMPTS`).
pub const INSTALL_MAX_ATTEMPTS: u32 = 5;

/// The most actions under the lock: apply the pending migrations, then
/// complete the install (publish the readers, write the family row). A state
/// read follows each action.
const LOCKED_ACTION_BOUND: usize = 2;

/// The session advisory lock key of every installer, Python's and the
/// core's: the first 8 bytes of SHA-256 of [`INSTALL_LOCK_NAME`], read as a
/// big-endian signed integer.
pub(crate) fn install_lock_key() -> i64 {
    let digest = Sha256::digest(INSTALL_LOCK_NAME.as_bytes());
    let mut first = [0_u8; 8];
    first.copy_from_slice(&digest[..8]);
    i64::from_be_bytes(first)
}

/// The key and the wait bound of the install lock.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct InstallLockPlan {
    key: i64,
    wait: Duration,
}

impl InstallLockPlan {
    /// The lock of every installer of a database, Python's and the core's,
    /// waited for at most [`INSTALL_LOCK_WAIT`].
    pub(crate) fn fleet() -> InstallLockPlan {
        InstallLockPlan {
            key: install_lock_key(),
            wait: INSTALL_LOCK_WAIT,
        }
    }

    /// The same lock, waited for at most `wait`.
    pub(crate) fn waited_for(self, wait: Duration) -> InstallLockPlan {
        InstallLockPlan {
            key: self.key,
            wait,
        }
    }
}

// ---- Statements ----

/// The confirmation of a ready install: `horsies_commit_waits_for_replication`
/// (migration 1027) writes one WAL record and no row, so the commit of this
/// statement waits for synchronous replication. WAL is one sequence: a reply
/// with no replication-wait warning means that every earlier commit of the
/// schema is on the synchronous standbys, also the commits of another
/// process and the family row that `ON CONFLICT DO NOTHING` found.
static CONFIRM_READY_INSTALL: TypedStatement = TypedStatement::new(
    "confirm_ready_install",
    "SELECT horsies_commit_waits_for_replication()",
    &[],
);

/// The catalog facts of the current schema (Python `_CATALOG_SQL`): which
/// bookkeeping tables exist, and the names of the `horsies_` tables, at most
/// `$1` of them.
static READ_SCHEMA_CATALOG: TypedStatement = TypedStatement::new(
    "read_schema_catalog",
    "SELECT
         to_regclass('horsies_migrations') IS NOT NULL AS migrations_table,
         to_regclass('horsies_schema_version') IS NOT NULL AS schema_version_table,
         to_regclass('horsies_client_family') IS NOT NULL AS family_table,
         ARRAY(
             SELECT c.relname::text
             FROM pg_class c
             JOIN pg_namespace n ON n.oid = c.relnamespace
             WHERE n.nspname = current_schema()
               AND c.relkind IN ('r', 'p')
               AND c.relname LIKE 'horsies\\_%'
             ORDER BY 1
             LIMIT $1
         ) AS horsies_tables",
    &[ParameterType::Int8],
);

/// The bookkeeping rows, newest first, at most `$1`, each with the family
/// row (Python `_MIGRATIONS_WITH_FAMILY_SQL`).
static READ_BOOKKEEPING_WITH_FAMILY: TypedStatement = TypedStatement::new(
    "read_bookkeeping_with_family",
    "SELECT m.version, m.success, m.checksum,
            (SELECT f.family FROM horsies_client_family f) AS family
     FROM horsies_migrations m
     ORDER BY m.version DESC
     LIMIT $1",
    &[ParameterType::Int8],
);

/// The bookkeeping rows of a database with no family table (Python
/// `_MIGRATIONS_SQL`).
static READ_BOOKKEEPING: TypedStatement = TypedStatement::new(
    "read_bookkeeping",
    "SELECT m.version, m.success, m.checksum, NULL::text AS family
     FROM horsies_migrations m
     ORDER BY m.version DESC
     LIMIT $1",
    &[ParameterType::Int8],
);

/// The bookkeeping rows at or below version `$1` (the newest version of
/// this build's chain), and the rows above it that are recorded as failed,
/// oldest first, at most `$2` ([`CATALOG_ROW_LIMIT`]). Read only when the
/// bookkeeping records a version above the chain
/// ([`Classification::AboveChain`], and the schema probe of the monitoring
/// app). The rows above the chain that succeeded are not read. A chain has
/// fewer rows than the limit, so the read holds every row of a chain and,
/// after them, a failed row above it whenever one exists.
pub(crate) static READ_CHAIN_ROWS_AND_LATER_FAILURES: TypedStatement = TypedStatement::new(
    "read_chain_rows_and_later_failures",
    "SELECT m.version, m.success, m.checksum
     FROM horsies_migrations m
     WHERE m.version <= $1 OR NOT m.success
     ORDER BY m.version
     LIMIT $2",
    &[ParameterType::Int8, ParameterType::Int8],
);

/// The bookkeeping row of one migration, written in the migration's
/// transaction (Python `_INSERT_MIGRATION_SQL`): version, description,
/// checksum, and the run time of the migration text in nanoseconds.
static RECORD_MIGRATION: TypedStatement = TypedStatement::new(
    "record_migration",
    "INSERT INTO horsies_migrations
         (version, description, installed_on, success, checksum, execution_time)
     VALUES ($1, $2, now(), TRUE, $3, $4)",
    &[
        ParameterType::Int8,
        ParameterType::Text,
        ParameterType::Bytea,
        ParameterType::Int8,
    ],
);

/// The publication of the history readers for the current leaf catalog
/// (`horsies_publish_history_readers`, baseline `0008`), in the caller's
/// READ COMMITTED transaction. One row: `PUBLISHED` or `ALREADY_CURRENT`.
static PUBLISH_HISTORY_READERS: TypedStatement = TypedStatement::new(
    "publish_history_readers",
    "SELECT outcome FROM horsies_publish_history_readers()",
    &[],
);

/// Whether every history reader that `horsies_publish_history_readers`
/// publishes exists (Python `read_database_state`, the reader column of
/// `_CATALOG_SQL`). The list is the baseline's own
/// (`horsies_history_reader_signatures()`, baseline `0008`), so the
/// statement runs only on a database whose bookkeeping holds this build's
/// whole chain.
static READ_READERS_PUBLISHED: TypedStatement = TypedStatement::new(
    "read_readers_published",
    "SELECT NOT EXISTS (
         SELECT 1
         FROM horsies_history_reader_signatures() AS s
         WHERE to_regprocedure(s.signature) IS NULL
     ) AS readers_published",
    &[],
);

/// The first row of `horsies_release_line` (`horsies_settle_first_line`),
/// in the transaction of the last migration of an install. Parameter: the
/// release line of this build. One row: `SETTLED` or `LINE_RECORDED`.
static SETTLE_FIRST_LINE: TypedStatement = TypedStatement::new(
    "settle_first_line",
    "SELECT horsies_settle_first_line($1) AS outcome",
    &[ParameterType::Int4],
);

/// The settle of the advance to `$1` (`horsies_settle_line_advance`), in
/// the transaction of the last advance migration, or alone when the
/// advance has no migration. One row: `SETTLED`, `NOT_MIGRATING` or
/// `OTHER_TARGET`. The transaction sets `lock_timeout` first.
pub(crate) static SETTLE_LINE_ADVANCE: TypedStatement = TypedStatement::new(
    "settle_line_advance",
    "SELECT horsies_settle_line_advance($1) AS outcome",
    &[ParameterType::Int4],
);

/// One try of the install lock; it never waits.
static TRY_INSTALL_LOCK: TypedStatement = TypedStatement::new(
    "try_install_lock",
    "SELECT pg_try_advisory_lock($1) AS acquired",
    &[ParameterType::Int8],
);

/// The release of the install lock: false when the session held no lock.
static RELEASE_INSTALL_LOCK: TypedStatement = TypedStatement::new(
    "release_install_lock",
    "SELECT pg_advisory_unlock($1) AS released",
    &[ParameterType::Int8],
);

/// One try of the install lock in share mode, held to the end of the
/// transaction; it never waits. Every installer holds the lock in exclusive
/// mode, as a session lock, so a transaction that holds it in share mode
/// runs while no install runs; other readers may hold it too. The end of the
/// transaction frees it, whatever the end: no unlock statement.
static TRY_INSTALL_LOCK_SHARED_IN_TRANSACTION: TypedStatement = TypedStatement::new(
    "try_install_lock_shared_in_transaction",
    "SELECT pg_try_advisory_xact_lock_shared($1) AS acquired",
    &[ParameterType::Int8],
);

/// The outage tolerances of the live workers, after migration 1012: one
/// row with the count of liveness rows whose advisory lock a session of
/// this database holds (one read of `pg_locks`, the test of
/// `horsies_forget_ended_worker_liveness`), the count of them with no
/// recorded tolerance, and the smallest recorded tolerance.
static READ_LIVE_WORKER_TOLERANCES: TypedStatement = TypedStatement::new(
    "read_live_worker_tolerances",
    "WITH held AS MATERIALIZED (
         -- A bigint advisory key is (classid << 32) | objid, with objsubid 1.
         SELECT (l.classid::bigint << 32) | l.objid::bigint AS lock_key
         FROM pg_locks l
         WHERE l.locktype = 'advisory'
           AND l.objsubid = 1
           AND l.granted
           AND l.database = (SELECT d.oid FROM pg_database d WHERE d.datname = current_database())
     )
     SELECT count(*) AS live_workers,
            count(*) FILTER (WHERE r.outage_tolerance_ms IS NULL) AS not_recorded,
            min(r.outage_tolerance_ms) AS smallest_recorded_ms
     FROM horsies_worker_liveness r
     WHERE EXISTS (SELECT 1 FROM held h WHERE h.lock_key = horsies_worker_liveness_key(r.worker_id))",
    &[],
);

/// [`READ_LIVE_WORKER_TOLERANCES`] before migration 1012, whose liveness
/// rows record no tolerance: every live worker counts as not recorded.
static READ_LIVE_WORKERS_WITHOUT_TOLERANCE: TypedStatement = TypedStatement::new(
    "read_live_workers_without_tolerance",
    "WITH held AS MATERIALIZED (
         -- A bigint advisory key is (classid << 32) | objid, with objsubid 1.
         SELECT (l.classid::bigint << 32) | l.objid::bigint AS lock_key
         FROM pg_locks l
         WHERE l.locktype = 'advisory'
           AND l.objsubid = 1
           AND l.granted
           AND l.database = (SELECT d.oid FROM pg_database d WHERE d.datname = current_database())
     )
     SELECT count(*) AS live_workers,
            count(*) AS not_recorded,
            NULL::bigint AS smallest_recorded_ms
     FROM horsies_worker_liveness r
     WHERE EXISTS (SELECT 1 FROM held h WHERE h.lock_key = horsies_worker_liveness_key(r.worker_id))",
    &[],
);

/// `set_config('lock_timeout', $1, true)`: the lock wait of the rest of
/// the caller's transaction (`SET LOCAL`), as text with its unit.
pub(crate) static SET_LOCAL_LOCK_TIMEOUT: TypedStatement = TypedStatement::new(
    "set_local_lock_timeout",
    "SELECT set_config('lock_timeout', $1, true)",
    &[ParameterType::Text],
);

// ---- States ----

/// Whether a bookkeeping row records a run that succeeded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RecordedRun {
    Succeeded,
    Failed,
}

/// One row of [`MIGRATIONS_TABLE`].
#[derive(Clone, Debug, PartialEq, Eq)]
struct AppliedMigration {
    version: i64,
    run: RecordedRun,
    checksum: Vec<u8>,
}

/// The bookkeeping of a database whose ledger exists: at most
/// [`CATALOG_ROW_LIMIT`] of its newest rows, in ascending version order, and
/// its family row.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Bookkeeping {
    applied: Vec<AppliedMigration>,
    family: RecordedFamily,
}

/// The row of [`READ_SCHEMA_CATALOG`].
struct CatalogRow {
    migrations_table: bool,
    schema_version_table: bool,
    family_table: bool,
    horsies_tables: Vec<String>,
}

/// The facts of one database that the classification reads.
#[derive(Clone, Debug, PartialEq, Eq)]
enum SchemaFacts {
    /// No `horsies_migrations` table.
    NoLedger {
        schema_version_table: bool,
        horsies_tables: Vec<String>,
    },
    /// `horsies_migrations` exists.
    Ledger(Bookkeeping),
}

/// Whether the history readers of a database exist (Python
/// `ReaderPresence`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ReaderPresence {
    /// Every reader of `horsies_history_reader_signatures()` exists.
    Published,
    /// A reader is missing: an install stopped between migration 1000 and
    /// the publication (Python's install published in a transaction of its
    /// own), or a reader was dropped out of band.
    Missing,
}

/// The classification of the facts of a database.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Classification {
    /// The state needs no other fact.
    Settled(DatabaseState),
    /// The bookkeeping holds this build's whole chain, each migration
    /// recorded as succeeded with this build's checksum. The presence of the
    /// history readers is read next ([`READ_READERS_PUBLISHED`]).
    ChainCurrent { family: RecordedFamily },
    /// The newest bookkeeping row, `stored`, is above the newest version of
    /// this build's chain. The stored release line is read next, and on this
    /// build's own line the rows at or below this build's newest version and
    /// the failed rows above it ([`READ_CHAIN_ROWS_AND_LATER_FAILURES`]):
    /// they decide between [`DatabaseState::Current`] with
    /// [`LaterMigrations::OfOwnLine`], [`SchemaRefusal::SchemaNewer`] and
    /// [`SchemaRefusal::MigrationIncomplete`] ([`state_above_chain`]).
    AboveChain { stored: i64, family: RecordedFamily },
}

/// Whether the bookkeeping records migrations after this build's chain.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LaterMigrations {
    /// The newest bookkeeping row is the newest migration of this build's
    /// chain.
    NotRecorded,
    /// The bookkeeping records versions above this build's chain, up to
    /// `newest`, the stored release line is this build's line and does not
    /// migrate ([`LaterMigrationsAdmission::OwnLine`]), and none of them is
    /// recorded as failed: they are migrations of a later build of the same
    /// line. A migration that keeps the line is `Online`, and the contract
    /// check proves that two builds of one line share the contract, so this
    /// build runs beside them. The install does not apply or change them,
    /// and does not compare their checksums.
    OfOwnLine { newest: i64 },
}

/// Whether the stored release line admits the migrations that a database
/// records after this build's chain.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LaterMigrationsAdmission {
    /// The stored line is this build's line and does not migrate: `SETTLED`
    /// at it, or an advance requested from it (its writers are admitted
    /// during the drain). A later migration belongs to a later build of
    /// this line.
    OwnLine,
    /// Any other reading: no line table, no settled line, another line, an
    /// advance requested from another line, or an advance migrating. The
    /// later migrations may belong to another line.
    NotAdmitted,
}

/// What a database holds, as the install sees it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum DatabaseState {
    /// No `horsies_` table in the current schema.
    Empty,
    /// The bookkeeping holds the first `applied` migrations of this build's
    /// chain, each recorded as succeeded with this build's checksum; the rest
    /// of the chain is pending.
    Behind {
        applied: usize,
        family: RecordedFamily,
    },
    /// The bookkeeping holds this build's whole chain, each recorded as
    /// succeeded with this build's checksum, and after it the migrations of
    /// `later`.
    Current {
        family: RecordedFamily,
        readers: ReaderPresence,
        later: LaterMigrations,
    },
    /// A database this build does not install into.
    Unsupported(SchemaRefusal),
}

/// A database that this build does not install into. The install changes
/// nothing, except before `IndexNameHeldElsewhere`: the migrations before
/// the refused one stay committed. Not retryable: the same database is
/// refused again.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum SchemaRefusal {
    /// `horsies_schema_version` without `horsies_migrations`: a horsies 0.x
    /// Python schema.
    #[error(
        "the database holds a horsies 0.x schema (horsies_schema_version without \
         horsies_migrations; tables: {}); this build does not upgrade a 0.x database: drain it \
         and point the fleet at a new database",
        joined(.tables)
    )]
    ZeroXPython { tables: Vec<String> },
    /// `horsies_` tables with neither bookkeeping table.
    #[error(
        "the database holds horsies tables with no schema bookkeeping (tables: {})",
        joined(.tables)
    )]
    UnknownHorsiesObjects { tables: Vec<String> },
    /// The bookkeeping holds a version above the newest of this build, and
    /// the database is not this build's chain with later migrations of its
    /// own release line: the stored release line is not this build's line,
    /// or it migrates (no line table, no settled line, another line, an
    /// advance from another line, or an advance migrating), or the rows at
    /// or below this build's newest version are not its chain, each
    /// recorded as succeeded with this build's checksum. A database at this
    /// build's line (`SETTLED` at it, or an advance requested from it) whose
    /// rows are its chain followed by later versions admits this build: the
    /// later versions are migrations of a later build of the same line. A
    /// later version recorded as failed is [`Self::MigrationIncomplete`].
    #[error("database schema version {stored} is newer than this build supports ({own})")]
    SchemaNewer { stored: i64, own: i64 },
    /// The bookkeeping is not a start of this build's chain: it has no
    /// baseline row, a gap, or a version this build does not ship (a
    /// horsies-rust 0.x database: its versions end at 65).
    #[error(
        "the schema bookkeeping holds migration versions this build does not ship (found: {}; \
         this build ships {})",
        listed(.versions),
        listed(&shipped_versions())
    )]
    ForeignMigrations { versions: Vec<i64> },
    /// A bookkeeping row is recorded as failed: a row of this build's chain,
    /// or a row above it on a database that otherwise admits this build
    /// beside the later migrations of its line ([`LaterMigrations::OfOwnLine`]).
    #[error("schema migration {version} is recorded as failed")]
    MigrationIncomplete { version: i64 },
    /// The name of an index that migration `version` declares (exact or
    /// retired) is held by a relation other than an index of its table, or
    /// changed holder while the install renamed it. This migration changed
    /// nothing that its transaction holds; the migrations before it stay
    /// committed. Not retryable: the name needs an operator.
    #[error(
        "index {index} of schema migration {version} is held by a relation other than an index \
         of {table}"
    )]
    IndexNameHeldElsewhere {
        version: i64,
        index: &'static str,
        table: &'static str,
    },
    /// A bookkeeping row's checksum differs from this build's text.
    #[error(
        "schema migration {version} was applied from another text (stored checksum {}, this \
         build {})",
        hex(.stored_checksum),
        hex(.own_checksum)
    )]
    MigrationEdited {
        version: i64,
        stored_checksum: Vec<u8>,
        own_checksum: Vec<u8>,
    },
}

fn joined(names: &[String]) -> String {
    names.join(", ")
}

fn listed(versions: &[i64]) -> String {
    match versions.is_empty() {
        true => "none".to_owned(),
        false => versions
            .iter()
            .map(i64::to_string)
            .collect::<Vec<String>>()
            .join(", "),
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// What the install does for one state.
#[derive(Clone, Debug, PartialEq, Eq)]
enum InstallAction {
    /// Nothing: the database holds this build's chain and this client's
    /// family.
    Ready,
    /// Apply the migrations of the chain from this index on.
    ApplyFrom(usize),
    /// Publish the history readers, then write this client's family row
    /// when the database has none (Python `CompleteInstall`). Both steps are
    /// idempotent.
    CompleteInstall,
    /// Change nothing and refuse.
    Refuse(InstallRefusal),
}

/// Why the install changes nothing and refuses.
#[derive(Clone, Debug, PartialEq, Eq)]
enum InstallRefusal {
    Schema(SchemaRefusal),
    OtherFamily {
        stored: ClientFamily,
        own: ClientFamily,
    },
}

// ---- Errors ----

/// Why a schema install failed.
#[derive(Debug, thiserror::Error)]
pub enum SchemaInstallError {
    /// The database holds something this build does not install into.
    /// Nothing was changed, except before `IndexNameHeldElsewhere` (the
    /// migrations before the refused one stay committed). Not retryable.
    #[error("schema install refused: {0}")]
    Refused(SchemaRefusal),
    /// The database was installed by another client family. Nothing was
    /// changed. Not retryable.
    #[error(
        "this database was installed by the {} client; this is the {} client, which installs \
         only into a database of its own family",
        family_name(.stored),
        family_name(.own)
    )]
    OtherFamily {
        stored: ClientFamily,
        own: ClientFamily,
    },
    /// The family row holds a value that is not a client family: corrupt
    /// stored data. The state read found it before any write of this
    /// install. Not retryable.
    #[error("schema install refused: {0}")]
    UnknownStoredFamily(#[from] UnknownStoredFamily),
    /// The install lock could not be used ([`InstallLockFailure`]).
    #[error("schema install lock: {0}")]
    Lock(InstallLockFailure),
    /// A statement of the install failed with one of the statement layer's
    /// three outcomes; the statement name says which step. A failure inside
    /// a migration's transaction rolls that migration back; migrations
    /// committed before it stay, and the next install applies the rest.
    /// `OutcomeUnknown` at a `COMMIT` means that migration may have
    /// committed.
    #[error("schema install: {0}")]
    Statement(#[from] StatementFailure),
    /// A row of the state read does not have its shape. Not retryable.
    #[error("schema install: {0}")]
    RowDecode(#[from] RowDecodeError),
    /// A statement of the transaction of migration `version` failed: its
    /// text, a statement that the install runs in the same transaction (the
    /// reader publication, the bookkeeping row, the family row, the line
    /// row) or its `COMMIT`. The transaction rolled back, except after
    /// `OutcomeUnknown` at `COMMIT`; the migrations before it stay
    /// committed. On an empty database one transaction runs migrations 1000
    /// through 1012: a failure in it leaves the database empty, and
    /// `version` names the migration whose statement failed (1012 for its
    /// `COMMIT`). Retryable when `failure` is. A lock wait met in the
    /// transaction is [`SchemaInstallError::LockWaitExhausted`] after the last
    /// run, and a failure of the index steps outside the transaction is
    /// [`SchemaInstallError::Statement`].
    #[error("schema migration {version}: {failure}")]
    InMigration {
        version: i64,
        failure: StatementFailure,
    },
    /// The transaction of migration `version` met its lock wait (SQLSTATE
    /// 55P03) on each of the [`INSTALL_MAX_ATTEMPTS`] runs of the install;
    /// `lock_wait` is the wait of the last run and `failure` its refusal,
    /// which names the statement. Its transaction rolled back each time; the
    /// transactions before it stay committed. Retryable: the session that
    /// holds the lock ends its transaction.
    #[error(
        "schema migration {version} waited for a lock longer than its lock wait of {} ms on \
         each of {INSTALL_MAX_ATTEMPTS} runs of the install: {failure}",
        lock_wait.as_millis()
    )]
    LockWaitExhausted {
        version: i64,
        lock_wait: Duration,
        failure: StatementFailure,
    },
    /// The stored release line, read again under the install lock before
    /// any migration, refuses this build: another installer settled another
    /// line while this install waited for the lock, or an advance began.
    /// Nothing was changed. Not retryable.
    #[error("schema install refused: {0}")]
    ReleaseLine(ReleaseLineRefusal),
    /// The read under the install lock found an abandoned advance request of
    /// the worker's line that the check before the lock had not found.
    /// Nothing was changed. Retryable: a later check reads the line again.
    #[error(
        "schema install: the stored release line changed between the check before the install \
         lock and the read under it; nothing was written"
    )]
    ReleaseLineChanged,
    /// The install of `horsies upgrade` into a database with no release
    /// line (`stored`), or the install of a first operation that completes
    /// a first upgrade that stopped before the release line table, found,
    /// under the install lock, workers of a build before the release line
    /// that hold their liveness lock. Nothing was changed. Retryable after
    /// they stop.
    #[error(
        "schema install refused: the database is at {stored}, and workers of a build before the \
         release line are live: {}; nothing was written",
        .workers.join(", ")
    )]
    PreLineWorkersLive {
        stored: StoredLine,
        workers: Vec<String>,
        reach: WorkerListReach,
    },
}

fn family_name(family: &ClientFamily) -> &'static str {
    family.as_str()
}

impl SchemaInstallError {
    /// Whether the install met a deadlock (40P01), so the whole install runs
    /// again.
    fn is_deadlock(&self) -> bool {
        match self {
            SchemaInstallError::Statement(StatementFailure::StatementRefused { cause, .. }) => {
                is_deadlock_refusal(cause)
            }
            SchemaInstallError::InMigration {
                failure: StatementFailure::StatementRefused { cause, .. },
                ..
            } => is_deadlock_refusal(cause),
            SchemaInstallError::Statement(
                StatementFailure::NotSent { .. } | StatementFailure::OutcomeUnknown { .. },
            )
            | SchemaInstallError::InMigration {
                failure: StatementFailure::NotSent { .. } | StatementFailure::OutcomeUnknown { .. },
                ..
            }
            | SchemaInstallError::Refused(_)
            | SchemaInstallError::OtherFamily { .. }
            | SchemaInstallError::UnknownStoredFamily(_)
            | SchemaInstallError::Lock(_)
            | SchemaInstallError::RowDecode(_)
            | SchemaInstallError::LockWaitExhausted { .. }
            | SchemaInstallError::ReleaseLine(_)
            | SchemaInstallError::ReleaseLineChanged
            | SchemaInstallError::PreLineWorkersLive { .. } => false,
        }
    }
}

/// Whether `cause` is the server's refusal of a statement that met its
/// `lock_timeout` (55P03, `lock_not_available`). Pure.
pub(crate) fn is_lock_wait_cause(cause: &RefusalCause) -> bool {
    *cause.server_error().code() == SqlState::LOCK_NOT_AVAILABLE
}

/// Whether `failure` is the refusal of a statement that met its
/// `lock_timeout`. Pure.
#[cfg(test)]
fn is_lock_wait_refusal(failure: &StatementFailure) -> bool {
    match failure {
        StatementFailure::StatementRefused { cause, .. } => is_lock_wait_cause(cause),
        StatementFailure::NotSent { .. } | StatementFailure::OutcomeUnknown { .. } => false,
    }
}

fn is_deadlock_refusal(cause: &RefusalCause) -> bool {
    is_deadlock_code(cause.server_error().code())
}

fn is_deadlock_code(code: &SqlState) -> bool {
    *code == SqlState::T_R_DEADLOCK_DETECTED
}

impl From<LineReadError> for SchemaInstallError {
    fn from(error: LineReadError) -> Self {
        match error {
            LineReadError::Statement(failure) => SchemaInstallError::Statement(failure),
            LineReadError::RowDecode(error) => SchemaInstallError::RowDecode(error),
        }
    }
}

impl From<InstallRefusal> for SchemaInstallError {
    fn from(refusal: InstallRefusal) -> Self {
        match refusal {
            InstallRefusal::Schema(refusal) => SchemaInstallError::Refused(refusal),
            InstallRefusal::OtherFamily { stored, own } => {
                SchemaInstallError::OtherFamily { stored, own }
            }
        }
    }
}

/// The broker's form of each install error: the same refusal, lock failure,
/// statement failure or row error.
impl From<SchemaInstallError> for BrokerError {
    fn from(error: SchemaInstallError) -> Self {
        match error {
            SchemaInstallError::Refused(refusal) => BrokerError::SchemaRefused(refusal),
            SchemaInstallError::OtherFamily { stored, own } => BrokerError::ClientFamilyMismatch {
                stored: RecordedFamily::Recorded(stored),
                own,
            },
            SchemaInstallError::UnknownStoredFamily(unknown) => {
                BrokerError::UnknownStoredFamily(unknown)
            }
            SchemaInstallError::Lock(failure) => BrokerError::InstallLock(failure),
            SchemaInstallError::Statement(failure) => BrokerError::Statement(failure),
            // The clients see the statement failure, whose name is the
            // migration's script name or the step that failed; the version
            // is logged here.
            SchemaInstallError::InMigration { version, failure } => {
                tracing::error!(
                    version,
                    statement = failure.statement(),
                    "a statement of a schema migration failed: {failure}",
                );
                BrokerError::Statement(failure)
            }
            SchemaInstallError::RowDecode(error) => BrokerError::RowDecode(error),
            // The clients see the retryable statement failure of the last
            // run (class 55 is transient). Its statement name is the
            // migration's script name, which carries the version; the wait
            // is logged here, since the statement failure has no field for
            // it.
            SchemaInstallError::LockWaitExhausted {
                version,
                lock_wait,
                failure,
            } => {
                tracing::error!(
                    version,
                    lock_wait_ms = u64::try_from(lock_wait.as_millis()).unwrap_or(u64::MAX),
                    runs = INSTALL_MAX_ATTEMPTS,
                    statement = failure.statement(),
                    "a schema migration met its lock wait on every run of the install",
                );
                BrokerError::Statement(failure)
            }
            SchemaInstallError::ReleaseLine(refusal) => BrokerError::ReleaseLine(refusal),
            SchemaInstallError::ReleaseLineChanged => BrokerError::ReleaseLineChanged,
            // Only the install of `horsies upgrade` and the completion of a
            // stopped first upgrade meet live workers of an earlier build;
            // the database does not admit this build's line yet. The
            // refusal has no field for the workers; they are logged here.
            SchemaInstallError::PreLineWorkersLive {
                stored, workers, ..
            } => {
                tracing::warn!(
                    workers = %workers.join(", "),
                    "workers of a build before the release line are live; the schema install \
                     did not run",
                );
                BrokerError::ReleaseLine(ReleaseLineRefusal::NotYetAdvanced {
                    stored,
                    own_line: RELEASE_LINE,
                })
            }
        }
    }
}

// ---- Classification and decision (pure) ----

/// Classifies the facts of one database against `chain` (Python
/// `classify_database`, with a chain of migrations in place of one).
fn classify(facts: SchemaFacts, chain: &[EmbeddedMigration]) -> Classification {
    match facts {
        SchemaFacts::NoLedger { horsies_tables, .. } if horsies_tables.is_empty() => {
            Classification::Settled(DatabaseState::Empty)
        }
        SchemaFacts::NoLedger {
            schema_version_table: true,
            horsies_tables,
        } => Classification::Settled(DatabaseState::Unsupported(SchemaRefusal::ZeroXPython {
            tables: horsies_tables,
        })),
        SchemaFacts::NoLedger {
            schema_version_table: false,
            horsies_tables,
        } => Classification::Settled(DatabaseState::Unsupported(
            SchemaRefusal::UnknownHorsiesObjects {
                tables: horsies_tables,
            },
        )),
        SchemaFacts::Ledger(bookkeeping) => classify_bookkeeping(bookkeeping, chain),
    }
}

/// Classifies the bookkeeping rows: a version above the chain (the stored
/// release line decides it next), then rows that do not start the chain,
/// then a failed or changed row.
fn classify_bookkeeping(bookkeeping: Bookkeeping, chain: &[EmbeddedMigration]) -> Classification {
    let Bookkeeping { applied, family } = bookkeeping;
    let own = newest_version(chain);
    let versions: Vec<i64> = applied.iter().map(|row| row.version).collect();
    if let Some(&stored) = versions.last().filter(|stored| **stored > own) {
        return Classification::AboveChain { stored, family };
    }
    if !starts_the_chain(&versions, chain) {
        return Classification::Settled(DatabaseState::Unsupported(
            SchemaRefusal::ForeignMigrations { versions },
        ));
    }
    match (
        first_broken_row(&applied, chain),
        applied.len() == chain.len(),
    ) {
        (Some(refusal), _) => Classification::Settled(DatabaseState::Unsupported(refusal)),
        (None, true) => Classification::ChainCurrent { family },
        (None, false) => Classification::Settled(DatabaseState::Behind {
            applied: applied.len(),
            family,
        }),
    }
}

/// Whether `versions` (ascending) are the first versions of `chain`: at
/// least the baseline, in chain order, with no gap and nothing else.
fn starts_the_chain(versions: &[i64], chain: &[EmbeddedMigration]) -> bool {
    !versions.is_empty()
        && versions.len() <= chain.len()
        && versions
            .iter()
            .zip(chain)
            .all(|(version, migration)| *version == migration.version)
}

/// The refusal of the first bookkeeping row that is recorded as failed or
/// holds another checksum than this build's.
fn first_broken_row(
    applied: &[AppliedMigration],
    chain: &[EmbeddedMigration],
) -> Option<SchemaRefusal> {
    applied.iter().zip(chain).find_map(|(row, migration)| {
        match (
            row.run,
            row.checksum.as_slice() == migration.checksum.as_slice(),
        ) {
            (RecordedRun::Failed, _) => Some(SchemaRefusal::MigrationIncomplete {
                version: row.version,
            }),
            (RecordedRun::Succeeded, false) => Some(SchemaRefusal::MigrationEdited {
                version: row.version,
                stored_checksum: row.checksum.clone(),
                own_checksum: migration.checksum.to_vec(),
            }),
            (RecordedRun::Succeeded, true) => None,
        }
    })
}

/// Whether `applied` (ascending) is exactly `chain`: the same versions in
/// the same order, each recorded as succeeded with the checksum of its
/// migration. Pure.
fn holds_exactly_the_chain(applied: &[AppliedMigration], chain: &[EmbeddedMigration]) -> bool {
    let versions: Vec<i64> = applied.iter().map(|row| row.version).collect();
    versions.len() == chain.len()
        && starts_the_chain(&versions, chain)
        && first_broken_row(applied, chain).is_none()
}

/// What the rows of [`READ_CHAIN_ROWS_AND_LATER_FAILURES`] say about a
/// database whose bookkeeping records versions above the chain of a build.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ChainBesideLaterRows {
    /// The rows at or below the newest version of the chain are exactly the
    /// chain, each recorded as succeeded with this build's checksum, and no
    /// row above it is recorded as failed.
    ChainWithNoFailedLater,
    /// The rows at or below the newest version of the chain are not exactly
    /// the chain.
    NotTheChain,
    /// The rows at or below the newest version of the chain are exactly the
    /// chain, and a row above it is recorded as failed: `version` is the
    /// oldest such row.
    LaterMigrationFailed { version: i64 },
}

/// Classifies `applied`, the rows of [`READ_CHAIN_ROWS_AND_LATER_FAILURES`]
/// in ascending version order, against `chain`: the rows at or below the
/// newest version of `chain` must be exactly `chain`
/// ([`holds_exactly_the_chain`]), and no row above it may be recorded as
/// failed. Pure.
fn chain_beside_later_rows(
    applied: &[AppliedMigration],
    chain: &[EmbeddedMigration],
) -> ChainBesideLaterRows {
    let own = newest_version(chain);
    let (own_rows, later_rows): (Vec<AppliedMigration>, Vec<AppliedMigration>) =
        applied.iter().cloned().partition(|row| row.version <= own);
    match holds_exactly_the_chain(&own_rows, chain) {
        false => ChainBesideLaterRows::NotTheChain,
        true => match oldest_failed_version(&later_rows) {
            Some(version) => ChainBesideLaterRows::LaterMigrationFailed { version },
            None => ChainBesideLaterRows::ChainWithNoFailedLater,
        },
    }
}

/// The version of the first row of `rows` that is recorded as failed. Pure.
fn oldest_failed_version(rows: &[AppliedMigration]) -> Option<i64> {
    rows.iter().find_map(|row| match row.run {
        RecordedRun::Failed => Some(row.version),
        RecordedRun::Succeeded => None,
    })
}

/// [`chain_beside_later_rows`] of `rows` of
/// [`READ_CHAIN_ROWS_AND_LATER_FAILURES`] against the embedded chain: the
/// test of the schema probe of the monitoring app, the same as the
/// install's ([`state_above_chain`]). Pure.
///
/// Errors: a row that does not decode.
#[cfg(feature = "web")]
pub(crate) fn rows_beside_the_embedded_chain(
    rows: &[Row],
) -> Result<ChainBesideLaterRows, RowDecodeError> {
    let applied = applied_migrations_of_chain_read(rows)?;
    Ok(chain_beside_later_rows(&applied, embedded_migrations()))
}

/// The rows of [`READ_CHAIN_ROWS_AND_LATER_FAILURES`] as applied
/// migrations, in the order of the read. Pure.
///
/// Errors: a row that does not decode.
fn applied_migrations_of_chain_read(rows: &[Row]) -> Result<Vec<AppliedMigration>, RowDecodeError> {
    rows.iter()
        .map(|row| applied_migration(row, &READ_CHAIN_ROWS_AND_LATER_FAILURES))
        .collect()
}

/// Whether the stored line of `reading` admits the migrations that a
/// database records after the chain of a build of line `own`: only the line
/// `own` that does not migrate, `SETTLED` at `own` or an advance requested
/// from `own`, whatever the advance holder. A worker of `own` meets the
/// drain in its release line check first, which refuses it or withdraws an
/// abandoned request. Pure.
pub(crate) fn later_migrations_admission(
    reading: LineReading,
    own: ReleaseLine,
) -> LaterMigrationsAdmission {
    match reading {
        LineReading::Stored {
            stage: LineStage::Settled { line },
            ..
        } if line == own => LaterMigrationsAdmission::OwnLine,
        LineReading::Stored {
            stage: LineStage::AdvanceRequested { from, .. },
            ..
        } if from == own => LaterMigrationsAdmission::OwnLine,
        LineReading::Stored {
            stage:
                LineStage::Settled { .. }
                | LineStage::NotSettled
                | LineStage::AdvanceRequested { .. }
                | LineStage::Migrating { .. },
            ..
        }
        | LineReading::NoSchema
        | LineReading::SchemaBeforeLine
        | LineReading::FirstUpgradeStopped { .. }
        | LineReading::NotSettled => LaterMigrationsAdmission::NotAdmitted,
    }
}

/// What the install does for `state`, for a client of family `own`
/// (Python `decide_install`).
fn decide(state: &DatabaseState, own: ClientFamily) -> InstallAction {
    match state {
        DatabaseState::Empty => InstallAction::ApplyFrom(0),
        DatabaseState::Behind { applied, family } => match family {
            RecordedFamily::Recorded(stored) if *stored != own => other_family(*stored, own),
            RecordedFamily::Recorded(_) | RecordedFamily::NotRecorded => {
                InstallAction::ApplyFrom(*applied)
            }
        },
        // Later migrations of this build's own line change nothing: the
        // install neither applies nor checks them.
        DatabaseState::Current {
            family,
            readers,
            later: LaterMigrations::NotRecorded | LaterMigrations::OfOwnLine { .. },
        } => match (family, readers) {
            (RecordedFamily::Recorded(stored), _) if *stored != own => other_family(*stored, own),
            (RecordedFamily::Recorded(_), ReaderPresence::Published) => InstallAction::Ready,
            (RecordedFamily::Recorded(_), ReaderPresence::Missing)
            | (RecordedFamily::NotRecorded, ReaderPresence::Published | ReaderPresence::Missing) => {
                InstallAction::CompleteInstall
            }
        },
        DatabaseState::Unsupported(refusal) => {
            InstallAction::Refuse(InstallRefusal::Schema(refusal.clone()))
        }
    }
}

fn other_family(stored: ClientFamily, own: ClientFamily) -> InstallAction {
    InstallAction::Refuse(InstallRefusal::OtherFamily { stored, own })
}

// ---- Index steps of a migration ----

/// The suffix of the name under which a replacement index is built.
const BUILD_SUFFIX: &str = "_build";

/// The suffix of the name to which an index on its way out is renamed
/// before its concurrent drop.
const CLAIM_SUFFIX: &str = "_claim";

/// The longest declared index name: the build and claim names stay inside
/// PostgreSQL's 63-byte identifier limit. A test of the chain checks every
/// declared name against it.
#[cfg_attr(not(test), allow(dead_code))]
const MAX_STEP_INDEX_NAME_BYTES: usize = crate::db::MAX_IDENTIFIER_BYTES - BUILD_SUFFIX.len();

const _: () = assert!(BUILD_SUFFIX.len() == CLAIM_SUFFIX.len());

/// One index that a migration gives its declared form outside a transaction
/// (Python 0.7.0 `RecoveryIndex`, in `core/schemas/recovery.py` of that
/// release's package). Built
/// by [`exact_index!`], which writes every statement text at compile time
/// from the name, the table and the definition, so no text is built at run
/// time. Each name is an unquoted identifier of at most
/// [`MAX_STEP_INDEX_NAME_BYTES`] bytes (checked by a test of the chain).
#[derive(Clone, Copy, Debug)]
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) struct ExactIndex {
    name: &'static str,
    table: &'static str,
    build_name: &'static str,
    claim_name: &'static str,
    /// `CREATE INDEX CONCURRENTLY <name> ON <table> <definition>`.
    create: SqlScript,
    /// The same index under the build name.
    build: SqlScript,
    /// The declared form on a temporary copy of the table's columns
    /// (`horsies_expected_index_idx`), dropped with the transaction.
    expected: SqlScript,
    /// `ALTER INDEX <name> RENAME TO <claim name>`.
    claim: SqlScript,
    /// `ALTER INDEX <build name> RENAME TO <name>`.
    promote: SqlScript,
    /// `DROP INDEX CONCURRENTLY <build name>`.
    drop_build: SqlScript,
    /// `DROP INDEX CONCURRENTLY <claim name>`.
    drop_claim: SqlScript,
}

/// One index that a migration retires (Python 0.7.0 `RetiredIndex`). Built
/// by [`retired_index!`].
#[derive(Clone, Copy, Debug)]
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) struct RetiredIndex {
    name: &'static str,
    table: &'static str,
    claim_name: &'static str,
    /// `ALTER INDEX <name> RENAME TO <claim name>`.
    claim: SqlScript,
    /// `DROP INDEX CONCURRENTLY <claim name>`.
    drop_claim: SqlScript,
}

/// An [`ExactIndex`] from its name, its table and its definition (the text
/// after `ON <table>`: key, `INCLUDE` columns, predicate).
#[cfg_attr(not(test), allow(unused_macros))]
macro_rules! exact_index {
    ($name:literal, $table:literal, $definition:literal) => {
        ExactIndex {
            name: $name,
            table: $table,
            build_name: concat!($name, "_build"),
            claim_name: concat!($name, "_claim"),
            create: SqlScript::new(
                concat!("create_index_", $name),
                concat!(
                    "CREATE INDEX CONCURRENTLY ",
                    $name,
                    " ON ",
                    $table,
                    " ",
                    $definition
                ),
            ),
            build: SqlScript::new(
                concat!("build_index_", $name),
                concat!(
                    "CREATE INDEX CONCURRENTLY ",
                    $name,
                    "_build ON ",
                    $table,
                    " ",
                    $definition
                ),
            ),
            expected: SqlScript::new(
                concat!("expected_index_", $name),
                concat!(
                    "CREATE TEMP TABLE horsies_expected_index (LIKE ",
                    $table,
                    ") ON COMMIT DROP; ",
                    "CREATE INDEX horsies_expected_index_idx ON horsies_expected_index ",
                    $definition
                ),
            ),
            claim: SqlScript::new(
                concat!("claim_index_", $name),
                concat!("ALTER INDEX ", $name, " RENAME TO ", $name, "_claim"),
            ),
            promote: SqlScript::new(
                concat!("promote_index_", $name),
                concat!("ALTER INDEX ", $name, "_build RENAME TO ", $name),
            ),
            drop_build: SqlScript::new(
                concat!("drop_build_", $name),
                concat!("DROP INDEX CONCURRENTLY ", $name, "_build"),
            ),
            drop_claim: SqlScript::new(
                concat!("drop_claim_", $name),
                concat!("DROP INDEX CONCURRENTLY ", $name, "_claim"),
            ),
        }
    };
}

/// A [`RetiredIndex`] from its name and its table.
#[cfg_attr(not(test), allow(unused_macros))]
macro_rules! retired_index {
    ($name:literal, $table:literal) => {
        RetiredIndex {
            name: $name,
            table: $table,
            claim_name: concat!($name, "_claim"),
            claim: SqlScript::new(
                concat!("claim_retired_index_", $name),
                concat!("ALTER INDEX ", $name, " RENAME TO ", $name, "_claim"),
            ),
            drop_claim: SqlScript::new(
                concat!("drop_retired_index_", $name),
                concat!("DROP INDEX CONCURRENTLY ", $name, "_claim"),
            ),
        }
    };
}

/// Who holds the relation name `$1`: `ABSENT` (no relation), `TABLE` (an
/// index of the table `$2`), `OTHER` (another relation, or an index of
/// another table). Python 0.7.0 `_relation_owner`.
static READ_INDEX_HOLDER: TypedStatement = TypedStatement::new(
    "read_index_holder",
    "SELECT CASE
         WHEN to_regclass($1) IS NULL THEN 'ABSENT'
         WHEN EXISTS (
             SELECT 1 FROM pg_index AS i
             WHERE i.indexrelid = to_regclass($1) AND i.indrelid = to_regclass($2)
         ) THEN 'TABLE'
         ELSE 'OTHER'
     END AS holder",
    &[ParameterType::Text, ParameterType::Text],
);

/// Whether the index `$1` of the table `$2` has the form of
/// `horsies_expected_index_idx`, which the same transaction built from the
/// declared definition (Python 0.7.0 `_INDEX_FORMS_MATCH_SQL`): access
/// method, validity, readiness, liveness, uniqueness, exclusion, the key and
/// INCLUDE columns as `pg_get_indexdef` writes each, operator classes,
/// collations, options and predicate. An invalid index (an interrupted
/// concurrent build) does not match.
static READ_INDEX_FORM_MATCHES: TypedStatement = TypedStatement::new(
    "read_index_form_matches",
    "WITH shape AS (
         SELECT ic.oid AS index_oid,
                jsonb_build_object(
                    'method', am.amname, 'valid', i.indisvalid,
                    'ready', i.indisready, 'live', i.indislive,
                    'unique', i.indisunique, 'exclusion', i.indisexclusion,
                    'immediate', i.indimmediate, 'key_count', i.indnkeyatts,
                    'attribute_count', i.indnatts,
                    'has_expressions', i.indexprs IS NOT NULL,
                    'columns', (
                        SELECT jsonb_agg(pg_get_indexdef(i.indexrelid, n, FALSE) ORDER BY n)
                        FROM generate_series(1, i.indnatts) AS n
                    ),
                    'operator_classes', to_jsonb(i.indclass::oid[]),
                    'collations', to_jsonb(i.indcollation::oid[]),
                    'options', to_jsonb(i.indoption::smallint[]),
                    'predicate', pg_get_expr(i.indpred, i.indrelid)
                ) AS form
         FROM pg_index AS i
         JOIN pg_class AS ic ON ic.oid = i.indexrelid
         JOIN pg_am AS am ON am.oid = ic.relam
     )
     SELECT (
         SELECT s.form FROM shape AS s
         WHERE s.index_oid = to_regclass('horsies_expected_index_idx')
     ) IS NOT DISTINCT FROM (
         SELECT s.form FROM shape AS s
         JOIN pg_index AS i ON i.indexrelid = s.index_oid
         WHERE s.index_oid = to_regclass($1) AND i.indrelid = to_regclass($2)
     ) AS matches",
    &[ParameterType::Text, ParameterType::Text],
);

/// Who holds the name of an index.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum IndexHolder {
    /// No relation has the name.
    Absent,
    /// An index of the declared table has the name.
    Table,
    /// Another relation has the name.
    Other,
}

/// The state of an exact index under its name (Python 0.7.0 `IndexState`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ExactIndexState {
    /// No relation has the name.
    Absent,
    /// The table holds an index of the name, valid and of the declared form.
    Matches,
    /// The table holds an index of the name of another form, or an invalid
    /// one.
    Differs,
}

/// Reads who holds `name`, against `table` ([`READ_INDEX_HOLDER`]), within
/// `deadline`.
async fn index_holder_on(
    connection: &mut PooledConnection,
    name: &'static str,
    table: &'static str,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<IndexHolder, SchemaInstallError> {
    let statement = &READ_INDEX_HOLDER;
    let rows = query_on(
        connection,
        log,
        &statement.bind().value(&name).value(&table).finish(),
        deadline,
    )
    .await?;
    index_holder_of(&one_row(rows, statement)?)
}

/// [`index_holder_on`] inside `transaction`.
async fn index_holder_in(
    transaction: &mut Transaction<'_>,
    name: &'static str,
    table: &'static str,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<IndexHolder, SchemaInstallError> {
    let statement = &READ_INDEX_HOLDER;
    let rows = query_in(
        transaction,
        log,
        &statement.bind().value(&name).value(&table).finish(),
        deadline,
    )
    .await?;
    index_holder_of(&one_row(rows, statement)?)
}

fn index_holder_of(row: &Row) -> Result<IndexHolder, SchemaInstallError> {
    let statement = &READ_INDEX_HOLDER;
    let holder: String = column(row, statement, "holder")?;
    match holder.as_str() {
        "ABSENT" => Ok(IndexHolder::Absent),
        "TABLE" => Ok(IndexHolder::Table),
        "OTHER" => Ok(IndexHolder::Other),
        other => Err(SchemaInstallError::RowDecode(RowDecodeError::Shape {
            statement: statement.name(),
            reason: format!("unknown index holder {other:?}"),
        })),
    }
}

/// The refusal for a name of migration `version` that another relation
/// holds.
fn name_held_elsewhere(
    version: i64,
    index: &'static str,
    table: &'static str,
) -> SchemaInstallError {
    SchemaInstallError::Refused(SchemaRefusal::IndexNameHeldElsewhere {
        version,
        index,
        table,
    })
}

/// Gives each exact index of `migration` its declared form under its name,
/// outside a transaction (Python 0.7.0 `_install_exact_indexes`):
/// 1. the build and claim indexes of the name that an interrupted install
///    left on the table are dropped concurrently;
/// 2. an index of the declared form is kept; an absent one is built
///    concurrently under its name; one of another form, or an invalid one,
///    is replaced ([`replace_exact_index`]), so the table keeps an index of
///    the name throughout.
///
/// Errors: `Refused(IndexNameHeldElsewhere)` when a relation other than an
/// index of the table holds the name, the build name or the claim name;
/// `Statement` or `RowDecode` when a step fails. A concurrent build that
/// fails leaves an invalid index, which the next install replaces or drops.
async fn install_exact_indexes(
    connection: &mut PooledConnection,
    lock: &InstallLockHeld,
    migration: &EmbeddedMigration,
    log: StatementLog,
) -> Result<(), SchemaInstallError> {
    for index in migration.exact_indexes {
        drop_leftover(
            connection,
            lock,
            migration.version,
            index.build_name,
            index.table,
            &index.drop_build,
            log,
        )
        .await?;
        drop_leftover(
            connection,
            lock,
            migration.version,
            index.claim_name,
            index.table,
            &index.drop_claim,
            log,
        )
        .await?;
        match inspect_exact_index(connection, lock, migration.version, index, log).await? {
            ExactIndexState::Matches => {}
            ExactIndexState::Absent => {
                tracing::info!(
                    index = index.name,
                    "building an index of a schema migration"
                );
                run_concurrent_change(connection, lock, &index.create, log).await?;
            }
            ExactIndexState::Differs => {
                tracing::info!(
                    index = index.name,
                    "replacing an index of a schema migration"
                );
                replace_exact_index(connection, lock, migration.version, index, log).await?;
            }
        }
    }
    Ok(())
}

/// Drops the index `name` with `drop` when an index of `table` holds the
/// name (a build or claim index that an interrupted install left).
///
/// Errors: `Refused(IndexNameHeldElsewhere)` when another relation holds the
/// name; `Statement` or `RowDecode` when a step fails.
async fn drop_leftover(
    connection: &mut PooledConnection,
    lock: &InstallLockHeld,
    version: i64,
    name: &'static str,
    table: &'static str,
    drop: &SqlScript,
    log: StatementLog,
) -> Result<(), SchemaInstallError> {
    match index_holder_on(connection, name, table, log, lock.step_deadline()).await? {
        IndexHolder::Absent => Ok(()),
        IndexHolder::Other => Err(name_held_elsewhere(version, name, table)),
        IndexHolder::Table => {
            tracing::info!(
                index = name,
                "dropping an index that an interrupted install left"
            );
            run_concurrent_change(connection, lock, drop, log).await
        }
    }
}

/// The session `statement_timeout` before a schema change in autocommit.
static READ_SESSION_STATEMENT_TIMEOUT: TypedStatement = TypedStatement::new(
    "read_session_statement_timeout",
    "SELECT current_setting('statement_timeout') AS statement_timeout",
    &[],
);

/// `set_config('statement_timeout', $1, false)`: the session statement
/// timeout, as text (`0`, or the value read before the change).
static SET_SESSION_STATEMENT_TIMEOUT: TypedStatement = TypedStatement::new(
    "set_session_statement_timeout",
    "SELECT set_config('statement_timeout', $1, false)",
    &[ParameterType::Text],
);

/// The session `statement_timeout` with which a schema change in autocommit
/// runs: none.
const NO_STATEMENT_TIMEOUT: &str = "0";

/// Runs one schema change in autocommit (an index build or drop that no
/// transaction block may hold) with no statement timeout: the session
/// `statement_timeout` is set to 0 before it and set back to the value read
/// before it after, so that a role or database default does not cancel it.
/// The read and the setting are one step; the setting back is another,
/// after the change ran with no deadline.
///
/// Errors: `Statement` or `RowDecode` from the read or a setting, or the
/// change's own `Statement`; the change's failure wins. A failed setting
/// back discards the connection, so no pooled connection keeps the
/// timeout of 0.
async fn run_concurrent_change(
    connection: &mut PooledConnection,
    lock: &InstallLockHeld,
    script: &SqlScript,
    log: StatementLog,
) -> Result<(), SchemaInstallError> {
    let deadline = lock.step_deadline();
    let rows = query_on(
        connection,
        log,
        &READ_SESSION_STATEMENT_TIMEOUT.bind().finish(),
        deadline,
    )
    .await?;
    let prior: String = column(
        &one_row(rows, &READ_SESSION_STATEMENT_TIMEOUT)?,
        &READ_SESSION_STATEMENT_TIMEOUT,
        "statement_timeout",
    )?;
    set_session_statement_timeout(connection, NO_STATEMENT_TIMEOUT, log, deadline).await?;
    let changed = connection
        .run_schema_change(&SchemaChange::of(script), lock)
        .await;
    let restored =
        set_session_statement_timeout(connection, &prior, log, lock.step_deadline()).await;
    match (changed, restored) {
        (Ok(()), Ok(())) => Ok(()),
        (Err(failure), Ok(())) => Err(failure.into()),
        (changed, Err(failure)) => {
            connection.discard();
            match changed {
                Ok(()) => Err(failure.into()),
                Err(change_failure) => Err(change_failure.into()),
            }
        }
    }
}

/// Sets the session `statement_timeout` to `value` within `deadline`.
async fn set_session_statement_timeout(
    connection: &mut PooledConnection,
    value: &str,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<(), StatementFailure> {
    let _set = query_on(
        connection,
        log,
        &SET_SESSION_STATEMENT_TIMEOUT.bind().value(&value).finish(),
        deadline,
    )
    .await?;
    Ok(())
}

/// Reads the state of `index` in a transaction that is rolled back: the
/// declared form is built on a temporary table and compared
/// ([`READ_INDEX_FORM_MATCHES`]). Changes nothing.
///
/// Errors: `Refused(IndexNameHeldElsewhere)` when another relation holds the
/// name; `Statement` or `RowDecode` when a step fails.
async fn inspect_exact_index(
    connection: &mut PooledConnection,
    lock: &InstallLockHeld,
    version: i64,
    index: &ExactIndex,
    log: StatementLog,
) -> Result<ExactIndexState, SchemaInstallError> {
    let deadline = lock.step_deadline();
    let mut transaction = connection
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await?;
    let state = inspect_in(&mut transaction, lock, version, index, log, deadline).await;
    // The transaction read the catalog and built the temporary form only.
    // The build ran with no deadline: the rollback is a new step.
    let _rolled_back: RollbackOutcome = transaction.rollback(lock.step_deadline()).await;
    state
}

async fn inspect_in(
    transaction: &mut Transaction<'_>,
    lock: &InstallLockHeld,
    version: i64,
    index: &ExactIndex,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<ExactIndexState, SchemaInstallError> {
    match index_holder_in(transaction, index.name, index.table, log, deadline).await? {
        IndexHolder::Absent => return Ok(ExactIndexState::Absent),
        IndexHolder::Other => return Err(name_held_elsewhere(version, index.name, index.table)),
        IndexHolder::Table => {}
    }
    transaction
        .run_schema_change(&SchemaChange::of(&index.expected), lock)
        .await?;
    let statement = &READ_INDEX_FORM_MATCHES;
    // The build ran with no deadline: the read after it is a new step.
    let deadline = lock.step_deadline();
    let rows = query_in(
        transaction,
        log,
        &statement
            .bind()
            .value(&index.name)
            .value(&index.table)
            .finish(),
        deadline,
    )
    .await?;
    let matches: bool = column(&one_row(rows, statement)?, statement, "matches")?;
    Ok(match matches {
        true => ExactIndexState::Matches,
        false => ExactIndexState::Differs,
    })
}

/// Replaces the index of the name by the declared form (Python 0.7.0
/// `_replace_index`): builds it concurrently under the build name, then in
/// one transaction renames the old index to the claim name and the built
/// one to the name ([`swap_in_built_index`]), then drops the claim index
/// concurrently. Readers of the table see the old index or the new one under
/// the name, never neither.
///
/// Errors: those of the steps. A failure leaves the old index under the
/// name, or under the claim name next to the new one; the next install
/// drops the leftover.
async fn replace_exact_index(
    connection: &mut PooledConnection,
    lock: &InstallLockHeld,
    version: i64,
    index: &ExactIndex,
    log: StatementLog,
) -> Result<(), SchemaInstallError> {
    run_concurrent_change(connection, lock, &index.build, log).await?;
    swap_in_built_index(connection, lock, version, index, log).await?;
    run_concurrent_change(connection, lock, &index.drop_claim, log).await
}

/// The rename pair of [`replace_exact_index`], in one READ COMMITTED
/// transaction (Python 0.7.0 `_swap_in_built_index`): the name must still
/// be an index of the table, and after the rename the claim name must be
/// that index.
///
/// Errors: `Refused(IndexNameHeldElsewhere)` when the name is no longer an
/// index of the table, or the claim name is another relation after the
/// rename; nothing is renamed then. `Statement` or `RowDecode` when a step
/// fails; the transaction is rolled back.
async fn swap_in_built_index(
    connection: &mut PooledConnection,
    lock: &InstallLockHeld,
    version: i64,
    index: &ExactIndex,
    log: StatementLog,
) -> Result<(), SchemaInstallError> {
    let deadline = lock.step_deadline();
    let mut transaction = connection
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await?;
    // The renames ran with no deadline: the end of the transaction is a new
    // step.
    match swap_in(&mut transaction, lock, version, index, log, deadline).await {
        Ok(()) => Ok(transaction.commit(lock.step_deadline()).await?),
        Err(failure) => {
            let _rolled_back: RollbackOutcome = transaction.rollback(lock.step_deadline()).await;
            Err(failure)
        }
    }
}

async fn swap_in(
    transaction: &mut Transaction<'_>,
    lock: &InstallLockHeld,
    version: i64,
    index: &ExactIndex,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<(), SchemaInstallError> {
    match index_holder_in(transaction, index.name, index.table, log, deadline).await? {
        IndexHolder::Table => {}
        IndexHolder::Absent | IndexHolder::Other => {
            return Err(name_held_elsewhere(version, index.name, index.table))
        }
    }
    transaction
        .run_schema_change(&SchemaChange::of(&index.claim), lock)
        .await?;
    // The rename ran with no deadline: the read after it is a new step.
    let after = lock.step_deadline();
    match index_holder_in(transaction, index.claim_name, index.table, log, after).await? {
        IndexHolder::Table => {}
        IndexHolder::Absent | IndexHolder::Other => {
            return Err(name_held_elsewhere(version, index.name, index.table))
        }
    }
    Ok(transaction
        .run_schema_change(&SchemaChange::of(&index.promote), lock)
        .await?)
}

/// Drops each retired index of `migrations` concurrently, outside a
/// transaction, after the bookkeeping row of the last of them committed
/// (Python 0.7.0 `remove_retired_indexes`): the claim index that an
/// interrupted removal left is dropped; an index of the name on its table is
/// renamed to the claim name (in a transaction that checks the holder before
/// and after) and dropped. An absent name is skipped.
///
/// Errors: `Refused(IndexNameHeldElsewhere)` when another relation holds the
/// name or the claim name; `Statement` or `RowDecode` when a step fails. A
/// failed removal leaves the index, or its claim index, for the next
/// migration that an install applies.
async fn remove_retired_indexes(
    connection: &mut PooledConnection,
    lock: &InstallLockHeld,
    migrations: &[EmbeddedMigration],
    log: StatementLog,
) -> Result<(), SchemaInstallError> {
    for migration in migrations {
        for index in migration.retired_indexes {
            drop_leftover(
                connection,
                lock,
                migration.version,
                index.claim_name,
                index.table,
                &index.drop_claim,
                log,
            )
            .await?;
            match claim_retired_index(connection, lock, migration.version, index, log).await? {
                RetiredClaim::Claimed => {
                    tracing::info!(index = index.name, "dropping a retired index");
                    run_concurrent_change(connection, lock, &index.drop_claim, log).await?;
                }
                RetiredClaim::Absent => {}
            }
        }
    }
    Ok(())
}

/// What [`claim_retired_index`] found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RetiredClaim {
    /// No relation has the name: nothing to remove.
    Absent,
    /// The index was renamed to its claim name.
    Claimed,
}

/// Renames the retired index to its claim name in one READ COMMITTED
/// transaction when an index of its table holds the name (Python 0.7.0
/// `_claim_retired_index`).
///
/// Errors: `Refused(IndexNameHeldElsewhere)` when another relation holds the
/// name, or the claim name after the rename; the transaction is rolled back.
async fn claim_retired_index(
    connection: &mut PooledConnection,
    lock: &InstallLockHeld,
    version: i64,
    index: &RetiredIndex,
    log: StatementLog,
) -> Result<RetiredClaim, SchemaInstallError> {
    let deadline = lock.step_deadline();
    let mut transaction = connection
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await?;
    // The rename ran with no deadline: the end of the transaction is a new
    // step.
    match claim_in(&mut transaction, lock, version, index, log, deadline).await {
        Ok(claim) => {
            transaction.commit(lock.step_deadline()).await?;
            Ok(claim)
        }
        Err(failure) => {
            let _rolled_back: RollbackOutcome = transaction.rollback(lock.step_deadline()).await;
            Err(failure)
        }
    }
}

async fn claim_in(
    transaction: &mut Transaction<'_>,
    lock: &InstallLockHeld,
    version: i64,
    index: &RetiredIndex,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<RetiredClaim, SchemaInstallError> {
    match index_holder_in(transaction, index.name, index.table, log, deadline).await? {
        IndexHolder::Absent => return Ok(RetiredClaim::Absent),
        IndexHolder::Other => return Err(name_held_elsewhere(version, index.name, index.table)),
        IndexHolder::Table => {}
    }
    transaction
        .run_schema_change(&SchemaChange::of(&index.claim), lock)
        .await?;
    // The rename ran with no deadline: the read after it is a new step.
    let after = lock.step_deadline();
    match index_holder_in(transaction, index.claim_name, index.table, log, after).await? {
        IndexHolder::Table => Ok(RetiredClaim::Claimed),
        IndexHolder::Absent | IndexHolder::Other => {
            Err(name_held_elsewhere(version, index.name, index.table))
        }
    }
}

// ---- The install ----

/// Installs the schema for a client of family `own` through `pool`, the
/// session-work pool ([`crate::broker::pools::BrokerPools::session_work`]):
/// the steps of the module documentation.
///
/// Writes only under the install lock; each migration commits with its
/// bookkeeping row (on an empty database, migrations 1000 through 1012 in
/// one transaction: [`chain_transactions`]), and the first migration that
/// admits this client's family also with this client's family row
/// ([`family_row_at`]). Does not
/// check the family before the writes of other operations
/// (`PostgresBroker::ensure_client_family_for_write` does).
///
/// Errors ([`SchemaInstallError`]):
/// - `Refused`, `OtherFamily`: nothing was changed; not retryable. A
///   database at this build's release line (`SETTLED` at it, or an advance
///   requested from it) that holds this build's chain followed by later
///   migrations is not refused: the later migrations belong to a later
///   build of the same line ([`LaterMigrations::OfOwnLine`]).
/// - `Lock(WaitBoundReached)`: another installer held the lock for the
///   whole wait; this call changed nothing; retryable.
/// - `Lock(OwnershipLost)`: the install completed and the release found no
///   lock; retryable: the next install reads the committed state again.
/// - `Statement`: a statement outside a migration transaction failed (the
///   state read, the lock, the index steps).
/// - `InMigration`: a statement of the transaction of migration `version`
///   failed, a deadlock on the last run included. Migrations committed
///   before the failure stay; on an empty database a failure at or before
///   migration 1012 leaves it empty. On a database with no family row, a failure
///   before the migration that admits this client's family commits leaves
///   none; the next install, of any client family, applies the rest of the
///   chain and writes its own row.
/// - `RowDecode`: a row of the state read has another shape; not retryable.
/// - `LockWaitExhausted`: a migration transaction met its lock wait on
///   every run; the migrations before it stay committed; retryable.
/// - `ReleaseLine`: the stored release line, read again under the install
///   lock before any migration, refuses a process of this build under
///   `rule`; nothing was changed; not retryable.
/// - `PreLineWorkersLive`: the install continues into a database with no
///   release line under [`InstallLineRule::Upgrade`], or into a first
///   upgrade that stopped before the release line table
///   ([`LineReading::FirstUpgradeStopped`]), and workers of a build before
///   the release line hold their liveness lock; nothing was changed;
///   retryable after they stop.
/// - `ReleaseLineChanged`: that read found an abandoned advance request of
///   a worker's line that the check before the lock had not found, or,
///   under [`InstallLineRule::Upgrade`], a line that the upgrade does not
///   install into; nothing was changed; retryable. Also when the settle of
///   an advance in the last migration's transaction found no `MIGRATING`
///   to this line (that transaction rolled back).
///
/// # Panics
///
/// When a pending `Exclusive` or `NeedsAdvance` migration meets a database
/// settled at this build's own release line
/// ([`AdvanceAdmission::ReleaseDefect`]): a defect of the release.
pub(crate) async fn install_schema_on(
    pool: &CorePool,
    own: ClientFamily,
    rule: InstallLineRule,
    lock: InstallLockPlan,
    log: StatementLog,
) -> Result<InstallRan, SchemaInstallError> {
    install_chain_on(pool, embedded_migrations(), own, rule, lock, log).await
}

/// Why [`install_chain_through_on`] installed nothing, or stopped part way.
#[derive(Debug, thiserror::Error)]
pub enum InstallThroughError {
    /// `version` is below the first migration of the chain (the baseline,
    /// 1000): it names no migration. Nothing was changed. Not retryable.
    #[error("install through {version}: the chain starts at migration {first}")]
    BelowChain { version: i64, first: i64 },
    /// `version` is above the newest migration of the chain. Nothing was
    /// changed. Not retryable.
    #[error("install through {version}: the chain ends at migration {newest}")]
    AboveChain { version: i64, newest: i64 },
    /// `version` lies inside the chain, and no migration has it. Nothing
    /// was changed. Not retryable.
    #[error("install through {version}: no migration of the chain has this version")]
    NotInChain { version: i64 },
    /// `version` is a migration of this build's release line (from
    /// `line_start`), and migration `pending` after it runs only in an
    /// advance: the install would settle this build's line with `pending`
    /// not applied, and no later install can apply it. An install through a
    /// version stops before `line_start` (the line before this build's) or
    /// at the newest migration. Nothing was changed. Not retryable.
    #[error(
        "install through {version}: it settles this build's release line (from migration \
         {line_start}) with migration {pending} pending, which runs only in an advance; install \
         through a migration before {line_start} or through the newest one"
    )]
    InsideThisLine {
        version: i64,
        line_start: i64,
        pending: i64,
    },
    /// The database holds a `horsies_` table: the install through a version
    /// starts on an empty database only. Nothing was changed. Not
    /// retryable.
    #[error("install through {version}: the database is not empty")]
    DatabaseNotEmpty { version: i64 },
    /// The pools of the handle could not open. Nothing was written.
    #[error("install through {version}: the pools of the handle did not open: {cause}")]
    PoolSettingsRefused {
        version: i64,
        cause: crate::broker::PoolSettingsError,
    },
    /// The connection, the state read, the install lock or a statement of
    /// the install failed, as the install of the whole chain reports it:
    /// [`SchemaInstallError::InMigration`] names the migration whose
    /// transaction failed. The migrations committed before the failure stay
    /// committed; the database is then not empty, and a second call refuses
    /// it.
    #[error("install through {version}: {cause}")]
    Install {
        version: i64,
        cause: SchemaInstallError,
    },
}

/// The end position (not included) of the chain with `versions`, in apply
/// order, through migration `through`. Pure.
///
/// Errors: `BelowChain`, `AboveChain` or `NotInChain`.
fn end_of_chain_through(versions: &[i64], through: i64) -> Result<usize, InstallThroughError> {
    let (Some(&first), Some(&newest)) = (versions.first(), versions.last()) else {
        panic!("the embedded horsies migration chain is non-empty");
    };
    match versions.iter().position(|&version| version == through) {
        Some(position) => Ok(position + 1),
        None if through < first => Err(InstallThroughError::BelowChain {
            version: through,
            first,
        }),
        None if through > newest => Err(InstallThroughError::AboveChain {
            version: through,
            newest,
        }),
        None => Err(InstallThroughError::NotInChain { version: through }),
    }
}

/// Refuses an install through `through`, the first `end` migrations of the
/// embedded chain, when it settles this build's line
/// ([`release_line_of_chain_of`]) and a migration after it runs only in an
/// advance ([`advance_rule`]): that migration would be pending on a database
/// settled at this build's own line ([`AdvanceAdmission::ReleaseDefect`]).
/// With this build's chain, an install through 1030 to 1038 is refused, and
/// one through 1029 or through the newest migration is not. Pure.
///
/// Errors: `InsideThisLine`, with the first such pending migration.
fn refuse_a_stop_inside_this_line(through: i64, end: usize) -> Result<(), InstallThroughError> {
    let pending = embedded_migrations()[end..].iter().find(|migration| {
        match advance_rule(migration.locking, migration.contract) {
            AdvanceRule::OnlyInAnAdvance => true,
            AdvanceRule::AnyStage => false,
        }
    });
    match (release_line_of_chain_of(end) == RELEASE_LINE, pending) {
        (true, Some(pending)) => Err(InstallThroughError::InsideThisLine {
            version: through,
            line_start: RELEASE_LINE_START_MIGRATION_VERSION,
            pending: pending.version,
        }),
        (true, None) | (false, _) => Ok(()),
    }
}

/// The release line of a database that holds the first `end` migrations of
/// the embedded chain: this build's line when they include the first
/// migration of this build's line ([`RELEASE_LINE_START_MIGRATION_VERSION`]);
/// the line before this build's otherwise. Pure.
///
/// # Panics
///
/// When this build's line is 1, which has no line before it.
fn release_line_of_chain_of(end: usize) -> ReleaseLine {
    let first_of_this_line = embedded_migrations()
        .iter()
        .position(|migration| migration.version == RELEASE_LINE_START_MIGRATION_VERSION)
        .expect("the first migration of this build's line is a link of the chain");
    match end > first_of_this_line {
        true => RELEASE_LINE,
        false => ReleaseLine::from_stored(RELEASE_LINE.as_sql() - 1)
            .unwrap_or_else(|cause| panic!("the line before this build's: {cause}")),
    }
}

/// Applies the migrations at positions `first` up to `end` (not included) of
/// the embedded chain, with the bookkeeping of an install: the version rows,
/// the family row of `own`, and the first release line row, settled at
/// [`release_line_of_chain_of`]`(end)`. The one implementation of an install
/// through a version. Does not run an advance.
///
/// The caller holds the install lock (`lock`) on `connection`.
///
/// Errors: as [`apply_chain`].
async fn apply_embedded_prefix(
    connection: &mut PooledConnection,
    lock: &InstallLockHeld,
    own: ClientFamily,
    first: usize,
    end: usize,
    log: StatementLog,
) -> Result<(), RunFailure> {
    apply_chain(
        connection,
        lock,
        &embedded_migrations()[..end],
        first,
        own,
        ChainSettle::FirstLine(release_line_of_chain_of(end)),
        log,
    )
    .await
}

/// Installs the embedded chain on an empty database through migration
/// `through` (included) for a client of family `own`, under the fleet
/// install lock `lock`: a database as a build whose chain ends at that
/// migration leaves it. It writes what an install writes: the bookkeeping
/// row of each migration, the family row of `own` and the first release
/// line row, which is this build's line when the migrations include the
/// first one of this build's line and the line before it otherwise. It runs
/// no advance, no coverage pass and no later migration. Its only caller is
/// the fault harness, which builds the database of a row at a version
/// before a migration that cannot be undone.
///
/// Errors ([`InstallThroughError`]): `BelowChain`, `AboveChain`, `NotInChain`,
/// `InsideThisLine` and `DatabaseNotEmpty` (read under the lock) changed
/// nothing. `Install`
/// carries the failure of the connection, the state read, the lock or a statement; the migrations
/// that committed before it stay.
pub(crate) async fn install_chain_through_on(
    pool: &CorePool,
    own: ClientFamily,
    through: i64,
    lock: InstallLockPlan,
    log: StatementLog,
) -> Result<(), InstallThroughError> {
    let install = |cause: SchemaInstallError| InstallThroughError::Install {
        version: through,
        cause,
    };
    let end = end_of_chain_through(&shipped_versions(), through)?;
    refuse_a_stop_inside_this_line(through, end)?;
    let mut session = LockSession::acquire(pool, lock, log)
        .await
        .map_err(install)?;
    let installed = install_prefix_under_lock(&mut session, own, through, end, log).await;
    let released = session.release(lock.key, log).await;
    match (installed, released) {
        (Ok(()), released) => released.map_err(install),
        (Err(error), released) => {
            if let Err(lost) = released {
                tracing::warn!(
                    error = %lost,
                    "the schema install lock was not released cleanly after a failed install \
                     through a version: {lost}",
                );
            }
            Err(error)
        }
    }
}

/// Reads the state on the connection that holds the install lock, then
/// applies the first `end` migrations of the embedded chain when the database
/// is empty. The read is under the lock: an installer that held the lock
/// before this one has finished, so an empty answer stays true until the
/// lock is released.
///
/// Errors: `DatabaseNotEmpty` changed nothing; `Install` carries the failure
/// of the read or of a statement.
async fn install_prefix_under_lock(
    session: &mut LockSession,
    own: ClientFamily,
    through: i64,
    end: usize,
    log: StatementLog,
) -> Result<(), InstallThroughError> {
    let install = |cause: SchemaInstallError| InstallThroughError::Install {
        version: through,
        cause,
    };
    let state = read_state(
        &mut session.attempt.connection,
        &embedded_migrations()[..end],
        log,
        session.held.step_deadline(),
    )
    .await
    .map_err(install)?;
    match state {
        DatabaseState::Empty => {}
        _ => return Err(InstallThroughError::DatabaseNotEmpty { version: through }),
    }
    apply_embedded_prefix(
        &mut session.attempt.connection,
        &session.held,
        own,
        0,
        end,
        log,
    )
    .await
    .map_err(|failure| install(run_failure_cause(failure)))
}

/// The install error of a failed run: a met lock wait is the exhausted
/// lock wait of its migration, since this install runs once. Pure.
fn run_failure_cause(failure: RunFailure) -> SchemaInstallError {
    match failure {
        RunFailure::LockWaitMet {
            version,
            lock_wait,
            failure,
        } => SchemaInstallError::LockWaitExhausted {
            version,
            lock_wait: lock_wait.duration(),
            failure,
        },
        RunFailure::Install(error) => error,
    }
}

/// Whether an install applied migrations: a run of the install that reached
/// the end of the chain from a pending migration. A run that failed after
/// some commits and a later run that applied nothing cannot both happen
/// without the last migration committed, which carries the line row.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum InstallRan {
    /// At least one migration committed.
    Migrations,
    /// No migration was pending, or none committed.
    NoMigration,
}

/// How one run of the install failed.
#[derive(Debug)]
enum RunFailure {
    /// The transaction of migration `version` met its lock wait (55P03)
    /// and rolled back; the migrations before it stay committed. The next
    /// run tries it again.
    LockWaitMet {
        version: i64,
        lock_wait: MigrationLockWait,
        failure: StatementFailure,
    },
    /// Any other failure of the run.
    Install(SchemaInstallError),
}

impl From<SchemaInstallError> for RunFailure {
    fn from(error: SchemaInstallError) -> Self {
        RunFailure::Install(error)
    }
}

impl From<StatementFailure> for RunFailure {
    fn from(failure: StatementFailure) -> Self {
        RunFailure::Install(SchemaInstallError::Statement(failure))
    }
}

impl std::fmt::Display for RunFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RunFailure::LockWaitMet {
                version,
                lock_wait,
                failure,
            } => write!(
                formatter,
                "schema migration {version} met its lock wait of {} ms: {failure}",
                lock_wait.duration().as_millis()
            ),
            RunFailure::Install(error) => write!(formatter, "{error}"),
        }
    }
}

/// Why the install runs again.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RunAgainCause {
    Deadlock,
    LockWaitMet {
        version: i64,
        lock_wait: MigrationLockWait,
    },
}

/// What follows one run of the install.
#[derive(Debug)]
enum AfterRun {
    /// The install ends with this outcome.
    Finished(Result<(), SchemaInstallError>),
    /// The install runs again after the pause ([`run_again_backoff`]).
    RunAgain(RunAgainCause),
}

/// What follows run number `attempt` (from 1) that ended with `outcome`. A
/// deadlock and a met lock wait run the install again until
/// [`INSTALL_MAX_ATTEMPTS`] runs; on the last run a deadlock is its
/// statement failure and a met lock wait is `LockWaitExhausted`. Pure.
fn after_run(outcome: Result<(), RunFailure>, attempt: u32) -> AfterRun {
    let runs_left = attempt < INSTALL_MAX_ATTEMPTS;
    match (outcome, runs_left) {
        (Ok(()), _) => AfterRun::Finished(Ok(())),
        (
            Err(RunFailure::LockWaitMet {
                version, lock_wait, ..
            }),
            true,
        ) => AfterRun::RunAgain(RunAgainCause::LockWaitMet { version, lock_wait }),
        (
            Err(RunFailure::LockWaitMet {
                version,
                lock_wait,
                failure,
            }),
            false,
        ) => AfterRun::Finished(Err(SchemaInstallError::LockWaitExhausted {
            version,
            lock_wait: lock_wait.duration(),
            failure,
        })),
        (Err(RunFailure::Install(error)), true) if error.is_deadlock() => {
            AfterRun::RunAgain(RunAgainCause::Deadlock)
        }
        (Err(RunFailure::Install(error)), _) => AfterRun::Finished(Err(error)),
    }
}

/// [`install_schema_on`] with `chain` in place of the embedded chain: the
/// runs of the install and the pause between them.
async fn install_chain_on(
    pool: &CorePool,
    chain: &[EmbeddedMigration],
    own: ClientFamily,
    rule: InstallLineRule,
    lock: InstallLockPlan,
    log: StatementLog,
) -> Result<InstallRan, SchemaInstallError> {
    let mut attempt: u32 = 1;
    let mut applied = InstallRan::NoMigration;
    loop {
        let outcome = install_once(pool, chain, own, rule, lock, log, &mut applied).await;
        let cause = match after_run(outcome, attempt) {
            AfterRun::Finished(result) => return result.map(|()| applied),
            AfterRun::RunAgain(cause) => cause,
        };
        let backoff = run_again_backoff(attempt);
        let backoff_ms = u64::try_from(backoff.as_millis()).unwrap_or(u64::MAX);
        match cause {
            RunAgainCause::Deadlock => tracing::warn!(
                attempt,
                backoff_ms,
                "the schema install hit a deadlock; it runs again",
            ),
            RunAgainCause::LockWaitMet { version, lock_wait } => tracing::warn!(
                attempt,
                backoff_ms,
                version,
                lock_wait_ms = u64::try_from(lock_wait.duration().as_millis()).unwrap_or(u64::MAX),
                "a schema migration met its lock wait and rolled back; the install runs again",
            ),
        }
        sleep(backoff).await;
        attempt += 1;
    }
}

/// The pause before the next run after a deadlock or a met lock wait:
/// 50 ms plus a jitter of up to 200 ms times 2^(attempt - 1) (Python
/// `_run_fleet_schema_init`).
fn run_again_backoff(attempt: u32) -> Duration {
    let scale = 1_u64 << attempt.saturating_sub(1).min(INSTALL_MAX_ATTEMPTS);
    let jitter_ms = rand::rng().random_range(0..=200_u64) * scale;
    Duration::from_millis(50 + jitter_ms)
}

/// One run: read the state with no lock, and only when a write is due take
/// the lock and act (Python `_install_once`).
async fn install_once(
    pool: &CorePool,
    chain: &[EmbeddedMigration],
    own: ClientFamily,
    rule: InstallLineRule,
    lock: InstallLockPlan,
    log: StatementLog,
    applied: &mut InstallRan,
) -> Result<(), RunFailure> {
    let state = read_state_unlocked(pool, chain, log).await?;
    match decide(&state, own) {
        InstallAction::Ready => return Ok(confirm_ready_unlocked(pool, log).await?),
        InstallAction::Refuse(refusal) => return Err(SchemaInstallError::from(refusal).into()),
        InstallAction::ApplyFrom(_) | InstallAction::CompleteInstall => {}
    }
    let mut session = LockSession::acquire(pool, lock, log).await?;
    let installed = install_under_lock(
        &mut session.attempt.connection,
        &session.held,
        chain,
        own,
        rule,
        log,
        applied,
    )
    .await;
    let released = session.release(lock.key, log).await;
    match (installed, released) {
        (Ok(()), released) => Ok(released?),
        (Err(failure), Ok(())) => Err(failure),
        (Err(failure), Err(lost)) => {
            tracing::warn!(
                error = %lost,
                "the schema install lock was not released cleanly after a failed install: {lost}",
            );
            Err(failure)
        }
    }
}

/// Reads the state on a connection that is returned to the pool after the
/// read.
async fn read_state_unlocked(
    pool: &CorePool,
    chain: &[EmbeddedMigration],
    log: StatementLog,
) -> Result<DatabaseState, SchemaInstallError> {
    let deadline = pool.caller_work_deadline();
    let mut connection = checkout(pool, &READ_SCHEMA_CATALOG, deadline).await?;
    read_state(&mut connection, chain, log, deadline).await
}

/// Confirms a ready install ([`confirm_ready`]) on a connection that is
/// returned to the pool after the statement.
async fn confirm_ready_unlocked(
    pool: &CorePool,
    log: StatementLog,
) -> Result<(), SchemaInstallError> {
    let deadline = pool.caller_work_deadline();
    let mut connection = checkout(pool, &CONFIRM_READY_INSTALL, deadline).await?;
    confirm_ready(&mut connection, log, deadline).await
}

/// Confirms a ready install with [`CONFIRM_READY_INSTALL`] in autocommit on
/// `connection`, within `deadline`. An install answers ready only after this
/// commit: a ready answer read from commits that are on the primary only (a
/// cancel request ended their wait for replication) is not durable until a
/// commit of its own waits for the standbys.
///
/// Errors: [`SchemaInstallError::Statement`] with the failure of the
/// statement. A reply after the server cancelled the wait for synchronous
/// replication is `OutcomeUnknown`: the install is not confirmed, and the
/// caller sends it again.
async fn confirm_ready(
    connection: &mut PooledConnection,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<(), SchemaInstallError> {
    let _rows = query_on(
        connection,
        log,
        &CONFIRM_READY_INSTALL.bind().finish(),
        deadline,
    )
    .await?;
    Ok(())
}

/// Checks out a session-work connection whose first statement is `first`,
/// for a unit whose deadline is `deadline`. Install work passes the reserve
/// gate ([`CheckoutClass::Batch`]).
async fn checkout(
    pool: &CorePool,
    first: &TypedStatement,
    deadline: WorkDeadline,
) -> Result<PooledConnection, SchemaInstallError> {
    pool.checkout_before(CheckoutClass::Batch, deadline)
        .await
        .map_err(|cause| {
            SchemaInstallError::Statement(StatementFailure::NotSent {
                statement: first.name(),
                cause: NotSentCause::Checkout(cause),
            })
        })
}

/// Reads the stored release line on the connection that holds the lock
/// ([`check_line_under_lock`]), then reads the state on it and acts until
/// the state is current or refused (Python `_install_under_lock`).
///
/// # Panics
///
/// When [`LOCKED_ACTION_BOUND`] actions did not reach a final state: each
/// action commits and the lock keeps other installers out, so the state
/// after them is current or refused.
async fn install_under_lock(
    connection: &mut PooledConnection,
    lock: &InstallLockHeld,
    chain: &[EmbeddedMigration],
    own: ClientFamily,
    rule: InstallLineRule,
    log: StatementLog,
    applied: &mut InstallRan,
) -> Result<(), RunFailure> {
    let settle = check_line_under_lock(connection, rule, log, lock.step_deadline()).await?;
    let mut state = read_state(connection, chain, log, lock.step_deadline()).await?;
    for _action in 0..LOCKED_ACTION_BOUND {
        match decide(&state, own) {
            InstallAction::Ready => {
                return Ok(confirm_ready(connection, log, lock.step_deadline()).await?);
            }
            InstallAction::Refuse(refusal) => return Err(SchemaInstallError::from(refusal).into()),
            InstallAction::ApplyFrom(first) => {
                apply_chain(connection, lock, chain, first, own, settle, log).await?;
                // The chain reached its end: at least the migration at
                // `first` committed in this run.
                *applied = InstallRan::Migrations;
            }
            InstallAction::CompleteInstall => {
                complete_install(connection, own, log, lock.step_deadline()).await?;
            }
        }
        state = read_state(connection, chain, log, lock.step_deadline()).await?;
    }
    match decide(&state, own) {
        InstallAction::Ready => Ok(confirm_ready(connection, log, lock.step_deadline()).await?),
        InstallAction::Refuse(refusal) => Err(SchemaInstallError::from(refusal).into()),
        action @ (InstallAction::ApplyFrom(_) | InstallAction::CompleteInstall) => panic!(
            "the schema install still decides {action:?} for {state:?} after \
             {LOCKED_ACTION_BOUND} actions under the install lock"
        ),
    }
}

/// Reads the stored release line once on `connection`, which holds the
/// install lock, before `deadline`, and applies the decision of `rule` for
/// this build: for [`InstallLineRule::FirstOperation`] the decision of the
/// first operation ([`line_verdict_under_install_lock`]: an empty database,
/// a table with no row and a first `horsies upgrade` that stopped before
/// the release line table admit the install, a schema before the release
/// line refuses it); for [`InstallLineRule::Upgrade`] the upgrade's
/// decision ([`upgrade_settle_under_install_lock`]). An install that the
/// decision admits into a database with no release line then reads the
/// live workers of a build before the release line, by
/// [`pre_line_worker_read`]. Returns the settle of the last migration.
/// Writes nothing.
///
/// The check before the lock ran on another connection, and this install
/// may have waited for the lock since: another installer can have settled
/// its own line in that time. Without this read, the install would apply
/// this build's migrations to a database settled at that line.
///
/// Errors: `ReleaseLine` and `ReleaseLineChanged` from the decision;
/// `PreLineWorkersLive`; `Statement` (every failure other than a missing
/// function or table); `RowDecode`.
async fn check_line_under_lock(
    connection: &mut PooledConnection,
    rule: InstallLineRule,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<ChainSettle, SchemaInstallError> {
    let reading = read_line_on(connection, log, deadline)
        .await
        .map_err(SchemaInstallError::from)?;
    let verdict = match rule {
        InstallLineRule::FirstOperation(role) => {
            match line_verdict_under_install_lock(reading, RELEASE_LINE, role) {
                LockedLineVerdict::Continue => {
                    InstallLineVerdict::Continue(ChainSettle::FirstLine(RELEASE_LINE))
                }
                LockedLineVerdict::Refuse(refusal) => InstallLineVerdict::Refuse(refusal),
                LockedLineVerdict::Changed => InstallLineVerdict::Changed,
            }
        }
        InstallLineRule::Upgrade => upgrade_settle_under_install_lock(reading, RELEASE_LINE),
    };
    match pre_line_worker_read(rule, verdict, reading) {
        PreLineWorkerRead::NotRead => {}
        PreLineWorkerRead::Upgrade => {
            check_no_pre_line_workers(connection, reading, log, deadline).await?;
        }
        PreLineWorkerRead::StoppedFirstUpgrade { newest } => {
            check_no_pre_line_workers(connection, reading, log, deadline).await?;
            tracing::warn!(
                newest_version = newest,
                release_line = %RELEASE_LINE,
                "the database has no release line table, and its newest migration {newest} is \
                 one that no release before the release line applies: a first horsies upgrade \
                 stopped after it; no worker of a build before the release line is live, and \
                 this install completes the chain and settles release line {RELEASE_LINE}",
            );
        }
    }
    match verdict {
        InstallLineVerdict::Continue(settle) => Ok(settle),
        InstallLineVerdict::Refuse(refusal) => Err(SchemaInstallError::ReleaseLine(refusal)),
        InstallLineVerdict::Changed => Err(SchemaInstallError::ReleaseLineChanged),
    }
}

/// Whether an install reads the live workers of a build before the release
/// line under the install lock, before its first migration
/// ([`check_no_pre_line_workers`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PreLineWorkerRead {
    /// No read: the decision refused the install; the database has a stored
    /// line; or the install of a first operation continues into an empty
    /// database (it has no liveness table) or into a release line table
    /// with no row.
    NotRead,
    /// The install of `horsies upgrade` continues into a database with no
    /// release line: the read of its first-line path, again under the lock.
    Upgrade,
    /// The install of a first operation continues into a first `horsies
    /// upgrade` that stopped after migration `newest` committed
    /// ([`LineReading::FirstUpgradeStopped`]). It completes that upgrade
    /// under the install lock, so it repeats the read of the upgrade's
    /// install: the read of the line under the lock (done), this read, the
    /// pending migrations, and the first line in the transaction of the last
    /// one.
    StoppedFirstUpgrade { newest: i64 },
}

/// The [`PreLineWorkerRead`] of an install by `rule` whose read under the
/// install lock found `reading` and decided `verdict`. Pure.
///
/// The upgrade of a database with no release line has no drain: there is no
/// line table to write a request into, and the workers of a build before the
/// release line never watch for one. It refuses while such a worker holds
/// its liveness lock (`WORKERS_WITHOUT_RELEASE_LINE`), and so does the
/// completion of a stopped upgrade (`PreLineWorkersLive`). A worker of a
/// release before the release line that starts on the stopped schema is
/// refused by its own install before its first claim: the worker of each
/// of those releases installs at its start (its broker is
/// `MigrateAndValidate` in every schema mode of the app), and the install
/// refuses a newest migration above its chain (1010 or 1011 above 1009, 1006
/// or 1000: `SchemaNewer`). The read finds a worker of such a release that
/// started before the stopped upgrade committed its first migration.
fn pre_line_worker_read(
    rule: InstallLineRule,
    verdict: InstallLineVerdict,
    reading: LineReading,
) -> PreLineWorkerRead {
    match verdict {
        InstallLineVerdict::Continue(_) => {}
        InstallLineVerdict::Refuse(_) | InstallLineVerdict::Changed => {
            return PreLineWorkerRead::NotRead;
        }
    }
    match (rule, reading) {
        (_, LineReading::Stored { .. }) => PreLineWorkerRead::NotRead,
        (
            InstallLineRule::Upgrade,
            LineReading::NoSchema
            | LineReading::SchemaBeforeLine
            | LineReading::FirstUpgradeStopped { .. }
            | LineReading::NotSettled,
        ) => PreLineWorkerRead::Upgrade,
        (InstallLineRule::FirstOperation(_), LineReading::FirstUpgradeStopped { newest }) => {
            PreLineWorkerRead::StoppedFirstUpgrade { newest }
        }
        (
            InstallLineRule::FirstOperation(_),
            LineReading::NoSchema | LineReading::SchemaBeforeLine | LineReading::NotSettled,
        ) => PreLineWorkerRead::NotRead,
    }
}

/// One read of the live workers on `connection`, which holds the install
/// lock, for an install that continues into a database with no release
/// line (`reading`; [`pre_line_worker_read`]): a worker of an earlier build
/// that holds its liveness lock refuses the install. A pre-line worker that
/// takes its lock after this read, before migration 1012 commits, is not
/// seen: the one-time stop of every older worker stays the documented rule.
/// Reads only.
///
/// Errors: `PreLineWorkersLive`; `Statement`; `RowDecode`.
async fn check_no_pre_line_workers(
    connection: &mut PooledConnection,
    reading: LineReading,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<(), SchemaInstallError> {
    let live = read_lineless_workers_on(connection, log, deadline, reading)
        .await
        .map_err(|failure| match failure {
            ReadFailure::Statement(failure) => SchemaInstallError::Statement(failure),
            ReadFailure::RowDecode(error) => SchemaInstallError::RowDecode(error),
        })?;
    match live.workers.is_empty() {
        true => Ok(()),
        false => Err(SchemaInstallError::PreLineWorkersLive {
            stored: reading.stored_line(),
            workers: live.workers,
            reach: live.reach,
        }),
    }
}

/// Reads and classifies the horsies objects of the current schema (Python
/// `read_database_state`). One statement on an empty database, two
/// otherwise, three on a database that holds this build's chain, and up to
/// five on a database whose bookkeeping records a version above the chain
/// ([`state_above_chain`]). Changes nothing.
async fn read_state(
    connection: &mut PooledConnection,
    chain: &[EmbeddedMigration],
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<DatabaseState, SchemaInstallError> {
    let limit = CATALOG_ROW_LIMIT;
    let rows = query_on(
        connection,
        log,
        &READ_SCHEMA_CATALOG.bind().value(&limit).finish(),
        deadline,
    )
    .await?;
    let catalog = catalog_row(&one_row(rows, &READ_SCHEMA_CATALOG)?)?;
    let facts = match (catalog.migrations_table, catalog.family_table) {
        (false, _) => SchemaFacts::NoLedger {
            schema_version_table: catalog.schema_version_table,
            horsies_tables: catalog.horsies_tables,
        },
        (true, true) => SchemaFacts::Ledger(
            read_bookkeeping(connection, log, &READ_BOOKKEEPING_WITH_FAMILY, deadline).await?,
        ),
        (true, false) => SchemaFacts::Ledger(
            read_bookkeeping(connection, log, &READ_BOOKKEEPING, deadline).await?,
        ),
    };
    match classify(facts, chain) {
        Classification::Settled(state) => Ok(state),
        Classification::ChainCurrent { family } => Ok(DatabaseState::Current {
            family,
            readers: read_reader_presence(connection, log, deadline).await?,
            later: LaterMigrations::NotRecorded,
        }),
        Classification::AboveChain { stored, family } => {
            state_above_chain(connection, chain, log, deadline, stored, family).await
        }
    }
}

/// The state of a database whose newest bookkeeping row, `stored`, is above
/// the newest version of `chain`. On `connection`, before `deadline`:
/// 1. one read of the stored release line ([`read_line_on`]);
/// 2. when it is this build's line ([`RELEASE_LINE`]) and does not migrate
///    ([`later_migrations_admission`]), one read of the bookkeeping rows at
///    or below the newest version of `chain` and of the failed rows above it
///    ([`READ_CHAIN_ROWS_AND_LATER_FAILURES`]);
/// 3. when the rows at or below it are exactly `chain`, each recorded as
///    succeeded with this build's checksum, and no row above it is recorded
///    as failed, one read of the history readers.
///
/// Then the database is [`DatabaseState::Current`] with
/// [`LaterMigrations::OfOwnLine`]: migrations of a later build of this
/// build's line, which the install leaves as they are. A failed row above
/// the chain is [`SchemaRefusal::MigrationIncomplete`] with the oldest
/// failed version, as a build whose chain holds it answers. Every other
/// case is [`SchemaRefusal::SchemaNewer`], as for a database of another
/// line. The rows above the chain that succeeded are not read, so their
/// count is not bounded by [`CATALOG_ROW_LIMIT`]. Changes nothing.
///
/// Errors: `Statement` (every failure of the line read other than a
/// missing function or table, and every failure of the other reads);
/// `RowDecode`.
async fn state_above_chain(
    connection: &mut PooledConnection,
    chain: &[EmbeddedMigration],
    log: StatementLog,
    deadline: WorkDeadline,
    stored: i64,
    family: RecordedFamily,
) -> Result<DatabaseState, SchemaInstallError> {
    let own = newest_version(chain);
    let newer = DatabaseState::Unsupported(SchemaRefusal::SchemaNewer { stored, own });
    let reading = read_line_on(connection, log, deadline)
        .await
        .map_err(SchemaInstallError::from)?;
    match later_migrations_admission(reading, RELEASE_LINE) {
        LaterMigrationsAdmission::OwnLine => {}
        LaterMigrationsAdmission::NotAdmitted => return Ok(newer),
    }
    let rows = read_chain_rows_and_later_failures(connection, log, own, deadline).await?;
    match chain_beside_later_rows(&rows, chain) {
        ChainBesideLaterRows::ChainWithNoFailedLater => {}
        ChainBesideLaterRows::NotTheChain => return Ok(newer),
        ChainBesideLaterRows::LaterMigrationFailed { version } => {
            return Ok(DatabaseState::Unsupported(
                SchemaRefusal::MigrationIncomplete { version },
            ));
        }
    }
    tracing::info!(
        release_line = %RELEASE_LINE,
        own_version = own,
        stored_version = stored,
        "the database holds this build's migration chain (up to version {own}) and later \
         migrations up to version {stored}, none recorded as failed, at release line \
         {RELEASE_LINE}: they belong to a later build of this release line, and this build runs \
         beside them without applying or changing them",
    );
    Ok(DatabaseState::Current {
        family,
        readers: read_reader_presence(connection, log, deadline).await?,
        later: LaterMigrations::OfOwnLine { newest: stored },
    })
}

/// Reads the bookkeeping rows at or below version `up_to` and the rows
/// above it that are recorded as failed, in ascending version order, at
/// most [`CATALOG_ROW_LIMIT`] of them
/// ([`READ_CHAIN_ROWS_AND_LATER_FAILURES`]). A chain is shorter than the
/// limit, so a read of the limit always holds the rows of a chain. Changes
/// nothing.
async fn read_chain_rows_and_later_failures(
    connection: &mut PooledConnection,
    log: StatementLog,
    up_to: i64,
    deadline: WorkDeadline,
) -> Result<Vec<AppliedMigration>, SchemaInstallError> {
    let limit = CATALOG_ROW_LIMIT;
    let rows = query_on(
        connection,
        log,
        &READ_CHAIN_ROWS_AND_LATER_FAILURES
            .bind()
            .value(&up_to)
            .value(&limit)
            .finish(),
        deadline,
    )
    .await?;
    Ok(applied_migrations_of_chain_read(&rows)?)
}

/// Reads whether every history reader exists ([`READ_READERS_PUBLISHED`]).
/// Changes nothing.
async fn read_reader_presence(
    connection: &mut PooledConnection,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<ReaderPresence, SchemaInstallError> {
    let statement = &READ_READERS_PUBLISHED;
    let rows = query_on(connection, log, &statement.bind().finish(), deadline).await?;
    let published: bool = column(&one_row(rows, statement)?, statement, "readers_published")?;
    Ok(match published {
        true => ReaderPresence::Published,
        false => ReaderPresence::Missing,
    })
}

fn catalog_row(row: &Row) -> Result<CatalogRow, RowDecodeError> {
    let statement = &READ_SCHEMA_CATALOG;
    Ok(CatalogRow {
        migrations_table: column(row, statement, "migrations_table")?,
        schema_version_table: column(row, statement, "schema_version_table")?,
        family_table: column(row, statement, "family_table")?,
        horsies_tables: column(row, statement, "horsies_tables")?,
    })
}

/// Reads the bookkeeping rows with `statement` (with or without the family
/// row) and returns them in ascending version order.
async fn read_bookkeeping(
    connection: &mut PooledConnection,
    log: StatementLog,
    statement: &'static TypedStatement,
    deadline: WorkDeadline,
) -> Result<Bookkeeping, SchemaInstallError> {
    let limit = CATALOG_ROW_LIMIT;
    let rows = query_on(
        connection,
        log,
        &statement.bind().value(&limit).finish(),
        deadline,
    )
    .await?;
    let mut applied = rows
        .iter()
        .map(|row| applied_migration(row, statement))
        .collect::<Result<Vec<AppliedMigration>, RowDecodeError>>()?;
    let family = match rows.first() {
        Some(row) => recorded_family_from(column(row, statement, "family")?)?,
        None => RecordedFamily::NotRecorded,
    };
    // The read is newest first; the classification walks the chain in apply
    // order.
    applied.reverse();
    Ok(Bookkeeping { applied, family })
}

fn applied_migration(
    row: &Row,
    statement: &TypedStatement,
) -> Result<AppliedMigration, RowDecodeError> {
    let succeeded: bool = column(row, statement, "success")?;
    Ok(AppliedMigration {
        version: column(row, statement, "version")?,
        run: match succeeded {
            true => RecordedRun::Succeeded,
            false => RecordedRun::Failed,
        },
        checksum: column(row, statement, "checksum")?,
    })
}

/// Applies the migrations of `chain` from index `first` on, in order
/// (Python 0.7.0 `_run_schema_upgrade`), in the transactions of
/// [`chain_transactions`]: on an empty database (`first` is 0) one
/// transaction runs migrations 1000 through 1012, and each later migration
/// runs in a transaction of its own. For each transaction:
/// 1. for each of its migrations, in order: for a migration that runs only
///    in an advance, after migration 1012, the check of the stored release
///    line ([`admit_in_an_advance`]); its exact indexes, outside a transaction
///    ([`install_exact_indexes`]; a transaction of more than one migration
///    holds none);
/// 2. the transaction, with the lock wait and the bookkeeping row of each
///    of its migrations, for the first migration of `chain` that admits
///    `own` this client's family row ([`apply_transaction`],
///    [`family_row_at`]), and for the last migration of `chain` the release
///    line row of `settle`: the first row, settled at [`RELEASE_LINE`], or
///    the settle of the advance ([`line_settle_at`]);
/// 3. after that commit, the retired indexes of every migration of `chain`
///    up to its last migration, outside a transaction
///    ([`remove_retired_indexes`]). A removal that a failure stopped runs
///    again with the next migration that an install applies.
///
/// Errors: the first error of a step; the transactions before it stay
/// committed. A failure in step 1 or 2 leaves the bookkeeping rows of the
/// migrations of the transaction unwritten, so the next install applies
/// them again: on an empty database the next install starts from migration
/// 1000. An exact index that matches is kept, and the build and claim
/// indexes that the failure left are dropped. A failure before the
/// transaction of the migration that admits `own` commits writes no family
/// row. A transaction that met its lock wait is [`RunFailure::LockWaitMet`].
///
/// # Panics
///
/// In step 1, on [`AdvanceAdmission::ReleaseDefect`].
async fn apply_chain(
    connection: &mut PooledConnection,
    lock: &InstallLockHeld,
    chain: &[EmbeddedMigration],
    first: usize,
    own: ClientFamily,
    settle: ChainSettle,
    log: StatementLog,
) -> Result<(), RunFailure> {
    for positions in chain_transactions(chain, first) {
        for position in positions.clone() {
            let migration = &chain[position];
            tracing::info!(
                version = migration.version,
                description = migration.description,
                "installing schema migration",
            );
            admit_in_an_advance(connection, lock, chain, position, RELEASE_LINE, log).await?;
            install_exact_indexes(connection, lock, migration, log).await?;
        }
        let applied = ChainApply { chain, own, settle };
        apply_transaction(connection, lock, applied, positions.clone(), log).await?;
        remove_retired_indexes(connection, lock, &chain[..positions.end], log).await?;
    }
    Ok(())
}

/// What an apply of the chain writes besides the text of each migration:
/// the chain, the family of the installing client, and the settle of the
/// release line in the transaction of the last migration of `chain`.
#[derive(Clone, Copy)]
struct ChainApply<'a> {
    chain: &'a [EmbeddedMigration],
    own: ClientFamily,
    settle: ChainSettle,
}

impl ChainApply<'_> {
    /// What the transaction reads and writes besides the text of the
    /// migration at `position` of the chain. Pure.
    fn plan_at(&self, position: usize) -> TransactionPlan {
        TransactionPlan {
            rows: TransactionRows {
                family: family_row_at(self.chain, position, self.own),
                line: line_settle_at(self.chain, position, self.settle),
            },
            liveness: liveness_shape_at(self.chain, position),
        }
    }
}

/// Checks that the migration at `position` of `chain` may run: a migration
/// of [`AdvanceRule::AnyStage`] always; one of
/// [`AdvanceRule::OnlyInAnAdvance`] before migration 1012 always (no line is
/// stored yet), and after it when the stored line is not settled at `own`
/// ([`advance_admission`]), read in one statement.
///
/// Errors: `Statement` or `RowDecode` from the read of the stored line.
///
/// # Panics
///
/// On [`AdvanceAdmission::ReleaseDefect`], with the migration and the
/// line: the build ships an `Exclusive` or a `NeedsAdvance` migration
/// without a new release line. Nothing of the migration ran.
async fn admit_in_an_advance(
    connection: &mut PooledConnection,
    lock: &InstallLockHeld,
    chain: &[EmbeddedMigration],
    position: usize,
    own: ReleaseLine,
    log: StatementLog,
) -> Result<(), SchemaInstallError> {
    let migration = &chain[position];
    match (
        advance_rule(migration.locking, migration.contract),
        release_line_schema_at(chain, position),
    ) {
        (AdvanceRule::AnyStage, _)
        | (AdvanceRule::OnlyInAnAdvance, ReleaseLineSchema::NotYetCreated) => return Ok(()),
        (AdvanceRule::OnlyInAnAdvance, ReleaseLineSchema::Created) => {}
    }
    let statement = &RELEASE_LINE_STAGE;
    let rows = query_on(
        connection,
        log,
        &statement.bind().finish(),
        lock.step_deadline(),
    )
    .await?;
    let stage = line_stage_of_rows(&rows, statement)?;
    match advance_admission(stage, own) {
        AdvanceAdmission::Admitted => Ok(()),
        AdvanceAdmission::ReleaseDefect => panic!(
            "release defect, or a database of an untagged build: schema migration {} ({}) \
             declares {:?} locking and the contract change {:?}, and is pending on a database \
             settled at this build's own release line {own}. A tagged release line gains no \
             Exclusive or NeedsAdvance migration (the contract check demands the next line), so \
             either this release is defective, or an untagged build of the same line settled \
             this database before the migration was added: recreate such a database",
            migration.version, migration.description, migration.locking, migration.contract,
        ),
    }
}

/// The rows that the transaction of one migration writes after its
/// bookkeeping row.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct TransactionRows {
    family: FamilyRow,
    line: LineSettle,
}

/// What the transaction of one migration reads and writes besides its
/// text: the liveness rows it reads for the lock wait, and its rows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct TransactionPlan {
    rows: TransactionRows,
    liveness: LivenessShape,
}

/// Runs the migrations at `positions` of the chain of `applied` in one READ
/// COMMITTED transaction (Python `install_baseline`), each in order
/// ([`migration_in_transaction`]), and one `COMMIT`. READ COMMITTED is
/// named, not taken from the server default, because the publication of the
/// history readers refuses any other isolation. On a failure nothing of the
/// transaction stays; the failure is returned with the version of the
/// migration whose statement failed (the first migration of `positions` for
/// the `BEGIN`, the last for the `COMMIT`), as
/// [`RunFailure::LockWaitMet`] when a statement after the lock wait met it.
///
/// # Panics
///
/// When `positions` is empty: [`chain_transactions`] makes no empty range.
async fn apply_transaction(
    connection: &mut PooledConnection,
    lock: &InstallLockHeld,
    applied: ChainApply<'_>,
    positions: Range<usize>,
    log: StatementLog,
) -> Result<(), RunFailure> {
    let migrations = &applied.chain[positions.clone()];
    let (Some(opening), Some(closing)) = (migrations.first(), migrations.last()) else {
        panic!("a migration transaction runs at least one migration: positions {positions:?}");
    };
    let mut transaction = match connection
        .begin(IsolationLevel::ReadCommitted, lock.step_deadline())
        .await
    {
        Ok(transaction) => transaction,
        Err(failure) => return Err(in_migration(failure.into(), opening.version)),
    };
    let ran = transaction_statements(&mut transaction, lock, applied, positions, log).await;
    match ran {
        // The bookkeeping after the text of the last migration and the
        // COMMIT share one deadline.
        Ok(bookkeeping) => transaction
            .commit(bookkeeping)
            .await
            .map_err(|failure| in_migration(failure.into(), closing.version)),
        Err(failure) => {
            // The failure is the answer. A failed ROLLBACK discards the
            // connection, and the server rolls the transaction back when the
            // socket closes. The failure may come from a migration text,
            // which ran with no deadline: the rollback is a new step.
            let _rolled_back: RollbackOutcome = transaction.rollback(lock.step_deadline()).await;
            Err(failure)
        }
    }
}

/// The migrations at `positions` (not empty) in `transaction`, in order
/// ([`migration_in_transaction`]). Returns the deadline of the bookkeeping
/// of the last one, which the `COMMIT` shares.
///
/// Errors: the failure of the first migration that fails; the caller rolls
/// the transaction back.
async fn transaction_statements(
    transaction: &mut Transaction<'_>,
    lock: &InstallLockHeld,
    applied: ChainApply<'_>,
    positions: Range<usize>,
    log: StatementLog,
) -> Result<WorkDeadline, RunFailure> {
    let mut bookkeeping =
        migration_in_transaction(transaction, lock, applied, positions.start, log).await?;
    for position in positions.start + 1..positions.end {
        bookkeeping = migration_in_transaction(transaction, lock, applied, position, log).await?;
    }
    Ok(bookkeeping)
}

/// Runs the migration at `position` of the chain of `applied` in
/// `transaction`: its lock wait within a step deadline of its own
/// ([`set_lock_wait`]), its text, then for migration 1000 the publication of
/// the history readers, then its bookkeeping row, then, for
/// `FamilyRow::Written`, the family row when the table has none, then, for
/// `LineSettle::FirstLine`, the first release line row, for
/// `LineSettle::Advance` the settle of the advance
/// ([`migration_statements`]). Returns the deadline of its bookkeeping.
///
/// Errors: the failure of a statement, with the version of this migration
/// ([`in_migration`]), as [`RunFailure::LockWaitMet`] when a statement
/// after the lock wait met it ([`lock_wait_met`]).
async fn migration_in_transaction(
    transaction: &mut Transaction<'_>,
    lock: &InstallLockHeld,
    applied: ChainApply<'_>,
    position: usize,
    log: StatementLog,
) -> Result<WorkDeadline, RunFailure> {
    let migration = &applied.chain[position];
    let plan = applied.plan_at(position);
    let lock_wait = set_lock_wait(
        transaction,
        lock,
        migration,
        plan.liveness,
        log,
        lock.step_deadline(),
    )
    .await;
    let ran = match lock_wait {
        Ok(lock_wait) => migration_statements(transaction, lock, migration, plan.rows, log)
            .await
            .map_err(|error| lock_wait_met(error, migration, lock_wait)),
        Err(error) => Err(RunFailure::Install(error)),
    };
    ran.map_err(|failure| in_migration(failure, migration.version))
}

/// The failure of the transaction of migration `version`: a statement
/// failure carries the version ([`SchemaInstallError::InMigration`]); a met
/// lock wait (which carries it already) and every other failure stay as
/// they are. Pure.
fn in_migration(failure: RunFailure, version: i64) -> RunFailure {
    match failure {
        RunFailure::Install(SchemaInstallError::Statement(failure)) => {
            RunFailure::Install(SchemaInstallError::InMigration { version, failure })
        }
        other @ (RunFailure::LockWaitMet { .. } | RunFailure::Install(_)) => other,
    }
}

/// The failure of a migration transaction whose lock wait was
/// `lock_wait`: [`RunFailure::LockWaitMet`] for a refusal with 55P03, else
/// the error as it is. The refusal of any statement of the transaction (the
/// text, the reader publication, the bookkeeping row, the family row, the
/// first line row) is carried under the script name of `migration`, which
/// names its version; the statement that met the wait is logged. Pure,
/// except for that log line.
fn lock_wait_met(
    error: SchemaInstallError,
    migration: &EmbeddedMigration,
    lock_wait: MigrationLockWait,
) -> RunFailure {
    match error {
        SchemaInstallError::Statement(StatementFailure::StatementRefused { statement, cause })
            if is_lock_wait_cause(&cause) =>
        {
            tracing::warn!(
                version = migration.version,
                statement,
                "a statement of a schema migration met its lock wait",
            );
            RunFailure::LockWaitMet {
                version: migration.version,
                lock_wait,
                failure: StatementFailure::StatementRefused {
                    statement: migration.script.name(),
                    cause,
                },
            }
        }
        other => RunFailure::Install(other),
    }
}

/// Sets the lock wait of the transaction of `migration` (`SET LOCAL
/// lock_timeout`), before its text, within `deadline`: for `Online` the
/// online lock wait from the live workers' tolerances, read in one
/// statement ([`read_live_worker_tolerances`]); for `Exclusive` the
/// installer's caller work bound. Returns the wait.
///
/// Errors: `Statement` or `RowDecode` from the read or the setting; the
/// caller rolls the transaction back.
async fn set_lock_wait(
    transaction: &mut Transaction<'_>,
    lock: &InstallLockHeld,
    migration: &EmbeddedMigration,
    liveness: LivenessShape,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<MigrationLockWait, SchemaInstallError> {
    let caller_work_bound = lock.caller_work_bound();
    let lock_wait = match migration.locking {
        MigrationLocking::Online => {
            let live = read_live_worker_tolerances(transaction, liveness, log, deadline).await?;
            online_lock_wait(live, caller_work_bound)
        }
        MigrationLocking::Exclusive => exclusive_lock_wait(caller_work_bound),
    };
    let setting = lock_wait.setting();
    let _set = query_in(
        transaction,
        log,
        &SET_LOCAL_LOCK_TIMEOUT.bind().value(&setting).finish(),
        deadline,
    )
    .await?;
    tracing::info!(
        version = migration.version,
        lock_wait_ms = u64::try_from(lock_wait.duration().as_millis()).unwrap_or(u64::MAX),
        "schema migration lock wait set",
    );
    Ok(lock_wait)
}

/// Reads the outage tolerances of the live workers in `transaction`, by
/// the form of the liveness table: none before migration 1000, every live
/// worker not recorded before migration 1012's columns. Reads only.
///
/// Errors: `Statement` from the read; `RowDecode` when its row breaks the
/// read's contract.
async fn read_live_worker_tolerances(
    transaction: &mut Transaction<'_>,
    liveness: LivenessShape,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<LiveWorkerTolerances, SchemaInstallError> {
    let statement = match liveness {
        LivenessShape::NoTable => return Ok(LiveWorkerTolerances::NoLiveWorker),
        LivenessShape::WithoutTolerance => &READ_LIVE_WORKERS_WITHOUT_TOLERANCE,
        LivenessShape::WithTolerance => &READ_LIVE_WORKER_TOLERANCES,
    };
    let rows = query_in(transaction, log, &statement.bind().finish(), deadline).await?;
    let row = one_row(rows, statement)?;
    let live_workers: i64 = column(&row, statement, "live_workers")?;
    let not_recorded: i64 = column(&row, statement, "not_recorded")?;
    let smallest: Option<i64> = column(&row, statement, "smallest_recorded_ms")?;
    live_worker_tolerances(live_workers, not_recorded, smallest).map_err(|reason| {
        SchemaInstallError::RowDecode(RowDecodeError::Shape {
            statement: statement.name(),
            reason,
        })
    })
}

/// The statements of one migration in its transaction: the migration text
/// (no deadline), then the reader publication when the migration carries
/// it, the bookkeeping row, the family row and the first release line row,
/// all within one new deadline. Returns that deadline, for the `COMMIT` of
/// the transaction.
async fn migration_statements(
    transaction: &mut Transaction<'_>,
    lock: &InstallLockHeld,
    migration: &EmbeddedMigration,
    rows: TransactionRows,
    log: StatementLog,
) -> Result<WorkDeadline, SchemaInstallError> {
    let started = Instant::now();
    transaction
        .run_schema_change(&SchemaChange::of(&migration.script), lock)
        .await?;
    let execution_time = i64::try_from(started.elapsed().as_nanos()).unwrap_or(i64::MAX);
    // The migration text ran with no deadline; the statements after it are
    // ordinary statements of one new step.
    let deadline = lock.step_deadline();
    match migration.readers {
        ReaderPublication::PublishedWithMigration => {
            let published = publish_history_readers(transaction, log, deadline).await?;
            tracing::info!(
                version = migration.version,
                outcome = published.as_str(),
                "history readers published with the schema migration",
            );
        }
        ReaderPublication::NotPublished => {}
    }
    let checksum = migration.checksum.to_vec();
    let _recorded = execute_in(
        transaction,
        log,
        &RECORD_MIGRATION
            .bind()
            .value(&migration.version)
            .value(&migration.description)
            .value(&checksum)
            .value(&execution_time)
            .finish(),
        deadline,
    )
    .await?;
    match rows.family {
        FamilyRow::Written(own) => {
            let family = own.as_str();
            let _recorded = execute_in(
                transaction,
                log,
                &RECORD_CLIENT_FAMILY.bind().value(&family).finish(),
                deadline,
            )
            .await?;
        }
        FamilyRow::NotWritten => {}
    }
    match rows.line {
        LineSettle::FirstLine(own) => {
            let settled = settle_first_line(transaction, own, log, deadline).await?;
            tracing::info!(
                version = migration.version,
                release_line = %own,
                outcome = settled.as_str(),
                "release line recorded with the last schema migration of the install",
            );
        }
        LineSettle::Advance(to) => {
            match settle_line_advance(transaction, to, log, deadline).await? {
                AdvanceSettle::Settled => tracing::info!(
                    version = migration.version,
                    release_line = %to,
                    "release line advance settled with the last schema migration",
                ),
                AdvanceSettle::NotMigrating | AdvanceSettle::OtherTarget => {
                    return Err(SchemaInstallError::ReleaseLineChanged);
                }
            }
        }
        LineSettle::NotWritten => {}
    }
    Ok(deadline)
}

/// The answer of `horsies_settle_line_advance`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum AdvanceSettle {
    /// `MIGRATING` to the line: the line is settled, and the fence admits it.
    Settled,
    /// The stored line is not `MIGRATING`: nothing changed.
    NotMigrating,
    /// `MIGRATING` to another line: nothing changed.
    OtherTarget,
}

impl AdvanceSettle {
    /// The answer of its text. Pure.
    ///
    /// Errors: an unknown text.
    pub(crate) fn decode(answer: &str) -> Result<Self, String> {
        match answer {
            "SETTLED" => Ok(Self::Settled),
            "NOT_MIGRATING" => Ok(Self::NotMigrating),
            "OTHER_TARGET" => Ok(Self::OtherTarget),
            other => Err(format!("horsies_settle_line_advance answered {other:?}")),
        }
    }
}

/// The settle of the advance to `to` in `transaction`
/// (`horsies_settle_line_advance`), whose `lock_timeout` the caller set.
///
/// Errors: `Statement` when the call fails (the caller's transaction then
/// rolls back); `RowDecode` when it returns no row or an unknown answer.
async fn settle_line_advance(
    transaction: &mut Transaction<'_>,
    to: ReleaseLine,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<AdvanceSettle, SchemaInstallError> {
    let statement = &SETTLE_LINE_ADVANCE;
    let line = to.as_sql();
    let rows = query_in(
        transaction,
        log,
        &statement.bind().value(&line).finish(),
        deadline,
    )
    .await?;
    let outcome: String = column(&one_row(rows, statement)?, statement, "outcome")?;
    AdvanceSettle::decode(&outcome).map_err(|reason| {
        SchemaInstallError::RowDecode(RowDecodeError::Shape {
            statement: statement.name(),
            reason,
        })
    })
}

/// What the write of the first release line row did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FirstLine {
    /// The table held no row: it holds the line now, and the fence admits it.
    Settled,
    /// The table held a row already; nothing changed.
    LineRecorded,
}

impl FirstLine {
    fn as_str(self) -> &'static str {
        match self {
            FirstLine::Settled => "SETTLED",
            FirstLine::LineRecorded => "LINE_RECORDED",
        }
    }
}

/// Writes the first release line row, settled at `own`, in `transaction`
/// when the table holds none (`horsies_settle_first_line`).
///
/// Errors: `Statement` when the call fails (the caller's transaction then
/// rolls back with the migration); `RowDecode` when it returns no row or an
/// outcome outside its two.
async fn settle_first_line(
    transaction: &mut Transaction<'_>,
    own: ReleaseLine,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<FirstLine, SchemaInstallError> {
    let statement = &SETTLE_FIRST_LINE;
    let line = own.as_sql();
    let rows = query_in(
        transaction,
        log,
        &statement.bind().value(&line).finish(),
        deadline,
    )
    .await?;
    let outcome: String = column(&one_row(rows, statement)?, statement, "outcome")?;
    match outcome.as_str() {
        "SETTLED" => Ok(FirstLine::Settled),
        "LINE_RECORDED" => Ok(FirstLine::LineRecorded),
        other => Err(SchemaInstallError::RowDecode(RowDecodeError::Shape {
            statement: statement.name(),
            reason: format!("unknown first line outcome {other:?}"),
        })),
    }
}

/// What one reader publication did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PublishedReaders {
    /// The manifest was rewritten and the four readers were replaced and
    /// stamped.
    Published,
    /// The manifest and every stamp were current; nothing changed.
    AlreadyCurrent,
}

impl PublishedReaders {
    fn as_str(self) -> &'static str {
        match self {
            PublishedReaders::Published => "PUBLISHED",
            PublishedReaders::AlreadyCurrent => "ALREADY_CURRENT",
        }
    }
}

/// Publishes the history readers in `transaction`.
///
/// Errors: `Statement` when the function refuses (25000 outside READ
/// COMMITTED, 42P01 when no attached leaf resolves its parent) or the call
/// fails; `RowDecode` when it returns no row or an outcome outside its two.
async fn publish_history_readers(
    transaction: &mut Transaction<'_>,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<PublishedReaders, SchemaInstallError> {
    let statement = &PUBLISH_HISTORY_READERS;
    let rows = query_in(transaction, log, &statement.bind().finish(), deadline).await?;
    let outcome: String = column(&one_row(rows, statement)?, statement, "outcome")?;
    match outcome.as_str() {
        "PUBLISHED" => Ok(PublishedReaders::Published),
        "ALREADY_CURRENT" => Ok(PublishedReaders::AlreadyCurrent),
        other => Err(SchemaInstallError::RowDecode(RowDecodeError::Shape {
            statement: statement.name(),
            reason: format!("unknown publication outcome {other:?}"),
        })),
    }
}

/// Completes the install of a database that holds this build's chain
/// (Python `CompleteInstall`): publishes the history readers in one READ
/// COMMITTED transaction (`horsies_publish_history_readers` writes the
/// lookup manifest and the four readers, or answers `ALREADY_CURRENT` and
/// changes nothing), then writes this client's family row when the database
/// has none ([`record_family`]).
///
/// Errors: `Statement` or `RowDecode` from the publication (its transaction
/// is rolled back, so nothing changed) or from the family write (the
/// publication stays committed; the next install writes the row).
async fn complete_install(
    connection: &mut PooledConnection,
    own: ClientFamily,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<(), SchemaInstallError> {
    let mut transaction = connection
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await?;
    match publish_history_readers(&mut transaction, log, deadline).await {
        Ok(published) => {
            transaction.commit(deadline).await?;
            tracing::info!(
                outcome = published.as_str(),
                "history readers published by the install of a current schema",
            );
        }
        Err(failure) => {
            // The failure is the answer, as in `apply_transaction`.
            let _rolled_back: RollbackOutcome = transaction.rollback(deadline).await;
            return Err(failure);
        }
    }
    record_family(connection, own, log, deadline).await?;
    Ok(())
}

/// Writes this client's family row when the database has none (Python
/// `record_client_family`), outside a transaction.
async fn record_family(
    connection: &mut PooledConnection,
    own: ClientFamily,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<(), StatementFailure> {
    let family = own.as_str();
    log.log(&RECORD_CLIENT_FAMILY);
    let _recorded = connection
        .execute(
            &RECORD_CLIENT_FAMILY.bind().value(&family).finish(),
            deadline,
        )
        .await?;
    Ok(())
}

/// A session-work connection on which the install lock was tried. Until a
/// release succeeds the session may hold the lock, so dropping it discards
/// the connection: the server ends the session and its locks, and no
/// connection that may hold the lock goes back to the pool.
struct LockAttempt {
    connection: PooledConnection,
    hold: LockHold,
}

/// Whether the session of a [`LockAttempt`] may hold the install lock.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LockHold {
    /// A try was sent: the session may hold the lock.
    MayHold,
    /// The last try was refused, or the release succeeded.
    NotHeld,
}

impl Drop for LockAttempt {
    fn drop(&mut self) {
        match self.hold {
            LockHold::MayHold => self.connection.discard(),
            LockHold::NotHeld => {}
        }
    }
}

/// A session that holds the install lock. Its [`InstallLockHeld`] is the
/// proof that the schema changes of the install need; [`LockSession::release`]
/// consumes the session, and with it the proof.
struct LockSession {
    attempt: LockAttempt,
    held: InstallLockHeld,
}

impl LockSession {
    /// Checks out a session-work connection and takes the lock on it: one
    /// `pg_try_advisory_lock` every [`INSTALL_LOCK_POLL`], for at most
    /// `lock.wait` (Python `_acquire_session_advisory_lock`, with the bound
    /// of the core). The loop ends when the lock is taken or the wait has
    /// passed.
    ///
    /// Each try is one unit of caller work: the first shares its deadline
    /// with the checkout, and each later try takes a new one at its start
    /// (the wait between tries is bounded by `lock.wait`, not by a unit).
    ///
    /// Errors: `Lock(WaitBoundReached)` when another session held the lock
    /// for the whole wait; `Statement` or `RowDecode` when a try failed (the
    /// connection is then discarded).
    async fn acquire(
        pool: &CorePool,
        lock: InstallLockPlan,
        log: StatementLog,
    ) -> Result<LockSession, SchemaInstallError> {
        let mut deadline = pool.caller_work_deadline();
        let connection = checkout(pool, &TRY_INSTALL_LOCK, deadline).await?;
        let mut attempt = LockAttempt {
            connection,
            hold: LockHold::MayHold,
        };
        let started = Instant::now();
        loop {
            let rows = query_on(
                &mut attempt.connection,
                log,
                &TRY_INSTALL_LOCK.bind().value(&lock.key).finish(),
                deadline,
            )
            .await?;
            let acquired: bool = column(
                &one_row(rows, &TRY_INSTALL_LOCK)?,
                &TRY_INSTALL_LOCK,
                "acquired",
            )?;
            match (acquired, started.elapsed() >= lock.wait) {
                (true, _) => {
                    return Ok(LockSession {
                        attempt,
                        held: InstallLockHeld::acquired(pool.caller_work_bound()),
                    })
                }
                (false, true) => {
                    attempt.hold = LockHold::NotHeld;
                    return Err(SchemaInstallError::Lock(
                        InstallLockFailure::WaitBoundReached { waited: lock.wait },
                    ));
                }
                (false, false) => {
                    sleep(INSTALL_LOCK_POLL).await;
                    deadline = pool.caller_work_deadline();
                }
            }
        }
    }

    /// Releases the lock and checks the release (Python
    /// `_schema_session_lock`). A release that frees no lock means the
    /// session lost the lock: `Lock(OwnershipLost)`. A release that fails is
    /// reported the same way, after a warning with its cause. On both the
    /// connection is discarded, which ends the session and any lock it still
    /// holds.
    async fn release(mut self, key: i64, log: StatementLog) -> Result<(), SchemaInstallError> {
        let deadline = self.held.step_deadline();
        match release_lock(&mut self.attempt.connection, key, log, deadline).await {
            Ok(true) => {
                self.attempt.hold = LockHold::NotHeld;
                Ok(())
            }
            Ok(false) => Err(SchemaInstallError::Lock(InstallLockFailure::OwnershipLost)),
            Err(failure) => {
                tracing::warn!(
                    error = %failure,
                    "releasing the schema install lock failed: {failure}; the connection is \
                     discarded",
                );
                Err(SchemaInstallError::Lock(InstallLockFailure::OwnershipLost))
            }
        }
    }
}

async fn release_lock(
    connection: &mut PooledConnection,
    key: i64,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<bool, SchemaInstallError> {
    let rows = query_on(
        connection,
        log,
        &RELEASE_INSTALL_LOCK.bind().value(&key).finish(),
        deadline,
    )
    .await?;
    column(
        &one_row(rows, &RELEASE_INSTALL_LOCK)?,
        &RELEASE_INSTALL_LOCK,
        "released",
    )
    .map_err(SchemaInstallError::from)
}

/// What one try of [`read_line_under_install_lock`] found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SharedTry {
    /// The try took the lock and read the line under it.
    Read(LineReading),
    /// An install held the lock: nothing was read.
    InstallHeld,
}

/// The share of its jitter span that one pause between two tries of the
/// install lock in share mode takes ([`SharedTryPauses::next`]), in
/// thousandths: from 0 (the pause is the floor of its span) to
/// [`JitterShare::WHOLE`] (the pause is its ceiling). Made only by a
/// [`PauseJitter`] source, never above [`JitterShare::WHOLE`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct JitterShare(u16);

impl JitterShare {
    /// The whole span, in thousandths.
    const WHOLE: u16 = 1000;

    /// This share of `span`.
    fn of(self, span: Duration) -> Duration {
        span.saturating_mul(u32::from(self.0)) / u32::from(Self::WHOLE)
    }
}

/// Where the jitter share of each pause between two tries of the install
/// lock in share mode comes from: [`RandomPauseJitter`], or a fixed source
/// in a test.
trait PauseJitter {
    /// The share of the next pause.
    fn next_share(&mut self) -> JitterShare;
}

/// A share drawn at random for each pause, uniform from 0 to
/// [`JitterShare::WHOLE`]: the tries of processes that start together
/// spread apart.
struct RandomPauseJitter;

impl PauseJitter for RandomPauseJitter {
    fn next_share(&mut self) -> JitterShare {
        JitterShare(rand::rng().random_range(0..=JitterShare::WHOLE))
    }
}

/// The pauses between the tries of the install lock in share mode
/// ([`read_line_under_install_lock`]). The ceiling of the first pause is
/// [`SHARED_TRY_SHORTEST_PAUSE`]; it doubles after each pause, up to
/// [`SHARED_TRY_LONGEST_PAUSE`]. The floor of a pause is half its ceiling,
/// and never under [`SHARED_TRY_SHORTEST_PAUSE`]; the pause is its floor plus
/// its jitter share of the span from the floor to the ceiling. So every
/// pause is within [`SHARED_TRY_SHORTEST_PAUSE`] and
/// [`SHARED_TRY_LONGEST_PAUSE`] (25 ms, 25 to 50 ms, 50 to 100 ms, 100 to
/// 200 ms, then 125 to 250 ms), and while the ceiling doubles, a pause is
/// never shorter than the one before it, whatever the shares: the floor of a
/// doubled ceiling is the ceiling before it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct SharedTryPauses {
    /// The ceiling of the next pause.
    ceiling: Duration,
}

impl SharedTryPauses {
    /// The pauses of a read that has not paused yet.
    fn new() -> SharedTryPauses {
        SharedTryPauses {
            ceiling: SHARED_TRY_SHORTEST_PAUSE,
        }
    }

    /// The next pause, at `share` of its span; the ceiling of the pause
    /// after it doubles, up to [`SHARED_TRY_LONGEST_PAUSE`]. No I/O.
    fn next(&mut self, share: JitterShare) -> Duration {
        let floor = (self.ceiling / 2).max(SHARED_TRY_SHORTEST_PAUSE);
        let pause = floor + share.of(self.ceiling.saturating_sub(floor));
        self.ceiling = self.ceiling.saturating_mul(2).min(SHARED_TRY_LONGEST_PAUSE);
        pause
    }
}

/// Reads the stored release line once under the install lock in share mode,
/// on one connection of `pool`: one READ COMMITTED transaction per try
/// ([`shared_try`]), with a pause of [`SharedTryPauses`] at a random jitter
/// share ([`RandomPauseJitter`]) between two tries, for at most `lock.wait`
/// from its start. Writes nothing.
///
/// Every installer holds the lock in exclusive mode from before its first
/// migration to after its last, so the reading is never the state in the
/// middle of a chain: the chain of every install has ended or stopped, or
/// has not started. The wait lasts while an install holds the lock. The
/// lock lives in the transaction of the try only: one transaction keeps one
/// server connection, also behind a pooler in transaction mode, and its end
/// frees the lock, whatever the end.
///
/// The wait counts from before the checkout. No pause runs past the end of
/// the wait: the last pause is cut to the time left, and the try after it
/// is the last. Each try is one unit of caller work: the first shares its
/// deadline with the checkout, and each later try takes a new one at its
/// start (the wait between tries is bounded by `lock.wait`, not by a unit).
///
/// Errors:
/// - [`LockedLineReadError::InstallLock`]: installers held the lock for the
///   whole wait; retryable (the install ends).
/// - [`LockedLineReadError::Read`]: the checkout, a statement or a row of a
///   try failed, or a try ran on a connection that an earlier try
///   discarded.
pub(crate) async fn read_line_under_install_lock(
    pool: &CorePool,
    lock: InstallLockPlan,
    log: StatementLog,
) -> Result<LineReading, LockedLineReadError> {
    read_line_under_install_lock_with(pool, lock, log, &mut RandomPauseJitter).await
}

/// [`read_line_under_install_lock`] with the jitter shares of `jitter`.
///
/// Errors: as [`read_line_under_install_lock`].
async fn read_line_under_install_lock_with<J: PauseJitter>(
    pool: &CorePool,
    lock: InstallLockPlan,
    log: StatementLog,
    jitter: &mut J,
) -> Result<LineReading, LockedLineReadError> {
    let started = Instant::now();
    let mut deadline = pool.caller_work_deadline();
    let mut connection = pool
        .checkout_before(CheckoutClass::Batch, deadline)
        .await
        .map_err(|cause| {
            LockedLineReadError::Read(LineReadError::Statement(StatementFailure::NotSent {
                statement: TRY_INSTALL_LOCK_SHARED_IN_TRANSACTION.name(),
                cause: NotSentCause::Checkout(cause),
            }))
        })?;
    let mut pauses = SharedTryPauses::new();
    loop {
        let tried = shared_try(&mut connection, lock, log, deadline)
            .await
            .map_err(LockedLineReadError::Read)?;
        let waited = started.elapsed();
        match (tried, waited >= lock.wait) {
            (SharedTry::Read(reading), _) => return Ok(reading),
            (SharedTry::InstallHeld, true) => {
                return Err(LockedLineReadError::InstallLock { waited: lock.wait })
            }
            (SharedTry::InstallHeld, false) => {
                let pause = pauses.next(jitter.next_share());
                sleep(pause.min(lock.wait.saturating_sub(waited))).await;
                deadline = pool.caller_work_deadline();
            }
        }
    }
}

/// One try of [`read_line_under_install_lock`] on `connection`, before
/// `deadline`: `BEGIN ISOLATION LEVEL READ COMMITTED`, the try of the lock in
/// share mode ([`TRY_INSTALL_LOCK_SHARED_IN_TRANSACTION`]), the read of the
/// line in the same transaction when the try took the lock ([`read_line_in`]),
/// and `ROLLBACK`, which frees the lock. Writes nothing.
///
/// A `ROLLBACK` that fails discards the connection; the server then ends
/// the transaction and its lock when the socket closes. A reading taken
/// before it stays valid and is returned; after a try that found an install,
/// the next try meets the discarded connection.
///
/// Errors: [`LineReadError`] of `BEGIN`, of the try, or of the read; the
/// transaction is then dropped, which discards the connection.
async fn shared_try(
    connection: &mut PooledConnection,
    lock: InstallLockPlan,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<SharedTry, LineReadError> {
    let statement = &TRY_INSTALL_LOCK_SHARED_IN_TRANSACTION;
    let mut transaction = connection
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(LineReadError::Statement)?;
    let rows = query_in(
        &mut transaction,
        log,
        &statement.bind().value(&lock.key).finish(),
        deadline,
    )
    .await
    .map_err(LineReadError::Statement)?;
    let row = one_row(rows, statement).map_err(LineReadError::RowDecode)?;
    let acquired: bool = column(&row, statement, "acquired").map_err(LineReadError::RowDecode)?;
    let tried = match acquired {
        true => SharedTry::Read(read_line_in(&mut transaction, log, deadline).await?),
        false => SharedTry::InstallHeld,
    };
    match transaction.rollback(deadline).await {
        RollbackOutcome::RolledBack => {}
        RollbackOutcome::ConnectionDiscarded(reason) => tracing::warn!(
            reason = ?reason,
            "the read transaction under the schema install lock did not roll back; the \
             connection is discarded, and the server ends the transaction and its lock",
        ),
    }
    Ok(tried)
}

#[cfg(test)]
mod tests;
