//! `horsies upgrade` on a scripted database: one test per step and per
//! outcome of the catalog, one per interruption point with the rerun that
//! finishes the advance, and the pure decisions. The tests run with the
//! tokio clock paused, so the drain waits take no wall time.

use std::collections::VecDeque;
use std::num::NonZeroU64;
use std::time::Duration;

use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::database::{
    custom_code_query_of, recorded_bound, sessions_admitted, CustomCodeQueryMissing,
};
use super::run::{
    finish_advance, run_upgrade, withdraw_advance, InstallFailure, PortFailure, UpgradePort,
};
use super::*;
use crate::broker::migrations::{AdvanceSettle, InstallRan};
use crate::broker::release_line::boot::{AdvanceHolder, WithdrawAnswer};
use crate::core::task::OutcomeCode;

fn line(value: i32) -> ReleaseLine {
    ReleaseLine::from_stored(value).expect("a line")
}

/// The build line of the scripted runs.
fn own() -> ReleaseLine {
    line(2)
}

fn stored(stage: LineStage) -> LineReading {
    LineReading::Stored {
        stage,
        holder: AdvanceHolder::Live,
    }
}

fn settled(value: i32) -> LineReading {
    stored(LineStage::Settled { line: line(value) })
}

fn requested(from: i32, to: i32) -> LineReading {
    stored(LineStage::AdvanceRequested {
        from: line(from),
        to: line(to),
    })
}

fn migrating(from: i32, to: i32) -> LineReading {
    stored(LineStage::Migrating {
        from: line(from),
        to: line(to),
    })
}

fn live_worker(id: &str) -> WaitedWorker {
    WaitedWorker {
        worker_id: id.to_owned(),
        record: WaitedRecord::Recorded {
            line: line(1),
            lock_release_bound: Duration::from_secs(60),
            regain_bound: Duration::from_secs(25),
        },
        lock: LivenessLock::Held,
    }
}

fn gone_worker(id: &str) -> WaitedWorker {
    WaitedWorker {
        lock: LivenessLock::Free,
        ..live_worker(id)
    }
}

fn lineless_live_worker(id: &str) -> WaitedWorker {
    WaitedWorker {
        worker_id: id.to_owned(),
        record: WaitedRecord::NotRecorded,
        lock: LivenessLock::Held,
    }
}

fn read(workers: Vec<WaitedWorker>) -> WaitedRead {
    WaitedRead {
        workers,
        reach: WorkerListReach::Complete,
    }
}

/// One step that the run asked of the port.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Call {
    TakeHolder,
    ReleaseHolder,
    ReadLine,
    CustomCodes,
    Lineless,
    Request { from: ReleaseLine, to: ReleaseLine },
    Withdraw { to: ReleaseLine },
    Waited,
    Begin,
    Install,
    Settle,
    ReadFailure,
    RecordFailure,
}

impl Call {
    /// Whether the step writes to the database.
    fn writes(self) -> bool {
        match self {
            Self::Request { .. }
            | Self::Withdraw { .. }
            | Self::Begin
            | Self::Install
            | Self::Settle
            | Self::RecordFailure => true,
            Self::TakeHolder
            | Self::ReleaseHolder
            | Self::ReadLine
            | Self::CustomCodes
            | Self::Lineless
            | Self::Waited
            | Self::ReadFailure => false,
        }
    }
}

/// A database that answers each step from its script, in order. A step
/// with no scripted answer is a defect of the test and panics.
#[derive(Default)]
struct ScriptedDatabase {
    holder: VecDeque<HolderTake>,
    lines: VecDeque<LineReading>,
    /// The findings of the custom-code check; empty when the database holds
    /// no custom code with the text of a built-in code and no unread
    /// attempt archive.
    custom_code_findings: Vec<CustomCodeFinding>,
    lineless: VecDeque<LinelessRead>,
    requests: VecDeque<RequestAnswer>,
    withdraws: VecDeque<WithdrawAnswer>,
    waited: VecDeque<WaitedRead>,
    /// The read that repeats once `waited` is empty.
    waited_after: Option<WaitedRead>,
    begins: VecDeque<BeginAnswer>,
    installs: VecDeque<Result<InstallRan, InstallFailure>>,
    settles: VecDeque<AdvanceSettle>,
    failure_reads: VecDeque<MigrationFailureRecord>,
    records: VecDeque<RecordAnswer>,
    /// The failures that the run asked to record, in order.
    recorded: Vec<MigrationFailure>,
    calls: Vec<Call>,
    /// The token that the script cancels right after the first step of
    /// this kind.
    cancel_after: Option<(Call, CancellationToken)>,
}

impl ScriptedDatabase {
    fn record(&mut self, call: Call) {
        self.calls.push(call);
        if let Some((after, token)) = &self.cancel_after {
            if std::mem::discriminant(after) == std::mem::discriminant(&call) {
                token.cancel();
            }
        }
    }

    fn writes(&self) -> Vec<Call> {
        self.calls
            .iter()
            .copied()
            .filter(|call| call.writes())
            .collect()
    }

    fn count(&self, call: Call) -> usize {
        self.calls
            .iter()
            .filter(|seen| std::mem::discriminant(*seen) == std::mem::discriminant(&call))
            .count()
    }
}

fn next<T>(queue: &mut VecDeque<T>, step: &str) -> T {
    queue
        .pop_front()
        .unwrap_or_else(|| panic!("the script has no answer for {step}"))
}

impl UpgradePort for ScriptedDatabase {
    async fn take_holder(&mut self) -> Result<HolderTake, PortFailure> {
        self.record(Call::TakeHolder);
        Ok(next(&mut self.holder, "take_holder"))
    }

    async fn release_holder(&mut self) -> Result<(), PortFailure> {
        self.record(Call::ReleaseHolder);
        Ok(())
    }

    async fn read_line(&mut self) -> Result<LineReading, PortFailure> {
        self.record(Call::ReadLine);
        Ok(next(&mut self.lines, "read_line"))
    }

    async fn custom_codes(&mut self) -> Result<CustomCodeCheck, PortFailure> {
        self.record(Call::CustomCodes);
        match CustomCodeFindings::of(self.custom_code_findings.clone()) {
            None => Ok(CustomCodeCheck::NoneHeld),
            Some(findings) => Ok(CustomCodeCheck::Found(findings)),
        }
    }

    async fn lineless_workers(
        &mut self,
        _reading: LineReading,
    ) -> Result<LinelessRead, PortFailure> {
        self.record(Call::Lineless);
        Ok(next(&mut self.lineless, "lineless_workers"))
    }

    async fn request_advance(
        &mut self,
        from: ReleaseLine,
        to: ReleaseLine,
    ) -> Result<RequestAnswer, PortFailure> {
        self.record(Call::Request { from, to });
        Ok(next(&mut self.requests, "request_advance"))
    }

    async fn withdraw(&mut self, to: ReleaseLine) -> Result<WithdrawAnswer, PortFailure> {
        self.record(Call::Withdraw { to });
        Ok(next(&mut self.withdraws, "withdraw"))
    }

    async fn waited_workers(&mut self, _line: ReleaseLine) -> Result<WaitedRead, PortFailure> {
        self.record(Call::Waited);
        match (self.waited.pop_front(), &self.waited_after) {
            (Some(read), _) => Ok(read),
            (None, Some(read)) => Ok(read.clone()),
            (None, None) => panic!("the script has no answer for waited_workers"),
        }
    }

    async fn begin_migration(&mut self, _to: ReleaseLine) -> Result<BeginAnswer, PortFailure> {
        self.record(Call::Begin);
        let answer = next(&mut self.begins, "begin_migration");
        // A lock wait met takes its whole wait, as on a database.
        match answer {
            BeginAnswer::LockWaitMet { lock_wait } => tokio::time::sleep(lock_wait).await,
            BeginAnswer::Migrating
            | BeginAnswer::WorkersLive
            | BeginAnswer::NotRequested
            | BeginAnswer::OtherTarget => {}
        }
        Ok(answer)
    }

    async fn install(&mut self) -> Result<InstallRan, InstallFailure> {
        self.record(Call::Install);
        next(&mut self.installs, "install")
    }

    async fn settle_alone(&mut self, _to: ReleaseLine) -> Result<AdvanceSettle, PortFailure> {
        self.record(Call::Settle);
        Ok(next(&mut self.settles, "settle_alone"))
    }

    async fn read_migration_failure(&mut self) -> Result<MigrationFailureRecord, PortFailure> {
        self.record(Call::ReadFailure);
        Ok(next(&mut self.failure_reads, "read_migration_failure"))
    }

    async fn record_migration_failure(
        &mut self,
        _to: ReleaseLine,
        failure: &MigrationFailure,
    ) -> Result<RecordAnswer, PortFailure> {
        self.record(Call::RecordFailure);
        self.recorded.push(failure.clone());
        Ok(next(&mut self.records, "record_migration_failure"))
    }
}

/// A database settled at line 1 that drains at once: the request, one read
/// with no waited worker, `MIGRATING`, the install, the settled line.
fn advance_from_line_one() -> ScriptedDatabase {
    ScriptedDatabase {
        holder: VecDeque::from([HolderTake::Taken]),
        lines: VecDeque::from([settled(1), settled(2)]),
        requests: VecDeque::from([RequestAnswer::Requested]),
        waited: VecDeque::from([read(vec![])]),
        begins: VecDeque::from([BeginAnswer::Migrating]),
        installs: VecDeque::from([Ok(InstallRan::Migrations)]),
        ..ScriptedDatabase::default()
    }
}

/// The observation slack of the scripted runs: a caller work bound of 30 s.
fn slack() -> Duration {
    drain_observation_slack(Duration::from_secs(30))
}

async fn run(database: &mut ScriptedDatabase) -> Result<UpgradeOutcome, UpgradeError> {
    run_upgrade(database, own(), slack(), &CancellationToken::new()).await
}

// ---------------------------------------------------------------------------
// Step 1: the advance holder lock
// ---------------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn a_held_advance_is_in_progress_and_the_run_writes_nothing() {
    let mut database = ScriptedDatabase {
        holder: VecDeque::from([HolderTake::HeldElsewhere {
            requested_by: AdvanceRequester::Recorded("host-a pid 7".to_owned()),
        }]),
        ..ScriptedDatabase::default()
    };
    let ended = run(&mut database).await;
    assert!(
        matches!(
            &ended,
            Err(UpgradeError::AdvanceInProgress {
                requested_by: AdvanceRequester::Recorded(run),
            }) if run == "host-a pid 7"
        ),
        "{ended:?}"
    );
    assert_eq!(database.calls, vec![Call::TakeHolder]);
}

/// A stored custom code with the text of a renamed built-in code, or an
/// attempt archive of a version that the check does not read, ends the run
/// right after the holder try, before any read of the line and before any
/// write; the error names each finding, its place and its row count.
#[tokio::test(start_paused = true)]
async fn a_custom_code_named_as_a_built_in_code_ends_the_run_before_any_write() {
    let findings = vec![
        CustomCodeFinding::Held(HeldCustomCode {
            place: CustomCodePlace::AttemptErrorCode,
            code: OutcomeCode::RunFailed.into(),
            rows: NonZeroU64::new(3).expect("3 is not zero"),
        }),
        CustomCodeFinding::UnreadAttemptArchive(UnreadAttemptArchive {
            version: 3,
            rows: NonZeroU64::MIN,
        }),
        CustomCodeFinding::Held(HeldCustomCode {
            place: CustomCodePlace::NodeTaskOptions,
            code: OutcomeCode::RunExpired.into(),
            rows: NonZeroU64::MIN,
        }),
    ];
    let mut database = ScriptedDatabase {
        custom_code_findings: findings.clone(),
        ..advance_from_line_one()
    };
    let ended = run(&mut database).await;
    let error = ended.expect_err("a held custom code ends the run");
    assert_eq!(error.name(), "CUSTOM_CODES_NAMED_AS_BUILT_IN");
    assert_eq!(
        error.to_string(),
        "stored custom error codes have the text of a built-in code of this build, or the check \
         cannot read their place: RUN_FAILED in horsies_task_attempts.error_code (3 rows); \
         attempt archive version 3, which the check does not read, in \
         horsies_task_history.attempt_snapshot (1 rows); RUN_EXPIRED in \
         horsies_workflow_tasks.task_options (1 rows); nothing was written"
    );
    assert!(
        matches!(
            &error,
            UpgradeError::CustomCodesNamedAsBuiltIn { findings: named }
                if named.iter().cloned().collect::<Vec<_>>() == findings
        ),
        "{error:?}"
    );
    assert_eq!(database.calls, vec![Call::TakeHolder, Call::CustomCodes]);
    assert_eq!(database.writes(), vec![]);
}

/// The custom-code query of the run-table migration that this build embeds
/// is found between its marker lines, and it is the read-only `SELECT` of
/// the three columns that the port reads.
#[test]
fn the_custom_code_query_is_found_between_its_marker_lines() {
    let migration = crate::broker::migrations::LATER_MIGRATION_FILES
        .iter()
        .find(|(version, _, _)| *version == crate::broker::migrations::RUN_TABLES_MIGRATION_VERSION)
        .map(|(_, _, text)| *text)
        .expect("the run-table migration is embedded");
    let query = custom_code_query_of(migration).expect("the query marker lines are in order");
    assert!(query.starts_with("WITH built_in(code) AS ("), "{query}");
    assert!(
        query.contains("SELECT found.place, found.code, found.archive_version, found.row_count"),
        "{query}"
    );
    assert!(!query.contains(';'), "{query}");
    assert_eq!(
        custom_code_query_of("-- END CUSTOM CODE QUERY\nSELECT 1\n-- BEGIN CUSTOM CODE QUERY\n"),
        Err(CustomCodeQueryMissing)
    );
    assert_eq!(
        custom_code_query_of("SELECT 1\n"),
        Err(CustomCodeQueryMissing)
    );
}

/// The places of the custom-code query of the embedded run-table migration
/// are the places of [`CustomCodePlace`], each once: the port parses every
/// place that the query writes, and every place of the type is read.
#[test]
fn each_place_of_the_custom_code_query_is_a_custom_code_place() {
    let migration = crate::broker::migrations::LATER_MIGRATION_FILES
        .iter()
        .find(|(version, _, _)| *version == crate::broker::migrations::RUN_TABLES_MIGRATION_VERSION)
        .map(|(_, _, text)| *text)
        .expect("the run-table migration is embedded");
    let query = custom_code_query_of(migration).expect("the query marker lines are in order");
    let mut places: Vec<&str> = query
        .split("SELECT '")
        .skip(1)
        .filter_map(|after| after.split('\'').next())
        .collect();
    places.sort_unstable();
    places.dedup();
    let mut expected: Vec<&str> = CustomCodePlace::ALL
        .iter()
        .map(|place| place.column())
        .collect();
    expected.sort_unstable();
    assert_eq!(places, expected);
    for place in CustomCodePlace::ALL {
        assert_eq!(CustomCodePlace::of_column(place.column()), Some(place));
    }
    assert_eq!(CustomCodePlace::of_column("horsies_runs.result"), None);
}

// ---------------------------------------------------------------------------
// Step 2: no release line
// ---------------------------------------------------------------------------

/// An empty database (no line table, no bookkeeping table) with no live
/// worker: the install settles the first line.
#[tokio::test(start_paused = true)]
async fn a_database_with_no_line_and_no_live_worker_installs_and_settles_the_first_line() {
    for reading in [
        LineReading::NoSchema,
        LineReading::SchemaBeforeLine,
        LineReading::NotSettled,
    ] {
        let mut database = ScriptedDatabase {
            holder: VecDeque::from([HolderTake::NoLineTable]),
            lines: VecDeque::from([reading, settled(2)]),
            lineless: VecDeque::from([LinelessRead {
                workers: vec![],
                reach: WorkerListReach::Complete,
            }]),
            installs: VecDeque::from([Ok(InstallRan::Migrations)]),
            ..ScriptedDatabase::default()
        };
        let ended = run(&mut database).await;
        assert!(
            matches!(ended, Ok(UpgradeOutcome::FirstLineSettled { line }) if line == own()),
            "{reading:?}: {ended:?}"
        );
        assert_eq!(database.writes(), vec![Call::Install], "{reading:?}");
    }
}

/// A schema before the release line with a live worker of an earlier build:
/// nothing is installed.
#[tokio::test(start_paused = true)]
async fn a_database_with_no_line_and_a_live_worker_is_refused_and_nothing_is_installed() {
    let mut database = ScriptedDatabase {
        holder: VecDeque::from([HolderTake::NoLineTable]),
        lines: VecDeque::from([LineReading::SchemaBeforeLine]),
        lineless: VecDeque::from([LinelessRead {
            workers: vec!["worker-0.8.2".to_owned()],
            reach: WorkerListReach::Complete,
        }]),
        ..ScriptedDatabase::default()
    };
    let ended = run(&mut database).await;
    assert!(
        matches!(
            &ended,
            Err(UpgradeError::WorkersWithoutReleaseLine {
                workers,
                reach: WorkerListReach::Complete,
                state: AdvanceState::NothingWritten,
            }) if workers == &vec!["worker-0.8.2".to_owned()]
        ),
        "{ended:?}"
    );
    assert_eq!(database.writes(), vec![]);
}

/// An install that ends on another line than this build's settled one.
#[tokio::test(start_paused = true)]
async fn a_first_install_that_ends_on_another_line_is_a_line_change() {
    let mut database = ScriptedDatabase {
        holder: VecDeque::from([HolderTake::NoLineTable]),
        lines: VecDeque::from([LineReading::NoSchema, settled(3)]),
        lineless: VecDeque::from([LinelessRead {
            workers: vec![],
            reach: WorkerListReach::Complete,
        }]),
        installs: VecDeque::from([Ok(InstallRan::Migrations)]),
        ..ScriptedDatabase::default()
    };
    assert!(matches!(
        run(&mut database).await,
        Err(UpgradeError::LineChanged)
    ));
}

// ---------------------------------------------------------------------------
// Step 2: settled lines and refusals
// ---------------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn a_database_at_this_build_line_applies_the_migrations_of_the_line() {
    let mut database = ScriptedDatabase {
        holder: VecDeque::from([HolderTake::Taken]),
        lines: VecDeque::from([settled(2)]),
        installs: VecDeque::from([Ok(InstallRan::Migrations)]),
        ..ScriptedDatabase::default()
    };
    let ended = run(&mut database).await;
    assert!(
        matches!(ended, Ok(UpgradeOutcome::AlreadySettled { line }) if line == own()),
        "{ended:?}"
    );
    assert_eq!(database.writes(), vec![Call::Install]);
}

#[tokio::test(start_paused = true)]
async fn a_database_ahead_of_this_build_is_refused_and_nothing_is_written() {
    for reading in [settled(3), requested(3, 4), migrating(3, 4)] {
        let mut database = ScriptedDatabase {
            holder: VecDeque::from([HolderTake::Taken]),
            lines: VecDeque::from([reading]),
            ..ScriptedDatabase::default()
        };
        let ended = run(&mut database).await;
        assert!(
            matches!(ended, Err(UpgradeError::ReleaseLineNewer { own_line: build, .. }) if build == own()),
            "{reading:?}: {ended:?}"
        );
        assert_eq!(database.writes(), vec![], "{reading:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_migration_to_another_line_is_a_conflict_and_nothing_is_written() {
    for (reading, to) in [(migrating(1, 3), 3), (migrating(2, 3), 3)] {
        let mut database = ScriptedDatabase {
            holder: VecDeque::from([HolderTake::Taken]),
            lines: VecDeque::from([reading]),
            ..ScriptedDatabase::default()
        };
        let ended = run(&mut database).await;
        assert!(
            matches!(ended, Err(UpgradeError::AdvanceConflict { migrating_to, own_line: build })
                if migrating_to == line(to) && build == own()),
            "{reading:?}: {ended:?}"
        );
        assert_eq!(database.writes(), vec![], "{reading:?}");
    }
}

// ---------------------------------------------------------------------------
// Steps 2 to 6: the advance
// ---------------------------------------------------------------------------

/// Settled at an older line: the request, the drain of a live worker that
/// ends cleanly (its row is gone at the next read), `MIGRATING`, the
/// install whose last migration settles.
#[tokio::test(start_paused = true)]
async fn an_older_line_is_requested_drained_migrated_and_settled() {
    let mut database = ScriptedDatabase {
        waited: VecDeque::from([read(vec![live_worker("w1")]), read(vec![])]),
        ..advance_from_line_one()
    };
    let started = Instant::now();
    let ended = run(&mut database).await;
    assert!(
        matches!(ended, Ok(UpgradeOutcome::Settled { from, to }) if from == line(1) && to == own()),
        "{ended:?}"
    );
    assert_eq!(
        database.calls,
        vec![
            Call::TakeHolder,
            Call::CustomCodes,
            Call::ReadLine,
            Call::Request {
                from: line(1),
                to: own()
            },
            Call::Waited,
            Call::Waited,
            Call::Begin,
            Call::Install,
            Call::ReadLine,
        ]
    );
    assert_eq!(started.elapsed(), LIVENESS_PROBE_INTERVAL);
}

/// A contract change with no SQL migration: the install applies nothing,
/// the line stays `MIGRATING`, and the settle runs alone.
#[tokio::test(start_paused = true)]
async fn an_advance_with_no_pending_migration_settles_alone() {
    let mut database = ScriptedDatabase {
        lines: VecDeque::from([settled(1), migrating(1, 2)]),
        installs: VecDeque::from([Ok(InstallRan::NoMigration)]),
        settles: VecDeque::from([AdvanceSettle::Settled]),
        ..advance_from_line_one()
    };
    let ended = run(&mut database).await;
    assert!(
        matches!(ended, Ok(UpgradeOutcome::Settled { from, to }) if from == line(1) && to == own()),
        "{ended:?}"
    );
    assert_eq!(database.calls.last(), Some(&Call::Settle));
}

#[tokio::test(start_paused = true)]
async fn a_settle_alone_that_finds_no_migration_is_a_line_change() {
    let mut database = ScriptedDatabase {
        lines: VecDeque::from([settled(1), migrating(1, 2)]),
        installs: VecDeque::from([Ok(InstallRan::NoMigration)]),
        settles: VecDeque::from([AdvanceSettle::NotMigrating]),
        ..advance_from_line_one()
    };
    assert!(matches!(
        run(&mut database).await,
        Err(UpgradeError::LineChanged)
    ));
}

/// An abandoned request of this build's line: the run requests it again
/// (`ALREADY_REQUESTED`, which clears the record of the first read with no
/// holder, so the abandonment grace of the older workers counts again),
/// then the drain continues.
#[tokio::test(start_paused = true)]
async fn an_abandoned_request_of_this_line_is_held_again_and_the_drain_continues() {
    let mut database = ScriptedDatabase {
        lines: VecDeque::from([requested(1, 2), settled(2)]),
        requests: VecDeque::from([RequestAnswer::AlreadyRequested]),
        ..advance_from_line_one()
    };
    let ended = run(&mut database).await;
    assert!(
        matches!(ended, Ok(UpgradeOutcome::Settled { .. })),
        "{ended:?}"
    );
    assert_eq!(
        database.writes(),
        vec![
            Call::Request {
                from: line(1),
                to: own()
            },
            Call::Begin,
            Call::Install,
        ]
    );
}

/// The request again finds a line that is no longer settled at `from`
/// (another line moved it): the run ends with `LineChanged` and drains
/// nothing.
#[tokio::test(start_paused = true)]
async fn a_request_that_is_no_longer_at_from_is_a_changed_line() {
    let mut database = ScriptedDatabase {
        lines: VecDeque::from([requested(1, 2)]),
        requests: VecDeque::from([RequestAnswer::NotSettledAtFrom]),
        ..advance_from_line_one()
    };
    assert!(matches!(
        run(&mut database).await,
        Err(UpgradeError::LineChanged)
    ));
    assert_eq!(database.count(Call::Waited), 0);
}

/// An abandoned request to another line: the run releases the holder lock,
/// withdraws the request, takes the lock again and requests its own line.
#[tokio::test(start_paused = true)]
async fn an_abandoned_request_to_another_line_is_withdrawn_and_this_line_requested() {
    let mut database = ScriptedDatabase {
        holder: VecDeque::from([HolderTake::Taken, HolderTake::Taken]),
        lines: VecDeque::from([requested(1, 3), settled(1), settled(2)]),
        withdraws: VecDeque::from([WithdrawAnswer::Withdrawn]),
        ..advance_from_line_one()
    };
    let ended = run(&mut database).await;
    assert!(
        matches!(ended, Ok(UpgradeOutcome::Settled { .. })),
        "{ended:?}"
    );
    assert_eq!(
        database.calls[..6],
        [
            Call::TakeHolder,
            Call::CustomCodes,
            Call::ReadLine,
            Call::ReleaseHolder,
            Call::Withdraw { to: line(3) },
            Call::TakeHolder,
        ]
    );
}

/// Another run takes the holder lock between the release and the take
/// again of a withdraw.
#[tokio::test(start_paused = true)]
async fn a_withdraw_whose_holder_lock_another_run_took_is_in_progress() {
    let mut database = ScriptedDatabase {
        holder: VecDeque::from([
            HolderTake::Taken,
            HolderTake::HeldElsewhere {
                requested_by: AdvanceRequester::NotRecorded,
            },
        ]),
        lines: VecDeque::from([requested(1, 3)]),
        withdraws: VecDeque::from([WithdrawAnswer::Withdrawn]),
        ..ScriptedDatabase::default()
    };
    assert!(matches!(
        run(&mut database).await,
        Err(UpgradeError::AdvanceInProgress {
            requested_by: AdvanceRequester::NotRecorded
        })
    ));
}

/// Two abandoned requests to other lines in a row: the run stops after
/// [`START_DECISIONS`] decisions.
#[tokio::test(start_paused = true)]
async fn a_second_request_to_another_line_ends_as_a_line_change() {
    let mut database = ScriptedDatabase {
        holder: VecDeque::from([HolderTake::Taken, HolderTake::Taken, HolderTake::Taken]),
        lines: VecDeque::from([requested(1, 3), requested(1, 4)]),
        withdraws: VecDeque::from([WithdrawAnswer::Withdrawn, WithdrawAnswer::Withdrawn]),
        ..ScriptedDatabase::default()
    };
    assert!(matches!(
        run(&mut database).await,
        Err(UpgradeError::LineChanged)
    ));
    assert_eq!(database.count(Call::ReadLine), START_DECISIONS as usize);
}

/// `MIGRATING` to this build's line (a run that stopped after step 4, or
/// a migration that failed): the install continues the chain; no request
/// and no drain.
#[tokio::test(start_paused = true)]
async fn an_interrupted_migration_of_this_line_continues_at_the_install() {
    let mut database = ScriptedDatabase {
        holder: VecDeque::from([HolderTake::Taken]),
        lines: VecDeque::from([migrating(1, 2), settled(2)]),
        installs: VecDeque::from([Ok(InstallRan::Migrations)]),
        ..ScriptedDatabase::default()
    };
    let ended = run(&mut database).await;
    assert!(
        matches!(ended, Ok(UpgradeOutcome::Settled { from, to }) if from == line(1) && to == own()),
        "{ended:?}"
    );
    assert_eq!(database.writes(), vec![Call::Install]);
}

#[tokio::test(start_paused = true)]
async fn a_request_that_finds_another_state_is_a_line_change() {
    let mut database = ScriptedDatabase {
        requests: VecDeque::from([RequestAnswer::NotSettledAtFrom]),
        ..advance_from_line_one()
    };
    assert!(matches!(
        run(&mut database).await,
        Err(UpgradeError::LineChanged)
    ));
    assert_eq!(database.count(Call::Waited), 0);
}

// ---------------------------------------------------------------------------
// Step 3 and step 4: the drain
// ---------------------------------------------------------------------------

/// A worker that lost its session in its drain (its lock is free) is
/// waited until two reads at least its owner-gone span apart found it free.
#[tokio::test(start_paused = true)]
async fn a_worker_that_lost_its_session_is_waited_its_owner_gone_span() {
    let mut database = ScriptedDatabase {
        waited: VecDeque::new(),
        waited_after: Some(read(vec![gone_worker("w1")])),
        ..advance_from_line_one()
    };
    let started = Instant::now();
    let ended = run(&mut database).await;
    assert!(
        matches!(ended, Ok(UpgradeOutcome::Settled { .. })),
        "{ended:?}"
    );
    let span = Duration::from_secs(25) + OWNER_GONE_MARGIN;
    assert!(started.elapsed() >= span, "{:?}", started.elapsed());
    assert!(
        started.elapsed() < span + LIVENESS_PROBE_INTERVAL,
        "{:?}",
        started.elapsed()
    );
}

/// The advance wait (the worker's bound plus the observation slack) ends
/// with a worker still live: the request stays (no `MIGRATING`), and the
/// error names the worker, the lines and both ways out.
#[tokio::test(start_paused = true)]
async fn the_drain_ends_past_the_advance_wait_with_the_workers_that_stay_live() {
    let worker = live_worker("w1");
    let bound = worker_wait_bound(&worker) + slack();
    let mut database = ScriptedDatabase {
        waited: VecDeque::new(),
        waited_after: Some(read(vec![worker])),
        ..advance_from_line_one()
    };
    let ended = run(&mut database).await;
    let error = ended.expect_err("the advance wait ends the run");
    match &error {
        UpgradeError::OlderLineWorkersLive {
            workers,
            waited,
            from,
            to,
            ..
        } => {
            assert_eq!(workers, &vec![live_worker("w1")]);
            assert_eq!((*from, *to), (line(1), own()));
            assert!(*waited <= bound, "{waited:?} > {bound:?}");
            assert!(*waited + LIVENESS_PROBE_INTERVAL > bound, "{waited:?}");
        }
        other => panic!("expected OlderLineWorkersLive, got {other:?}"),
    }
    let text = error.to_string();
    assert!(text.contains("run horsies upgrade again"), "{text}");
    assert!(
        text.contains("horsies upgrade --withdraw to withdraw it now"),
        "{text}"
    );
    assert!(
        text.contains(
            "workers of release line 1 that restart with backoff withdraw it themselves once no \
             horsies upgrade has held it for 600 s"
        ),
        "{text}"
    );
    assert_eq!(database.count(Call::Begin), 0);
}

#[tokio::test(start_paused = true)]
async fn a_live_worker_of_a_build_before_the_release_line_in_the_drain_is_refused() {
    let mut database = ScriptedDatabase {
        waited: VecDeque::new(),
        waited_after: Some(read(vec![lineless_live_worker("old")])),
        ..advance_from_line_one()
    };
    let ended = run(&mut database).await;
    assert!(
        matches!(&ended, Err(UpgradeError::WorkersWithoutReleaseLine {
            workers,
            state: AdvanceState::Draining { from, to },
            ..
        }) if workers == &vec!["old".to_owned()] && *from == line(1) && *to == own()),
        "{ended:?}"
    );
    assert_eq!(database.count(Call::Begin), 0);
}

fn lock_wait_met() -> BeginAnswer {
    BeginAnswer::LockWaitMet {
        lock_wait: Duration::from_secs(30),
    }
}

/// A worker that took its lock after the last read: `MIGRATING` answers
/// `WORKERS_LIVE`, and the run returns to the drain; a lock wait met does
/// the same.
#[tokio::test(start_paused = true)]
async fn a_begin_that_finds_a_live_worker_or_meets_its_lock_wait_returns_to_the_drain() {
    for refused in [BeginAnswer::WorkersLive, lock_wait_met()] {
        let mut database = ScriptedDatabase {
            waited: VecDeque::from([read(vec![]), read(vec![])]),
            begins: VecDeque::from([refused, BeginAnswer::Migrating]),
            ..advance_from_line_one()
        };
        let ended = run(&mut database).await;
        assert!(
            matches!(ended, Ok(UpgradeOutcome::Settled { .. })),
            "{refused:?}: {ended:?}"
        );
        assert_eq!(database.count(Call::Begin), 2, "{refused:?}");
        assert_eq!(database.count(Call::Waited), 2, "{refused:?}");
    }
}

/// The step that writes `MIGRATING` meets its lock wait on the line table
/// on every try: the run ends after [`MIGRATING_LOCK_WAIT_TRIES`] tries,
/// with the request kept. No waited worker was seen, so the advance wait
/// is the slack alone, and the tries with their lock waits outlast it: the
/// advance wait does not end a drain that had ended.
#[tokio::test(start_paused = true)]
async fn the_tries_of_migrating_that_meet_the_lock_wait_end_the_run() {
    let tries = MIGRATING_LOCK_WAIT_TRIES as usize;
    let mut database = ScriptedDatabase {
        waited: VecDeque::new(),
        waited_after: Some(read(vec![])),
        begins: std::iter::repeat_n(lock_wait_met(), tries).collect(),
        ..advance_from_line_one()
    };
    let started = Instant::now();
    let ended = run(&mut database).await;
    assert!(started.elapsed() > slack(), "{:?}", started.elapsed());
    assert!(
        matches!(
            ended,
            Err(UpgradeError::LineTableLockWaitExhausted { attempts, from, to, .. })
                if attempts == MIGRATING_LOCK_WAIT_TRIES && from == line(1) && to == own()
        ),
        "{ended:?}"
    );
    assert_eq!(database.count(Call::Begin), tries);
    assert_eq!(database.count(Call::Install), 0);
}

#[tokio::test(start_paused = true)]
async fn a_begin_that_finds_no_request_is_a_line_change() {
    for answer in [BeginAnswer::NotRequested, BeginAnswer::OtherTarget] {
        let mut database = ScriptedDatabase {
            begins: VecDeque::from([answer]),
            ..advance_from_line_one()
        };
        assert!(
            matches!(run(&mut database).await, Err(UpgradeError::LineChanged)),
            "{answer:?}"
        );
        assert_eq!(database.count(Call::Install), 0, "{answer:?}");
    }
}

/// A full read can leave workers out: it never ends the drain.
#[tokio::test(start_paused = true)]
async fn a_cut_read_never_ends_the_drain() {
    let mut database = ScriptedDatabase {
        waited: VecDeque::new(),
        waited_after: Some(WaitedRead {
            workers: vec![],
            reach: WorkerListReach::Cut,
        }),
        ..advance_from_line_one()
    };
    assert!(matches!(
        run(&mut database).await,
        Err(UpgradeError::OlderLineWorkersLive {
            reach: WorkerListReach::Cut,
            ..
        })
    ));
    assert_eq!(database.count(Call::Begin), 0);
}

// ---------------------------------------------------------------------------
// Step 5: the install
// ---------------------------------------------------------------------------

/// An install error passes through as it is; the line stays `MIGRATING`
/// (the run reads nothing after it).
#[tokio::test(start_paused = true)]
async fn an_install_that_met_its_lock_waits_ends_the_run_with_its_error() {
    let mut database = ScriptedDatabase {
        installs: VecDeque::from([Err(InstallFailure::LockWaitExhausted {
            version: 1021,
            lock_wait: Duration::from_secs(30),
            failure: crate::db::StatementFailure::NotSent {
                statement: "migration_1021",
                cause: crate::db::NotSentCause::ConnectionClosed,
            },
        })]),
        ..advance_from_line_one()
    };
    assert!(matches!(
        run(&mut database).await,
        Err(UpgradeError::LockWaitExhausted { version: 1021, .. })
    ));
    assert_eq!(database.calls.last(), Some(&Call::Install));
}

/// The install applied migrations of the advance, and the line is still
/// `MIGRATING`: the last migration did not settle. A defect of the
/// install: the run panics and never settles alone.
#[tokio::test(start_paused = true)]
#[should_panic(expected = "the transaction of the last migration did not settle the advance")]
async fn an_install_that_applied_migrations_and_left_migrating_is_a_defect() {
    let mut database = ScriptedDatabase {
        lines: VecDeque::from([settled(1), migrating(1, 2)]),
        settles: VecDeque::from([AdvanceSettle::Settled]),
        ..advance_from_line_one()
    };
    let _ended = run(&mut database).await;
}

/// A statement that fails in the drain names the state that stays: the
/// request, with both ways out.
#[tokio::test(start_paused = true)]
async fn a_statement_that_fails_in_the_drain_names_the_request_that_stays() {
    struct FailingDrain(ScriptedDatabase);
    impl UpgradePort for FailingDrain {
        async fn take_holder(&mut self) -> Result<HolderTake, PortFailure> {
            self.0.take_holder().await
        }
        async fn release_holder(&mut self) -> Result<(), PortFailure> {
            self.0.release_holder().await
        }
        async fn read_line(&mut self) -> Result<LineReading, PortFailure> {
            self.0.read_line().await
        }
        async fn custom_codes(&mut self) -> Result<CustomCodeCheck, PortFailure> {
            self.0.custom_codes().await
        }
        async fn lineless_workers(
            &mut self,
            reading: LineReading,
        ) -> Result<LinelessRead, PortFailure> {
            self.0.lineless_workers(reading).await
        }
        async fn request_advance(
            &mut self,
            from: ReleaseLine,
            to: ReleaseLine,
        ) -> Result<RequestAnswer, PortFailure> {
            self.0.request_advance(from, to).await
        }
        async fn withdraw(&mut self, to: ReleaseLine) -> Result<WithdrawAnswer, PortFailure> {
            self.0.withdraw(to).await
        }
        async fn waited_workers(&mut self, _line: ReleaseLine) -> Result<WaitedRead, PortFailure> {
            Err(PortFailure::Statement(
                crate::db::StatementFailure::NotSent {
                    statement: "live_workers_below_line",
                    cause: crate::db::NotSentCause::ConnectionClosed,
                },
            ))
        }
        async fn begin_migration(&mut self, to: ReleaseLine) -> Result<BeginAnswer, PortFailure> {
            self.0.begin_migration(to).await
        }
        async fn install(&mut self) -> Result<InstallRan, InstallFailure> {
            self.0.install().await
        }
        async fn settle_alone(&mut self, to: ReleaseLine) -> Result<AdvanceSettle, PortFailure> {
            self.0.settle_alone(to).await
        }
        async fn read_migration_failure(&mut self) -> Result<MigrationFailureRecord, PortFailure> {
            self.0.read_migration_failure().await
        }
        async fn record_migration_failure(
            &mut self,
            to: ReleaseLine,
            failure: &MigrationFailure,
        ) -> Result<RecordAnswer, PortFailure> {
            self.0.record_migration_failure(to, failure).await
        }
    }
    let mut database = FailingDrain(advance_from_line_one());
    let ended = run_upgrade(&mut database, own(), slack(), &CancellationToken::new()).await;
    let error = ended.expect_err("a failed read ends the run");
    assert!(
        matches!(
            error,
            UpgradeError::DatabaseUnavailable {
                state: AdvanceState::Draining { .. },
                ..
            }
        ),
        "{error:?}"
    );
    let text = error.to_string();
    assert!(text.contains("run horsies upgrade again"), "{text}");
    assert!(text.contains("horsies upgrade --withdraw"), "{text}");
    assert!(text.contains("restart with backoff"), "{text}");
}

/// A run that found no line table at step 1 reads a stored line at step 2
/// (another build installed it in between): it takes the holder lock
/// before any write, and another holder ends it with nothing written.
#[tokio::test(start_paused = true)]
async fn a_run_that_found_no_line_table_takes_the_holder_before_it_writes() {
    let mut database = ScriptedDatabase {
        holder: VecDeque::from([HolderTake::NoLineTable, HolderTake::Taken]),
        ..advance_from_line_one()
    };
    let ended = run(&mut database).await;
    assert!(
        matches!(ended, Ok(UpgradeOutcome::Settled { .. })),
        "{ended:?}"
    );
    assert_eq!(
        database.calls[..4],
        [
            Call::TakeHolder,
            Call::CustomCodes,
            Call::ReadLine,
            Call::TakeHolder
        ]
    );

    let mut held = ScriptedDatabase {
        holder: VecDeque::from([
            HolderTake::NoLineTable,
            HolderTake::HeldElsewhere {
                requested_by: AdvanceRequester::NotRecorded,
            },
        ]),
        lines: VecDeque::from([settled(1)]),
        ..ScriptedDatabase::default()
    };
    assert!(matches!(
        run(&mut held).await,
        Err(UpgradeError::AdvanceInProgress { .. })
    ));
    assert_eq!(held.writes(), vec![]);
}

// ---------------------------------------------------------------------------
// Interruption points, each with the rerun that finishes the advance
// ---------------------------------------------------------------------------

/// A run cancelled before it started writes nothing and takes no lock.
#[tokio::test(start_paused = true)]
async fn a_run_cancelled_before_its_start_writes_nothing() {
    let cancel = CancellationToken::new();
    cancel.cancel();
    let mut database = advance_from_line_one();
    let ended = run_upgrade(&mut database, own(), slack(), &cancel).await;
    assert!(matches!(
        ended,
        Err(UpgradeError::Interrupted {
            at: AdvanceState::NothingWritten
        })
    ));
    assert_eq!(database.calls, vec![]);
}

/// Cancelled after the read of step 2, before the request: nothing written.
/// The rerun requests, drains and settles.
#[tokio::test(start_paused = true)]
async fn a_run_cancelled_before_the_request_writes_nothing_and_a_rerun_settles() {
    let cancel = CancellationToken::new();
    let mut database = ScriptedDatabase {
        cancel_after: Some((Call::ReadLine, cancel.clone())),
        ..advance_from_line_one()
    };
    let ended = run_upgrade(&mut database, own(), slack(), &cancel).await;
    assert!(matches!(
        ended,
        Err(UpgradeError::Interrupted {
            at: AdvanceState::NothingWritten
        })
    ));
    assert_eq!(database.writes(), vec![]);

    let mut rerun = advance_from_line_one();
    assert!(matches!(
        run(&mut rerun).await,
        Ok(UpgradeOutcome::Settled { .. })
    ));
}

/// Cancelled during the drain: the request stays. The rerun finds the
/// abandoned request of its line, drains and settles with no new request.
#[tokio::test(start_paused = true)]
async fn a_run_cancelled_in_the_drain_keeps_the_request_and_a_rerun_settles() {
    let cancel = CancellationToken::new();
    let mut database = ScriptedDatabase {
        waited: VecDeque::new(),
        waited_after: Some(read(vec![live_worker("w1")])),
        cancel_after: Some((Call::Waited, cancel.clone())),
        ..advance_from_line_one()
    };
    let ended = run_upgrade(&mut database, own(), slack(), &cancel).await;
    assert!(
        matches!(
            ended,
            Err(UpgradeError::Interrupted {
                at: AdvanceState::Draining { from, to }
            }) if from == line(1) && to == own()
        ),
        "{ended:?}"
    );
    assert_eq!(
        database.writes(),
        vec![Call::Request {
            from: line(1),
            to: own()
        }]
    );

    let mut rerun = ScriptedDatabase {
        lines: VecDeque::from([requested(1, 2), settled(2)]),
        requests: VecDeque::from([RequestAnswer::AlreadyRequested]),
        ..advance_from_line_one()
    };
    assert!(matches!(
        run(&mut rerun).await,
        Ok(UpgradeOutcome::Settled { .. })
    ));
    assert_eq!(
        rerun.writes(),
        vec![
            Call::Request {
                from: line(1),
                to: own()
            },
            Call::Begin,
            Call::Install
        ]
    );
}

/// Cancelled after `MIGRATING` committed, before the install: the state
/// stays `MIGRATING`. The rerun installs and settles.
#[tokio::test(start_paused = true)]
async fn a_run_cancelled_after_migrating_keeps_migrating_and_a_rerun_settles() {
    let cancel = CancellationToken::new();
    let mut database = ScriptedDatabase {
        cancel_after: Some((Call::Begin, cancel.clone())),
        ..advance_from_line_one()
    };
    let ended = run_upgrade(&mut database, own(), slack(), &cancel).await;
    assert!(
        matches!(
            ended,
            Err(UpgradeError::Interrupted {
                at: AdvanceState::Migrating { from, to }
            }) if from == line(1) && to == own()
        ),
        "{ended:?}"
    );
    assert_eq!(database.count(Call::Install), 0);

    let mut rerun = ScriptedDatabase {
        holder: VecDeque::from([HolderTake::Taken]),
        lines: VecDeque::from([migrating(1, 2), settled(2)]),
        installs: VecDeque::from([Ok(InstallRan::Migrations)]),
        ..ScriptedDatabase::default()
    };
    assert!(matches!(
        run(&mut rerun).await,
        Ok(UpgradeOutcome::Settled { .. })
    ));
}

/// Cancelled during the install: the install runs to its end and the run
/// settles; a cancel never cuts a migration transaction.
#[tokio::test(start_paused = true)]
async fn a_cancel_that_comes_during_the_install_does_not_interrupt_the_settle() {
    let cancel = CancellationToken::new();
    let mut database = ScriptedDatabase {
        cancel_after: Some((Call::Install, cancel.clone())),
        ..advance_from_line_one()
    };
    assert!(matches!(
        run_upgrade(&mut database, own(), slack(), &cancel).await,
        Ok(UpgradeOutcome::Settled { .. })
    ));
}

/// The paths with no line and at this build's line: a cancel before the
/// install writes nothing.
#[tokio::test(start_paused = true)]
async fn a_run_cancelled_before_a_first_or_same_line_install_writes_nothing() {
    let cancel = CancellationToken::new();
    let mut first = ScriptedDatabase {
        holder: VecDeque::from([HolderTake::NoLineTable]),
        lines: VecDeque::from([LineReading::NoSchema]),
        lineless: VecDeque::from([LinelessRead {
            workers: vec![],
            reach: WorkerListReach::Complete,
        }]),
        cancel_after: Some((Call::Lineless, cancel.clone())),
        ..ScriptedDatabase::default()
    };
    assert!(matches!(
        run_upgrade(&mut first, own(), slack(), &cancel).await,
        Err(UpgradeError::Interrupted {
            at: AdvanceState::NothingWritten
        })
    ));
    assert_eq!(first.writes(), vec![]);

    let cancel = CancellationToken::new();
    let mut same = ScriptedDatabase {
        holder: VecDeque::from([HolderTake::Taken]),
        lines: VecDeque::from([settled(2)]),
        cancel_after: Some((Call::ReadLine, cancel.clone())),
        ..ScriptedDatabase::default()
    };
    assert!(matches!(
        run_upgrade(&mut same, own(), slack(), &cancel).await,
        Err(UpgradeError::Interrupted {
            at: AdvanceState::NothingWritten
        })
    ));
    assert_eq!(same.writes(), vec![]);
}

// ---------------------------------------------------------------------------
// Pure decisions
// ---------------------------------------------------------------------------

#[test]
fn the_start_step_follows_every_stored_state() {
    let refused_newer = |reading: LineReading| match reading {
        LineReading::Stored { stage, .. } => StartStep::Stop(StartRefusal::Newer { stored: stage }),
        other => panic!("not a stored stage: {other:?}"),
    };
    for (reading, expected) in [
        (LineReading::NoSchema, StartStep::FirstLine),
        (LineReading::SchemaBeforeLine, StartStep::FirstLine),
        (
            LineReading::FirstUpgradeStopped { newest: 1010 },
            StartStep::FirstLine,
        ),
        (LineReading::NotSettled, StartStep::FirstLine),
        (settled(2), StartStep::SameLine),
        (settled(1), StartStep::Request { from: line(1) }),
        (settled(3), refused_newer(settled(3))),
        (requested(1, 2), StartStep::Drain { from: line(1) }),
        (requested(1, 3), StartStep::Withdraw { stale_to: line(3) }),
        (requested(2, 3), StartStep::Withdraw { stale_to: line(3) }),
        (requested(3, 4), refused_newer(requested(3, 4))),
        (migrating(1, 2), StartStep::Migrate { from: line(1) }),
        (
            migrating(1, 3),
            StartStep::Stop(StartRefusal::Conflict {
                migrating_to: line(3),
            }),
        ),
        (migrating(3, 4), refused_newer(migrating(3, 4))),
    ] {
        assert_eq!(start_step(reading, own()), expected, "{reading:?}");
    }
}

#[test]
fn the_upgrade_install_runs_on_no_line_its_own_line_and_its_own_migration_only() {
    for reading in [
        LineReading::NoSchema,
        LineReading::SchemaBeforeLine,
        LineReading::FirstUpgradeStopped { newest: 1011 },
        LineReading::NotSettled,
        settled(2),
    ] {
        assert_eq!(
            upgrade_settle_under_install_lock(reading, own()),
            InstallLineVerdict::Continue(ChainSettle::FirstLine(own())),
            "{reading:?}"
        );
    }
    assert_eq!(
        upgrade_settle_under_install_lock(migrating(1, 2), own()),
        InstallLineVerdict::Continue(ChainSettle::Advance(own()))
    );
    for reading in [
        settled(1),
        settled(3),
        requested(1, 2),
        migrating(1, 3),
        migrating(2, 3),
    ] {
        assert_eq!(
            upgrade_settle_under_install_lock(reading, own()),
            InstallLineVerdict::Changed,
            "{reading:?}"
        );
    }
}

/// The advance wait of a worker is one probe interval, its lock release
/// bound and its owner-gone span; it only grows over the workers seen. The
/// values of the fault profiles are pinned from the stop bounds of their
/// rows (`worker::stop_bounds::tests`).
#[test]
fn the_advance_wait_of_a_worker_is_a_probe_its_lock_release_bound_and_its_owner_gone_span() {
    let worker = |release_s: u64, regain_s: u64| WaitedWorker {
        worker_id: "w".to_owned(),
        record: WaitedRecord::Recorded {
            line: line(1),
            lock_release_bound: Duration::from_secs(release_s),
            regain_bound: Duration::from_secs(regain_s),
        },
        lock: LivenessLock::Held,
    };
    assert_eq!(
        worker_wait_bound(&worker(100, 25)),
        LIVENESS_PROBE_INTERVAL
            + Duration::from_secs(100)
            + Duration::from_secs(25)
            + OWNER_GONE_MARGIN
    );
    assert_eq!(
        worker_wait_bound(&lineless_live_worker("old")),
        LIVENESS_PROBE_INTERVAL + Duration::from_secs(60) + OWNER_GONE_MARGIN
    );
    let workers = [worker(100, 25), worker(400, 95)];
    assert_eq!(
        advance_wait_bound(Duration::ZERO, &workers),
        worker_wait_bound(&workers[1])
    );
    assert_eq!(
        advance_wait_bound(Duration::from_secs(1_000), &workers),
        Duration::from_secs(1_000)
    );
}

/// The observation slack: two probe intervals and one caller work bound.
#[test]
fn the_observation_slack_is_two_probes_and_one_caller_bound() {
    assert_eq!(
        drain_observation_slack(Duration::from_secs(30)),
        Duration::from_secs(40)
    );
}

/// A pool that admits fewer than two batch checkouts cannot hold the
/// advance and the install at once.
#[test]
fn a_session_pool_below_two_connections_is_refused() {
    assert!(matches!(
        sessions_admitted(1),
        Err(UpgradeError::SessionPoolTooSmall {
            sessions: 1,
            required: UPGRADE_SESSIONS
        })
    ));
    assert!(sessions_admitted(UPGRADE_SESSIONS).is_ok());
}

/// A recorded bound is above zero and at most the ceiling.
#[test]
fn a_recorded_bound_above_the_ceiling_is_refused() {
    let ceiling_ms = i64::try_from(RECORDED_BOUND_CEILING.as_millis()).expect("fits i64");
    assert_eq!(recorded_bound(ceiling_ms), Ok(RECORDED_BOUND_CEILING));
    assert_eq!(recorded_bound(1), Ok(Duration::from_millis(1)));
    for refused in [0, -1, ceiling_ms + 1, i64::MAX] {
        assert!(recorded_bound(refused).is_err(), "{refused}");
    }
}

/// A worker seen free whose row is gone at the next read (the sweep of
/// ended rows) is waited until its owner-gone span passed.
#[test]
fn a_free_worker_whose_row_is_gone_is_waited_its_span() {
    let mut ledger = DrainLedger::default();
    let start = Instant::now();
    let span = Duration::from_secs(25) + OWNER_GONE_MARGIN;
    let at = |offset: Duration| start + offset;
    assert_eq!(
        ledger.judge(
            &read(vec![gone_worker("w1")]),
            at(Duration::ZERO),
            at(Duration::ZERO)
        ),
        DrainVerdict::Waiting
    );
    let five = Duration::from_secs(5);
    assert_eq!(
        ledger.judge(&read(vec![]), at(five), at(five)),
        DrainVerdict::Waiting
    );
    assert_eq!(
        ledger.judge(&read(vec![]), at(span), at(span)),
        DrainVerdict::Drained
    );
}

/// A free worker that does not fit the memory of the drain keeps the drain
/// from ending until its span passed.
#[test]
fn a_free_worker_left_out_of_a_full_ledger_is_waited_its_span() {
    let mut ledger = DrainLedger::default();
    let start = Instant::now();
    let span = Duration::from_secs(25) + OWNER_GONE_MARGIN;
    let at = |offset: Duration| start + offset;
    // The cap of workers with the span of a 25 s regain bound, then one
    // with no recorded bound (span 60 s + 15 s), which does not fit.
    let mut full: Vec<WaitedWorker> = (0..DRAIN_LEDGER_CAP)
        .map(|index| gone_worker(&format!("w{index:05}")))
        .collect();
    full.push(WaitedWorker {
        lock: LivenessLock::Free,
        ..lineless_live_worker("z-left-out")
    });
    let left_out_span = Duration::from_secs(60) + OWNER_GONE_MARGIN;
    assert_eq!(
        ledger.judge(
            &WaitedRead {
                workers: full,
                reach: WorkerListReach::Complete,
            },
            at(Duration::ZERO),
            at(Duration::ZERO),
        ),
        DrainVerdict::Waiting
    );
    assert_eq!(
        ledger.judge(&read(vec![]), at(span), at(span)),
        DrainVerdict::Waiting
    );
    assert_eq!(
        ledger.judge(&read(vec![]), at(left_out_span), at(left_out_span)),
        DrainVerdict::Drained
    );
}

/// A worker seen live forgets its free reads: its span counts again from
/// its next free read.
#[test]
fn a_held_read_restarts_the_owner_gone_span_of_a_worker() {
    let mut ledger = DrainLedger::default();
    let start = Instant::now();
    let span = Duration::from_secs(25) + OWNER_GONE_MARGIN;
    let at = |offset: Duration| start + offset;
    assert_eq!(
        ledger.judge(
            &read(vec![gone_worker("w1")]),
            at(Duration::ZERO),
            at(Duration::ZERO)
        ),
        DrainVerdict::Waiting
    );
    assert_eq!(
        ledger.judge(&read(vec![live_worker("w1")]), at(span), at(span)),
        DrainVerdict::Waiting
    );
    assert_eq!(
        ledger.judge(&read(vec![gone_worker("w1")]), at(span * 2), at(span * 2)),
        DrainVerdict::Waiting
    );
    assert_eq!(
        ledger.judge(&read(vec![gone_worker("w1")]), at(span * 3), at(span * 3)),
        DrainVerdict::Drained
    );
}

#[test]
fn each_answer_text_is_its_answer_and_an_unknown_one_is_refused() {
    for (text, answer) in [
        ("REQUESTED", RequestAnswer::Requested),
        ("ALREADY_REQUESTED", RequestAnswer::AlreadyRequested),
        ("NOT_SETTLED_AT_FROM", RequestAnswer::NotSettledAtFrom),
    ] {
        assert_eq!(RequestAnswer::decode(text), Ok(answer));
    }
    assert!(RequestAnswer::decode("MIGRATING").is_err());
    for (text, answer) in [
        ("MIGRATING", BeginAnswer::Migrating),
        ("WORKERS_LIVE", BeginAnswer::WorkersLive),
        ("NOT_REQUESTED", BeginAnswer::NotRequested),
        ("OTHER_TARGET", BeginAnswer::OtherTarget),
    ] {
        assert_eq!(BeginAnswer::decode(text), Ok(answer));
    }
    assert!(BeginAnswer::decode("LOCK_WAIT_MET").is_err());
    for (text, answer) in [
        ("SETTLED", AdvanceSettle::Settled),
        ("NOT_MIGRATING", AdvanceSettle::NotMigrating),
        ("OTHER_TARGET", AdvanceSettle::OtherTarget),
    ] {
        assert_eq!(AdvanceSettle::decode(text), Ok(answer));
    }
    assert!(AdvanceSettle::decode("WITHDRAWN").is_err());
}

/// The report: an outcome is `Done` (exit 0) and an error `Refused` (exit
/// 1), each with its name first.
#[test]
fn the_report_names_the_outcome_and_splits_success_from_refusal() {
    let report = upgrade_report(&Ok(UpgradeOutcome::Settled {
        from: line(1),
        to: line(2),
    }));
    assert_eq!(
        report,
        UpgradeReport::Done {
            outcome: "SETTLED",
            text: "horsies upgrade: SETTLED: the database advanced from release line 1 to 2"
                .to_owned(),
        }
    );
    let report = upgrade_report(&Err(UpgradeError::Interrupted {
        at: AdvanceState::Draining {
            from: line(1),
            to: line(2),
        },
    }));
    match report {
        UpgradeReport::Refused { outcome, text } => {
            assert_eq!(outcome, "INTERRUPTED");
            assert!(text.starts_with("horsies upgrade: INTERRUPTED: "), "{text}");
            assert!(
                text.contains("the advance request from release line 1 to 2 stays"),
                "{text}"
            );
        }
        other => panic!("an error is refused: {other:?}"),
    }
    for outcome in [
        UpgradeOutcome::FirstLineSettled { line: line(2) },
        UpgradeOutcome::AlreadySettled { line: line(2) },
    ] {
        assert!(matches!(
            upgrade_report(&Ok(outcome)),
            UpgradeReport::Done { .. }
        ));
    }
}

/// An older worker withdrew the abandoned request between the run's read and
/// its request again: the request reads `SETTLED` at `from` under its row
/// lock and writes a new request (`REQUESTED`); the run drains on it.
#[tokio::test(start_paused = true)]
async fn a_request_withdrawn_before_the_run_holds_it_again_is_requested_again_and_drained() {
    let mut database = ScriptedDatabase {
        lines: VecDeque::from([requested(1, 2), settled(2)]),
        requests: VecDeque::from([RequestAnswer::Requested]),
        ..advance_from_line_one()
    };
    let ended = run(&mut database).await;
    assert!(
        matches!(ended, Ok(UpgradeOutcome::Settled { .. })),
        "{ended:?}"
    );
    assert_eq!(
        database.writes(),
        vec![
            Call::Request {
                from: line(1),
                to: own()
            },
            Call::Begin,
            Call::Install,
        ]
    );
}

// ---------------------------------------------------------------------------
// The record of a refused advance migration
// ---------------------------------------------------------------------------

/// A refused migration of a test: migration 1024, unique violation.
fn refused_migration() -> MigrationFailure {
    MigrationFailure::of_stored(
        1024,
        crate::SqlStateCode::parse("23505").expect("a SQLSTATE"),
        "a test refusal".to_owned(),
    )
}

/// An install that the server refused for good: the error of the install.
fn refused_install() -> InstallFailure {
    InstallFailure::MigrationRefused {
        failure: refused_migration(),
        cause: BrokerError::ReleaseLineChanged,
    }
}

/// A migration that the server refused with a permanent SQLSTATE in step 5
/// is recorded on the stored line before the run ends with the install's
/// error.
#[tokio::test(start_paused = true)]
async fn a_refused_advance_migration_is_recorded_and_the_run_ends_with_the_install_error() {
    let mut database = ScriptedDatabase {
        installs: VecDeque::from([Err(refused_install())]),
        records: VecDeque::from([RecordAnswer::Recorded]),
        ..advance_from_line_one()
    };
    let ended = run(&mut database).await;
    assert!(
        matches!(ended, Err(UpgradeError::InstallFailed { .. })),
        "{ended:?}"
    );
    assert_eq!(database.recorded, vec![refused_migration()]);
    assert_eq!(
        database.writes().last(),
        Some(&Call::RecordFailure),
        "the record is the last write"
    );
}

/// An install that fails for a cause that may clear records nothing.
#[tokio::test(start_paused = true)]
async fn an_install_failure_that_may_clear_records_nothing() {
    let mut database = ScriptedDatabase {
        installs: VecDeque::from([Err(InstallFailure::LineChanged)]),
        ..advance_from_line_one()
    };
    assert!(matches!(
        run(&mut database).await,
        Err(UpgradeError::LineChanged)
    ));
    assert_eq!(database.count(Call::RecordFailure), 0);
}

/// Each answer text of the record is its answer; another text is refused.
#[test]
fn each_record_answer_text_is_its_answer() {
    assert_eq!(RecordAnswer::decode("RECORDED"), Ok(RecordAnswer::Recorded));
    assert_eq!(
        RecordAnswer::decode("NOT_MIGRATING"),
        Ok(RecordAnswer::NotMigrating)
    );
    assert_eq!(
        RecordAnswer::decode("OTHER_TARGET"),
        Ok(RecordAnswer::OtherTarget)
    );
    assert!(RecordAnswer::decode("RECORDED_TWICE").is_err());
}

/// The text of a refusal is cut to the column bound, by characters.
#[test]
fn a_refused_migration_keeps_its_sqlstate_and_at_most_the_column_bound_of_text() {
    let sqlstate = crate::SqlStateCode::parse("23505").expect("a SQLSTATE");
    let long = "é".repeat(MIGRATION_FAILURE_TEXT_MAX_CHARS + 10);
    let failure = MigrationFailure::of_refusal(1024, sqlstate, &long);
    assert_eq!(failure.version(), 1024);
    assert_eq!(failure.sqlstate(), sqlstate);
    assert_eq!(
        failure.failure().chars().count(),
        MIGRATION_FAILURE_TEXT_MAX_CHARS
    );
}

// ---------------------------------------------------------------------------
// A worker finishes an advance to its own line with no holder
// ---------------------------------------------------------------------------

/// `MIGRATING` to this line under the holder lock and no recorded failure:
/// the finish runs step 5, and the settle alone when no migration was
/// pending.
#[tokio::test]
async fn a_worker_finishes_an_advance_with_no_pending_migration_by_the_settle_alone() {
    let mut database = ScriptedDatabase {
        holder: VecDeque::from([HolderTake::Taken]),
        lines: VecDeque::from([migrating(1, 2), migrating(1, 2)]),
        failure_reads: VecDeque::from([MigrationFailureRecord::NotRecorded]),
        installs: VecDeque::from([Ok(InstallRan::NoMigration)]),
        settles: VecDeque::from([AdvanceSettle::Settled]),
        ..ScriptedDatabase::default()
    };
    assert_eq!(
        finish_advance(&mut database, own()).await.unwrap(),
        FinishEnd::Finished
    );
    assert_eq!(database.writes(), vec![Call::Install, Call::Settle]);
}

/// The install applies the pending migrations and settles in the last one.
#[tokio::test]
async fn a_worker_finishes_an_advance_with_pending_migrations_by_the_install() {
    let mut database = ScriptedDatabase {
        holder: VecDeque::from([HolderTake::Taken]),
        lines: VecDeque::from([migrating(1, 2), settled(2)]),
        failure_reads: VecDeque::from([MigrationFailureRecord::NotRecorded]),
        installs: VecDeque::from([Ok(InstallRan::Migrations)]),
        ..ScriptedDatabase::default()
    };
    assert_eq!(
        finish_advance(&mut database, own()).await.unwrap(),
        FinishEnd::Finished
    );
    assert_eq!(database.writes(), vec![Call::Install]);
}

/// Another session holds the advance: the finish writes nothing.
#[tokio::test]
async fn a_worker_writes_nothing_while_another_session_holds_the_advance() {
    let mut database = ScriptedDatabase {
        holder: VecDeque::from([HolderTake::HeldElsewhere {
            requested_by: AdvanceRequester::NotRecorded,
        }]),
        ..ScriptedDatabase::default()
    };
    assert_eq!(
        finish_advance(&mut database, own()).await.unwrap(),
        FinishEnd::HolderLive
    );
    assert!(database.writes().is_empty());
}

/// A recorded refused migration stops the finish before any install: no
/// DDL runs again.
#[tokio::test]
async fn a_recorded_refused_migration_stops_the_finish_before_any_install() {
    let failed_at = chrono::Utc::now();
    let mut database = ScriptedDatabase {
        holder: VecDeque::from([HolderTake::Taken]),
        lines: VecDeque::from([migrating(1, 2)]),
        failure_reads: VecDeque::from([MigrationFailureRecord::Recorded {
            failed_at,
            failure: refused_migration(),
        }]),
        ..ScriptedDatabase::default()
    };
    assert_eq!(
        finish_advance(&mut database, own()).await.unwrap(),
        FinishEnd::FailureRecorded {
            failed_at,
            failure: refused_migration(),
        }
    );
    assert!(database.writes().is_empty());
}

/// The line under the holder lock: settled at this line (another process
/// finished) is `SettledBefore` with no write (the worker's plain install
/// follows, `PostgresBroker::install_after_admission`); any other line is a
/// change.
#[tokio::test]
async fn the_line_under_the_holder_lock_decides_settled_before_or_changed() {
    let mut finished = ScriptedDatabase {
        holder: VecDeque::from([HolderTake::Taken]),
        lines: VecDeque::from([settled(2)]),
        ..ScriptedDatabase::default()
    };
    assert_eq!(
        finish_advance(&mut finished, own()).await.unwrap(),
        FinishEnd::SettledBefore
    );
    assert!(finished.writes().is_empty());
    for reading in [requested(1, 2), migrating(1, 3), settled(1)] {
        let mut changed = ScriptedDatabase {
            holder: VecDeque::from([HolderTake::Taken]),
            lines: VecDeque::from([reading]),
            ..ScriptedDatabase::default()
        };
        assert!(
            matches!(
                finish_advance(&mut changed, own()).await,
                Err(FinishError::LineChanged)
            ),
            "{reading:?}"
        );
        assert!(changed.writes().is_empty(), "{reading:?}");
    }
}

/// A worker's finish whose migration the server refused for good records
/// it, so the next worker stops before the install.
#[tokio::test]
async fn a_worker_whose_finish_meets_a_refused_migration_records_it() {
    let mut database = ScriptedDatabase {
        holder: VecDeque::from([HolderTake::Taken]),
        lines: VecDeque::from([migrating(1, 2)]),
        failure_reads: VecDeque::from([MigrationFailureRecord::NotRecorded]),
        installs: VecDeque::from([Err(refused_install())]),
        records: VecDeque::from([RecordAnswer::Recorded]),
        ..ScriptedDatabase::default()
    };
    assert!(matches!(
        finish_advance(&mut database, own()).await,
        Err(FinishError::InstallFailed { .. })
    ));
    assert_eq!(database.recorded, vec![refused_migration()]);
}

/// Each failed install of a finish is a closed error of the finish: a
/// database with no release line under the install lock (the line row or
/// table went away after the read under the holder lock) and a line that
/// changed are `LineChanged`; an exhausted lock wait keeps its version; any
/// other failure is `InstallFailed`. A finish never panics on them.
#[tokio::test]
async fn each_failed_install_of_a_finish_is_a_closed_finish_error() {
    let finish_with = |failure: InstallFailure| ScriptedDatabase {
        holder: VecDeque::from([HolderTake::Taken]),
        lines: VecDeque::from([migrating(1, 2)]),
        failure_reads: VecDeque::from([MigrationFailureRecord::NotRecorded]),
        installs: VecDeque::from([Err(failure)]),
        ..ScriptedDatabase::default()
    };
    let mut pre_line = finish_with(InstallFailure::PreLineWorkersLive {
        workers: vec!["w1".to_owned()],
        reach: WorkerListReach::Complete,
    });
    assert!(matches!(
        finish_advance(&mut pre_line, own()).await,
        Err(FinishError::LineChanged)
    ));
    let mut changed = finish_with(InstallFailure::LineChanged);
    assert!(matches!(
        finish_advance(&mut changed, own()).await,
        Err(FinishError::LineChanged)
    ));
    let mut lock_wait = finish_with(InstallFailure::LockWaitExhausted {
        version: 1024,
        lock_wait: Duration::from_secs(30),
        failure: crate::db::StatementFailure::NotSent {
            statement: "migration_1024",
            cause: crate::db::NotSentCause::ConnectionClosed,
        },
    });
    assert!(matches!(
        finish_advance(&mut lock_wait, own()).await,
        Err(FinishError::LockWaitExhausted { version: 1024, .. })
    ));
    let mut failed = finish_with(InstallFailure::Failed {
        cause: BrokerError::ReleaseLineChanged,
    });
    assert!(matches!(
        finish_advance(&mut failed, own()).await,
        Err(FinishError::InstallFailed { .. })
    ));
}

// ---------------------------------------------------------------------------
// horsies upgrade --withdraw
// ---------------------------------------------------------------------------

/// A request that no run holds is withdrawn at once.
#[tokio::test]
async fn the_withdraw_withdraws_a_request_that_no_run_holds() {
    let mut database = ScriptedDatabase {
        lines: VecDeque::from([requested(1, 2)]),
        withdraws: VecDeque::from([WithdrawAnswer::Withdrawn]),
        ..ScriptedDatabase::default()
    };
    assert_eq!(
        withdraw_advance(&mut database).await.unwrap(),
        AdvanceWithdrawn {
            from: line(1),
            to: own()
        }
    );
    assert_eq!(database.writes(), vec![Call::Withdraw { to: own() }]);
}

/// No request: nothing to withdraw, and nothing is written.
#[tokio::test]
async fn the_withdraw_of_a_database_with_no_request_writes_nothing() {
    for reading in [
        settled(1),
        LineReading::NotSettled,
        LineReading::NoSchema,
        LineReading::SchemaBeforeLine,
    ] {
        let mut database = ScriptedDatabase {
            lines: VecDeque::from([reading]),
            ..ScriptedDatabase::default()
        };
        assert!(
            matches!(
                withdraw_advance(&mut database).await,
                Err(WithdrawError::NotRequested { stored }) if stored == reading.stored_line()
            ),
            "{reading:?}"
        );
        assert!(database.writes().is_empty(), "{reading:?}");
    }
}

/// A migrating advance is never withdrawn: from the read, and from a
/// withdraw that found the migrations started after the read.
#[tokio::test]
async fn the_withdraw_never_withdraws_a_migrating_advance() {
    let mut read_migrating = ScriptedDatabase {
        lines: VecDeque::from([migrating(1, 2)]),
        ..ScriptedDatabase::default()
    };
    assert!(matches!(
        withdraw_advance(&mut read_migrating).await,
        Err(WithdrawError::MigrationStarted { from, to }) if from == line(1) && to == own()
    ));
    assert!(read_migrating.writes().is_empty());
    let mut started_after = ScriptedDatabase {
        lines: VecDeque::from([requested(1, 2)]),
        withdraws: VecDeque::from([WithdrawAnswer::MigrationStarted]),
        ..ScriptedDatabase::default()
    };
    assert!(matches!(
        withdraw_advance(&mut started_after).await,
        Err(WithdrawError::MigrationStarted { .. })
    ));
}

/// A request that a running `horsies upgrade` holds is not withdrawn: the
/// error names its requester. A holder that ended between the withdraw and
/// the try is a changed line.
#[tokio::test]
async fn the_withdraw_never_withdraws_a_held_request() {
    let mut held = ScriptedDatabase {
        lines: VecDeque::from([requested(1, 2)]),
        withdraws: VecDeque::from([WithdrawAnswer::HolderLive]),
        holder: VecDeque::from([HolderTake::HeldElsewhere {
            requested_by: AdvanceRequester::Recorded("host pid 7".to_owned()),
        }]),
        ..ScriptedDatabase::default()
    };
    assert!(matches!(
        withdraw_advance(&mut held).await,
        Err(WithdrawError::AdvanceInProgress {
            requested_by: AdvanceRequester::Recorded(run)
        }) if run == "host pid 7"
    ));
    let mut ended_between = ScriptedDatabase {
        lines: VecDeque::from([requested(1, 2)]),
        withdraws: VecDeque::from([WithdrawAnswer::HolderLive]),
        holder: VecDeque::from([HolderTake::Taken]),
        ..ScriptedDatabase::default()
    };
    assert!(matches!(
        withdraw_advance(&mut ended_between).await,
        Err(WithdrawError::LineChanged)
    ));
}

/// The request changed between the read and the withdraw.
#[tokio::test]
async fn the_withdraw_of_a_request_that_changed_after_the_read_is_a_changed_line() {
    let mut database = ScriptedDatabase {
        lines: VecDeque::from([requested(1, 2)]),
        withdraws: VecDeque::from([WithdrawAnswer::NotRequested]),
        ..ScriptedDatabase::default()
    };
    assert!(matches!(
        withdraw_advance(&mut database).await,
        Err(WithdrawError::LineChanged)
    ));
}

/// The report of a withdraw: `WITHDRAWN` on stdout, every error refused
/// with its name.
#[test]
fn the_withdraw_report_names_the_outcome_and_splits_success_from_refusal() {
    let done = withdraw_report(&Ok(AdvanceWithdrawn {
        from: line(1),
        to: own(),
    }));
    assert!(
        matches!(&done, UpgradeReport::Done { outcome: "WITHDRAWN", text }
            if text.contains("the database stays at release line 1")),
        "{done:?}"
    );
    let refused = withdraw_report(&Err(WithdrawError::MigrationStarted {
        from: line(1),
        to: own(),
    }));
    assert!(
        matches!(&refused, UpgradeReport::Refused { outcome: "MIGRATION_STARTED", text }
            if text.contains("never withdrawn")),
        "{refused:?}"
    );
}

/// The install failure of a run: a statement of a migration transaction
/// that the server refused with a permanent SQLSTATE is a refused migration,
/// with the version that the install error carries and the SQLSTATE; a
/// transient refusal in a migration transaction, and a permanent refusal
/// outside one, are not.
#[tokio::test]
async fn an_install_refused_in_a_migration_transaction_for_good_is_a_refused_migration() {
    use crate::broker::migrations::SchemaInstallError;
    use crate::db::{RefusalCause, StatementFailure};
    let unique = crate::test_support::raised_server_error("23505", "test refusal").await;
    let lock_wait = crate::test_support::raised_server_error("55P03", "test refusal").await;
    let refusal = |error: &tokio_postgres::error::DbError| StatementFailure::StatementRefused {
        statement: "publish_history_readers",
        cause: RefusalCause::Server(Box::new(error.clone())),
    };
    let in_migration = |error: &tokio_postgres::error::DbError| SchemaInstallError::InMigration {
        version: 1024,
        failure: refusal(error),
    };

    match super::database::install_failure(in_migration(&unique)) {
        InstallFailure::MigrationRefused { failure, .. } => {
            assert_eq!(failure.version(), 1024);
            assert_eq!(failure.sqlstate().as_str(), "23505");
            assert!(failure.failure().contains("test refusal"), "{failure}");
        }
        other => panic!("expected a refused migration, got {other:?}"),
    }
    for error in [
        in_migration(&lock_wait),
        SchemaInstallError::Statement(refusal(&unique)),
    ] {
        assert!(
            matches!(
                super::database::install_failure(error),
                InstallFailure::Failed { .. }
            ),
            "not a refused migration"
        );
    }
}

/// The refusal of the statement of a transition with SQLSTATE `code`.
async fn transition_refusal(code: &str) -> crate::db::StatementFailure {
    crate::db::StatementFailure::StatementRefused {
        statement: "begin_line_migration",
        cause: crate::db::RefusalCause::Server(Box::new(
            crate::test_support::raised_server_error(code, "test refusal").await,
        )),
    }
}

/// The lock wait of a transition with a caller work bound of 30 s.
fn transition_lock_wait() -> crate::broker::migrations::MigrationLockWait {
    crate::broker::migrations::exclusive_lock_wait(Duration::from_secs(30))
}

/// The SQLSTATE of a refused statement; `None` for another failure.
fn refused_code(failure: &crate::db::StatementFailure) -> Option<String> {
    match failure {
        crate::db::StatementFailure::StatementRefused { cause, .. } => {
            Some(cause.server_error().code().code().to_owned())
        }
        crate::db::StatementFailure::NotSent { .. }
        | crate::db::StatementFailure::OutcomeUnknown { .. } => None,
    }
}

/// A transition that met its lock wait (55P03) and rolled back is a lock
/// wait met with its lock wait: the session stays the holder session.
#[tokio::test]
async fn a_transition_lock_wait_that_rolled_back_is_a_lock_wait_met() {
    let lock_wait = transition_lock_wait();
    let ended = super::database::failed_transition_end(
        transition_refusal("55P03").await,
        lock_wait,
        crate::db::RollbackOutcome::RolledBack,
    );
    match ended {
        Ok(super::database::TransitionEnd::LockWaitMet {
            failure,
            lock_wait: met,
        }) => {
            assert_eq!(met, lock_wait);
            assert_eq!(refused_code(&failure).as_deref(), Some("55P03"));
        }
        other => panic!("expected a lock wait met, got {other:?}"),
    }
}

/// A transition that met its lock wait and whose `ROLLBACK` failed lost its
/// session: the transition fails with the failure of the `ROLLBACK`, not
/// with a lock wait met.
#[tokio::test]
async fn a_transition_lock_wait_whose_rollback_failed_is_the_failure_of_the_rollback() {
    let rollback = crate::db::StatementFailure::NotSent {
        statement: "rollback",
        cause: crate::db::NotSentCause::ConnectionDiscarded,
    };
    let ended = super::database::failed_transition_end(
        transition_refusal("55P03").await,
        transition_lock_wait(),
        crate::db::RollbackOutcome::ConnectionDiscarded(crate::db::DiscardReason::RollbackFailed(
            rollback,
        )),
    );
    assert!(
        matches!(
            ended,
            Err(PortFailure::Statement(
                crate::db::StatementFailure::NotSent {
                    statement: "rollback",
                    cause: crate::db::NotSentCause::ConnectionDiscarded,
                }
            ))
        ),
        "{ended:?}"
    );
}

/// A transition whose statement failed for another cause fails with that
/// failure, whatever its `ROLLBACK` did.
#[tokio::test]
async fn a_transition_failure_other_than_a_lock_wait_is_that_failure() {
    let refused = super::database::failed_transition_end(
        transition_refusal("23505").await,
        transition_lock_wait(),
        crate::db::RollbackOutcome::RolledBack,
    );
    match refused {
        Err(PortFailure::Statement(failure)) => {
            assert_eq!(refused_code(&failure).as_deref(), Some("23505"));
        }
        other => panic!("expected the refusal, got {other:?}"),
    }
    let cut = super::database::failed_transition_end(
        crate::db::StatementFailure::NotSent {
            statement: "begin_line_migration",
            cause: crate::db::NotSentCause::ConnectionDiscarded,
        },
        transition_lock_wait(),
        crate::db::RollbackOutcome::ConnectionDiscarded(crate::db::DiscardReason::EarlierFailure),
    );
    assert!(
        matches!(
            cut,
            Err(PortFailure::Statement(
                crate::db::StatementFailure::NotSent {
                    statement: "begin_line_migration",
                    ..
                }
            ))
        ),
        "{cut:?}"
    );
}

/// A worker whose session pool admits fewer batch checkouts than the finish
/// holds at once (the holder session and the install session) does not
/// finish the advance: it is refused as not yet advanced before it connects.
#[tokio::test]
async fn a_worker_with_a_session_pool_below_two_connections_does_not_finish_the_advance() {
    let pool = crate::broker::pools::session_core_pool_for_test_url(
        "postgresql://horsies@127.0.0.1:1/horsies",
        1,
    );
    let refused = super::database::finish_abandoned_advance(
        &pool,
        crate::broker::client_family::ClientFamily::Rust,
        crate::broker::core_rows::StatementLog::Off,
        line(1),
    )
    .await;
    pool.close();

    match refused {
        Err(BrokerError::ReleaseLine(ReleaseLineRefusal::NotYetAdvanced {
            stored: StoredLine::Stage(LineStage::Migrating { from, to }),
            own_line,
        })) => {
            assert_eq!(from, line(1));
            assert_eq!(to, crate::broker::release_line::RELEASE_LINE);
            assert_eq!(own_line, crate::broker::release_line::RELEASE_LINE);
        }
        other => panic!("expected the refusal of a small pool, got {other:?}"),
    }
}

/// A worker whose session pool admits fewer batch checkouts than the finish
/// needs reads the failure record before it is refused: a recorded failure
/// of the advance is `ReleaseLineMigrationFailed`, as for a pool that
/// admits the finish.
#[tokio::test]
async fn a_worker_with_a_small_session_pool_names_a_recorded_failure_of_the_advance() {
    let pool = crate::test_support::migrated_pool().await;
    crate::test_support::migrating_to_this_build_behind_the_fence(&pool).await;
    crate::test_support::record_the_refused_migration(&pool).await;
    let small = crate::broker::pools::session_core_pool_for_test_url(pool.url(), 1);
    let from = line(crate::broker::release_line::RELEASE_LINE.as_sql() - 1);

    let refused = super::database::finish_abandoned_advance(
        &small,
        crate::broker::client_family::ClientFamily::Rust,
        crate::broker::core_rows::StatementLog::Off,
        from,
    )
    .await;
    small.close();

    match refused {
        Err(BrokerError::ReleaseLineMigrationFailed(failed)) => {
            assert_eq!(failed.from, from);
            assert_eq!(failed.to, crate::broker::release_line::RELEASE_LINE);
            assert_eq!(failed.version, 1024);
        }
        other => panic!("expected the recorded failure, got {other:?}"),
    }
}
