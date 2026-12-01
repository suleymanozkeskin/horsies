//! `horsies upgrade` on a scripted database: one test per step and per
//! outcome of the catalog, one per interruption point with the rerun that
//! finishes the advance, and the pure decisions. The tests run with the
//! tokio clock paused, so the drain waits take no wall time.

use std::collections::VecDeque;
use std::time::Duration;

use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::run::{run_upgrade, UpgradePort};
use super::*;
use crate::broker::migrations::AdvanceSettle;
use crate::broker::release_line::boot::{AdvanceHolder, WithdrawAnswer};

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
    Lineless,
    Request { from: ReleaseLine, to: ReleaseLine },
    Withdraw { to: ReleaseLine },
    Waited,
    Begin,
    Install,
    Settle,
}

impl Call {
    /// Whether the step writes to the database.
    fn writes(self) -> bool {
        match self {
            Self::Request { .. }
            | Self::Withdraw { .. }
            | Self::Begin
            | Self::Install
            | Self::Settle => true,
            Self::TakeHolder
            | Self::ReleaseHolder
            | Self::ReadLine
            | Self::Lineless
            | Self::Waited => false,
        }
    }
}

/// A database that answers each step from its script, in order. A step
/// with no scripted answer is a defect of the test and panics.
#[derive(Default)]
struct ScriptedDatabase {
    holder: VecDeque<HolderTake>,
    lines: VecDeque<LineReading>,
    lineless: VecDeque<LinelessRead>,
    requests: VecDeque<RequestAnswer>,
    withdraws: VecDeque<WithdrawAnswer>,
    waited: VecDeque<WaitedRead>,
    /// The read that repeats once `waited` is empty.
    waited_after: Option<WaitedRead>,
    begins: VecDeque<BeginAnswer>,
    installs: VecDeque<Result<(), UpgradeError>>,
    settles: VecDeque<AdvanceSettle>,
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
    async fn take_holder(&mut self) -> Result<HolderTake, UpgradeError> {
        self.record(Call::TakeHolder);
        Ok(next(&mut self.holder, "take_holder"))
    }

    async fn release_holder(&mut self) -> Result<(), UpgradeError> {
        self.record(Call::ReleaseHolder);
        Ok(())
    }

    async fn read_line(&mut self) -> Result<LineReading, UpgradeError> {
        self.record(Call::ReadLine);
        Ok(next(&mut self.lines, "read_line"))
    }

    async fn lineless_workers(&mut self) -> Result<LinelessRead, UpgradeError> {
        self.record(Call::Lineless);
        Ok(next(&mut self.lineless, "lineless_workers"))
    }

    async fn request_advance(
        &mut self,
        from: ReleaseLine,
        to: ReleaseLine,
    ) -> Result<RequestAnswer, UpgradeError> {
        self.record(Call::Request { from, to });
        Ok(next(&mut self.requests, "request_advance"))
    }

    async fn withdraw(&mut self, to: ReleaseLine) -> Result<WithdrawAnswer, UpgradeError> {
        self.record(Call::Withdraw { to });
        Ok(next(&mut self.withdraws, "withdraw"))
    }

    async fn waited_workers(&mut self, _line: ReleaseLine) -> Result<WaitedRead, UpgradeError> {
        self.record(Call::Waited);
        match (self.waited.pop_front(), &self.waited_after) {
            (Some(read), _) => Ok(read),
            (None, Some(read)) => Ok(read.clone()),
            (None, None) => panic!("the script has no answer for waited_workers"),
        }
    }

    async fn begin_migration(&mut self, _to: ReleaseLine) -> Result<BeginAnswer, UpgradeError> {
        self.record(Call::Begin);
        Ok(next(&mut self.begins, "begin_migration"))
    }

    async fn install(&mut self) -> Result<(), UpgradeError> {
        self.record(Call::Install);
        next(&mut self.installs, "install")
    }

    async fn settle_alone(&mut self, _to: ReleaseLine) -> Result<AdvanceSettle, UpgradeError> {
        self.record(Call::Settle);
        Ok(next(&mut self.settles, "settle_alone"))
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
        installs: VecDeque::from([Ok(())]),
        ..ScriptedDatabase::default()
    }
}

async fn run(database: &mut ScriptedDatabase) -> Result<UpgradeOutcome, UpgradeError> {
    run_upgrade(database, own(), &CancellationToken::new()).await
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

// ---------------------------------------------------------------------------
// Step 2: no release line
// ---------------------------------------------------------------------------

/// An empty database (no line table, no bookkeeping table) with no live
/// worker: the install settles the first line.
#[tokio::test(start_paused = true)]
async fn an_empty_database_with_no_live_worker_installs_and_settles_the_first_line() {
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
            installs: VecDeque::from([Ok(())]),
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
            Err(UpgradeError::WorkersWithoutReleaseLine { workers, reach: WorkerListReach::Complete })
                if workers == &vec!["worker-0.8.2".to_owned()]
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
        installs: VecDeque::from([Ok(())]),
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
        installs: VecDeque::from([Ok(())]),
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
            matches!(ended, Err(UpgradeError::ReleaseLineNewer { own: build, .. }) if build == own()),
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
            matches!(ended, Err(UpgradeError::AdvanceConflict { migrating_to, own: build })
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
        settles: VecDeque::from([AdvanceSettle::NotMigrating]),
        ..advance_from_line_one()
    };
    assert!(matches!(
        run(&mut database).await,
        Err(UpgradeError::LineChanged)
    ));
}

/// An abandoned request of this build's line: the drain continues, and no
/// second request is written.
#[tokio::test(start_paused = true)]
async fn an_abandoned_request_of_this_line_continues_the_drain() {
    let mut database = ScriptedDatabase {
        lines: VecDeque::from([requested(1, 2), settled(2)]),
        requests: VecDeque::new(),
        ..advance_from_line_one()
    };
    let ended = run(&mut database).await;
    assert!(
        matches!(ended, Ok(UpgradeOutcome::Settled { .. })),
        "{ended:?}"
    );
    assert_eq!(
        database.count(Call::Request {
            from: line(1),
            to: own()
        }),
        0
    );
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
        database.calls[..5],
        [
            Call::TakeHolder,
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
        installs: VecDeque::from([Ok(())]),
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

/// The advance wait ends with a worker still live: the request stays (no
/// `MIGRATING`), and the error names the worker.
#[tokio::test(start_paused = true)]
async fn the_drain_ends_past_the_advance_wait_with_the_workers_that_stay_live() {
    let worker = live_worker("w1");
    let bound = worker_wait_bound(&worker);
    let mut database = ScriptedDatabase {
        waited: VecDeque::new(),
        waited_after: Some(read(vec![worker])),
        ..advance_from_line_one()
    };
    let ended = run(&mut database).await;
    match ended {
        Err(UpgradeError::OlderLineWorkersLive {
            workers, waited, ..
        }) => {
            assert_eq!(workers, vec![live_worker("w1")]);
            assert!(waited <= bound, "{waited:?} > {bound:?}");
            assert!(waited + LIVENESS_PROBE_INTERVAL > bound, "{waited:?}");
        }
        other => panic!("expected OlderLineWorkersLive, got {other:?}"),
    }
    assert_eq!(database.count(Call::Begin), 0);
}

#[tokio::test(start_paused = true)]
async fn a_live_worker_of_a_build_before_the_release_line_in_the_drain_is_refused() {
    let mut database = ScriptedDatabase {
        waited: VecDeque::from([read(vec![lineless_live_worker("old")])]),
        ..advance_from_line_one()
    };
    let ended = run(&mut database).await;
    assert!(
        matches!(&ended, Err(UpgradeError::WorkersWithoutReleaseLine { workers, .. })
            if workers == &vec!["old".to_owned()]),
        "{ended:?}"
    );
    assert_eq!(database.count(Call::Begin), 0);
}

/// A worker that took its lock after the last read: `MIGRATING` answers
/// `WORKERS_LIVE`, and the run returns to the drain; a lock wait met does
/// the same.
#[tokio::test(start_paused = true)]
async fn a_begin_that_finds_a_live_worker_or_meets_its_lock_wait_returns_to_the_drain() {
    for refused in [BeginAnswer::WorkersLive, BeginAnswer::LockWaitMet] {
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
        installs: VecDeque::from([Err(UpgradeError::LockWaitExhausted {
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

// ---------------------------------------------------------------------------
// Interruption points, each with the rerun that finishes the advance
// ---------------------------------------------------------------------------

/// A run cancelled before it started writes nothing and takes no lock.
#[tokio::test(start_paused = true)]
async fn a_run_cancelled_before_its_start_writes_nothing() {
    let cancel = CancellationToken::new();
    cancel.cancel();
    let mut database = advance_from_line_one();
    let ended = run_upgrade(&mut database, own(), &cancel).await;
    assert!(matches!(
        ended,
        Err(UpgradeError::Interrupted {
            at: InterruptedAt::NothingWritten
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
    let ended = run_upgrade(&mut database, own(), &cancel).await;
    assert!(matches!(
        ended,
        Err(UpgradeError::Interrupted {
            at: InterruptedAt::NothingWritten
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
    let ended = run_upgrade(&mut database, own(), &cancel).await;
    assert!(
        matches!(
            ended,
            Err(UpgradeError::Interrupted {
                at: InterruptedAt::Draining { from, to }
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
        requests: VecDeque::new(),
        ..advance_from_line_one()
    };
    assert!(matches!(
        run(&mut rerun).await,
        Ok(UpgradeOutcome::Settled { .. })
    ));
    assert_eq!(rerun.writes(), vec![Call::Begin, Call::Install]);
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
    let ended = run_upgrade(&mut database, own(), &cancel).await;
    assert!(
        matches!(
            ended,
            Err(UpgradeError::Interrupted {
                at: InterruptedAt::Migrating { from, to }
            }) if from == line(1) && to == own()
        ),
        "{ended:?}"
    );
    assert_eq!(database.count(Call::Install), 0);

    let mut rerun = ScriptedDatabase {
        holder: VecDeque::from([HolderTake::Taken]),
        lines: VecDeque::from([migrating(1, 2), settled(2)]),
        installs: VecDeque::from([Ok(())]),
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
async fn a_cancel_during_the_install_lets_the_install_end() {
    let cancel = CancellationToken::new();
    let mut database = ScriptedDatabase {
        cancel_after: Some((Call::Install, cancel.clone())),
        ..advance_from_line_one()
    };
    assert!(matches!(
        run_upgrade(&mut database, own(), &cancel).await,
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
        run_upgrade(&mut first, own(), &cancel).await,
        Err(UpgradeError::Interrupted {
            at: InterruptedAt::NothingWritten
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
        run_upgrade(&mut same, own(), &cancel).await,
        Err(UpgradeError::Interrupted {
            at: InterruptedAt::NothingWritten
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

/// The advance wait of the two fault profiles: default bounds (lock
/// release bound 437.25 s, regain bound 95 s) and fast (77.25 s, 25 s).
#[test]
fn the_advance_wait_of_a_worker_is_a_probe_its_lock_release_bound_and_its_owner_gone_span() {
    let worker = |release_ms: u64, regain_s: u64| WaitedWorker {
        worker_id: "w".to_owned(),
        record: WaitedRecord::Recorded {
            line: line(1),
            lock_release_bound: Duration::from_millis(release_ms),
            regain_bound: Duration::from_secs(regain_s),
        },
        lock: LivenessLock::Held,
    };
    assert_eq!(
        worker_wait_bound(&worker(437_250, 95)),
        Duration::from_millis(552_250)
    );
    assert_eq!(
        worker_wait_bound(&worker(77_250, 25)),
        Duration::from_millis(122_250)
    );
    assert_eq!(
        worker_wait_bound(&lineless_live_worker("old")),
        LIVENESS_PROBE_INTERVAL + Duration::from_secs(60) + OWNER_GONE_MARGIN
    );
    let workers = [worker(77_250, 25), worker(437_250, 95)];
    assert_eq!(
        advance_wait_bound(Duration::ZERO, &workers),
        Duration::from_millis(552_250)
    );
    assert_eq!(
        advance_wait_bound(Duration::from_secs(1_000), &workers),
        Duration::from_secs(1_000)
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
        at: InterruptedAt::Draining {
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
