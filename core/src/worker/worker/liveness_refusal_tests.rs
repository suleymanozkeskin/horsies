//! A take of the liveness lock that the line refused at the worker start
//! ([`liveness_start_error`]), and a line watch that refused the line of a
//! running worker ([`serve_end_with_record`]): the worker error names a
//! recorded failure of the advance that migrates, and keeps every other
//! refusal.

use super::{liveness_start_error, serve_end, serve_end_with_record, WorkerError};
use crate::broker::release_line::{
    LineStage, ReleaseLine, ReleaseLineRefusal, StoredLine, RELEASE_LINE,
};
use crate::broker::{BrokerError, PostgresBroker};
use crate::test_support::{
    migrated_pool, migrating_to_this_build_behind_the_fence, record_the_refused_migration,
};
use crate::worker::liveness::{LivenessEnd, LivenessLineRefusal, LivenessStartError};
use crate::worker::run_end::{run_end_of, RunPhase, WorkerExit, WorkerFailCause, WorkerRunEnd};

fn line(value: i32) -> ReleaseLine {
    ReleaseLine::from_stored(value).expect("a release line")
}

/// The refusal of a take of this build while the advance from the line
/// before it migrates to this build's line.
fn take_refused_as_not_yet_advanced() -> LivenessStartError {
    LivenessStartError::ReleaseLine(LivenessLineRefusal::NotYetAdvanced {
        own_line: RELEASE_LINE,
        stored: LineStage::Migrating {
            from: line(RELEASE_LINE.as_sql() - 1),
            to: RELEASE_LINE,
        },
    })
}

/// A recorded failure of the advance is the failure of the start, with the
/// record.
#[tokio::test]
async fn a_refused_take_names_a_recorded_failure_of_the_advance() {
    let pool = migrated_pool().await;
    migrating_to_this_build_behind_the_fence(&pool).await;
    record_the_refused_migration(&pool).await;
    let broker = PostgresBroker::from_test_url(pool.url(), crate::ClientFamily::Rust);

    let error = liveness_start_error(&broker, take_refused_as_not_yet_advanced()).await;

    assert!(
        matches!(
            &error,
            WorkerError::Broker(BrokerError::ReleaseLineMigrationFailed(failed))
                if failed.to == RELEASE_LINE && failed.version == 1024
        ),
        "{error:?}"
    );
    assert!(!error.is_retryable());
}

/// With no recorded failure the take stays refused as not yet advanced.
#[tokio::test]
async fn a_refused_take_with_no_record_stays_not_yet_advanced() {
    let pool = migrated_pool().await;
    migrating_to_this_build_behind_the_fence(&pool).await;
    let broker = PostgresBroker::from_test_url(pool.url(), crate::ClientFamily::Rust);

    let error = liveness_start_error(&broker, take_refused_as_not_yet_advanced()).await;

    assert!(
        matches!(
            &error,
            WorkerError::LivenessLock(LivenessStartError::ReleaseLine(
                LivenessLineRefusal::NotYetAdvanced { .. }
            ))
        ),
        "{error:?}"
    );
}

/// A take refused as superseded reads no record, even when the database
/// records a failure.
#[tokio::test]
async fn a_take_refused_as_superseded_reads_no_record() {
    let pool = migrated_pool().await;
    migrating_to_this_build_behind_the_fence(&pool).await;
    record_the_refused_migration(&pool).await;
    let broker = PostgresBroker::from_test_url(pool.url(), crate::ClientFamily::Rust);
    let refused = LivenessStartError::ReleaseLine(LivenessLineRefusal::Superseded {
        own_line: RELEASE_LINE,
        stored: LineStage::Migrating {
            from: RELEASE_LINE,
            to: line(RELEASE_LINE.as_sql() + 1),
        },
    });

    let error = liveness_start_error(&broker, refused).await;

    assert!(
        matches!(
            &error,
            WorkerError::LivenessLock(LivenessStartError::ReleaseLine(
                LivenessLineRefusal::Superseded { .. }
            ))
        ),
        "{error:?}"
    );
}

/// The stage of a line watch that read the advance from the line before
/// this build's line to it, migrating.
fn migrating_to_this_build() -> LineStage {
    LineStage::Migrating {
        from: line(RELEASE_LINE.as_sql() - 1),
        to: RELEASE_LINE,
    }
}

/// A running worker whose line watch read the line as not yet advanced
/// while the advance to its line migrates, and the line records a failed
/// migration of that advance: the run ends with the recorded failure, as
/// `RELEASE_LINE_MIGRATION_FAILED` (exit 1), not retryable.
#[tokio::test]
async fn a_line_watch_refusal_names_a_recorded_failure_of_the_advance() {
    let pool = migrated_pool().await;
    migrating_to_this_build_behind_the_fence(&pool).await;
    record_the_refused_migration(&pool).await;
    let broker = PostgresBroker::from_test_url(pool.url(), crate::ClientFamily::Rust);
    let watched = serve_end(
        LivenessEnd::LineNotAdmitted {
            stored: migrating_to_this_build(),
        },
        Ok(()),
    );

    let ended = serve_end_with_record(&broker, watched).await;

    match &ended {
        Err(error @ WorkerError::Broker(BrokerError::ReleaseLineMigrationFailed(failed))) => {
            assert_eq!(failed.to, RELEASE_LINE);
            assert_eq!(failed.version, 1024);
            assert!(!error.is_retryable());
        }
        other => panic!("expected the recorded failure, got {other:?}"),
    }
    let end = run_end_of(ended, RunPhase::Serving);
    assert!(
        matches!(
            &end,
            WorkerRunEnd::Failed {
                cause: WorkerFailCause::ReleaseLineMigrationFailed,
                ..
            }
        ),
        "{end:?}"
    );
    assert_eq!(end.exit(), WorkerExit::Failed);
    assert_eq!(
        WorkerFailCause::ReleaseLineMigrationFailed.as_str(),
        "RELEASE_LINE_MIGRATION_FAILED"
    );
}

/// With no recorded failure the line watch refusal stays as not yet
/// advanced: `RELEASE_LINE_NOT_YET_ADVANCED`.
#[tokio::test]
async fn a_line_watch_refusal_with_no_record_stays_not_yet_advanced() {
    let pool = migrated_pool().await;
    migrating_to_this_build_behind_the_fence(&pool).await;
    let broker = PostgresBroker::from_test_url(pool.url(), crate::ClientFamily::Rust);
    let watched = serve_end(
        LivenessEnd::LineNotAdmitted {
            stored: migrating_to_this_build(),
        },
        Ok(()),
    );

    let ended = serve_end_with_record(&broker, watched).await;

    match &ended {
        Err(WorkerError::Broker(BrokerError::ReleaseLine(
            ReleaseLineRefusal::NotYetAdvanced { stored, own_line },
        ))) => {
            assert_eq!(*stored, StoredLine::Stage(migrating_to_this_build()));
            assert_eq!(*own_line, RELEASE_LINE);
        }
        other => panic!("expected the refusal as not yet advanced, got {other:?}"),
    }
    assert!(matches!(
        run_end_of(ended, RunPhase::Serving),
        WorkerRunEnd::Failed {
            cause: WorkerFailCause::ReleaseLineNotYetAdvanced,
            ..
        }
    ));
}
