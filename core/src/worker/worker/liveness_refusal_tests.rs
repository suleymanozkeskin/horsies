//! A take of the liveness lock that the line refused at the worker start
//! ([`liveness_start_error`]): the worker error names a recorded failure of
//! the advance that migrates, and keeps every other refusal.

use super::{liveness_start_error, WorkerError};
use crate::broker::release_line::{LineStage, ReleaseLine, RELEASE_LINE};
use crate::broker::{BrokerError, PostgresBroker};
use crate::test_support::{
    migrated_pool, migrating_to_this_build_behind_the_fence, record_the_refused_migration,
};
use crate::worker::liveness::{LivenessLineRefusal, LivenessStartError};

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
