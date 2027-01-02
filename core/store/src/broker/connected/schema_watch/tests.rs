//! The run-time schema check of an app: the interval, the latch, the failed
//! read that latches nothing, and the read that got no connection.

use std::time::{Duration, Instant};

use super::*;
use crate::broker::migrations::expected_schema_version;
use crate::broker::pools::{core_pool_for_test_url, core_pool_of_one_for_test_url};
use crate::test_support::TestDatabase;
use perennial_core_telemetry::telemetry::logs::logger_name;

/// The version of the build in the tests that read no database.
const OWN: i64 = 2;

fn read(newest_version: i64, newest_minimum: i64) -> SchemaRead {
    SchemaRead {
        newest_version,
        newest_minimum,
    }
}

#[test]
fn the_check_interval_is_thirty_seconds() {
    assert_eq!(SCHEMA_CHECK_INTERVAL, Duration::from_secs(30));
}

#[test]
fn a_read_is_due_only_after_the_interval_and_one_call_takes_it() {
    let start = Instant::now();
    let watch = SchemaWatch::admitted_at(OWN, start);
    assert_eq!(watch.take_read_due(start), ReadDue::NotDue);
    let almost = start + SCHEMA_CHECK_INTERVAL - Duration::from_millis(1);
    assert_eq!(watch.take_read_due(almost), ReadDue::NotDue);

    let due = start + SCHEMA_CHECK_INTERVAL;
    assert_eq!(watch.take_read_due(due), ReadDue::Due { previous: start });
    assert_eq!(
        watch.take_read_due(due + Duration::from_secs(1)),
        ReadDue::NotDue,
        "the call that took the read owns it: the others within the interval do not read"
    );
    assert_eq!(
        watch.take_read_due(due + SCHEMA_CHECK_INTERVAL),
        ReadDue::Due { previous: due }
    );
}

#[test]
fn a_definitive_read_with_a_minimum_above_the_build_latches_for_every_later_call() {
    let start = Instant::now();
    let watch = SchemaWatch::admitted_at(OWN, start);
    let ReadDue::Due { previous } = watch.take_read_due(start + SCHEMA_CHECK_INTERVAL) else {
        panic!("a read is due");
    };
    let Err(SchemaCheckRefused::Stopped(stop)) =
        watch.settle(previous, ReadOutcome::Read(read(3, 3)))
    else {
        panic!("the minimum 3 is above the build 2");
    };
    assert_eq!(stop.minimum_compatible, 3);
    assert_eq!(stop.newest_version, 3);
    assert_eq!(stop.own_version, OWN);
    assert_eq!(
        watch.take_read_due(start),
        ReadDue::Latched(stop),
        "the latch answers at any time, with no read"
    );
}

#[test]
fn a_definitive_read_that_admits_the_build_latches_nothing() {
    let start = Instant::now();
    let watch = SchemaWatch::admitted_at(OWN, start);
    let ReadDue::Due { previous } = watch.take_read_due(start + SCHEMA_CHECK_INTERVAL) else {
        panic!("a read is due");
    };
    assert_eq!(
        watch.settle(previous, ReadOutcome::Read(read(9, 1))),
        Ok(())
    );
    assert_eq!(
        watch.take_read_due(start + SCHEMA_CHECK_INTERVAL + Duration::from_secs(1)),
        ReadDue::NotDue
    );
}

#[test]
fn a_read_that_gave_nothing_latches_nothing_and_is_read_again_at_the_next_call() {
    let start = Instant::now();
    let watch = SchemaWatch::admitted_at(OWN, start);
    let due = start + SCHEMA_CHECK_INTERVAL;
    let ReadDue::Due { previous } = watch.take_read_due(due) else {
        panic!("a read is due");
    };
    assert_eq!(watch.settle(previous, ReadOutcome::NotRead), Ok(()));
    assert_eq!(
        watch.take_read_due(due),
        ReadDue::Due { previous: start },
        "the failed read restored the instant of the read before"
    );
}

#[tokio::test]
async fn the_read_inside_the_interval_does_not_touch_the_database() {
    let database = crate::test_support::installed_database().await;
    let pool = core_pool_for_test_url(database.url());
    let own = expected_schema_version();
    let newer = own + 1;
    database
        .client()
        .execute(
            "INSERT INTO perennial.perennial_migrations \
                 (version, description, installed_on, checksum, execution_time, \
                  min_compatible_version) \
             VALUES ($1, 'breaking', now(), '\\x00'::bytea, 0, $1)",
            &[&newer],
        )
        .await
        .expect("record a breaking version");
    let start = Instant::now();
    let watch = SchemaWatch::admitted_at(own, start);

    let inside = watch.check(&pool, StatementLog::Off, start).await;
    assert_eq!(inside, Ok(()), "no read inside the interval");

    let after = watch
        .check(&pool, StatementLog::Off, start + SCHEMA_CHECK_INTERVAL)
        .await;
    let Err(SchemaCheckRefused::Stopped(stop)) = after else {
        panic!("the read after the interval sees the breaking version: {after:?}");
    };
    assert_eq!(stop.minimum_compatible, newer);
    pool.close();
    database.drop().await;
}

#[tokio::test]
async fn a_latched_refusal_stays_after_the_database_changes() {
    let database = crate::test_support::installed_database().await;
    let pool = core_pool_for_test_url(database.url());
    let own = expected_schema_version();
    let newer = own + 1;
    database
        .client()
        .execute(
            "INSERT INTO perennial.perennial_migrations \
                 (version, description, installed_on, checksum, execution_time, \
                  min_compatible_version) \
             VALUES ($1, 'breaking', now(), '\\x00'::bytea, 0, $1)",
            &[&newer],
        )
        .await
        .expect("record a breaking version");
    let start = Instant::now();
    let watch = SchemaWatch::admitted_at(own, start);
    let first = watch
        .check(&pool, StatementLog::Off, start + SCHEMA_CHECK_INTERVAL)
        .await;
    assert!(first.is_err());
    database
        .client()
        .execute(
            "DELETE FROM perennial.perennial_migrations WHERE version = $1",
            &[&newer],
        )
        .await
        .expect("remove the version");

    let later = watch
        .check(&pool, StatementLog::Off, start + SCHEMA_CHECK_INTERVAL * 5)
        .await;
    assert_eq!(later, first);
    pool.close();
    database.drop().await;
}

#[tokio::test]
async fn a_failed_read_does_not_latch() {
    let database = TestDatabase::create_empty().await;
    let pool = core_pool_for_test_url(database.url());
    let start = Instant::now();
    let watch = SchemaWatch::admitted_at(OWN, start);

    let failed = watch
        .check(&pool, StatementLog::Off, start + SCHEMA_CHECK_INTERVAL)
        .await;

    assert_eq!(
        failed,
        Ok(()),
        "the schema table is missing: the read fails"
    );
    assert_eq!(
        watch.take_read_due(start + SCHEMA_CHECK_INTERVAL),
        ReadDue::Due { previous: start },
        "nothing latched, and the failed read is read again"
    );
    pool.close();
    database.drop().await;
}

/// A read that waits the whole checkout wait and gets no connection ends its
/// call. It latches nothing: with a free connection the next call reads the
/// chain and goes on.
#[tokio::test]
async fn a_read_that_got_no_connection_ends_the_call_and_is_read_again() {
    let database = crate::test_support::installed_database().await;
    let wait = Duration::from_secs(1);
    let pool = core_pool_of_one_for_test_url(database.url(), 1);
    let held = pool
        .checkout(CheckoutClass::Batch)
        .await
        .expect("the one connection of the pool");
    let start = Instant::now();
    let watch = SchemaWatch::admitted_at(OWN, start);
    let due = start + SCHEMA_CHECK_INTERVAL;

    let refused = watch.check(&pool, StatementLog::Off, due).await;

    let Err(SchemaCheckRefused::NoConnection { waited }) = refused else {
        panic!("the read got no connection: {refused:?}");
    };
    assert!(waited >= wait, "the read waited {waited:?} of {wait:?}");
    drop(held);
    assert_eq!(watch.check(&pool, StatementLog::Off, due).await, Ok(()));
    assert_eq!(
        watch.take_read_due(due),
        ReadDue::NotDue,
        "the second call read the chain"
    );
    pool.close();
    database.drop().await;
}

/// The three warnings of the run-time read of the schema chain are written in the module above
/// this one. A log filter of a user names their logger, so it stays, wherever the module stands.
#[test]
fn the_warnings_of_the_run_time_read_keep_their_logger() {
    let of_this_module = module_path!();
    let written_in = of_this_module
        .strip_suffix("::tests")
        .expect("the tests stand below the module");
    assert_eq!(logger_name(written_in), Some("perennial.core"));
}
