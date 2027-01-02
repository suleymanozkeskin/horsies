//! The owner of the outbox table of a separate app database: the one Perennial
//! installation whose workers relay its calls.
//!
//! Two services can share one business database. When both leave the schema of
//! the outbox at its default, both name one table, and each relay would take,
//! refuse and delete the calls of the other. So the table has an owner: one row
//! with the installation id of a Perennial database, in a table beside it. The
//! install of the outbox writes it. The start of a worker, and the first pass of
//! a relay that finds a call, write it when the table was created from the DDL
//! text and has no owner yet. Every other installation is refused.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use uuid::Uuid;

use super::{AppOutbox, OutboxError};
use crate::broker::core_rows::{checkout_batch, column, read_on, repeated_write_on, StatementLog};
use crate::broker::error::BrokerError;
use crate::broker::installation::{read_installation_on, InstallationId, RecordedInstallation};
use perennial_core_db::db::CorePool;
use perennial_core_model::compiled_once::compiled_once;

/// Which installation an outbox table belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutboxOwner {
    Installation(InstallationId),
    /// The owner table holds no row: no installation took the outbox.
    NotRecorded,
    /// The schema of the outbox has no owner table.
    NoOwnerTable,
}

/// Reads the owner of `outbox` on `app_pool`.
///
/// Errors: [`OutboxError::Broker`] for a failed read.
#[compiled_once]
pub async fn read_outbox_owner(
    app_pool: &CorePool,
    outbox: &AppOutbox,
    log: StatementLog,
) -> Result<OutboxOwner, OutboxError> {
    let statement = &outbox.statements().read_owner;
    let deadline = app_pool.caller_work_deadline();
    let mut conn = checkout_batch(app_pool, statement, deadline).await?;
    let rows = match read_on(&mut conn, log, &statement.bind().finish(), deadline).await {
        Ok(rows) => rows,
        Err(failure) if failure.names_a_missing_object() => return Ok(OutboxOwner::NoOwnerTable),
        Err(failure) => return Err(BrokerError::from(failure).into()),
    };
    match rows.first() {
        None => Ok(OutboxOwner::NotRecorded),
        Some(row) => column::<Uuid>(row, statement, "installation_id")
            .map(|id| OutboxOwner::Installation(InstallationId::from_uuid(id)))
            .map_err(|decode| BrokerError::from(decode).into()),
    }
}

/// Checks that `outbox` belongs to the installation of `perennial_pool`, or to
/// none. Reads only.
///
/// Errors: [`OutboxError::OutboxOfAnotherInstallation`] for another owner;
/// [`OutboxError::Broker`] or [`OutboxError::Installation`] for a failed read.
pub async fn verify_outbox_owner(
    perennial_pool: &CorePool,
    app_pool: &CorePool,
    outbox: &AppOutbox,
    log: StatementLog,
) -> Result<(), OutboxError> {
    let owner = read_outbox_owner(app_pool, outbox, log).await?;
    match read_installation_on(perennial_pool).await? {
        RecordedInstallation::Recorded(own) => compare_owner(outbox, owner, own).map(|_taken| ()),
        // A Perennial database with no id contradicts no owner.
        RecordedInstallation::NotRecorded | RecordedInstallation::NoInstallationTable => Ok(()),
    }
}

/// Makes `outbox` belong to the installation of `perennial_pool` when it has no
/// owner; checks its owner in every case. Of two installations that take one
/// outbox at one time, one gets it and the other is refused.
///
/// `owner` is the owner that the caller read before.
///
/// The write is repeated until it holds: each walk of a relay over an outbox with no owner
/// runs it again, and the read after it says who has the outbox. So the core cancels it at
/// its deadline, and the one connection of a relay pool is free for the next pass.
///
/// Errors: as [`verify_outbox_owner`], and [`OutboxError::Broker`] for a failed
/// write.
pub async fn take_outbox(
    perennial_pool: &CorePool,
    app_pool: &CorePool,
    outbox: &AppOutbox,
    owner: OutboxOwner,
    log: StatementLog,
) -> Result<(), OutboxError> {
    let own = match read_installation_on(perennial_pool).await? {
        RecordedInstallation::Recorded(own) => own,
        RecordedInstallation::NotRecorded | RecordedInstallation::NoInstallationTable => {
            return Ok(())
        }
    };
    match compare_owner(outbox, owner, own)? {
        Taken::ByThisInstallation | Taken::NoTableToTakeItIn => return Ok(()),
        Taken::ByNone => {}
    }
    let statement = &outbox.statements().take_owner;
    let deadline = app_pool.caller_work_deadline();
    let own_id = own.as_uuid();
    {
        // The connection goes back before the read: a relay pool has one.
        let mut conn = checkout_batch(app_pool, statement, deadline).await?;
        let bound = statement.bind().value(&own_id).finish();
        let _written_or_taken = repeated_write_on(&mut conn, log, &bound, deadline)
            .await
            .map_err(BrokerError::from)?;
    }
    let owner = read_outbox_owner(app_pool, outbox, log).await?;
    compare_owner(outbox, owner, own).map(|_taken| ())
}

/// Whether an outbox has an owner.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Taken {
    ByThisInstallation,
    ByNone,
    /// There is no owner table to write to.
    NoTableToTakeItIn,
}

/// The owner `owner` of `outbox` seen from the installation `own`. Pure.
///
/// Errors: [`OutboxError::OutboxOfAnotherInstallation`].
fn compare_owner(
    outbox: &AppOutbox,
    owner: OutboxOwner,
    own: InstallationId,
) -> Result<Taken, OutboxError> {
    match owner {
        OutboxOwner::Installation(owner) if owner == own => Ok(Taken::ByThisInstallation),
        OutboxOwner::Installation(owner) => Err(OutboxError::OutboxOfAnotherInstallation {
            schema: outbox.schema().quoted(),
            owner,
            own,
        }),
        OutboxOwner::NotRecorded => Ok(Taken::ByNone),
        OutboxOwner::NoOwnerTable => Ok(Taken::NoTableToTakeItIn),
    }
}
