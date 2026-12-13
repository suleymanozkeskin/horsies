//! The read-only probe of the database schema, for the schema answers of the
//! web routes. It runs two catalog reads and no DDL. It keeps only a
//! verdict that matched; a verdict that did not match, and a read that
//! failed, are read again by the next request, so a database that comes
//! back or gets installed is served at once. A read that failed is an
//! error of its own ([`SchemaProbeError`]), never a verdict.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;
use std::time::{Duration, Instant};

use serde::Serialize;
use tokio::sync::Mutex;

use crate::broker::core_rows::{
    checkout_batch, column, one_row, query_on, RowDecodeError, StatementLog,
};
use crate::broker::migrations::chain::{chain_position, ChainPosition};
use crate::broker::migrations::expected_schema_version;
use crate::broker::pools::{CoreHandle, PoolSettingsError};
use crate::broker::BrokerError;
use crate::db::{CorePool, TypedStatement};

/// How long a verdict that matched is kept.
pub(crate) const SCHEMA_MATCH_KEPT_FOR: Duration = Duration::from_secs(60);

/// Whether the migration ledger exists.
static LEDGER_PRESENT: TypedStatement = TypedStatement::new(
    "web_schema_ledger_present",
    "SELECT to_regclass('horsies.horsies_migrations') IS NOT NULL AS present",
    &[],
);

/// The highest version of the migration ledger; no row gives no value.
static LEDGER_VERSION: TypedStatement = TypedStatement::new(
    "web_schema_ledger_version",
    "SELECT max(version) AS version FROM horsies.horsies_migrations",
    &[],
);

/// What the ledger of the database says. One variant per cause.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub(crate) enum SchemaState {
    /// The ledger holds the version that this build expects.
    Match,
    /// The database holds no horsies ledger.
    Absent,
    /// The ledger exists and holds no version row.
    LedgerEmpty,
    /// The ledger holds a version above the one that this build expects.
    Newer,
    /// The ledger holds a version below the one that this build expects.
    Older,
}

/// Why a probe read gave no verdict. One variant per cause; the read is
/// asked again by the next request.
#[derive(Debug, thiserror::Error)]
pub(crate) enum SchemaProbeError {
    /// The pools of the handle cannot open: its settings are refused.
    #[error("the pools cannot open: {0}")]
    PoolsCannotOpen(#[from] PoolSettingsError),
    /// A checkout or a statement of the probe failed. The cause says whether
    /// it may clear ([`BrokerError::is_retryable`]).
    #[error("the schema probe statement failed: {0}")]
    StatementFailed(BrokerError),
    /// A row of the probe did not decode.
    #[error("a row of the schema probe did not decode: {0}")]
    RowUndecodable(#[from] RowDecodeError),
}

/// The verdict of one probe read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub(crate) struct SchemaStatus {
    pub state: SchemaState,
    /// The ledger's highest version; `None` when the state is `Absent` or
    /// `LedgerEmpty`.
    pub version: Option<i64>,
    pub expected_version: i64,
}

impl SchemaStatus {
    const fn of(state: SchemaState, version: Option<i64>) -> Self {
        Self {
            state,
            version,
            expected_version: crate::broker::migrations::BASELINE_MIGRATION_VERSION,
        }
    }
}

/// The state of a ledger whose highest version is `version`, against the
/// version `expected`: the position rule of the migration chain
/// ([`chain_position`]). Pure.
pub(crate) fn state_of_version(version: Option<i64>, expected: i64) -> SchemaState {
    match chain_position(version, expected) {
        ChainPosition::NoVersion => SchemaState::LedgerEmpty,
        ChainPosition::Same => SchemaState::Match,
        ChainPosition::Above => SchemaState::Newer,
        ChainPosition::Below => SchemaState::Older,
    }
}

/// The probe of one handler: reads through the handle's pools.
pub(crate) struct SchemaProbe {
    handle: Arc<CoreHandle>,
    kept: Mutex<Option<(Instant, SchemaStatus)>>,
}

impl SchemaProbe {
    pub(crate) fn new(handle: Arc<CoreHandle>) -> Self {
        Self {
            handle,
            kept: Mutex::new(None),
        }
    }

    /// The status now. Reads the database unless a match is kept. Only a
    /// match is kept; a verdict that is not a match and an error are read
    /// again by the next call.
    ///
    /// Errors: [`SchemaProbeError`]; nothing is kept.
    pub(crate) async fn status(&self) -> Result<SchemaStatus, SchemaProbeError> {
        let mut kept = self.kept.lock().await;
        if let Some((read_at, status)) = *kept {
            if read_at.elapsed() < SCHEMA_MATCH_KEPT_FOR {
                return Ok(status);
            }
        }
        let status = self.read().await?;
        *kept = match status.state {
            SchemaState::Match => Some((Instant::now(), status)),
            SchemaState::Absent
            | SchemaState::LedgerEmpty
            | SchemaState::Newer
            | SchemaState::Older => None,
        };
        Ok(status)
    }

    async fn read(&self) -> Result<SchemaStatus, SchemaProbeError> {
        let pools = self.handle.pools()?;
        read_status(pools.main()).await
    }
}

/// The status of the database that `pool` reaches.
///
/// Errors: [`SchemaProbeError::StatementFailed`] for a failed checkout or
/// statement; [`SchemaProbeError::RowUndecodable`] for a row that does not
/// decode.
async fn read_status(pool: &CorePool) -> Result<SchemaStatus, SchemaProbeError> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &LEDGER_PRESENT, deadline)
        .await
        .map_err(SchemaProbeError::StatementFailed)?;
    let rows = query_on(
        &mut conn,
        StatementLog::Off,
        &LEDGER_PRESENT.bind().finish(),
        deadline,
    )
    .await
    .map_err(|failure| SchemaProbeError::StatementFailed(failure.into()))?;
    let present: bool = column(&one_row(rows, &LEDGER_PRESENT)?, &LEDGER_PRESENT, "present")?;
    if !present {
        return Ok(SchemaStatus::of(SchemaState::Absent, None));
    }
    let rows = query_on(
        &mut conn,
        StatementLog::Off,
        &LEDGER_VERSION.bind().finish(),
        deadline,
    )
    .await
    .map_err(|failure| SchemaProbeError::StatementFailed(failure.into()))?;
    let version: Option<i64> =
        column(&one_row(rows, &LEDGER_VERSION)?, &LEDGER_VERSION, "version")?;
    let state = state_of_version(version, expected_schema_version());
    Ok(SchemaStatus::of(state, version))
}
