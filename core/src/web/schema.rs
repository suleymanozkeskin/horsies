//! The read-only probe of the database schema, for the schema answers of the
//! web routes. It runs two catalog reads and no DDL. It keeps only a
//! verdict that matched; a verdict that did not match, and a read that
//! failed, are read again by the next request, so a database that comes
//! back or gets installed is served at once.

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

use crate::broker::core_rows::{checkout_batch, column, one_row, query_on, StatementLog};
use crate::broker::migrations::expected_schema_version;
use crate::broker::pools::CoreHandle;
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

/// What the probe found.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub(crate) enum SchemaState {
    /// The ledger holds the version that this build expects.
    Match,
    /// The ledger holds another version, or no version.
    Mismatch,
    /// The database holds no horsies ledger.
    Absent,
    /// The database did not answer: nothing is known.
    Unknown,
}

/// The verdict of one probe read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub(crate) struct SchemaStatus {
    pub state: SchemaState,
    /// The ledger's highest version; `None` when the state is not
    /// `Match` or `Mismatch`, or the ledger is empty.
    pub version: Option<i64>,
    pub expected_version: i64,
}

impl SchemaStatus {
    pub(crate) const fn compatible(self) -> bool {
        matches!(self.state, SchemaState::Match)
    }

    const fn of(state: SchemaState, version: Option<i64>) -> Self {
        Self {
            state,
            version,
            expected_version: crate::broker::migrations::BASELINE_MIGRATION_VERSION,
        }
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

    /// The status now. Reads the database unless a match is kept. Never
    /// fails: a read that fails is [`SchemaState::Unknown`], and is not kept.
    pub(crate) async fn status(&self) -> SchemaStatus {
        let mut kept = self.kept.lock().await;
        if let Some((read_at, status)) = *kept {
            if read_at.elapsed() < SCHEMA_MATCH_KEPT_FOR {
                return status;
            }
        }
        let status = self.read().await;
        *kept = match status.state {
            SchemaState::Match => Some((Instant::now(), status)),
            SchemaState::Mismatch | SchemaState::Absent | SchemaState::Unknown => None,
        };
        status
    }

    async fn read(&self) -> SchemaStatus {
        let pools = match self.handle.pools() {
            Ok(pools) => pools,
            Err(error) => {
                tracing::warn!("the web schema probe cannot open its pools: {error}");
                return SchemaStatus::of(SchemaState::Unknown, None);
            }
        };
        match read_status(pools.main()).await {
            Ok(status) => status,
            Err(error) => {
                tracing::warn!("the web schema probe read failed: {error}");
                SchemaStatus::of(SchemaState::Unknown, None)
            }
        }
    }
}

/// The status of the database that `pool` reaches.
///
/// Errors: a failed statement or a row that does not decode.
async fn read_status(pool: &CorePool) -> Result<SchemaStatus, BrokerError> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &LEDGER_PRESENT, deadline).await?;
    let rows = query_on(
        &mut conn,
        StatementLog::Off,
        &LEDGER_PRESENT.bind().finish(),
        deadline,
    )
    .await?;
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
    .await?;
    let version: Option<i64> =
        column(&one_row(rows, &LEDGER_VERSION)?, &LEDGER_VERSION, "version")?;
    let state = match version == Some(expected_schema_version()) {
        true => SchemaState::Match,
        false => SchemaState::Mismatch,
    };
    Ok(SchemaStatus::of(state, version))
}
