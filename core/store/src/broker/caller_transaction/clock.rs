//! The first statement of a call on a transaction of the Perennial database: the
//! clock and the registered limit of a stored value, and the installation that
//! the transaction is on.
//!
//! The caller chooses the connection of its transaction, so a call of a client
//! can meet a Perennial database that is not the one of the client. The statement
//! reads the installation id of the database that it runs on, and the call goes
//! on only when that is the installation of its client
//! ([`CallerRun::of_client`]): no other statement of the call runs on another
//! one. Each call needs the clock and the limit, so the check costs no round
//! trip.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::broker::cluster_value_limit::{cluster_value_limit_of, value_limit_columns, ClusterValueLimit};
use uuid::Uuid;

use crate::broker::caller_transaction::runner::{CallerRun, CallerTxError};
use crate::broker::caller_transaction::values::{column, read, read_opt};
use crate::broker::installation::{InstallationId, RecordedInstallation};
use crate::history::identity::call_clock::CallClock;
use crate::history::rerun::{
    CallerColumn, CallerStatement, CallerTransaction, CallerType, RowShape,
};
use perennial_core_db::db::TypedStatement;

/// The settings and the installation have at most one row each, so the
/// statement gives one row in every state of the database.
static READ_CALLER_CLOCK: TypedStatement = TypedStatement::new(
    "caller_read_clock",
    concat!("SELECT \
         perennial.perennial_now() AS db_now, \
         perennial.perennial_clock_timestamp() AS called_at, \
         ", value_limit_columns!("cs"), ", \
         i.installation_id \
     FROM (SELECT 1) AS _probe \
     LEFT JOIN perennial.perennial_cluster_settings cs ON true \
     LEFT JOIN perennial.perennial_installation i ON true"),
    &[],
);

static CLOCK_COLUMNS: &[CallerColumn] = &[
    column("db_now", CallerType::Timestamptz),
    column("called_at", CallerType::Timestamptz),
    column("stored_value_limit_kind", CallerType::Int2),
    column("stored_value_limit", CallerType::Int8),
    column("installation_id", CallerType::Uuid),
];

/// What the first statement of a call read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CallerClock {
    /// The clock of the database at the call.
    pub now: CallClock,
    pub stored_value_limit: ClusterValueLimit,
}

impl<T: CallerTransaction> CallerRun<'_, T> {
    /// Reads the clock and the value limit of a call. It is the first
    /// statement of the call, and it writes nothing.
    ///
    /// Errors: as [`CallerRun::one`]; [`CallerTxError::OtherInstallation`]
    /// when a call of a client is on another Perennial database than the client;
    /// [`CallerTxError::InstallationNotRead`] when the client could not tell.
    pub(crate) async fn read_clock(&mut self) -> Result<CallerClock, CallerTxError> {
        let statement = CallerStatement::with_shape(
            &READ_CALLER_CLOCK,
            Vec::new(),
            CLOCK_COLUMNS,
            RowShape::One,
        )?;
        let row = self.one(&statement).await?;
        let installation: Option<Uuid> = read_opt(&row, &statement, "installation_id")?;
        let found = match installation {
            Some(id) => RecordedInstallation::Recorded(InstallationId::from_uuid(id)),
            None => RecordedInstallation::NotRecorded,
        };
        self.made_by().admits(found).await?;
        Ok(CallerClock {
            now: CallClock {
                transaction_start: read(&row, &statement, "db_now")?,
                called_at: read(&row, &statement, "called_at")?,
            },
            stored_value_limit: cluster_value_limit_of(
                READ_CALLER_CLOCK.name(),
                read_opt(&row, &statement, "stored_value_limit_kind")?,
                read_opt(&row, &statement, "stored_value_limit")?,
            )
            .map_err(BrokerError::from)?,
        })
    }
}

#[cfg(any(test, feature = "test-support"))]
/// The statement of this module, for the declared-column check of the test
/// adapter.
pub fn caller_statements_for_column_check() -> Vec<CallerStatement> {
    let statement = &READ_CALLER_CLOCK;
    let built = crate::history::rerun::caller::with_ignored_parameters(
        statement,
        CLOCK_COLUMNS,
        RowShape::One,
    )
    .unwrap_or_else(|refused| panic!("statement `{}` builds: {refused}", statement.name()));
    vec![built]
}
