//! The schema state that `/api/meta` reports. The web has one schema rule:
//! the connect of the client ([`classify_chain`](crate::broker::migrations))
//! admits the schema or refuses it with a deploy code. This module maps a
//! refusal of that connect to the state that the page shows, and a connected
//! client to the state `MATCH`.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use serde::Serialize;

use crate::broker::migrations::{expected_schema_version, BASELINE_MIGRATION_VERSION};
use crate::catalog::DeployCode;
use crate::refusal::RefusalKind;

/// What the ledger of the database says. One variant per cause.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub(crate) enum SchemaState {
    /// The ledger holds the version that this build expects.
    Match,
    /// The database holds no horsies ledger.
    Absent,
    /// The ledger is not the chain of this build: it holds no version row, a
    /// gap, or a version that this build does not ship.
    LedgerEmpty,
    /// The ledger holds a version above the one that this build expects.
    Newer,
    /// The ledger holds a version below the one that this build expects.
    Older,
}

/// The deploy code of the connect for each schema state that the page shows.
const SCHEMA_STATE_OF_CODE: [(DeployCode, SchemaState); 4] = [
    (DeployCode::DatabaseSchemaObjectMissing, SchemaState::Absent),
    (
        DeployCode::DatabaseSchemaNotOwnChain,
        SchemaState::LedgerEmpty,
    ),
    (
        DeployCode::DatabaseSchemaNewerThanClient,
        SchemaState::Newer,
    ),
    (
        DeployCode::DatabaseSchemaOlderThanClient,
        SchemaState::Older,
    ),
];

/// The verdict that `/api/meta` reports.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub(crate) struct SchemaStatus {
    pub state: SchemaState,
    /// The ledger's highest version. `Some` for a match; `None` for every
    /// refusal, because a refusal of the connect names the version in its
    /// detail text only.
    pub version: Option<i64>,
    pub expected_version: i64,
}

impl SchemaStatus {
    /// The status of a database that the client connected to.
    pub(crate) fn matching() -> Self {
        Self {
            state: SchemaState::Match,
            version: Some(expected_schema_version()),
            expected_version: BASELINE_MIGRATION_VERSION,
        }
    }

    /// The status that the refusal `kind` of the connect names. `None` when
    /// the refusal is not one of the four schema states of the page.
    pub(crate) fn of_refusal(kind: &RefusalKind) -> Option<Self> {
        let RefusalKind::Deploy(code) = kind else {
            return None;
        };
        SCHEMA_STATE_OF_CODE
            .iter()
            .find(|(own_code, _)| own_code == code)
            .map(|(_, state)| Self {
                state: *state,
                version: None,
                expected_version: BASELINE_MIGRATION_VERSION,
            })
    }
}
