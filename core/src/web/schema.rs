//! The schema state that `/api/meta` reports. The web has one schema rule:
//! the connect of the client ([`classify_chain`](perennial_core_store::broker::migrations))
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

use perennial_core_model::catalog::DeployCode;
use perennial_core_model::refusal::{Refusal, RefusalKind, SubjectTarget};
use perennial_core_store::broker::migrations::expected_schema_version;

/// What the ledger of the database says. One variant per cause.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub(crate) enum SchemaState {
    /// The ledger holds the version that this build expects.
    Match,
    /// The database holds no Perennial ledger.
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
    /// The ledger's highest version. `Some` for a match, and for a ledger
    /// that is older or newer than this build (the typed version of the
    /// connect refusal); `None` for every other refusal.
    pub version: Option<i64>,
    /// The schema version of this build.
    pub expected_version: i64,
}

impl SchemaStatus {
    /// The status of a database that the client connected to.
    pub(crate) fn matching() -> Self {
        Self {
            state: SchemaState::Match,
            version: Some(expected_schema_version()),
            expected_version: expected_schema_version(),
        }
    }

    /// The status that the refusal `kind` of the connect names. `None` when
    /// the refusal is not one of the four schema states of the page.
    pub(crate) fn of_refusal(refusal: &Refusal) -> Option<Self> {
        let RefusalKind::Deploy(code) = &refusal.kind else {
            return None;
        };
        let (version, expected_version) = match &refusal.subject.target {
            SubjectTarget::SchemaVersions(versions) => (Some(versions.found), versions.build),
            SubjectTarget::NoTarget | SubjectTarget::Run(_) | SubjectTarget::Named(_) => {
                (None, expected_schema_version())
            }
        };
        SCHEMA_STATE_OF_CODE
            .iter()
            .find(|(own_code, _)| own_code == code)
            .map(|(_, state)| Self {
                state: *state,
                version,
                expected_version,
            })
    }
}
