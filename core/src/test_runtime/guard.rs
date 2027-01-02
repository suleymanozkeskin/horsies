//! The guard of a test database: one runtime for each database, and never a
//! production schema.
//!
//! - One live runtime for each database: a session advisory lock that the
//!   runtime holds for its whole life ([`DatabaseGuard`]). A second runtime
//!   on the same database finds the lock taken and is refused
//!   ([`GuardRefusal::InUse`]). The server releases the lock when the
//!   holder's session ends, so a runtime that died leaves no lock.
//! - The state of the schema `perennial` ([`SchemaState`]) decides what the
//!   runtime does with the database: a schema with at least one relation
//!   and without the marker comment ([`TEST_SCHEMA_MARKER`]) is a production
//!   schema and is refused ([`GuardRefusal::IsProduction`]); a marked
//!   schema that no runtime holds is a leftover test schema and is dropped
//!   before the runtime installs its own.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use tokio_postgres::types::ToSql;
use tokio_postgres::Row;

use super::clock::TEST_SCHEMA_MARKER;
use super::connection::DirectConnection;
use perennial_core_db::db::{
    ConnectPlan, LockSession, LockStatement, SessionLockFailure, PERENNIAL_SCHEMA,
};

/// The statement that tries the runtime lock of a database. The key is
/// the hash of a fixed text, so it never meets the keys of the engine.
struct RuntimeLockStatement;

/// What the lock statement answered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LockAnswer {
    /// This session holds the lock.
    Held,
    /// Another session holds it.
    HeldByAnother,
}

impl LockStatement for RuntimeLockStatement {
    type Answer = LockAnswer;

    fn sql(&self) -> &'static str {
        "SELECT pg_try_advisory_lock(hashtextextended('perennial_test_runtime', 0::bigint)) AS taken"
    }

    fn parameters(&self) -> Vec<&(dyn ToSql + Sync)> {
        Vec::new()
    }

    fn decode(&self, row: &Row) -> Result<LockAnswer, String> {
        match row.try_get::<_, bool>("taken") {
            Ok(true) => Ok(LockAnswer::Held),
            Ok(false) => Ok(LockAnswer::HeldByAnother),
            Err(error) => Err(format!(
                "the column `taken` does not read as a bool: {error}"
            )),
        }
    }
}

/// What the database holds of the schema `perennial`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SchemaState {
    /// No schema `perennial`.
    Absent,
    /// The schema exists and holds no relation.
    Empty,
    /// The schema carries the marker comment of a test runtime.
    TestSchema,
    /// The schema holds relations and has no marker comment.
    ProductionSchema,
}

/// Why the guard refused a database. Nothing was changed in the database.
#[derive(Debug, thiserror::Error)]
pub enum GuardRefusal {
    /// The database holds a production schema.
    #[error(
        "the database holds a production schema `{PERENNIAL_SCHEMA}` (its comment is not \
         `{TEST_SCHEMA_MARKER}`): a test runtime never touches it"
    )]
    IsProduction,
    /// Another live runtime holds the database.
    #[error(
        "another live test runtime holds this database: wait until it ends, or run parallel tests on \
         separate test databases"
    )]
    InUse,
    /// The session of the runtime lock failed. No lock is held.
    #[error("the lock of the test database was not taken: {0}")]
    LockNotTaken(SessionLockFailure),
    /// The read of the schema state failed.
    #[error("the schema state of the test database was not read: {0}")]
    StateNotRead(tokio_postgres::Error),
    /// The answer of the read of the schema state does not decode: a defect.
    #[error(
        "the schema state of the test database does not decode: the column `{column}`: {cause}"
    )]
    StateMalformed {
        column: &'static str,
        cause: tokio_postgres::Error,
    },
}

/// The lock of a test runtime on its database, held while the value lives.
pub(crate) struct DatabaseGuard {
    _session: LockSession<RuntimeLockStatement>,
}

/// Takes the runtime lock of the database of `plan`.
///
/// Errors: [`GuardRefusal::InUse`] when another session holds it;
/// [`GuardRefusal::LockNotTaken`] when the connection or the statement failed.
pub(crate) async fn hold_database(plan: &ConnectPlan) -> Result<DatabaseGuard, GuardRefusal> {
    match LockSession::open(plan, RuntimeLockStatement).await {
        Ok((session, LockAnswer::Held)) => Ok(DatabaseGuard { _session: session }),
        Ok((_session, LockAnswer::HeldByAnother)) => Err(GuardRefusal::InUse),
        Err(failure) => Err(GuardRefusal::LockNotTaken(failure)),
    }
}

/// The state of the schema `perennial` in the database of `connection`.
///
/// Errors: [`GuardRefusal::StateNotRead`], [`GuardRefusal::StateMalformed`].
pub(crate) async fn read_schema_state(
    connection: &DirectConnection,
) -> Result<SchemaState, GuardRefusal> {
    let row = connection
        .client()
        .query_one(
            "SELECT \
               EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = $1) AS schema_exists, \
               coalesce((SELECT pg_catalog.obj_description(n.oid, 'pg_namespace') = $2 \
                         FROM pg_namespace n WHERE n.nspname = $1), false) AS marked, \
               EXISTS (SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
                       WHERE n.nspname = $1) AS has_relations",
            &[&PERENNIAL_SCHEMA, &TEST_SCHEMA_MARKER],
        )
        .await
        .map_err(GuardRefusal::StateNotRead)?;
    let read = |column: &'static str| -> Result<bool, GuardRefusal> {
        row.try_get::<_, bool>(column)
            .map_err(|cause| GuardRefusal::StateMalformed { column, cause })
    };
    let (exists, marked, has_relations) = (
        read("schema_exists")?,
        read("marked")?,
        read("has_relations")?,
    );
    Ok(schema_state_of(exists, marked, has_relations))
}

/// The schema state of the three catalog facts. Pure.
pub(crate) const fn schema_state_of(
    schema_exists: bool,
    marked: bool,
    has_relations: bool,
) -> SchemaState {
    match (schema_exists, marked, has_relations) {
        (false, _, _) => SchemaState::Absent,
        (true, true, _) => SchemaState::TestSchema,
        (true, false, true) => SchemaState::ProductionSchema,
        (true, false, false) => SchemaState::Empty,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_schema_state_follows_the_marker_and_the_relations() {
        assert_eq!(schema_state_of(false, false, false), SchemaState::Absent);
        assert_eq!(schema_state_of(true, false, false), SchemaState::Empty);
        assert_eq!(schema_state_of(true, true, true), SchemaState::TestSchema);
        assert_eq!(
            schema_state_of(true, false, true),
            SchemaState::ProductionSchema
        );
    }
}
