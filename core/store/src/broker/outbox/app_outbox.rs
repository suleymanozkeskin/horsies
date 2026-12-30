//! The outbox table of one separate app database, in the schema that the app
//! declares for it, and every statement that names the table.
//!
//! - Each statement names the table as `<schema>.perennial_app_outbox`, the
//!   schema quoted as an identifier ([`OutboxSchema::quoted`]); no value is
//!   ever pasted into a text (values are parameters).
//! - The statements of one database are built once, with its declaration
//!   ([`AppOutbox::of_declaration`]), and shared by every clone.
//! - A call written to the outbox of a database whose relay listens sends a
//!   NOTIFY on [`APP_OUTBOX_NOTICE_CHANNEL`] with the database name as the
//!   payload, in the caller's transaction, so it arrives at the commit only.
//!   A database whose relay polls sends none.
//! - Beside the outbox table stands `perennial_app_outbox_owner`, whose one row
//!   names the Perennial installation that relays the calls (`super::owner`).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::fmt;
use std::sync::Arc;

use perennial_core_db::db::{ParameterType, TypedStatement};
use perennial_core_model::core::config::app_databases::{
    AppDatabaseName, OutboxSchema, RelayWake, SeparateAppDatabase,
};

/// The channel of the NOTIFY that a call on an app database's outbox sends
/// when its relay listens. The payload is the app database name, so the
/// relays of two app databases in one PostgreSQL database tell their calls
/// apart. A channel is at most 63 bytes, and a name is up to 63 bytes, so
/// the name is the payload rather than a part of the channel.
pub const APP_OUTBOX_NOTICE_CHANNEL: &str = "perennial_app_outbox";

/// Whether a call written to the outbox of an app database wakes the relay.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum OutboxNotice {
    /// The relay listens: the insert sends a NOTIFY in the caller's
    /// transaction, delivered at its commit.
    NotifyAtCommit,
    /// The relay polls: the insert sends no NOTIFY.
    NoNotice,
}

impl OutboxNotice {
    /// The notice that the relay wake `wake` needs. Pure.
    pub fn of(wake: &RelayWake) -> Self {
        match wake {
            RelayWake::ListenOnDatabaseUrl | RelayWake::ListenOnSessionUrl { .. } => {
                Self::NotifyAtCommit
            }
            RelayWake::Poll { .. } => Self::NoNotice,
        }
    }
}

/// The parameters of the outbox insert: the call lock namespace, the
/// command id, the kind and the payload.
const INSERT_PARAMETERS: &[ParameterType] = &[
    ParameterType::Int4,
    ParameterType::Uuid,
    ParameterType::Int2,
    ParameterType::Bytea,
];

/// The parameters of the outbox insert that notifies: those of the insert,
/// then the channel and the payload of the NOTIFY.
const NOTIFYING_INSERT_PARAMETERS: &[ParameterType] = &[
    ParameterType::Int4,
    ParameterType::Uuid,
    ParameterType::Int2,
    ParameterType::Bytea,
    ParameterType::Text,
    ParameterType::Text,
];

/// The statements of one outbox table.
#[derive(Debug)]
pub struct AppOutboxStatements {
    pub(crate) create_table: TypedStatement,
    pub(crate) create_queued_index: TypedStatement,
    pub(crate) create_owner_table: TypedStatement,
    /// The installation that the outbox belongs to.
    pub(crate) read_owner: TypedStatement,
    /// Writes the installation `$1` as the owner of an outbox that has none.
    pub(crate) take_owner: TypedStatement,
    pub check_table: TypedStatement,
    /// The insert of one call under the shared call lock; with the NOTIFY
    /// when the relay listens.
    pub insert: TypedStatement,
    pub(crate) probe_row: TypedStatement,
    /// The first page of a relay pass: the oldest rows, the database time of
    /// the read (the pass reads no row queued after it), and the owner of the
    /// outbox.
    pub fetch_first_page: TypedStatement,
    /// A later page of a relay pass: the rows after the last row the pass
    /// read, queued at or before the time of its first read.
    pub fetch_page_after: TypedStatement,
    /// Whether a row that can make one workflow run is queued.
    pub start_is_queued: TypedStatement,
    pub delete_row: TypedStatement,
    /// Deletes the rows of the commands `$1` of one group.
    pub delete_rows: TypedStatement,
}

/// The outbox of one separate app database: its name, the schema of its
/// table, whether a call wakes its relay, and the statements. Cloning shares
/// the statements.
#[derive(Clone)]
pub struct AppOutbox {
    database: AppDatabaseName,
    schema: OutboxSchema,
    notice: OutboxNotice,
    statements: Arc<AppOutboxStatements>,
}

impl fmt::Debug for AppOutbox {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("AppOutbox")
            .field("database", &self.database)
            .field("schema", &self.schema)
            .field("notice", &self.notice)
            .finish()
    }
}

impl AppOutbox {
    /// The outbox of the separate app database `database`, as `declared`
    /// says: its schema, and a notice when its relay listens. Pure.
    pub fn of_declaration(database: AppDatabaseName, declared: &SeparateAppDatabase) -> Self {
        Self::new(
            database,
            declared.schema().clone(),
            OutboxNotice::of(declared.relay_wake()),
        )
    }

    /// The outbox of `database` in `schema`, with `notice`. Pure.
    pub fn new(database: AppDatabaseName, schema: OutboxSchema, notice: OutboxNotice) -> Self {
        let statements = Arc::new(statements_of(&schema, notice));
        Self {
            database,
            schema,
            notice,
            statements,
        }
    }

    /// The outbox of `database` in the schema `public`, with no notice: the
    /// form of the tests that do not name a schema or a relay wake.
    #[cfg(any(test, feature = "test-support"))]
    pub fn in_public_schema_without_notice(database: AppDatabaseName) -> Self {
        Self::new(database, OutboxSchema::public(), OutboxNotice::NoNotice)
    }

    pub fn database(&self) -> &AppDatabaseName {
        &self.database
    }

    pub fn schema(&self) -> &OutboxSchema {
        &self.schema
    }

    pub fn notice(&self) -> OutboxNotice {
        self.notice
    }

    /// The DDL that creates the outbox table, its queue index and its owner
    /// table in the schema, each statement idempotent, for an installer that runs SQL
    /// text. The schema must exist. Pure.
    pub fn install_sql(&self) -> String {
        format!(
            "{};\n{};\n{};",
            self.statements.create_table.sql(),
            self.statements.create_queued_index.sql(),
            self.statements.create_owner_table.sql()
        )
    }

    pub fn statements(&self) -> &AppOutboxStatements {
        &self.statements
    }
}

/// The table name in `schema`, the schema quoted. Pure.
fn table_in(schema: &OutboxSchema) -> String {
    format!("{}.perennial_app_outbox", schema.quoted())
}

/// The name of the owner table in `schema`, the schema quoted. Pure.
fn owner_table_in(schema: &OutboxSchema) -> String {
    format!("{}.perennial_app_outbox_owner", schema.quoted())
}

/// The statement that creates the owner table `owner`: at most one row. Pure.
fn create_owner_table_statement(owner: &str) -> TypedStatement {
    TypedStatement::with_text(
        "ensure_app_outbox_owner_table",
        format!(
            "CREATE TABLE IF NOT EXISTS {owner} (\n    \
             only_row boolean NOT NULL DEFAULT true,\n    \
             installation_id uuid NOT NULL,\n    \
             CONSTRAINT perennial_app_outbox_owner_pkey PRIMARY KEY (only_row),\n    \
             CONSTRAINT perennial_app_outbox_owner_one_row CHECK (only_row)\n)"
        ),
        &[],
    )
}

/// The statements of the outbox table in `schema`. Pure.
fn statements_of(schema: &OutboxSchema, notice: OutboxNotice) -> AppOutboxStatements {
    let table = table_in(schema);
    let owner = owner_table_in(schema);
    AppOutboxStatements {
        create_table: TypedStatement::with_text(
            "ensure_app_outbox_table",
            format!(
                "CREATE TABLE IF NOT EXISTS {table} (\n    \
                 command_id uuid NOT NULL,\n    \
                 queued_at timestamptz NOT NULL DEFAULT now(),\n    \
                 kind smallint NOT NULL,\n    \
                 payload bytea NOT NULL,\n    \
                 CONSTRAINT perennial_app_outbox_pkey PRIMARY KEY (command_id),\n    \
                 CONSTRAINT perennial_app_outbox_kind_known CHECK (kind BETWEEN 1 AND 8),\n    \
                 CONSTRAINT perennial_app_outbox_payload_length \
                 CHECK (octet_length(payload) BETWEEN 1 AND 268435456)\n) \
                 WITH (fillfactor = 90, autovacuum_vacuum_scale_factor = 0, \
                 autovacuum_vacuum_threshold = 1000)"
            ),
            &[],
        ),
        create_queued_index: TypedStatement::with_text(
            "ensure_app_outbox_queued_index",
            format!(
                "CREATE INDEX IF NOT EXISTS perennial_app_outbox_queued \
                 ON {table} (queued_at, command_id)"
            ),
            &[],
        ),
        create_owner_table: create_owner_table_statement(&owner),
        read_owner: TypedStatement::with_text(
            "read_app_outbox_owner",
            format!("SELECT installation_id FROM {owner}"),
            &[],
        ),
        take_owner: TypedStatement::with_text(
            "take_app_outbox_owner",
            format!(
                "INSERT INTO {owner} (installation_id) VALUES ($1) \
                 ON CONFLICT (only_row) DO NOTHING RETURNING installation_id"
            ),
            &[ParameterType::Uuid],
        ),
        check_table: TypedStatement::with_text(
            "outbox_check_table_exists",
            format!("SELECT 1 AS present FROM {table} LIMIT 0"),
            &[],
        ),
        insert: insert_statement(&table, notice),
        probe_row: TypedStatement::with_text(
            "outbox_probe_app_row",
            format!("SELECT 1 AS present FROM {table} WHERE command_id = $1"),
            &[ParameterType::Uuid],
        ),
        fetch_first_page: fetch_first_page_statement(&table, &owner),
        fetch_page_after: fetch_page_after_statement(&table),
        start_is_queued: start_is_queued_statement(&table),
        delete_row: TypedStatement::with_text(
            "relay_delete_app_outbox_row",
            format!("DELETE FROM {table} WHERE command_id = $1"),
            &[ParameterType::Uuid],
        ),
        delete_rows: TypedStatement::with_text(
            "relay_delete_app_outbox_rows",
            format!("DELETE FROM {table} WHERE command_id = ANY($1)"),
            &[ParameterType::UuidArray],
        ),
    }
}

/// The first page read of a relay pass on `table`: the oldest rows of caller
/// command kinds 1 to 8 (`$1`: the page size), the database time of the read
/// (`read_at`), and the installation in the owner table `owner`
/// (`owner_installation_id`; NULL when it holds none). Pure.
fn fetch_first_page_statement(table: &str, owner: &str) -> TypedStatement {
    TypedStatement::with_text(
        "relay_fetch_app_outbox_first_page",
        format!(
            "SELECT command_id, queued_at, kind, payload, now() AS read_at, \
                    (SELECT o.installation_id FROM {owner} o) AS owner_installation_id \
             FROM {table} \
             WHERE kind IN (1, 2, 3, 4, 5, 6, 7, 8) \
             ORDER BY queued_at ASC, command_id ASC \
             LIMIT $1"
        ),
        &[ParameterType::Int8],
    )
}

/// A later page read of a relay pass on `table`: the rows after the last row
/// the pass read (`$2` `queued_at`, `$3` `command_id`), queued at or before
/// the time of its first read (`$4`); `$1`: the page size. Pure.
fn fetch_page_after_statement(table: &str) -> TypedStatement {
    TypedStatement::with_text(
        "relay_fetch_app_outbox_page_after",
        format!(
            "SELECT command_id, queued_at, kind, payload \
             FROM {table} \
             WHERE kind IN (1, 2, 3, 4, 5, 6, 7, 8) \
               AND (queued_at, command_id) > ($2, $3) \
               AND queued_at <= $4 \
             ORDER BY queued_at ASC, command_id ASC \
             LIMIT $1"
        ),
        &[
            ParameterType::Int8,
            ParameterType::Timestamptz,
            ParameterType::Uuid,
            ParameterType::Timestamptz,
        ],
    )
}

/// Whether a row of `table` that can make the workflow run `$1` is queued. A
/// start, a signal-or-start and a rerun have the id of their run as their
/// command id. A start batch holds the 16 bytes of the id of each of its runs
/// in its payload: the statement searches the oldest `$2` batches, and answers
/// `true` when at least that many are queued. Pure.
fn start_is_queued_statement(table: &str) -> TypedStatement {
    TypedStatement::with_text(
        "relay_start_is_in_app_outbox",
        format!(
            "SELECT CASE \
                 WHEN EXISTS ( \
                     SELECT 1 FROM {table} s WHERE s.command_id = $1 AND s.kind IN (1, 5, 8) \
                 ) THEN true \
                 ELSE ( \
                     SELECT count(*) >= $2 \
                            OR coalesce(bool_or(position(uuid_send($1) IN b.payload) > 0), false) \
                     FROM ( \
                         SELECT q.payload FROM {table} q \
                         WHERE q.kind = 6 \
                         ORDER BY q.queued_at ASC \
                         LIMIT $2 \
                     ) AS b \
                 ) \
             END AS start_is_queued"
        ),
        &[ParameterType::Uuid, ParameterType::Int8],
    )
}

/// The single-statement outbox insert into `table`: it takes the shared
/// call lock `pg_advisory_xact_lock_shared($1, hashtext($2::text))` on the
/// app database, inserts the row with the built-in `now()`, and, with
/// [`OutboxNotice::NotifyAtCommit`], sends `pg_notify($5, $6)` in the same
/// transaction. Returns `command_id`. Pure.
fn insert_statement(table: &str, notice: OutboxNotice) -> TypedStatement {
    let lock_and_insert = format!(
        "WITH lock_acq AS MATERIALIZED ( \
             SELECT pg_advisory_xact_lock_shared($1, hashtext(($2)::text)) \
         ), \
         inserted AS ( \
             INSERT INTO {table} (command_id, queued_at, kind, payload) \
             SELECT $2, now(), $3, $4 \
             FROM lock_acq \
             RETURNING command_id \
         ) "
    );
    match notice {
        OutboxNotice::NoNotice => TypedStatement::with_text(
            "app_outbox_insert",
            format!("{lock_and_insert}SELECT command_id FROM inserted"),
            INSERT_PARAMETERS,
        ),
        OutboxNotice::NotifyAtCommit => TypedStatement::with_text(
            "app_outbox_insert_notify",
            format!(
                "{lock_and_insert}SELECT inserted.command_id \
                 FROM inserted CROSS JOIN (SELECT pg_notify($5, $6)) AS noticed"
            ),
            NOTIFYING_INSERT_PARAMETERS,
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn outbox(schema: &str, notice: OutboxNotice) -> AppOutbox {
        AppOutbox::new(
            AppDatabaseName::parse("orders").expect("name"),
            OutboxSchema::parse(schema).expect("schema"),
            notice,
        )
    }

    /// The committed DDL snapshot of the outbox in the default schema (`public`).
    const INSTALL_SQL_SNAPSHOT: &str = include_str!("app_outbox_install.sql");

    #[test]
    fn the_install_sql_is_its_snapshot() {
        let outbox = outbox("public", OutboxNotice::NoNotice);
        assert_eq!(
            format!("{}\n", outbox.install_sql()),
            INSTALL_SQL_SNAPSHOT,
            "the outbox DDL differs from app_outbox_install.sql"
        );
    }

    #[test]
    fn every_statement_names_the_table_in_the_quoted_schema() {
        let outbox = outbox("App \"Box\"", OutboxNotice::NoNotice);
        let table = "\"App \"\"Box\"\"\".perennial_app_outbox";
        let statements = outbox.statements();
        for statement in [
            &statements.create_table,
            &statements.create_queued_index,
            &statements.create_owner_table,
            &statements.read_owner,
            &statements.take_owner,
            &statements.check_table,
            &statements.insert,
            &statements.probe_row,
            &statements.fetch_first_page,
            &statements.fetch_page_after,
            &statements.start_is_queued,
            &statements.delete_row,
        ] {
            assert!(
                statement.sql().contains(table),
                "{}: {}",
                statement.name(),
                statement.sql()
            );
        }
        assert!(outbox
            .install_sql()
            .starts_with("CREATE TABLE IF NOT EXISTS \"App"));
    }

    #[test]
    fn only_the_outbox_of_a_listening_relay_notifies_at_commit() {
        let listening = outbox("public", OutboxNotice::NotifyAtCommit);
        assert!(listening
            .statements()
            .insert
            .sql()
            .contains("pg_notify($5, $6)"));
        assert_eq!(listening.statements().insert.parameter_types().len(), 6);
        let polled = outbox("public", OutboxNotice::NoNotice);
        assert!(!polled.statements().insert.sql().contains("pg_notify"));
        assert_eq!(polled.statements().insert.parameter_types().len(), 4);
        assert_eq!(
            OutboxNotice::of(&RelayWake::ListenOnDatabaseUrl),
            OutboxNotice::NotifyAtCommit
        );
        assert_eq!(
            OutboxNotice::of(&RelayWake::ListenOnSessionUrl {
                session_url: "postgresql://db/o".to_owned()
            }),
            OutboxNotice::NotifyAtCommit
        );
    }
}
