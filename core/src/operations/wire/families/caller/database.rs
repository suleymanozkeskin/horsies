//! The database of a call in the caller's transaction on the wire:
//! `{"kind": "engine"}` (v9 `app.transaction(conn)`) or
//! `{"kind": "app", "name": name}` (v9 `app.transaction(conn,
//! database=name)`), and the name that a held call record holds for it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::client_calls::checked_settings::CheckedSettings;
use crate::operations::caller::database::CallerDatabase;
use crate::operations::wire::families::sends::values::{inner, tagged_json, union_tag, TAG};
use perennial_core_model::catalog::InvalidCallCode;
use perennial_core_model::core::config::app_databases::{
    AppDatabaseLocation, AppDatabaseName, APP_DATABASE_NAME_MAX_BYTES,
};
use perennial_core_model::refusal::{
    CallField, ContractDefect, CoreComponent, DefectCause, DefectSubject, Failure, PerennialDefect,
    RefusalKind,
};
use perennial_core_model::wire::read::{ReadFailure, ReadWire, Reader, ShapeCause};
use perennial_core_model::wire::scalars::Text;
use perennial_core_model::wire::shape::{WireShape, WireType, WireVariant};
use perennial_core_model::wire::write::{WireOut, WriteWire};
use perennial_core_store::broker::outbox::{AppOutbox, DeferredCallRecord, DeferredCallStorage};
use perennial_core_store::broker::wire_forms::sends_values::member;
use serde_json::Value;

/// The name that the record of a held call holds for a call on the
/// Perennial database (v9 names no database for `app.transaction(conn)`). An
/// app database of the same name is told apart by the storage of the record.
pub const ENGINE_DATABASE_RECORD_NAME: &str = "engine";

/// The database that the caller's connection is on, as the call names it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CallerDatabaseWire {
    /// The Perennial database.
    Engine,
    /// The app database of this name in the configuration of the client.
    App(String),
}

impl WireShape for CallerDatabaseWire {
    const SHAPE: WireType = WireType::Tagged {
        tag: TAG,
        variants: &[
            WireVariant {
                tag: "engine",
                fields: &[],
            },
            WireVariant {
                tag: "app",
                fields: &[member::<Text<APP_DATABASE_NAME_MAX_BYTES>>("name")],
            },
        ],
    };
}

impl ReadWire for CallerDatabaseWire {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        match union_tag(from, Self::SHAPE)? {
            "engine" => Ok(Self::Engine),
            "app" => inner::<Text<APP_DATABASE_NAME_MAX_BYTES>>(from, "name")
                .map(|name| Self::App(name.0)),
            _ => Err(from.shape(ShapeCause::VariantUnknown)),
        }
    }
}

impl WriteWire for CallerDatabaseWire {
    fn write(&self, out: &mut WireOut) -> Value {
        match self {
            Self::Engine => tagged_json("engine", Vec::new()),
            Self::App(name) => tagged_json(
                "app",
                vec![(
                    "name",
                    Text::<APP_DATABASE_NAME_MAX_BYTES>(name.clone()).write(out),
                )],
            ),
        }
    }
}

/// The record name of a call on the Perennial database.
pub fn engine_record_name() -> AppDatabaseName {
    match AppDatabaseName::parse(ENGINE_DATABASE_RECORD_NAME) {
        Ok(name) => name,
        Err(_) => PerennialDefect {
            subject: DefectSubject::Component(CoreComponent::Dispatch),
            cause: DefectCause::ContractBroken {
                what: ContractDefect::ConstantOutsideItsBound,
            },
        }
        .raise(),
    }
}

/// The database of a call, and the name that its held call record holds.
#[derive(Debug, Clone)]
pub struct ResolvedDatabase {
    pub database: CallerDatabase,
    pub record_name: AppDatabaseName,
}

/// The database that `wire` names, in the configuration of `settings`: the
/// Perennial database, an entry that shares it, or the outbox of a separate
/// app database.
///
/// Errors: `InvalidCall(APP_DATABASE_NOT_IN_CONFIG, database)` for a name
/// that the configuration does not declare.
pub fn resolve_database(
    settings: &CheckedSettings,
    wire: &CallerDatabaseWire,
) -> Result<ResolvedDatabase, Failure> {
    let name = match wire {
        CallerDatabaseWire::Engine => {
            return Ok(ResolvedDatabase {
                database: CallerDatabase::Engine,
                record_name: engine_record_name(),
            })
        }
        CallerDatabaseWire::App(name) => name,
    };
    let declared = settings
        .config()
        .app_databases
        .app_databases()
        .declared(name)
        .map_err(|error| {
            Failure::refused(
                RefusalKind::InvalidCall {
                    code: InvalidCallCode::AppDatabaseNotInConfig,
                    field: CallField::Database,
                },
                &error.to_string(),
            )
        })?;
    let record_name = declared.name().clone();
    let database = match declared.location() {
        AppDatabaseLocation::SameAsEngineDatabase => CallerDatabase::Engine,
        AppDatabaseLocation::Separate(separate) => {
            CallerDatabase::App(AppOutbox::of_declaration(record_name.clone(), separate))
        }
    };
    Ok(ResolvedDatabase {
        database,
        record_name,
    })
}

/// The name that a call answered by this client on the Perennial database
/// must hold: the record's own name when the configuration declares it as
/// an entry that shares the Perennial database, else
/// [`ENGINE_DATABASE_RECORD_NAME`]. A record of another name is then the
/// refusal `CALL_OF_ANOTHER_DATABASE` of the answer.
pub fn expected_perennial_name(
    settings: &CheckedSettings,
    call: &DeferredCallRecord,
) -> AppDatabaseName {
    let shared = settings
        .config()
        .app_databases
        .app_databases()
        .declared(call.app_database.as_str())
        .map(|declared| declared.location().is_same_as_engine_database());
    match (call.storage, shared) {
        (DeferredCallStorage::SameDbInline | DeferredCallStorage::SameDbHeld, Ok(true)) => {
            call.app_database.clone()
        }
        (
            DeferredCallStorage::SameDbInline
            | DeferredCallStorage::SameDbHeld
            | DeferredCallStorage::SeparateAppOutbox,
            Ok(false) | Err(_),
        )
        | (DeferredCallStorage::SeparateAppOutbox, Ok(true)) => engine_record_name(),
    }
}
