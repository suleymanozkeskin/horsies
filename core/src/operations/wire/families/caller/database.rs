//! The database of a call in the caller's transaction on the wire:
//! `{"kind": "horsies"}` (v9 `app.transaction(conn)`) or
//! `{"kind": "app", "name": name}` (v9 `app.transaction(conn,
//! database=name)`), and the name that a deferred call record holds for it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::broker::outbox::{AppOutbox, DeferredCallRecord, DeferredCallStorage};
use crate::catalog::InvalidCallCode;
use crate::check::CheckedClient;
use crate::core::config::app_databases::{
    AppDatabaseLocation, AppDatabaseName, APP_DATABASE_NAME_MAX_BYTES,
};
use crate::operations::caller::database::CallerDatabase;
use crate::operations::wire::families::sends::values::{
    inner, member, tagged_json, union_tag, TAG,
};
use crate::operations::wire::read::{ReadFailure, ReadWire, Reader, ShapeCause};
use crate::operations::wire::scalars::Text;
use crate::operations::wire::shape::{WireShape, WireType, WireVariant};
use crate::operations::wire::write::{WireOut, WriteWire};
use crate::refusal::{
    CallField, ContractDefect, CoreComponent, DefectCause, DefectSubject, Failure, HorsiesDefect,
    RefusalKind,
};
use serde_json::Value;

/// The name that the record of a deferred call holds for a call on the
/// horsies database (v9 names no database for `app.transaction(conn)`). An
/// app database of the same name is told apart by the storage of the record.
pub const HORSIES_DATABASE_RECORD_NAME: &str = "horsies";

/// The database that the caller's connection is on, as the call names it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CallerDatabaseWire {
    /// The horsies database.
    Horsies,
    /// The app database of this name in the configuration of the client.
    App(String),
}

impl WireShape for CallerDatabaseWire {
    const SHAPE: WireType = WireType::Tagged {
        tag: TAG,
        variants: &[
            WireVariant {
                tag: "horsies",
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
            "horsies" => Ok(Self::Horsies),
            "app" => inner::<Text<APP_DATABASE_NAME_MAX_BYTES>>(from, "name")
                .map(|name| Self::App(name.0)),
            _ => Err(from.shape(ShapeCause::VariantUnknown)),
        }
    }
}

impl WriteWire for CallerDatabaseWire {
    fn write(&self, out: &mut WireOut) -> Value {
        match self {
            Self::Horsies => tagged_json("horsies", Vec::new()),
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

/// The record name of a call on the horsies database.
pub fn horsies_record_name() -> AppDatabaseName {
    match AppDatabaseName::parse(HORSIES_DATABASE_RECORD_NAME) {
        Ok(name) => name,
        Err(_) => HorsiesDefect {
            subject: DefectSubject::Component(CoreComponent::Dispatch),
            cause: DefectCause::ContractBroken {
                what: ContractDefect::ConstantOutsideItsBound,
            },
        }
        .raise(),
    }
}

/// The database of a call, and the name that its deferred call record holds.
#[derive(Debug, Clone)]
pub struct ResolvedDatabase {
    pub database: CallerDatabase,
    pub record_name: AppDatabaseName,
}

/// The database that `wire` names, in the configuration of `checked`: the
/// horsies database, an entry that shares it, or the outbox of a separate
/// app database.
///
/// Errors: `InvalidCall(APP_DATABASE_NOT_IN_CONFIG, database)` for a name
/// that the configuration does not declare.
pub fn resolve_database(
    checked: &CheckedClient,
    wire: &CallerDatabaseWire,
) -> Result<ResolvedDatabase, Failure> {
    let name = match wire {
        CallerDatabaseWire::Horsies => {
            return Ok(ResolvedDatabase {
                database: CallerDatabase::Horsies,
                record_name: horsies_record_name(),
            })
        }
        CallerDatabaseWire::App(name) => name,
    };
    let declared = checked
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
        AppDatabaseLocation::SameAsHorsiesDatabase => CallerDatabase::Horsies,
        AppDatabaseLocation::Separate(separate) => {
            CallerDatabase::App(AppOutbox::of_declaration(record_name.clone(), separate))
        }
    };
    Ok(ResolvedDatabase {
        database,
        record_name,
    })
}

/// The name that a call answered by this client on the horsies database
/// must hold: the record's own name when the configuration declares it as
/// an entry that shares the horsies database, else
/// [`HORSIES_DATABASE_RECORD_NAME`]. A record of another name is then the
/// refusal `CALL_OF_ANOTHER_DATABASE` of the answer.
pub fn expected_horsies_name(
    checked: &CheckedClient,
    call: &DeferredCallRecord,
) -> AppDatabaseName {
    let shared = checked
        .config()
        .app_databases
        .app_databases()
        .declared(call.app_database.as_str())
        .map(|declared| declared.location().is_same_as_horsies_database());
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
        | (DeferredCallStorage::SeparateAppOutbox, Ok(true)) => horsies_record_name(),
    }
}
