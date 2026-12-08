//! The app databases of an app: the databases whose transactions a send in
//! the caller's transaction joins, each by a name that the app declares.
//!
//! - A name is 1 to [`APP_DATABASE_NAME_MAX_BYTES`] bytes of
//!   `[a-z][a-z0-9_]*`: the PostgreSQL identifier limit, because a database
//!   that holds its own outbox names its objects by the entry name.
//! - An app declares at most [`MAX_APP_DATABASES`] entries.
//! - [`AppDatabaseLocation::SameAsHorsiesDatabase`] means the caller's
//!   transaction runs on the horsies database itself: unkeyed sends/batches run
//!   inline and keyed sends/batches are held in `horsies_caller_commands`.
//! - [`AppDatabaseLocation::Separate`] means the caller's transaction runs on a
//!   separate application PostgreSQL database holding its own
//!   `horsies_app_outbox` table, drained asynchronously by the worker relay.
//!
//! The parser of the manifest builds [`AppDatabases`]; later code trusts it.

use std::collections::BTreeMap;
use std::fmt;

use serde::{Deserialize, Serialize};

use crate::core::error::HorsiesErrorCode;
use crate::core::mask_database_url;
use crate::manifest::DatabaseUrl;
use crate::manifest_schema::{ItemType, ManifestValue, ValueType};

/// The longest app database name in bytes: `NAMEDATALEN` − 1 of PostgreSQL.
pub const APP_DATABASE_NAME_MAX_BYTES: usize = 63;

/// The most app databases that one app declares. A declared bound: each
/// entry is a database whose transactions the app's sends join, and an app
/// that needs more is outside what this build is tested for.
pub const MAX_APP_DATABASES: usize = 64;

/// The name of an app database: 1 to [`APP_DATABASE_NAME_MAX_BYTES`] bytes,
/// a lowercase ASCII letter, then lowercase ASCII letters, digits and `_`.
/// Only [`AppDatabaseName::parse`] constructs it. Frozen.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct AppDatabaseName(String);

/// Why a text is not an app database name. Names the rule, never the text.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum AppDatabaseNameRefused {
    #[error("an app database name is not empty")]
    Empty,
    #[error(
        "an app database name has at most {APP_DATABASE_NAME_MAX_BYTES} bytes; the name has \
         {given_bytes}"
    )]
    TooLong { given_bytes: usize },
    #[error("an app database name starts with a lowercase ASCII letter")]
    FirstNotLowercaseLetter,
    #[error(
        "byte {position} of an app database name is not a lowercase ASCII letter, a digit or `_`"
    )]
    InvalidByte { position: usize },
}

impl AppDatabaseName {
    /// The name `text`.
    ///
    /// Errors: [`AppDatabaseNameRefused`] for a text outside the name rule.
    pub fn parse(text: &str) -> Result<Self, AppDatabaseNameRefused> {
        let bytes = text.as_bytes();
        let Some(first) = bytes.first() else {
            return Err(AppDatabaseNameRefused::Empty);
        };
        if bytes.len() > APP_DATABASE_NAME_MAX_BYTES {
            return Err(AppDatabaseNameRefused::TooLong {
                given_bytes: bytes.len(),
            });
        }
        if !first.is_ascii_lowercase() {
            return Err(AppDatabaseNameRefused::FirstNotLowercaseLetter);
        }
        match bytes
            .iter()
            .position(|byte| !(byte.is_ascii_lowercase() || byte.is_ascii_digit() || *byte == b'_'))
        {
            None => Ok(Self(text.to_owned())),
            Some(position) => Err(AppDatabaseNameRefused::InvalidByte { position }),
        }
    }

    /// The name text.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for AppDatabaseName {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// Where an app database lives.
///
/// `Debug` masks any separate database URL so connection credentials are never
/// written to logs or error displays.
#[derive(Clone, PartialEq, Eq, Hash)]
pub enum AppDatabaseLocation {
    /// The app's tables and the horsies tables are in one database: unkeyed
    /// sends/batches run inline and keyed sends/batches are held in
    /// `horsies_caller_commands`.
    SameAsHorsiesDatabase,
    /// The app's tables live in a separate PostgreSQL database that holds its
    /// own `horsies_app_outbox` table; every caller-transaction call writes an
    /// outbox row relayed to horsies after commit.
    Separate { database_url: String },
}

impl AppDatabaseLocation {
    /// Declares a separate application database reachable at `database_url`.
    pub fn separate(database_url: impl Into<String>) -> Self {
        Self::Separate {
            database_url: database_url.into(),
        }
    }

    /// Whether this entry shares the horsies database.
    pub const fn is_same_as_horsies_database(&self) -> bool {
        matches!(self, Self::SameAsHorsiesDatabase)
    }

    /// Whether this entry is a separate application database with its own outbox.
    pub const fn is_separate(&self) -> bool {
        matches!(self, Self::Separate { .. })
    }

    /// The connection URL when this entry is [`Self::Separate`]. Never log it.
    pub fn database_url(&self) -> Option<&str> {
        match self {
            Self::SameAsHorsiesDatabase => None,
            Self::Separate { database_url } => Some(database_url.as_str()),
        }
    }
}

impl fmt::Debug for AppDatabaseLocation {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::SameAsHorsiesDatabase => formatter.write_str("SameAsHorsiesDatabase"),
            Self::Separate { database_url } => formatter
                .debug_struct("Separate")
                .field("database_url", &mask_database_url(database_url))
                .finish(),
        }
    }
}

/// One declared app database: its name and its location. Built only by
/// [`AppDatabases::declared`]. Frozen.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct DeclaredAppDatabase {
    name: AppDatabaseName,
    location: AppDatabaseLocation,
}

impl DeclaredAppDatabase {
    pub fn name(&self) -> &AppDatabaseName {
        &self.name
    }

    pub fn location(&self) -> &AppDatabaseLocation {
        &self.location
    }
}

/// A send in the caller's transaction named a database that the app does
/// not declare. Nothing was sent.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("the app declares no app database {database:?}; it declares {declared:?}")]
pub struct AppDatabaseNotDeclared {
    /// The name as the caller gave it.
    pub database: String,
    /// The names that the app declares, in name order.
    pub declared: Vec<AppDatabaseName>,
}

/// Why a set of app database entries is refused.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum AppDatabasesRefused {
    /// An entry name breaks the name rule; `position` is the place of the
    /// entry in name order, from 0.
    #[error("app database entry {position}: {cause}")]
    Name {
        position: usize,
        cause: AppDatabaseNameRefused,
    },
    #[error("an app declares at most {MAX_APP_DATABASES} app databases; it declares {given}")]
    TooMany { given: usize },
    /// The entry at `position` repeats the name of an earlier entry.
    #[error("app database entry {position} repeats the name of an earlier entry")]
    Duplicate { position: usize },
    /// A separate app database entry has an empty connection URL.
    #[error("app database entry {position} has an empty database URL")]
    EmptyDatabaseUrl { position: usize },
}

impl AppDatabasesRefused {
    /// The catalog code of the refusal: `HRS-235`
    /// ([`HorsiesErrorCode::ConfigInvalidAppDatabases`]) for every rule. A
    /// client refuses an app config with this code. Pure.
    pub fn code(&self) -> HorsiesErrorCode {
        match self {
            Self::Name { .. }
            | Self::TooMany { .. }
            | Self::Duplicate { .. }
            | Self::EmptyDatabaseUrl { .. } => HorsiesErrorCode::ConfigInvalidAppDatabases,
        }
    }
}

/// The app databases that an app declares: at most [`MAX_APP_DATABASES`],
/// each name once. Empty when the app declares none. Frozen.
///
/// The JSON form is the manifest form ([`AppDatabasesManifest`]): a map from
/// the entry name to its entry, `{"core": {"kind": "SAME_AS_HORSIES_DATABASE"}}`.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(from = "AppDatabasesManifest", into = "AppDatabasesManifest")]
pub struct AppDatabases {
    entries: BTreeMap<AppDatabaseName, AppDatabaseLocation>,
}

impl AppDatabases {
    /// An app that declares no app database: every send in a caller's
    /// transaction is refused with [`AppDatabaseNotDeclared`].
    pub fn none() -> Self {
        Self::default()
    }

    /// The set of `entries`, by name. An entry's location is any value that
    /// converts into an [`AppDatabaseLocation`]: a client passes its own
    /// opaque location value, so its users never match on the core enum.
    ///
    /// Errors: [`AppDatabasesRefused`] for more than [`MAX_APP_DATABASES`]
    /// entries, a name outside the name rule, or a name given twice.
    pub fn new<'a, L: Into<AppDatabaseLocation>>(
        entries: impl IntoIterator<Item = (&'a str, L)>,
    ) -> Result<Self, AppDatabasesRefused> {
        let given: Vec<(&str, L)> = entries.into_iter().collect();
        if given.len() > MAX_APP_DATABASES {
            return Err(AppDatabasesRefused::TooMany { given: given.len() });
        }
        let mut parsed = BTreeMap::new();
        for (position, (name, location)) in given.into_iter().enumerate() {
            let name = AppDatabaseName::parse(name)
                .map_err(|cause| AppDatabasesRefused::Name { position, cause })?;
            let location = location.into();
            if let AppDatabaseLocation::Separate { database_url } = &location {
                if database_url.trim().is_empty() {
                    return Err(AppDatabasesRefused::EmptyDatabaseUrl { position });
                }
            }
            if parsed.insert(name, location).is_some() {
                return Err(AppDatabasesRefused::Duplicate { position });
            }
        }
        Ok(Self { entries: parsed })
    }

    /// The declared database `name`. Hidden from the docs: a client
    /// resolves a name through its own handle and its own type
    /// (`Horsies::app_database` in Rust).
    ///
    /// Errors: [`AppDatabaseNotDeclared`] when the app declares no entry of
    /// that name (also for a text that is not a name).
    #[doc(hidden)]
    pub fn declared(&self, name: &str) -> Result<DeclaredAppDatabase, AppDatabaseNotDeclared> {
        let not_declared = || AppDatabaseNotDeclared {
            database: name.to_owned(),
            declared: self.entries.keys().cloned().collect(),
        };
        let parsed = AppDatabaseName::parse(name).map_err(|_| not_declared())?;
        match self.entries.get(&parsed) {
            Some(location) => Ok(DeclaredAppDatabase {
                name: parsed,
                location: location.clone(),
            }),
            None => Err(not_declared()),
        }
    }

    /// The declared entries, in name order. Hidden from the docs: a client
    /// keeps the location opaque.
    #[doc(hidden)]
    pub fn entries(&self) -> impl Iterator<Item = (&AppDatabaseName, &AppDatabaseLocation)> {
        self.entries.iter()
    }

    /// Separate application databases declared by this app, in name order,
    /// yielding `(name, database_url)`.
    pub fn separate_entries(&self) -> impl Iterator<Item = (&AppDatabaseName, &str)> {
        self.entries
            .iter()
            .filter_map(|(name, location)| location.database_url().map(|url| (name, url)))
    }

    /// The manifest form of the set. Hidden from the docs: the manifest is
    /// the form between a client and the core.
    #[doc(hidden)]
    pub fn manifest(&self) -> AppDatabasesManifest {
        AppDatabasesManifest(
            self.entries
                .iter()
                .map(|(name, location)| {
                    let entry = match location {
                        AppDatabaseLocation::SameAsHorsiesDatabase => {
                            AppDatabaseManifest::SameAsHorsiesDatabase
                        }
                        AppDatabaseLocation::Separate { database_url } => {
                            AppDatabaseManifest::Separate {
                                database_url: DatabaseUrl::new(database_url.clone()),
                            }
                        }
                    };
                    (name.as_str().to_owned(), entry)
                })
                .collect(),
        )
    }
}

/// The manifest form of one app database entry.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, horsies_core_derive::ManifestSchema,
)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE", deny_unknown_fields)]
pub enum AppDatabaseManifest {
    /// The app's tables are in the horsies database.
    SameAsHorsiesDatabase,
    /// The app's tables live in a separate PostgreSQL database with its own
    /// outbox table.
    Separate { database_url: DatabaseUrl },
}

/// The manifest form of the app databases: a map from the entry name to its
/// entry. The parser refuses a name outside the name rule and more than
/// [`MAX_APP_DATABASES`] entries; an app that declares none sends an empty
/// map.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    try_from = "BTreeMap<String, AppDatabaseManifest>",
    into = "BTreeMap<String, AppDatabaseManifest>"
)]
pub struct AppDatabasesManifest(BTreeMap<String, AppDatabaseManifest>);

impl AppDatabasesManifest {
    /// The declared set. Pure: the parser checked every rule.
    pub fn app_databases(&self) -> AppDatabases {
        let entries = self.0.iter().map(|(name, entry)| {
            let location = match entry {
                AppDatabaseManifest::SameAsHorsiesDatabase => {
                    AppDatabaseLocation::SameAsHorsiesDatabase
                }
                AppDatabaseManifest::Separate { database_url } => AppDatabaseLocation::Separate {
                    database_url: database_url.expose().to_owned(),
                },
            };
            (name.as_str(), location)
        });
        AppDatabases::new(entries)
            .expect("the manifest parser admits only entries that AppDatabases admits")
    }
}

impl TryFrom<BTreeMap<String, AppDatabaseManifest>> for AppDatabasesManifest {
    type Error = AppDatabasesRefused;

    fn try_from(entries: BTreeMap<String, AppDatabaseManifest>) -> Result<Self, Self::Error> {
        let manifest = Self(entries);
        let _checked = AppDatabases::new(manifest.0.iter().map(|(name, entry)| {
            let location = match entry {
                AppDatabaseManifest::SameAsHorsiesDatabase => {
                    AppDatabaseLocation::SameAsHorsiesDatabase
                }
                AppDatabaseManifest::Separate { database_url } => AppDatabaseLocation::Separate {
                    database_url: database_url.expose().to_owned(),
                },
            };
            (name.as_str(), location)
        }))?;
        Ok(manifest)
    }
}

impl From<AppDatabasesManifest> for AppDatabases {
    fn from(manifest: AppDatabasesManifest) -> Self {
        manifest.app_databases()
    }
}

impl From<AppDatabases> for AppDatabasesManifest {
    fn from(databases: AppDatabases) -> Self {
        databases.manifest()
    }
}

impl From<AppDatabasesManifest> for BTreeMap<String, AppDatabaseManifest> {
    fn from(manifest: AppDatabasesManifest) -> Self {
        manifest.0
    }
}

impl ManifestValue for AppDatabasesManifest {
    const VALUE_TYPE: ValueType = ValueType::Map(ItemType::Named("AppDatabaseManifest"));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_name_of_the_rule_parses_and_each_break_has_its_cause() {
        for text in [
            "core",
            "a",
            "app_2",
            &"a".repeat(APP_DATABASE_NAME_MAX_BYTES),
        ] {
            assert_eq!(
                AppDatabaseName::parse(text).map(|name| name.0),
                Ok(text.to_owned())
            );
        }
        assert_eq!(
            AppDatabaseName::parse(""),
            Err(AppDatabaseNameRefused::Empty)
        );
        assert_eq!(
            AppDatabaseName::parse(&"a".repeat(APP_DATABASE_NAME_MAX_BYTES + 1)),
            Err(AppDatabaseNameRefused::TooLong {
                given_bytes: APP_DATABASE_NAME_MAX_BYTES + 1
            })
        );
        for text in ["1core", "_core", "Core"] {
            assert_eq!(
                AppDatabaseName::parse(text),
                Err(AppDatabaseNameRefused::FirstNotLowercaseLetter),
                "{text}"
            );
        }
        assert_eq!(
            AppDatabaseName::parse("coRe"),
            Err(AppDatabaseNameRefused::InvalidByte { position: 2 })
        );
        assert_eq!(
            AppDatabaseName::parse("co-re"),
            Err(AppDatabaseNameRefused::InvalidByte { position: 2 })
        );
        assert_eq!(
            AppDatabaseName::parse("cor\u{e9}"),
            Err(AppDatabaseNameRefused::InvalidByte { position: 3 })
        );
    }

    #[test]
    fn a_declared_name_resolves_and_any_other_text_is_not_declared() {
        let databases =
            AppDatabases::new([("core", AppDatabaseLocation::SameAsHorsiesDatabase)]).unwrap();
        let core = databases.declared("core").expect("declared");
        assert_eq!(core.name().as_str(), "core");
        assert_eq!(core.location(), &AppDatabaseLocation::SameAsHorsiesDatabase);
        for text in ["billing", "Core", ""] {
            assert_eq!(
                databases.declared(text),
                Err(AppDatabaseNotDeclared {
                    database: text.to_owned(),
                    declared: vec![AppDatabaseName::parse("core").unwrap()],
                }),
                "{text:?}"
            );
        }
        assert!(matches!(
            AppDatabases::none().declared("core"),
            Err(AppDatabaseNotDeclared { declared, .. }) if declared.is_empty()
        ));
    }

    #[test]
    fn a_set_above_its_bound_or_with_a_bad_name_is_refused() {
        let names: Vec<String> = (0..=MAX_APP_DATABASES)
            .map(|index| format!("d{index}"))
            .collect();
        let too_many = names
            .iter()
            .map(|name| (name.as_str(), AppDatabaseLocation::SameAsHorsiesDatabase));
        assert_eq!(
            AppDatabases::new(too_many),
            Err(AppDatabasesRefused::TooMany {
                given: MAX_APP_DATABASES + 1
            })
        );
        let at_bound = names[..MAX_APP_DATABASES]
            .iter()
            .map(|name| (name.as_str(), AppDatabaseLocation::SameAsHorsiesDatabase));
        assert_eq!(
            AppDatabases::new(at_bound).unwrap().entries().count(),
            MAX_APP_DATABASES
        );
        assert_eq!(
            AppDatabases::new([
                ("core", AppDatabaseLocation::SameAsHorsiesDatabase),
                ("Bad", AppDatabaseLocation::SameAsHorsiesDatabase),
            ]),
            Err(AppDatabasesRefused::Name {
                position: 1,
                cause: AppDatabaseNameRefused::FirstNotLowercaseLetter,
            })
        );
        assert_eq!(
            AppDatabases::new([
                ("core", AppDatabaseLocation::SameAsHorsiesDatabase),
                ("core", AppDatabaseLocation::SameAsHorsiesDatabase),
            ]),
            Err(AppDatabasesRefused::Duplicate { position: 1 })
        );
    }

    /// Every refusal of a set of app databases has the code `HRS-235`.
    #[test]
    fn every_refusal_has_the_app_databases_config_code() {
        for refused in [
            AppDatabasesRefused::TooMany { given: 65 },
            AppDatabasesRefused::Duplicate { position: 1 },
            AppDatabasesRefused::EmptyDatabaseUrl { position: 0 },
            AppDatabasesRefused::Name {
                position: 0,
                cause: AppDatabaseNameRefused::FirstNotLowercaseLetter,
            },
        ] {
            assert_eq!(refused.code().to_string(), "HRS-235", "{refused}");
        }
    }

    #[test]
    fn separate_app_database_round_trips_masks_credentials_and_refuses_empty_url() {
        let secret_url = "postgresql://app_user:super_secret_pw@127.0.0.1:55433/orders";
        let databases = AppDatabases::new([
            ("core", AppDatabaseLocation::SameAsHorsiesDatabase),
            ("orders", AppDatabaseLocation::separate(secret_url)),
        ])
        .unwrap();

        let orders = databases.declared("orders").expect("declared");
        assert!(orders.location().is_separate());
        assert!(!orders.location().is_same_as_horsies_database());
        assert_eq!(orders.location().database_url(), Some(secret_url));

        // Debug output MUST mask credentials.
        let debug_text = format!("{:?}", orders.location());
        assert!(
            !debug_text.contains("super_secret_pw"),
            "Debug must mask database URL password: {debug_text}"
        );

        let separate: Vec<(&str, &str)> = databases
            .separate_entries()
            .map(|(n, u)| (n.as_str(), u))
            .collect();
        assert_eq!(separate, vec![("orders", secret_url)]);

        let manifest_json = serde_json::to_string(&databases.manifest()).unwrap();
        let parsed: AppDatabasesManifest = serde_json::from_str(&manifest_json).unwrap();
        assert_eq!(parsed.app_databases(), databases);

        let direct_json = serde_json::to_string(&databases).unwrap();
        assert_eq!(
            serde_json::from_str::<AppDatabases>(&direct_json).unwrap(),
            databases
        );

        assert_eq!(
            AppDatabases::new([("orders", AppDatabaseLocation::separate("   "))]),
            Err(AppDatabasesRefused::EmptyDatabaseUrl { position: 0 })
        );
        assert!(serde_json::from_str::<AppDatabasesManifest>(
            r#"{"orders":{"kind":"SEPARATE","database_url":""}}"#
        )
        .is_err());
    }

    #[test]
    fn the_manifest_form_round_trips_and_its_parser_applies_the_rules() {
        let databases =
            AppDatabases::new([("core", AppDatabaseLocation::SameAsHorsiesDatabase)]).unwrap();
        let text = serde_json::to_string(&databases.manifest()).unwrap();
        assert_eq!(text, r#"{"core":{"kind":"SAME_AS_HORSIES_DATABASE"}}"#);
        let parsed: AppDatabasesManifest = serde_json::from_str(&text).unwrap();
        assert_eq!(parsed.app_databases(), databases);
        let empty: AppDatabasesManifest = serde_json::from_str("{}").unwrap();
        assert_eq!(empty.app_databases(), AppDatabases::none());
        assert!(serde_json::from_str::<AppDatabasesManifest>(
            r#"{"Core":{"kind":"SAME_AS_HORSIES_DATABASE"}}"#
        )
        .is_err());
        assert!(
            serde_json::from_str::<AppDatabasesManifest>(r#"{"core":{"kind":"SEPARATE"}}"#)
                .is_err()
        );
    }

    /// The JSON form of a declared set is its manifest form, and its parser
    /// applies the same rules.
    #[test]
    fn a_declared_set_has_the_json_form_of_the_manifest() {
        let databases =
            AppDatabases::new([("core", AppDatabaseLocation::SameAsHorsiesDatabase)]).unwrap();
        let text = serde_json::to_string(&databases).unwrap();
        assert_eq!(text, r#"{"core":{"kind":"SAME_AS_HORSIES_DATABASE"}}"#);
        assert_eq!(
            serde_json::from_str::<AppDatabases>(&text).unwrap(),
            databases
        );
        assert_eq!(
            serde_json::from_str::<AppDatabases>("{}").unwrap(),
            AppDatabases::none()
        );
        assert!(serde_json::from_str::<AppDatabases>(
            r#"{"Core":{"kind":"SAME_AS_HORSIES_DATABASE"}}"#
        )
        .is_err());
    }
}
