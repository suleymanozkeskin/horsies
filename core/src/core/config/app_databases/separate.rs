//! The declaration of one separate app database: its URL, the schema that
//! holds its outbox table, and how a worker learns that the outbox has new
//! rows (its relay wake).
//!
//! - [`OutboxSchema`]: 1 to [`OUTBOX_SCHEMA_MAX_BYTES`] bytes, no NUL (the
//!   PostgreSQL name limit). Every statement names it as a quoted
//!   identifier ([`OutboxSchema::quoted`]), so any name of the rule is safe.
//! - [`RelayWake`]: LISTEN on the database URL, LISTEN on a session URL of
//!   the same database, or a poll every [`RelayPollEvery`] (at least
//!   [`RELAY_POLL_EVERY_MIN`]). A relay that listens polls until its LISTEN
//!   works, when the database does not answer.
//!
//! The manifest parser builds these types; later code trusts them.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::fmt;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::core::mask_database_url;
use crate::manifest::DatabaseUrl;
use crate::manifest_schema::{IntBound, ManifestValue, ValueType};

/// The longest outbox schema name in bytes: `NAMEDATALEN` − 1 of
/// PostgreSQL. A longer name is cut by the server, so it would name another
/// schema.
pub const OUTBOX_SCHEMA_MAX_BYTES: usize = 63;

/// The schema of an app database that holds its outbox table when the app
/// names none.
pub const DEFAULT_OUTBOX_SCHEMA: &str = "public";

/// The shortest interval of [`RelayWake::Poll`]: a shorter poll of every
/// worker would keep the app database busy with outbox reads.
pub const RELAY_POLL_EVERY_MIN: Duration = Duration::from_micros(RELAY_POLL_EVERY_MICROS_MIN);

/// [`RELAY_POLL_EVERY_MIN`] in microseconds, the bound of the manifest
/// field (100 ms).
pub const RELAY_POLL_EVERY_MICROS_MIN: u64 = 100_000;

/// The longest poll interval that the manifest carries, in microseconds:
/// the caller's choice, bounded only by the integer type.
pub const RELAY_POLL_EVERY_MICROS_MAX: u64 = u64::MAX;

/// The schema that holds the outbox table of a separate app database:
/// 1 to [`OUTBOX_SCHEMA_MAX_BYTES`] bytes with no NUL. Only
/// [`OutboxSchema::parse`] and [`OutboxSchema::public`] construct it.
/// Frozen.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct OutboxSchema(String);

/// Why a text is not an outbox schema name. Names the rule, never the text.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum OutboxSchemaRefused {
    #[error("an outbox schema name is not empty")]
    Empty,
    #[error(
        "an outbox schema name has at most {OUTBOX_SCHEMA_MAX_BYTES} bytes; the name has \
         {given_bytes}"
    )]
    TooLong { given_bytes: usize },
    #[error("byte {position} of an outbox schema name is NUL, which no PostgreSQL name holds")]
    ContainsNul { position: usize },
}

impl OutboxSchema {
    /// The schema `text`, kept as written (case and every byte).
    ///
    /// Errors: [`OutboxSchemaRefused`] for a text outside the rule.
    pub fn parse(text: &str) -> Result<Self, OutboxSchemaRefused> {
        if text.is_empty() {
            return Err(OutboxSchemaRefused::Empty);
        }
        if text.len() > OUTBOX_SCHEMA_MAX_BYTES {
            return Err(OutboxSchemaRefused::TooLong {
                given_bytes: text.len(),
            });
        }
        match text.bytes().position(|byte| byte == 0) {
            Some(position) => Err(OutboxSchemaRefused::ContainsNul { position }),
            None => Ok(Self(text.to_owned())),
        }
    }

    /// The schema [`DEFAULT_OUTBOX_SCHEMA`].
    pub fn public() -> Self {
        Self(DEFAULT_OUTBOX_SCHEMA.to_owned())
    }

    /// The name as written.
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// The name as a quoted SQL identifier: in double quotes, each `"`
    /// doubled, case kept. Pure.
    pub fn quoted(&self) -> String {
        format!("\"{}\"", self.0.replace('"', "\"\""))
    }
}

impl fmt::Display for OutboxSchema {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl TryFrom<String> for OutboxSchema {
    type Error = OutboxSchemaRefused;

    fn try_from(text: String) -> Result<Self, Self::Error> {
        Self::parse(&text)
    }
}

impl From<OutboxSchema> for String {
    fn from(schema: OutboxSchema) -> Self {
        schema.0
    }
}

impl ManifestValue for OutboxSchema {
    const VALUE_TYPE: ValueType = ValueType::Str;
}

/// The poll interval of [`RelayWake::Poll`]: at least
/// [`RELAY_POLL_EVERY_MIN`]. Only [`RelayPollEvery::parse`] constructs it.
/// Frozen.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct RelayPollEvery(Duration);

/// Why a length of time is not a relay poll interval.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum RelayPollEveryRefused {
    #[error(
        "a relay poll interval is at least {} microseconds; the interval is {} microseconds",
        RELAY_POLL_EVERY_MIN.as_micros(),
        .given.as_micros()
    )]
    BelowMinimum { given: Duration },
}

impl RelayPollEvery {
    /// The interval `every`.
    ///
    /// Errors: [`RelayPollEveryRefused::BelowMinimum`] below
    /// [`RELAY_POLL_EVERY_MIN`].
    pub fn parse(every: Duration) -> Result<Self, RelayPollEveryRefused> {
        match every < RELAY_POLL_EVERY_MIN {
            true => Err(RelayPollEveryRefused::BelowMinimum { given: every }),
            false => Ok(Self(every)),
        }
    }

    pub fn get(self) -> Duration {
        self.0
    }
}

/// How a worker learns that the outbox of a separate app database has new
/// rows. Required. A relay that listens polls until its LISTEN works, when the
/// database does not answer.
///
/// `Debug` masks the session URL.
#[derive(Clone, PartialEq, Eq, Hash)]
pub enum RelayWake {
    /// LISTEN through the app database URL. A worker refuses to start when
    /// the URL does not deliver a NOTIFY to a LISTEN (a transaction pooler).
    ListenOnDatabaseUrl,
    /// LISTEN through a session URL of the same database; the relay's pool
    /// keeps the database URL. Never log `session_url`.
    ListenOnSessionUrl { session_url: String },
    /// No LISTEN: the relay reads the outbox every `every`.
    Poll { every: RelayPollEvery },
}

impl fmt::Debug for RelayWake {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ListenOnDatabaseUrl => formatter.write_str("ListenOnDatabaseUrl"),
            Self::ListenOnSessionUrl { session_url } => formatter
                .debug_struct("ListenOnSessionUrl")
                .field("session_url", &mask_database_url(session_url))
                .finish(),
            Self::Poll { every } => formatter
                .debug_struct("Poll")
                .field("every", every)
                .finish(),
        }
    }
}

/// One separate app database: the URL of the relay's pool, the schema of
/// its outbox table, and its relay wake. Frozen.
///
/// `Debug` masks every URL.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct SeparateAppDatabase {
    database_url: String,
    schema: OutboxSchema,
    relay_wake: RelayWake,
}

impl SeparateAppDatabase {
    /// The database at `database_url` with its outbox in `schema`, woken by
    /// `relay_wake`. [`super::AppDatabases::new`] refuses an empty URL.
    pub fn new(
        database_url: impl Into<String>,
        schema: OutboxSchema,
        relay_wake: RelayWake,
    ) -> Self {
        Self {
            database_url: database_url.into(),
            schema,
            relay_wake,
        }
    }

    /// The connection URL. Never log it.
    pub fn database_url(&self) -> &str {
        &self.database_url
    }

    pub fn schema(&self) -> &OutboxSchema {
        &self.schema
    }

    pub fn relay_wake(&self) -> &RelayWake {
        &self.relay_wake
    }
}

impl fmt::Debug for SeparateAppDatabase {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SeparateAppDatabase")
            .field("database_url", &mask_database_url(&self.database_url))
            .field("schema", &self.schema)
            .field("relay_wake", &self.relay_wake)
            .finish()
    }
}

/// The poll interval of the manifest in microseconds:
/// `RELAY_POLL_EVERY_MICROS_MIN..=RELAY_POLL_EVERY_MICROS_MAX`. Only the parser
/// constructs it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "u64", into = "u64")]
pub struct RelayPollEveryMicros(u64);

impl RelayPollEveryMicros {
    /// The interval as a [`RelayPollEvery`]. Pure: the parser checked the
    /// bound.
    pub fn poll_every(self) -> RelayPollEvery {
        RelayPollEvery(Duration::from_micros(self.0))
    }

    /// The manifest form of `every`, in whole microseconds (a part below one
    /// microsecond is rounded up: the interval is never shorter than asked).
    pub fn of(every: RelayPollEvery) -> Self {
        Self(
            u64::try_from(every.0.as_nanos().div_ceil(1_000))
                .unwrap_or(RELAY_POLL_EVERY_MICROS_MAX),
        )
    }
}

impl TryFrom<u64> for RelayPollEveryMicros {
    type Error = RelayPollEveryRefused;

    fn try_from(microseconds: u64) -> Result<Self, Self::Error> {
        match microseconds < RELAY_POLL_EVERY_MICROS_MIN {
            true => Err(RelayPollEveryRefused::BelowMinimum {
                given: Duration::from_micros(microseconds),
            }),
            false => Ok(Self(microseconds)),
        }
    }
}

impl From<RelayPollEveryMicros> for u64 {
    fn from(every: RelayPollEveryMicros) -> Self {
        every.0
    }
}

impl ManifestValue for RelayPollEveryMicros {
    const VALUE_TYPE: ValueType = ValueType::Int(IntBound {
        name: "RELAY_POLL_EVERY_MICROS",
        min: RELAY_POLL_EVERY_MICROS_MIN,
        max: RELAY_POLL_EVERY_MICROS_MAX,
    });
}

/// The manifest form of a [`RelayWake`].
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, perennial_core_derive::ManifestSchema,
)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE", deny_unknown_fields)]
pub enum RelayWakeManifest {
    /// LISTEN through the app database URL.
    #[serde(deserialize_with = "crate::core::config::no_member_after_the_tag")]
    ListenOnDatabaseUrl,
    /// LISTEN through a session URL of the same database.
    ListenOnSessionUrl { session_url: DatabaseUrl },
    /// Read the outbox every `every_micros` microseconds.
    Poll { every_micros: RelayPollEveryMicros },
}

impl RelayWakeManifest {
    /// The relay wake. Pure: the parser checked every rule except an empty
    /// session URL, which [`super::AppDatabases::new`] refuses.
    pub fn relay_wake(&self) -> RelayWake {
        match self {
            Self::ListenOnDatabaseUrl => RelayWake::ListenOnDatabaseUrl,
            Self::ListenOnSessionUrl { session_url } => RelayWake::ListenOnSessionUrl {
                session_url: session_url.expose().to_owned(),
            },
            Self::Poll { every_micros } => RelayWake::Poll {
                every: every_micros.poll_every(),
            },
        }
    }

    /// The manifest form of `wake`. Pure.
    pub fn of(wake: &RelayWake) -> Self {
        match wake {
            RelayWake::ListenOnDatabaseUrl => Self::ListenOnDatabaseUrl,
            RelayWake::ListenOnSessionUrl { session_url } => Self::ListenOnSessionUrl {
                session_url: DatabaseUrl::new(session_url.clone()),
            },
            RelayWake::Poll { every } => Self::Poll {
                every_micros: RelayPollEveryMicros::of(*every),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_outbox_schema_keeps_any_name_of_one_to_sixty_three_bytes_without_nul() {
        for text in ["public", "App Schema", "x\"y'$1", &"s".repeat(63)] {
            assert_eq!(
                OutboxSchema::parse(text).map(String::from),
                Ok(text.to_owned())
            );
        }
        assert_eq!(OutboxSchema::parse(""), Err(OutboxSchemaRefused::Empty));
        assert_eq!(
            OutboxSchema::parse(&"s".repeat(64)),
            Err(OutboxSchemaRefused::TooLong { given_bytes: 64 })
        );
        assert_eq!(
            OutboxSchema::parse("a\0b"),
            Err(OutboxSchemaRefused::ContainsNul { position: 1 })
        );
        assert_eq!(OutboxSchema::public().as_str(), "public");
    }

    #[test]
    fn an_outbox_schema_is_quoted_as_an_identifier_with_each_quote_doubled() {
        let schema = OutboxSchema::parse("App \"Q\" $1").expect("schema");
        assert_eq!(schema.quoted(), "\"App \"\"Q\"\" $1\"");
        assert_eq!(OutboxSchema::public().quoted(), "\"public\"");
    }

    #[test]
    fn a_relay_poll_interval_below_one_hundred_milliseconds_is_refused() {
        assert_eq!(
            RelayPollEvery::parse(Duration::from_millis(99)),
            Err(RelayPollEveryRefused::BelowMinimum {
                given: Duration::from_millis(99)
            })
        );
        let every = RelayPollEvery::parse(RELAY_POLL_EVERY_MIN).expect("the minimum");
        assert_eq!(every.get(), Duration::from_millis(100));
        assert!(RelayPollEveryMicros::try_from(99_999).is_err());
        assert_eq!(
            RelayPollEveryMicros::try_from(250_000).map(|every| every.poll_every().get()),
            Ok(Duration::from_millis(250))
        );
    }

    #[test]
    fn each_relay_wake_has_a_manifest_form_that_round_trips() {
        let wakes = [
            RelayWake::ListenOnDatabaseUrl,
            RelayWake::ListenOnSessionUrl {
                session_url: "postgresql://app:pw@db:5432/orders".to_owned(),
            },
            RelayWake::Poll {
                every: RelayPollEvery::parse(Duration::from_millis(750)).expect("interval"),
            },
        ];
        for wake in wakes {
            let text = serde_json::to_string(&RelayWakeManifest::of(&wake)).expect("json");
            let parsed: RelayWakeManifest = serde_json::from_str(&text).expect("parse");
            assert_eq!(parsed.relay_wake(), wake, "{text}");
        }
        let poll: RelayWakeManifest =
            serde_json::from_str(r#"{"kind":"POLL","every_micros":100000}"#).expect("poll");
        assert!(matches!(poll, RelayWakeManifest::Poll { .. }));
        assert!(serde_json::from_str::<RelayWakeManifest>(
            r#"{"kind":"POLL","every_micros":99999}"#
        )
        .is_err());
        assert!(serde_json::from_str::<RelayWakeManifest>(r#"{"kind":"NOTIFY"}"#).is_err());
    }

    #[test]
    fn the_debug_form_of_a_declaration_masks_every_password() {
        let declared = SeparateAppDatabase::new(
            "postgresql://app:secret_one@db/orders",
            OutboxSchema::public(),
            RelayWake::ListenOnSessionUrl {
                session_url: "postgresql://app:secret_two@direct/orders".to_owned(),
            },
        );
        let text = format!("{declared:?}");
        assert!(
            !text.contains("secret_one") && !text.contains("secret_two"),
            "{text}"
        );
    }
}
