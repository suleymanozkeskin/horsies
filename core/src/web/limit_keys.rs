//! `GET /api/run-limits/{limit_name}/keys`: the busiest keys of a run limit,
//! each with its text where a run of the key shows it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;

use axum::extract::{Path, RawQuery, State};
use axum::routing::get;
use axum::{Json, Router};
use chrono::{DateTime, Utc};
use serde::Serialize;
use uuid::Uuid;

use super::app::{open_pools_of, WebState};
use super::codec::RunDetailCodec;
use super::common::{ApiCode, ApiError, QueryValues};
use super::run_parts::SHOWN_VALUE_STORED_BYTES;
use super::time_text::{optional_utc, utc};
use perennial_core_model::core::keys::key_text::canonical_key_text_of_value;
use perennial_core_model::core::value_codec::{
    decode_stored_bytes, CodecContext, CodecRole, CodecRoot, ValueCodec,
};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::ops::limit_keys::{
    read_busiest_keys, BusiestKeys, BusyKey, KeyScope, MemberInput,
};
use perennial_core_store::broker::run_limits::read_run_limit_facts;
use perennial_core_store::history::identity::keys::input_field_limit_key_digest;

const LOG: StatementLog = StatementLog::Off;

/// What a key is, as far as the database and the codec of the app show it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE")]
pub(crate) enum KeyTextView {
    /// The one key of a limit that is keyed by nothing.
    WholeLimit,
    /// The value of the key field: a text or a whole number. Its digest is the
    /// digest of the key.
    Shown {
        value: serde_json::Value,
    },
    /// The key is the run that created the limited runs.
    CreatingRun,
    NotShown {
        reason: KeyNotShown,
    },
}

/// Why the text of a key is not shown: the database keeps its digest, so the
/// text can come only from the input of a run of the key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub(crate) enum KeyNotShown {
    /// No run holds or awaits a place: its places only cool down.
    NoRunOfTheKey,
    /// The input of its run is too large to load for a list.
    InputTooLarge,
    /// The codec of the app does not decode the input.
    InputNotReadable,
    /// The input that the run stores does not hold the value of the key.
    ValueNotInInput,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct BusyKeyView {
    pub key_digest: Uuid,
    pub key: KeyTextView,
    pub held: i32,
    pub cooling: i32,
    pub waiting: i32,
    #[serde(serialize_with = "optional_utc")]
    pub waits_since: Option<DateTime<Utc>>,
}

/// The busiest keys of a limit, the longest wait first.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE")]
pub(crate) enum BusiestKeysView {
    /// No run holds or awaits a place, and no place cools down.
    NoKeyInUse,
    Keys {
        max_open: i32,
        #[serde(serialize_with = "utc")]
        as_of: DateTime<Utc>,
        keys: Vec<BusyKeyView>,
        /// Whether keys in use are left out.
        more: bool,
    },
}

/// The value of `field` in the stored input `bytes`, when it makes the digest
/// `key_digest`. A value that does not is never shown.
fn key_value(
    codec: &dyn ValueCodec,
    limit_name: &str,
    field: &str,
    key_digest: Uuid,
    (bytes, root): (&[u8], CodecRoot),
) -> Result<serde_json::Value, KeyNotShown> {
    let context = CodecContext::new(CodecRole::Input, root);
    let plain = decode_stored_bytes(Some(codec), bytes, &context)
        .map_err(|_| KeyNotShown::InputNotReadable)?;
    let input: serde_json::Value =
        serde_json::from_slice(&plain).map_err(|_| KeyNotShown::ValueNotInInput)?;
    let value = input.get(field).ok_or(KeyNotShown::ValueNotInInput)?;
    let text = canonical_key_text_of_value(value).map_err(|_| KeyNotShown::ValueNotInInput)?;
    match input_field_limit_key_digest(limit_name, field, text.as_bytes()) == key_digest {
        true => Ok(value.clone()),
        false => Err(KeyNotShown::ValueNotInInput),
    }
}

fn key_text(
    codec: &dyn ValueCodec,
    limit_name: &str,
    scope: &KeyScope,
    key: &BusyKey,
) -> KeyTextView {
    let field = match scope {
        KeyScope::WholeLimit => return KeyTextView::WholeLimit,
        KeyScope::CreatingRun => return KeyTextView::CreatingRun,
        KeyScope::InputField(field) => field,
    };
    let shown = match &key.member {
        MemberInput::Stored { bytes, root } => {
            key_value(codec, limit_name, field, key.key_digest, (bytes, *root))
        }
        MemberInput::TooLarge => Err(KeyNotShown::InputTooLarge),
        MemberInput::NoRun | MemberInput::RunGone => Err(KeyNotShown::NoRunOfTheKey),
    };
    match shown {
        Ok(value) => KeyTextView::Shown { value },
        Err(reason) => KeyTextView::NotShown { reason },
    }
}

pub(crate) fn keys_view(
    codec: &dyn ValueCodec,
    limit_name: &str,
    read: &BusiestKeys,
) -> BusiestKeysView {
    BusiestKeysView::Keys {
        max_open: read.max_open,
        as_of: read.as_of,
        keys: read
            .keys
            .iter()
            .map(|key| BusyKeyView {
                key_digest: key.key_digest,
                key: key_text(codec, limit_name, &read.scope, key),
                held: key.held,
                cooling: key.cooling,
                waiting: key.waiters,
                waits_since: key.waits_since,
            })
            .collect(),
        more: read.more,
    }
}

pub(super) fn router() -> Router<WebState> {
    Router::new().route("/run-limits/{limit_name}/keys", get(busiest_keys))
}

/// The page size as the statement takes it: at most `PAGE_MAXIMUM`.
fn size_of(query: &QueryValues) -> Result<u32, ApiError> {
    query.refuse_unknown(&["size"])?;
    u32::try_from(query.page_size()?).map_err(|error| ApiError::invalid(error.to_string()))
}

async fn busiest_keys(
    State(state): State<WebState>,
    Path(limit_name): Path<String>,
    RawQuery(raw): RawQuery,
) -> Result<Json<BusiestKeysView>, ApiError> {
    let size = size_of(&QueryValues::parse(raw.as_deref()))?;
    let connected = state.connect().await?;
    let pools = open_pools_of(&connected)?;
    let pool = pools.main();
    let input_bytes = i32::try_from(SHOWN_VALUE_STORED_BYTES).unwrap_or(i32::MAX);
    let failed = |error| ApiError::from_broker("keys of a run limit", &error);
    let read = read_busiest_keys(pool, LOG, &limit_name, size, input_bytes)
        .await
        .map_err(failed)?;
    match read {
        Some(read) => {
            let codec = RunDetailCodec::new(Arc::clone(connected.codec()));
            Ok(Json(keys_view(&codec, &limit_name, &read)))
        }
        None => match read_run_limit_facts(pool, LOG, &limit_name).await {
            Ok(Some(_)) => Ok(Json(BusiestKeysView::NoKeyInUse)),
            Ok(None) => Err(ApiError::not_found(
                ApiCode::RunLimitNotRegistered,
                format!("no run limit has the name {limit_name:?}"),
            )),
            Err(error) => Err(failed(error)),
        },
    }
}
