//! `GET /api/names`: the registered names of one kind, for the filters of the
//! run lists.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use axum::extract::{RawQuery, State};
use axum::routing::get;
use axum::{Json, Router};
use serde::{Deserialize, Serialize};

use super::app::WebState;
use super::closed_values::value_by_name;
use super::common::{ApiError, QueryValues};
use perennial_core_db::db::{CorePool, ParameterType, TypedStatement};
use perennial_core_model::core::defaults::PAGE_MAXIMUM;
use perennial_core_store::broker::core_rows::{checkout_batch, column, read_on, StatementLog};
use perennial_core_store::broker::BrokerError;

static LIST_TASK_NAMES: TypedStatement = TypedStatement::new(
    "web_list_task_names",
    "SELECT name FROM perennial.perennial_task_names ORDER BY name LIMIT $1",
    &[ParameterType::Int8],
);

static LIST_WORKFLOW_NAMES: TypedStatement = TypedStatement::new(
    "web_list_workflow_names",
    "SELECT name FROM perennial.perennial_workflows ORDER BY name LIMIT $1",
    &[ParameterType::Int8],
);

/// One name more than an answer holds: it tells whether names were left out.
const NAMES_READ: i64 = PAGE_MAXIMUM as i64 + 1;

/// What the names name.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub(crate) enum NameKind {
    Task,
    Workflow,
}

/// The registered names in name order: at most [`PAGE_MAXIMUM`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct NameListView {
    pub names: Vec<String>,
    /// Whether more names are registered than the list holds.
    pub truncated: bool,
}

pub(super) fn router() -> Router<WebState> {
    Router::new().route("/names", get(names))
}

/// Reads the registered names of `kind`: one statement.
///
/// Errors: a failed statement or a row that does not decode.
async fn list_names(
    pool: &CorePool,
    log: StatementLog,
    kind: NameKind,
) -> Result<NameListView, BrokerError> {
    let statement = match kind {
        NameKind::Task => &LIST_TASK_NAMES,
        NameKind::Workflow => &LIST_WORKFLOW_NAMES,
    };
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, statement, deadline).await?;
    let bound = statement.bind().value(&NAMES_READ).finish();
    let rows = read_on(&mut conn, log, &bound, deadline).await?;
    let mut names = rows
        .iter()
        .map(|row| column(row, statement, "name"))
        .collect::<Result<Vec<String>, _>>()?;
    let truncated = names.len() > PAGE_MAXIMUM;
    names.truncate(PAGE_MAXIMUM);
    Ok(NameListView { names, truncated })
}

/// The kind that the query names. Pure.
fn kind_of(query: &QueryValues) -> Result<NameKind, ApiError> {
    query.refuse_unknown(&["kind"])?;
    match query.last("kind") {
        Some(kind) => value_by_name("kind", kind),
        None => Err(ApiError::invalid("the parameter kind is needed")),
    }
}

async fn names(
    State(state): State<WebState>,
    RawQuery(raw): RawQuery,
) -> Result<Json<NameListView>, ApiError> {
    let kind = kind_of(&QueryValues::parse(raw.as_deref()))?;
    let pools = state.open().await?;
    list_names(pools.main(), StatementLog::Off, kind)
        .await
        .map(Json)
        .map_err(|error| ApiError::from_broker("registered names", &error))
}
