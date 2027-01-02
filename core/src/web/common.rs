//! The answers of the web routes: one error type with a closed code set, and
//! the parsers of the request text. Every refusal is the JSON body
//! `{"code": ..., "detail": ...}`; two different causes never share a code. The detail never
//! holds a text of the database or of its connection ([`DetailText`]). The code
//! `QUERY_VALUE_NOT_ACCEPTED` has more fields: [`RefusedQueryValue`].

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::Serialize;
use uuid::Uuid;

use perennial_core_model::core::defaults::PAGE_MAXIMUM;
use perennial_core_store::broker::BrokerError;

use super::closed_values::value_in;

/// Rows of a page when the request names no size.
pub(crate) const DEFAULT_PAGE_SIZE: usize = 50;

/// The code of a refusal. Each variant is one cause.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[cfg_attr(test, derive(serde::Deserialize))]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub(crate) enum ApiCode {
    /// The user's policy refused the view or the action.
    NotAuthorized,
    /// An action request without the intent header.
    IntentHeaderMissing,
    /// The web UI does not serve the host that the request names.
    HostNotServed,
    /// The access rule of the app could not decide about the caller.
    AccessRuleFailed,
    /// The request text is not valid (path, query, body).
    InvalidInput,
    /// A query parameter takes one value of a closed set, and the text is none
    /// of them.
    QueryValueNotAccepted,
    /// No route serves the path.
    RouteNotFound,
    /// No run of this id was ever recorded.
    RunNotFound,
    /// The retention class of the run dropped it.
    RunDroppedByRetention,
    /// Something other than retention dropped the partition of the run.
    RunDroppedOutsideRetention,
    /// The run is not visible yet and may still commit.
    RunNotFoundMayStillCommit,
    /// A key value names no key of a run limit whose scope is not the input
    /// field.
    RunLimitHasNoKeyField,
    /// A creating-run key names no key of a run limit whose scope is not the
    /// creating run.
    RunLimitNotKeyedByCreatingRun,
    /// No worker has the number.
    WorkerNotFound,
    /// The queue is not registered.
    QueueNotRegistered,
    /// The schedule is not registered.
    ScheduleNotRegistered,
    /// The run limit is not registered.
    RunLimitNotRegistered,
    /// The schedule was removed.
    ScheduleWasRemoved,
    /// The storage for the ids of the time of the request does not exist yet.
    IdRangeNotOpen,
    /// An unblock of a run that is in no quarantine.
    NotQuarantined,
    /// An unblock that names a quarantine that is not the current one.
    QuarantineNotCurrent,
    /// A run commanded itself.
    CommandOnOwnRun,
    /// A version move of a graph run.
    VersionMoveOfGraphRun,
    /// A version move to a version that no worker registered.
    WorkflowVersionNotRegistered,
    /// No worker registered the wake-ups of the version.
    WakeUpRouteNotRegistered,
    /// A version move to a version with other run limit facts.
    VersionMoveChangesRunLimit,
    /// A version move that would drop a buffered signal.
    VersionMoveDropsBufferedSignal,
    /// The run ended before the command applied.
    RunAlreadyEnded,
    /// The state of the run does not allow the command.
    CommandNotAllowedInState,
    /// The task runs, and the cancel stops only a task that does not run.
    CancelRefusedTaskRunning,
    /// The command id was used for another command.
    CommandIdReused,
    /// Retention deleted the record of the command id, so the outcome of the
    /// first command cannot be known.
    OutcomeUnknowable,
    /// The task run is a step of a workflow run: command the workflow run.
    TaskRunIsStepOfWorkflowRun,
    /// The database holds no Perennial schema, or an empty one.
    DatabaseSchemaObjectMissing,
    /// A required partition of a live run's window is missing and partition
    /// maintenance does not cover that window.
    DatabasePartitionMissing,
    /// The schema holds no version row: it is not the chain of this build.
    DatabaseSchemaNotOwnChain,
    DatabaseSchemaHasNoUpgradePath,
    /// The schema is of a version above the one of this build.
    DatabaseSchemaNewerThanClient,
    /// The schema is of a version below the one of this build.
    DatabaseSchemaOlderThanClient,
    /// A schema migration was refused because live workers of an older schema
    /// version are still running.
    SchemaMigrationBlockedByOlderWorkers,
    /// A bookkeeping row of the schema records a text that is not the text of
    /// this build's migration.
    DatabaseSchemaVersionDiffersFromClient,
    /// The database was made by a client of another family.
    DatabaseOfOtherClientFamily,
    /// A row of the schema probe did not decode; repeating does not help.
    DatabaseSchemaRowUnreadable,
    /// The database did not answer; the same request may succeed later.
    DatabaseUnavailable,
    /// The commit reply was lost; repeat with the same command id.
    LostReply,
    /// The read failed and repeating does not help.
    ReadFailed,
    /// A page or a stored row did not decode.
    StoredRowRefused,
    /// The page assets are not built into this binary.
    AssetsMissing,
    /// The request body is over the bound of the handler.
    RequestBodyTooLarge,
    /// The worker was declared dead: it drains no more.
    WorkerAlreadyDeclaredDead,
    /// The event stream was asked from a position above the feed.
    FeedPositionAheadOfReader,
    /// The groups after the asked position were dropped.
    FeedGap,
    /// Too many event windows wait at the same time.
    StreamLimitReached,
    /// A refusal that the route's call cannot produce.
    UnexpectedRefusal,
}

/// Where the detail text of a code comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DetailText {
    /// It tells about the request, or about a fact that the core read: the caller gets it.
    OfTheRequest,
    /// The cause can hold a server error or the connection URL. The caller gets this text, and
    /// the log gets the cause.
    Fixed(&'static str),
}

/// The text for a schema that does not fit. `GET /api/meta` gives the versions.
const SCHEMA_DOES_NOT_FIT: &str =
    "the schema of the database does not fit this build; the log of the web host has the cause";

/// The text for an access rule of the app that could not decide.
const ACCESS_NOT_CHECKED: &str =
    "the web UI could not check who asks; the same request may succeed later";

/// The text for a time whose range of ids is not open.
const NO_STORAGE_FOR_THE_TIME: &str =
    "the storage for the time of the request does not exist yet; the same request may succeed later";

impl ApiCode {
    /// What the detail of an answer with this code may hold. Pure.
    const fn detail_text(self) -> DetailText {
        match self {
            Self::DatabaseUnavailable => DetailText::Fixed(
                "the database did not answer; the same request may succeed later",
            ),
            Self::AccessRuleFailed => DetailText::Fixed(ACCESS_NOT_CHECKED),
            Self::LostReply => DetailText::Fixed(
                "the commit reply was lost; repeat with the same command_id",
            ),
            Self::ReadFailed => DetailText::Fixed(
                "the read failed, and a repeat does not help; the log of the web host has the cause",
            ),
            Self::StoredRowRefused | Self::DatabaseSchemaRowUnreadable => DetailText::Fixed(
                "a stored row does not read back; the log of the web host has the cause",
            ),
            Self::UnexpectedRefusal => DetailText::Fixed(
                "the request was refused for a cause that has no code of its own; the log of the \
                 web host has the cause",
            ),
            Self::IdRangeNotOpen => DetailText::Fixed(NO_STORAGE_FOR_THE_TIME),
            Self::DatabasePartitionMissing => DetailText::Fixed(
                "a partition of the database is missing; the log of the web host has the cause",
            ),
            Self::DatabaseSchemaObjectMissing
            | Self::DatabaseSchemaNotOwnChain
            | Self::DatabaseSchemaHasNoUpgradePath
            | Self::DatabaseSchemaNewerThanClient
            | Self::DatabaseSchemaOlderThanClient
            | Self::SchemaMigrationBlockedByOlderWorkers
            | Self::DatabaseSchemaVersionDiffersFromClient
            | Self::DatabaseOfOtherClientFamily => DetailText::Fixed(SCHEMA_DOES_NOT_FIT),
            Self::NotAuthorized
            | Self::IntentHeaderMissing
            | Self::HostNotServed
            | Self::InvalidInput
            | Self::QueryValueNotAccepted
            | Self::RouteNotFound
            | Self::RunNotFound
            | Self::RunDroppedByRetention
            | Self::RunDroppedOutsideRetention
            | Self::RunNotFoundMayStillCommit
            | Self::RunLimitHasNoKeyField
            | Self::RunLimitNotKeyedByCreatingRun
            | Self::WorkerNotFound
            | Self::QueueNotRegistered
            | Self::ScheduleNotRegistered
            | Self::RunLimitNotRegistered
            | Self::ScheduleWasRemoved
            | Self::NotQuarantined
            | Self::QuarantineNotCurrent
            | Self::CommandOnOwnRun
            | Self::VersionMoveOfGraphRun
            | Self::WorkflowVersionNotRegistered
            | Self::WakeUpRouteNotRegistered
            | Self::VersionMoveChangesRunLimit
            | Self::VersionMoveDropsBufferedSignal
            | Self::RunAlreadyEnded
            | Self::CommandNotAllowedInState
            | Self::CancelRefusedTaskRunning
            | Self::CommandIdReused
            | Self::OutcomeUnknowable
            | Self::TaskRunIsStepOfWorkflowRun
            | Self::AssetsMissing
            | Self::RequestBodyTooLarge
            | Self::WorkerAlreadyDeclaredDead
            | Self::FeedPositionAheadOfReader
            | Self::FeedGap
            | Self::StreamLimitReached => DetailText::OfTheRequest,
        }
    }
}

/// The query value that is outside its closed set.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct RefusedQueryValue {
    /// The name of the query parameter.
    pub(super) parameter: &'static str,
    /// The refused text. Of a parameter that lists several values, the first
    /// refused one in the order of the request.
    pub(super) value: String,
    /// Every value that the parameter accepts.
    pub(super) accepted: Vec<&'static str>,
}

/// The fields of a refusal beside its code and its detail text.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(untagged)]
pub(crate) enum RefusalFacts {
    /// The code and the detail text say everything.
    NoMoreFields {},
    /// Only with [`ApiCode::QueryValueNotAccepted`].
    QueryValue(RefusedQueryValue),
}

#[derive(Debug, Serialize)]
pub(super) struct ErrorBody {
    pub(super) code: ApiCode,
    pub(super) detail: String,
    #[serde(flatten)]
    pub(super) facts: RefusalFacts,
}

/// A refusal: status, code, a detail text and the fields of its code.
#[derive(Debug)]
pub(crate) struct ApiError {
    status: StatusCode,
    code: ApiCode,
    detail: String,
    facts: RefusalFacts,
}

impl ApiError {
    /// The refusal `code`. `cause` is its detail, when the caller may read it. Else the detail is
    /// the fixed text of the code, and `cause` goes to the log ([`DetailText`]).
    pub(crate) fn new(status: StatusCode, code: ApiCode, cause: impl Into<String>) -> Self {
        let detail = match code.detail_text() {
            DetailText::OfTheRequest => cause.into(),
            DetailText::Fixed(text) => {
                let cause: String = cause.into();
                tracing::warn!(
                    status = status.as_u16(),
                    code = ?code,
                    %cause,
                    "a web request was answered {}: {cause}",
                    status.as_u16(),
                );
                text.to_owned()
            }
        };
        Self {
            status,
            code,
            detail,
            facts: RefusalFacts::NoMoreFields {},
        }
    }

    /// The refusal of `value` for the query parameter `parameter`, which takes
    /// only the texts in `accepted`.
    pub(crate) fn query_value_not_accepted(
        parameter: &'static str,
        value: &str,
        accepted: Vec<&'static str>,
    ) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            code: ApiCode::QueryValueNotAccepted,
            detail: format!(
                "{parameter} {value:?} is not accepted; accepted values: {}",
                accepted.join(", ")
            ),
            facts: RefusalFacts::QueryValue(RefusedQueryValue {
                parameter,
                value: value.to_owned(),
                accepted,
            }),
        }
    }

    pub(crate) fn invalid(detail: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, ApiCode::InvalidInput, detail)
    }

    pub(crate) fn not_found(code: ApiCode, detail: impl Into<String>) -> Self {
        Self::new(StatusCode::NOT_FOUND, code, detail)
    }

    pub(crate) fn conflict(code: ApiCode, detail: impl Into<String>) -> Self {
        Self::new(StatusCode::CONFLICT, code, detail)
    }

    pub(crate) fn unavailable(detail: impl Into<String>) -> Self {
        Self::new(
            StatusCode::SERVICE_UNAVAILABLE,
            ApiCode::DatabaseUnavailable,
            detail,
        )
    }

    pub(crate) fn forbidden(code: ApiCode, detail: impl Into<String>) -> Self {
        Self::new(StatusCode::FORBIDDEN, code, detail)
    }

    /// The answer for a failed broker operation: 503 when the cause may
    /// clear, 500 when it stays. `what` names the read or the command in the log.
    pub(crate) fn from_broker(what: &str, error: &BrokerError) -> Self {
        let detail = format!("{what} failed: {error}");
        match error.is_retryable() {
            true => Self::unavailable(detail),
            false => Self::new(
                StatusCode::INTERNAL_SERVER_ERROR,
                ApiCode::ReadFailed,
                detail,
            ),
        }
    }

    pub(crate) fn stored_row(what: &str, error: &dyn std::fmt::Display) -> Self {
        Self::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            ApiCode::StoredRowRefused,
            format!("{what}: {error}"),
        )
    }

    pub(crate) fn lost_reply(what: &str) -> Self {
        Self::new(
            StatusCode::SERVICE_UNAVAILABLE,
            ApiCode::LostReply,
            format!("{what}: the commit reply was lost"),
        )
    }
    #[cfg(test)]
    pub(crate) fn detail(&self) -> &str {
        &self.detail
    }
    #[cfg(test)]
    pub(crate) const fn status(&self) -> StatusCode {
        self.status
    }
    #[cfg(test)]
    pub(crate) const fn code(&self) -> ApiCode {
        self.code
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (
            self.status,
            Json(ErrorBody {
                code: self.code,
                detail: self.detail,
                facts: self.facts,
            }),
        )
            .into_response()
    }
}

/// The decoded query text of a request.
#[derive(Debug, Default)]
pub(crate) struct QueryValues(Vec<(String, String)>);

impl QueryValues {
    pub(crate) fn parse(raw: Option<&str>) -> Self {
        Self(
            form_urlencoded::parse(raw.unwrap_or_default().as_bytes())
                .into_owned()
                .collect(),
        )
    }

    /// Refuses the first parameter that the route does not declare.
    pub(crate) fn refuse_unknown(&self, known: &[&str]) -> Result<(), ApiError> {
        match self
            .0
            .iter()
            .find(|(name, _)| !known.contains(&name.as_str()))
        {
            None => Ok(()),
            Some((name, _)) => Err(ApiError::invalid(format!(
                "unknown query parameter {name:?}; known parameters: {}",
                known.join(", ")
            ))),
        }
    }

    /// The last value of `name`.
    pub(crate) fn last(&self, name: &str) -> Option<&str> {
        self.0
            .iter()
            .rev()
            .find(|(key, _)| key == name)
            .map(|(_, value)| value.as_str())
    }

    /// The page size: `size`, or [`DEFAULT_PAGE_SIZE`].
    pub(crate) fn page_size(&self) -> Result<usize, ApiError> {
        match self.last("size") {
            None => Ok(DEFAULT_PAGE_SIZE),
            Some(raw) => match raw.parse::<usize>() {
                Ok(size) if (1..=PAGE_MAXIMUM).contains(&size) => Ok(size),
                Ok(_) | Err(_) => Err(ApiError::invalid(format!(
                    "size must be a whole number from 1 to {PAGE_MAXIMUM}, got {raw:?}"
                ))),
            },
        }
    }

    /// A true or false flag: `true` or `false` as text.
    pub(crate) fn flag(&self, name: &'static str) -> Result<bool, ApiError> {
        match self.last(name) {
            None => Ok(false),
            Some(text) => value_in(name, text, &[("true", true), ("false", false)]),
        }
    }
}

/// The run id of a path segment.
pub(crate) fn parse_run_id(raw: &str) -> Result<Uuid, ApiError> {
    if let Ok(id) = Uuid::parse_str(raw) {
        return Ok(id);
    }
    if let Ok(id) = perennial_core_model::core::id_texts::TaskRunIdText::parse(raw) {
        return Ok(id.0);
    }
    if let Ok(id) = perennial_core_model::core::id_texts::WorkflowRunIdText::parse(raw) {
        return Ok(id.0);
    }
    Err(ApiError::invalid(format!("{raw:?} is not a run id")))
}

/// The whole number of a path segment, at least `minimum`.
pub(crate) fn parse_whole(name: &str, raw: &str, minimum: i64) -> Result<i64, ApiError> {
    match raw.parse::<i64>() {
        Ok(value) if value >= minimum => Ok(value),
        Ok(_) | Err(_) => Err(ApiError::invalid(format!(
            "{name} must be a whole number of {minimum} or more, got {raw:?}"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_cause_of_the_database_is_in_no_detail_and_a_cause_of_the_request_is() {
        let hidden = ApiError::from_broker(
            "task read",
            &BrokerError::RowDecode(perennial_core_db::db::row_decode::RowDecodeError::Shape {
                statement: "read_task",
                reason: "SERVER TEXT".to_owned(),
            }),
        );
        assert!(!hidden.detail().contains("SERVER TEXT"), "{hidden:?}");
        assert!(!hidden.detail().is_empty());
        let shown = ApiError::invalid("size must be a whole number");
        assert_eq!(shown.detail(), "size must be a whole number");
    }

    #[test]
    fn a_page_size_outside_the_bound_is_refused() {
        let query = QueryValues::parse(Some("size=0"));
        assert_eq!(
            query.page_size().expect_err("zero").code(),
            ApiCode::InvalidInput
        );
        let query = QueryValues::parse(Some("size=1001"));
        assert_eq!(
            query.page_size().expect_err("past").status(),
            StatusCode::BAD_REQUEST
        );
        let query = QueryValues::parse(Some("size=1000"));
        assert_eq!(query.page_size().expect("the bound"), 1000);
    }

    #[test]
    fn an_absent_page_size_is_the_default() {
        assert_eq!(
            QueryValues::parse(None).page_size().expect("default"),
            DEFAULT_PAGE_SIZE
        );
    }

    #[test]
    fn an_unknown_parameter_is_refused_with_the_known_ones() {
        let query = QueryValues::parse(Some("size=5&since=1"));
        let refused = query
            .refuse_unknown(&["size"])
            .expect_err("since is unknown");
        assert_eq!(refused.code(), ApiCode::InvalidInput);
        assert!(refused.detail.contains("since"), "{}", refused.detail);
    }

    #[test]
    fn a_flag_takes_only_true_or_false() {
        assert!(QueryValues::parse(Some("live=true"))
            .flag("live")
            .expect("true"));
        assert!(!QueryValues::parse(None).flag("live").expect("absent"));
        assert!(QueryValues::parse(Some("live=1")).flag("live").is_err());
    }

    #[test]
    fn a_run_id_is_a_uuid_or_the_api_text_form_of_a_task_or_workflow_run() {
        let id = Uuid::parse_str("0190a3c0-0000-7000-8000-000000000001").expect("a uuid");
        assert!(parse_run_id("not-a-uuid").is_err());
        assert_eq!(parse_run_id(&id.to_string()).ok(), Some(id));
        let task = perennial_core_model::core::id_texts::TaskRunIdText(id)
            .to_text()
            .expect("a task run text form");
        let workflow = perennial_core_model::core::id_texts::WorkflowRunIdText(id)
            .to_text()
            .expect("a workflow run text form");
        assert_eq!(parse_run_id(&task).ok(), Some(id));
        assert_eq!(parse_run_id(&workflow).ok(), Some(id));
    }

    #[test]
    fn a_path_whole_number_is_read_with_its_sign_and_its_minimum() {
        assert_eq!(parse_whole("version", "1", 1).expect("one"), 1);
        assert_eq!(parse_whole("version", "+7", 1).expect("a plus sign"), 7);
        assert_eq!(parse_whole("size", "0", 0).expect("the minimum"), 0);
        assert_eq!(parse_whole("size", "-3", -5).expect("below zero"), -3);
        for (raw, minimum) in [("0", 1), ("-1", 0), ("-6", -5)] {
            let refused = parse_whole("version", raw, minimum).expect_err("below the minimum");
            assert_eq!(refused.code(), ApiCode::InvalidInput, "{raw}");
            assert_eq!(refused.status(), StatusCode::BAD_REQUEST, "{raw}");
            assert!(refused.detail().contains(raw), "{}", refused.detail());
        }
    }

    #[test]
    fn a_path_whole_number_refuses_text_that_is_no_whole_number_or_overflows() {
        for raw in [
            "",
            " ",
            " 3",
            "3 ",
            "1.0",
            "1e3",
            "0x10",
            "1_000",
            "three",
            "--1",
            "9223372036854775808",
            "-9223372036854775809",
        ] {
            let refused = parse_whole("version", raw, i64::MIN).expect_err(raw);
            assert_eq!(refused.code(), ApiCode::InvalidInput, "{raw:?}");
        }
        assert_eq!(
            parse_whole("version", "9223372036854775807", 1).expect("the largest"),
            i64::MAX
        );
    }

    /// The wire text of each code. A new code fails the typecheck here.
    const fn wire_text(code: ApiCode) -> &'static str {
        match code {
            ApiCode::NotAuthorized => "NOT_AUTHORIZED",
            ApiCode::IntentHeaderMissing => "INTENT_HEADER_MISSING",
            ApiCode::HostNotServed => "HOST_NOT_SERVED",
            ApiCode::AccessRuleFailed => "ACCESS_RULE_FAILED",
            ApiCode::InvalidInput => "INVALID_INPUT",
            ApiCode::QueryValueNotAccepted => "QUERY_VALUE_NOT_ACCEPTED",
            ApiCode::RouteNotFound => "ROUTE_NOT_FOUND",
            ApiCode::RunNotFound => "RUN_NOT_FOUND",
            ApiCode::RunDroppedByRetention => "RUN_DROPPED_BY_RETENTION",
            ApiCode::RunDroppedOutsideRetention => "RUN_DROPPED_OUTSIDE_RETENTION",
            ApiCode::RunNotFoundMayStillCommit => "RUN_NOT_FOUND_MAY_STILL_COMMIT",
            ApiCode::RunLimitHasNoKeyField => "RUN_LIMIT_HAS_NO_KEY_FIELD",
            ApiCode::RunLimitNotKeyedByCreatingRun => "RUN_LIMIT_NOT_KEYED_BY_CREATING_RUN",
            ApiCode::WorkerNotFound => "WORKER_NOT_FOUND",
            ApiCode::QueueNotRegistered => "QUEUE_NOT_REGISTERED",
            ApiCode::ScheduleNotRegistered => "SCHEDULE_NOT_REGISTERED",
            ApiCode::RunLimitNotRegistered => "RUN_LIMIT_NOT_REGISTERED",
            ApiCode::ScheduleWasRemoved => "SCHEDULE_WAS_REMOVED",
            ApiCode::IdRangeNotOpen => "ID_RANGE_NOT_OPEN",
            ApiCode::NotQuarantined => "NOT_QUARANTINED",
            ApiCode::QuarantineNotCurrent => "QUARANTINE_NOT_CURRENT",
            ApiCode::CommandOnOwnRun => "COMMAND_ON_OWN_RUN",
            ApiCode::VersionMoveOfGraphRun => "VERSION_MOVE_OF_GRAPH_RUN",
            ApiCode::WorkflowVersionNotRegistered => "WORKFLOW_VERSION_NOT_REGISTERED",
            ApiCode::WakeUpRouteNotRegistered => "WAKE_UP_ROUTE_NOT_REGISTERED",
            ApiCode::VersionMoveChangesRunLimit => "VERSION_MOVE_CHANGES_RUN_LIMIT",
            ApiCode::VersionMoveDropsBufferedSignal => "VERSION_MOVE_DROPS_BUFFERED_SIGNAL",
            ApiCode::RunAlreadyEnded => "RUN_ALREADY_ENDED",
            ApiCode::CommandNotAllowedInState => "COMMAND_NOT_ALLOWED_IN_STATE",
            ApiCode::CancelRefusedTaskRunning => "CANCEL_REFUSED_TASK_RUNNING",
            ApiCode::CommandIdReused => "COMMAND_ID_REUSED",
            ApiCode::OutcomeUnknowable => "OUTCOME_UNKNOWABLE",
            ApiCode::TaskRunIsStepOfWorkflowRun => "TASK_RUN_IS_STEP_OF_WORKFLOW_RUN",
            ApiCode::DatabaseSchemaObjectMissing => "DATABASE_SCHEMA_OBJECT_MISSING",
            ApiCode::DatabasePartitionMissing => "DATABASE_PARTITION_MISSING",
            ApiCode::DatabaseSchemaNotOwnChain => "DATABASE_SCHEMA_NOT_OWN_CHAIN",
            ApiCode::DatabaseSchemaHasNoUpgradePath => "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH",
            ApiCode::DatabaseSchemaNewerThanClient => "DATABASE_SCHEMA_NEWER_THAN_CLIENT",
            ApiCode::DatabaseSchemaOlderThanClient => "DATABASE_SCHEMA_OLDER_THAN_CLIENT",
            ApiCode::SchemaMigrationBlockedByOlderWorkers => {
                "SCHEMA_MIGRATION_BLOCKED_BY_OLDER_WORKERS"
            }
            ApiCode::DatabaseSchemaVersionDiffersFromClient => {
                "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT"
            }
            ApiCode::DatabaseOfOtherClientFamily => "DATABASE_OF_OTHER_CLIENT_FAMILY",
            ApiCode::DatabaseSchemaRowUnreadable => "DATABASE_SCHEMA_ROW_UNREADABLE",
            ApiCode::DatabaseUnavailable => "DATABASE_UNAVAILABLE",
            ApiCode::LostReply => "LOST_REPLY",
            ApiCode::ReadFailed => "READ_FAILED",
            ApiCode::StoredRowRefused => "STORED_ROW_REFUSED",
            ApiCode::AssetsMissing => "ASSETS_MISSING",
            ApiCode::RequestBodyTooLarge => "REQUEST_BODY_TOO_LARGE",
            ApiCode::WorkerAlreadyDeclaredDead => "WORKER_ALREADY_DECLARED_DEAD",
            ApiCode::FeedPositionAheadOfReader => "FEED_POSITION_AHEAD_OF_READER",
            ApiCode::FeedGap => "FEED_GAP",
            ApiCode::StreamLimitReached => "STREAM_LIMIT_REACHED",
            ApiCode::UnexpectedRefusal => "UNEXPECTED_REFUSAL",
        }
    }

    const EVERY_CODE: [ApiCode; 53] = [
        ApiCode::NotAuthorized,
        ApiCode::IntentHeaderMissing,
        ApiCode::HostNotServed,
        ApiCode::AccessRuleFailed,
        ApiCode::InvalidInput,
        ApiCode::QueryValueNotAccepted,
        ApiCode::RouteNotFound,
        ApiCode::RunNotFound,
        ApiCode::RunDroppedByRetention,
        ApiCode::RunDroppedOutsideRetention,
        ApiCode::RunNotFoundMayStillCommit,
        ApiCode::RunLimitHasNoKeyField,
        ApiCode::RunLimitNotKeyedByCreatingRun,
        ApiCode::WorkerNotFound,
        ApiCode::QueueNotRegistered,
        ApiCode::ScheduleNotRegistered,
        ApiCode::RunLimitNotRegistered,
        ApiCode::ScheduleWasRemoved,
        ApiCode::IdRangeNotOpen,
        ApiCode::NotQuarantined,
        ApiCode::QuarantineNotCurrent,
        ApiCode::CommandOnOwnRun,
        ApiCode::VersionMoveOfGraphRun,
        ApiCode::WorkflowVersionNotRegistered,
        ApiCode::WakeUpRouteNotRegistered,
        ApiCode::VersionMoveChangesRunLimit,
        ApiCode::VersionMoveDropsBufferedSignal,
        ApiCode::RunAlreadyEnded,
        ApiCode::CommandNotAllowedInState,
        ApiCode::CancelRefusedTaskRunning,
        ApiCode::CommandIdReused,
        ApiCode::OutcomeUnknowable,
        ApiCode::TaskRunIsStepOfWorkflowRun,
        ApiCode::DatabaseSchemaObjectMissing,
        ApiCode::DatabasePartitionMissing,
        ApiCode::DatabaseSchemaNotOwnChain,
        ApiCode::DatabaseSchemaHasNoUpgradePath,
        ApiCode::DatabaseSchemaNewerThanClient,
        ApiCode::DatabaseSchemaOlderThanClient,
        ApiCode::SchemaMigrationBlockedByOlderWorkers,
        ApiCode::DatabaseSchemaVersionDiffersFromClient,
        ApiCode::DatabaseOfOtherClientFamily,
        ApiCode::DatabaseSchemaRowUnreadable,
        ApiCode::DatabaseUnavailable,
        ApiCode::LostReply,
        ApiCode::ReadFailed,
        ApiCode::StoredRowRefused,
        ApiCode::AssetsMissing,
        ApiCode::RequestBodyTooLarge,
        ApiCode::WorkerAlreadyDeclaredDead,
        ApiCode::FeedPositionAheadOfReader,
        ApiCode::FeedGap,
        ApiCode::StreamLimitReached,
    ];

    #[test]
    fn the_wire_text_of_every_code_is_pinned_and_no_two_codes_share_one() {
        let mut seen = std::collections::HashSet::new();
        for code in EVERY_CODE {
            let written = serde_json::to_value(code).expect("a code is JSON");
            assert_eq!(written, wire_text(code), "{code:?}");
            assert!(seen.insert(wire_text(code)), "{code:?} shares its text");
        }
        assert_eq!(
            serde_json::to_value(ApiCode::UnexpectedRefusal).expect("JSON"),
            wire_text(ApiCode::UnexpectedRefusal)
        );
        assert_eq!(seen.len(), EVERY_CODE.len());
    }

    #[test]
    fn a_refusal_is_a_json_body_with_its_code_and_its_detail() {
        let refused = ApiError::conflict(ApiCode::RunAlreadyEnded, "the run ended");

        let response = axum::response::IntoResponse::into_response(refused);

        assert_eq!(response.status(), StatusCode::CONFLICT);
    }
}
