//! The events of a workflow run and the error codes that its rows name.
//!
//! An event row and its `perennial_feed_pending` row are written in one SQL
//! statement. A row names an error code by its id in `perennial_error_codes`:
//! the id is read, or registered when the code is new.

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{column, query_in, query_unnamed_in, StatementLog};
use crate::broker::error::BrokerError;
use perennial_core_db::db::{ParameterType, Transaction, TypedStatement, WorkDeadline};
use perennial_core_model::catalog::{WorkflowEventKind, WorkflowRunState};
use perennial_core_model::core::task::error::ErrorCodeText;

static LOOKUP_ERROR_CODE_ID: TypedStatement = TypedStatement::new(
    "durable_lookup_error_code_id",
    "SELECT error_code_id FROM perennial.perennial_error_codes WHERE code = $1",
    &[ParameterType::Text],
);

/// Registers a code with the id after the highest one. It writes nothing, and
/// gives no row, when another writer holds the code or that id: the statement
/// waits for the end of that writer first.
static ENSURE_ERROR_CODE_ID: TypedStatement = TypedStatement::new(
    "durable_ensure_error_code_id",
    "INSERT INTO perennial.perennial_error_codes (error_code_id, code) \
     SELECT (coalesce(max(error_code_id), 0) + 1)::integer, $1 \
     FROM perennial.perennial_error_codes \
     ON CONFLICT DO NOTHING \
     RETURNING error_code_id",
    &[ParameterType::Text],
);

/// The error code `code` of the stored error of `holder`. Pure.
///
/// Errors: `code` breaks the rules of an error code.
pub fn stored_error_code_of(code: &str, holder: &str) -> Result<ErrorCodeText, ContractBreach> {
    ErrorCodeText::parse(code).map_err(|refusal| {
        ContractBreach::does_not_decode(
            format!("the error code of {holder}"),
            format!("its {} bytes are refused: {refusal}", code.len()),
        )
    })
}

/// Resolves or registers an error code name in `perennial_error_codes`, in a
/// READ COMMITTED transaction.
///
/// Two writers that register two new codes at once compute the same id. The
/// later one waits for the earlier one, writes nothing, and computes its id
/// again in a new snapshot. So each pass after the first one follows a commit
/// of another writer, and the deadline of the unit bounds the passes: a
/// statement after it fails.
pub async fn lookup_error_code_id_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    code: &ErrorCodeText,
    deadline: WorkDeadline,
) -> Result<i32, BrokerError> {
    let code = code.as_str();
    loop {
        for statement in [&LOOKUP_ERROR_CODE_ID, &ENSURE_ERROR_CODE_ID] {
            let bound = statement.bind().value(&code).finish();
            let rows = query_in(tx, log, &bound, deadline).await?;
            if let Some(row) = rows.first() {
                return Ok(column(row, statement, "error_code_id")?);
            }
        }
    }
}

/// One workflow run event that a durable path writes: its kind, code, step,
/// data and, for a state change, the stored state that the run has after it.
#[derive(Debug, Clone, Copy)]
pub struct DurableWorkflowEvent<'data> {
    pub at: DateTime<Utc>,
    pub kind: WorkflowEventKind,
    pub code: Option<i16>,
    pub step_seq: Option<i32>,
    pub data: Option<&'data [u8]>,
    /// The state after the event: `Some` exactly for a state change event.
    pub state_after: Option<WorkflowRunState>,
}

/// Inserts a workflow event row and its paired `perennial_feed_pending` row
/// atomically in the same SQL statement. The packed event carries the step and
/// the state after the event in its trailer.
pub async fn insert_durable_workflow_event_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    events_leaf: &str,
    run: (Uuid, i16),
    event: &DurableWorkflowEvent<'_>,
    deadline: WorkDeadline,
) -> Result<i64, BrokerError> {
    let (workflow_run_id, retention_class_id) = run;
    let kind = event.kind.to_db_code();
    let state_after: Option<i16> = event.state_after.map(WorkflowRunState::to_db_code);
    let sql = format!(
        "WITH ins AS ( \
             INSERT INTO perennial.{events_leaf} ( \
                 workflow_run_id, seq, at, step_seq, kind, code, retention_class_id, data \
             ) VALUES ( \
                 $1, pg_catalog.nextval('perennial.perennial_workflow_run_event_seq'::regclass), $2, $3, $4, $5, $6, $7 \
             ) \
             RETURNING workflow_run_id, seq, kind, code, at, data, step_seq \
         ), \
         feed AS ( \
             INSERT INTO perennial.perennial_feed_pending (xact_id, seq, event_count, events) \
             SELECT \
                 pg_current_xact_id()::text::bigint, \
                 pg_catalog.nextval('perennial.perennial_feed_pending_seq'::regclass), \
                 1::smallint, \
                 perennial.perennial_feed_event( \
                     8::smallint, \
                     ins.workflow_run_id, \
                     NULL::uuid, \
                     ins.kind, \
                     ins.code, \
                     ins.seq, \
                     ins.at, \
                     perennial.perennial_feed_workflow_event_data(ins.data, ins.step_seq, $8::smallint), \
                     NULL::text \
                 ) \
             FROM ins \
         ) \
         SELECT seq FROM ins"
    );
    let rows = query_unnamed_in(
        tx,
        log,
        "durable_insert_workflow_event_with_feed",
        &sql,
        &[
            ParameterType::Uuid,
            ParameterType::Timestamptz,
            ParameterType::Int4,
            ParameterType::Int2,
            ParameterType::Int2,
            ParameterType::Int2,
            ParameterType::Bytea,
            ParameterType::Int2,
        ],
        &[
            &workflow_run_id,
            &event.at,
            &event.step_seq,
            &kind,
            &event.code,
            &retention_class_id,
            &event.data,
            &state_after,
        ],
        deadline,
    )
    .await?;
    let Some(row) = rows.first() else {
        return Err(ContractBreach::impossible(
            format!("the event of workflow run {workflow_run_id}"),
            "its insert answered no row",
        )
        .into());
    };
    row.try_get("seq").map_err(|cause| {
        BrokerError::RowDecode(perennial_core_db::db::row_decode::RowDecodeError::Column {
            statement: "durable_insert_workflow_event_with_feed",
            column: "seq",
            cause,
        })
    })
}
