//! The attempts of one task run whose live output was cut, for a view of the run.
//!
//! The end marker is the last row of the output of an attempt, so the read takes one index step for
//! each attempt, however long the output is. It loads no chunk.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use uuid::Uuid;

use super::{decode_col, resolve_leaf_on, OutputChunkKind, OUTPUT_CHECKOUT_TAG};
use crate::broker::claims::is_undefined_table;
use crate::broker::core_rows::{checkout_batch, read_unnamed_on, StatementLog};
use crate::broker::error::BrokerError;
use perennial_core_db::db::{CorePool, ParameterType};

const LIST_CUT_OUTPUTS: &str = "output_chunks_list_cut_attempts";

/// The output of one attempt that was cut.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CutOutput {
    pub attempt: i16,
    /// The number of the last stored chunk; 0 when no chunk was stored.
    pub last_chunk: i32,
}

/// What the read of the cut outputs of a task run found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum CutOutputList {
    /// The cut outputs in the order of their attempts. Empty: none was cut.
    Listed(Vec<CutOutput>),
    /// The output leaf of the run does not exist (`42P01`): the run has no record.
    MissingLeaf { leaf_name: String },
}

fn cut_outputs_sql(leaf_name: &str) -> String {
    format!(
        "SELECT a.attempt::int2 AS attempt, last.seq - 1 AS last_chunk \
         FROM generate_series(1, $3) AS a(attempt) \
         CROSS JOIN LATERAL ( \
             SELECT seq, kind FROM perennial.{leaf_name} \
             WHERE task_run_id = $1 AND retention_class_id = $2 AND attempt = a.attempt::int2 \
             ORDER BY seq DESC LIMIT 1 \
         ) AS last \
         WHERE last.kind = $4 \
         ORDER BY a.attempt"
    )
}

/// Lists the attempts 1 to `last_attempt` of the task run `task_run_id` whose output was cut.
///
/// Errors: a failed checkout or statement; a row that does not decode; a retention class that is
/// not registered.
pub(crate) async fn list_cut_outputs(
    pool: &CorePool,
    log: StatementLog,
    task_run_id: Uuid,
    retention_class_id: i16,
    last_attempt: i16,
) -> Result<CutOutputList, BrokerError> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &OUTPUT_CHECKOUT_TAG, deadline).await?;
    let table = "perennial_task_run_output";
    let leaf_name = resolve_leaf_on(
        &mut conn,
        log,
        table,
        task_run_id,
        retention_class_id,
        deadline,
    )
    .await?;
    let rows = match read_unnamed_on(
        &mut conn,
        log,
        LIST_CUT_OUTPUTS,
        &cut_outputs_sql(&leaf_name),
        &[
            ParameterType::Uuid,
            ParameterType::Int2,
            ParameterType::Int4,
            ParameterType::Int2,
        ],
        &[
            &task_run_id,
            &retention_class_id,
            &i32::from(last_attempt),
            &OutputChunkKind::EndMarker.to_db_code(),
        ],
        deadline,
    )
    .await
    {
        Ok(rows) => rows,
        Err(failure) if is_undefined_table(&failure) => {
            return Ok(CutOutputList::MissingLeaf { leaf_name });
        }
        Err(failure) => return Err(failure.into()),
    };
    rows.iter()
        .map(|row| {
            Ok(CutOutput {
                attempt: decode_col(row, LIST_CUT_OUTPUTS, "attempt")?,
                last_chunk: decode_col(row, LIST_CUT_OUTPUTS, "last_chunk")?,
            })
        })
        .collect::<Result<_, BrokerError>>()
        .map(CutOutputList::Listed)
}
