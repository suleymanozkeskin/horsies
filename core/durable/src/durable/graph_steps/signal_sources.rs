//! The payloads of the signals that the input of one node takes. As the values of the steps
//! ([`super::step_outcomes`]), they come in statements of bounded bytes.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::{BTreeMap, HashMap};

use super::root_dispatch::RootStartContext;
use crate::durable::value_batches::{
    bytes_parameter, first_part_of_values, PlainBytes, ValueSize, STATEMENT_VALUES_BYTES_MAXIMUM,
};
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{ParameterType, Transaction};
use perennial_core_store::broker::claims::is_undefined_table;
use perennial_core_store::broker::core_rows::query_unnamed_in;
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::workflow_engine::leaf_answer::LeafAnswer;

/// The statement that reads the payloads of some signals of a graph run.
const LOAD_SIGNAL_PAYLOADS: &str = "graph_steps_load_signal_payloads";

/// The payload of one signal in its row.
#[derive(Debug)]
enum SignalPayload {
    /// The leaf has no row of the signal.
    NoRow,
    Held(Vec<u8>, ValueSize),
    NotHeld(ValueSize),
}

/// The signals that the input of one node takes, by the step that waited for each.
#[derive(Debug, Default)]
pub(super) struct SignalSources {
    of_step: HashMap<i32, (i64, SignalPayload)>,
}

impl SignalSources {
    /// Reads the sizes of the payloads of `signals`, the signal of each step, and the
    /// payloads as long as they have at most [`STATEMENT_VALUES_BYTES_MAXIMUM`] together, in
    /// one statement; none for no signal. [`LeafAnswer::LeafGone`]: the leaf of the signals
    /// is gone.
    ///
    /// Errors: the statement failed, or a row does not decode.
    pub async fn read_in(
        tx: &mut Transaction<'_>,
        ctx: &RootStartContext<'_>,
        signals: &BTreeMap<i32, i64>,
    ) -> Result<LeafAnswer<Self>, BrokerError> {
        let seqs: Vec<i64> = signals.values().copied().collect();
        let load = load_payloads_in(tx, ctx, &seqs, STATEMENT_VALUES_BYTES_MAXIMUM);
        let LeafAnswer::Answered(mut found) = load.await? else {
            return Ok(LeafAnswer::LeafGone);
        };
        let of_step = signals
            .iter()
            .map(|(step_seq, signal_seq)| {
                // A signal ends one wait, so its seq names one step.
                let payload = found.remove(signal_seq).unwrap_or(SignalPayload::NoRow);
                (*step_seq, (*signal_seq, payload))
            })
            .collect();
        Ok(LeafAnswer::Answered(Self { of_step }))
    }

    /// Whether the payload of the step `step_seq` is in memory, or the step took none of
    /// these signals, or the signal has no row.
    pub fn holds(&self, step_seq: i32) -> bool {
        match self.of_step.get(&step_seq) {
            Some((_, SignalPayload::NotHeld(_))) => false,
            Some((_, SignalPayload::Held(..) | SignalPayload::NoRow)) | None => true,
        }
    }

    /// The size of the plain payload of the step `step_seq`. Pure.
    pub fn plain_bytes_of(&self, step_seq: i32) -> PlainBytes {
        match self.of_step.get(&step_seq) {
            Some((_, SignalPayload::Held(_, size) | SignalPayload::NotHeld(size))) => size.plain,
            Some((_, SignalPayload::NoRow)) | None => PlainBytes::NotKnown,
        }
    }

    /// The stored payload of the step `step_seq`; `None` when the leaf has no row of it.
    ///
    /// Panics: the payload is not in memory ([`Self::holds`]).
    pub fn payload_of(&self, step_seq: i32) -> Option<&[u8]> {
        match self.of_step.get(&step_seq) {
            Some((_, SignalPayload::Held(payload, _))) => Some(payload),
            Some((_, SignalPayload::NoRow)) | None => None,
            Some((signal_seq, SignalPayload::NotHeld(_))) => {
                panic!("graph engine: the payload of signal {signal_seq} is used and was not read")
            }
        }
    }

    /// Reads the payloads of the first of `steps_left` that are not in memory, in one
    /// statement of at most [`STATEMENT_VALUES_BYTES_MAXIMUM`], or one larger payload, and
    /// lets the others go. Answers and errors as [`Self::read_in`].
    pub async fn read_next_part_in(
        &mut self,
        tx: &mut Transaction<'_>,
        ctx: &RootStartContext<'_>,
        steps_left: impl Iterator<Item = i32>,
    ) -> Result<LeafAnswer<()>, BrokerError> {
        let not_held = steps_left.filter_map(|step_seq| match self.of_step.get(&step_seq) {
            Some((signal_seq, SignalPayload::NotHeld(size))) => {
                Some((*signal_seq, size.stored_bytes))
            }
            Some((_, SignalPayload::Held(..) | SignalPayload::NoRow)) | None => None,
        });
        let part = first_part_of_values(not_held);
        for (_, payload) in self.of_step.values_mut() {
            if let SignalPayload::Held(_, size) = payload {
                *payload = SignalPayload::NotHeld(*size);
            }
        }
        let load = load_payloads_in(tx, ctx, &part, usize::MAX);
        let LeafAnswer::Answered(mut found) = load.await? else {
            return Ok(LeafAnswer::LeafGone);
        };
        for (signal_seq, payload) in self.of_step.values_mut() {
            if part.contains(signal_seq) {
                *payload = found.remove(signal_seq).unwrap_or(SignalPayload::NoRow);
            }
        }
        Ok(LeafAnswer::Answered(()))
    }
}

/// The payloads of the signals `signal_seqs` of the run, by their seqs, as long as they
/// have at most `most_bytes` together, and the size of each other one. A signal with no
/// row is not in the answer. Reads only; sends nothing for no signal.
///
/// Errors: the statement failed, or a row does not decode.
async fn load_payloads_in(
    tx: &mut Transaction<'_>,
    ctx: &RootStartContext<'_>,
    signal_seqs: &[i64],
    most_bytes: usize,
) -> Result<LeafAnswer<BTreeMap<i64, SignalPayload>>, BrokerError> {
    if signal_seqs.is_empty() {
        return Ok(LeafAnswer::Answered(BTreeMap::new()));
    }
    let sql = format!(
        "SELECT p.signal_seq, p.payload_bytes, p.payload_plain_bytes, \
                CASE WHEN p.payload_is_here THEN p.payload END AS payload \
         FROM (SELECT signal_seq, payload, octet_length(payload) AS payload_bytes, \
                      CASE WHEN octet_length(payload) > 1 \
                            AND substring(payload FROM 1 FOR 1) = '\\x00'::bytea \
                           THEN octet_length(payload) - 1 END AS payload_plain_bytes, \
                      sum(octet_length(payload)) OVER (ORDER BY signal_seq) <= $4 \
                        AS payload_is_here \
               FROM perennial.{signals_leaf} \
               WHERE workflow_run_id = $1 AND signal_seq = ANY($2) \
                 AND retention_class_id = $3) p",
        signals_leaf = ctx.signals_leaf,
    );
    let read = query_unnamed_in(
        tx,
        ctx.log,
        LOAD_SIGNAL_PAYLOADS,
        &sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int8Array,
            ParameterType::Int2,
            ParameterType::Int8,
        ],
        &[
            &ctx.begun.workflow_run_id,
            &signal_seqs,
            &ctx.begun.retention_class_id,
            &bytes_parameter(most_bytes),
        ],
        ctx.deadline,
    )
    .await;
    let rows = match read {
        Ok(rows) => rows,
        // The leaf of the signals is gone: the input has no payload to take.
        Err(err) if is_undefined_table(&err) => return Ok(LeafAnswer::LeafGone),
        Err(err) => return Err(BrokerError::Statement(err)),
    };
    let not_read = |column: &'static str, cause| RowDecodeError::Column {
        statement: LOAD_SIGNAL_PAYLOADS,
        column,
        cause,
    };
    let mut payloads = BTreeMap::new();
    for row in &rows {
        let signal_seq: i64 = row
            .try_get("signal_seq")
            .map_err(|cause| not_read("signal_seq", cause))?;
        let columns = ("payload_bytes", "payload_plain_bytes");
        let size = ValueSize::of_row(row, LOAD_SIGNAL_PAYLOADS, columns)?;
        let payload: Option<Vec<u8>> = row
            .try_get("payload")
            .map_err(|cause| not_read("payload", cause))?;
        let payload = match payload {
            Some(payload) => SignalPayload::Held(payload, size),
            None => SignalPayload::NotHeld(size),
        };
        let _one_row_each = payloads.insert(signal_seq, payload);
    }
    Ok(LeafAnswer::Answered(payloads))
}
