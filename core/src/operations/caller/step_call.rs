//! What one call of a database step's body runs on.
//!
//! The step builds a [`StepCall`] for each call, and the call takes it. So a
//! call knows the open transaction of the step and the facts of its run, and
//! it does not know the durable engine.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use uuid::Uuid;

use perennial_core_db::db::{Transaction, WorkDeadline};
use perennial_core_model::core::fault_seam::IdClock;
use perennial_core_model::core::value_codec::ValueCodec;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::outbox::HeldCallOrigin;

/// One call of a database step's body in the open transaction of the step.
///
/// It gives no pool: the step holds a connection of its pool, and in an
/// isolated child process it is the only one, so a call that asks for a second
/// one can never go on. It does not commit and does not roll back: the step
/// ends its transaction, also after a refused call.
pub struct StepCall<'a, 'tx> {
    /// The open transaction of the step.
    pub(crate) tx: &'a mut Transaction<'tx>,
    pub(crate) log: StatementLog,
    /// The time that each unit of the call has from its own start.
    pub(crate) unit_time: Duration,
    pub(crate) codec: &'a dyn ValueCodec,
    /// The largest value that the call may store, in bytes.
    pub(crate) stored_value_limit: usize,
    /// The workflow run whose step makes the call.
    pub(crate) creating_run: Uuid,
    /// The sequence of the step in `creating_run`.
    pub(crate) creating_step_seq: i32,
    /// Where the run ids that the call mints come from.
    pub(crate) ids: IdClock,
}

impl StepCall<'_, '_> {
    /// The deadline of one unit of the call that starts now: the read of the
    /// database clock, or the reads and writes of the operation. Reads the
    /// monotonic clock.
    pub(crate) fn unit_deadline(&self) -> WorkDeadline {
        WorkDeadline::database_step_body(self.unit_time)
    }

    /// The origin that a held command of the call stores: the run and the step
    /// that make the call. Pure.
    pub(crate) const fn held_origin(&self) -> HeldCallOrigin {
        HeldCallOrigin::database_step(self.creating_run, self.creating_step_seq)
    }
}
