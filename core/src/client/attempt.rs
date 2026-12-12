//! The attempt of a running body: its fence and the path of its calls.
//!
//! One type serves every body that has an attempt: a queued attempt in a test
//! runtime, and an inline step in a wake-up child. A queued attempt in a task
//! child reaches the worker parent through a relay transport, which a later
//! package adds as a second variant of [`AttemptTransport`].

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;

use crate::client::{Connected, FaultSeam};
use crate::operations::{dispatch, CallCopy, CallMode, CallOrigin, NoWaitOperation};
use crate::refusal::Refusal;

/// How the operations of an attempt reach the database.
#[derive(Clone)]
pub enum AttemptTransport {
    /// The operation runs in this process on `connected`: a test runtime, and
    /// an inline step in a wake-up child.
    Direct {
        connected: Arc<Connected>,
        faults: FaultSeam,
    },
}

/// The attempt of a running body: its fence and its transport.
#[derive(Clone)]
pub struct AttemptHandle {
    fence: CallOrigin,
    transport: AttemptTransport,
}

impl AttemptHandle {
    /// The attempt that runs its operations in this process on `connected`,
    /// fenced by `fence`, under the fault seam `faults`.
    pub fn direct(
        fence: CallOrigin,
        connected: Arc<Connected>,
        faults: FaultSeam,
    ) -> AttemptHandle {
        AttemptHandle {
            fence,
            transport: AttemptTransport::Direct { connected, faults },
        }
    }

    /// The fence of the attempt.
    pub fn fence(&self) -> CallOrigin {
        self.fence
    }

    /// Runs `op` as this attempt: through `dispatch`, with the fence of the
    /// attempt as the origin of the call. A refusal is a value; a defect
    /// panics with a [`HorsiesDefect`](crate::refusal::HorsiesDefect) payload.
    pub async fn run<O: NoWaitOperation>(&self, op: O) -> Result<O::Answer, Refusal> {
        let mode = CallMode {
            origin: self.fence,
            copy: CallCopy::First,
        };
        match &self.transport {
            AttemptTransport::Direct { connected, faults } => {
                dispatch(connected, op, mode, faults).await
            }
        }
    }
}
