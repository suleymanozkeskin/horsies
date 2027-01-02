//! Bounds of a worker that parts below the worker read too: the event types, the
//! notices of a commit and the due time of a run that no worker could go on with.

use std::time::Duration;

use crate::core::defaults::NO_BODY_RELEASE_DELAY_SECS;

/// The longest the claim loop waits for a doorbell before it runs a claim
/// pass with none: the bound of the claim delay of a due entry whose
/// doorbell was lost.
pub const CLAIM_POLL_INTERVAL: Duration = Duration::from_secs(5);

/// Delay applied when releasing an attempt whose task body is absent, whose
/// value codec temporarily refused decoding before `begin`, or whose claim pass
/// a failure ended: the cause may still hold at the next claim, so the attempt
/// is not due at once.
pub const UNHOSTED_OR_CODEC_RELEASE_DELAY: Duration =
    Duration::from_secs(NO_BODY_RELEASE_DELAY_SECS);

/// Maximum number of suspects allowed in a shared child process incident row.
pub const MAX_INCIDENT_SUSPECTS: usize = 1_000;

/// Maximum task run IDs serialized per task group inside an incident payload so
/// the encoded JSON stays comfortably under `INCIDENT_SUSPECTS_MAXIMUM` (64 KiB).
pub const MAX_IDS_PER_INCIDENT_GROUP: usize = 64;
