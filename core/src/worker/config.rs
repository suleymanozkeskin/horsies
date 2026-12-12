//! The worker settings that the worker builder reads beside the profile:
//! the queues that the worker serves, and the bounds of the claim loop's
//! wake-ups.
//!
//! - [`ServedQueues::of_manifest`] reads the queues of the worker manifest
//!   once, at the boundary, into a closed type. A worker serves every queue
//!   of its app: no API form picks queues for one worker. The builder
//!   registers them ([`ServedQueues::declarations`] into `register_worker`)
//!   and takes the claim routes of the worker from the registration. The
//!   claim reads the priority and the cap of each queue from the registry.
//! - [`DOORBELLS_TAKEN_PER_WAKE`] and [`CLAIM_POLL_INTERVAL`] are the
//!   library's own bounds of the claim loop: no client sets them.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::HashSet;
use std::num::{NonZeroU32, NonZeroUsize};
use std::time::Duration;

use crate::broker::registries::{QueueDeclaration, QUEUE_NAME_MAX_BYTES};
use crate::core::config::bounded::BoundedU32;
use crate::core::config::queue::{Cap, DEFAULT_QUEUE_NAME, DEFAULT_QUEUE_PRIORITY};
use crate::worker_manifest::{CustomQueueManifest, QueueConcurrency, QueuePriority, Queues};

#[cfg(test)]
mod tests;

/// The most doorbells that the claim loop takes, past the one that woke it,
/// before it runs one claim pass: the doorbells already pending at the wake,
/// so one claim pass answers a burst on several routes. Each route holds at
/// most one pending doorbell. Takes no wait.
pub const DOORBELLS_TAKEN_PER_WAKE: NonZeroUsize = match NonZeroUsize::new(100) {
    Some(count) => count,
    None => panic!("the doorbells taken per wake are above 0"),
};

/// The longest the claim loop waits for a doorbell before it runs a claim
/// pass with none: the bound of the claim delay of a due entry whose
/// doorbell was lost.
pub const CLAIM_POLL_INTERVAL: Duration = Duration::from_secs(5);

/// The priority of the one queue of a manifest of [`Queues::Default`].
const DEFAULT_QUEUE_CLAIM_PRIORITY: QueuePriority =
    QueuePriority(BoundedU32::from_constant(DEFAULT_QUEUE_PRIORITY));

/// One queue that the worker serves: its name (1 to
/// [`QUEUE_NAME_MAX_BYTES`] bytes), the priority of its claims (1 first,
/// 100 last) and its cap of task attempts claimed or running at once. Only
/// [`ServedQueues::of_manifest`] builds it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServedQueue {
    name: String,
    priority: QueuePriority,
    cap: Cap,
}

impl ServedQueue {
    #[cfg(test)]
    pub fn name(&self) -> &str {
        &self.name
    }
    #[cfg(test)]

    pub fn priority(&self) -> QueuePriority {
        self.priority
    }
    #[cfg(test)]

    pub fn cap(&self) -> Cap {
        self.cap
    }

    /// The registration of the queue: its name, priority and permit limit,
    /// with the registry's own stripe count. Pure.
    fn declaration(&self) -> QueueDeclaration {
        let priority = match i16::try_from(self.priority.0.get()) {
            Ok(priority) => priority,
            Err(refused) => unreachable!(
                "a queue priority of at most 100 fits an i16: {} ({refused})",
                self.priority.0.get()
            ),
        };
        let permit_limit = match self.cap {
            Cap::Unlimited => None,
            Cap::AtMost(limit) => match i32::try_from(limit.get()) {
                Ok(limit) => Some(limit),
                Err(refused) => unreachable!(
                    "a parsed queue cap is at most i32::MAX: {} ({refused})",
                    limit.get()
                ),
            },
        };
        QueueDeclaration {
            name: self.name.clone(),
            priority,
            permit_limit,
            stripe_count: None,
        }
    }
}

/// Every queue of the app, which the worker serves: at least one, each name
/// once, in the order of the manifest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServedQueues(Vec<ServedQueue>);

/// Why the queues of a manifest cannot be served. Each cause is a value that
/// the manifest parser admits and the registration of a 0.9.0 worker
/// refuses.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ServedQueuesRefused {
    /// The manifest lists no custom queue: the worker would serve nothing.
    #[error("the manifest lists no queue; a worker serves at least one")]
    NoQueue,
    /// The custom queue at `position` (from 0) has an empty name.
    #[error("the queue at position {position} has an empty name")]
    NameEmpty { position: usize },
    /// The name of the custom queue at `position` (from 0) is longer than
    /// [`QUEUE_NAME_MAX_BYTES`] bytes.
    #[error(
        "the name of the queue at position {position} is {bytes} bytes; the most is \
         {QUEUE_NAME_MAX_BYTES}"
    )]
    NameTooLong { position: usize, bytes: usize },
    /// The custom queue at `position` (from 0) repeats the name of an
    /// earlier queue.
    #[error("the queue at position {position} repeats the name `{name}` of an earlier queue")]
    NameRepeated { position: usize, name: String },
    /// The custom queue `queue` has a cap of 0 tasks. A cap is at least 1;
    /// an operator pauses the claims of a queue with a queue pause instead.
    #[error(
        "the queue `{queue}` has a cap of 0 tasks; a cap is at least 1, and a queue pause \
         stops its claims"
    )]
    CapOfZero { queue: String },
}

impl ServedQueues {
    /// The queues of `queues`: [`Queues::Default`] is the one queue
    /// `default` at the last priority (100) with no cap; [`Queues::Custom`]
    /// is each custom queue in its order. Pure.
    ///
    /// Errors: [`ServedQueuesRefused`] for the first queue that cannot be
    /// served, in the order of the manifest.
    pub fn of_manifest(queues: &Queues) -> Result<ServedQueues, ServedQueuesRefused> {
        match queues {
            Queues::Default => Ok(ServedQueues(vec![ServedQueue {
                name: DEFAULT_QUEUE_NAME.to_owned(),
                priority: DEFAULT_QUEUE_CLAIM_PRIORITY,
                cap: Cap::Unlimited,
            }])),
            Queues::Custom { queues } => custom_queues(queues),
        }
    }

    #[cfg(test)]
    /// The queues, in the order of the manifest.
    pub fn queues(&self) -> &[ServedQueue] {
        &self.0
    }

    /// The queue declarations of the worker's registration, in the order of
    /// the manifest. Pure.
    pub fn declarations(&self) -> Vec<QueueDeclaration> {
        self.0.iter().map(ServedQueue::declaration).collect()
    }
}

/// The served form of the custom queues `queues`. Pure.
///
/// Errors: as [`ServedQueues::of_manifest`].
fn custom_queues(queues: &[CustomQueueManifest]) -> Result<ServedQueues, ServedQueuesRefused> {
    if queues.is_empty() {
        return Err(ServedQueuesRefused::NoQueue);
    }
    let mut names: HashSet<&str> = HashSet::with_capacity(queues.len());
    let mut served = Vec::with_capacity(queues.len());
    for (position, queue) in queues.iter().enumerate() {
        let bytes = queue.name.len();
        match bytes {
            0 => return Err(ServedQueuesRefused::NameEmpty { position }),
            1..=QUEUE_NAME_MAX_BYTES => {}
            _ => return Err(ServedQueuesRefused::NameTooLong { position, bytes }),
        }
        if !names.insert(queue.name.as_str()) {
            return Err(ServedQueuesRefused::NameRepeated {
                position,
                name: queue.name.clone(),
            });
        }
        served.push(ServedQueue {
            name: queue.name.clone(),
            priority: queue.priority,
            cap: queue_cap(&queue.name, queue.max_concurrency)?,
        });
    }
    Ok(ServedQueues(served))
}

/// The cap of the queue `name` from its manifest concurrency. Pure.
///
/// Errors: [`ServedQueuesRefused::CapOfZero`].
fn queue_cap(name: &str, concurrency: QueueConcurrency) -> Result<Cap, ServedQueuesRefused> {
    match concurrency {
        QueueConcurrency::NoLimit => Ok(Cap::Unlimited),
        QueueConcurrency::Tasks { tasks } => match NonZeroU32::new(tasks.0.get()) {
            Some(limit) => Ok(Cap::AtMost(limit)),
            None => Err(ServedQueuesRefused::CapOfZero {
                queue: name.to_owned(),
            }),
        },
    }
}
