//! The served queues of a worker manifest, their registration form, and
//! the bounds of the claim loop's wake-ups.

use std::time::Duration;

use super::*;
use crate::worker::relay::RELAY_LISTEN_SAFETY_PASS_EVERY;
use perennial_core_model::worker_manifest::QueueConcurrencyLimit;

fn priority(value: u32) -> QueuePriority {
    QueuePriority(BoundedU32::try_from(value).expect("a test priority from 1 to 100"))
}

fn tasks(value: u32) -> QueueConcurrency {
    QueueConcurrency::Tasks {
        tasks: QueueConcurrencyLimit(BoundedU32::try_from(value).expect("a test cap in bounds")),
    }
}

fn custom(
    name: &str,
    priority_value: u32,
    max_concurrency: QueueConcurrency,
) -> CustomQueueManifest {
    CustomQueueManifest {
        name: name.to_owned(),
        priority: priority(priority_value),
        max_concurrency,
    }
}

fn served(queues: Vec<CustomQueueManifest>) -> Result<ServedQueues, ServedQueuesRefused> {
    ServedQueues::of_manifest(&Queues::Custom { queues })
}

/// A manifest of the default queue mode serves the one queue `default` at
/// the middle priority (50) with no cap.
#[test]
fn the_default_mode_serves_the_one_default_queue_at_the_middle_priority_with_no_cap() {
    let queues = ServedQueues::of_manifest(&Queues::Default).expect("the default queue is served");

    let [only] = queues.queues() else {
        panic!("one queue: {queues:?}");
    };
    assert_eq!(only.name(), "default");
    assert_eq!(only.priority().0.get(), 50);
    assert_eq!(only.cap(), Cap::Unlimited);
}

/// Every custom queue is served, in the order of the manifest, with its
/// priority and its cap; no limit is no cap.
#[test]
fn every_custom_queue_is_served_in_its_order_with_its_priority_and_cap() {
    let queues = served(vec![
        custom("urgent", 1, tasks(10)),
        custom("bulk", 100, QueueConcurrency::NoLimit),
        custom("reports", 50, tasks(1)),
    ])
    .expect("every queue is served");

    let facts: Vec<(&str, u32, Cap)> = queues
        .queues()
        .iter()
        .map(|queue| (queue.name(), queue.priority().0.get(), queue.cap()))
        .collect();
    assert_eq!(
        facts,
        [
            ("urgent", 1, Cap::at_most(10).expect("10 is a cap")),
            ("bulk", 100, Cap::Unlimited),
            ("reports", 50, Cap::at_most(1).expect("1 is a cap")),
        ]
    );
}

/// The registration form of each served queue is its name, its priority
/// and its permit limit, with the registry's own stripe count; a queue
/// with no cap has no permit limit.
#[test]
fn each_served_queue_declares_its_name_priority_and_permit_limit() {
    let queues = served(vec![
        custom("urgent", 1, tasks(2_147_483_647)),
        custom("bulk", 100, QueueConcurrency::NoLimit),
    ])
    .expect("both queues are served");

    assert_eq!(
        queues.declarations(),
        [
            QueueDeclaration {
                name: "urgent".to_owned(),
                priority: 1,
                permit_limit: Some(i32::MAX),
                stripe_count: None,
            },
            QueueDeclaration {
                name: "bulk".to_owned(),
                priority: 100,
                permit_limit: None,
                stripe_count: None,
            },
        ]
    );
}

/// A custom mode with no queue is refused: the worker would serve nothing.
#[test]
fn a_custom_mode_with_no_queue_is_refused() {
    assert_eq!(served(Vec::new()), Err(ServedQueuesRefused::NoQueue));
}

/// A queue with an empty name is refused with its position.
#[test]
fn a_queue_with_an_empty_name_is_refused_with_its_position() {
    assert_eq!(
        served(vec![
            custom("a", 1, QueueConcurrency::NoLimit),
            custom("", 1, QueueConcurrency::NoLimit),
        ]),
        Err(ServedQueuesRefused::NameEmpty { position: 1 })
    );
}

/// A name of the most bytes is served; one byte more is refused with its
/// position and its length.
#[test]
fn a_queue_name_past_the_most_bytes_is_refused_with_its_length() {
    let longest = "q".repeat(QUEUE_NAME_MAX_BYTES);
    assert!(served(vec![custom(&longest, 1, QueueConcurrency::NoLimit)]).is_ok());

    let too_long = "q".repeat(QUEUE_NAME_MAX_BYTES + 1);
    assert_eq!(
        served(vec![custom(&too_long, 1, QueueConcurrency::NoLimit)]),
        Err(ServedQueuesRefused::NameTooLong {
            position: 0,
            bytes: QUEUE_NAME_MAX_BYTES + 1,
        })
    );
}

/// A queue that repeats the name of an earlier queue is refused with its
/// position and the name.
#[test]
fn a_repeated_queue_name_is_refused_with_its_position() {
    assert_eq!(
        served(vec![
            custom("a", 1, QueueConcurrency::NoLimit),
            custom("b", 2, QueueConcurrency::NoLimit),
            custom("a", 3, tasks(4)),
        ]),
        Err(ServedQueuesRefused::NameRepeated {
            position: 2,
            name: "a".to_owned(),
        })
    );
}

/// A cap of 0 tasks, which the manifest admits, is refused with the queue:
/// a cap is at least 1, and a queue pause stops the claims of a queue.
#[test]
fn a_queue_cap_of_zero_tasks_is_refused_with_the_queue() {
    assert_eq!(
        served(vec![
            custom("a", 1, tasks(1)),
            custom("paused", 1, tasks(0)),
        ]),
        Err(ServedQueuesRefused::CapOfZero {
            queue: "paused".to_owned(),
        })
    );
}

/// The claim loop takes at most 100 pending doorbells at a wake, and runs a
/// claim pass with no doorbell after 5 s; the relay's safety pass of a
/// listening app database is the same interval, so a call through it waits
/// no longer than a claim.
#[test]
fn the_claim_loop_takes_a_hundred_doorbells_per_wake_and_polls_every_five_seconds() {
    assert_eq!(DOORBELLS_TAKEN_PER_WAKE.get(), 100);
    assert_eq!(CLAIM_POLL_INTERVAL, Duration::from_secs(5));
    assert_eq!(RELAY_LISTEN_SAFETY_PASS_EVERY, CLAIM_POLL_INTERVAL);
}
