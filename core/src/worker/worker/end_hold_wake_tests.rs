//! The hold of an attempt end lives inside the write future of its
//! dispatch: it drops before the capacity wake of `settle_then_release`, so
//! the claim pass that the wake runs reads the claim gate with the end given
//! back.

use std::sync::{Arc, Mutex};

use chrono::{DateTime, Utc};
use tokio::sync::Notify;
use uuid::Uuid;

use super::{follow_attempt, settle_then_release};
use crate::broker::claims::ClaimRead;
use crate::core::config::payload::PayloadPolicy;
use crate::core::config::ByteSize;
use crate::core::lifecycle::AttemptPlacement;
use crate::events::{AttemptStart, TaskTrace};
use crate::telemetry::trace_carrier::StoredTraceId;
use crate::telemetry::worker::WorkerTelemetry;
use crate::worker::end_write_span::EndHolding;
use crate::worker::executor::protocol::ResultEnvelopeText;
use crate::worker::executor::slots::outcome::{
    read_attempt_end, test_holding, EndView, EndWrites, ReadEnd, ReadHolding,
};
use crate::worker::executor::slots::pool::test_watched_placement;
use crate::worker::executor::slots::{
    AttemptEnd, ClaimedTask, ExecutionClass, RetryFacts, Settlement, Submitted, TaskOrigin,
    TerminalState, WrittenEnd,
};
use crate::worker::queue_cap_hold::StartCount;
use crate::worker::retry::read_stored_options;

/// The longest wait for the capacity wake in this test.
const WAKE_WAIT: std::time::Duration = std::time::Duration::from_secs(10);
/// How long the write of the test holds its end: long enough for a wake
/// sent before the write ended to be read while the end is still held.
const WRITE_TIME: std::time::Duration = std::time::Duration::from_millis(50);

/// A writer that holds each end as the outcome writer does, writes nothing,
/// and notes the held ends of its write.
struct HoldingWriter {
    holding: EndHolding,
    held_in_the_write: Mutex<Vec<(usize, ByteSize)>>,
}

impl EndWrites for HoldingWriter {
    type Read = ReadEnd;

    fn read_end(&self, task: &ClaimedTask, end: AttemptEnd) -> ReadEnd {
        read_attempt_end(
            task,
            end,
            &PayloadPolicy::default(),
            &ReadHolding {
                holding: &self.holding,
                telemetry: &WorkerTelemetry::Off,
            },
        )
    }

    fn view(read: &ReadEnd) -> EndView<'_> {
        read.view()
    }

    async fn write_end(
        &self,
        _task: &ClaimedTask,
        read: ReadEnd,
        _placement: AttemptPlacement,
    ) -> Settlement {
        self.held_in_the_write
            .lock()
            .expect("the held lock is not poisoned")
            .push(self.holding.ends().held());
        tokio::time::sleep(WRITE_TIME).await;
        drop(read);
        Settlement::Written(WrittenEnd::Terminal(TerminalState::Completed))
    }
}

fn claimed() -> ClaimedTask {
    ClaimedTask {
        task_id: Uuid::new_v4(),
        task_name: "end_hold_wake".to_owned(),
        queue_name: "default".to_owned(),
        claimed_at: Utc::now(),
        execution: ExecutionClass::Isolated,
        task_origin: TaskOrigin::Plain,
        retry: RetryFacts {
            retry_count: 0,
            max_retries: 0,
        },
        options: read_stored_options(Some("{}")),
        trace: TaskTrace::NoCarrier,
        trace_id: StoredTraceId::NoTraceId,
    }
}

/// The dispatch of one attempt, as `Worker::dispatch` composes it: the end
/// is held in its write, and the capacity wake finds the held ends empty.
#[tokio::test]
async fn the_hold_of_an_end_drops_before_the_capacity_wake() {
    let writer = HoldingWriter {
        holding: test_holding(),
        held_in_the_write: Mutex::new(Vec::new()),
    };
    let ends = writer.holding.ends().clone();
    let (sender, receiver) = tokio::sync::oneshot::channel();
    let sent = sender.send(AttemptEnd::Result {
        envelope: ResultEnvelopeText::new(
            r#"{"__h_task_result__":true,"ok":3,"err":null}"#.to_owned(),
        ),
        start: AttemptStart::Reported {
            started_at: DateTime::<Utc>::UNIX_EPOCH,
        },
    });
    assert!(sent.is_ok(), "the end waits on its channel");
    let (watch, receipt) = test_watched_placement();
    drop(watch);
    let wake = Arc::new(Notify::new());
    let held_at_the_wake = tokio::spawn({
        let ends = ends.clone();
        let wake = Arc::clone(&wake);
        async move {
            wake.notified().await;
            (ends.held(), ends.holds_any())
        }
    });
    let task = claimed();

    let settle = async {
        let _settled = follow_attempt(
            &writer,
            &WorkerTelemetry::Off,
            &task,
            ClaimRead::now(),
            receipt,
            Submitted::Queued(receiver),
        )
        .await;
    };
    settle_then_release(settle, StartCount::Unchecked, Arc::clone(&wake)).await;

    let in_the_write = writer
        .held_in_the_write
        .into_inner()
        .expect("the held lock is not poisoned");
    assert_eq!(in_the_write.len(), 1);
    assert_eq!(in_the_write[0].0, 1, "the end is held in its write");
    let at_the_wake = tokio::time::timeout(WAKE_WAIT, held_at_the_wake)
        .await
        .expect("the capacity wake comes")
        .expect("the wake reader ends");
    assert_eq!(at_the_wake, ((0, ByteSize::from_bytes(0)), false));
}
