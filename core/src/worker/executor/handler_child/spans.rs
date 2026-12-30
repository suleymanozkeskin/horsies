//! The queue of the span frames of a handler child: the facts of the spans of
//! attempts that the worker ended.
//!
//! The parent makes one [`WorkerEndedSpanFrame`] for such an attempt, only
//! when the app exports traces, and offers it to the [`SpanLink`]. An offer
//! never waits: a full queue drops the frame and counts it
//! ([`SpanLink::dropped`]), a closed queue too. The writer of the handler
//! child sends the frames of the [`SpanQueue`] to the child, which makes the
//! spans.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use tokio::sync::mpsc;
use tokio::sync::mpsc::error::{TryRecvError, TrySendError};
use tokio::sync::Mutex;

use crate::worker::executor::protocol::WorkerEndedSpanFrame;

/// The most span frames that wait for the handler child. A frame is under
/// 5 KiB (its trace carrier is the largest field), so the queue holds under
/// 5 MiB. An offer to a full queue drops its frame.
pub const SPAN_QUEUE_CAPACITY: NonZeroUsize = match NonZeroUsize::new(1_024) {
    Some(capacity) => capacity,
    None => panic!("1,024 is not zero"),
};

/// What an offer did with its frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SpanOffer {
    /// The frame waits for the handler child.
    Queued,
    /// The queue holds [`SPAN_QUEUE_CAPACITY`] frames: the frame was dropped
    /// and counted.
    DroppedQueueFull,
    /// The handler child is gone for good: the frame was dropped and
    /// counted.
    DroppedChildDown,
}

/// The parent's end of the queue.
#[derive(Debug, Clone)]
pub struct SpanLink {
    sender: mpsc::Sender<WorkerEndedSpanFrame>,
    dropped: Arc<AtomicU64>,
}

impl SpanLink {
    /// Put `frame` in the queue, or drop and count it. Never waits.
    pub fn offer(&self, frame: WorkerEndedSpanFrame) -> SpanOffer {
        match self.sender.try_send(frame) {
            Ok(()) => SpanOffer::Queued,
            Err(TrySendError::Full(_dropped)) => {
                let _before = self.dropped.fetch_add(1, Ordering::Relaxed);
                SpanOffer::DroppedQueueFull
            }
            Err(TrySendError::Closed(_dropped)) => {
                let _before = self.dropped.fetch_add(1, Ordering::Relaxed);
                SpanOffer::DroppedChildDown
            }
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    /// The frames dropped since the queue was made.
    pub fn dropped(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }
}

/// The writer's end of the queue.
#[derive(Debug)]
pub struct SpanQueue {
    receiver: Mutex<mpsc::Receiver<WorkerEndedSpanFrame>>,
}

impl SpanQueue {
    /// The next frame. When the link is gone and the queue is empty, no frame
    /// comes again: the wait never ends, so the writer waits on its other
    /// sources. One reader at a time: the writer of the child. Cancel safe.
    pub(super) async fn next(&self) -> WorkerEndedSpanFrame {
        let mut receiver = self.receiver.lock().await;
        match receiver.recv().await {
            Some(frame) => frame,
            None => std::future::pending().await,
        }
    }

    /// The frames that wait now, at most [`SPAN_QUEUE_CAPACITY`], in the
    /// order of their offers. Never waits.
    pub fn take_waiting(&self) -> Vec<WorkerEndedSpanFrame> {
        let Ok(mut receiver) = self.receiver.try_lock() else {
            return Vec::new();
        };
        let mut frames = Vec::new();
        while frames.len() < SPAN_QUEUE_CAPACITY.get() {
            match receiver.try_recv() {
                Ok(frame) => frames.push(frame),
                Err(TryRecvError::Empty | TryRecvError::Disconnected) => break,
            }
        }
        frames
    }
}

/// A queue of at most [`SPAN_QUEUE_CAPACITY`] frames: the link that offers
/// them and the queue that the writer reads.
pub fn span_link() -> (SpanLink, SpanQueue) {
    let (sender, receiver) = mpsc::channel(SPAN_QUEUE_CAPACITY.get());
    (
        SpanLink {
            sender,
            dropped: Arc::new(AtomicU64::new(0)),
        },
        SpanQueue {
            receiver: Mutex::new(receiver),
        },
    )
}

#[cfg(any(test, feature = "test-support"))]
/// A queue that no frame ever enters: the app exports no traces.
pub fn no_spans() -> SpanQueue {
    let (_link, queue) = span_link();
    queue
}
