//! Where the feed events that a child committed go: the parent side of the
//! `notice_events` frames.
//!
//! The reader task of each child channel gives such a frame to its route
//! before the frame reaches the inbox. The frames of a wake-up child about its
//! wake-ups and the notices never wait for each other.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;

use crate::worker::executor::protocol::NoticeBatch;

/// The taker of the feed events that children committed.
pub trait NoticeSink: Send + Sync {
    /// Take `batch`. Never waits: a sink that cannot hold the batch drops it
    /// and counts the drop.
    fn offer(&self, batch: NoticeBatch);
}

/// The doorbell of the feed sequencer of the worker.
pub trait FeedBell: Send + Sync {
    /// Tell the sequencer that a child committed. Never waits and makes no
    /// statement.
    fn ring(&self);
}

/// What a channel does with the news of its child about the feed: its
/// `notice_events` frames and its `feed_written` frames.
#[derive(Clone)]
pub enum NoticeRoute {
    /// Nothing takes them: a child that serves no wake-up, or a test.
    Dropped,
    /// The worker has no event handler, and told its children so: a
    /// `notice_events` frame that comes anyway is dropped. The bell rings.
    Bell(Arc<dyn FeedBell>),
    /// The batches go to the sink. The bell rings.
    SinkAndBell(Arc<dyn NoticeSink>, Arc<dyn FeedBell>),
}

impl NoticeRoute {
    /// Give `batch` to the route.
    pub(super) fn deliver(&self, batch: NoticeBatch) {
        match self {
            Self::Dropped | Self::Bell(_) => {}
            Self::SinkAndBell(sink, _) => sink.offer(batch),
        }
    }

    /// Ring the bell of the route: a wake-up of the child committed.
    pub(super) fn ring_feed(&self) {
        match self {
            Self::Dropped => {}
            Self::Bell(bell) | Self::SinkAndBell(_, bell) => bell.ring(),
        }
    }
}

impl std::fmt::Debug for NoticeRoute {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Dropped => formatter.write_str("NoticeRoute::Dropped"),
            Self::Bell(_) => formatter.write_str("NoticeRoute::Bell"),
            Self::SinkAndBell(..) => formatter.write_str("NoticeRoute::SinkAndBell"),
        }
    }
}
