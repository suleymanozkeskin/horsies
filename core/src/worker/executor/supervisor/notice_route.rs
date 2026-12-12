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

/// What a channel does with a `notice_events` frame of its child.
#[derive(Clone)]
pub enum NoticeRoute {
    /// The worker has no event handler, and told its children so: a frame
    /// that comes anyway is dropped and logged once per child.
    Dropped,
    /// The batches go to the sink.
    To(Arc<dyn NoticeSink>),
}

impl NoticeRoute {
    /// Give `batch` to the route.
    pub(super) fn deliver(&self, batch: NoticeBatch) {
        match self {
            Self::Dropped => {}
            Self::To(sink) => sink.offer(batch),
        }
    }
}

impl std::fmt::Debug for NoticeRoute {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Dropped => formatter.write_str("NoticeRoute::Dropped"),
            Self::To(_) => formatter.write_str("NoticeRoute::To"),
        }
    }
}
