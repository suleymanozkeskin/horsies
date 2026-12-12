//! The sequenced event feed (design 2.14, 6.6): the sequencer, the packed
//! event decoder, the readers and the lag facts.
//!
//! - [`packed`]: the bytes of one event and of one group.
//! - [`sequencer`]: moves pending groups into `horsies_feed_events` with dense
//!   positions.
//! - [`reader`]: register, unregister, read and current position.
//! - [`event`] and [`decode`]: the typed event family and the decoder of a
//!   packed event into it.
//! - [`health`]: the facts of the sequencer lag and of the reader lags.
//!
//! A write statement of the engine writes its feed group in the same
//! statement; nothing in this module writes a group.

pub(crate) mod decode;
pub(crate) mod event;
pub(crate) mod health;
pub(crate) mod layouts;
pub(crate) mod packed;
pub(crate) mod position;
pub(crate) mod reader;
pub(crate) mod sequencer;

#[cfg(test)]
mod decode_tests;
#[cfg(test)]
mod fault_tests;
#[cfg(test)]
mod health_tests;
#[cfg(test)]
mod leaves_tests;
#[cfg(test)]
pub(crate) mod load_support;
#[cfg(test)]
mod packed_tests;
#[cfg(test)]
mod reader_tests;
#[cfg(test)]
mod sequencer_tests;
#[cfg(test)]
pub(crate) mod support;

/// The channel on which the sequencer rings the doorbell: one notice per
/// sequencer transaction that moved groups. The payload is the last position
/// of the transaction. A read that waits wakes at it.
pub(crate) const FEED_DOORBELL_CHANNEL: &str = "horsies_feed_sequenced";

/// The most events that one window of a read holds (the API bound). A window
/// holds whole groups; a group holds at most this many events, so the first
/// group of a window always fits.
pub(crate) const FEED_PAGE_EVENTS_MAXIMUM: usize = 1_000;
