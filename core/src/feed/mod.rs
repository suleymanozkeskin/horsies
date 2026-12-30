//! The sequenced event feed (design 2.14, 6.6): the sequencer, the packed
//! event decoder, the readers and the lag facts.
//!
//! - [`packed`]: the bytes of one event and of one group.
//! - [`sequencer`]: moves pending groups into `perennial_feed_events` with dense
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
pub(crate) mod held_call_refused;
pub(crate) mod incident_suspects;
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
#[cfg(any(test, feature = "test-support"))]
pub(crate) mod load_support;
pub(crate) mod notices;
#[cfg(test)]
mod packed_tests;
#[cfg(test)]
mod reader_tests;
#[cfg(test)]
mod sequencer_tests;
#[cfg(any(test, feature = "test-support"))]
pub(crate) mod support;
#[cfg(test)]
mod tap_tests;
