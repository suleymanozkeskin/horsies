//! The payload limit of a pooled connection.
//!
//! The driver keeps the buffers of a connection at their largest size until
//! the connection closes: the client buffer that it encodes each statement
//! into, and the write and read buffers of its socket. After a statement of
//! `S` bytes the connection holds about `S`, because the statement makes the
//! room for all its values before the first one (`super::sized_value`); after a
//! row of `S` bytes its read buffer holds about `S`.
//!
//! - A connection on which one statement sent more than [`PAYLOAD_LIMIT`]
//!   of parameters, or read one row of more than it, leaves its pool when its
//!   checkout guard drops: its client and its driver task end at that moment,
//!   and their buffers with them. A later checkout opens a new connection.
//! - Inside a transaction the connection stays usable: the guard drops after
//!   the commit or the rollback.
//! - A connection whose payloads stayed within the limit goes back to its
//!   pool, and keeps up to about `PAYLOAD_LIMIT` for each of the two until it closes
//!   (`pool_recycle`).
//!
//! The two payloads that the core measures, at the two runs that carry them
//! (`PooledConnection::query` and `PooledConnection::execute`):
//! - sent: the bytes that the driver encodes for the parameter values of one
//!   statement, all in one Bind message (`statement::ParameterBytes`);
//! - read: the bytes of the largest row of one result
//!   (`tokio_postgres::Row::raw_size_bytes`), counted as each row arrives
//!   (`statement::LargestRow`), so the rows read before an error count. The
//!   driver keeps an incomplete message in its read buffer until the message
//!   is whole, so the buffer grows to the largest row, not to the sum of the
//!   rows of a result.
//!
//! Both counts reach the fit of the checkout when the run ends, whatever its
//! outcome. A run whose future is dropped before it ends gives no count: it
//! leaves its connection discarded, and a discarded connection leaves its
//! pool when its guard drops, whatever it carried.

use std::sync::atomic::{AtomicU64, Ordering};

use perennial_core_model::core::ByteSize;

/// The most bytes that one statement may send as parameters, and one row of
/// a result may carry, on a connection that goes back to its pool. A payload of
/// exactly the limit keeps the connection.
///
/// Engine tuning. A lower limit closes more connections, and the next large
/// send pays for a new one; a higher limit lets the pool keep more memory.
/// Correctness does not depend on it.
///
/// What a kept connection saves (PostgreSQL 18.7 on the same Linux x86_64 host,
/// one `bytea` parameter, median): the first send of 5 MiB takes 10 to 11 ms and
/// a later one 2 ms, of 7.5 MiB 13 to 19 ms and 3 ms. A new connection takes 5 ms
/// more.
pub(crate) const PAYLOAD_LIMIT: ByteSize = ByteSize::from_mebibytes(8);

/// One payload that a run carried on its connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Payload {
    /// The bytes that the driver encoded for the parameter values.
    SentParameters(ByteSize),
    /// The bytes of the largest row of the result: each column with its
    /// 4-byte length.
    ReadRow(ByteSize),
}

impl Payload {
    fn size(self) -> ByteSize {
        match self {
            Payload::SentParameters(size) | Payload::ReadRow(size) => size,
        }
    }
}

/// The payload with its size, for the log line of an eviction: `9000000
/// bytes of parameters`, `a row of 9000000 bytes`.
impl std::fmt::Display for Payload {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Payload::SentParameters(size) => {
                write!(formatter, "{} bytes of parameters", size.size_bytes())
            }
            Payload::ReadRow(size) => write!(formatter, "a row of {} bytes", size.size_bytes()),
        }
    }
}

/// The first payload above [`PAYLOAD_LIMIT`] of a checkout, and the
/// statement that carried it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct OversizedPayload {
    pub(crate) statement: &'static str,
    pub(crate) payload: Payload,
}

impl OversizedPayload {
    /// The size of the payload, in bytes.
    pub(crate) fn size_bytes(self) -> u64 {
        self.payload.size().size_bytes()
    }
}

/// What the drop of a checkout guard does with its connection, by the
/// payloads of the checkout. A checkout starts [`PayloadFit::WithinLimit`];
/// the first payload above [`PAYLOAD_LIMIT`] sets
/// [`PayloadFit::EvictOnReturn`], and nothing sets it back.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PayloadFit {
    /// Every payload of the checkout was at most the limit: the connection
    /// goes back to its pool.
    WithinLimit,
    /// A payload passed the limit: the connection leaves its pool when its
    /// guard drops.
    EvictOnReturn(OversizedPayload),
}

impl PayloadFit {
    /// The fit after a run of `statement` that carried `payload`. Pure.
    pub(crate) fn after(self, statement: &'static str, payload: Payload) -> PayloadFit {
        match self {
            PayloadFit::EvictOnReturn(_) => self,
            PayloadFit::WithinLimit if payload.size() > PAYLOAD_LIMIT => {
                PayloadFit::EvictOnReturn(OversizedPayload { statement, payload })
            }
            PayloadFit::WithinLimit => PayloadFit::WithinLimit,
        }
    }
}

/// The connections that left their pool on return for a payload above
/// [`PAYLOAD_LIMIT`]. A discarded connection is not counted: a failure, or
/// a run dropped before its end, takes it out of its pool. One tally serves every pool of a core
/// handle, across a close and a reopen of its pools, so it only grows.
#[derive(Debug, Default)]
pub(crate) struct OversizedEvictions(AtomicU64);

impl OversizedEvictions {
    /// One more connection left its pool for its payload.
    pub(crate) fn count_one(&self) {
        let _before = self.0.fetch_add(1, Ordering::Relaxed);
    }

    /// The connections counted so far.
    pub(crate) fn total(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bytes(count: u64) -> ByteSize {
        ByteSize::from_bytes(count)
    }

    #[test]
    fn the_limit_is_the_byte_cap_of_one_batched_write() {
        assert_eq!(PAYLOAD_LIMIT.size_bytes(), 8 * 1_048_576);
    }

    /// A payload of exactly the limit, in either direction, keeps the
    /// connection in its pool.
    #[test]
    fn a_payload_of_exactly_the_limit_stays_within_it() {
        let limit = PAYLOAD_LIMIT.size_bytes();
        for payload in [
            Payload::SentParameters(bytes(limit)),
            Payload::ReadRow(bytes(limit)),
        ] {
            assert_eq!(
                PayloadFit::WithinLimit.after("probe", payload),
                PayloadFit::WithinLimit,
                "{payload:?}",
            );
        }
    }

    /// One byte above the limit, in either direction, evicts the connection
    /// on return, with the statement and the payload that passed it.
    #[test]
    fn a_payload_above_the_limit_evicts_on_return() {
        let above = PAYLOAD_LIMIT.size_bytes() + 1;
        for payload in [
            Payload::SentParameters(bytes(above)),
            Payload::ReadRow(bytes(above)),
        ] {
            assert_eq!(
                PayloadFit::WithinLimit.after("probe", payload),
                PayloadFit::EvictOnReturn(OversizedPayload {
                    statement: "probe",
                    payload,
                }),
                "{payload:?}",
            );
        }
    }

    /// The first payload above the limit decides for the whole checkout:
    /// later payloads, small or large, change nothing.
    #[test]
    fn the_first_oversized_payload_of_a_checkout_decides() {
        let first = Payload::ReadRow(bytes(PAYLOAD_LIMIT.size_bytes() + 7));
        let evicted = PayloadFit::WithinLimit.after("first", first);
        let later = evicted
            .after("small", Payload::SentParameters(bytes(1)))
            .after(
                "large",
                Payload::SentParameters(bytes(PAYLOAD_LIMIT.size_bytes() * 2)),
            );
        assert_eq!(
            later,
            PayloadFit::EvictOnReturn(OversizedPayload {
                statement: "first",
                payload: first,
            }),
        );
    }

    #[test]
    fn the_tally_counts_each_eviction_once() {
        let tally = OversizedEvictions::default();
        assert_eq!(tally.total(), 0);
        tally.count_one();
        tally.count_one();
        assert_eq!(tally.total(), 2);
    }
}
