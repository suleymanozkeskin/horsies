//! The release line verdict of the monitoring app: whether the stored
//! release line admits the writes of this build.
//!
//! - The schema probe ([`crate::web::SchemaProbe`]) reads the stored line in
//!   the same read as the schema version, under one caller deadline, when
//!   the schema matches. The verdict is kept with the schema verdict
//!   ([`crate::web::schema::SCHEMA_TTL`]). An action of the app while the
//!   verdict is [`WebLineVerdict::Incompatible`] is refused with HTTP 503 and
//!   the code [`RELEASE_LINE_INCOMPATIBLE`]; the page shows the actions as
//!   disabled with that reason.
//! - The verdict is the one of a producer at the first operation (the
//!   decision of the release line check for a process that is not a worker
//!   and does not install): the settled line of this build, and a drain
//!   away from it, admit; every other stage refuses.
//! - A line read that fails leaves the verdict [`WebLineVerdict::Unread`],
//!   kept for [`crate::web::schema::PROBE_FAILURE_HOLD`]. It refuses no
//!   action: every write of the app goes through the fenced producer
//!   functions, which refuse a line that the database does not admit.
//! - Within one TTL after the line changed, an older web process may serve
//!   an action whose write the fence refuses; the action then fails with
//!   its own failure code, and nothing is written.

use crate::broker::release_line::{
    producer_line_verdict, LineCheckMode, LineReading, ProducerLineVerdict, ReleaseLine,
    ReleaseLineRefusal,
};

/// The code of an action refused because the stored release line does not
/// admit the writes of this build (HTTP 503).
pub const RELEASE_LINE_INCOMPATIBLE: &str = "RELEASE_LINE_INCOMPATIBLE";

/// Whether the stored release line admits the writes of this build.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WebLineVerdict {
    /// The stored line admits the writes of this build.
    Admitted,
    /// The stored line refuses this build, for the reason of the refusal.
    Incompatible(ReleaseLineRefusal),
    /// The line was not read: the read failed, or the schema does not match
    /// (the schema gate refuses first).
    Unread,
}

/// The verdict for `reading` of a process of line `own` that is not a
/// worker and does not install. Pure.
pub(crate) fn web_line_verdict(reading: LineReading, own: ReleaseLine) -> WebLineVerdict {
    match producer_line_verdict(reading, own, LineCheckMode::NoInstall) {
        ProducerLineVerdict::Current => WebLineVerdict::Admitted,
        ProducerLineVerdict::Refuse(refusal) => WebLineVerdict::Incompatible(refusal),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::broker::release_line::{AdvanceHolder, LineStage, StoredLine};

    fn line(value: i32) -> ReleaseLine {
        ReleaseLine::from_stored(value).expect("a line is 1 to 65535")
    }

    fn stored(stage: LineStage) -> LineReading {
        LineReading::Stored {
            stage,
            holder: AdvanceHolder::Live,
        }
    }

    /// The settled line of this build and a drain away from it (with a live
    /// or an abandoned holder) admit the app; a newer line, an advance that
    /// migrates away, an older line and a database with no line refuse it.
    #[test]
    fn the_web_verdict_admits_the_line_of_a_producer() {
        let own = line(3);
        for admitted in [
            stored(LineStage::Settled { line: own }),
            stored(LineStage::AdvanceRequested {
                from: own,
                to: line(4),
            }),
            LineReading::Stored {
                stage: LineStage::AdvanceRequested {
                    from: own,
                    to: line(4),
                },
                holder: AdvanceHolder::Abandoned,
            },
        ] {
            assert_eq!(
                web_line_verdict(admitted, own),
                WebLineVerdict::Admitted,
                "{admitted:?}"
            );
        }
        let refused = [
            (
                stored(LineStage::Settled { line: line(4) }),
                ReleaseLineRefusal::Newer {
                    stored: LineStage::Settled { line: line(4) },
                    own_line: own,
                },
            ),
            (
                stored(LineStage::Migrating {
                    from: own,
                    to: line(4),
                }),
                ReleaseLineRefusal::Superseded {
                    own_line: own,
                    to: line(4),
                },
            ),
            (
                stored(LineStage::Settled { line: line(2) }),
                ReleaseLineRefusal::NotYetAdvanced {
                    stored: StoredLine::Stage(LineStage::Settled { line: line(2) }),
                    own_line: own,
                },
            ),
            (
                LineReading::SchemaBeforeLine,
                ReleaseLineRefusal::NotYetAdvanced {
                    stored: StoredLine::SchemaBeforeLine,
                    own_line: own,
                },
            ),
            (
                LineReading::FirstUpgradeStopped { newest: 1010 },
                ReleaseLineRefusal::NotYetAdvanced {
                    stored: StoredLine::SchemaBeforeLine,
                    own_line: own,
                },
            ),
        ];
        for (reading, refusal) in refused {
            assert_eq!(
                web_line_verdict(reading, own),
                WebLineVerdict::Incompatible(refusal),
                "{reading:?}"
            );
        }
    }
}
