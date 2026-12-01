//! The release line verdict of the monitoring app: whether the stored
//! release line admits the writes of this build.
//!
//! - The probe reads the stored line (`horsies_release_line_state()`, one
//!   statement on the main core pool) and caches the verdict for
//!   [`SCHEMA_TTL`], as the schema verdict. An action of the app while the
//!   verdict is [`WebLineVerdict::Incompatible`] is refused with HTTP 503
//!   and the code [`RELEASE_LINE_INCOMPATIBLE`]; the page shows the actions
//!   as disabled with that reason.
//! - The verdict is the one of a producer at the first operation (the
//!   decision of the release line check for a process that is not a worker
//!   and does not install): the settled line of this build, and a drain
//!   away from it, admit; every other stage refuses.
//! - A read that fails keeps the last verdict. Before the first read that
//!   succeeds the verdict is [`WebLineVerdict::Unread`], which refuses no
//!   action: every write of the app goes through the fenced producer
//!   functions, which refuse a line that the database does not admit.
//! - Within one TTL after the line changed, an older web process may serve
//!   an action whose write the fence refuses; the action then fails with
//!   its own failure code, and nothing is written.

use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use tokio::sync::{Mutex, RwLock};

use crate::broker::release_line::{
    line_verdict, LineCheckMode, LineReading, LineRole, LineVerdict, ReleaseLine,
    ReleaseLineRefusal, RELEASE_LINE,
};
use crate::broker::{BrokerError, PostgresBroker};
use crate::web::schema::SCHEMA_TTL;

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
    /// No read of the line has succeeded yet.
    Unread,
}

/// The verdict for `reading` of a process of line `own` that is not a
/// worker and does not install. Pure.
pub(crate) fn web_line_verdict(reading: LineReading, own: ReleaseLine) -> WebLineVerdict {
    match line_verdict(reading, own, LineRole::Other, LineCheckMode::NoInstall) {
        LineVerdict::Current => WebLineVerdict::Admitted,
        LineVerdict::Refuse(refusal) => WebLineVerdict::Incompatible(refusal),
        LineVerdict::Withdraw { to } => unreachable!(
            "only a worker withdraws an abandoned advance request (to release line {to})"
        ),
    }
}

/// One read of the stored line.
#[async_trait]
pub(crate) trait LineReader: Send + Sync {
    async fn read(&self) -> Result<LineReading, BrokerError>;
}

struct BrokerLineReader {
    broker: Arc<PostgresBroker>,
}

#[async_trait]
impl LineReader for BrokerLineReader {
    async fn read(&self) -> Result<LineReading, BrokerError> {
        self.broker.read_release_line().await
    }
}

#[derive(Debug, Clone, Copy)]
struct CachedVerdict {
    verdict: WebLineVerdict,
    expires_at: Instant,
}

/// The cached release line verdict of the monitoring app.
pub(crate) struct LineProbe {
    reader: Arc<dyn LineReader>,
    own: ReleaseLine,
    ttl: Duration,
    cached: RwLock<Option<CachedVerdict>>,
    refresh: Mutex<()>,
}

impl LineProbe {
    /// The probe of `broker` for this build's line, with the TTL of the
    /// schema verdict.
    pub(crate) fn new(broker: Arc<PostgresBroker>) -> Self {
        Self::with_reader(
            Arc::new(BrokerLineReader { broker }),
            RELEASE_LINE,
            SCHEMA_TTL,
        )
    }

    pub(crate) fn with_reader(
        reader: Arc<dyn LineReader>,
        own: ReleaseLine,
        ttl: Duration,
    ) -> Self {
        Self {
            reader,
            own,
            ttl,
            cached: RwLock::new(None),
            refresh: Mutex::new(()),
        }
    }

    /// The verdict: the cached one while it is younger than the TTL, else
    /// one read. A failed read keeps the last verdict, or
    /// [`WebLineVerdict::Unread`] when no read succeeded; it is logged.
    pub(crate) async fn verdict(&self) -> WebLineVerdict {
        if let Some(fresh) = self.fresh(Instant::now()).await {
            return fresh;
        }
        let _refresh = self.refresh.lock().await;
        let now = Instant::now();
        if let Some(fresh) = self.fresh(now).await {
            return fresh;
        }
        match self.reader.read().await {
            Ok(reading) => {
                let verdict = web_line_verdict(reading, self.own);
                *self.cached.write().await = Some(CachedVerdict {
                    verdict,
                    expires_at: now + self.ttl,
                });
                verdict
            }
            Err(error) => {
                tracing::warn!(error = %error, "Release line probe failed: {error}");
                self.cached
                    .read()
                    .await
                    .map_or(WebLineVerdict::Unread, |cached| cached.verdict)
            }
        }
    }

    /// The cached verdict when it is younger than the TTL at `now`.
    async fn fresh(&self, now: Instant) -> Option<WebLineVerdict> {
        self.cached
            .read()
            .await
            .filter(|cached| now < cached.expires_at)
            .map(|cached| cached.verdict)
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

    /// The settled line of this build and a drain away from it admit the
    /// app; a newer line, an advance that migrates away, an older line and a
    /// database with no line refuse it.
    #[test]
    fn the_web_verdict_admits_the_line_of_a_producer() {
        let own = line(3);
        for admitted in [
            stored(LineStage::Settled { line: own }),
            stored(LineStage::AdvanceRequested {
                from: own,
                to: line(4),
            }),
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
                    own,
                },
            ),
            (
                stored(LineStage::Migrating {
                    from: own,
                    to: line(4),
                }),
                ReleaseLineRefusal::Superseded { own, to: line(4) },
            ),
            (
                stored(LineStage::Settled { line: line(2) }),
                ReleaseLineRefusal::NotYetAdvanced {
                    stored: StoredLine::Stage(LineStage::Settled { line: line(2) }),
                    own,
                },
            ),
            (
                LineReading::NoLineTable,
                ReleaseLineRefusal::NotYetAdvanced {
                    stored: StoredLine::NoLineTable,
                    own,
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

    /// A reader that answers from a list, one answer per read.
    struct ScriptedReader {
        answers: std::sync::Mutex<Vec<Result<LineReading, BrokerError>>>,
    }

    #[async_trait]
    impl LineReader for ScriptedReader {
        async fn read(&self) -> Result<LineReading, BrokerError> {
            self.answers
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .remove(0)
        }
    }

    /// A failed read before any success is `Unread`; a failed read after a
    /// success keeps the last verdict; a fresh verdict is not read again.
    #[tokio::test]
    async fn a_failed_read_keeps_the_last_verdict() {
        let own = line(3);
        let reader = Arc::new(ScriptedReader {
            answers: std::sync::Mutex::new(vec![
                Err(BrokerError::ConnectionFailed("refused".to_owned())),
                Ok(stored(LineStage::Settled { line: line(4) })),
                Err(BrokerError::ConnectionFailed("refused".to_owned())),
            ]),
        });
        let expired = LineProbe::with_reader(reader.clone(), own, Duration::ZERO);
        assert_eq!(expired.verdict().await, WebLineVerdict::Unread);
        let newer = expired.verdict().await;
        assert!(
            matches!(
                newer,
                WebLineVerdict::Incompatible(ReleaseLineRefusal::Newer { .. })
            ),
            "{newer:?}"
        );
        assert_eq!(expired.verdict().await, newer);

        let cached = LineProbe::with_reader(
            Arc::new(ScriptedReader {
                answers: std::sync::Mutex::new(vec![Ok(stored(LineStage::Settled { line: own }))]),
            }),
            own,
            SCHEMA_TTL,
        );
        assert_eq!(cached.verdict().await, WebLineVerdict::Admitted);
        // A second read would panic on the empty list: the cached verdict
        // answers.
        assert_eq!(cached.verdict().await, WebLineVerdict::Admitted);
    }
}
