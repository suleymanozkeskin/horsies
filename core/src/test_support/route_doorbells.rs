//! A listener on the doorbell of every claim route of a test database, for
//! the tests of the notice of a send.
//!
//! A read ends at a marker notice that the listener sends itself. A listener
//! hears the notices in the order of their commits, so each notice that
//! committed before the marker is in the read, and the test waits for no
//! time to pass.
#![cfg_attr(
    not(test),
    allow(
        clippy::unwrap_used,
        clippy::wildcard_enum_match_arm,
        clippy::large_futures,
        clippy::large_stack_frames,
        unused_macros,
        reason = "test helpers, open to the tests of another crate"
    )
)]

use std::time::Duration;

use tokio::sync::mpsc::UnboundedReceiver;
use tokio_postgres::Client;

use crate::broker::doorbells::ROUTE_DOORBELL_PREFIX;
use crate::test_support::{connect, listening_connection, ReceivedNotice};

/// The channel of the marker that ends a read.
const MARKER_CHANNEL: &str = "perennial_test_route_doorbells_marker";

/// The longest wait for one notice of a read. Test tuning: a notice arrives
/// in milliseconds, and the bound only ends a test whose listener is broken.
/// No answer of a test depends on it.
const NOTICE_BOUND: Duration = Duration::from_secs(30);

/// A session that listens on the doorbell of every claim route.
pub(crate) struct RouteDoorbells {
    session: Client,
    heard: UnboundedReceiver<ReceivedNotice>,
    reads: u32,
}

impl RouteDoorbells {
    /// Listens on the doorbell of each claim route that the database of `url`
    /// holds now. A doorbell that rang before this returns is not heard.
    ///
    /// # Panics
    ///
    /// When the routes cannot be read or the session cannot listen: the test
    /// cannot run.
    pub(crate) async fn listen(url: &str) -> Self {
        let reader = connect(url).await;
        let mut channels: Vec<String> = reader
            .query(
                "SELECT $1::text || route_id::text FROM perennial.perennial_claim_routes",
                &[&ROUTE_DOORBELL_PREFIX],
            )
            .await
            .expect("read the claim routes")
            .iter()
            .map(|row| row.get(0))
            .collect();
        channels.push(MARKER_CHANNEL.to_owned());
        let names: Vec<&str> = channels.iter().map(String::as_str).collect();
        let (session, heard) = listening_connection(url, &names).await;
        Self {
            session,
            heard,
            reads: 0,
        }
    }

    /// The doorbells that rang since the last read, each with its channel
    /// and its payload, in the order of their commits.
    ///
    /// # Panics
    ///
    /// When the marker of this read does not arrive within its bound, or the
    /// session ended.
    pub(crate) async fn rung(&mut self) -> Vec<ReceivedNotice> {
        self.reads += 1;
        let marker = self.reads.to_string();
        let _sent = self
            .session
            .execute("SELECT pg_notify($1, $2)", &[&MARKER_CHANNEL, &marker])
            .await
            .expect("send the marker");
        let mut rung = Vec::new();
        loop {
            let notice = tokio::time::timeout(NOTICE_BOUND, self.heard.recv())
                .await
                .expect("the marker arrives within its bound")
                .expect("the session of the listener is open");
            match notice.0 == MARKER_CHANNEL {
                true => {
                    assert_eq!(notice.1, marker, "the marker of this read");
                    return rung;
                }
                false => rung.push(notice),
            }
        }
    }

    /// How many doorbells with the payload `payload` rang since the last
    /// read.
    pub(crate) async fn rung_with(&mut self, payload: &str) -> usize {
        self.rung()
            .await
            .iter()
            .filter(|(_channel, heard)| heard == payload)
            .count()
    }
}
