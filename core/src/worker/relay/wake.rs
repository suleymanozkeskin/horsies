//! The relay wake of one separate app database on a worker: how its relay
//! learns that the outbox has new rows. Set up once, at the worker's start.
//!
//! - A listen wake ([`RelayWake::ListenOnDatabaseUrl`],
//!   [`RelayWake::ListenOnSessionUrl`]) holds one LISTEN on
//!   [`APP_OUTBOX_NOTICE_CHANNEL`] (payload: the app database name) on the
//!   process listener of its URL. Before it subscribes, the start runs the
//!   LISTEN probe ([`probe_session_listen_capability`]): a NOTIFY sent
//!   through the relay pool (the database URL) must reach the LISTEN within
//!   [`SESSION_CAPABILITY_TIMEOUT`]. A URL that does not deliver it (a
//!   transaction pooler) refuses the start. The relay passes at each notice,
//!   at each reconnect of the listener (notices may have been lost), and at
//!   a safety pass [`RELAY_LISTEN_SAFETY_PASS_EVERY`] after its last pass,
//!   which catches a notice lost in any other way.
//! - A poll wake ([`RelayWake::Poll`]) holds no LISTEN: the relay passes
//!   every interval.
//! - There is no fallback from one wake to another: a LISTEN that cannot be
//!   set up refuses the worker's start, and a listener that stops while the
//!   relay runs ends every relay of the worker with that cause.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use tokio_util::sync::CancellationToken;

use crate::broker::outbox::{AppOutbox, APP_OUTBOX_NOTICE_CHANNEL};
use crate::broker::pools::PoolSettingsError;
use crate::broker::process_listener::{
    fixed_channel, probe_session_listen_capability, CheckInterruption, ListenError,
    ListenProbeFailure, ProcessListener, SESSION_CAPABILITY_TIMEOUT,
};
use crate::core::config::app_databases::{RelayWake, SeparateAppDatabase};
use crate::db::{
    ConnectPurpose, CorePool, MaskedUrl, PayloadFilter, SocketSettings, StatementFailure,
    WakeEvent, WakeSubscription,
};
use crate::worker::config::CLAIM_POLL_INTERVAL;

/// The longest a listening relay (of a separate app database, or of the held
/// commands of the horsies database) waits after its last pass before it reads
/// its queue again with no notice: the bound of the relay delay of a call
/// whose notice was lost. It is the claim poll of a worker
/// ([`CLAIM_POLL_INTERVAL`]), so a call that waits for a relay waits no longer
/// than a claim does.
pub const RELAY_LISTEN_SAFETY_PASS_EVERY: Duration = CLAIM_POLL_INTERVAL;

/// Why the relay of one separate app database cannot start. Nothing of the
/// relay stays open.
#[derive(Debug, thiserror::Error)]
pub enum AppOutboxRelayRefusal {
    /// The relay pool settings (the URL, a TLS file, a password file) were
    /// refused before any connection opened. The same settings are refused
    /// again.
    #[error("the relay pool settings are refused: {0}")]
    PoolSettings(PoolSettingsError),
    /// The LISTEN could not be set up on its URL (a URL the connection layer
    /// refuses, a database that cannot be reached). Retryable when the
    /// listener's refusal is transient.
    #[error("the LISTEN of the relay could not be set up: {0}")]
    ListenNotSetUp(ListenError),
    /// LISTEN was accepted on `listen_url`, but a NOTIFY sent through the
    /// database URL did not reach it within `waited`: the URL does not keep
    /// session state (a transaction pooler), or it reaches another
    /// database. Not retryable.
    #[error(
        "LISTEN on {listen_url} received no NOTIFY sent through the app database URL within {} \
         ms: the URL goes through a transaction pooler or reaches another database; declare \
         RelayWake.listen_on_session_url with a direct or session-mode URL of the same database, \
         or RelayWake.poll",
        .waited.as_millis()
    )]
    ListenNotDelivered {
        listen_url: MaskedUrl,
        waited: Duration,
    },
    /// The probe's NOTIFY through the relay pool failed.
    #[error("the LISTEN probe could not send its NOTIFY on the app database: {0}")]
    ProbeNotifyFailed(StatementFailure),
    /// The listener reconnected or stopped during the probe, so the probe
    /// proves nothing. Retryable.
    #[error("the listener {0} during the LISTEN probe")]
    ProbeInterrupted(CheckInterruption),
}

impl AppOutboxRelayRefusal {
    /// The refusal of a failed LISTEN probe: one refusal per outcome of the
    /// probe. Pure.
    fn of_probe(failure: ListenProbeFailure) -> Self {
        match failure {
            ListenProbeFailure::NotDelivered {
                session_url,
                waited,
            } => Self::ListenNotDelivered {
                listen_url: session_url,
                waited,
            },
            ListenProbeFailure::Subscribe(refused) => Self::ListenNotSetUp(refused),
            ListenProbeFailure::Notify(failure) => Self::ProbeNotifyFailed(failure),
            ListenProbeFailure::Interrupted(interruption) => Self::ProbeInterrupted(interruption),
        }
    }
}

/// How the relay of one app database learns of new outbox rows.
pub(super) enum RelayWakeSource {
    /// A LISTEN on the notice channel, with the safety pass.
    Notices(NoticeWake),
    /// No LISTEN: a pass every `every`.
    Poll { every: Duration },
}

/// The LISTEN of one app database's relay.
pub(super) struct NoticeWake {
    /// Keeps the process listener of the subscription open while the relay
    /// runs.
    _listener: ProcessListener,
    /// The URL of the listener, with the password masked.
    listen_url: MaskedUrl,
    subscription: WakeSubscription,
}

/// What ended the wait of a relay.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum WaitEnd {
    /// Run a pass now: a notice, a reconnect of the listener, the safety
    /// pass, or the poll interval.
    Pass,
    /// The worker stops its relays.
    Stop,
    /// The listener on `listen_url` stopped while the relay ran: it was
    /// closed (a lost connection reconnects and reads as a pass). No notice
    /// comes again.
    ListenerStopped { listen_url: MaskedUrl },
}

/// Sets up the wake of the relay of `outbox`, as `declared` says. A listen
/// wake runs the LISTEN probe through `relay_pool` on the listener of its
/// URL (with `socket`), then subscribes to the notices of `outbox`. A poll
/// wake connects to nothing.
///
/// Errors: [`AppOutboxRelayRefusal`] other than `PoolSettings`; nothing stays
/// subscribed.
pub(super) async fn set_up_wake(
    declared: &SeparateAppDatabase,
    outbox: &AppOutbox,
    relay_pool: &CorePool,
    socket: SocketSettings,
) -> Result<RelayWakeSource, AppOutboxRelayRefusal> {
    let listen_url = match declared.relay_wake() {
        RelayWake::Poll { every } => return Ok(RelayWakeSource::Poll { every: every.get() }),
        RelayWake::ListenOnDatabaseUrl => declared.database_url(),
        RelayWake::ListenOnSessionUrl { session_url } => session_url.as_str(),
    };
    let listener = ProcessListener::on_session_url(listen_url, socket, ConnectPurpose::Writes);
    probe_session_listen_capability(relay_pool, &listener, SESSION_CAPABILITY_TIMEOUT)
        .await
        .map_err(AppOutboxRelayRefusal::of_probe)?;
    let started = listener
        .start()
        .await
        .map_err(AppOutboxRelayRefusal::ListenNotSetUp)?;
    let listen_url = started.masked_url().clone();
    let subscription = started
        .subscribe_wake(
            fixed_channel(APP_OUTBOX_NOTICE_CHANNEL),
            PayloadFilter::Payload(outbox.database().as_str().to_owned()),
        )
        .await
        .map_err(AppOutboxRelayRefusal::ListenNotSetUp)?;
    Ok(RelayWakeSource::Notices(NoticeWake {
        _listener: listener,
        listen_url,
        subscription,
    }))
}

impl RelayWakeSource {
    /// Waits until the next pass of the relay is due, or `stop` is
    /// cancelled. A listen wake waits at most `safety_pass_every`.
    pub(super) async fn wait(
        &self,
        stop: &CancellationToken,
        safety_pass_every: Duration,
    ) -> WaitEnd {
        match self {
            Self::Poll { every } => tokio::select! {
                () = stop.cancelled() => WaitEnd::Stop,
                () = tokio::time::sleep(*every) => WaitEnd::Pass,
            },
            Self::Notices(notices) => tokio::select! {
                () = stop.cancelled() => WaitEnd::Stop,
                event = notices.subscription.recv() => match event {
                    WakeEvent::Notified | WakeEvent::Gap => WaitEnd::Pass,
                    WakeEvent::Stopped => WaitEnd::ListenerStopped {
                        listen_url: notices.listen_url.clone(),
                    },
                },
                () = tokio::time::sleep(safety_pass_every) => WaitEnd::Pass,
            },
        }
    }
}
