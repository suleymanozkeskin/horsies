//! The relay wake of one separate app database on a worker: how its relay
//! learns that the outbox has new rows.
//!
//! - A listen wake ([`RelayWake::ListenOnDatabaseUrl`],
//!   [`RelayWake::ListenOnSessionUrl`]) holds one LISTEN on
//!   [`APP_OUTBOX_NOTICE_CHANNEL`] (payload: the app database name) on the
//!   process listener of its URL. Before it subscribes, it runs the LISTEN
//!   probe ([`probe_session_listen_capability`]): a NOTIFY sent through the
//!   relay pool (the database URL) must reach the LISTEN within
//!   [`SESSION_CAPABILITY_TIMEOUT`]. The relay passes at each notice, at each
//!   reconnect of the listener (notices may have been lost), and at a safety
//!   pass [`RELAY_LISTEN_SAFETY_PASS_EVERY`] after its last pass, which
//!   catches a notice lost in any other way.
//! - A poll wake ([`RelayWake::Poll`]) holds no LISTEN: the relay passes
//!   every interval.
//! - The worker's start tries each LISTEN once, for at most
//!   [`APP_DATABASE_START_WAIT`]. A LISTEN that a later attempt can set up (its
//!   database does not answer) does not stop the start: the relay runs with
//!   the safety pass alone, so it relays every row and only its wake is later.
//!   Beside its passes it tries the LISTEN again with the waits of the
//!   database start ([`StartRetrySchedule::WORKER_START`]), without an end,
//!   and it listens from the first attempt that works.
//! - Only a failure that can clear starts the relay without its LISTEN. A LISTEN
//!   that can never work with its settings refuses the start, so a wrong
//!   configuration is seen at the deploy: a URL through a transaction pooler, a
//!   refused setting, a wrong password, a database that does not exist.
//! - A listener that stops while the relay runs ends every relay of the worker
//!   with that cause.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::num::NonZeroU64;
use std::sync::OnceLock;
use std::time::Duration;

use tokio::sync::Notify;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::worker::backoff::{doubled_wait, jittered_wait, StartRetrySchedule};
use crate::worker::reconnect_flush::JitterFraction;
use perennial_core_db::db::{
    ConnectPurpose, CorePool, ListenerLink, MaskedUrl, PayloadFilter, StatementFailure, WakeEvent,
    WakeSubscription,
};
use perennial_core_model::core::config::app_databases::{
    AppDatabaseName, RelayWake, SeparateAppDatabase,
};
use perennial_core_model::core::config::socket::SocketSettings;
use perennial_core_model::core::worker_bounds::CLAIM_POLL_INTERVAL;
use perennial_core_store::broker::error::is_retryable_statement_failure;
use perennial_core_store::broker::outbox::APP_OUTBOX_NOTICE_CHANNEL;
use perennial_core_store::broker::pools::PoolSettingsError;
use perennial_core_store::broker::process_listener::{
    fixed_channel, probe_session_listen_capability, CheckInterruption, ListenError,
    ListenProbeFailure, ProcessListener, SESSION_CAPABILITY_TIMEOUT,
};

/// The longest a listening relay (of a separate app database, or of the held
/// commands of the Perennial database) waits after its last pass before it reads
/// its queue again with no notice: the bound of the relay delay of a call
/// whose notice was lost. It is the claim poll of a worker
/// ([`CLAIM_POLL_INTERVAL`]), so a call that waits for a relay waits no longer
/// than a claim does.
pub const RELAY_LISTEN_SAFETY_PASS_EVERY: Duration = CLAIM_POLL_INTERVAL;

/// The longest the start of a worker waits for its app databases in one step.
/// The steps are the check of their installation ids and the first LISTEN of
/// their relays; each step asks all databases side by side. It is the safety pass
/// ([`RELAY_LISTEN_SAFETY_PASS_EVERY`]): a relay with no LISTEN looks at its
/// outbox after that time anyway. It is above [`SESSION_CAPABILITY_TIMEOUT`],
/// so a URL that delivers no notice is found by the first attempt.
pub(crate) const APP_DATABASE_START_WAIT: Duration = RELAY_LISTEN_SAFETY_PASS_EVERY;

/// Why the relay of one separate app database cannot start, or why its LISTEN
/// was not set up. Nothing of the attempt stays open.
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

    /// Whether a later attempt with the same settings can work. Pure.
    fn is_retryable(&self) -> bool {
        match self {
            Self::PoolSettings(_) | Self::ListenNotDelivered { .. } => false,
            Self::ListenNotSetUp(refused) => refused.is_retryable(),
            Self::ProbeNotifyFailed(failure) => is_retryable_statement_failure(failure),
            Self::ProbeInterrupted(_) => true,
        }
    }
}

/// Why a relay runs without its LISTEN after the start of its worker.
#[derive(Debug, thiserror::Error)]
pub(super) enum FirstListenMissed {
    /// The attempt failed, and a later one can work.
    #[error("{0}")]
    Failed(AppOutboxRelayRefusal),
    /// The attempt had no answer within the bound.
    #[error("the LISTEN of the relay was not set up within {} ms", .waited.as_millis())]
    NoAnswer { waited: Duration },
}

/// How the first LISTEN of a relay ended, when it does not refuse the start.
#[derive(Debug)]
pub(super) enum FirstListen {
    /// The relay has the wake that its app database declares.
    WakeReady,
    /// The relay runs with the safety pass alone and tries its LISTEN again.
    Missed(FirstListenMissed),
}

/// How the relay of one app database learns of new outbox rows.
pub(super) enum RelayWakeSource {
    /// A LISTEN on the notice channel, with the safety pass.
    Listen(Box<ListenWake>),
    /// No LISTEN: a pass every `every`.
    Poll { every: Duration },
}

/// The wake of a relay that listens. Until its LISTEN is set up, the relay has
/// the safety pass alone.
pub(super) struct ListenWake {
    /// The app database, which is the payload of its notices.
    database: AppDatabaseName,
    listen_url: String,
    socket: SocketSettings,
    /// When the worker built the wake: a relay whose LISTEN was never set up
    /// polls since then.
    built_at: Instant,
    /// Set once, by the attempt that worked. The listener in it connects again
    /// by itself after a lost connection.
    notices: OnceLock<NoticeWake>,
    /// Wakes the relay when a later attempt set the LISTEN up: a row that
    /// committed before it sent its notice to nobody.
    set_up_later: Notify,
}

/// Whether a relay hears its notices at one moment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ListenNow {
    /// The app declares a poll for this database.
    NotDeclared,
    Listens,
    /// The relay should listen and has no LISTEN since `since`: it was never
    /// set up, or its connection was lost. The relay polls.
    Lacks {
        since: Instant,
    },
}

/// The LISTEN of one app database's relay.
struct NoticeWake {
    /// Keeps the process listener of the subscription open while the relay
    /// runs, and knows whether it has its connection now.
    listener: ProcessListener,
    /// The URL of the listener, with the password masked.
    listen_url: MaskedUrl,
    subscription: WakeSubscription,
}

/// What ended the wait of a relay.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum WaitEnd {
    /// Run a pass now: a notice, a LISTEN that was set up, a reconnect of the
    /// listener, the safety pass, or the poll interval.
    Pass,
    /// The worker stops its relays.
    Stop,
    /// The listener on `listen_url` stopped while the relay ran: it was
    /// closed (a lost connection reconnects and reads as a pass). No notice
    /// comes again.
    ListenerStopped { listen_url: MaskedUrl },
}

impl RelayWakeSource {
    /// The wake that `declared` asks for the relay of `database`, with `socket`
    /// for its listener. Connects to nothing.
    pub(super) fn of_declaration(
        database: AppDatabaseName,
        declared: &SeparateAppDatabase,
        socket: SocketSettings,
    ) -> Self {
        let listen_url = match declared.relay_wake() {
            RelayWake::Poll { every } => return Self::Poll { every: every.get() },
            RelayWake::ListenOnDatabaseUrl => declared.database_url(),
            RelayWake::ListenOnSessionUrl { session_url } => session_url.as_str(),
        };
        Self::Listen(Box::new(ListenWake {
            database,
            listen_url: listen_url.to_owned(),
            socket,
            built_at: Instant::now(),
            notices: OnceLock::new(),
            set_up_later: Notify::new(),
        }))
    }

    /// Whether the relay hears its notices now.
    pub(super) fn listen_now(&self) -> ListenNow {
        let Self::Listen(listen) = self else {
            return ListenNow::NotDeclared;
        };
        let Some(notices) = listen.notices.get() else {
            return ListenNow::Lacks {
                since: listen.built_at,
            };
        };
        let link = notices
            .listener
            .link()
            .expect("the listener of a LISTEN that was set up is started");
        match link {
            ListenerLink::Connected => ListenNow::Listens,
            ListenerLink::NotConnected { since } => ListenNow::Lacks { since },
        }
    }

    /// The one LISTEN attempt of the worker's start, for at most `bound`. A
    /// polling relay has nothing to set up. A failure that can clear is
    /// [`FirstListen::Missed`]: the relay starts and polls.
    ///
    /// Errors: [`AppOutboxRelayRefusal`] that no later attempt can clear (a URL
    /// through a transaction pooler, a refused setting, a wrong password, a
    /// database that does not exist): the worker does not start.
    pub(super) async fn first_listen(
        &self,
        relay_pool: &CorePool,
        bound: Duration,
    ) -> Result<FirstListen, AppOutboxRelayRefusal> {
        let Self::Listen(listen) = self else {
            return Ok(FirstListen::WakeReady);
        };
        match tokio::time::timeout(bound, listen.set_up(relay_pool)).await {
            Ok(Ok(())) => Ok(FirstListen::WakeReady),
            Ok(Err(cause)) if cause.is_retryable() => {
                Ok(FirstListen::Missed(FirstListenMissed::Failed(cause)))
            }
            Ok(Err(cause)) => Err(cause),
            Err(_elapsed) => Ok(FirstListen::Missed(FirstListenMissed::NoAnswer {
                waited: bound,
            })),
        }
    }

    /// Tries a missing LISTEN again until it is set up or `stop` is cancelled,
    /// with the waits of `schedule` (its longest wait again and again after its
    /// last doubling). Logs each failed attempt and the one that worked.
    /// Returns at once when no LISTEN is missing.
    pub(super) async fn listen_again(
        &self,
        relay_pool: &CorePool,
        schedule: &StartRetrySchedule,
        stop: &CancellationToken,
    ) {
        let Self::Listen(listen) = self else {
            return;
        };
        let mut retry = NonZeroU64::MIN;
        while listen.notices.get().is_none() {
            let wait = jittered_wait(doubled_wait(schedule, retry), JitterFraction::random());
            let attempt = async {
                tokio::time::sleep(wait).await;
                listen.set_up(relay_pool).await
            };
            tokio::select! {
                () = stop.cancelled() => return,
                tried = attempt => match tried {
                    Ok(()) => listen.report_set_up_later(),
                    Err(cause) => tracing::warn!(
                        database = %listen.database,
                        error = %cause,
                        "the relay of app database {} still has no LISTEN ({cause}); it polls, \
                         and the worker tries again",
                        listen.database
                    ),
                },
            }
            retry = retry.saturating_add(1);
        }
    }

    /// Waits until the next pass of the relay is due, or `stop` is
    /// cancelled. A relay that listens waits at most `safety_pass_every`, with
    /// its LISTEN and without it.
    pub(super) async fn wait(
        &self,
        stop: &CancellationToken,
        safety_pass_every: Duration,
    ) -> WaitEnd {
        let (every, listen) = match self {
            Self::Poll { every } => (*every, None),
            Self::Listen(listen) => (safety_pass_every, Some(listen.as_ref())),
        };
        tokio::select! {
            () = stop.cancelled() => WaitEnd::Stop,
            ended = next_notice(listen) => ended,
            () = tokio::time::sleep(every) => WaitEnd::Pass,
        }
    }
}

/// The next event of the LISTEN of `listen`: a notice, a LISTEN that a later
/// attempt set up, or the stop of its listener. Never ends for a relay that
/// polls.
async fn next_notice(listen: Option<&ListenWake>) -> WaitEnd {
    let Some(listen) = listen else {
        return std::future::pending().await;
    };
    let Some(notices) = listen.notices.get() else {
        listen.set_up_later.notified().await;
        return WaitEnd::Pass;
    };
    tokio::select! {
        () = listen.set_up_later.notified() => WaitEnd::Pass,
        event = notices.subscription.recv() => match event {
            WakeEvent::Notified | WakeEvent::Gap => WaitEnd::Pass,
            WakeEvent::Stopped => WaitEnd::ListenerStopped {
                listen_url: notices.listen_url.clone(),
            },
        },
    }
}

impl ListenWake {
    /// Sets the LISTEN up: runs the LISTEN probe through `relay_pool` on the
    /// listener of the URL, then subscribes to the notices of the app database.
    /// One attempt at a time: the start of the worker makes the first, and the
    /// loop of the relay every later one.
    ///
    /// Errors: [`AppOutboxRelayRefusal`] other than `PoolSettings`; nothing
    /// stays subscribed.
    async fn set_up(&self, relay_pool: &CorePool) -> Result<(), AppOutboxRelayRefusal> {
        let listener =
            ProcessListener::on_session_url(&self.listen_url, self.socket, ConnectPurpose::Writes);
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
                PayloadFilter::Payload(self.database.as_str().to_owned()),
            )
            .await
            .map_err(AppOutboxRelayRefusal::ListenNotSetUp)?;
        let set = self.notices.set(NoticeWake {
            listener,
            listen_url,
            subscription,
        });
        assert!(
            set.is_ok(),
            "the LISTEN of the relay of app database {} was set up twice",
            self.database
        );
        Ok(())
    }

    /// Logs that a later attempt set the LISTEN up, and wakes the relay for
    /// the rows that committed before it.
    fn report_set_up_later(&self) {
        tracing::info!(
            database = %self.database,
            "the relay of app database {} listens now; it polled until its LISTEN was set up",
            self.database
        );
        self.set_up_later.notify_one();
    }
}
