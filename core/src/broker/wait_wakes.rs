//! When a caller wait on a run reads the run again: at a notice of the run, at
//! a gap of the process listener, and at each slice, until the limit of the
//! wait passes.
//!
//! The subscriptions are made beside the wait. A LISTEN that hangs or that is
//! refused holds back neither a read nor the limit: the wait reads at each
//! slice until its subscription is made, and once when it is made (a notice
//! before it was not heard). The last read of a wait begins at its limit or
//! after it, so an answer that the limit passed is never older than the limit.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use tokio::time::Instant;
use uuid::Uuid;

use crate::broker::process_listener::{fixed_channel, ProcessListener};
use perennial_core_db::db::{PayloadFilter, WakeEvent, WakeSubscription};

/// What a wait does next.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NextRead {
    /// It reads the run.
    Due,
    /// Its last read began at its limit or after it: it answers what that read
    /// found.
    LimitPassed,
}

/// The times of one wait.
#[derive(Debug, Clone, Copy)]
pub(crate) struct WaitPace {
    /// When the wait began its first read, or before that.
    pub(crate) first_read_at: Instant,
    /// When the limit of the wait passes; `None`: it has no limit.
    pub(crate) deadline: Option<Instant>,
    /// The longest time between two reads.
    pub(crate) slice: Duration,
}

/// The subscription of one channel while it is made: `None` when the listener
/// refuses it.
type Subscribing<'a> = Pin<Box<dyn Future<Output = Option<WakeSubscription>> + Send + 'a>>;

/// The notices of one run on one channel.
enum ChannelWake<'a> {
    /// The LISTEN is under way.
    Subscribing(Subscribing<'a>),
    /// The notices of the run arrive.
    Listening(WakeSubscription),
    /// No notice comes: the wait has no listener, the listener refused the
    /// subscription, or it stopped.
    Silent,
}

impl<'a> ChannelWake<'a> {
    fn subscribe(
        listener: Option<&'a ProcessListener>,
        channel: &'static str,
        run_id: Uuid,
    ) -> Self {
        let Some(listener) = listener else {
            return Self::Silent;
        };
        Self::Subscribing(Box::pin(async move {
            let filter = PayloadFilter::Payload(run_id.to_string());
            match listener
                .subscribe_wake(fixed_channel(channel), filter)
                .await
            {
                Ok(subscription) => Some(subscription),
                Err(cause) => {
                    tracing::warn!(
                        %run_id,
                        channel,
                        error = %cause,
                        "a wait on run {run_id} cannot subscribe to {channel} ({cause}): it reads \
                         at each slice"
                    );
                    None
                }
            }
        }))
    }

    /// Resolves when this channel asks for a read of the run: its subscription
    /// was made or refused, a notice of the run or a gap came, or the listener
    /// stopped. A silent channel never resolves. Cancel safe: a subscription
    /// under way goes on at the next call.
    async fn asks_for_a_read(&mut self) {
        match self {
            Self::Subscribing(subscribing) => {
                let subscribed = subscribing.as_mut().await;
                *self = subscribed.map_or(Self::Silent, Self::Listening);
            }
            Self::Listening(subscription) => {
                let event = subscription.recv().await;
                match event {
                    WakeEvent::Notified | WakeEvent::Gap => {}
                    WakeEvent::Stopped => *self = Self::Silent,
                }
            }
            Self::Silent => std::future::pending().await,
        }
    }
}

/// The reads of one wait on a run after its first read.
pub(crate) struct Rereads<'a> {
    channels: [ChannelWake<'a>; 2],
    channel_count: usize,
    last_read_at: Instant,
    deadline: Option<Instant>,
    slice: Duration,
}

impl<'a> Rereads<'a> {
    /// The reads of `run_id` at the notices of `channels` whose payload is the
    /// id of the run, and at each slice of `pace`, until its limit. Connects
    /// to nothing before [`Self::next`]; with no `listener` only the slices
    /// count.
    pub(crate) fn of_run(
        listener: Option<&'a ProcessListener>,
        run_id: Uuid,
        channels: &[&'static str],
        pace: WaitPace,
    ) -> Self {
        assert!(
            channels.len() <= 2,
            "Rereads supports at most 2 inline channels, got {}",
            channels.len()
        );
        let WaitPace {
            first_read_at,
            deadline,
            slice,
        } = pace;
        let mut slots = [ChannelWake::Silent, ChannelWake::Silent];
        for (slot, channel) in slots.iter_mut().zip(channels.iter()) {
            *slot = ChannelWake::subscribe(listener, channel, run_id);
        }
        Self {
            channels: slots,
            channel_count: channels.len(),
            last_read_at: first_read_at,
            deadline,
            slice,
        }
    }

    /// Waits until the next read is due: a channel asks for it, or the slice
    /// or the limit ends. A limit that passed during the last read is due for
    /// one read more, at once.
    pub(crate) async fn next(&mut self) -> NextRead {
        let longest = match self.deadline {
            None => self.slice,
            Some(limit) if self.last_read_at >= limit => return NextRead::LimitPassed,
            Some(limit) => limit
                .saturating_duration_since(Instant::now())
                .min(self.slice),
        };
        if !longest.is_zero() {
            tokio::select! {
                () = any_asks_for_a_read(&mut self.channels[..self.channel_count]) => {}
                () = tokio::time::sleep(longest) => {}
            }
        }
        self.last_read_at = Instant::now();
        NextRead::Due
    }
}

/// Resolves when one of `channels` asks for a read; never when each is silent.
/// Uses stack polling with zero heap allocations per wait tick.
async fn any_asks_for_a_read(channels: &mut [ChannelWake<'_>]) {
    match channels {
        [] => std::future::pending().await,
        [one] => one.asks_for_a_read().await,
        [first, second] => {
            tokio::select! {
                () = first.asks_for_a_read() => {}
                () = second.asks_for_a_read() => {}
            }
        }
        _ => unreachable!("Rereads supports at most 2 inline channels"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::broker::process_listener::{RUN_CHANGE_CHANNEL, RUN_DONE_CHANNEL};
    use crate::test_support::TestDatabase;
    use perennial_core_db::db::ConnectPurpose;
    use perennial_core_db::db_test_support::silent_server::SilentServer;
    use perennial_core_model::core::config::socket::DEFAULT_SOCKET_SETTINGS;

    /// A slice that never ends within a test.
    const LONG_SLICE: Duration = Duration::from_secs(3_600);
    /// The bound of a step that must not wait for a slice.
    const PROMPT: Duration = Duration::from_secs(20);

    fn listener_on(url: &str) -> ProcessListener {
        ProcessListener::on_session_url(url, DEFAULT_SOCKET_SETTINGS, ConnectPurpose::Writes)
    }

    fn pace(limit: Option<Duration>, slice: Duration) -> WaitPace {
        let first_read_at = Instant::now();
        WaitPace {
            first_read_at,
            deadline: limit.map(|limit| first_read_at + limit),
            slice,
        }
    }

    #[tokio::test]
    async fn a_limit_that_passes_during_a_hanging_listen_is_due_for_one_read_and_then_passed() {
        let server = SilentServer::start().await;
        let listener = listener_on(&server.url());
        let pace = pace(Some(Duration::from_millis(200)), LONG_SLICE);
        let mut rereads = Rereads::of_run(Some(&listener), Uuid::nil(), &[RUN_DONE_CHANNEL], pace);
        assert_eq!(rereads.next().await, NextRead::Due);
        assert!(
            Some(Instant::now()) >= pace.deadline,
            "the read begins at the limit"
        );
        assert_eq!(rereads.next().await, NextRead::LimitPassed);
    }

    #[tokio::test]
    async fn a_limit_that_passes_during_a_read_is_due_for_one_read_more_and_a_zero_limit_for_none()
    {
        let short = pace(Some(Duration::from_millis(5)), LONG_SLICE);
        let mut rereads = Rereads::of_run(None, Uuid::nil(), &[RUN_DONE_CHANNEL], short);
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(
            rereads.next().await,
            NextRead::Due,
            "the first read took too long"
        );
        assert_eq!(rereads.next().await, NextRead::LimitPassed);

        let zero = pace(Some(Duration::ZERO), LONG_SLICE);
        let mut rereads = Rereads::of_run(None, Uuid::nil(), &[RUN_DONE_CHANNEL], zero);
        assert_eq!(rereads.next().await, NextRead::LimitPassed);
    }

    #[tokio::test]
    async fn a_hanging_listen_holds_back_no_slice() {
        let server = SilentServer::start().await;
        let listener = listener_on(&server.url());
        let pace = pace(None, Duration::from_millis(20));
        let channels = [RUN_DONE_CHANNEL, RUN_CHANGE_CHANNEL];
        let mut rereads = Rereads::of_run(Some(&listener), Uuid::nil(), &channels, pace);
        let three_slices = async {
            for _ in 0..3 {
                assert_eq!(rereads.next().await, NextRead::Due);
            }
        };
        tokio::time::timeout(Duration::from_secs(5), three_slices)
            .await
            .expect("each slice ends while the LISTEN hangs");
    }

    #[tokio::test]
    async fn a_subscription_asks_for_a_read_when_it_is_made_and_at_a_notice_of_each_channel() {
        let database = TestDatabase::create_empty().await;
        let listener = listener_on(database.url());
        let run_id = Uuid::from_u128(7);
        let channels = [RUN_DONE_CHANNEL, RUN_CHANGE_CHANNEL];
        let mut rereads =
            Rereads::of_run(Some(&listener), run_id, &channels, pace(None, LONG_SLICE));
        let steps = async {
            for _made in channels {
                assert_eq!(rereads.next().await, NextRead::Due);
            }
            for channel in channels {
                let _notified = database
                    .client()
                    .execute("SELECT pg_notify($1, $2)", &[&channel, &run_id.to_string()])
                    .await
                    .expect("notify");
                assert_eq!(rereads.next().await, NextRead::Due);
            }
        };
        tokio::time::timeout(PROMPT, steps)
            .await
            .expect("each subscription and each notice asks for a read before the slice");
        database.drop().await;
    }
}
