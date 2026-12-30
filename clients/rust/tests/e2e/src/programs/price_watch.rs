//! Scenario DUR-04: price watch.
//!
//! Durable function `price_watch(sku)` records the time (`ctx.now`), an id (`ctx.new_id`) and a band (`ctx.record`; the
//! recorded function gives another band at each call and writes each call to the ledger), publishes `WATCH` 1, sends the
//! task `quote_feed` (it publishes `QUOTE` 1, 2, 3; 2 and 3 after the gate `quote_go_<n>`),
//! waits for each change of `QUOTE` (`ChangeOf.published`, with the token of the one before), starts the durable `peer`
//! (a 2 s sleep) and waits for its state and then its end, runs the inline step `persist` with the recorded values (it
//! stands at the gate `persist`; a lost try is repeated by the body), and publishes `WATCH` 2.
//!
//! A run of `price_watch` with `oversize=True` publishes a value over the cluster's stored-value limit instead.

use std::time::Duration;

use chrono::{DateTime, Utc};
use perennial::{
    Attempt, AttemptStop, BoundedWaitAnswer, ChangeOf, ChangeToken, Cluster, DefinitionRef,
    Definitions, DurableFunction, DurableFunctionCall, DurableFunctionSpec, DurableRunRef,
    Execution, NoError, PublishedValue, RunEndAnswer, RunStop, StepError, StoredValueLimit, Task,
    TaskRunId, TaskRunRef, TaskSpec, Worker, WorkflowContext,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::ledger::{self, BodyAttempt};
use crate::programs::common::{
    GATED_BODY_TIMEOUT, WORKFLOW_DEADLINE, apply, mixed_worker, start_only, wait_at_gate,
};
use crate::selection::Mode;

/// The bands are `BAND_BASE` and the `BAND_COUNT` - 1 numbers above it: two calls of the recorded function give the same
/// band once in a million times.
pub const BAND_BASE: u32 = 100;
pub const BAND_COUNT: u128 = 1_000_000;
pub const QUOTE_COUNT: i64 = 3;
pub const PEER_SLEEP: Duration = Duration::from_secs(2);
pub const WAIT_WINDOW: Duration = Duration::from_secs(10 * 60);
pub const PERSIST_GATE: &str = "persist";
pub const INLINE_GATED_TIMEOUT: Duration = Duration::from_secs(45);
pub const PERSIST_TRIES: u32 = 2;
pub const STORED_VALUE_LIMIT_BYTES: u64 = 64 * 1024;
pub const OVERSIZE_CHARS: usize = (STORED_VALUE_LIMIT_BYTES as usize) + 1_024;
pub const ISOLATED_PROCESSES: u32 = 3;

pub const WATCH: PublishedValue<i64> = PublishedValue::new("dur04_watch");
pub const QUOTE: PublishedValue<i64> = PublishedValue::new("dur04_quote");
pub const BULK: PublishedValue<String> = PublishedValue::new("dur04_bulk");

pub fn quote_gate(number: i64) -> String {
    format!("quote_go_{number}")
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WatchIn {
    pub sku: String,
    pub oversize: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QuoteIn {
    pub sku: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QuotesDone {
    pub sku: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerIn {
    pub sku: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerOut {
    pub sku: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PersistIn {
    pub sku: String,
    pub t0: DateTime<Utc>,
    #[serde(rename = "ref")]
    pub id: String,
    pub band: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Persisted {
    pub sku: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Watch {
    pub sku: String,
    pub t0: DateTime<Utc>,
    #[serde(rename = "ref")]
    pub id: String,
    pub band: u32,
    pub quotes: Vec<i64>,
    pub peer: PeerOut,
}

pub fn args_key(value: &PersistIn) -> String {
    format!("{}|{}|{}", value.t0.to_rfc3339(), value.id, value.band)
}

/// The ledger key of a call of the recorded function: the sku and the band that the call gave.
pub fn band_key(sku: &str, band: u32) -> String {
    format!("{sku}|{band}")
}

/// The recorded function of the band: another band at each call, so a replay that calls it again, instead of reading the
/// record, gives the body another band. (The ledger row is the test's instrument: the recorded function of an app does
/// no I/O.)
fn compute_band(sku: &str) -> u32 {
    let drawn =
        u32::try_from(Uuid::new_v4().as_u128() % BAND_COUNT).expect("a band number fits u32");
    let band = BAND_BASE + drawn;
    let not_an_attempt = BodyAttempt {
        operation_key: "recorded-function".to_owned(),
        attempt: 0,
        fencing_token: 0,
    };
    ledger::record_start_blocking("band", &band_key(sku, band), &not_an_attempt)
        .unwrap_or_else(|error| panic!("the call of the recorded function: {error}"));
    band
}

macro_rules! async_program {
    ($module:ident, $execution:expr) => {
        pub mod $module {
            use super::*;

            pub struct QuoteFeed;

            #[perennial::task]
            impl Task for QuoteFeed {
                const NAME: &'static str = "dur04_quote_feed";
                type Input = QuoteIn;
                type Output = QuotesDone;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, GATED_BODY_TIMEOUT).publish(QUOTE)
                }

                async fn run(
                    attempt: Attempt,
                    value: QuoteIn,
                ) -> Result<QuotesDone, AttemptStop<NoError>> {
                    for number in 1..=QUOTE_COUNT {
                        let key = format!("{}-{}", value.sku, number);
                        if number > 1 {
                            wait_at_gate("quote_feed", &key, &quote_gate(number)).await;
                        }
                        attempt.publish(QUOTE, number).await;
                        start_only("quotes", &key, &attempt).await;
                        apply("quotes", &key, &attempt).await;
                    }
                    Ok(QuotesDone { sku: value.sku })
                }
            }

            pub struct PersistTask;

            #[perennial::task]
            impl Task for PersistTask {
                const NAME: &'static str = "dur04_persist";
                type Input = PersistIn;
                type Output = Persisted;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new(Execution::Shared, INLINE_GATED_TIMEOUT)
                }

                async fn run(
                    attempt: Attempt,
                    value: PersistIn,
                ) -> Result<Persisted, AttemptStop<NoError>> {
                    start_only("persist_args", &args_key(&value), &attempt).await;
                    start_only("persist", &value.sku, &attempt).await;
                    wait_at_gate("persist", &value.sku, PERSIST_GATE).await;
                    apply("persist", &value.sku, &attempt).await;
                    Ok(Persisted { sku: value.sku })
                }
            }

            pub struct Peer;

            #[perennial::workflow]
            impl DurableFunction for Peer {
                const NAME: &'static str = "dur04_peer";
                const VERSION: u16 = 1;
                type Input = PeerIn;
                type Output = PeerOut;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                }

                async fn run(
                    ctx: WorkflowContext,
                    value: PeerIn,
                ) -> Result<PeerOut, RunStop<NoError>> {
                    ctx.sleep(PEER_SLEEP).await;
                    Ok(PeerOut { sku: value.sku })
                }
            }

            pub struct PriceWatch;

            #[perennial::workflow]
            impl DurableFunction for PriceWatch {
                const NAME: &'static str = "dur04_price_watch";
                const VERSION: u16 = 1;
                type Input = WatchIn;
                type Output = Watch;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                        .publish(WATCH)
                        .publish(BULK)
                        .other_target(QuoteFeed::definition())
                        .other_target(Peer::definition())
                }

                async fn run(
                    ctx: WorkflowContext,
                    value: WatchIn,
                ) -> Result<Watch, RunStop<NoError>> {
                    let t0 = ctx.now().await;
                    let id = ctx.new_id().await;
                    let sku = value.sku.clone();
                    let band = ctx
                        .record(move || compute_band(&sku))
                        .await
                        .unwrap_or_else(|refused| panic!("record refused: {refused:?}"));
                    ctx.publish(WATCH, 1).await;
                    if value.oversize {
                        ctx.publish(BULK, "x".repeat(OVERSIZE_CHARS)).await;
                        return Ok(Watch {
                            sku: value.sku.clone(),
                            t0,
                            id: id.to_string(),
                            band,
                            quotes: Vec::new(),
                            peer: PeerOut { sku: value.sku },
                        });
                    }
                    let sent = ctx
                        .send(QuoteFeed::call(QuoteIn {
                            sku: value.sku.clone(),
                        }))
                        .await
                        .unwrap_or_else(|reason| panic!("send refused: {reason:?}"));
                    let feed = sent.run;
                    let mut quotes: Vec<i64> = Vec::new();
                    let first_seen = match ctx
                        .wait(ChangeOf::published(&feed, QUOTE), WAIT_WINDOW)
                        .await
                    {
                        BoundedWaitAnswer::Member(Ok(seen)) => seen,
                        other => panic!("quote change wait gave an unexpected answer: {other:?}"),
                    };
                    quotes.push(first_seen.value);
                    let mut token: ChangeToken = first_seen.token;
                    for _ in 1..QUOTE_COUNT {
                        let seen = match ctx
                            .wait(
                                ChangeOf::published_after(&feed, QUOTE, token.clone()),
                                WAIT_WINDOW,
                            )
                            .await
                        {
                            BoundedWaitAnswer::Member(Ok(seen)) => seen,
                            other => {
                                panic!("quote change wait gave an unexpected answer: {other:?}")
                            }
                        };
                        quotes.push(seen.value);
                        token = seen.token;
                    }
                    let started = ctx
                        .start(Peer::call(PeerIn {
                            sku: value.sku.clone(),
                        }))
                        .await
                        .unwrap_or_else(|reason| panic!("start refused: {reason:?}"));
                    let peer_run = started.run;
                    match ctx.wait(ChangeOf::state(&peer_run), WAIT_WINDOW).await {
                        BoundedWaitAnswer::Member(Ok(_seen)) => {}
                        other => panic!("state wait gave an unexpected answer: {other:?}"),
                    }
                    let peer_out = match ctx.wait(ChangeOf::end(&peer_run), WAIT_WINDOW).await {
                        BoundedWaitAnswer::Member(Ok(RunEndAnswer::Ended(Ok(peer_out)))) => {
                            peer_out
                        }
                        BoundedWaitAnswer::Member(Ok(other)) => {
                            panic!("end wait gave an unexpected end: {other:?}")
                        }
                        other => panic!("end wait gave an unexpected answer: {other:?}"),
                    };
                    let persist_input = PersistIn {
                        sku: value.sku.clone(),
                        t0,
                        id: id.to_string(),
                        band,
                    };
                    let mut outcome = ctx
                        .run_inline_step(PersistTask::inline_call(persist_input.clone()))
                        .await;
                    for _ in 0..PERSIST_TRIES - 1 {
                        if outcome.is_ok() {
                            break;
                        }
                        let retry = matches!(&outcome, Err(StepError::NotCompleted(_)));
                        if retry {
                            outcome = ctx
                                .run_inline_step(PersistTask::inline_call(persist_input.clone()))
                                .await;
                        }
                    }
                    let _persisted: Persisted = outcome?;
                    ctx.publish(WATCH, 2).await;
                    Ok(Watch {
                        sku: value.sku,
                        t0,
                        id: id.to_string(),
                        band,
                        quotes,
                        peer: peer_out,
                    })
                }
            }

            pub fn definitions() -> Definitions {
                Definitions::new()
                    .task::<QuoteFeed>()
                    .task::<PersistTask>()
                    .durable_function::<PriceWatch>()
                    .durable_function::<Peer>()
                    .cluster(
                        Cluster::new().stored_value_limit(StoredValueLimit::AtMostBytes(
                            STORED_VALUE_LIMIT_BYTES,
                        )),
                    )
            }

            pub fn price_watch_call(
                input: WatchIn,
            ) -> DurableFunctionCall<WatchIn, Watch, NoError> {
                PriceWatch::call(input)
            }
        }
    };
}

async_program!(isolated, Execution::Isolated);
async_program!(shared_async, Execution::Shared);

pub fn definitions(mode: Mode) -> Definitions {
    match mode {
        Mode::Isolated => isolated::definitions(),
        Mode::SharedAsync => shared_async::definitions(),
        Mode::SharedThread => panic!("DUR-04 runs on async bodies (isolated and shared_async)"),
    }
}

pub fn worker(mode: Mode) -> Worker {
    mixed_worker(&format!("dur04-{}", mode.name()), ISOLATED_PROCESSES)
}

pub fn price_watch_call(
    mode: Mode,
    input: WatchIn,
) -> DurableFunctionCall<WatchIn, Watch, NoError> {
    match mode {
        Mode::Isolated => isolated::price_watch_call(input),
        Mode::SharedAsync => shared_async::price_watch_call(input),
        Mode::SharedThread => panic!("DUR-04 runs on async bodies (isolated and shared_async)"),
    }
}

pub type PriceWatchRef = DurableRunRef<WatchIn, Watch, NoError>;
pub type PeerRef = DurableRunRef<PeerIn, PeerOut, NoError>;
pub type QuoteFeedRef = TaskRunRef<QuoteIn, QuotesDone, NoError>;
pub type PersistRef = TaskRunRef<PersistIn, Persisted, NoError>;

pub fn price_watch_ref(id: perennial::WorkflowRunId) -> PriceWatchRef {
    isolated::PriceWatch::ref_of(id)
}

pub fn peer_ref(id: perennial::WorkflowRunId) -> PeerRef {
    isolated::Peer::ref_of(id)
}

pub fn quote_feed_ref(id: TaskRunId) -> QuoteFeedRef {
    isolated::QuoteFeed::ref_of(id)
}

pub fn persist_ref(id: TaskRunId) -> PersistRef {
    isolated::PersistTask::ref_of(id)
}

pub fn persist_definition() -> DefinitionRef<PersistRef> {
    isolated::PersistTask::definition()
}
