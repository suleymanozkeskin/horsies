//! `repeat` of a `signal_or_start` with no dedup key whose reply was lost, for the lost outcome and for its stored text.
//! The test runtime commits the first call and loses each of its replies (`lose_reply_until_give_up`).

use std::time::Duration;

use perennial::{
    CallName, Definitions, DurableFunction, DurableFunctionSpec, DurableRunRef, Execution,
    LostCall, MaybeSignaledOrStarted, NoError, Once, Reason, RetryCondition, RunStop, Signal,
    SignalDelivery, SignalOrStartOutcome, TestRuntime, TestSettings, WorkflowContext,
    sets::{MaybeReason, TestRuntimeReason},
};
use perennial_test_support::database::TestDatabase;

const NUDGE: Signal<i64, ()> = Signal::new("rsos_nudge", 4);

struct Waiting;

#[perennial::workflow]
impl DurableFunction for Waiting {
    const NAME: &'static str = "rsos_waiting";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = i64;
    type Error = NoError;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, Duration::from_secs(300)).signal(NUDGE)
    }
    async fn run(_ctx: WorkflowContext, input: i64) -> Result<i64, RunStop<NoError>> {
        Ok(input)
    }
}

type Lost = MaybeSignaledOrStarted<DurableRunRef<i64, i64, NoError>, ()>;

async fn on_runtime(body: impl AsyncFnOnce(&TestRuntime)) {
    let database = TestDatabase::create().await;
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        Definitions::new().durable_function::<Waiting>(),
        TestSettings::new(database.url().to_owned()).give_up_after(Duration::from_millis(300)),
        async |rt| {
            body(rt).await;
            Ok(())
        },
    )
    .await;
    scope.expect("scope");
}

/// Calls with the key `key` and loses the reply of the committed call.
async fn lost_call(rt: &TestRuntime, key: &str, value: i64) -> Lost {
    rt.lose_reply_until_give_up(CallName::SignalOrStart);
    let call = Waiting::call(1);
    match rt
        .app()
        .signal_or_start(call, Once::forever(key), NUDGE.with(value))
        .await
    {
        SignalOrStartOutcome::MaybeSignaledOrStarted(lost) => {
            assert_eq!(lost.reason.retry(), RetryCondition::OnlyAsRepeat);
            lost
        }
        other => panic!("expected a lost reply, got {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_repeat_of_a_call_that_started_its_run_answers_started_with_signal() {
    on_runtime(async |rt| {
        let lost = lost_call(rt, "rsos-started", 7).await;
        let run = lost.run.id().clone();
        let read = match lost.to_text().parse::<LostCall>() {
            Ok(LostCall::SignalOrStartDurable(read)) => read,
            other => panic!("the text of a lost signal_or_start: {other:?}"),
        };
        match rt.app().repeat(lost).await {
            SignalOrStartOutcome::StartedWithSignal(started) => {
                assert_eq!(started.run.id(), &run);
                // The run holds the signal once.
                assert_eq!(started.sent.delivery, SignalDelivery::Buffered);
                assert_eq!(started.sent.buffered, Some(1));
            }
            other => panic!("the repeat of the lost call: {other:?}"),
        }
        match rt.app().repeat(read).await {
            SignalOrStartOutcome::StartedWithSignal(started) => assert_eq!(started.run.id(), &run),
            other => panic!("the repeat of the read call: {other:?}"),
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_repeat_of_a_call_that_signaled_the_open_run_answers_that_run() {
    on_runtime(async |rt| {
        let key = "rsos-open";
        let first = match rt
            .app()
            .signal_or_start(Waiting::call(1), Once::forever(key), NUDGE.with(1))
            .await
        {
            SignalOrStartOutcome::StartedWithSignal(started) => started.run,
            other => panic!("the first call starts the run: {other:?}"),
        };
        let lost = lost_call(rt, key, 2).await;
        // `lost.run` is the run that a start would have made. The signal went to the run of the key.
        assert_ne!(lost.run.id(), first.id());
        let read = match lost.to_text().parse::<LostCall>() {
            Ok(LostCall::SignalOrStartDurable(read)) => read,
            other => panic!("the text of a lost signal_or_start: {other:?}"),
        };
        match rt.app().repeat(lost).await {
            SignalOrStartOutcome::SignaledOpenRun(signaled) => {
                assert_eq!(signaled.run.id(), first.id());
                // The run holds the two signals of the two calls.
                assert_eq!(signaled.sent.buffered, Some(2));
            }
            other => panic!("the repeat of the lost call: {other:?}"),
        }
        match rt.app().repeat(read).await {
            SignalOrStartOutcome::SignaledOpenRun(signaled) => {
                assert_eq!(signaled.run.id(), first.id());
            }
            other => panic!("the repeat of the read call: {other:?}"),
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_repeat_whose_reply_is_lost_too_answers_the_maybe_outcome_of_the_first_call() {
    on_runtime(async |rt| {
        let lost = lost_call(rt, "rsos-again", 7).await;
        let run = lost.run.id().clone();
        rt.lose_reply_until_give_up(CallName::Repeat);
        match rt.app().repeat(lost).await {
            SignalOrStartOutcome::MaybeSignaledOrStarted(again) => {
                assert!(
                    matches!(again.reason, MaybeReason::LostReply(_)),
                    "{again:?}"
                );
                assert_eq!(again.run.id(), &run);
            }
            other => panic!("a second lost reply: {other:?}"),
        }
    })
    .await;
}
