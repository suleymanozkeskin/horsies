---
title: Testing
summary: Run tasks, workflows and schedules in the test process with TestRuntime, move its clock, inject crashes and lost replies, and check the definitions without a database.
related: [../tasks/defining-tasks, ../tasks/sending-tasks, ../concepts/workflows/workflow-api, ../configuration/app-config, ../tasks/blocking-api]
tags: [rust, testing, TestRuntime, TestSettings, CrashPoint, CallName, check]
---

# Testing

`TestRuntime::run(definitions, settings, async |rt| { .. }).await` runs the engine in the test process on a real
PostgreSQL test database. It has a clock that the test moves and fault switches. The task bodies run in the test
process, with no child process. A body has the timeout, the stop request and the cancel grace that a worker gives it, and
these times pass in real time, not on the test clock.

## A Test of a Task

```rust
use std::time::Duration;

use perennial::{
    Attempt, AttemptStop, Definitions, Execution, NoError, SendOutcome, Task, TaskSpec, TestRuntime,
    TestSettings, WaitAnswer,
};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Greeting {
    pub name: String,
}

pub struct Greet;

#[perennial::task]
impl Task for Greet {
    const NAME: &'static str = "greet";
    type Input = Greeting;
    type Output = String;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(10))
    }

    async fn run(_attempt: Attempt, input: Greeting) -> Result<String, AttemptStop<NoError>> {
        Ok(format!("hello {}", input.name))
    }
}

#[tokio::test]
async fn greet_returns_a_greeting() -> Result<(), Box<dyn std::error::Error>> {
    let database_url = std::env::var("PERENNIAL_TEST_DATABASE_URL")?;
    let definitions = Definitions::new().task::<Greet>();
    TestRuntime::run(definitions, TestSettings::new(database_url), async |rt| {
        let run = match rt.app().send(Greet::call(Greeting { name: "Ada".to_owned() })).await {
            SendOutcome::Sent(sent) => sent.run,
            other => return Err(format!("expected Sent, got {other:?}").into()),
        };
        rt.run_until_idle(50).await?;
        match rt.app().wait(&run, Duration::ZERO).await? {
            WaitAnswer::Completed(text) => assert_eq!(text, "hello Ada"),
            other => return Err(format!("expected Completed, got {other:?}").into()),
        }
        Ok(())
    })
    .await
}
```

- `TestRuntime::run` makes a fresh schema and drops it after the body ends, also after an early `?`. It refuses a production schema (`TEST_DATABASE_IS_PRODUCTION`) and a database that another live runtime holds (`TEST_DATABASE_IN_USE`). Use a database that holds nothing else.
- `TestSettings::new(url)` sets the database. `.wake_up_crash_limit(n)` and `.give_up_after(duration)` change the settings of the runtime.
- `rt.app()` is a `&Client`. Send, start, signal, wait and read on it as in production; each call repeats a lost or failed database call within the `give_up_after` of the settings.
- `rt.run_until_idle(max_items)` runs every due item, 1 to 1,000,000 items. `rt.run_next().await` runs one due item and answers `NextItem::ItemRan` or `NextItem::NothingDue`. `run_until_idle` gives `Err` with `ITEM_LIMIT_REACHED` when it ran `max_items` items and did not yet find that nothing is due: give more than the count of due items.
- `rt.clock().advance(by).await` moves the database clock; due timers fire at the next step. `rt.clock().now()` reads it.
- A jump over more than one due time is an outage of the fleet: nothing ran between, and the next step sees every time as passed. A jump of three hours over a wait of one hour and a run deadline of two hours ends the run by its deadline. To see each time answered in its turn, move the clock in parts and run the due items after each part.

## Faults and Stand-Ins

- `rt.crash_at(CrashPoint::ChildProcessDiesInBody)` makes the next pass that reaches the point die as a process crash would; a fresh worker recovers. At this point the body runs to its end first, then its child process dies: the attempt is lost, the effects of the body stay, and a retry makes them again. `CrashPoint::ChildProcessDiesInWakeUp` lets the child process of a wake-up die before the wake-up commits its end. The wake-up runs again, and the run is quarantined at the wake-up crash limit of the runtime. Other points include `AfterSendCommit`, `AfterClaimCommit`, `AfterBeginCommit`, `BeforeEndCommit`, `AfterEndCommit`, the wake-up commits, `AfterRecordedCallCommit`, `AfterSegmentCommit` and `AfterQuarantineCommit`. See `CrashPoint`.
- `rt.lose_worker().await` loses the worker with its claims. The next step recovers as a new worker.
- `rt.lose_next_reply(CallName::Send)` commits the next call and loses its reply. The library repairs it inside the call. This holds for a call of the app of the runtime. A call of an attempt answers its lost reply form, and a call in your own transaction gives `CallerTransactionFailed`. `rt.lose_reply_until_give_up(CallName::Send)` loses every reply until `give_up_after` passes; the app sees the `Maybe` outcome of a write, and the transient error of a read.
- A fault that you arm must happen. When a crash point was never reached, when an armed call lost no reply, or when a second armed crash point took the place of one that had not happened, `TestRuntime::run` panics with a `PerennialDefect` that names the fault. Such a test would pass and prove nothing. Each armed lost reply stands for one call: arm `CallName::Send` twice, and the next two calls lose a reply. Arm it again before each later call of the same name; then a call that lost no reply leaves an arm, and the end reports it. After a body that gave `Err`, that error stays the answer, and the fault is one line on standard error.
- `rt.with_body::<Task, _, _>(stand_in)` replaces a task body in this runtime with a stand-in closure. `with_blocking_body`, `with_database_step_body` and `with_blocking_database_step_body` are the other forms.
- A body that panics inside the scope does not close the runtime: its schema stays in the test database. A client that the body keeps past its end is a defect.

## Check Without a Database

`perennial::check(&definitions)` is a pure function. It runs every static rule and gives `Result<CheckPassed, InvalidConfig>`. `PANIC_STRATEGY_IS_ABORT` and `BLOCKING_DURABLE_BODY_NEEDS_PANIC_UNWIND` follow the panic strategy of the build that runs the check. A test build always unwinds, so this test does not report them; `Client::create` and the `check` command of the program's own binary do.

```rust
pub fn definitions_pass_the_check() -> Result<(), String> {
    match perennial::check(&Definitions::new().task::<Greet>()) {
        Ok(passed) => {
            assert_eq!(passed.definitions, 1);
            assert!(passed.findings.is_empty());
            Ok(())
        }
        Err(invalid) => {
            let lines: Vec<String> = invalid
                .problems
                .iter()
                .map(|problem| format!("{} [{}]: {}", problem.code.text(), problem.subject, problem.detail))
                .collect();
            Err(lines.join("\n"))
        }
    }
}
```

`Ok(CheckPassed)` holds `definitions`, `builders_run`, `findings` and `defaults`. `Err(InvalidConfig)` lists every problem in `problems`; a `ConfigProblem` has `code` (`CheckProblemCode`), `severity`, `subject`, `detail` and `location` (`ProblemLocation`: the place in the source, or the cause why there is none). A finding never refuses `create`.

`app.ops().check_live().await` reads the database for the live checks and gives `LiveCheckAnswer::LiveCheckPassed` or `LiveCheckReport { problems, findings, .. }`. `app.ops().replay_test(max_runs).await` replays the open durable-function runs with no side effects and gives `ReplayClean`, `ReplayFoundProblems` or `ReplayIncomplete`. Run the replay test before a deploy.

Outcomes that a body does not look at are not a check problem in Rust: the compiler refuses them. `#[perennial::task]` and `#[perennial::workflow]` deny `unused_must_use` on the body functions that they own; the body scan of `#[perennial::workflow]` runs at compile time. A missing `#[perennial::task]` fails with E0046 naming `TASK_ATTRIBUTE`; that error means the attribute is missing. See [Defining Tasks](/perennial/rust/tasks/defining-tasks/#define-a-task).

## Call Directly

`Attempt` has no public constructor, so a test cannot call `Greet::run(attempt, input)` directly. Put the pure logic of a
body in a plain function that `run` calls, and test that function. Run the task itself through the test runtime.
