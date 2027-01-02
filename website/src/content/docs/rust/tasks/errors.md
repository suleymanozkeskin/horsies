---
title: Task Errors
summary: Declare a closed error enum with PerennialError and NoError, return AttemptStop from a task body, and read the built-in codes and reasons of failures.
related: [defining-tasks, retrieving-results, ../configuration/app-config, ../../tasks/errors]
tags: [rust, errors, PerennialError, AttemptStop, RunStop, NoError, BuiltInCode, Reason]
---

# Task Errors

A task body returns `Result<Output, AttemptStop<E>>`. `E` is the closed error enum of the task, or `NoError` when the task declares no error. The library records its own failures with the built-in codes, for example `TASK_TIMEOUT` or `ATTEMPT_LOST_WITH_WORKER`. The meaning of each code is on the shared [Errors Reference](/perennial/tasks/errors/).

## The Code Type

Derive `PerennialError` on an enum that also derives `Serialize` and `Deserialize`. Each variant has `#[perennial(code = "CODE")]`. The code starts with `A-Z` and then uses `A-Z`, `0-9` and `_`, and has 1 to 64 bytes. The derive writes `CODES`, `code(&self)` and one associated constant per variant typed `ErrorCode<Self>`: `ChargeError::CARD_DECLINED`. The code names the constant, not the variant: `#[perennial(code = "PAYMENT_REFUSED")] CardDeclined` gives `PAYMENT_REFUSED`.

```rust
use perennial::PerennialError;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PerennialError, Serialize, Deserialize)]
pub enum ChargeError {
    #[perennial(code = "CARD_DECLINED")]
    CardDeclined { decline_code: String },
    #[perennial(code = "RATE_LIMITED")]
    RateLimited,
}
```

These are compile errors:

- a variant without `#[perennial(code = "CODE")]`;
- a code that is not `A-Z` first, then `A-Z`, `0-9` or `_`, or a code longer than 64 bytes;
- two variants with one code.

A code that is a built-in code, `WORKFLOW_STOPPED`, another end code of a run (such as `CANCELLED_BY_RUN`), an outcome kind, or a reason name or code is refused by `perennial check` with `ERROR_CODE_RESERVED`.

For a task with no codes of its own, use `NoError`: `Result<T, NoError>` is always `Ok`. A hand-written `PerennialError` impl keeps the same contract: `CODES` lists every code in variant order and `code()` returns the code text of the value.

The `PerennialError` derive and the required `#[perennial::task]` attribute are separate rules. `#[perennial::task]` must go on `impl Task` or `impl BlockingTask`. Without it rustc fails with E0046 and names the missing hidden item `TASK_ATTRIBUTE`; that error means the attribute is missing.

## AttemptStop and RunStop

- `Ok(value)` completes the attempt with `value`.
- `Err(error.into())` ends the attempt with the declared error. `Err(AttemptStop::Failed(error))` is the same.
- `AttemptStop::CallFailed(failure)` is the failed outcome of a call in the body. `AttemptStop::Stopped(requested)` records the stop request that the body answered.
- A write that can end in a lost reply gives a flat `#[must_use]` outcome enum, not a `Result`. `?` does not compile on it. The reason of a `NotSent` and the maybe of a keyed call convert into `AttemptStop` with `Err(value.into())`; the maybe of an unkeyed call does not compile.
- `#[perennial::task]` puts `#[deny(unused_must_use)]` on `run`, so a dropped outcome fails to compile. `let _ = outcome;` is the documented deliberate discard. Do not discard a `Maybe...`.
- A declared error converts into `AttemptStop<E>`, not into a `Maybe...` reason. The compiler checks the error type of each call against the body's error type.

A durable function body returns `Result<T, RunStop<E>>`. `RunStop` converts from the reason of a failed `ctx` call and from a declared error; a step whose declared error differs from the error of the run must be handled explicitly before `?`. `RunStop::ReturnedDeclaredError(error)` returns the declared error of a step or child as the outcome of the run: the run ends failed with `FailedOutcomeReturned`. See [Workflow API](/perennial/rust/concepts/workflows/workflow-api/).

A cancel, a fail or a passed deadline of the run is no error of a `ctx` call. The next `ctx` call that starts a step or records a value suspends the body, and the next wake-up applies the stop. When the wake-up also lost its claim, the call gives the lost claim first. The closure of `ctx.record` can run after such a stop, and its value is dropped.

## Reading Failures and Reasons

`reason.code()` returns the closed code of a reason; `reason.retry()` returns a `RetryCondition` that says what must change before a second try works; `reason.subject()` and `reason.detail()` give the subject and optional detail. Import the `Reason` trait to call them.

- `RetryCondition::SameCallAgain`: the call had a key or a dedup key; call it again. `app.repeat(maybe)` is safe too, for a `MaybeKeyed...` outcome.
- `RetryCondition::OnlyAsRepeat`: the call had no key; call `app.repeat(maybe)`.
- `RetryCondition::SameCallReadsTheState`: a command, a schedule write or a schedule fire; make the same call again. It finds the state that the first call set, or sets it now, and its answer says which state it found. See [The Same Call Again](/perennial/tasks/errors/#the-same-call-again).
- `RetryCondition::Later`: nothing was written; the same call later can work with no other change.
- `RetryCondition::Never`: the target is gone for good or the run ended; a retry never helps.
- `RetryCondition::AfterCallChange`: the same call is refused again; change the call or its input.
- `RetryCondition::AfterDeploymentChange`: the same call can work after a deployment change (registration, grant, schema, setting or build).
- `RetryCondition::AfterTargetStateChange`: nothing was written; the state of the target refuses the call now, and the same call can work after the state changes.
- `RetryCondition::ReconcileByIds`: `app.repeat`, `app.held_answer`, and a repeated command whose record retention removed give it (`OutcomeUnknowable`): retention removed the record of the first call, so no call can tell whether it committed. Read the runs that `run_ids` names (empty for a command that names no run; read the state of its target).
- `RetryCondition::AfterCallerTransactionRestart`: the caller transaction can only roll back; run the whole transaction again.

Built-in codes are the variants of `BuiltInCode`; the full code catalog is `ReasonCode`. Examples of built-in codes are `UNHANDLED_EXCEPTION`, `TASK_TIMEOUT`, `ATTEMPT_CRASHED_ITS_CHILD_PROCESS`, `ATTEMPT_LOST_WITH_WORKER` and `RESULT_TOO_LARGE`. The [Errors Reference](/perennial/tasks/errors/#failure-codes-builtincode) gives the meaning of each code. A policy retries a built-in code only when it lists that code with `Retry::on_built_in`. `PROCESS_LOSS_CODES` lists the codes of a lost process that the attempt did not cause.

A read or a wait gives `Result<answer, reason>` or a reason set:

- `WaitError::Failed(error)` holds the declared error of the task.
- `WaitError::NotCompleted(failure)` holds `NotCompleted`; `failure.reason` is a `TaskRunEndReason`: `BuiltInFailure(failed)`, `FailedOutcomeReturned(returned)`, `Cancelled(cancelled)` or `DeadlinePassed(passed)`.
- `WaitError::NotRead(reason)` holds the read failure.
- Other reads return their reason type, such as `ReadReason` or `InputReadReason`. A reason set is a closed enum; a `match` on it has no wildcard, so a new variant fails the build.

`TaskRunEndReason::FailedOutcomeReturned` is returned when a body returns the failed outcome of a call. `UnhandledFailedOutcome` and `UnhandledMaybeOutcome` describe Python and TypeScript bodies; a Rust body cannot end that way because the compiler refuses a dropped outcome.

Two codes of `DeployError` say that a login failed before the server answered:

- `DeployCode::DatabasePasswordMissing`: the server asks for a password, and the connection has none. Set the password in the URL, in `PGPASSWORD` or in `~/.pgpass`.
- `DeployCode::DatabaseAuthenticationFailedInClient`: the client could not complete the login exchange that the server asked for. Check the login method of the server and the `channel_binding` of the URL. Check the identity of the server and the password.
- `DeployCode::DatabaseServerCertificateRefused`: the client refused the certificate of the server. The detail names the cause: an unknown authority, a certificate for another host name, or a time outside its validity. Check the `sslrootcert` and the host name of the URL, and the certificate of the server. A worker does not try again.

## When a Repeat Is Refused

`app.repeat(maybe)` can be refused, for example because the task is not registered any more. The repeat itself then wrote nothing. The first call can still write: a send commits by itself, and so does a start of one workflow run, so it can arrive late. The outcome stays unknown until that is impossible, and `reason.why()` says which case it is:

| `reason.why()` | What it means | What to do |
|---|---|---|
| `WhyUnknown::ReplyLost` | The reply was lost. | Repeat now: `app.repeat(maybe)`. |
| `WhyUnknown::WorkEndedWithNoAnswer` | Perennial ended its work on the call before it had the answer. The log of the process that made the call has the cause. | The same as for a lost reply: `app.repeat(maybe)`. |
| `WhyUnknown::RepeatRefusedFirstMayArrive` | The repeat was refused with the code in `refusal`. The first call did not run then, and it can still arrive. | Repeat at `final_from` or later. That answer is final. |
| `WhyUnknown::RepeatRefusedFirstStillRuns` | The repeat was refused with the code in `refusal`, while the first call ran. | Repeat again. The first call ends soon. |

`final_from` is five minutes after the first call made its id.

When a fault of the database stops `app.repeat`, the reason is `WhyUnknown::ReplyLost`, also when the first call had `WhyUnknown::WorkEndedWithNoAnswer`: the text of a lost call does not hold its cause.

The `refusal` of a repeat can be `RepeatRefusalCode::Reason(ReasonCode::OptionsOfDefinitionDiffer)` (`OPTIONS_OF_DEFINITION_DIFFER`): the call left an option out, and the definition has another value for it now than when the call was made. The repeat wrote nothing. A send, a send batch and the start of one workflow run can give it. After the time in `final_from`, a repeat of the same lost call answers `REPEAT_REFUSED_FIRST_CALL_NOT_COMMITTED`: nothing was written, and the repeat can never send it. Make the call again; it takes the options that the definition has now.

A send with a key has two repairs. `app.repeat(maybe)` keeps the run id of the first call, and its answer can also be `AlreadySent` or `KeyConflict`. While the first call can still arrive, a key that belongs to another request is no final answer: the `refusal` of the repeat is then `RepeatRefusalCode::KeyConflict`, and a repeat at `final_from` or later gives the final one.

The other repair is the same call again. That call has a run id of its own, so its refusal says nothing about the first call. To see whether the first call wrote its run, read `app.state(&maybe.run)`. It answers `RunNotFoundMayStillCommit` while the first call can still commit.

## Programmer Defects

No Perennial call panics. Only a defect of the program panics, with a `PerennialDefect` payload that names the subject and the cause. A `PerennialDefect` that unwinds prints its subject and cause as `perennial defect at <subject>: <cause>` with the panic location, not `Box<dyn Any>`. `Client::create` installs the panic hook once per process; every other panic goes to the hook that was there before. A panic in a task body is stored as a run failure (the code `UNHANDLED_EXCEPTION`). A panic in the `Serialize` of the value that the body returned, or of its declared error, is not a panic of the body: the run fails with `RESULT_ENCODE_RAISED`, and the detail is `the encode of the returned value raised <the text of the panic>`, as in Python and TypeScript. Return `Err(error.into())` for an expected failure; do not use a panic for it.

## Reading a Stored Error

A read returns the task's error inside `WaitError::Failed`; see [Retrieving Results](/perennial/rust/tasks/retrieving-results/). A stored error whose custom code `E` does not name cannot be read as the task's error type; the read fails with a `DeployError` whose code is `RUN_ERROR_CODE_UNKNOWN`, and the reason carries the stored code text.
