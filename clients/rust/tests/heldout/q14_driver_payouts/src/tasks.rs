use std::time::Duration;

use chrono::{DateTime, Utc};
use perennial::{
    Attempt, AttemptStop, BuiltInCode, Execution, KeyedSendOutcome, NoWaitApp, Once, Origin,
    PROCESS_LOSS_CODES, PerennialError, Queue, Retention, Retry, Task, TaskRunRef, TaskSpec,
    sets::NoWaitKeyedSendReason,
};
use serde::{Deserialize, Serialize};

use super::clients::{DriverLedgerClient, PayoutClientError, PayoutGatewayClient};
use super::domain::{
    DriverKeyConflictRecord, DriverPayoutInput, DriverPayoutReceipt, DriverWeeklyEarnings,
    WeeklyPayoutBatchInput, WeeklyPayoutBatchOutput, driver_payout_key, iso_week_from_slot,
};
use super::zones::parse_zone;

pub const PAYOUT_QUEUE: Queue = Queue::new("rideshare.payouts", 25);
/// How long a driver's payout key stays after its run ends: a second dispatch of the same week inside this time
/// finds the first payout.
pub const PAYOUT_KEY_KEEP: Duration = Duration::from_secs(30 * 86_400);

#[derive(Debug, Clone, Serialize, Deserialize, PerennialError)]
pub enum DriverPayoutError {
    #[perennial(code = "BANK_GATEWAY_UNAVAILABLE")]
    BankGatewayUnavailable { message: String },
    #[perennial(code = "INVALID_BANK_ACCOUNT")]
    InvalidBankAccount { driver_id: String },
}

#[derive(Debug, Clone, Serialize, Deserialize, PerennialError)]
pub enum DispatchPayoutsError {
    #[perennial(code = "INVALID_TIMEZONE")]
    InvalidTimezone { timezone_name: String },
    #[perennial(code = "MISSING_SCHEDULE_SLOT")]
    MissingScheduleSlot,
    #[perennial(code = "LEDGER_UNAVAILABLE")]
    LedgerUnavailable { message: String },
}

type PayDriverRun = TaskRunRef<DriverPayoutInput, DriverPayoutReceipt, DriverPayoutError>;

/// What the keyed payout send of one driver gave.
enum DriverDispatch {
    SentNew,
    ReplayedExisting,
    Conflict(DriverKeyConflictRecord),
}

/// The planned fire time of the schedule fire that made this run, directly or at the root of its lineage.
fn slot_from_origins(origin: &Origin, root_origin: &Origin) -> Option<DateTime<Utc>> {
    match origin {
        Origin::ScheduledFire { fire_time, .. } => Some(*fire_time),
        Origin::SentByCaller
        | Origin::SentByRun { .. }
        | Origin::RerunOf { .. }
        | Origin::EndHookOf { .. } => match root_origin {
            Origin::ScheduledFire { fire_time, .. } => Some(*fire_time),
            Origin::SentByCaller
            | Origin::SentByRun { .. }
            | Origin::RerunOf { .. }
            | Origin::EndHookOf { .. } => None,
        },
    }
}

/// Sends one driver's payout under its driver-and-week key. The key makes the same call again safe, so a send whose
/// reply was lost is made again once; a second lost reply is the outcome `MaybeSent`.
async fn send_driver_payout(
    app: &NoWaitApp,
    input: &DriverPayoutInput,
    key: &Once,
) -> KeyedSendOutcome<PayDriverRun, NoWaitKeyedSendReason> {
    let first = app
        .send_keyed(PayDriver::call(input.clone()), key.clone())
        .await;
    match first {
        KeyedSendOutcome::MaybeKeyedSent(_) => {
            app.send_keyed(PayDriver::call(input.clone()), key.clone())
                .await
        }
        other => other,
    }
}

async fn dispatch_driver(
    app: &NoWaitApp,
    driver: DriverWeeklyEarnings,
    week_id: &str,
) -> Result<DriverDispatch, AttemptStop<DispatchPayoutsError>> {
    let key = Once::keep(
        driver_payout_key(&driver.driver_id, week_id),
        PAYOUT_KEY_KEEP,
    );
    let input = DriverPayoutInput {
        driver_id: driver.driver_id,
        week_id: week_id.to_string(),
        amount_cents: driver.amount_cents,
        currency: driver.currency,
    };
    match send_driver_payout(app, &input, &key).await {
        KeyedSendOutcome::AlreadySent(_) => Ok(DriverDispatch::ReplayedExisting),
        KeyedSendOutcome::Sent(_) => Ok(DriverDispatch::SentNew),
        KeyedSendOutcome::KeyConflict(conflict) => {
            Ok(DriverDispatch::Conflict(DriverKeyConflictRecord {
                driver_id: input.driver_id,
                week_id: input.week_id,
                existing_run_id: conflict.run.id().to_string(),
            }))
        }
        // The payout key makes the same send again safe, so the body returns both failures: the attempt fails with
        // `FailedOutcomeReturned` and the retry policy runs the body again. A send with no key could not return its
        // Maybe: the compiler refuses it.
        KeyedSendOutcome::NotSent(reason) => Err(reason.into()),
        KeyedSendOutcome::MaybeKeyedSent(maybe) => Err(maybe.into()),
    }
}

fn payout_error(error: PayoutClientError) -> DriverPayoutError {
    match error {
        PayoutClientError::BankGatewayUnavailable(message)
        | PayoutClientError::LedgerUnavailable(message) => {
            DriverPayoutError::BankGatewayUnavailable { message }
        }
        PayoutClientError::InvalidBankAccount(driver_id) => {
            DriverPayoutError::InvalidBankAccount { driver_id }
        }
    }
}

pub struct PayDriver;

#[perennial::task]
impl Task for PayDriver {
    const NAME: &'static str = "rideshare.pay_driver";
    type Input = DriverPayoutInput;
    type Output = DriverPayoutReceipt;
    type Error = DriverPayoutError;

    fn spec() -> TaskSpec<Self> {
        let retry = Retry::exponential(6, Duration::from_secs(10), Duration::from_secs(600))
            .jitter_pct(20)
            .on(DriverPayoutError::BANK_GATEWAY_UNAVAILABLE)
            .on_built_in(PROCESS_LOSS_CODES);
        TaskSpec::new(Execution::Shared, Duration::from_secs(120))
            .queue(PAYOUT_QUEUE)
            .retry(retry)
            .retention(Retention::days(365))
            .cancel_grace(Duration::from_secs(30))
    }

    async fn run(
        attempt: Attempt,
        input: Self::Input,
    ) -> Result<Self::Output, AttemptStop<Self::Error>> {
        let gateway = PayoutGatewayClient::connect();
        gateway
            .send_transfer(&input, attempt.operation_key())
            .await
            .map_err(|error| payout_error(error).into())
    }
}

pub struct DispatchWeeklyPayouts;

#[perennial::task]
impl Task for DispatchWeeklyPayouts {
    const NAME: &'static str = "rideshare.dispatch_weekly_payouts";
    type Input = WeeklyPayoutBatchInput;
    type Output = WeeklyPayoutBatchOutput;
    type Error = DispatchPayoutsError;

    fn spec() -> TaskSpec<Self> {
        // A payout send that fails ends the attempt with its failed outcome, and the attempt retries; the payout
        // keys make the sends of the next attempt safe.
        let retry = Retry::exponential(5, Duration::from_secs(15), Duration::from_secs(300))
            .jitter_pct(20)
            .on(DispatchPayoutsError::LEDGER_UNAVAILABLE)
            .on_built_in(PROCESS_LOSS_CODES)
            .on_built_in(&[BuiltInCode::FailedOutcomeReturned]);
        TaskSpec::new(Execution::Shared, Duration::from_secs(600))
            .queue(PAYOUT_QUEUE)
            .retry(retry)
            .retention(Retention::days(365))
            .cancel_grace(Duration::from_secs(30))
    }

    async fn run(
        attempt: Attempt,
        input: Self::Input,
    ) -> Result<Self::Output, AttemptStop<Self::Error>> {
        let timezone = parse_zone(&input.timezone_name).ok_or_else(|| {
            DispatchPayoutsError::InvalidTimezone {
                timezone_name: input.timezone_name.clone(),
            }
        })?;
        let planned_time = slot_from_origins(attempt.origin(), attempt.root_origin())
            .ok_or(DispatchPayoutsError::MissingScheduleSlot)?;
        let week_id = iso_week_from_slot(planned_time, timezone);
        let earnings = DriverLedgerClient::connect()
            .list_weekly_earnings(&input.region, &week_id)
            .await
            .map_err(|error| match error {
                PayoutClientError::LedgerUnavailable(message)
                | PayoutClientError::BankGatewayUnavailable(message)
                | PayoutClientError::InvalidBankAccount(message) => {
                    DispatchPayoutsError::LedgerUnavailable { message }
                }
            })?;

        let mut output = WeeklyPayoutBatchOutput {
            week_id,
            sent_new: 0,
            replayed_existing: 0,
            conflicts: Vec::new(),
        };
        for driver in earnings {
            match dispatch_driver(attempt.app(), driver, &output.week_id).await? {
                DriverDispatch::SentNew => output.sent_new += 1,
                DriverDispatch::ReplayedExisting => output.replayed_existing += 1,
                DriverDispatch::Conflict(record) => output.conflicts.push(record),
            }
        }
        Ok(output)
    }
}
