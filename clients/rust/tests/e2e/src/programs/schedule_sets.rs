//! Scenario SCH-03: the schedule sets of two services on one database, and a worker that lists schedules and has no
//! scheduler.
//!
//! Every build has the task `sch03_tick` and the same worker. The builds differ in their schedule set, and in the
//! option `.scheduler(..)` of the config ([`SetBuild`]).

use std::time::Duration;

use chrono_tz::Tz;
use perennial::{
    Attempt, AttemptStop, Config, Database, Definitions, Execution, NoError, Schedule,
    SchedulePattern, ScheduleSet, Scheduler, Task, TaskSpec, Worker,
};
use serde::{Deserialize, Serialize};

use crate::flt_helpers::mixed_worker_seats;
use crate::programs::common::BODY_TIMEOUT;

/// The interval of both schedules: the shortest one that a schedule takes.
pub const EVERY: Duration = Duration::from_secs(1);

pub const BILLING_SET: &str = "billing";
pub const REPORTS_SET: &str = "reports";
pub const INVOICES: &str = "sch03_invoices";
pub const WEEKLY: &str = "sch03_weekly";

/// The schedule set of a build. Its worker has a scheduler, other than the one of [`SetBuild::BillingNoScheduler`] and
/// [`SetBuild::NoSet`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SetBuild {
    /// The set `billing` with `sch03_invoices`.
    Billing,
    /// The set of [`SetBuild::Billing`], with no scheduler.
    BillingNoScheduler,
    /// The set `reports` with `sch03_weekly`.
    Reports,
    /// No set.
    NoSet,
    /// The set `billing` with no schedule.
    BillingEmpty,
    /// The set `reports` with `sch03_weekly` and with `sch03_invoices`, a name of `billing`.
    ReportsTakesInvoices,
}

impl SetBuild {
    pub const ALL: [SetBuild; 6] = [
        SetBuild::Billing,
        SetBuild::BillingNoScheduler,
        SetBuild::Reports,
        SetBuild::NoSet,
        SetBuild::BillingEmpty,
        SetBuild::ReportsTakesInvoices,
    ];

    /// The name of the program that serves this build.
    pub const fn program_name(self) -> &'static str {
        match self {
            SetBuild::Billing => "schedule_sets_billing",
            SetBuild::BillingNoScheduler => "schedule_sets_billing_no_scheduler",
            SetBuild::Reports => "schedule_sets_reports",
            SetBuild::NoSet => "schedule_sets_no_set",
            SetBuild::BillingEmpty => "schedule_sets_billing_empty",
            SetBuild::ReportsTakesInvoices => "schedule_sets_reports_takes_invoices",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TickIn {
    pub label: String,
}

pub struct Tick;

#[perennial::task]
impl Task for Tick {
    const NAME: &'static str = "sch03_tick";
    type Input = TickIn;
    type Output = String;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, BODY_TIMEOUT)
    }

    async fn run(_attempt: Attempt, value: TickIn) -> Result<String, AttemptStop<NoError>> {
        Ok(value.label)
    }
}

fn of_set(name: &str, schedules: &[&str]) -> ScheduleSet {
    schedules
        .iter()
        .fold(ScheduleSet::new(name), |set, schedule| {
            set.schedule(Schedule::new(
                *schedule,
                Tick::call(TickIn {
                    label: (*schedule).to_owned(),
                }),
                SchedulePattern::interval(EVERY),
                Tz::UTC,
                1,
            ))
        })
}

pub fn definitions(build: SetBuild) -> Definitions {
    let base = Definitions::new().task::<Tick>();
    match build {
        SetBuild::Billing | SetBuild::BillingNoScheduler => {
            base.schedules(of_set(BILLING_SET, &[INVOICES]))
        }
        SetBuild::Reports => base.schedules(of_set(REPORTS_SET, &[WEEKLY])),
        SetBuild::NoSet => base,
        SetBuild::BillingEmpty => base.schedules(of_set(BILLING_SET, &[])),
        SetBuild::ReportsTakesInvoices => base.schedules(of_set(REPORTS_SET, &[WEEKLY, INVOICES])),
    }
}

pub fn worker() -> Worker {
    mixed_worker_seats("sch03-worker", 1, 2)
}

/// The config of the worker of `build` on the database `database_url`. Pure.
pub fn config(build: SetBuild, database_url: &str) -> Config {
    let config = Config::new(Database::new(database_url)).worker(worker());
    match build {
        SetBuild::BillingNoScheduler | SetBuild::NoSet => config,
        SetBuild::Billing
        | SetBuild::Reports
        | SetBuild::BillingEmpty
        | SetBuild::ReportsTakesInvoices => {
            config.scheduler(Scheduler::new().check_interval(Duration::from_secs(1)))
        }
    }
}
