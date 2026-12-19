//! What a worker process serves: the program, the seat mode and the build. The harness writes the selection into the
//! environment of a worker process; the worker binary reads it back. A core child process of the worker inherits the
//! environment and starts the same binary again, so the child serves the same selection: the command line of a child
//! belongs to the core and carries no selection.

use std::fmt;

use horsies::Execution;

pub const PROGRAM_VARIABLE: &str = "HORSIES_E2E_PROGRAM";
pub const MODE_VARIABLE: &str = "HORSIES_E2E_MODE";
pub const BUILD_VARIABLE: &str = "HORSIES_E2E_BUILD";

/// The scenario programs that a worker can serve.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Program {
    /// CMP-02: tenant onboarding three levels deep.
    Onboarding,
    /// CMP-03: a graph whose children end every way.
    Audit,
    /// DUR-01: order fulfilment.
    Orders,
    /// SIG-01: support tickets.
    Tickets,
    /// SIG-02: usage metering.
    Metering,
    /// CMP-05: catalog import, a deploy bug and its bulk repair.
    CatalogImport,
    /// CMP-06: campaign launch, a returning parent with keep and cancel children.
    Campaign,
    /// CMP-08: release train joins, skips and nested failures.
    ReleaseTrain,
    /// DUR-03: bulk re-pricing under a per-creating-run limit.
    Repricing,
    /// DUR-04: recorded values, published values and change waits.
    PriceWatch,
    /// CMP-01: batch fulfilment on uniform isolated seats.
    FulfilmentIsolated,
    /// CMP-01: batch fulfilment on uniform shared async seats.
    FulfilmentSharedAsync,
    /// CMP-01: batch fulfilment on uniform shared thread seats.
    FulfilmentSharedThread,
    /// CMP-01: batch fulfilment with mixed seats.
    FulfilmentMixed,
    /// CMP-04: account settlement, children end every way through a worker kill.
    Settlement,
    /// CMP-07: org-chart recursion and an end-hook chain at the tree depth limit.
    OrgChart,
    /// CMP-09: nightly digest, runs that runs make and never wait for.
    Digest,
    /// DUR-05: a meter rolls into a new segment on version 2.
    Meter,
    /// DUR-02: ledger posting through inline and database steps.
    LedgerPosting,
    /// SIG-03: expense approval graph with signal-wait nodes.
    Approvals,
    /// SIG-04: quote negotiation with signal replies.
    Quotes,
    /// DUR-06: failure catalogue of step body ends.
    Failures,
    /// SIG-05: graceful shutdown of import jobs.
    Imports,
    /// GRF-01: invoice graphs.
    Invoices,
    /// GRF-02: graph join edge cases.
    Joins,
    /// GRF-02: graph join edge cases on a worker with one seat.
    JoinsOneSeat,
    /// CTL-01: the data pipeline.
    Pipeline,
    /// CTL-02 and CTL-03: batch payouts.
    Payouts,
    /// CTL-04: fraud review task cancel scopes.
    Reviews,
    /// CTL-05: claims desk pause, signals and timers.
    Claims,
    /// CTL-05: claims desk on bodies that ignore their stop request.
    ClaimsStubborn,
    /// CTL-06: fleet supervisor, queued checkpoint, caller signals the listener.
    FleetCallerQueued,
    /// CTL-06: fleet supervisor, queued checkpoint, the supervisor signals the listener.
    FleetSupervisorQueued,
    /// CTL-06: fleet supervisor, inline checkpoint, caller signals the listener.
    FleetCallerInline,
    /// CTL-07: refund desk reruns.
    Refunds,
}

impl Program {
    pub fn name(self) -> &'static str {
        match self {
            Program::Onboarding => "onboarding",
            Program::Audit => "audit",
            Program::Orders => "orders",
            Program::Tickets => "tickets",
            Program::Metering => "metering",
            Program::CatalogImport => "catalog_import",
            Program::Campaign => "campaign",
            Program::ReleaseTrain => "release_train",
            Program::Repricing => "repricing",
            Program::PriceWatch => "price_watch",
            Program::FulfilmentIsolated => "fulfilment_isolated",
            Program::FulfilmentSharedAsync => "fulfilment_shared_async",
            Program::FulfilmentSharedThread => "fulfilment_shared_thread",
            Program::FulfilmentMixed => "fulfilment_mixed",
            Program::Settlement => "settlement",
            Program::OrgChart => "org_chart",
            Program::Digest => "digest",
            Program::Meter => "dur05_meter",
            Program::LedgerPosting => "ledger_posting",
            Program::Approvals => "approvals",
            Program::Quotes => "quotes",
            Program::Failures => "failures",
            Program::Imports => "imports",
            Program::Invoices => "invoices",
            Program::Joins => "joins",
            Program::JoinsOneSeat => "joins_one_seat",
            Program::Pipeline => "pipeline",
            Program::Payouts => "payouts",
            Program::Reviews => "reviews",
            Program::Claims => "claims",
            Program::ClaimsStubborn => "claims_stubborn",
            Program::FleetCallerQueued => "fleet_caller_queued",
            Program::FleetSupervisorQueued => "fleet_supervisor_queued",
            Program::FleetCallerInline => "fleet_caller_inline",
            Program::Refunds => "refunds",
        }
    }

    fn parse(text: &str) -> Result<Program, SelectionError> {
        match text {
            "onboarding" => Ok(Program::Onboarding),
            "audit" => Ok(Program::Audit),
            "orders" => Ok(Program::Orders),
            "tickets" => Ok(Program::Tickets),
            "metering" => Ok(Program::Metering),
            "catalog_import" => Ok(Program::CatalogImport),
            "campaign" => Ok(Program::Campaign),
            "release_train" => Ok(Program::ReleaseTrain),
            "repricing" => Ok(Program::Repricing),
            "price_watch" => Ok(Program::PriceWatch),
            "fulfilment_isolated" => Ok(Program::FulfilmentIsolated),
            "fulfilment_shared_async" => Ok(Program::FulfilmentSharedAsync),
            "fulfilment_shared_thread" => Ok(Program::FulfilmentSharedThread),
            "fulfilment_mixed" => Ok(Program::FulfilmentMixed),
            "settlement" => Ok(Program::Settlement),
            "org_chart" => Ok(Program::OrgChart),
            "digest" => Ok(Program::Digest),
            "dur05_meter" => Ok(Program::Meter),
            "ledger_posting" => Ok(Program::LedgerPosting),
            "approvals" => Ok(Program::Approvals),
            "quotes" => Ok(Program::Quotes),
            "failures" => Ok(Program::Failures),
            "imports" => Ok(Program::Imports),
            "invoices" => Ok(Program::Invoices),
            "joins" => Ok(Program::Joins),
            "joins_one_seat" => Ok(Program::JoinsOneSeat),
            "pipeline" => Ok(Program::Pipeline),
            "payouts" => Ok(Program::Payouts),
            "reviews" => Ok(Program::Reviews),
            "claims" => Ok(Program::Claims),
            "claims_stubborn" => Ok(Program::ClaimsStubborn),
            "fleet_caller_queued" => Ok(Program::FleetCallerQueued),
            "fleet_supervisor_queued" => Ok(Program::FleetSupervisorQueued),
            "fleet_caller_inline" => Ok(Program::FleetCallerInline),
            "refunds" => Ok(Program::Refunds),
            other => Err(SelectionError::Unknown {
                variable: PROGRAM_VARIABLE,
                text: other.to_owned(),
            }),
        }
    }
}

/// The seat kind of the work under test (catalog dimension `mode`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Mode {
    /// Every attempt and every wake-up runs in a child process of its own.
    Isolated,
    /// Async bodies on the async seats of a shared child process.
    SharedAsync,
    /// Blocking bodies on the thread seats of a shared child process.
    SharedThread,
}

impl Mode {
    pub const ALL: [Mode; 3] = [Mode::Isolated, Mode::SharedAsync, Mode::SharedThread];

    pub fn name(self) -> &'static str {
        match self {
            Mode::Isolated => "isolated",
            Mode::SharedAsync => "shared_async",
            Mode::SharedThread => "shared_thread",
        }
    }

    /// The execution word of the definitions of this mode.
    pub fn execution(self) -> Execution {
        match self {
            Mode::Isolated => Execution::Isolated,
            Mode::SharedAsync | Mode::SharedThread => Execution::Shared,
        }
    }

    fn parse(text: &str) -> Result<Mode, SelectionError> {
        match text {
            "isolated" => Ok(Mode::Isolated),
            "shared_async" => Ok(Mode::SharedAsync),
            "shared_thread" => Ok(Mode::SharedThread),
            other => Err(SelectionError::Unknown {
                variable: MODE_VARIABLE,
                text: other.to_owned(),
            }),
        }
    }
}

/// Which build of the definitions a worker serves. Later scenarios add the builds of a version change.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Build {
    Standard,
    /// The build with the deploy bug of the scenario.
    Bug,
    /// The fixed build of the scenario.
    Fixed,
}

impl Build {
    pub fn name(self) -> &'static str {
        match self {
            Build::Standard => "standard",
            Build::Bug => "bug",
            Build::Fixed => "fixed",
        }
    }

    fn parse(text: &str) -> Result<Build, SelectionError> {
        match text {
            "standard" => Ok(Build::Standard),
            "bug" => Ok(Build::Bug),
            "fixed" => Ok(Build::Fixed),
            other => Err(SelectionError::Unknown {
                variable: BUILD_VARIABLE,
                text: other.to_owned(),
            }),
        }
    }
}

/// One worker selection: the three environment variables of a worker process.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Selection {
    pub program: Program,
    pub mode: Mode,
    pub build: Build,
}

/// Why the environment holds no selection. Nothing was started.
#[derive(Debug, PartialEq, Eq)]
pub enum SelectionError {
    /// The variable is not set (or is not UTF-8 text).
    Missing { variable: &'static str },
    /// The variable names no program, mode or build.
    Unknown {
        variable: &'static str,
        text: String,
    },
}

impl fmt::Display for SelectionError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SelectionError::Missing { variable } => write!(formatter, "{variable} is not set"),
            SelectionError::Unknown { variable, text } => {
                write!(formatter, "{variable}={text:?} names nothing")
            }
        }
    }
}

impl std::error::Error for SelectionError {}

fn read_variable(variable: &'static str) -> Result<String, SelectionError> {
    std::env::var(variable).map_err(|_| SelectionError::Missing { variable })
}

impl Selection {
    pub fn standard(program: Program, mode: Mode) -> Selection {
        Selection {
            program,
            mode,
            build: Build::Standard,
        }
    }

    /// The environment of the worker process that serves this selection.
    pub fn environment(self) -> [(&'static str, &'static str); 3] {
        [
            (PROGRAM_VARIABLE, self.program.name()),
            (MODE_VARIABLE, self.mode.name()),
            (BUILD_VARIABLE, self.build.name()),
        ]
    }

    pub fn from_environment() -> Result<Selection, SelectionError> {
        Ok(Selection {
            program: Program::parse(&read_variable(PROGRAM_VARIABLE)?)?,
            mode: Mode::parse(&read_variable(MODE_VARIABLE)?)?,
            build: Build::parse(&read_variable(BUILD_VARIABLE)?)?,
        })
    }
}
