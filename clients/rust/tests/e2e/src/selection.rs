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
