//! The generator and the checker of the cluster contract
//! (`core/contract/`). The CI job `contract-check` runs `check`.
//!
//! ```text
//! perennial-contract-snapshot generate --output <contract.snapshot>
//! perennial-contract-snapshot check --snapshot <contract.snapshot>
//!     [--release-version <X.Y.Z> [--previous-snapshot <file>]]
//! ```
//!
//! Both commands read the database URL from `PERENNIAL_CONTRACT_DATABASE_URL`
//! (no default). The database must be empty: the schema is installed in it. The
//! exit code is 0 when the command succeeded and 1 for every failure; each
//! failure prints its subject and cause on standard error. Nothing skips a
//! check: a missing or unreadable file, an unreachable database, a failed
//! install and a malformed argument all fail.
//!
//! `--previous-snapshot` is the snapshot at the previous release tag. A patch
//! release needs it. A minor release may change the contract, so its file is not
//! read: it can have a form of an earlier version.

use std::path::{Path, PathBuf};
use std::process::ExitCode;

use perennial_contract_check::{
    check_contract, compute_snapshot, CheckScope, ComputeSnapshotError, ContractCheckInput,
    ContractViolations, ReleaseKind, ReleaseVersion, ReleaseVersionError, Snapshot, SnapshotError,
};

/// The variable that holds the URL of the empty database.
const DATABASE_URL_VARIABLE: &str = "PERENNIAL_CONTRACT_DATABASE_URL";

/// The release that `check` runs for.
#[derive(Debug)]
struct ReleaseArguments {
    version: String,
    previous_snapshot: Option<PathBuf>,
}

#[derive(Debug)]
enum Command {
    Generate { output: PathBuf },
    Check(CheckArguments),
}

/// The arguments of `check`.
#[derive(Debug)]
struct CheckArguments {
    snapshot: PathBuf,
    release: Option<ReleaseArguments>,
}

#[derive(Debug, thiserror::Error)]
enum ArgumentError {
    #[error("no command: expected `generate` or `check`")]
    NoCommand,
    #[error("unknown command {0:?}: expected `generate` or `check`")]
    UnknownCommand(String),
    #[error("unknown argument {0:?}")]
    UnknownArgument(String),
    #[error("argument {0} has no value")]
    MissingValue(String),
    #[error("argument {0} is given twice")]
    Repeated(String),
    #[error("argument {0} is required")]
    Required(&'static str),
    #[error("{0} needs --release-version")]
    NeedsRelease(&'static str),
    #[error("release {0} is a patch release, so --previous-snapshot is required")]
    PatchNeedsPrevious(ReleaseVersion),
}

#[derive(Debug, thiserror::Error)]
enum Failure {
    #[error("arguments: {0}")]
    Arguments(#[from] ArgumentError),
    #[error("environment variable {DATABASE_URL_VARIABLE} is not set to a text")]
    DatabaseUrlMissing,
    #[error("cannot read {path}: {cause}")]
    FileUnreadable {
        path: PathBuf,
        cause: std::io::Error,
    },
    #[error("cannot write {path}: {cause}")]
    FileUnwritable {
        path: PathBuf,
        cause: std::io::Error,
    },
    #[error("{path}: {cause}")]
    SnapshotInvalid { path: PathBuf, cause: SnapshotError },
    #[error("{0}")]
    ReleaseVersionInvalid(#[from] ReleaseVersionError),
    #[error("{0}")]
    Compute(#[from] ComputeSnapshotError),
    #[error("{0}")]
    Violations(#[from] ContractViolations),
}

/// Collects the `--name value` pairs of one command.
struct Arguments {
    values: Vec<(String, String)>,
}

/// The arguments: each one takes a value.
const VALUE_ARGUMENTS: [&str; 4] = [
    "--output",
    "--snapshot",
    "--release-version",
    "--previous-snapshot",
];

impl Arguments {
    fn parse(arguments: &[String]) -> Result<Self, ArgumentError> {
        let mut values: Vec<(String, String)> = Vec::new();
        let mut remaining = arguments.iter();
        while let Some(name) = remaining.next() {
            if values.iter().any(|(held, _)| held == name) {
                return Err(ArgumentError::Repeated(name.clone()));
            }
            if !VALUE_ARGUMENTS.contains(&name.as_str()) {
                return Err(ArgumentError::UnknownArgument(name.clone()));
            }
            let value = remaining
                .next()
                .ok_or_else(|| ArgumentError::MissingValue(name.clone()))?;
            values.push((name.clone(), value.clone()));
        }
        Ok(Self { values })
    }

    fn value(&self, name: &str) -> Option<PathBuf> {
        self.values
            .iter()
            .find(|(held, _)| held == name)
            .map(|(_, value)| PathBuf::from(value))
    }

    fn text(&self, name: &str) -> Option<String> {
        self.value(name)
            .map(|path| path.to_string_lossy().into_owned())
    }

    fn required(&self, name: &'static str) -> Result<PathBuf, ArgumentError> {
        self.value(name).ok_or(ArgumentError::Required(name))
    }
}

fn release_arguments(arguments: &Arguments) -> Result<Option<ReleaseArguments>, ArgumentError> {
    let previous_snapshot = arguments.value("--previous-snapshot");
    match (arguments.text("--release-version"), previous_snapshot) {
        (None, None) => Ok(None),
        (None, Some(_)) => Err(ArgumentError::NeedsRelease("--previous-snapshot")),
        (Some(version), previous_snapshot) => Ok(Some(ReleaseArguments {
            version,
            previous_snapshot,
        })),
    }
}

fn parse_command(arguments: &[String]) -> Result<Command, ArgumentError> {
    let (name, rest) = arguments.split_first().ok_or(ArgumentError::NoCommand)?;
    let parsed = Arguments::parse(rest)?;
    match name.as_str() {
        "generate" => Ok(Command::Generate {
            output: parsed.required("--output")?,
        }),
        "check" => Ok(Command::Check(CheckArguments {
            snapshot: parsed.required("--snapshot")?,
            release: release_arguments(&parsed)?,
        })),
        other => Err(ArgumentError::UnknownCommand(other.to_owned())),
    }
}

fn read_text(path: &Path) -> Result<String, Failure> {
    std::fs::read_to_string(path).map_err(|cause| Failure::FileUnreadable {
        path: path.to_owned(),
        cause,
    })
}

fn read_snapshot(path: &Path) -> Result<Snapshot, Failure> {
    Snapshot::parse(&read_text(path)?).map_err(|cause| Failure::SnapshotInvalid {
        path: path.to_owned(),
        cause,
    })
}

fn read_scope(release: &Option<ReleaseArguments>) -> Result<CheckScope, Failure> {
    let Some(release) = release else {
        return Ok(CheckScope::Branch);
    };
    let version = ReleaseVersion::parse(&release.version)?;
    match (version.kind(), &release.previous_snapshot) {
        (ReleaseKind::Minor, _) => Ok(CheckScope::MinorRelease),
        (ReleaseKind::Patch, None) => Err(ArgumentError::PatchNeedsPrevious(version).into()),
        (ReleaseKind::Patch, Some(path)) => Ok(CheckScope::PatchRelease {
            version,
            previous: read_snapshot(path)?,
        }),
    }
}

fn database_url() -> Result<String, Failure> {
    std::env::var(DATABASE_URL_VARIABLE).map_err(|_| Failure::DatabaseUrlMissing)
}

async fn run_generate(output: &Path) -> Result<(), Failure> {
    let snapshot = compute_snapshot(&database_url()?).await?;
    std::fs::write(output, snapshot.render()).map_err(|cause| Failure::FileUnwritable {
        path: output.to_owned(),
        cause,
    })
}

async fn run_check(arguments: &CheckArguments) -> Result<(), Failure> {
    let CheckArguments { snapshot, release } = arguments;
    // Every file is read before the database is touched, so a missing file
    // fails the job at once and by its own name.
    let committed = read_snapshot(snapshot)?;
    let scope = read_scope(release)?;
    let computed = compute_snapshot(&database_url()?).await?;
    check_contract(&ContractCheckInput {
        computed,
        committed,
        scope,
    })?;
    Ok(())
}

async fn run(arguments: &[String]) -> Result<(), Failure> {
    let command = parse_command(arguments)?;
    match &command {
        Command::Generate { output } => run_generate(output).await,
        Command::Check(arguments) => run_check(arguments).await,
    }
}

fn main() -> ExitCode {
    let arguments: Vec<String> = std::env::args().skip(1).collect();
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(cause) => {
            eprintln!("contract: cannot start the async runtime: {cause}");
            return ExitCode::FAILURE;
        }
    };
    match runtime.block_on(run(&arguments)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(failure) => {
            eprintln!("contract: {failure}");
            ExitCode::FAILURE
        }
    }
}
