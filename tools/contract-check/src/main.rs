//! The generator and the checker of the cluster contract
//! (`core/contract/`). The CI job `contract-check` runs `check`.
//!
//! ```text
//! horsies-contract-snapshot generate --output <contract.snapshot>
//! horsies-contract-snapshot check
//!     --snapshot <contract.snapshot> --release-line <release_line>
//!     (--base-snapshot <file> --base-release-line <file> | --base-not-committed)
//!     [--release-version <X.Y.Z>
//!      (--previous-release-line <file> | --previous-release-before-check)]
//! ```
//!
//! Both commands read the database URL from `HORSIES_CONTRACT_DATABASE_URL`
//! (no default). The database must be empty: the chain is applied to it. The
//! exit code is 0 when the command succeeded and 1 for every failure; each
//! failure prints its subject and cause on standard error. Nothing skips a
//! check: a missing or unreadable file, an unreachable database, a failed
//! migration and a malformed argument all fail.

use std::path::{Path, PathBuf};
use std::process::ExitCode;

use horsies_contract_check::{
    check_contract, compute_snapshot, CheckScope, ComputeSnapshotError, ContractCheckInput,
    ContractViolations, MergeBase, PreviousReleaseLine, ReleaseLine, ReleaseLineError,
    ReleaseUnderCheck, ReleaseVersion, ReleaseVersionError, Snapshot, SnapshotError,
};

/// The variable that holds the URL of the empty database.
const DATABASE_URL_VARIABLE: &str = "HORSIES_CONTRACT_DATABASE_URL";

/// Where the base files come from.
#[derive(Debug)]
enum BaseSource {
    Files {
        snapshot: PathBuf,
        release_line: PathBuf,
    },
    NotCommitted,
}

/// Where the line of the previous release tag comes from.
#[derive(Debug)]
enum PreviousSource {
    File(PathBuf),
    BeforeCheck,
}

/// The release that `check` runs for.
#[derive(Debug)]
struct ReleaseArguments {
    version: String,
    previous: PreviousSource,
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
    release_line: PathBuf,
    base: BaseSource,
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
    #[error("give exactly one of {0}")]
    ExactlyOne(&'static str),
    #[error("{0} needs a release")]
    NeedsRelease(&'static str),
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
    ReleaseLineInvalid {
        path: PathBuf,
        cause: ReleaseLineError,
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

/// Collects the `--name value` pairs and the bare flags of one command.
struct Arguments {
    values: Vec<(String, String)>,
    flags: Vec<String>,
}

/// The arguments that take a value, and the flags that do not.
const VALUE_ARGUMENTS: [&str; 7] = [
    "--output",
    "--snapshot",
    "--release-line",
    "--base-snapshot",
    "--base-release-line",
    "--release-version",
    "--previous-release-line",
];
const FLAG_ARGUMENTS: [&str; 2] = ["--base-not-committed", "--previous-release-before-check"];

impl Arguments {
    fn parse(arguments: &[String]) -> Result<Self, ArgumentError> {
        let mut values: Vec<(String, String)> = Vec::new();
        let mut flags: Vec<String> = Vec::new();
        let mut remaining = arguments.iter();
        while let Some(name) = remaining.next() {
            let repeated = values.iter().any(|(held, _)| held == name) || flags.contains(name);
            if repeated {
                return Err(ArgumentError::Repeated(name.clone()));
            }
            match (
                VALUE_ARGUMENTS.contains(&name.as_str()),
                FLAG_ARGUMENTS.contains(&name.as_str()),
            ) {
                (true, _) => {
                    let value = remaining
                        .next()
                        .ok_or_else(|| ArgumentError::MissingValue(name.clone()))?;
                    values.push((name.clone(), value.clone()));
                }
                (false, true) => flags.push(name.clone()),
                (false, false) => return Err(ArgumentError::UnknownArgument(name.clone())),
            }
        }
        Ok(Self { values, flags })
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

    fn flag(&self, name: &str) -> bool {
        self.flags.iter().any(|held| held == name)
    }

    fn required(&self, name: &'static str) -> Result<PathBuf, ArgumentError> {
        self.value(name).ok_or(ArgumentError::Required(name))
    }
}

fn base_source(arguments: &Arguments) -> Result<BaseSource, ArgumentError> {
    const CHOICES: &str = "(--base-snapshot with --base-release-line) or --base-not-committed";
    let files = (
        arguments.value("--base-snapshot"),
        arguments.value("--base-release-line"),
    );
    match (files, arguments.flag("--base-not-committed")) {
        ((Some(snapshot), Some(release_line)), false) => Ok(BaseSource::Files {
            snapshot,
            release_line,
        }),
        ((None, None), true) => Ok(BaseSource::NotCommitted),
        _ => Err(ArgumentError::ExactlyOne(CHOICES)),
    }
}

fn release_arguments(arguments: &Arguments) -> Result<Option<ReleaseArguments>, ArgumentError> {
    const CHOICES: &str = "--previous-release-line or --previous-release-before-check";
    let previous = (
        arguments.value("--previous-release-line"),
        arguments.flag("--previous-release-before-check"),
    );
    match (arguments.text("--release-version"), previous) {
        (None, (None, false)) => Ok(None),
        (None, (Some(_), _)) => Err(ArgumentError::NeedsRelease("--previous-release-line")),
        (None, (None, true)) => Err(ArgumentError::NeedsRelease(
            "--previous-release-before-check",
        )),
        (Some(version), (Some(path), false)) => Ok(Some(ReleaseArguments {
            version,
            previous: PreviousSource::File(path),
        })),
        (Some(version), (None, true)) => Ok(Some(ReleaseArguments {
            version,
            previous: PreviousSource::BeforeCheck,
        })),
        (Some(_), _) => Err(ArgumentError::ExactlyOne(CHOICES)),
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
            release_line: parsed.required("--release-line")?,
            base: base_source(&parsed)?,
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

fn read_release_line(path: &Path) -> Result<ReleaseLine, Failure> {
    ReleaseLine::parse(&read_text(path)?).map_err(|cause| Failure::ReleaseLineInvalid {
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

fn read_base_snapshot(path: &Path) -> Result<Snapshot, Failure> {
    Snapshot::parse_base(&read_text(path)?).map_err(|cause| Failure::SnapshotInvalid {
        path: path.to_owned(),
        cause,
    })
}

fn read_base(source: &BaseSource) -> Result<MergeBase, Failure> {
    match source {
        BaseSource::NotCommitted => Ok(MergeBase::NotCommittedYet),
        BaseSource::Files {
            snapshot,
            release_line,
        } => Ok(MergeBase::Committed {
            snapshot: read_base_snapshot(snapshot)?,
            line: read_release_line(release_line)?,
        }),
    }
}

fn read_scope(release: &Option<ReleaseArguments>) -> Result<CheckScope, Failure> {
    let Some(release) = release else {
        return Ok(CheckScope::Branch);
    };
    let previous = match &release.previous {
        PreviousSource::BeforeCheck => PreviousReleaseLine::BeforeContractCheck,
        PreviousSource::File(path) => PreviousReleaseLine::Recorded(read_release_line(path)?),
    };
    Ok(CheckScope::Release(ReleaseUnderCheck {
        version: ReleaseVersion::parse(&release.version)?,
        previous,
    }))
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
    let CheckArguments {
        snapshot,
        release_line,
        base,
        release,
    } = arguments;
    // Every file is read before the database is touched, so a missing file
    // fails the job at once and by its own name.
    let committed = read_snapshot(snapshot)?;
    let line = read_release_line(release_line)?;
    let base = read_base(base)?;
    let scope = read_scope(release)?;
    let computed = compute_snapshot(&database_url()?).await?;
    check_contract(&ContractCheckInput {
        computed,
        committed,
        line,
        base,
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
