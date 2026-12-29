//! `perennial-typescript-codegen`: renders the TypeScript modules of the
//! `perennial` npm package that come from perennial-core.
//!
//! The modules go to `src/_catalog/` of the package folder, except
//! `src/engine/reason_codes.ts` (see [`reason_codes`]). Each one starts
//! with [`ts_text::GENERATED_HEADER`]. The output set is in
//! [`output::render_package`]: the core's modules and the package version,
//! which `write` and `check` read from the `package.json` of the package
//! folder.
//!
//! Usage:
//!
//! ```text
//! perennial-typescript-codegen write <package-dir>   write the files
//! perennial-typescript-codegen check <package-dir>   compare; exit 1 when a file is stale
//! ```
//!
//! `<package-dir>` is the folder of the npm package
//! (`clients/typescript/perennial`). CI runs `check` and fails on a stale file.

mod catalogs;
mod check_rules;
mod defaults;
mod events;
mod output;
mod package_version;
mod producer_metrics;
mod reason_codes;
mod ts_text;
mod wire_common;
mod wire_context;
mod wire_ops;
mod wire_shape;
mod wire_test_runtime;

use std::ffi::OsString;
use std::io::Write;
use std::path::PathBuf;
use std::process::ExitCode;

use output::{check_all, render_package, write_all, CheckReport};

/// The files are written, or they are current.
const EXIT_DONE: u8 = 0;
/// `check` found a stale file.
const EXIT_STALE: u8 = 1;
/// The arguments are not a command.
const EXIT_USAGE: u8 = 2;
/// A file operation failed.
const EXIT_FILE_ERROR: u8 = 3;
/// The `package.json` of the package folder gives no package version.
const EXIT_PACKAGE_VERSION: u8 = 4;

const USAGE: &str = "usage: perennial-typescript-codegen (write | check) <package-dir>";

/// One run of the tool.
#[derive(Debug, PartialEq, Eq)]
enum Command {
    Write { package_dir: PathBuf },
    Check { package_dir: PathBuf },
}

/// Why the arguments are not a command.
#[derive(Debug, PartialEq, Eq)]
enum UsageError {
    MissingCommand,
    UnknownCommand(String),
    MissingPackageDir,
    ExtraArguments,
}

/// The command of `arguments`, the program name left out. Pure.
fn parse_arguments(arguments: Vec<OsString>) -> Result<Command, UsageError> {
    let mut arguments = arguments.into_iter();
    let command = arguments.next().ok_or(UsageError::MissingCommand)?;
    let package_dir = PathBuf::from(arguments.next().ok_or(UsageError::MissingPackageDir)?);
    if arguments.next().is_some() {
        return Err(UsageError::ExtraArguments);
    }
    match command.to_str() {
        Some("write") => Ok(Command::Write { package_dir }),
        Some("check") => Ok(Command::Check { package_dir }),
        Some(other) => Err(UsageError::UnknownCommand(other.to_owned())),
        None => Err(UsageError::UnknownCommand(
            command.to_string_lossy().into_owned(),
        )),
    }
}

fn main() -> ExitCode {
    let command = match parse_arguments(std::env::args_os().skip(1).collect()) {
        Ok(command) => command,
        Err(error) => {
            report(&format!("{error:?}\n{USAGE}"));
            return ExitCode::from(EXIT_USAGE);
        }
    };
    let package_dir = match &command {
        Command::Write { package_dir } | Command::Check { package_dir } => package_dir,
    };
    let version = match package_version::read_package_version(package_dir) {
        Ok(version) => version,
        Err(error) => {
            report(&error.to_string());
            return ExitCode::from(EXIT_PACKAGE_VERSION);
        }
    };
    let files = render_package(&version);
    match command {
        Command::Write { package_dir } => match write_all(&package_dir, &files) {
            Ok(written) => {
                let removed: Vec<String> = written
                    .removed
                    .iter()
                    .map(|path| path.display().to_string())
                    .collect();
                report(&format!(
                    "wrote {} files under {}; removed: [{}]",
                    written.written,
                    package_dir.display(),
                    removed.join(", ")
                ));
                ExitCode::from(EXIT_DONE)
            }
            Err(error) => {
                report(&error.to_string());
                ExitCode::from(EXIT_FILE_ERROR)
            }
        },
        Command::Check { package_dir } => match check_all(&package_dir, &files) {
            Ok(CheckReport::Current) => ExitCode::from(EXIT_DONE),
            Ok(CheckReport::Stale {
                differing,
                missing,
                extra,
            }) => {
                report(&format!(
                    "generated files are stale; run \
                     `cargo run -p perennial-typescript-codegen -- write {}`\n\
                     differing: {differing:?}\nmissing: {missing:?}\nextra: {extra:?}",
                    package_dir.display()
                ));
                ExitCode::from(EXIT_STALE)
            }
            Err(error) => {
                report(&error.to_string());
                ExitCode::from(EXIT_FILE_ERROR)
            }
        },
    }
}

/// Write one message to stderr. A closed stderr is ignored: the exit code
/// carries the outcome.
fn report(message: &str) {
    let _write_failure_ignored = writeln!(std::io::stderr(), "{message}");
}

#[cfg(test)]
mod tests {
    use super::*;

    fn arguments(words: &[&str]) -> Vec<OsString> {
        words.iter().map(OsString::from).collect()
    }

    #[test]
    fn write_takes_a_package_folder() {
        assert_eq!(
            parse_arguments(arguments(&["write", "clients/typescript/perennial"])),
            Ok(Command::Write {
                package_dir: PathBuf::from("clients/typescript/perennial")
            })
        );
    }

    #[test]
    fn check_takes_a_package_folder() {
        assert_eq!(
            parse_arguments(arguments(&["check", "clients/typescript/perennial"])),
            Ok(Command::Check {
                package_dir: PathBuf::from("clients/typescript/perennial")
            })
        );
    }

    #[test]
    fn no_arguments_is_a_missing_command() {
        assert_eq!(
            parse_arguments(arguments(&[])),
            Err(UsageError::MissingCommand)
        );
    }

    #[test]
    fn a_command_without_a_folder_is_a_missing_folder() {
        assert_eq!(
            parse_arguments(arguments(&["write"])),
            Err(UsageError::MissingPackageDir)
        );
    }

    #[test]
    fn another_word_is_an_unknown_command() {
        assert_eq!(
            parse_arguments(arguments(&["render", "perennial"])),
            Err(UsageError::UnknownCommand("render".to_owned()))
        );
    }

    #[test]
    fn a_third_argument_is_refused() {
        assert_eq!(
            parse_arguments(arguments(&["write", "perennial", "more"])),
            Err(UsageError::ExtraArguments)
        );
    }
}
