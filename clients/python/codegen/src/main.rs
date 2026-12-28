//! `perennial-codegen`: renders the Python catalog, defaults, wire codec, event,
//! producer-metric, and `_core.pyi` files from perennial-core.
//!
//! Usage:
//!
//! ```text
//! perennial-codegen write <package-dir>   write the files
//! perennial-codegen check <package-dir>   compare; exit 1 when a file is stale
//! ```

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

mod catalogs;
mod check_rules;
mod core_stub;
mod defaults;
mod events;
mod output;
mod producer_metrics;
mod python_text;
mod wire_common;
mod wire_context;
mod wire_ops;
mod wire_shape;
mod wire_test_runtime;

use std::ffi::OsString;
use std::io::Write;
use std::path::PathBuf;
use std::process::ExitCode;

use output::{check_all, render_all, write_all, CheckReport};

const EXIT_DONE: u8 = 0;
const EXIT_STALE: u8 = 1;
const EXIT_USAGE: u8 = 2;
const EXIT_FILE_ERROR: u8 = 3;

const USAGE: &str = "usage: perennial-codegen (write | check) <package-dir>";

#[derive(Debug, PartialEq, Eq)]
enum Command {
    Write { package_dir: PathBuf },
    Check { package_dir: PathBuf },
}

#[derive(Debug, PartialEq, Eq)]
enum UsageError {
    MissingCommand,
    UnknownCommand(String),
    MissingPackageDir,
    ExtraArguments,
}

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
    let files = render_all();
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
                    "generated files are stale; run `perennial-codegen write {}`\n\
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
    fn write_and_check_take_a_package_folder() {
        assert_eq!(
            parse_arguments(arguments(&["write", "perennial"])),
            Ok(Command::Write {
                package_dir: PathBuf::from("perennial")
            })
        );
        assert_eq!(
            parse_arguments(arguments(&["check", "clients/python/perennial"])),
            Ok(Command::Check {
                package_dir: PathBuf::from("clients/python/perennial")
            })
        );
    }

    #[test]
    fn a_wrong_command_line_is_a_usage_error() {
        assert_eq!(
            parse_arguments(arguments(&[])),
            Err(UsageError::MissingCommand)
        );
        assert_eq!(
            parse_arguments(arguments(&["write"])),
            Err(UsageError::MissingPackageDir)
        );
        assert_eq!(
            parse_arguments(arguments(&["render", "perennial"])),
            Err(UsageError::UnknownCommand("render".to_owned()))
        );
        assert_eq!(
            parse_arguments(arguments(&["write", "perennial", "more"])),
            Err(UsageError::ExtraArguments)
        );
    }
}
