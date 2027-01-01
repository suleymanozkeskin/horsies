//! The command line of a Rust app: `worker` and `check [--live]`, with the output and the exit codes of the Python
//! command `perennial`.
//!
//! A Rust program is its own binary. Its `main` gives the definitions and the config to [`create_and_run`]:
//!
//! ```no_run
//! use perennial::{Config, Database, Definitions};
//!
//! fn definitions() -> Definitions {
//!     Definitions::new()
//! }
//!
//! fn config() -> Config {
//!     Config::new(Database::new("postgresql://127.0.0.1/app"))
//! }
//!
//! fn main() -> std::process::ExitCode {
//!     perennial::cli::create_and_run(definitions(), config())
//! }
//! ```
//!
//! A program that needs the client before the command, for example to register a notice handler, creates the blocking
//! client itself and hands it to [`run`]. Its `main` then decides what a refused `Client::create` prints and its exit.
//!
//! A worker starts each child process as the same binary with child arguments (`--perennial-child <fd> <pid>`).
//! `Client::create` records that the process is a child, and `run` hands such a client to the child host before it
//! reads the command line: the child host ends the process. In any other process `run` reads the process arguments.

use std::io::Write;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::process::ExitCode;

use perennial_core::check::{
    CheckExitCode, CheckPassed as CoreCheckPassed, CheckProblem as CoreCheckProblem, CheckReport,
    CheckStream, LostWorkerLine, NotRunCause, render_live_check_found_problems,
    render_live_check_not_run, render_live_check_passed, render_static_check_passed,
    render_static_check_refused,
};

use crate::blocking::Client;
use crate::mirror::deploy_code_to_core;
use crate::{
    CheckPassed, Config, ConfigProblem, Definitions, InvalidConfig, LiveCheckAnswer, Timestamp,
    WorkerExitCode, WorkerStopCause, WorkerStopped,
    sets::{OpsReadReason, ServeReason},
};

/// What a command line asks for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Command {
    /// Run the worker until a stop.
    Worker,
    /// Check the definitions, and with `Live` the database too.
    Check(CheckScope),
    /// Print the usage and end.
    Help,
    /// Print the version and end.
    Version,
}

/// How far a `check` goes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CheckScope {
    /// The definitions only: no database connection.
    Definitions,
    /// The definitions, then the live database.
    DefinitionsAndDatabase,
}

/// Why a command line is refused. No command ran.
#[derive(Debug, Clone, PartialEq, Eq)]
enum UsageRefused {
    /// The command line holds no command.
    NoCommand,
    /// The first argument is no command.
    UnknownCommand { given: String },
    /// A flag that the command does not have.
    UnknownFlag {
        command: &'static str,
        given: String,
    },
    /// A word after the command, which takes none.
    ExtraArgument {
        command: &'static str,
        given: String,
    },
}

impl UsageRefused {
    /// The reason as the command prints it after `error: `. Pure.
    fn text(&self) -> String {
        match self {
            UsageRefused::NoCommand => "a command is required: worker or check".to_owned(),
            UsageRefused::UnknownCommand { given } => {
                format!("unknown command {given:?}: the commands are worker and check")
            }
            UsageRefused::UnknownFlag { command, given } => {
                format!("{command} has no option {given:?}")
            }
            UsageRefused::ExtraArgument { command, given } => {
                format!("{command} takes no argument {given:?}")
            }
        }
    }
}

/// The command of the arguments after the program name. Pure.
///
/// Errors: [`UsageRefused`] for no command, an unknown command, an unknown flag and an extra word.
fn parse_command(arguments: &[String]) -> Result<Command, UsageRefused> {
    let Some((first, rest)) = arguments.split_first() else {
        return Err(UsageRefused::NoCommand);
    };
    match (first.as_str(), rest) {
        ("-h" | "--help", []) => Ok(Command::Help),
        ("-h" | "--help", [given, ..]) => Err(extra_or_flag("--help", given)),
        ("--version", []) => Ok(Command::Version),
        ("--version", [given, ..]) => Err(extra_or_flag("--version", given)),
        ("worker", []) => Ok(Command::Worker),
        ("worker", [flag]) if flag == "-h" || flag == "--help" => Ok(Command::Help),
        ("worker", [given, ..]) => Err(extra_or_flag("worker", given)),
        ("check", []) => Ok(Command::Check(CheckScope::Definitions)),
        ("check", [flag]) if flag == "-h" || flag == "--help" => Ok(Command::Help),
        ("check", [flag]) if flag == "--live" => {
            Ok(Command::Check(CheckScope::DefinitionsAndDatabase))
        }
        ("check", [first_flag, second_flag])
            if (first_flag == "--live" && (second_flag == "-h" || second_flag == "--help"))
                || (second_flag == "--live" && (first_flag == "-h" || first_flag == "--help")) =>
        {
            Ok(Command::Help)
        }
        ("check", [given, ..]) => Err(extra_or_flag("check", given)),
        (other, _) => Err(UsageRefused::UnknownCommand {
            given: other.to_owned(),
        }),
    }
}

/// The refusal of the word `given` after the command `command`: a flag when it starts with `-`, else an extra word.
/// Pure.
fn extra_or_flag(command: &'static str, given: &str) -> UsageRefused {
    match given.starts_with('-') {
        true => UsageRefused::UnknownFlag {
            command,
            given: given.to_owned(),
        },
        false => UsageRefused::ExtraArgument {
            command,
            given: given.to_owned(),
        },
    }
}

/// The calls of the app that the commands make. [`Client`] is the one real form; a test gives a fake.
trait CliApp {
    /// The static check of the app: its definitions, and the findings of its config after theirs. No database.
    fn check_definitions(&self) -> Result<CheckPassed, InvalidConfig>;
    /// What `check` prints about a lost worker of the app.
    fn lost_worker_line(&self) -> LostWorkerLine;
    /// The live check against the database.
    fn check_live(&self) -> Result<LiveCheckAnswer, OpsReadReason>;
    /// What `check --live` prints about the oldest open transaction of the server.
    fn oldest_transaction_line(&self) -> String;
    /// Runs the worker until a stop.
    fn serve(&self) -> Result<WorkerStopped, ServeReason>;
}

impl CliApp for Client {
    fn check_definitions(&self) -> Result<CheckPassed, InvalidConfig> {
        let mut passed = crate::checks::check_definitions_only(
            &self.inner.shared.registry,
            crate::compile::PanicStrategy::of_this_build(),
        )?;
        let of_the_config = self.inner.shared.link.core().config_findings();
        passed
            .findings
            .extend(of_the_config.iter().map(crate::checks::config_problem_of));
        Ok(passed)
    }

    fn lost_worker_line(&self) -> LostWorkerLine {
        self.inner.shared.link.core().lost_worker_line()
    }

    fn check_live(&self) -> Result<LiveCheckAnswer, OpsReadReason> {
        let _installed = crate::calls::install_check_logs(&self.inner);
        self.ops().check_live()
    }

    fn oldest_transaction_line(&self) -> String {
        let _installed = crate::calls::install_check_logs(&self.inner);
        let link = &self.inner.shared.link;
        crate::blocking_forms::BlockingRuntime::shared().run(
            "check --live",
            link.core().oldest_transaction_line(link.form()),
        )
    }

    fn serve(&self) -> Result<WorkerStopped, ServeReason> {
        Client::serve(self)
    }
}

/// The two output streams of a command.
struct Streams<'a> {
    stdout: &'a mut dyn Write,
    stderr: &'a mut dyn Write,
}

impl Streams<'_> {
    /// Writes `text` to standard output. A stream that cannot be written (a closed pipe) loses the text: the exit
    /// code still says how the command ended.
    fn say(&mut self, text: &str) {
        let _ = self.stdout.write_all(text.as_bytes());
    }

    /// Writes `text` to standard error, as [`Streams::say`] does.
    fn complain(&mut self, text: &str) {
        let _ = self.stderr.write_all(text.as_bytes());
    }

    /// Writes a rendered core check report line by line to its stream and returns its exit code.
    fn report(&mut self, report: &CheckReport) -> CheckExitCode {
        for line in &report.lines {
            let text = format!("{}\n", line.text);
            match line.stream {
                CheckStream::Stdout => self.say(&text),
                CheckStream::Stderr => self.complain(&text),
            }
        }
        report.exit_code
    }
}

fn core_problems_of(problems: &[ConfigProblem]) -> Vec<CoreCheckProblem> {
    problems
        .iter()
        .map(crate::checks::core_problem_of)
        .collect()
}

/// Prints the answer of the static check through the core's check renderer.
fn report_static(
    answer: &Result<CheckPassed, InvalidConfig>,
    lost_worker_line: LostWorkerLine,
    streams: &mut Streams<'_>,
) -> CheckExitCode {
    match answer {
        Err(invalid) => report_refused(invalid, streams),
        Ok(passed) => {
            let core_findings = core_problems_of(&passed.findings);
            let mut report = render_static_check_passed(&CoreCheckPassed {
                definitions: passed.definitions,
                builders_run: passed.builders_run,
                findings: core_findings,
                defaults: Vec::new(),
            });
            for definition in &passed.defaults {
                for used in &definition.used {
                    report.lines.push(perennial_core::check::CheckReportLine {
                        stream: CheckStream::Stdout,
                        text: perennial_core::check::format_default_line(
                            &definition.subject.text,
                            used.option.text(),
                            &used.value,
                        ),
                    });
                }
            }
            report.push_lost_worker_line(lost_worker_line);
            streams.report(&report)
        }
    }
}

/// Prints the answer of the live check (carrying any static findings) through the core's check renderer.
fn report_live(
    static_findings: &[ConfigProblem],
    answer: &Result<LiveCheckAnswer, OpsReadReason>,
    oldest_transaction_line: impl FnOnce() -> String,
    streams: &mut Streams<'_>,
) -> CheckExitCode {
    let static_core = core_problems_of(static_findings);
    let report = match answer {
        Ok(LiveCheckAnswer::LiveCheckPassed { installation, .. }) => {
            render_live_check_passed(installation, &oldest_transaction_line(), &static_core)
        }
        Ok(LiveCheckAnswer::LiveCheckReport {
            problems,
            findings,
            installation,
            ..
        }) => {
            let mut found = core_problems_of(problems);
            found.extend(core_problems_of(findings));
            render_live_check_found_problems(
                installation,
                &oldest_transaction_line(),
                &static_core,
                &found,
            )
        }
        Err(OpsReadReason::TransientError(reason)) => render_live_check_not_run(
            &static_core,
            NotRunCause::TransientFault,
            reason.code.text(),
            &reason.detail,
        ),
        Err(OpsReadReason::DeployError(reason)) => render_live_check_not_run(
            &static_core,
            NotRunCause::DeployRefusal(
                deploy_code_to_core(crate::DeployCode::from(reason.code)).cause_passes(),
            ),
            reason.code.text(),
            &reason.detail,
        ),
    };
    streams.report(&report)
}

/// The text of a stop cause as the worker line prints it. Pure.
const fn stop_cause_text(cause: WorkerStopCause) -> &'static str {
    match cause {
        WorkerStopCause::StopSignal => "STOP_SIGNAL",
        WorkerStopCause::DrainRequest => "DRAIN_REQUEST",
    }
}

/// The time as an ISO 8601 text with a UTC offset: fractional seconds in microseconds only when there are some. Pure.
fn iso_text(time: Timestamp) -> String {
    let digits = match time.timestamp_subsec_micros() {
        0 => chrono::SecondsFormat::Secs,
        _ => chrono::SecondsFormat::Micros,
    };
    time.to_rfc3339_opts(digits, false)
}

/// Prints the end of the worker and gives its exit code (`WorkerExitCode`).
fn report_serve(
    answer: &Result<WorkerStopped, ServeReason>,
    streams: &mut Streams<'_>,
) -> WorkerExitCode {
    match answer {
        Ok(stopped) => streams.say(&format!(
            "worker stopped ({}) at {}\n",
            stop_cause_text(stopped.cause),
            iso_text(stopped.stopped_at)
        )),
        Err(ServeReason::TransientError(reason)) => streams.complain(&format!(
            "worker transient error ({}): {}\n",
            reason.code.text(),
            reason.detail
        )),
        Err(ServeReason::DeployError(reason)) => streams.complain(&format!(
            "worker refused ({}): {}\n",
            reason.code.text(),
            reason.detail
        )),
        Err(ServeReason::InvalidCall(reason)) => streams.complain(&format!(
            "worker refused ({}): {}\n",
            reason.code.text(),
            reason.detail
        )),
    }
    match answer {
        Ok(_stopped) => WorkerExitCode::Stopped,
        Err(reason) => WorkerExitCode::of_serve_reason(reason),
    }
}

/// The `worker` command. A panic that goes through `serve` is a defect that ended the worker (repeated defects of a child
/// process slot, a service loop that died): the line `WORKER_DEFECT: <cause>` on standard error and `WorkerDefect` (70),
/// as in Python and TypeScript. A build whose panics abort ends the process with the signal instead.
fn run_worker(app: &dyn CliApp, streams: &mut Streams<'_>) -> WorkerExitCode {
    match catch_unwind(AssertUnwindSafe(|| app.serve())) {
        Ok(answer) => report_serve(&answer, streams),
        Err(payload) => {
            let cause = crate::panics::payload_text(payload.as_ref());
            streams.complain(&format!("WORKER_DEFECT: {cause}\n"));
            WorkerExitCode::WorkerDefect
        }
    }
}

/// The `check` command. A panic that goes through the check ends it as crashed: its exit code is no code of a check that
/// came to its end. A build whose panics abort ends the process with the signal instead.
fn run_check(app: &dyn CliApp, scope: CheckScope, streams: &mut Streams<'_>) -> CheckExitCode {
    match catch_unwind(AssertUnwindSafe(|| check_to_its_end(app, scope, streams))) {
        Ok(code) => code,
        Err(payload) => {
            let cause = crate::panics::payload_text(payload.as_ref());
            streams.complain(&format!("CHECK_CRASHED: {cause}\n"));
            CheckExitCode::CheckCrashed
        }
    }
}

/// The static check, and with the database scope the live check when the static check found no problem. The static answer
/// of a live check is not printed when it passed.
fn check_to_its_end(
    app: &dyn CliApp,
    scope: CheckScope,
    streams: &mut Streams<'_>,
) -> CheckExitCode {
    let static_answer = app.check_definitions();
    match (scope, &static_answer) {
        (CheckScope::Definitions, _) | (CheckScope::DefinitionsAndDatabase, Err(_)) => {
            report_static(&static_answer, app.lost_worker_line(), streams)
        }
        (CheckScope::DefinitionsAndDatabase, Ok(passed)) => report_live(
            &passed.findings,
            &app.check_live(),
            || app.oldest_transaction_line(),
            streams,
        ),
    }
}

fn usage_text(program: &str) -> String {
    format!(
        "usage: {program} [-h] [--version] {{worker | check [--live]}}\n\
         \n\
         commands:\n\
         \x20 worker          run the worker of the app until a stop\n\
         \x20 check [--live]  check the definitions of the app; with --live, also the database\n"
    )
}

/// What a command line runs on.
enum AppOfCommand<'a> {
    Created(&'a dyn CliApp),
    /// `Client::create` refused the definitions or the config.
    Refused(&'a InvalidConfig),
}

/// The problems of a refused app, as the static check prints them.
fn report_refused(invalid: &InvalidConfig, streams: &mut Streams<'_>) -> CheckExitCode {
    streams.report(&render_static_check_refused(&core_problems_of(
        &invalid.problems,
    )))
}

/// Runs one command line on `app` and gives the exit status of the process.
fn execute(
    app: &AppOfCommand<'_>,
    program: &str,
    arguments: &[String],
    streams: &mut Streams<'_>,
) -> u8 {
    match parse_command(arguments) {
        Err(refused) => {
            streams.complain(&usage_text(program));
            streams.complain(&format!("{program}: error: {}\n", refused.text()));
            CheckExitCode::UsageInvalid.number()
        }
        Ok(Command::Help) => {
            streams.say(&usage_text(program));
            CheckExitCode::Passed.number()
        }
        Ok(Command::Version) => {
            streams.say(&format!("perennial {}\n", env!("CARGO_PKG_VERSION")));
            CheckExitCode::Passed.number()
        }
        Ok(Command::Check(scope)) => match app {
            AppOfCommand::Created(app) => run_check(*app, scope, streams).number(),
            AppOfCommand::Refused(invalid) => report_refused(invalid, streams).number(),
        },
        Ok(Command::Worker) => match app {
            AppOfCommand::Created(app) => run_worker(*app, streams).number(),
            AppOfCommand::Refused(invalid) => {
                let _check_exit = report_refused(invalid, streams);
                WorkerExitCode::ConfigInvalid.number()
            }
        },
    }
}

/// Runs the command that the process arguments name on `client`, and gives the exit status of the process.
///
/// - `worker`: serves until a stop signal or a drain request. Exit 0 when the worker stopped; 2 when the worker config
///   is missing; 3 for a deployment problem, which includes a stored schema that serves only newer builds, at start or
///   while the worker runs; 9 for a deployment problem whose cause can pass with no change of the deployment; 4 for a
///   transient cause (`WorkerExitCode::of_serve_reason`). A liveness self-stop ends the process with 5 from inside the worker. `Client::create` refuses an invalid config before
///   `run` starts; [`create_and_run`] reports it.
/// - `check`: checks the definitions with no database. Exit 0 for no finding, 7 for findings only, 8 for a problem.
///   It prints `check passed: <definitions> definitions, <builders> builders` and each default that a definition uses
///   (`[DEFAULT] <option> (<subject>): <value>`) and the times of a lost worker (`[WORKER]`, when the config has a
///   worker) on standard output, and each problem and finding on standard error.
/// - `check --live`: the same static check; when it passes, the live check against the database. Exit 0, 7 or 8 as
///   above, 4 when a transient fault stopped the live check, 3 or 9 when the deployment refused it. The warnings of the core
///   go to standard error, unless the process has a `tracing` subscriber of its own.
/// - A panic that goes through a check ends it with 70 and the line `CHECK_CRASHED: <cause>` on standard error.
/// - A panic that goes through `serve` (a defect, for example repeated defects of a child process slot) ends the worker
///   with 70 and the line `WORKER_DEFECT: <cause>` on standard error.
/// - Any other command line: the usage on standard error and exit 64. `--help` prints the usage and exits 0.
///
/// In a child process of a worker, `run` reads no command line: it serves the child, and the child host ends the
/// process with its own exit status.
///
/// The client is closed before `run` returns. Call it from a plain `fn main`, not from an async runtime: the blocking
/// client does not run on a runtime thread.
pub fn run(client: Client) -> ExitCode {
    crate::calls::serve_pending_child(&client.inner);
    let status = execute_process_arguments(&AppOfCommand::Created(&client));
    let _logged_when_unfinished = client.close();
    status
}

/// Creates the blocking client of `definitions` and `config`, and runs the command that the process arguments name on
/// it, as [`run`] does.
///
/// A refused `Client::create` is an answer of the command: `check` prints each problem on standard error and exits 8,
/// and `worker` prints them and exits 1. `--help`, `--version` and a wrong command line answer as they always do. A
/// child process of a worker whose client is refused prints the problems and exits 1, and its worker names them.
///
/// Call it from a plain `fn main`, not from an async runtime.
pub fn create_and_run(definitions: Definitions, config: Config) -> ExitCode {
    match Client::create(definitions, config) {
        Ok(client) => run(client),
        Err(invalid) => match perennial_core::host::child_mode(std::env::args_os()) {
            perennial_core::host::ChildMode::Worker => {
                execute_process_arguments(&AppOfCommand::Refused(&invalid))
            }
            perennial_core::host::ChildMode::Child(_) => {
                eprintln!("the program of the child: {invalid}");
                ExitCode::from(WorkerExitCode::ConfigInvalid.number())
            }
            perennial_core::host::ChildMode::BadArguments(refused) => {
                eprintln!("the program of the child: {invalid}");
                crate::child::end_with_refused_arguments(&refused)
            }
        },
    }
}

/// Runs the command that the process arguments name on `app`, with the standard output and the standard error.
fn execute_process_arguments(app: &AppOfCommand<'_>) -> ExitCode {
    // An argument that is not UTF-8 is no word of a command: it is read with replacement characters and refused.
    let mut arguments: Vec<String> = std::env::args_os()
        .map(|argument| argument.to_string_lossy().into_owned())
        .collect();
    let program = match arguments.is_empty() {
        true => "perennial".to_owned(),
        false => arguments.remove(0),
    };
    let mut stdout = std::io::stdout();
    let mut stderr = std::io::stderr();
    let status = execute(
        app,
        &program,
        &arguments,
        &mut Streams {
            stdout: &mut stdout,
            stderr: &mut stderr,
        },
    );
    let _ = stdout.flush();
    let _ = stderr.flush();
    ExitCode::from(status)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        CheckProblemCode, CheckSeverity, CheckSubject, DefaultedOption, DefinitionDefaults,
        DeployError, InvalidCall, ReasonSubject, TransientError, UsedDefault,
        sets::{OpsReadDeploy, OpsReadTransient, ServeDeploy, ServeInvalid, ServeTransient},
    };

    fn words(text: &str) -> Vec<String> {
        text.split_whitespace().map(str::to_owned).collect()
    }

    fn problem(severity: CheckSeverity, code: CheckProblemCode) -> ConfigProblem {
        ConfigProblem {
            code,
            severity,
            subject: CheckSubject {
                text: "task charge".to_owned(),
            },
            detail: "the detail".to_owned(),
            location: crate::ProblemLocation::NoSource(crate::NoSourceCause::NotCaptured),
        }
    }

    fn passed(findings: Vec<ConfigProblem>) -> CheckPassed {
        CheckPassed {
            definitions: 3,
            builders_run: 1,
            findings,
            defaults: vec![DefinitionDefaults {
                subject: CheckSubject {
                    text: "task charge".to_owned(),
                },
                used: vec![UsedDefault {
                    option: DefaultedOption::Queue,
                    value: "default (priority 50)".to_owned(),
                }],
            }],
        }
    }

    /// An app whose answers are given, and that records the calls made on it.
    struct FakeApp {
        definitions: Result<CheckPassed, InvalidConfig>,
        live: Result<LiveCheckAnswer, OpsReadReason>,
        served: Result<WorkerStopped, ServeReason>,
        calls: std::cell::RefCell<Vec<&'static str>>,
    }

    impl CliApp for FakeApp {
        fn check_definitions(&self) -> Result<CheckPassed, InvalidConfig> {
            self.calls.borrow_mut().push("check_definitions");
            self.definitions.clone()
        }
        fn lost_worker_line(&self) -> LostWorkerLine {
            LostWorkerLine::Line("[WORKER] the line of the core".to_owned())
        }
        fn check_live(&self) -> Result<LiveCheckAnswer, OpsReadReason> {
            self.calls.borrow_mut().push("check_live");
            self.live.clone()
        }
        fn oldest_transaction_line(&self) -> String {
            "[TRANSACTION] the line of the core".to_owned()
        }
        fn serve(&self) -> Result<WorkerStopped, ServeReason> {
            self.calls.borrow_mut().push("serve");
            self.served.clone()
        }
    }

    fn stopped() -> Result<WorkerStopped, ServeReason> {
        Ok(WorkerStopped {
            cause: WorkerStopCause::StopSignal,
            stopped_at: "2026-12-18T13:27:15.785842Z".parse().expect("a time"),
        })
    }

    fn app(definitions: Result<CheckPassed, InvalidConfig>) -> FakeApp {
        FakeApp {
            definitions,
            live: Ok(LiveCheckAnswer::LiveCheckPassed {
                installation: "inst-1".to_owned(),
                short_samples: Vec::new(),
            }),
            served: stopped(),
            calls: std::cell::RefCell::new(Vec::new()),
        }
    }

    fn invalid(problems: Vec<ConfigProblem>) -> InvalidConfig {
        InvalidConfig {
            problems,
            subject: ReasonSubject {
                call: crate::CallName::Check,
                target: None,
            },
            detail: "invalid".to_owned(),
        }
    }

    /// The exit status, standard output and standard error of `line` on `app`.
    fn ran(app: &FakeApp, line: &str) -> (u8, String, String) {
        let mut stdout: Vec<u8> = Vec::new();
        let mut stderr: Vec<u8> = Vec::new();
        let status = execute(
            &AppOfCommand::Created(app),
            "prog",
            &words(line),
            &mut Streams {
                stdout: &mut stdout,
                stderr: &mut stderr,
            },
        );
        (
            status,
            String::from_utf8(stdout).expect("UTF-8 output"),
            String::from_utf8(stderr).expect("UTF-8 output"),
        )
    }

    #[test]
    fn the_command_line_names_one_command() {
        assert_eq!(parse_command(&words("worker")), Ok(Command::Worker));
        assert_eq!(
            parse_command(&words("check")),
            Ok(Command::Check(CheckScope::Definitions))
        );
        assert_eq!(
            parse_command(&words("check --live")),
            Ok(Command::Check(CheckScope::DefinitionsAndDatabase))
        );
        assert_eq!(parse_command(&words("--help")), Ok(Command::Help));
        assert_eq!(parse_command(&words("-h")), Ok(Command::Help));
        assert_eq!(parse_command(&words("--version")), Ok(Command::Version));
    }

    #[test]
    fn a_command_line_that_names_no_command_or_a_wrong_one_is_refused_with_its_cause() {
        assert_eq!(parse_command(&[]), Err(UsageRefused::NoCommand));
        assert_eq!(
            parse_command(&words("serve")),
            Err(UsageRefused::UnknownCommand {
                given: "serve".to_owned()
            })
        );
        assert_eq!(
            parse_command(&words("check --lve")),
            Err(UsageRefused::UnknownFlag {
                command: "check",
                given: "--lve".to_owned()
            })
        );
        assert_eq!(
            parse_command(&words("worker app:app")),
            Err(UsageRefused::ExtraArgument {
                command: "worker",
                given: "app:app".to_owned()
            })
        );
    }

    #[test]
    fn a_refused_command_line_prints_the_usage_and_exits_64_without_a_call() {
        let app = app(Ok(passed(Vec::new())));
        let (status, stdout, stderr) = ran(&app, "serve");
        assert_eq!(status, 64);
        assert_eq!(stdout, "");
        assert!(stderr.starts_with("usage: prog"), "{stderr}");
        assert!(stderr.contains("prog: error: unknown command \"serve\""));
        assert!(app.calls.borrow().is_empty());
    }

    /// The exit status, standard output and standard error of `line` on an app that `Client::create` refused.
    fn ran_refused(line: &str) -> (u8, String, String) {
        let refused = invalid(vec![problem(
            CheckSeverity::Problem,
            CheckProblemCode::ValueOutOfBound,
        )]);
        let mut stdout: Vec<u8> = Vec::new();
        let mut stderr: Vec<u8> = Vec::new();
        let status = execute(
            &AppOfCommand::Refused(&refused),
            "prog",
            &words(line),
            &mut Streams {
                stdout: &mut stdout,
                stderr: &mut stderr,
            },
        );
        (
            status,
            String::from_utf8(stdout).expect("UTF-8 output"),
            String::from_utf8(stderr).expect("UTF-8 output"),
        )
    }

    #[test]
    fn each_command_on_a_refused_app_prints_its_problems_with_the_exit_of_the_command() {
        for (line, exit) in [("check", 8), ("check --live", 8), ("worker", 1)] {
            let (status, stdout, stderr) = ran_refused(line);
            assert_eq!(status, exit, "{line}");
            assert_eq!(stdout, "", "{line}");
            assert!(
                stderr.starts_with("[PROBLEM] VALUE_OUT_OF_BOUND (task charge): the detail\n"),
                "{line}: {stderr}"
            );
        }
    }

    #[test]
    fn a_command_line_that_runs_nothing_answers_the_same_on_a_refused_app() {
        assert_eq!(ran_refused("--help").0, 0);
        assert_eq!(ran_refused("--version").0, 0);
        let (status, _, stderr) = ran_refused("serve");
        assert_eq!(status, 64);
        assert!(!stderr.contains("VALUE_OUT_OF_BOUND"), "{stderr}");
    }

    #[test]
    fn help_and_the_version_exit_0() {
        let app = app(Ok(passed(Vec::new())));
        let (status, stdout, _) = ran(&app, "--help");
        assert_eq!(status, 0);
        assert!(stdout.starts_with("usage: prog"));
        let (status, stdout, _) = ran(&app, "--version");
        assert_eq!(status, 0);
        assert_eq!(stdout, format!("perennial {}\n", env!("CARGO_PKG_VERSION")));
    }

    #[test]
    fn a_check_that_finds_nothing_prints_the_counts_and_the_defaults_and_exits_0() {
        let app = app(Ok(passed(Vec::new())));
        let (status, stdout, stderr) = ran(&app, "check");
        assert_eq!(status, 0);
        assert_eq!(
            stdout,
            "check passed: 3 definitions, 1 builders\n\
             [DEFAULT] queue (task charge): default (priority 50)\n\
             [WORKER] the line of the core\n"
        );
        assert_eq!(stderr, "");
        assert_eq!(*app.calls.borrow(), vec!["check_definitions"]);
    }

    #[test]
    fn a_check_that_finds_findings_only_lists_them_on_standard_error_and_exits_7() {
        let finding = problem(
            CheckSeverity::Finding,
            CheckProblemCode::BodyScanBoundReached,
        );
        let (status, stdout, stderr) = ran(&app(Ok(passed(vec![finding]))), "check");
        assert_eq!(status, 7);
        assert!(stdout.starts_with("check passed: 3 definitions, 1 builders\n"));
        assert_eq!(
            stderr,
            "[FINDING] BODY_SCAN_BOUND_REACHED (task charge): the detail\n\
             \x20\x20--> no source: the client could not read the site\n\
             \x20\x20= fix: Split the body into smaller functions or steps; the detail names the bound.\n"
        );
    }

    #[test]
    fn a_check_that_finds_a_problem_lists_every_item_on_standard_error_and_exits_8() {
        let items = vec![
            problem(CheckSeverity::Problem, CheckProblemCode::ValueOutOfBound),
            problem(
                CheckSeverity::Finding,
                CheckProblemCode::BodyScanBoundReached,
            ),
        ];
        let (status, stdout, stderr) = ran(&app(Err(invalid(items))), "check");
        assert_eq!(status, 8);
        assert_eq!(stdout, "");
        assert_eq!(
            stderr,
            "[PROBLEM] VALUE_OUT_OF_BOUND (task charge): the detail\n\
             \x20\x20--> no source: the client could not read the site\n\
             \x20\x20= fix: Correct the value that the detail names: inside the bound of its field, or in the form that the field takes.\n\
             [FINDING] BODY_SCAN_BOUND_REACHED (task charge): the detail\n\
             \x20\x20--> no source: the client could not read the site\n\
             \x20\x20= fix: Split the body into smaller functions or steps; the detail names the bound.\n"
        );
    }

    #[test]
    fn a_live_check_that_passes_prints_the_installation_and_exits_0_and_not_the_static_line() {
        let app = app(Ok(passed(Vec::new())));
        let (status, stdout, stderr) = ran(&app, "check --live");
        assert_eq!(status, 0);
        assert_eq!(
            stdout,
            "installation id: inst-1\n[TRANSACTION] the line of the core\nlive check passed\n"
        );
        assert_eq!(stderr, "");
        assert_eq!(*app.calls.borrow(), vec!["check_definitions", "check_live"]);
    }

    /// The command writes the warnings of the core to standard error, and not its lines of a lower level. A process of
    /// its own runs it, because the log output belongs to the process. The database port has no server.
    #[test]
    fn a_live_check_writes_the_warnings_of_the_core_to_standard_error() {
        const IN_CHILD: &str = "PERENNIAL_TEST_CHECK_LOG_CHILD";
        const TEST_NAME: &str =
            "cli::tests::a_live_check_writes_the_warnings_of_the_core_to_standard_error";
        if std::env::var_os(IN_CHILD).is_some() {
            let database =
                crate::Database::new("postgresql://postgres:unused@127.0.0.1:1/perennial");
            let client = Client::create(crate::Definitions::new(), crate::Config::new(database))
                .expect("a valid config");
            let answer = CliApp::check_live(&client);
            assert!(answer.is_err(), "the port has no server: {answer:?}");
            tracing::warn!(target: "perennial.broker", "a warning of the core");
            tracing::info!(target: "perennial.broker", "an info line of the core");
            let _closed = client.close();
            return;
        }
        let ran = std::process::Command::new(std::env::current_exe().expect("the test binary"))
            .args(["--exact", TEST_NAME, "--nocapture"])
            .env(IN_CHILD, "1")
            .output()
            .expect("the child process runs");
        let stderr = String::from_utf8_lossy(&ran.stderr);
        assert!(ran.status.success(), "{stderr}");
        assert!(stderr.contains("a warning of the core"), "{stderr}");
        assert!(!stderr.contains("an info line of the core"), "{stderr}");
    }

    #[test]
    fn a_live_check_stops_at_a_static_problem_and_reads_no_database() {
        let items = vec![problem(
            CheckSeverity::Problem,
            CheckProblemCode::ValueOutOfBound,
        )];
        let app = app(Err(invalid(items)));
        let (status, _, stderr) = ran(&app, "check --live");
        assert_eq!(status, 8);
        assert!(stderr.starts_with("[PROBLEM] VALUE_OUT_OF_BOUND"));
        assert_eq!(*app.calls.borrow(), vec!["check_definitions"]);
    }

    #[test]
    fn a_live_check_that_found_findings_only_exits_7_and_one_with_a_problem_exits_8() {
        let found = |problems: Vec<ConfigProblem>| {
            let mut app = app(Ok(passed(Vec::new())));
            let (problems, findings) = problems
                .into_iter()
                .partition(|entry| entry.severity == CheckSeverity::Problem);
            app.live = Ok(LiveCheckAnswer::LiveCheckReport {
                problems,
                findings,
                installation: "inst-1".to_owned(),
                short_samples: Vec::new(),
            });
            app
        };
        let finding = problem(
            CheckSeverity::Finding,
            CheckProblemCode::SynchronousReplicationOff,
        );
        let blocking = problem(
            CheckSeverity::Problem,
            CheckProblemCode::IdleTransactionTimeoutOff,
        );
        let (status, stdout, stderr) = ran(&found(vec![finding.clone()]), "check --live");
        assert_eq!(status, 7);
        assert_eq!(
            stdout,
            "installation id: inst-1\n[TRANSACTION] the line of the core\n"
        );
        assert_eq!(
            stderr,
            "[FINDING] SYNCHRONOUS_REPLICATION_OFF (task charge): the detail\n\
             \x20\x20--> no source: the client could not read the site\n\
             \x20\x20= fix: Set `synchronous_standby_names` and `synchronous_commit` on the server when commits must survive a failover.\n"
        );
        let (status, _, stderr) = ran(&found(vec![finding, blocking]), "check --live");
        assert_eq!(status, 8);
        assert!(stderr.starts_with(
            "[PROBLEM] IDLE_TRANSACTION_TIMEOUT_OFF (task charge): the detail\n\
             \x20\x20--> no source: the client could not read the site\n\
             \x20\x20= fix: Set `idle_in_transaction_session_timeout` on the server, below the wake-up time limit.\n"
        ));
    }

    #[test]
    fn a_stopped_worker_prints_its_cause_and_time_and_exits_0() {
        let (status, stdout, stderr) = ran(&app(Ok(passed(Vec::new()))), "worker");
        assert_eq!(status, 0);
        assert_eq!(
            stdout,
            "worker stopped (STOP_SIGNAL) at 2026-12-18T13:27:15.785842+00:00\n"
        );
        assert_eq!(stderr, "");
    }

    #[test]
    fn a_stop_time_with_no_fraction_prints_no_fraction() {
        let time: Timestamp = "2026-12-18T13:27:15Z".parse().expect("a time");
        assert_eq!(iso_text(time), "2026-12-18T13:27:15+00:00");
    }

    #[test]
    fn a_refused_serve_prints_its_cause_and_exits_with_its_worker_code() {
        let missing = ServeReason::InvalidCall(InvalidCall {
            code: ServeInvalid::WorkerConfigMissing,
            field: "worker".to_owned(),
            subject: ReasonSubject {
                call: crate::CallName::Serve,
                target: None,
            },
            detail: "no worker".to_owned(),
        });
        let mut refused = app(Ok(passed(Vec::new())));
        refused.served = Err(missing);
        let (status, stdout, stderr) = ran(&refused, "worker");
        assert_eq!(status, WorkerExitCode::WorkerConfigMissing.number());
        assert_eq!(stdout, "");
        assert_eq!(
            stderr,
            "worker refused (WORKER_CONFIG_MISSING): no worker\n"
        );
    }

    fn subject_of(call: crate::CallName) -> ReasonSubject {
        ReasonSubject { call, target: None }
    }

    #[test]
    fn a_live_check_that_could_not_run_exits_by_its_cause() {
        let mut transient = app(Ok(passed(Vec::new())));
        transient.live = Err(OpsReadReason::TransientError(TransientError {
            code: OpsReadTransient::DatabaseUnreachable,
            subject: subject_of(crate::CallName::CheckLive),
            detail: "no route".to_owned(),
        }));
        let (status, stdout, stderr) = ran(&transient, "check --live");
        assert_eq!(status, 4);
        assert_eq!(stdout, "");
        assert_eq!(stderr, "transient error (DATABASE_UNREACHABLE): no route\n");
        let mut refused = app(Ok(passed(Vec::new())));
        refused.live = Err(OpsReadReason::DeployError(DeployError {
            code: OpsReadDeploy::DatabaseSchemaObjectMissing,
            subject: subject_of(crate::CallName::CheckLive),
            detail: "no schema".to_owned(),
        }));
        let (status, _, stderr) = ran(&refused, "check --live");
        assert_eq!(status, 3);
        assert_eq!(
            stderr,
            "deploy error (DATABASE_SCHEMA_OBJECT_MISSING): no schema\n"
        );
        let mut may_clear = app(Ok(passed(Vec::new())));
        may_clear.live = Err(OpsReadReason::DeployError(DeployError {
            code: OpsReadDeploy::DatabaseServerDiskFull,
            subject: subject_of(crate::CallName::CheckLive),
            detail: "no space".to_owned(),
        }));
        let (status, _, stderr) = ran(&may_clear, "check --live");
        assert_eq!(status, 9);
        assert_eq!(
            stderr,
            "deploy error (DATABASE_SERVER_DISK_FULL): no space\n"
        );
    }

    #[test]
    fn a_serve_that_a_transient_fault_or_the_deployment_refused_exits_with_its_worker_code() {
        let mut transient = app(Ok(passed(Vec::new())));
        transient.served = Err(ServeReason::TransientError(TransientError {
            code: ServeTransient::DatabaseUnreachable,
            subject: subject_of(crate::CallName::Serve),
            detail: "no route".to_owned(),
        }));
        let (status, _, stderr) = ran(&transient, "worker");
        assert_eq!(status, WorkerExitCode::TransientError.number());
        assert_eq!(
            stderr,
            "worker transient error (DATABASE_UNREACHABLE): no route\n"
        );
        let mut refused = app(Ok(passed(Vec::new())));
        refused.served = Err(ServeReason::DeployError(DeployError {
            code: ServeDeploy::DatabaseSchemaObjectMissing,
            subject: subject_of(crate::CallName::Serve),
            detail: "no schema".to_owned(),
        }));
        let (status, _, stderr) = ran(&refused, "worker");
        assert_eq!(status, WorkerExitCode::DeploymentProblem.number());
        assert_eq!(
            stderr,
            "worker refused (DATABASE_SCHEMA_OBJECT_MISSING): no schema\n"
        );
    }

    #[test]
    fn an_unreadable_body_without_other_targets_lists_its_finding_and_is_refused() {
        let definitions = crate::Definitions::new()
            .durable_function::<crate::workflow_attribute_tests::DeepBody>();
        let (status, _, stderr) = ran(&app(crate::check(&definitions)), "check");
        assert_eq!(status, 8, "{stderr}");
        assert!(
            stderr.contains("BODY_SCAN_BOUND_REACHED (workflow deep_body version 1): the scan stopped at a group nested deeper than 128; the rest of the body is not scanned\n"),
            "{stderr}"
        );
        assert!(
            stderr.contains("WAIT_TARGETS_NOT_DECLARED (workflow deep_body version 1)"),
            "{stderr}"
        );
    }

    #[test]
    fn subcommand_help_exits_0_and_extra_words_after_help_or_version_exit_64() {
        let app = app(Ok(passed(Vec::new())));
        for line in [
            "worker --help",
            "worker -h",
            "check --help",
            "check -h",
            "check --live --help",
            "check --help --live",
        ] {
            let (status, stdout, stderr) = ran(&app, line);
            assert_eq!(status, 0, "{line}");
            assert!(stdout.starts_with("usage: prog"), "{line}: {stdout}");
            assert_eq!(stderr, "", "{line}");
        }
        for line in ["--help extra", "-h extra", "--version extra", "--help -x"] {
            let (status, stdout, stderr) = ran(&app, line);
            assert_eq!(status, 64, "{line}");
            assert_eq!(stdout, "", "{line}");
            assert!(stderr.contains("prog: error:"), "{line}: {stderr}");
        }
        assert!(app.calls.borrow().is_empty());
    }

    /// An app whose check panics.
    struct PanickingApp;

    impl CliApp for PanickingApp {
        fn check_definitions(&self) -> Result<CheckPassed, InvalidConfig> {
            panic!("the check broke")
        }
        fn lost_worker_line(&self) -> LostWorkerLine {
            LostWorkerLine::NoWorker
        }
        fn check_live(&self) -> Result<LiveCheckAnswer, OpsReadReason> {
            panic!("the live check broke")
        }
        fn oldest_transaction_line(&self) -> String {
            panic!("the live check broke")
        }
        fn serve(&self) -> Result<WorkerStopped, ServeReason> {
            stopped()
        }
    }

    #[test]
    fn a_check_that_panics_exits_70_and_names_the_cause() {
        let mut stdout: Vec<u8> = Vec::new();
        let mut stderr: Vec<u8> = Vec::new();
        let status = execute(
            &AppOfCommand::Created(&PanickingApp),
            "prog",
            &words("check"),
            &mut Streams {
                stdout: &mut stdout,
                stderr: &mut stderr,
            },
        );
        let stderr = String::from_utf8(stderr).expect("UTF-8 output");
        assert_eq!((status, stdout.is_empty()), (70, true), "{stderr}");
        assert_eq!(stderr, "CHECK_CRASHED: the check broke\n");
    }

    /// An app whose `serve` panics, as a defect of the engine does in the client.
    struct DefectInServe;

    impl CliApp for DefectInServe {
        fn check_definitions(&self) -> Result<CheckPassed, InvalidConfig> {
            panic!("no check runs here")
        }
        fn lost_worker_line(&self) -> LostWorkerLine {
            LostWorkerLine::NoWorker
        }
        fn check_live(&self) -> Result<LiveCheckAnswer, OpsReadReason> {
            panic!("no live check runs here")
        }
        fn oldest_transaction_line(&self) -> String {
            panic!("no live check runs here")
        }
        fn serve(&self) -> Result<WorkerStopped, ServeReason> {
            panic!("slot 0 hit 3 defects in a row")
        }
    }

    /// The exit status and the standard error of `worker` on [`DefectInServe`].
    fn worker_of_a_defect() -> (u8, String) {
        let mut stdout: Vec<u8> = Vec::new();
        let mut stderr: Vec<u8> = Vec::new();
        let status = execute(
            &AppOfCommand::Created(&DefectInServe),
            "prog",
            &words("worker"),
            &mut Streams {
                stdout: &mut stdout,
                stderr: &mut stderr,
            },
        );
        (status, String::from_utf8(stderr).expect("UTF-8 output"))
    }

    /// Before, the panic went through the command, and the process ended with the code of a panic (101).
    #[test]
    fn a_defect_that_ends_the_worker_exits_70_and_names_the_cause() {
        let (status, stderr) = worker_of_a_defect();
        assert_eq!(status, 70, "{stderr}");
        assert_eq!(stderr, "WORKER_DEFECT: slot 0 hit 3 defects in a row\n");
        assert_eq!(WorkerExitCode::WorkerDefect.number(), 70);
    }

    const WORKER_DEFECT_PROBE_ENV: &str = "PERENNIAL_TEST_WORKER_DEFECT_PROBE";
    const WORKER_DEFECT_PROBE_TEST: &str = "cli::tests::worker_defect_probe";

    /// The body of the worker defect probe: in a process of its own, the `worker` command on an app whose `serve`
    /// panics, then the exit of the process with the status of the command. Without the variable this test returns at
    /// once.
    #[test]
    fn worker_defect_probe() {
        if std::env::var_os(WORKER_DEFECT_PROBE_ENV).is_none() {
            return;
        }
        let (status, _stderr) = worker_of_a_defect();
        std::process::exit(i32::from(status));
    }

    /// The process of a `worker` command that a defect ended exits 70, the code of the core (`WORKER_DEFECT`).
    #[test]
    fn the_process_of_a_worker_that_a_defect_ended_exits_with_the_code_of_the_core() {
        let exit = std::process::Command::new(std::env::current_exe().expect("the test binary"))
            .args([
                "--exact",
                WORKER_DEFECT_PROBE_TEST,
                "--nocapture",
                "--test-threads=1",
            ])
            .env(WORKER_DEFECT_PROBE_ENV, "1")
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .expect("the probe process runs")
            .code();
        let core = perennial_core::client::WorkerExitCode::WorkerDefect.code();
        assert_eq!(exit, Some(core));
        assert_eq!(core, 70);
    }

    #[test]
    fn a_live_check_carries_static_findings_into_its_output_and_exit_code() {
        let static_finding = problem(
            CheckSeverity::Finding,
            CheckProblemCode::BodyScanBoundReached,
        );
        let live_finding = problem(
            CheckSeverity::Finding,
            CheckProblemCode::SynchronousReplicationOff,
        );
        let live_problem = problem(
            CheckSeverity::Problem,
            CheckProblemCode::IdleTransactionTimeoutOff,
        );

        let passed_app = app(Ok(passed(vec![static_finding.clone()])));
        let (status, stdout, stderr) = ran(&passed_app, "check --live");
        assert_eq!(status, 7);
        assert_eq!(
            stdout,
            "installation id: inst-1\n[TRANSACTION] the line of the core\nlive check passed\n"
        );
        assert_eq!(
            stderr,
            "[FINDING] BODY_SCAN_BOUND_REACHED (task charge): the detail\n\
             \x20\x20--> no source: the client could not read the site\n\
             \x20\x20= fix: Split the body into smaller functions or steps; the detail names the bound.\n"
        );

        let mut live_findings_app = app(Ok(passed(vec![static_finding.clone()])));
        live_findings_app.live = Ok(LiveCheckAnswer::LiveCheckReport {
            problems: Vec::new(),
            findings: vec![live_finding],
            installation: "inst-1".to_owned(),
            short_samples: Vec::new(),
        });
        let (status, stdout, stderr) = ran(&live_findings_app, "check --live");
        assert_eq!(status, 7);
        assert_eq!(
            stdout,
            "installation id: inst-1\n[TRANSACTION] the line of the core\n"
        );
        assert_eq!(
            stderr,
            "[FINDING] BODY_SCAN_BOUND_REACHED (task charge): the detail\n\
             \x20\x20--> no source: the client could not read the site\n\
             \x20\x20= fix: Split the body into smaller functions or steps; the detail names the bound.\n\
             [FINDING] SYNCHRONOUS_REPLICATION_OFF (task charge): the detail\n\
             \x20\x20--> no source: the client could not read the site\n\
             \x20\x20= fix: Set `synchronous_standby_names` and `synchronous_commit` on the server when commits must survive a failover.\n"
        );

        let mut live_problem_app = app(Ok(passed(vec![static_finding.clone()])));
        live_problem_app.live = Ok(LiveCheckAnswer::LiveCheckReport {
            problems: vec![live_problem],
            findings: Vec::new(),
            installation: "inst-1".to_owned(),
            short_samples: Vec::new(),
        });
        let (status, stdout, stderr) = ran(&live_problem_app, "check --live");
        assert_eq!(status, 8);
        assert_eq!(
            stdout,
            "installation id: inst-1\n[TRANSACTION] the line of the core\n"
        );
        assert_eq!(
            stderr,
            "[FINDING] BODY_SCAN_BOUND_REACHED (task charge): the detail\n\
             \x20\x20--> no source: the client could not read the site\n\
             \x20\x20= fix: Split the body into smaller functions or steps; the detail names the bound.\n\
             [PROBLEM] IDLE_TRANSACTION_TIMEOUT_OFF (task charge): the detail\n\
             \x20\x20--> no source: the client could not read the site\n\
             \x20\x20= fix: Set `idle_in_transaction_session_timeout` on the server, below the wake-up time limit.\n"
        );

        let mut transient_app = app(Ok(passed(vec![static_finding.clone()])));
        transient_app.live = Err(OpsReadReason::TransientError(TransientError {
            code: OpsReadTransient::DatabaseUnreachable,
            subject: subject_of(crate::CallName::CheckLive),
            detail: "no route".to_owned(),
        }));
        let (status, stdout, stderr) = ran(&transient_app, "check --live");
        assert_eq!(status, 4);
        assert_eq!(stdout, "");
        assert_eq!(
            stderr,
            "[FINDING] BODY_SCAN_BOUND_REACHED (task charge): the detail\n\
             \x20\x20--> no source: the client could not read the site\n\
             \x20\x20= fix: Split the body into smaller functions or steps; the detail names the bound.\n\
             transient error (DATABASE_UNREACHABLE): no route\n"
        );

        let mut deploy_app = app(Ok(passed(vec![static_finding])));
        deploy_app.live = Err(OpsReadReason::DeployError(DeployError {
            code: OpsReadDeploy::DatabaseSchemaObjectMissing,
            subject: subject_of(crate::CallName::CheckLive),
            detail: "no schema".to_owned(),
        }));
        let (status, stdout, stderr) = ran(&deploy_app, "check --live");
        assert_eq!(status, 3);
        assert_eq!(stdout, "");
        assert_eq!(
            stderr,
            "[FINDING] BODY_SCAN_BOUND_REACHED (task charge): the detail\n\
             \x20\x20--> no source: the client could not read the site\n\
             \x20\x20= fix: Split the body into smaller functions or steps; the detail names the bound.\n\
             deploy error (DATABASE_SCHEMA_OBJECT_MISSING): no schema\n"
        );
    }
}
