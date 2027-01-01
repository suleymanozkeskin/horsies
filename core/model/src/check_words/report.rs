//! The one renderer of `perennial check` and `perennial check --live` output:
//! every line, its stream (stdout or stderr), and the exit status.
//!
//! Python's command line text is the reference; the three clients print the
//! rendered lines verbatim and exit with `exit_code`.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use crate::check_words::defaults::{seconds_text, DefinitionDefaults};
use crate::check_words::exit_code::{CheckExitCode, NotRunCause};
use crate::check_words::problem::{CheckPassed, CheckProblem, CheckSeverity, ProblemLocation};
use crate::core::worker_liveness::{LostWorkerTimes, RECOVERY_TURNS_OF_A_LOST_WORKER};

/// The output stream of one report line.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CheckStream {
    Stdout,
    Stderr,
}

impl CheckStream {
    /// The wire text of the stream. Pure.
    pub const fn as_text(self) -> &'static str {
        match self {
            CheckStream::Stdout => "STDOUT",
            CheckStream::Stderr => "STDERR",
        }
    }
}

/// One line of a check report (without its trailing newline).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckReportLine {
    pub stream: CheckStream,
    pub text: String,
}

impl CheckReportLine {
    fn stdout(text: String) -> Self {
        Self {
            stream: CheckStream::Stdout,
            text,
        }
    }

    fn stderr(text: String) -> Self {
        Self {
            stream: CheckStream::Stderr,
            text,
        }
    }
}

/// What `check` prints about the times after which a lost worker of the
/// checked app is declared dead and its running work is recovered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LostWorkerLine {
    /// The app has no worker: `check` prints no line.
    NoWorker,
    /// The line of the worker, for stdout.
    Line(String),
}

/// The rendered lines and exit status of a `check` or `check --live` command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckReport {
    pub lines: Vec<CheckReportLine>,
    pub exit_code: CheckExitCode,
}

impl CheckReport {
    /// Adds the line of the worker at the end of the report. Pure.
    pub fn push_lost_worker_line(&mut self, line: LostWorkerLine) {
        match line {
            LostWorkerLine::NoWorker => {}
            LostWorkerLine::Line(text) => self.lines.push(CheckReportLine::stdout(text)),
        }
    }
}

/// The text of one problem or finding: `[SEVERITY] CODE (subject): detail`. Pure.
pub fn format_problem_line(problem: &CheckProblem) -> String {
    let severity = match problem.severity {
        CheckSeverity::Problem => "PROBLEM",
        CheckSeverity::Finding => "FINDING",
    };
    format!(
        "[{severity}] {} ({}): {}",
        problem.code.as_text(),
        problem.subject.as_str(),
        problem.detail.as_str()
    )
}

/// The text of one log line about a problem or finding: the line of the problem
/// and its remedy. Pure.
pub fn format_warning_line(problem: &CheckProblem) -> String {
    format!(
        "{}. Fix: {}",
        format_problem_line(problem),
        problem.remedy()
    )
}

/// The text of the source-location line of a problem:
/// `  --> file:line:column` or `  --> no source: <cause>`. Pure.
pub fn format_problem_location_line(problem: &CheckProblem) -> String {
    match &problem.location {
        ProblemLocation::AtSource(source) => format!(
            "  --> {}:{}:{}",
            source.file(),
            source.line(),
            source.column()
        ),
        ProblemLocation::NoSource(cause) => {
            format!("  --> no source: {}", cause.explanation())
        }
    }
}

/// The text of the suggested-fix line of a problem: `  = fix: <remedy>`. Pure.
pub fn format_problem_remedy_line(problem: &CheckProblem) -> String {
    format!("  = fix: {}", problem.remedy())
}

/// The text of one default line: `[DEFAULT] option (subject): value`. Pure.
pub fn format_default_line(subject: &str, option: &str, value: &str) -> String {
    format!("[DEFAULT] {} ({subject}): {value}", option.to_lowercase())
}

/// The text of the line of a worker: the death span, then the longest time from
/// the last beat to the recovery of its running work, each with the times that it
/// is the sum of. Pure.
pub fn format_lost_worker_line(times: &LostWorkerTimes) -> String {
    let timing = &times.timing;
    let beat = duration_text(timing.beat_interval);
    let kill = duration_text(timing.child_kill_wait);
    format!(
        "[WORKER] a lost worker is declared dead after {} (self_stop_after {} + beat_interval {beat} \
         + kill of the children {kill} + liveness_margin {}); its running work is recovered within {} \
         (+ beat_interval {beat} + kill of the children {kill} + {RECOVERY_TURNS_OF_A_LOST_WORKER} \
         recovery turns of {})",
        duration_text(timing.death_span()),
        duration_text(timing.self_stop_after),
        duration_text(timing.liveness_margin),
        duration_text(times.recovered_within()),
        duration_text(times.recovery_turn),
    )
}

/// The text of `length`: whole seconds, or microseconds with a part below a second. Pure.
fn duration_text(length: Duration) -> String {
    seconds_text(u64::try_from(length.as_micros()).unwrap_or(u64::MAX))
}

fn push_problems(lines: &mut Vec<CheckReportLine>, problems: &[CheckProblem]) {
    for problem in problems {
        lines.push(CheckReportLine::stderr(format_problem_line(problem)));
        lines.push(CheckReportLine::stderr(format_problem_location_line(
            problem,
        )));
        lines.push(CheckReportLine::stderr(format_problem_remedy_line(problem)));
    }
}

fn push_defaults(lines: &mut Vec<CheckReportLine>, defaults: &[DefinitionDefaults]) {
    for definition in defaults {
        let subject = definition.subject.rendered();
        for used in &definition.used {
            lines.push(CheckReportLine::stdout(format_default_line(
                &subject,
                used.option().as_text(),
                &used.value_text(),
            )));
        }
    }
}

fn exit_of_lists(first: &[CheckProblem], second: &[CheckProblem]) -> CheckExitCode {
    let mut blocking = 0_usize;
    let mut findings = 0_usize;
    for problem in first.iter().chain(second.iter()) {
        match problem.severity {
            CheckSeverity::Problem => blocking += 1,
            CheckSeverity::Finding => findings += 1,
        }
    }
    CheckExitCode::of_listed(blocking, findings)
}

/// Renders a static `check` that passed (possibly with findings). Pure.
pub fn render_static_check_passed(passed: &CheckPassed) -> CheckReport {
    let mut lines = Vec::new();
    push_problems(&mut lines, &passed.findings);
    lines.push(CheckReportLine::stdout(format!(
        "check passed: {} definitions, {} builders",
        passed.definitions, passed.builders_run
    )));
    push_defaults(&mut lines, &passed.defaults);
    CheckReport {
        lines,
        exit_code: exit_of_lists(&passed.findings, &[]),
    }
}

/// Renders a static `check` that was refused with at least one blocking problem. Pure.
pub fn render_static_check_refused(problems: &[CheckProblem]) -> CheckReport {
    let mut lines = Vec::new();
    push_problems(&mut lines, problems);
    CheckReport {
        lines,
        exit_code: exit_of_lists(problems, &[]),
    }
}

/// Renders a `check --live` whose database check passed, with the line of the core
/// about the oldest open transaction of the server, carrying any static
/// findings and exiting `FINDINGS` (1) when static findings exist. Pure.
pub fn render_live_check_passed(
    installation: &str,
    oldest_transaction_line: &str,
    static_findings: &[CheckProblem],
) -> CheckReport {
    let mut lines = Vec::new();
    push_problems(&mut lines, static_findings);
    lines.push(CheckReportLine::stdout(format!(
        "installation id: {installation}"
    )));
    lines.push(CheckReportLine::stdout(oldest_transaction_line.to_owned()));
    lines.push(CheckReportLine::stdout("live check passed".to_owned()));
    CheckReport {
        lines,
        exit_code: exit_of_lists(static_findings, &[]),
    }
}

/// Renders a `check --live` whose database check listed problems or findings,
/// combining them with any static findings for the single exit status. Pure.
pub fn render_live_check_found_problems(
    installation: &str,
    oldest_transaction_line: &str,
    static_findings: &[CheckProblem],
    live_problems: &[CheckProblem],
) -> CheckReport {
    let mut lines = Vec::new();
    push_problems(&mut lines, static_findings);
    lines.push(CheckReportLine::stdout(format!(
        "installation id: {installation}"
    )));
    lines.push(CheckReportLine::stdout(oldest_transaction_line.to_owned()));
    push_problems(&mut lines, live_problems);
    CheckReport {
        lines,
        exit_code: exit_of_lists(static_findings, live_problems),
    }
}

/// Renders a `check --live` that could not run (transient fault or deploy refusal),
/// still printing any static findings before the error line. Pure.
pub fn render_live_check_not_run(
    static_findings: &[CheckProblem],
    cause: NotRunCause,
    code: &str,
    detail: &str,
) -> CheckReport {
    let mut lines = Vec::new();
    push_problems(&mut lines, static_findings);
    let prefix = match cause {
        NotRunCause::TransientFault => "transient error",
        NotRunCause::DeployRefusal(_) => "deploy error",
    };
    lines.push(CheckReportLine::stderr(format!(
        "{prefix} ({code}): {detail}"
    )));
    CheckReport {
        lines,
        exit_code: CheckExitCode::of_not_run(cause),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::DeployCausePasses;
    use crate::check_words::client_problem::CheckSubject;
    use crate::check_words::defaults::UsedDefault;
    use crate::check_words::problem::{NoSourceCause, SourceLocation};
    use crate::check_words::problem_code::CheckProblemCode;
    use crate::core::config::recovery::RecoveryConfig;
    use crate::core::worker_liveness::WorkerLivenessTiming;

    fn finding() -> CheckProblem {
        CheckProblem::new(
            CheckProblemCode::BodySourceNotAvailable,
            CheckSeverity::Finding,
            "task t",
            "no source",
            ProblemLocation::no_source(NoSourceCause::NotCaptured),
        )
    }

    fn blocking() -> CheckProblem {
        CheckProblem::new(
            CheckProblemCode::IdleTransactionTimeoutOff,
            CheckSeverity::Problem,
            "server",
            "off",
            ProblemLocation::no_source(NoSourceCause::ServerSetting),
        )
    }

    fn finding_at_source() -> CheckProblem {
        let source = SourceLocation::new("app/flows.py", 42, 9).expect("a source location");
        CheckProblem::new(
            CheckProblemCode::WaitTargetsNotDeclared,
            CheckSeverity::Problem,
            "workflow import_catalog version 1",
            "the body has unresolved step or child targets (run_step) and declares no other_targets",
            ProblemLocation::at_source(source),
        )
    }

    #[test]
    fn static_passed_prints_findings_to_stderr_then_counts_and_defaults_to_stdout() {
        let passed = CheckPassed {
            definitions: 2,
            builders_run: 1,
            findings: vec![finding()],
            defaults: vec![DefinitionDefaults {
                subject: CheckSubject::Task {
                    name: "t".to_owned(),
                },
                used: vec![UsedDefault::Queue],
            }],
        };
        let report = render_static_check_passed(&passed);
        assert_eq!(report.exit_code, CheckExitCode::Findings);
        assert_eq!(
            report.lines,
            vec![
                CheckReportLine::stderr(
                    "[FINDING] BODY_SOURCE_NOT_AVAILABLE (task t): no source".to_owned()
                ),
                CheckReportLine::stderr(
                    "  --> no source: the client could not read the site".to_owned()
                ),
                CheckReportLine::stderr(
                    "  = fix: Ship the source of the body with the app, so that the check can scan it."
                        .to_owned()
                ),
                CheckReportLine::stdout("check passed: 2 definitions, 1 builders".to_owned()),
                CheckReportLine::stdout(
                    "[DEFAULT] queue (task t): default (priority 50)".to_owned()
                ),
            ]
        );
    }

    #[test]
    fn the_line_of_a_worker_gives_the_death_span_and_the_recovery_with_their_parts() {
        assert_eq!(
            format_lost_worker_line(
                &LostWorkerTimes::from_recovery_config(&RecoveryConfig::default())
                    .expect("the default times are valid")
            ),
            "[WORKER] a lost worker is declared dead after 185 s (self_stop_after 120 s + \
             beat_interval 30 s + kill of the children 5 s + liveness_margin 30 s); its running \
             work is recovered within 310 s (+ beat_interval 30 s + kill of the children 5 s + \
             3 recovery turns of 30 s)"
        );
        let short = LostWorkerTimes {
            timing: WorkerLivenessTiming {
                beat_interval: Duration::from_secs(1),
                self_stop_after: Duration::from_millis(2_500),
                liveness_margin: Duration::from_secs(1),
                child_kill_wait: Duration::from_secs(2),
            },
            recovery_turn: Duration::from_millis(500),
        };
        assert_eq!(
            format_lost_worker_line(&short),
            "[WORKER] a lost worker is declared dead after 6500000 us (self_stop_after 2500000 us + \
             beat_interval 1 s + kill of the children 2 s + liveness_margin 1 s); its running work is \
             recovered within 11 s (+ beat_interval 1 s + kill of the children 2 s + 3 recovery \
             turns of 500000 us)"
        );
    }

    #[test]
    fn the_line_of_a_worker_ends_the_report_and_an_app_with_no_worker_has_none() {
        let passed = CheckPassed {
            definitions: 0,
            builders_run: 0,
            findings: Vec::new(),
            defaults: Vec::new(),
        };
        let mut report = render_static_check_passed(&passed);
        let without_worker = report.clone();
        report.push_lost_worker_line(LostWorkerLine::NoWorker);
        assert_eq!(report, without_worker);
        report.push_lost_worker_line(LostWorkerLine::Line("the line".to_owned()));
        assert_eq!(report.exit_code, CheckExitCode::Passed);
        assert_eq!(
            report.lines,
            vec![
                CheckReportLine::stdout("check passed: 0 definitions, 0 builders".to_owned()),
                CheckReportLine::stdout("the line".to_owned()),
            ]
        );
    }

    #[test]
    fn a_problem_at_source_prints_the_source_line_and_the_remedy_line() {
        let report = render_static_check_refused(&[finding_at_source()]);
        assert_eq!(report.exit_code, CheckExitCode::Problems);
        assert_eq!(
            report.lines,
            vec![
                CheckReportLine::stderr(
                    "[PROBLEM] WAIT_TARGETS_NOT_DECLARED (workflow import_catalog version 1): \
                     the body has unresolved step or child targets (run_step) and declares no other_targets"
                        .to_owned()
                ),
                CheckReportLine::stderr("  --> app/flows.py:42:9".to_owned()),
                CheckReportLine::stderr(
                    "  = fix: Name each step, child or node target directly at its call site, or \
                     list every possible target in `other_targets`. List there also the definition of \
                     every run that the body observes."
                        .to_owned()
                ),
            ]
        );
    }

    #[test]
    fn a_problem_with_no_source_prints_its_cause_and_the_remedy_line() {
        let report = render_static_check_refused(&[blocking()]);
        assert_eq!(report.exit_code, CheckExitCode::Problems);
        assert_eq!(
            report.lines,
            vec![
                CheckReportLine::stderr(
                    "[PROBLEM] IDLE_TRANSACTION_TIMEOUT_OFF (server): off".to_owned()
                ),
                CheckReportLine::stderr(
                    "  --> no source: a setting of the database server".to_owned()
                ),
                CheckReportLine::stderr(
                    "  = fix: Set `idle_in_transaction_session_timeout` on the server, below the \
                     wake-up time limit."
                        .to_owned()
                ),
            ]
        );
    }

    #[test]
    fn live_check_passed_with_static_findings_prints_them_and_exits_1() {
        let report =
            render_live_check_passed("inst-1", "[TRANSACTION] the line of the core", &[finding()]);
        assert_eq!(report.exit_code, CheckExitCode::Findings);
        assert_eq!(
            report.lines,
            vec![
                CheckReportLine::stderr(
                    "[FINDING] BODY_SOURCE_NOT_AVAILABLE (task t): no source".to_owned()
                ),
                CheckReportLine::stderr(
                    "  --> no source: the client could not read the site".to_owned()
                ),
                CheckReportLine::stderr(
                    "  = fix: Ship the source of the body with the app, so that the check can scan it."
                        .to_owned()
                ),
                CheckReportLine::stdout("installation id: inst-1".to_owned()),
                CheckReportLine::stdout("[TRANSACTION] the line of the core".to_owned()),
                CheckReportLine::stdout("live check passed".to_owned()),
            ]
        );
    }

    #[test]
    fn live_check_found_problems_combines_static_and_live_exit_code() {
        let findings_only = render_live_check_found_problems(
            "inst-1",
            "[TRANSACTION] the line of the core",
            &[finding()],
            &[],
        );
        assert_eq!(findings_only.exit_code, CheckExitCode::Findings);
        let with_problem = render_live_check_found_problems(
            "inst-1",
            "[TRANSACTION] the line of the core",
            &[finding()],
            &[blocking()],
        );
        assert_eq!(with_problem.exit_code, CheckExitCode::Problems);
    }

    #[test]
    fn live_check_not_run_prints_static_findings_and_exits_by_cause() {
        let transient =
            render_live_check_not_run(&[finding()], NotRunCause::TransientFault, "DB", "down");
        assert_eq!(transient.exit_code, CheckExitCode::Transient);
        assert_eq!(transient.lines.len(), 4);
        assert_eq!(transient.lines[3].text, "transient error (DB): down");
        let deploy = render_live_check_not_run(
            &[finding()],
            NotRunCause::DeployRefusal(DeployCausePasses::AfterAChange),
            "SCH",
            "missing",
        );
        assert_eq!(deploy.exit_code, CheckExitCode::DeploymentProblem);
        assert_eq!(deploy.lines[3].text, "deploy error (SCH): missing");
    }
}
