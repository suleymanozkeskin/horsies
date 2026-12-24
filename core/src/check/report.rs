//! The one renderer of `horsies check` and `horsies check --live` output:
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

use crate::check::defaults::DefinitionDefaults;
use crate::check::exit_code::{CheckExitCode, NotRunCause};
use crate::check::types::{CheckPassed, CheckProblem, CheckSeverity, ProblemLocation};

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

/// The rendered lines and exit status of a `check` or `check --live` command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckReport {
    pub lines: Vec<CheckReportLine>,
    pub exit_code: CheckExitCode,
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

/// Renders a `check --live` whose database check passed, carrying any static
/// findings and exiting `FINDINGS` (1) when static findings exist. Pure.
pub fn render_live_check_passed(
    installation: &str,
    static_findings: &[CheckProblem],
) -> CheckReport {
    let mut lines = Vec::new();
    push_problems(&mut lines, static_findings);
    lines.push(CheckReportLine::stdout(format!(
        "installation id: {installation}"
    )));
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
    static_findings: &[CheckProblem],
    live_problems: &[CheckProblem],
) -> CheckReport {
    let mut lines = Vec::new();
    push_problems(&mut lines, static_findings);
    lines.push(CheckReportLine::stdout(format!(
        "installation id: {installation}"
    )));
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
        NotRunCause::DeployRefusal => "deploy error",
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
    use crate::check::client_problem::CheckSubject;
    use crate::check::defaults::UsedDefault;
    use crate::check::problem_code::CheckProblemCode;
    use crate::check::types::{NoSourceCause, SourceLocation};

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
            "the body has unresolved step or child targets (run_step) and declares no waits_on",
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
    fn a_problem_at_source_prints_the_source_line_and_the_remedy_line() {
        let report = render_static_check_refused(&[finding_at_source()]);
        assert_eq!(report.exit_code, CheckExitCode::Problems);
        assert_eq!(
            report.lines,
            vec![
                CheckReportLine::stderr(
                    "[PROBLEM] WAIT_TARGETS_NOT_DECLARED (workflow import_catalog version 1): \
                     the body has unresolved step or child targets (run_step) and declares no waits_on"
                        .to_owned()
                ),
                CheckReportLine::stderr("  --> app/flows.py:42:9".to_owned()),
                CheckReportLine::stderr(
                    "  = fix: Name each step, child or node target directly at its call site, or \
                     list every possible target in `waits_on`. List there also the definition of \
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
        let report = render_live_check_passed("inst-1", &[finding()]);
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
                CheckReportLine::stdout("live check passed".to_owned()),
            ]
        );
    }

    #[test]
    fn live_check_found_problems_combines_static_and_live_exit_code() {
        let findings_only = render_live_check_found_problems("inst-1", &[finding()], &[]);
        assert_eq!(findings_only.exit_code, CheckExitCode::Findings);
        let with_problem = render_live_check_found_problems("inst-1", &[finding()], &[blocking()]);
        assert_eq!(with_problem.exit_code, CheckExitCode::Problems);
    }

    #[test]
    fn live_check_not_run_prints_static_findings_and_exits_by_cause() {
        let transient =
            render_live_check_not_run(&[finding()], NotRunCause::TransientFault, "DB", "down");
        assert_eq!(transient.exit_code, CheckExitCode::Transient);
        assert_eq!(transient.lines.len(), 4);
        assert_eq!(transient.lines[3].text, "transient error (DB): down");
        let deploy =
            render_live_check_not_run(&[finding()], NotRunCause::DeployRefusal, "SCH", "missing");
        assert_eq!(deploy.exit_code, CheckExitCode::Problems);
        assert_eq!(deploy.lines[3].text, "deploy error (SCH): missing");
    }
}
