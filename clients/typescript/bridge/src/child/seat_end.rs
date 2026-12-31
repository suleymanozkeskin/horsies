//! The three ends of a `SHARED_THREAD` child that the seats of the package ask
//! for.
//!
//! - [`end_at_seat_loss`]: the thread of a seat worker ended or failed while
//!   it held a run. The child ends with the core's code `SEAT_LOST` (85), and
//!   the core's blame rule of a lost child applies to its runs.
//! - [`end_at_seat_defect`]: the seat protocol broke while a seat held a run
//!   (an unreadable message, a message outside the protocol, a failed post, a
//!   failed read of the attempt). The child ends with the core's code
//!   `CORE_STOPPED` (80): a defect of Perennial, which blames no run.
//! - [`end_at_seat_setup_refused`]: the child cannot start a seat worker at
//!   all (no load target, an option text that cannot be read). The child
//!   ends before it is ready with the core's code `BAD_ARGUMENTS` (73).
//!
//! Each writes one line to stderr, then ends the process through the immediate
//! exit of a JavaScript child ([`child_process_exit`]): the drain of Rust's
//! standard output and standard error, then `_exit`. No exit handler of Node
//! or Bun runs while other seat workers still run bodies, so the process ends
//! by its code and never by a signal. The line goes to stderr directly, not
//! through the log bridge, which can still hold records when the process ends.
//!
//! The worker reads the code in the exit facts of each run that the child
//! held, by the core's one reading of the exit of a lost child.

use napi_derive::napi;
use perennial_core::frame_protocol::ChildExitCode;
use perennial_core::telemetry::logs::write_line;

use crate::child::exit::child_process_exit;

/// The line of the end of a lost seat: the cause and the code. Pure.
fn seat_loss_line(cause: &str) -> String {
    format!(
        "perennial child: {cause}; the child process ends with exit code {} (SEAT_LOST) so that its \
         runs end as lost",
        ChildExitCode::SeatLost.code(),
    )
}

/// The line of the end at a defect of the seat protocol: the cause and the
/// code. Pure.
fn seat_defect_line(cause: &str) -> String {
    format!(
        "perennial child: {cause}; the child process ends with exit code {} (CORE_STOPPED): a \
         defect of the seat protocol ended its runs, and no run is blamed",
        ChildExitCode::CoreStopped.code(),
    )
}

/// The line of the end of a child whose seats cannot start: the cause and the
/// code. Pure.
fn seat_setup_refused_line(cause: &str) -> String {
    format!(
        "perennial child: {cause}; the child process ends before it is ready with exit code {} \
         (BAD_ARGUMENTS) because it declares thread tasks and cannot start their seats",
        ChildExitCode::BadArguments.code(),
    )
}

/// Write `line` to stderr, then end the process with `code` through the
/// immediate exit. Does not return.
fn end_child_with(line: &str, code: ChildExitCode) -> ! {
    // A closed stderr loses the line; the process ends with its code either way.
    let _written = write_line(&mut std::io::stderr(), line.to_owned());
    child_process_exit().end(code.code())
}

/// End this child process because a seat was lost while the child held runs:
/// one stderr line with `cause`, then the exit with code 85. Does not return.
/// Only the main thread of a `SHARED_THREAD` child calls it.
#[napi(ts_return_type = "never")]
#[allow(
    clippy::needless_pass_by_value,
    reason = "napi-rs passes the arguments of a JavaScript call by value"
)]
pub fn end_at_seat_loss(cause: String) {
    end_child_with(&seat_loss_line(&cause), ChildExitCode::SeatLost)
}

/// End this child process because the seat protocol broke while a seat held a
/// run: one stderr line with `cause`, then the exit with code 80. Does not
/// return. Only the main thread of a `SHARED_THREAD` child calls it.
#[napi(ts_return_type = "never")]
#[allow(
    clippy::needless_pass_by_value,
    reason = "napi-rs passes the arguments of a JavaScript call by value"
)]
pub fn end_at_seat_defect(cause: String) {
    end_child_with(&seat_defect_line(&cause), ChildExitCode::CoreStopped)
}

/// End this child process before it is ready because its seats cannot start:
/// one stderr line with `cause`, then the exit with code 73. Does not return.
/// Only the boot of a `SHARED_THREAD` child that declares thread tasks calls it.
#[napi(ts_return_type = "never")]
#[allow(
    clippy::needless_pass_by_value,
    reason = "napi-rs passes the arguments of a JavaScript call by value"
)]
pub fn end_at_seat_setup_refused(cause: String) {
    end_child_with(
        &seat_setup_refused_line(&cause),
        ChildExitCode::BadArguments,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_seat_loss_line_names_the_cause_and_the_code_85() {
        let line = seat_loss_line("the seat worker ended with exit code 9");

        assert!(
            line.contains("the seat worker ended with exit code 9"),
            "{line}"
        );
        assert!(line.contains("exit code 85 (SEAT_LOST)"), "{line}");
    }

    #[test]
    fn the_seat_defect_line_names_the_cause_and_the_code_80() {
        let line = seat_defect_line("the seat worker sent an unreadable message");

        assert!(
            line.contains("the seat worker sent an unreadable message"),
            "{line}"
        );
        assert!(line.contains("exit code 80 (CORE_STOPPED)"), "{line}");
    }

    #[test]
    fn the_setup_line_names_the_cause_and_the_code_73() {
        let line = seat_setup_refused_line("the child has no script argument");

        assert!(line.contains("the child has no script argument"), "{line}");
        assert!(line.contains("exit code 73 (BAD_ARGUMENTS)"), "{line}");
    }
}
