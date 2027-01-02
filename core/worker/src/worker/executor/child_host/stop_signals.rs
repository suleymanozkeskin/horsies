//! A child does not end at the signals that stop its worker.
//!
//! A supervisor can send its stop signal to every process of the worker
//! (systemd with `KillMode=control-group`, its default). The worker then
//! drains: it decides how long the work of a child goes on, and it ends the
//! child. A child that ended at the signal itself would end that work.
//!
//! The worker ends a child with `SIGKILL`, and a child ends itself when its
//! worker is gone; both go on to work.

use std::io;

/// The signals that stop a worker.
const STOP_SIGNALS: [libc::c_int; 2] = [libc::SIGINT, libc::SIGTERM];

/// Gives each stop signal that still has its default action a handler that
/// does nothing.
///
/// A signal for which the host program or its user has a handler already, or
/// which is ignored, stays as it is. A handler, unlike an ignored signal,
/// ends with `exec`: a subprocess of a task body has the default action again.
///
/// Errors: the system refused to read or to set an action. The signals before
/// that one have their handler.
pub(super) fn keep_running_at_stop_signals() -> io::Result<()> {
    for signal in STOP_SIGNALS {
        if action_of(signal)?.sa_sigaction == libc::SIG_DFL {
            do_nothing_at(signal)?;
        }
    }
    Ok(())
}

extern "C" fn do_nothing(_signal: libc::c_int) {}

fn action_of(signal: libc::c_int) -> io::Result<libc::sigaction> {
    // SAFETY: `sigaction` is a C struct of integers, a set of bits and an
    // optional function pointer, for which zero bytes are a valid value.
    let mut action: libc::sigaction = unsafe { std::mem::zeroed() };
    // SAFETY: a null new action only reads; `action` is a valid place for the
    // old one.
    match unsafe { libc::sigaction(signal, std::ptr::null(), &raw mut action) } {
        0 => Ok(action),
        _ => Err(io::Error::last_os_error()),
    }
}

fn do_nothing_at(signal: libc::c_int) -> io::Result<()> {
    let handler: extern "C" fn(libc::c_int) = do_nothing;
    // SAFETY: as in `action_of`.
    let mut action: libc::sigaction = unsafe { std::mem::zeroed() };
    action.sa_sigaction = handler as libc::sighandler_t;
    // A blocking system call of a task body goes on after the signal.
    action.sa_flags = libc::SA_RESTART;
    // SAFETY: `action` is valid, and its handler touches nothing, so it is
    // safe at any point of the process.
    match unsafe { libc::sigaction(signal, &raw const action, std::ptr::null_mut()) } {
        0 => Ok(()),
        _ => Err(io::Error::last_os_error()),
    }
}

#[cfg(test)]
mod tests {
    use std::os::unix::process::ExitStatusExt;
    use std::process::Command;

    use super::*;

    /// Set in the process that the test starts: the signals act on a whole
    /// process, and the other tests of this binary share this one.
    const IN_ITS_OWN_PROCESS: &str = "PERENNIAL_TEST_STOP_SIGNALS";

    extern "C" fn of_the_program(_signal: libc::c_int) {}

    fn raise(signal: libc::c_int) {
        // SAFETY: raise takes an integer; the signal has a handler here.
        assert_eq!(unsafe { libc::raise(signal) }, 0);
    }

    #[test]
    fn a_child_outlives_the_stop_signals_its_subprocess_does_not_and_a_handler_of_the_program_stays(
    ) {
        if std::env::var_os(IN_ITS_OWN_PROCESS).is_none() {
            let name = std::thread::current().name().map(str::to_owned);
            let status = Command::new(std::env::current_exe().expect("the test binary"))
                .args(["--exact", &name.expect("the name of this test")])
                .env(IN_ITS_OWN_PROCESS, "1")
                .status()
                .expect("run the test in its own process");
            assert!(status.success(), "{status}");
            return;
        }
        // The program has a handler for SIGINT before the child host starts.
        let of_the_program: extern "C" fn(libc::c_int) = of_the_program;
        // SAFETY: the handler touches nothing.
        let _before = unsafe { libc::signal(libc::SIGINT, of_the_program as libc::sighandler_t) };

        keep_running_at_stop_signals().expect("set the handlers");

        raise(libc::SIGTERM);
        raise(libc::SIGINT);
        let kept = action_of(libc::SIGINT).expect("read the action");
        assert_eq!(kept.sa_sigaction, of_the_program as libc::sighandler_t);
        let subprocess = Command::new("sh")
            .args(["-c", "kill -TERM $$; exit 0"])
            .status()
            .expect("run a subprocess");
        assert_eq!(subprocess.signal(), Some(libc::SIGTERM), "{subprocess}");
    }
}
