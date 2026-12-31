//! `prctl` of this process (Linux): the one call of this crate to the C
//! function.

use std::io;

/// The value of the three `prctl` arguments after the value of an option
/// that reads only one.
const UNUSED_ARGUMENT: libc::c_ulong = 0;

/// Set one attribute of this process that takes one `unsigned long`:
/// `prctl(option, value, 0, 0, 0)`.
///
/// The C function is variadic, and the C library can read all four
/// `unsigned long` arguments after the option for every option (musl does).
/// A call with fewer arguments is undefined behaviour, so every call passes
/// all four.
///
/// Async-signal-safe: one system call, no allocation, no lock. A forked
/// child can call it before `exec`.
///
/// Errors: the `io::Error` of the errno that `prctl` set, for example
/// `EINVAL` for an option or a value that the kernel does not know.
pub(crate) fn set_process_attribute(option: libc::c_int, value: libc::c_ulong) -> io::Result<()> {
    // SAFETY: prctl with integer arguments only: the option, then the four
    // `unsigned long` values that the C library reads.
    let result = unsafe {
        libc::prctl(
            option,
            value,
            UNUSED_ARGUMENT,
            UNUSED_ARGUMENT,
            UNUSED_ARGUMENT,
        )
    };
    match result {
        -1 => Err(io::Error::last_os_error()),
        _ => Ok(()),
    }
}

/// `SIGKILL` to this process when the thread that forked it ends:
/// `PR_SET_PDEATHSIG`. Async-signal-safe, as [`set_process_attribute`].
///
/// Errors: the `io::Error` of `prctl`.
pub(crate) fn die_with_parent() -> io::Result<()> {
    set_process_attribute(libc::PR_SET_PDEATHSIG, libc::SIGKILL as libc::c_ulong)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The death signal of the parent: 0 means none. This test process has
    /// none, so a set of 0 changes nothing.
    #[test]
    fn an_attribute_that_the_kernel_takes_is_set() {
        set_process_attribute(libc::PR_SET_PDEATHSIG, 0).expect("the kernel takes signal 0");

        let mut signal: libc::c_int = -1;
        // SAFETY: PR_GET_PDEATHSIG writes one int to the live local `signal`.
        let result = unsafe {
            libc::prctl(
                libc::PR_GET_PDEATHSIG,
                std::ptr::from_mut(&mut signal),
                UNUSED_ARGUMENT,
                UNUSED_ARGUMENT,
                UNUSED_ARGUMENT,
            )
        };
        assert_eq!((result, signal), (0, 0));
    }

    #[test]
    fn an_option_that_the_kernel_does_not_know_names_its_errno() {
        let error = set_process_attribute(-1, 0).expect_err("no option -1");
        assert_eq!(error.raw_os_error(), Some(libc::EINVAL));
    }
}
