//! One core per process: the runtime shape, the process id stamp, the stop
//! signal, the panic rule, the count of Node-API environments, the
//! main-thread rule, the environment cleanup hook, and the two ends of a
//! worker process.
//! Loading the addon and calling a pure function start nothing.

pub mod environment;
pub mod panic_rule;
pub mod runtime;
pub mod worker_end;
