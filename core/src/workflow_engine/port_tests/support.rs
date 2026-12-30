//! Live PostgreSQL 18.2 test harness driving the 0.9.0 graph wake-up engine
//! strictly through production broker, claim, terminalization, and read APIs.
//!
//! The harness gives its calls as boxed futures. A debug build keeps a slot for
//! each future in the frame of the function that awaits it, so a long test over
//! unboxed calls would fill the stack of its thread.

use perennial_core_model::core::declarations::TaskKind;
