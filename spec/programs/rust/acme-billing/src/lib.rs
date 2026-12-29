//! acme-billing: an invoice and billing service on Perennial. The HTTP handlers, the worker and
//! the tests use this library.

// language rule: a test in tests/ reaches only a library target, so the modules live here, and
// the worker binary (main.rs) uses this library.
pub mod api;
pub mod app;
pub mod clients;
pub mod schedules;
pub mod shared;

pub mod tasks {
    pub mod payments;
    pub mod reconcile;
}

pub mod workflows {
    pub mod invoice_lifecycle;
    pub mod nightly_reconcile;
}
