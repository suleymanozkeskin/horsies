//! Stand-in for `tokio` (no crates.io on this machine). Only `cargo check` runs, so no body runs.

#[cfg(feature = "macros")]
pub use tokio_macros::{main, test};

pub mod runtime {
    use std::future::Future;

    /// Builds a runtime.
    pub struct Builder {
        _private: (),
    }

    impl Builder {
        #[cfg(feature = "rt-multi-thread")]
        pub fn new_multi_thread() -> Builder {
            unimplemented!("stand-in: only cargo check runs")
        }

        pub fn new_current_thread() -> Builder {
            unimplemented!("stand-in: only cargo check runs")
        }

        pub fn enable_all(&mut self) -> &mut Builder {
            unimplemented!("stand-in: only cargo check runs")
        }

        pub fn build(&mut self) -> std::io::Result<Runtime> {
            unimplemented!("stand-in: only cargo check runs")
        }
    }

    /// A runtime that runs one future to its end.
    pub struct Runtime {
        _private: (),
    }

    impl Runtime {
        pub fn block_on<F: Future>(&self, future: F) -> F::Output {
            let _ = future;
            unimplemented!("stand-in: only cargo check runs")
        }
    }
}
