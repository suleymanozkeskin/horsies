//! The child test of this crate: the workers of its tests start this test binary
//! again as their child.

use perennial_core_worker::worker::from_manifest::test_child::serve_as_core_test_child;

/// Its name is what a worker looks for in the binary.
#[test]
fn the_core_test_child_serves_its_worker_in_child_mode() {
    serve_as_core_test_child();
}
