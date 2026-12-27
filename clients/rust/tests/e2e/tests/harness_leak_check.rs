//! The leak check of the scenario harness: it must see every child process of a worker, from the start of the child.

use std::path::Path;
use std::time::Duration;

use perennial_e2e::harness::{WORKER_BOOT_BOUND, Workers, wait_until};

/// The worker of this test starts one child in a session of its own, as the core starts a task child, and then ends at
/// once. The child would run longer than the test.
const LEAVE_A_CHILD: &str = "
import pathlib, subprocess, sys
child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)'], start_new_session=True)
pathlib.Path(sys.argv[1]).write_text(str(child.pid), encoding='utf-8')
";

#[tokio::test]
async fn a_child_that_outlives_its_worker_is_a_leak_when_no_read_of_the_tree_saw_it() {
    let folder = std::env::temp_dir().join(format!(
        "perennial-leak-check-{}",
        uuid::Uuid::new_v4().simple()
    ));
    std::fs::create_dir(&folder).expect("the folder of the test");
    let child_file = folder.join("child");
    let child_argument = child_file.to_str().expect("a UTF-8 path");
    let mut workers = Workers::new(
        Path::new("no-worker-binary").to_owned(),
        "postgresql://no-database".to_owned(),
        folder.clone(),
    );
    let worker = workers
        .start_program(
            "leaves-a-child",
            Path::new("python3"),
            &["-c", LEAVE_A_CHILD, child_argument],
            &[],
        )
        .expect("the worker starts");
    let ended = async || match workers.get(worker).alive() {
        Ok(true) => None,
        Ok(false) => Some(()),
        Err(error) => panic!("poll the worker: {error}"),
    };
    wait_until(ended, WORKER_BOOT_BOUND, "the end of the worker").await;
    let process = workers.get(worker);
    let child: u32 = std::fs::read_to_string(&child_file)
        .unwrap_or_else(|error| panic!("the child file: {error}: {}", process.log_tail()))
        .parse()
        .expect("a process id");

    let seen_before = process.children_seen().clone();
    let leaked = process.leaked_children_after(Duration::ZERO);
    let target = libc::pid_t::try_from(child).expect("a process id");
    // SAFETY: `kill` reads its two integer arguments only; the process is the child that this test started.
    let killed = unsafe { libc::kill(target, libc::SIGKILL) };
    assert_eq!(killed, 0, "kill the child {child}");
    assert!(
        seen_before.is_empty(),
        "a read of the tree saw the child: the test shows nothing"
    );
    assert_eq!(
        leaked.expect("the process table"),
        [child],
        "the leak check did not see the child that the worker left"
    );

    let after = process.leaked_children().expect("the process table");
    assert!(after.is_empty(), "the killed child still runs: {after:?}");
    std::fs::remove_dir_all(&folder).expect("the folder of the test goes");
}
