//! The line watch, pure: the meaning of each stored stage for a worker,
//! the forward-only state, and the stop that the first request asks for.

use super::*;

fn line(value: i32) -> ReleaseLine {
    ReleaseLine::from_stored(value).unwrap()
}

/// The worker line of the cases.
const OWN: i32 = 2;

#[test]
fn each_stored_stage_means_its_watch_for_a_worker_of_the_line() {
    let own = line(OWN);
    let cases = [
        (LineStage::Settled { line: line(2) }, LineWatch::AtOwnLine),
        (
            LineStage::AdvanceRequested {
                from: line(2),
                to: line(3),
            },
            LineWatch::AdvanceRequested { to: line(3) },
        ),
        (
            LineStage::Migrating {
                from: line(2),
                to: line(3),
            },
            LineWatch::AdvancedWhileRunning {
                stored: LineStage::Migrating {
                    from: line(2),
                    to: line(3),
                },
            },
        ),
        (
            LineStage::Settled { line: line(3) },
            LineWatch::AdvancedWhileRunning {
                stored: LineStage::Settled { line: line(3) },
            },
        ),
        (
            LineStage::AdvanceRequested {
                from: line(3),
                to: line(4),
            },
            LineWatch::AdvancedWhileRunning {
                stored: LineStage::AdvanceRequested {
                    from: line(3),
                    to: line(4),
                },
            },
        ),
        (
            LineStage::Migrating {
                from: line(3),
                to: line(4),
            },
            LineWatch::AdvancedWhileRunning {
                stored: LineStage::Migrating {
                    from: line(3),
                    to: line(4),
                },
            },
        ),
        (
            LineStage::NotSettled,
            LineWatch::NotAdmitted {
                stored: LineStage::NotSettled,
            },
        ),
        (
            LineStage::Settled { line: line(1) },
            LineWatch::NotAdmitted {
                stored: LineStage::Settled { line: line(1) },
            },
        ),
        (
            LineStage::AdvanceRequested {
                from: line(1),
                to: line(2),
            },
            LineWatch::NotAdmitted {
                stored: LineStage::AdvanceRequested {
                    from: line(1),
                    to: line(2),
                },
            },
        ),
        (
            LineStage::Migrating {
                from: line(1),
                to: line(2),
            },
            LineWatch::NotAdmitted {
                stored: LineStage::Migrating {
                    from: line(1),
                    to: line(2),
                },
            },
        ),
    ];
    for (stage, watch) in cases {
        assert_eq!(line_watch(stage, own), watch, "{stage:?}");
    }
}

#[test]
fn the_seen_state_moves_only_forward() {
    let to = line(3);
    let past = LineStage::Settled { line: line(3) };
    let requested = LineWatch::AdvanceRequested { to };
    let advanced = LineWatch::AdvancedWhileRunning { stored: past };
    let at_own = LineWatch::AtOwnLine;
    let moved_back = LineWatch::NotAdmitted {
        stored: LineStage::NotSettled,
    };
    let draining = LineSeen::Draining { to };
    let not_admitted = LineSeen::NotAdmitted {
        stored: LineStage::NotSettled,
    };
    let failed = LineSeen::AdvancedWhileRunning { stored: past };

    assert_eq!(seen_after(LineSeen::AtOwnLine, at_own), LineSeen::AtOwnLine);
    assert_eq!(seen_after(LineSeen::AtOwnLine, moved_back), not_admitted);
    assert_eq!(seen_after(LineSeen::AtOwnLine, requested), draining);
    assert_eq!(seen_after(LineSeen::AtOwnLine, advanced), failed);
    // A withdraw during the drain does not undo the stop.
    assert_eq!(seen_after(draining, at_own), draining);
    assert_eq!(
        seen_after(draining, LineWatch::AdvanceRequested { to: line(4) }),
        draining
    );
    assert_eq!(seen_after(draining, moved_back), draining);
    assert_eq!(seen_after(draining, advanced), failed);
    // A line that moved back keeps its stop over a later read.
    for watch in [at_own, requested, moved_back] {
        assert_eq!(seen_after(not_admitted, watch), not_admitted, "{watch:?}");
    }
    assert_eq!(seen_after(not_admitted, advanced), failed);
    for watch in [at_own, requested, moved_back] {
        assert_eq!(seen_after(failed, watch), failed, "{watch:?}");
    }
}

/// The first read of a request from the worker's line asks for the stop of
/// the worker; a read of the settled line after it (a withdraw) keeps the
/// drain.
#[test]
fn a_request_from_the_worker_line_asks_for_the_stop_once_and_stays() {
    let stop = tokio_util::sync::CancellationToken::new();
    let watcher = LineWatcher::new(line(OWN), stop.clone());
    watcher.note(LineStage::Settled { line: line(2) });
    assert_eq!(watcher.seen(), LineSeen::AtOwnLine);
    assert!(!stop.is_cancelled());

    watcher.note(LineStage::AdvanceRequested {
        from: line(2),
        to: line(3),
    });
    assert_eq!(watcher.seen(), LineSeen::Draining { to: line(3) });
    assert!(stop.is_cancelled());

    watcher.note(LineStage::Settled { line: line(2) });
    assert_eq!(watcher.seen(), LineSeen::Draining { to: line(3) });
}

/// A line that does not admit the worker (no settled line, a line below
/// it, an advance from a line below it) asks for the stop of the worker at
/// the first such read; the first stage is kept over later reads, also over
/// a request of the worker's own line.
#[test]
fn a_line_that_does_not_admit_the_worker_asks_for_the_stop_and_stays() {
    for first in [
        LineStage::NotSettled,
        LineStage::Settled { line: line(1) },
        LineStage::AdvanceRequested {
            from: line(1),
            to: line(2),
        },
    ] {
        let stop = tokio_util::sync::CancellationToken::new();
        let watcher = LineWatcher::new(line(OWN), stop.clone());

        watcher.note(first);
        assert_eq!(
            watcher.seen(),
            LineSeen::NotAdmitted { stored: first },
            "{first:?}"
        );
        assert!(stop.is_cancelled(), "{first:?}");

        watcher.note(LineStage::Settled { line: line(OWN) });
        watcher.note(LineStage::AdvanceRequested {
            from: line(OWN),
            to: line(3),
        });
        assert_eq!(
            watcher.seen(),
            LineSeen::NotAdmitted { stored: first },
            "{first:?}"
        );
    }
}

/// A database that moved past the line is kept, also over a later read of
/// a request: the watchdog fails closed.
#[test]
fn a_move_past_the_worker_line_is_kept() {
    let stop = tokio_util::sync::CancellationToken::new();
    let watcher = LineWatcher::new(line(OWN), stop.clone());
    let migrating = LineStage::Migrating {
        from: line(2),
        to: line(3),
    };
    watcher.note(migrating);
    watcher.note(LineStage::AdvanceRequested {
        from: line(2),
        to: line(3),
    });
    assert_eq!(
        watcher.seen(),
        LineSeen::AdvancedWhileRunning { stored: migrating }
    );
    // The fail-closed exit needs no stop: the watchdog ends the process.
    assert!(!stop.is_cancelled());
}

#[test]
fn the_superseded_exit_code_is_82_and_no_other_exit_code_of_the_worker() {
    assert_eq!(RELEASE_LINE_SUPERSEDED_EXIT_CODE, 82);
    assert_ne!(
        RELEASE_LINE_SUPERSEDED_EXIT_CODE,
        crate::worker::liveness::LIVENESS_LOCK_LOST_EXIT_CODE
    );
    assert_ne!(
        RELEASE_LINE_SUPERSEDED_EXIT_CODE,
        crate::worker::runner_beats::RUNNER_HEARTBEAT_LOST_EXIT_CODE
    );
    for code in crate::worker::executor::protocol::ChildExitCode::ALL {
        assert_ne!(code.code(), RELEASE_LINE_SUPERSEDED_EXIT_CODE, "{code:?}");
    }
}
