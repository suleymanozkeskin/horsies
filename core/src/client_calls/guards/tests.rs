//! One test for each guard, in the order that the guards run, and for the
//! calls that pass them.

use super::*;
use crate::client_calls::callback_mark::with_host_callback_mark;

fn quiet_facts() -> GuardFacts {
    GuardFacts {
        process: ProcessRole::RunsNoTaskBodies,
        thread: ThreadRole::Other,
        runtime: RuntimeOnThread::NoRuntime,
        callback: HostCallbackOnThread::NotRunning,
    }
}

#[test]
fn a_call_in_a_task_child_process_is_the_app_inside_worker_child_defect() {
    let facts = GuardFacts {
        process: ProcessRole::RunsTaskBodies,
        ..quiet_facts()
    };
    for form in [
        CallForm::Async,
        CallForm::Blocking(HostLoopOnThread::NoLoop),
    ] {
        assert_eq!(
            check_call_guards(facts, form),
            Err(DefectCause::AppCallInsideWorkerChildProcess)
        );
    }
}

#[test]
fn a_blocking_call_where_the_host_loop_runs_is_the_blocking_on_event_loop_defect() {
    let facts = quiet_facts();
    assert_eq!(
        check_call_guards(facts, CallForm::Blocking(HostLoopOnThread::LoopRuns)),
        Err(DefectCause::BlockingClientOnEventLoop)
    );
}

#[test]
fn a_blocking_call_on_a_runtime_thread_that_is_no_blocking_body_is_the_blocking_on_event_loop_defect(
) {
    let facts = GuardFacts {
        runtime: RuntimeOnThread::Current,
        thread: ThreadRole::Other,
        ..quiet_facts()
    };
    assert_eq!(
        check_call_guards(facts, CallForm::Blocking(HostLoopOnThread::NoLoop)),
        Err(DefectCause::BlockingClientOnEventLoop)
    );
}

#[test]
fn a_blocking_call_on_the_own_runtime_of_the_client_passes_on_a_runtime_thread() {
    let facts = GuardFacts {
        runtime: RuntimeOnThread::Current,
        thread: ThreadRole::Other,
        ..quiet_facts()
    };
    assert_eq!(
        check_call_guards(facts, CallForm::Blocking(HostLoopOnThread::NoLoop)),
        Err(DefectCause::BlockingClientOnEventLoop),
        "the calling thread of the client is checked before it enters its runtime"
    );
    assert_eq!(
        check_call_guards(facts, CallForm::BlockingOnOwnRuntime),
        Ok(())
    );
}

#[test]
fn a_blocking_call_on_the_own_runtime_still_meets_the_process_and_callback_guards() {
    let in_child = GuardFacts {
        process: ProcessRole::RunsTaskBodies,
        runtime: RuntimeOnThread::Current,
        ..quiet_facts()
    };
    assert_eq!(
        check_call_guards(in_child, CallForm::BlockingOnOwnRuntime),
        Err(DefectCause::AppCallInsideWorkerChildProcess)
    );
    let in_callback = GuardFacts {
        callback: HostCallbackOnThread::Running,
        runtime: RuntimeOnThread::Current,
        ..quiet_facts()
    };
    assert_eq!(
        check_call_guards(in_callback, CallForm::BlockingOnOwnRuntime),
        Err(DefectCause::ClientCallInsideHostCallback)
    );
}

#[test]
fn a_blocking_call_in_a_blocking_task_body_passes() {
    let facts = GuardFacts {
        runtime: RuntimeOnThread::Current,
        thread: ThreadRole::BlockingTaskBody,
        ..quiet_facts()
    };
    assert_eq!(
        check_call_guards(facts, CallForm::Blocking(HostLoopOnThread::NoLoop)),
        Ok(())
    );
}

#[test]
fn a_blocking_call_with_no_runtime_and_no_host_loop_passes() {
    assert_eq!(
        check_call_guards(quiet_facts(), CallForm::Blocking(HostLoopOnThread::NoLoop)),
        Ok(())
    );
}

#[test]
fn an_async_call_on_a_runtime_thread_passes() {
    let facts = GuardFacts {
        runtime: RuntimeOnThread::Current,
        ..quiet_facts()
    };
    assert_eq!(check_call_guards(facts, CallForm::Async), Ok(()));
}

#[test]
fn a_call_inside_a_host_callback_is_the_client_call_inside_host_callback_defect() {
    let facts = GuardFacts {
        callback: HostCallbackOnThread::Running,
        ..quiet_facts()
    };
    for form in [
        CallForm::Async,
        CallForm::Blocking(HostLoopOnThread::NoLoop),
    ] {
        assert_eq!(
            check_call_guards(facts, form),
            Err(DefectCause::ClientCallInsideHostCallback)
        );
    }
}

#[test]
fn the_task_child_guard_comes_before_the_blocking_guard_and_the_callback_guard() {
    let facts = GuardFacts {
        process: ProcessRole::RunsTaskBodies,
        thread: ThreadRole::Other,
        runtime: RuntimeOnThread::Current,
        callback: HostCallbackOnThread::Running,
    };
    assert_eq!(
        check_call_guards(facts, CallForm::Blocking(HostLoopOnThread::LoopRuns)),
        Err(DefectCause::AppCallInsideWorkerChildProcess)
    );
    let facts = GuardFacts {
        process: ProcessRole::RunsNoTaskBodies,
        ..facts
    };
    assert_eq!(
        check_call_guards(facts, CallForm::Blocking(HostLoopOnThread::LoopRuns)),
        Err(DefectCause::BlockingClientOnEventLoop)
    );
}

#[test]
fn the_facts_of_the_calling_thread_read_the_host_callback_mark_and_the_runtime() {
    assert_eq!(
        GuardFacts::of_calling_thread().callback,
        HostCallbackOnThread::NotRunning
    );
    assert_eq!(
        GuardFacts::of_calling_thread().runtime,
        RuntimeOnThread::NoRuntime
    );
    with_host_callback_mark(|| {
        assert_eq!(
            GuardFacts::of_calling_thread().callback,
            HostCallbackOnThread::Running
        );
    });
}

#[tokio::test]
async fn the_facts_of_a_runtime_thread_say_that_a_runtime_is_current() {
    assert_eq!(
        GuardFacts::of_calling_thread().runtime,
        RuntimeOnThread::Current
    );
}
