use super::*;

#[test]
fn exactly_the_six_creating_calls_create_runs() {
    let creating: Vec<CallName> = CallName::ALL
        .into_iter()
        .filter(|call| run_creation_of(*call) == RunCreation::CreatesRuns)
        .collect();
    assert_eq!(
        creating,
        vec![
            CallName::Send,
            CallName::SendBatch,
            CallName::Start,
            CallName::StartBatch,
            CallName::SignalOrStart,
            CallName::Rerun,
        ]
    );
}
