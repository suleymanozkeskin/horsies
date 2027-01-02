//! No dispatch path has a default priority of its own.

#[test]
fn no_dispatch_path_holds_its_own_default_priority() {
    for (path, source) in [
        ("durable/graph_steps.rs", include_str!("graph_steps.rs")),
        ("durable/frontier.rs", include_str!("frontier.rs")),
    ] {
        assert!(
            !source.contains("unwrap_or(50)") && !source.contains("queue_priority_or_default"),
            "{path} holds a literal default queue priority"
        );
    }
}
