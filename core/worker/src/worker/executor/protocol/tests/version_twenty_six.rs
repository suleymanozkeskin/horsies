//! The content that version 26 adds to the connection settings of the init frame: when the pool of
//! the child closes an idle connection, and the statement log setting.

use super::*;
use perennial_core_model::manifest::PoolIdleClose;

const NEVER_CLOSED: &str = r#""pool_idle_close":{"kind":"never"},"#;
const LOG_OFF: &str = r#","statement_log":"off""#;

/// An init frame whose connection settings have the member `idle_close` in its place, with its comma,
/// and end with `statement_log`.
fn init_bytes(idle_close: &str, statement_log: &str) -> Vec<u8> {
    init_bytes_with_connection(&format!(
        concat!(
            r#"{{"tcp_keepalives":{{"kind":"off"}},"tcp_user_timeout":{{"kind":"system_default"}},"#,
            r#"{}"server_sessions":{{"kind":"kept"}}{}}}"#,
        ),
        idle_close, statement_log
    ))
}

/// The connection settings of the init frame `bytes`.
fn connection_of(bytes: &[u8]) -> ChildConnection {
    match decode_parent_bytes(bytes) {
        Ok(ParentFrame::Init(init)) => init.database.expect("the frame has a database").connection,
        other => panic!("expected the init frame, got {other:?}"),
    }
}

#[test]
fn the_init_frame_gives_the_child_the_idle_close_of_the_worker() {
    for (text, setting) in [
        (NEVER_CLOSED, PoolIdleClose::Never),
        (
            r#""pool_idle_close":{"kind":"after","microseconds":90000000},"#,
            PoolIdleClose::after_micros(90_000_000),
        ),
    ] {
        let connection = connection_of(&init_bytes(text, LOG_OFF));
        assert_eq!(connection.pool_idle_close, setting);
    }
}

#[test]
fn an_init_frame_without_a_known_idle_close_is_refused() {
    assert_eq!(
        malformed_parent(&init_bytes("", LOG_OFF)),
        MalformedFrame::MissingField {
            field: "database.connection.pool_idle_close".to_owned(),
        },
    );
    let refused = malformed_parent(&init_bytes(
        r#""pool_idle_close":{"kind":"later"},"#,
        LOG_OFF,
    ));
    assert!(
        refused
            .to_string()
            .contains("database.connection.pool_idle_close"),
        "{refused}"
    );
}

#[test]
fn the_init_frame_gives_the_child_the_statement_log_of_the_worker() {
    for (text, setting) in [
        (r#","statement_log":"info""#, StatementLog::Info),
        (LOG_OFF, StatementLog::Off),
    ] {
        let connection = connection_of(&init_bytes(NEVER_CLOSED, text));
        assert_eq!(connection.statement_log, setting);
    }
}

#[test]
fn an_init_frame_without_a_known_statement_log_is_refused() {
    assert_eq!(
        malformed_parent(&init_bytes(NEVER_CLOSED, "")),
        MalformedFrame::MissingField {
            field: "database.connection.statement_log".to_owned(),
        },
    );
    let refused = malformed_parent(&init_bytes(NEVER_CLOSED, r#","statement_log":"debug""#));
    assert!(
        refused
            .to_string()
            .contains("database.connection.statement_log"),
        "{refused}"
    );
}
