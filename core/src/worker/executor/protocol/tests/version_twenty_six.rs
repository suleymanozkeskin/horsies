//! The content that version 26 adds: the statement log setting of the init frame.

use super::*;

/// An init frame whose connection settings end with `statement_log`.
fn init_bytes(statement_log: &str) -> Vec<u8> {
    init_bytes_with_connection(&format!(
        concat!(
            r#"{{"tcp_keepalives":{{"kind":"off"}},"tcp_user_timeout":{{"kind":"system_default"}},"#,
            r#""server_sessions":{{"kind":"kept"}}{}}}"#,
        ),
        statement_log
    ))
}

#[test]
fn the_init_frame_gives_the_child_the_statement_log_of_the_worker() {
    for (text, setting) in [
        (r#","statement_log":"info""#, StatementLog::Info),
        (r#","statement_log":"off""#, StatementLog::Off),
    ] {
        match decode_parent_bytes(&init_bytes(text)) {
            Ok(ParentFrame::Init(init)) => assert_eq!(
                init.database
                    .expect("the frame has a database")
                    .connection
                    .statement_log,
                setting
            ),
            other => panic!("expected the init frame, got {other:?}"),
        }
    }
}

#[test]
fn an_init_frame_without_a_known_statement_log_is_refused() {
    assert_eq!(
        malformed_parent(&init_bytes("")),
        MalformedFrame::MissingField {
            field: "database.connection.statement_log".to_owned(),
        },
    );
    let refused = malformed_parent(&init_bytes(r#","statement_log":"debug""#));
    assert!(
        refused
            .to_string()
            .contains("database.connection.statement_log"),
        "{refused}"
    );
}
