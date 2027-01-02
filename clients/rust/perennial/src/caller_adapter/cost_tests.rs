//! Exact counts of what a statement in a caller's transaction costs in this client: the allocations of its parameter
//! texts, and the round trips of the `tokio-postgres` adapter.

use chrono::{DateTime, Utc};
use perennial_core::db::{ParameterType, TypedStatement};
use perennial_core::operations::caller::{CallerStatement, StatementValue};

use super::{pg_bytea_array_text, pg_bytea_text, pg_timestamptz_text, prepare_sql_and_params};
use crate::value_path_tests::allocations::measured;

const PAYLOAD_BYTES: usize = 64 * 1024;

static WRITE_TWO: TypedStatement = TypedStatement::new(
    "adapter_test_write_two",
    "SELECT $1::text, $2::bytea",
    &[ParameterType::Text, ParameterType::Bytea],
);

#[test]
fn a_bytea_text_is_one_allocation_of_its_exact_size() {
    let bytes = vec![0xA7_u8; PAYLOAD_BYTES];
    let (text, heap) = measured(|| pg_bytea_text(&bytes));
    assert_eq!(heap.allocations, 1);
    assert_eq!(heap.allocated_bytes, (2 + 2 * PAYLOAD_BYTES) as u64);
    assert!(text.starts_with("\\xa7a7"));
}

#[test]
fn a_bytea_array_text_is_one_allocation_of_its_exact_size() {
    let items = vec![vec![0x01_u8, 0xFF], Vec::new(), vec![0x5C]];
    let (text, heap) = measured(|| pg_bytea_array_text(&items));
    assert_eq!(text, r#"{"\\x01ff","\\x","\\x5c"}"#);
    assert_eq!(heap.allocations, 1);
    assert_eq!(heap.allocated_bytes, text.len() as u64);
    assert_eq!(pg_bytea_array_text::<Vec<u8>>(&[]), "{}");
}

#[test]
fn a_statement_with_no_null_value_borrows_its_text_and_its_text_values() {
    let statement = CallerStatement::new(
        &WRITE_TWO,
        vec![
            StatementValue::Text("t".repeat(PAYLOAD_BYTES)),
            StatementValue::Bytea(vec![1; PAYLOAD_BYTES]),
        ],
        &[],
    )
    .expect("the values have the types of the statement");
    let StatementValue::Text(given) = &statement.parameters()[0] else {
        panic!("the first value is a text");
    };

    let ((sql, params), heap) = measured(|| prepare_sql_and_params(&statement));

    assert_eq!(sql.as_ptr(), statement.sql().as_ptr());
    assert_eq!(params[0].as_ptr(), given.as_ptr());
    // The two lists and the text of the bytes.
    assert_eq!(heap.allocations, 3);
}

/// The server rounds a text with more than six digits, so the text is cut to the microseconds, as a binary value is.
#[test]
fn an_instant_goes_to_the_server_cut_to_its_microseconds() {
    let at: DateTime<Utc> = "2026-01-02T03:04:05.123456999Z"
        .parse()
        .expect("an instant");
    assert_eq!(pg_timestamptz_text(&at), "2026-01-02T03:04:05.123456+00:00");
}

#[cfg(feature = "tokio-postgres")]
mod round_trips {
    use std::io;
    use std::pin::Pin;
    use std::sync::{Arc, Mutex};
    use std::task::{Context, Poll};

    use perennial_test_support::database::TestDatabase;
    use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
    use tokio::net::TcpStream;
    use tokio_postgres::config::Host;

    use crate::client::CallerConnection;

    /// A connection to the server that keeps the bytes that the client sent.
    struct RecordedStream {
        server: TcpStream,
        sent: Arc<Mutex<Vec<u8>>>,
    }

    impl AsyncRead for RecordedStream {
        fn poll_read(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            out: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            Pin::new(&mut self.server).poll_read(cx, out)
        }
    }

    impl AsyncWrite for RecordedStream {
        fn poll_write(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            bytes: &[u8],
        ) -> Poll<io::Result<usize>> {
            let written = Pin::new(&mut self.server).poll_write(cx, bytes);
            if let Poll::Ready(Ok(count)) = &written {
                self.sent
                    .lock()
                    .expect("the sent bytes")
                    .extend_from_slice(&bytes[..*count]);
            }
            written
        }

        fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Pin::new(&mut self.server).poll_flush(cx)
        }

        fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Pin::new(&mut self.server).poll_shutdown(cx)
        }
    }

    /// The kinds of the messages of `sent`: each is one kind byte, a length of four bytes that counts itself, and a body.
    fn message_kinds(sent: &[u8]) -> String {
        let mut kinds = String::new();
        let mut rest = sent;
        while let [kind, a, b, c, d, ..] = rest {
            kinds.push(char::from(*kind));
            let length = u32::from_be_bytes([*a, *b, *c, *d]) as usize;
            rest = &rest[1 + length..];
        }
        kinds
    }

    async fn recorded_client(
        database: &TestDatabase,
    ) -> (tokio_postgres::Client, Arc<Mutex<Vec<u8>>>) {
        let config: tokio_postgres::Config = database.url().parse().expect("the test url");
        let [Host::Tcp(host)] = config.get_hosts() else {
            panic!("the test server has one TCP host");
        };
        let port = config.get_ports().first().copied().unwrap_or(5432);
        let sent = Arc::new(Mutex::new(Vec::new()));
        let stream = RecordedStream {
            server: TcpStream::connect((host.as_str(), port))
                .await
                .expect("reach the test server"),
            sent: Arc::clone(&sent),
        };
        let (client, connection) = config
            .connect_raw(stream, tokio_postgres::NoTls)
            .await
            .expect("connect");
        tokio::spawn(connection);
        (client, sent)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_statement_of_the_tokio_postgres_adapter_is_one_round_trip() {
        let database = TestDatabase::create().await;
        let (mut client, sent) = recorded_client(&database).await;
        let mut transaction = client.transaction().await.expect("begin");
        let _created = CallerConnection::execute(
            &mut transaction,
            "CREATE TEMPORARY TABLE kept (id int8, data bytea, items bytea[], at timestamptz)",
            &[],
        )
        .await
        .expect("create the table");
        sent.lock().expect("the sent bytes").clear();

        let values = [
            "7",
            "\\x00ff",
            r#"{"\\x01","\\x"}"#,
            "2026-01-02T03:04:05.123456+00:00",
        ];
        let inserted = CallerConnection::execute(
            &mut transaction,
            "INSERT INTO kept (id, data, items, at) VALUES ($1, $2, $3, $4)",
            &values,
        )
        .await
        .expect("insert the row");
        let rows = CallerConnection::query(
            &mut transaction,
            "SELECT id, data, items, at FROM kept WHERE id = $1",
            &["7"],
        )
        .await
        .expect("read the row");

        // Parse, Bind, Describe, Execute and Sync of each statement, sent together: no prepare and no close of one.
        assert_eq!(
            message_kinds(&sent.lock().expect("the sent bytes")),
            "PBDESPBDES"
        );
        assert_eq!(inserted, 1);
        let expected: Vec<Option<String>> =
            values.iter().map(|text| Some((*text).to_owned())).collect();
        assert_eq!(rows, vec![expected]);
    }
}
