//! The end of a test whose runtime still holds a login that never goes on.

use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_postgres::config::Host;

use super::{connect, server_url, with_database, TestDatabase};

/// The longest that the shutdown takes. Test tuning: well above the bound of the drop
/// (2 s), and below the `authentication_timeout` of the servers of the workflows (15 s).
const SHUTDOWN_BOUND: Duration = Duration::from_secs(10);
/// The longest until the database is gone after the shutdown closed the socket.
const GONE_BOUND: Duration = Duration::from_secs(30);

/// The answer of a server to the first message of a login, whose code says what it asks for.
const AUTHENTICATION_ANSWER: u8 = b'R';
/// The code of an answer that asks for nothing: the server trusts the address.
const NOTHING_ASKED: u32 = 0;

/// A connection to `database` that sent the first message of its login, and what the server
/// asks for. The server process waits for the next message.
async fn login_that_stops(database: &str) -> (TcpStream, u32) {
    let config: tokio_postgres::Config = server_url().parse().expect("the server URL");
    let host = match config.get_hosts().first() {
        Some(Host::Tcp(host)) => host.clone(),
        other => panic!("the test server has a TCP address, not {other:?}"),
    };
    let port = config.get_ports().first().copied().unwrap_or(5432);
    let mut socket = TcpStream::connect((host.as_str(), port))
        .await
        .expect("connect to the test server");
    let mut body = 196_608_u32.to_be_bytes().to_vec();
    for text in [
        "user",
        config.get_user().unwrap_or("postgres"),
        "database",
        database,
        "",
    ] {
        body.extend_from_slice(text.as_bytes());
        body.push(0);
    }
    let length = u32::try_from(body.len() + 4).expect("a short message");
    socket.write_all(&length.to_be_bytes()).await.expect("send");
    socket.write_all(&body).await.expect("send");
    let mut answer = [0_u8; 9];
    let _read = socket.read_exact(&mut answer).await.expect("the answer");
    assert_eq!(answer[0], AUTHENTICATION_ANSWER, "{answer:?}");
    let asked = u32::from_be_bytes([answer[5], answer[6], answer[7], answer[8]]);
    if config.get_password().is_some() {
        assert_ne!(asked, NOTHING_ASKED, "the server asks for the password");
    }
    (socket, asked)
}

/// A login that stands still holds back every `DROP DATABASE` of the server. The shutdown of
/// the runtime that holds its socket goes on after a short time, which ends the login, and the
/// database goes then. On a server that asks for no password the login does not stand
/// still, so there the test proves only the drop.
#[test]
fn a_runtime_that_holds_a_login_ends_soon_and_its_database_goes() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a runtime");
    let name = runtime.block_on(async {
        let database = crate::test_support::installed_database().await;
        let (socket, _asked) = login_that_stops(database.name()).await;
        drop(tokio::spawn(async move {
            let _held = socket;
            std::future::pending::<()>().await;
        }));
        tokio::task::yield_now().await;
        database.name().to_owned()
    });
    let started = Instant::now();
    drop(runtime);
    assert!(
        started.elapsed() < SHUTDOWN_BOUND,
        "{:?}",
        started.elapsed()
    );

    let after = tokio::runtime::Runtime::new().expect("a runtime");
    after.block_on(async {
        let admin = connect(&with_database(&server_url(), "postgres")).await;
        let gone = tokio::time::timeout(GONE_BOUND, async {
            while admin
                .query_opt("SELECT 1 FROM pg_database WHERE datname = $1", &[&name])
                .await
                .expect("read the databases")
                .is_some()
            {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        });
        gone.await.expect("the database goes");
    });
}
