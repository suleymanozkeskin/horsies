//! The refusal that a failed login gives.

use crate::client_calls::refusal_of::database::connect_error_failure;
use perennial_core_db::db::{
    open_connection, parse_connection_url, ConnectError, ConnectFailure, ConnectPlan,
    ConnectPurpose, ConnectionEnvironment, Transience,
};
use perennial_core_model::catalog::{DeployCode, TransientCode};
use perennial_core_model::core::call_name::CallName;
use perennial_core_model::core::call_site::{CallSite, LostReplyRepair, StatementAccess};
use perennial_core_model::core::config::socket::DEFAULT_SOCKET_SETTINGS;
use perennial_core_model::refusal::failure::Failure;
use perennial_core_model::refusal::kind::RefusalKind;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use std::{io, thread};

/// The bound of one read of the fake server.
const SERVER_READ_BOUND: Duration = Duration::from_secs(10);

/// The longest startup message that the fake server reads.
const STARTUP_MAXIMUM_BYTES: usize = 1024;

/// What the fake server does after the startup message.
#[derive(Clone, Copy)]
enum ServerAnswer {
    /// `AuthenticationCleartextPassword`.
    AsksForCleartextPassword,
    /// `AuthenticationSASL` with one mechanism that the driver does not have.
    OffersUnsupportedSasl,
    /// `AuthenticationOk`, with no channel binding.
    AcceptsWithoutLogin,
    /// Closes the connection.
    Closes,
}

impl ServerAnswer {
    fn bytes(self) -> Vec<u8> {
        let body: &[u8] = match self {
            Self::AsksForCleartextPassword => &[0, 0, 0, 3],
            Self::OffersUnsupportedSasl => b"\x00\x00\x00\x0aSCRAM-SHA-999\x00\x00",
            Self::AcceptsWithoutLogin => &[0, 0, 0, 0],
            Self::Closes => return Vec::new(),
        };
        let length = u32::try_from(body.len() + 4).expect("a short message");
        [b"R".as_slice(), &length.to_be_bytes(), body].concat()
    }
}

/// Reads the startup message, writes `answer`, and waits until the client
/// closes (except for [`ServerAnswer::Closes`], which closes at once).
fn serve_one(mut stream: TcpStream, answer: ServerAnswer) -> io::Result<()> {
    stream.set_read_timeout(Some(SERVER_READ_BOUND))?;
    let mut length = [0_u8; 4];
    stream.read_exact(&mut length)?;
    let length = usize::try_from(u32::from_be_bytes(length)).expect("a length");
    assert!(length <= STARTUP_MAXIMUM_BYTES, "startup of {length} bytes");
    let mut startup = vec![0_u8; length.saturating_sub(4)];
    stream.read_exact(&mut startup)?;
    match answer {
        ServerAnswer::Closes => Ok(()),
        ServerAnswer::AsksForCleartextPassword
        | ServerAnswer::OffersUnsupportedSasl
        | ServerAnswer::AcceptsWithoutLogin => {
            stream.write_all(&answer.bytes())?;
            let mut rest = Vec::new();
            stream.read_to_end(&mut rest).map(|_| ())
        }
    }
}

/// The failure of one connection to a fake server that gives `answer`, with
/// the URL `postgresql://{userinfo}@127.0.0.1:{port}/jobs?sslmode=disable` and
/// `parameters`, and no password from the environment or a password file.
async fn failure_of(answer: ServerAnswer, userinfo: &str, parameters: &str) -> ConnectError {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind the fake server");
    let port = listener.local_addr().expect("the address").port();
    let server = thread::spawn(move || {
        let (stream, _) = listener.accept().expect("the client connects");
        serve_one(stream, answer)
    });
    let environment = ConnectionEnvironment::isolated();
    let url = format!("postgresql://{userinfo}@127.0.0.1:{port}/jobs?sslmode=disable{parameters}");
    let settings = parse_connection_url(&url, &environment).expect("a valid URL");
    let plan = ConnectPlan::load(
        &settings,
        &environment,
        &DEFAULT_SOCKET_SETTINGS,
        ConnectPurpose::Writes,
    )
    .expect("the plan loads");
    let error = open_connection(&plan)
        .await
        .err()
        .expect("the fake server never opens a session");
    server
        .join()
        .expect("the server thread")
        .expect("the server reads and writes");
    error
}

fn refusal_kind(error: &ConnectError) -> RefusalKind {
    let site = CallSite {
        call: CallName::Send,
        access: StatementAccess::ReadOnly,
        lost_reply: LostReplyRepair::ReadOnly,
    };
    match connect_error_failure(error, &site) {
        Failure::Refused { kind, .. } => kind,
        Failure::Defect(defect) => panic!("expected a refusal, met {defect:?}"),
    }
}

/// The text names the host and the database of the URL, and no password.
fn assert_names_the_url(error: &ConnectError) {
    let text = error.to_string();
    assert!(text.contains("@127.0.0.1:"), "{text}");
    assert!(text.contains("/jobs"), "{text}");
    assert!(!text.contains("s3cret"), "{text}");
}

#[tokio::test]
async fn a_server_that_asks_for_a_password_the_connection_lacks_is_a_missing_password() {
    let error = failure_of(ServerAnswer::AsksForCleartextPassword, "alice", "").await;

    assert!(
        matches!(error.cause, ConnectFailure::PasswordMissing(_)),
        "{error:?}"
    );
    assert_eq!(error.transience(), Transience::Permanent);
    assert_eq!(
        refusal_kind(&error),
        RefusalKind::Deploy(DeployCode::DatabasePasswordMissing)
    );
    assert_names_the_url(&error);
}

#[tokio::test]
async fn a_login_method_that_the_driver_lacks_is_a_login_that_the_client_cannot_complete() {
    let error = failure_of(ServerAnswer::OffersUnsupportedSasl, "alice:s3cret", "").await;

    assert!(
        matches!(error.cause, ConnectFailure::AuthenticationFailedInClient(_)),
        "{error:?}"
    );
    assert_eq!(error.transience(), Transience::Permanent);
    assert_eq!(
        refusal_kind(&error),
        RefusalKind::Deploy(DeployCode::DatabaseAuthenticationFailedInClient)
    );
    assert_names_the_url(&error);
    // The detail holds the kind of the driver error, not its cause.
    let text = error.to_string();
    assert!(text.contains("(authentication error)"), "{text}");
    assert!(!text.contains("SASL mechanism"), "{text}");
}

#[tokio::test]
async fn a_required_channel_binding_that_the_server_does_not_use_is_a_login_failure() {
    let error = failure_of(
        ServerAnswer::AcceptsWithoutLogin,
        "alice:s3cret",
        "&channel_binding=require",
    )
    .await;

    assert!(
        matches!(error.cause, ConnectFailure::AuthenticationFailedInClient(_)),
        "{error:?}"
    );
    assert_eq!(error.transience(), Transience::Permanent);
    assert_eq!(
        refusal_kind(&error),
        RefusalKind::Deploy(DeployCode::DatabaseAuthenticationFailedInClient)
    );
}

#[tokio::test]
async fn a_server_that_closes_during_the_login_is_a_transient_transport_failure() {
    let error = failure_of(ServerAnswer::Closes, "alice", "").await;

    assert!(
        matches!(error.cause, ConnectFailure::TransportFailed(_)),
        "{error:?}"
    );
    assert_eq!(error.transience(), Transience::Transient);
    assert_eq!(
        refusal_kind(&error),
        RefusalKind::Transient(TransientCode::DatabaseUnreachable)
    );
}

/// A file of `core/tests/fixtures/tls`.
fn tls_fixture(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../tests/fixtures/tls")
        .join(name)
}

/// The TLS side of a server with the certificate for `pg.test`.
fn tls_server() -> rustls::ServerConnection {
    let chain = CertificateDer::pem_file_iter(tls_fixture("server.pem"))
        .expect("the certificate file")
        .collect::<Result<Vec<_>, _>>()
        .expect("the certificate");
    let key = PrivateKeyDer::from_pem_file(tls_fixture("server.key")).expect("the key");
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let config = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .expect("the protocol versions")
        .with_no_client_auth()
        .with_single_cert(chain, key)
        .expect("the certificate and its key");
    rustls::ServerConnection::new(Arc::new(config)).expect("a TLS session")
}

/// Takes one `SSLRequest`, makes the handshake, and closes the connection.
fn serve_one_tls(mut stream: TcpStream) -> io::Result<()> {
    stream.set_read_timeout(Some(SERVER_READ_BOUND))?;
    let mut request = [0_u8; 8];
    stream.read_exact(&mut request)?;
    stream.write_all(b"S")?;
    let mut session = tls_server();
    // A client that refuses the certificate ends the handshake with an alert, which is an error here.
    let _handshake = session.complete_io(&mut stream);
    Ok(())
}

/// The failure of one connection with `sslmode` to the TLS server on
/// `127.0.0.1`, when the client trusts the authority in `trusted`.
async fn tls_failure_of(sslmode: &str, trusted: &str) -> ConnectError {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind the TLS server");
    let port = listener.local_addr().expect("the address").port();
    let server = thread::spawn(move || {
        let (stream, _) = listener.accept().expect("the client connects");
        serve_one_tls(stream)
    });
    let environment = ConnectionEnvironment::isolated();
    let authority = tls_fixture(trusted);
    let url = format!(
        "postgresql://alice:s3cret@127.0.0.1:{port}/jobs?sslmode={sslmode}&sslrootcert={}",
        authority.display()
    );
    let settings = parse_connection_url(&url, &environment).expect("a valid URL");
    let plan = ConnectPlan::load(
        &settings,
        &environment,
        &DEFAULT_SOCKET_SETTINGS,
        ConnectPurpose::Writes,
    )
    .expect("the plan loads");
    let error = open_connection(&plan)
        .await
        .err()
        .expect("the TLS server never opens a session");
    server
        .join()
        .expect("the server thread")
        .expect("the server reads and writes");
    error
}

#[tokio::test]
async fn a_certificate_for_another_host_name_is_a_refused_certificate() {
    let error = tls_failure_of("verify-full", "authority.pem").await;

    assert_refused_certificate(&error);
}

#[tokio::test]
async fn a_certificate_of_an_unknown_authority_is_a_refused_certificate() {
    let error = tls_failure_of("verify-ca", "other_authority.pem").await;

    assert_refused_certificate(&error);
}

#[tokio::test]
async fn a_server_with_an_accepted_certificate_that_closes_is_a_transient_transport_failure() {
    let error = tls_failure_of("verify-ca", "authority.pem").await;

    assert!(
        matches!(error.cause, ConnectFailure::TransportFailed(_)),
        "{error:?}"
    );
    assert_eq!(
        refusal_kind(&error),
        RefusalKind::Transient(TransientCode::DatabaseUnreachable)
    );
}

fn assert_refused_certificate(error: &ConnectError) {
    assert!(
        matches!(error.cause, ConnectFailure::ServerCertificateRefused(_)),
        "{error:?}"
    );
    assert_eq!(error.transience(), Transience::Permanent);
    assert_eq!(
        refusal_kind(error),
        RefusalKind::Deploy(DeployCode::DatabaseServerCertificateRefused)
    );
    assert_names_the_url(error);
}
