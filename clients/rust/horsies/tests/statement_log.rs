//! The SQL statement log setting: a client whose `Database` sets `log_statements(true)` writes one INFO event per
//! core statement on the `horsies.sql` logger; the default setting writes none.

use std::sync::{Arc, Mutex, PoisonError};

use horsies::{
    Client, Config, Database, Definitions, TestRuntime, TestRuntimeReason, TestSettings,
};

const PSQL: &str = "/Applications/Postgres.app/Contents/Versions/18/bin/psql";

struct ScratchDatabase {
    admin_url: String,
    name: String,
    url: String,
}

impl ScratchDatabase {
    fn create(suffix: &str) -> ScratchDatabase {
        let admin_url = std::env::var("HORSIES_TEST_DATABASE_URL")
            .expect("HORSIES_TEST_DATABASE_URL must be set");
        let prefix = std::env::var("HORSIES_TEST_DATABASE_PREFIX")
            .unwrap_or_else(|_| "horsies_api_".to_owned());
        let name = format!("{prefix}{suffix}");
        let (server, _) = admin_url
            .rsplit_once('/')
            .expect("the URL ends with a database name");
        let scratch = ScratchDatabase {
            url: format!("{server}/{name}"),
            admin_url,
            name,
        };
        scratch.statement(&format!("DROP DATABASE IF EXISTS {}", scratch.name));
        scratch.statement(&format!("CREATE DATABASE {}", scratch.name));
        scratch
    }

    fn statement(&self, sql: &str) {
        let status = std::process::Command::new(PSQL)
            .args([self.admin_url.as_str(), "-v", "ON_ERROR_STOP=1", "-qc", sql])
            .status()
            .expect("psql starts");
        assert!(status.success(), "{sql} failed");
    }
}

impl Drop for ScratchDatabase {
    fn drop(&mut self) {
        self.statement(&format!("DROP DATABASE IF EXISTS {}", self.name));
    }
}

type Captured = Arc<Mutex<Vec<String>>>;

struct StatementLogCapture {
    statements: Captured,
}

impl tracing::Subscriber for StatementLogCapture {
    fn register_callsite(
        &self,
        _metadata: &'static tracing::Metadata<'static>,
    ) -> tracing::subscriber::Interest {
        tracing::subscriber::Interest::sometimes()
    }

    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        metadata.is_event()
            && metadata.target() == "horsies.sql"
            && *metadata.level() <= tracing::Level::INFO
    }

    fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        #[derive(Default)]
        struct Text {
            message: String,
            statement: String,
        }

        impl tracing::field::Visit for Text {
            fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
                if field.name() == "statement" {
                    self.statement = value.to_owned();
                }
            }

            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                if field.name() == "message" {
                    self.message = format!("{value:?}");
                }
            }
        }

        let mut text = Text::default();
        event.record(&mut text);
        if !text.message.is_empty() {
            self.statements
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(format!("{}: {}", text.statement, text.message));
        }
    }

    fn enter(&self, _span: &tracing::span::Id) {}

    fn exit(&self, _span: &tracing::span::Id) {}
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn log_statements_logs_sql_on_the_horsies_sql_logger_and_the_default_logs_none() {
    let database = ScratchDatabase::create("stmt_log");
    let statements: Captured = Arc::default();
    tracing::subscriber::set_global_default(StatementLogCapture {
        statements: Arc::clone(&statements),
    })
    .expect("the statement log capture installs");

    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        Definitions::new(),
        TestSettings::new(database.url.clone()),
        async |_rt| {
            let loud = Client::create(
                Definitions::new(),
                Config::new(Database::new(database.url.clone()).log_statements(true)),
            )
            .expect("the loud client checks");
            let _ = loud.ops().database_time().await;
            let _ = loud.close().await;
            let captured = statements
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone();
            assert!(!captured.is_empty(), "the statement log is on");
            assert!(
                captured
                    .iter()
                    .any(|line| line.to_ascii_uppercase().contains("SELECT")),
                "{captured:?}"
            );
            statements
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clear();

            let quiet = Client::create(
                Definitions::new(),
                Config::new(Database::new(database.url.clone())),
            )
            .expect("the quiet client checks");
            let _ = quiet.ops().database_time().await;
            let _ = quiet.close().await;
            assert!(
                statements
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .is_empty()
            );
            Ok(())
        },
    )
    .await;
    scope.expect("the runtime closes");
}
