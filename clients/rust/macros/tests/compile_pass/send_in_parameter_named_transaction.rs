// A task parameter named `transaction` binds apart from the transaction
// parameter of the generated `send_in` helpers, as a parameter named `app`
// binds apart from their app parameter.
use std::future::Future;

use horsies::rerun::{CallerRow, CallerStatement};
use horsies::{
    task, AppConfig, AppDatabase, AppDatabases, AppTransaction, CallerTransaction, Horsies,
    SqlStateOf, TaskError, TaskSendOptions,
};

#[task("transaction_parameter")]
async fn transaction_parameter(
    transaction: String,
) -> Result<usize, TaskError<std::convert::Infallible>> {
    Ok(transaction.len())
}

/// A caller's transaction that runs nothing: the futures below are built
/// and dropped unpolled.
struct NoStatement;

#[derive(Debug)]
struct NotRun;

impl std::fmt::Display for NotRun {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("no statement runs here")
    }
}

impl std::error::Error for NotRun {}

impl CallerTransaction for NoStatement {
    type Error = NotRun;

    fn query_one(
        &mut self,
        _statement: &CallerStatement,
    ) -> impl Future<Output = Result<CallerRow, NotRun>> + Send {
        async { Err(NotRun) }
    }

    fn sql_state(_error: &NotRun) -> SqlStateOf {
        SqlStateOf::NotADatabaseError
    }
}

fn main() {
    let Ok(app_databases) = AppDatabases::new([("core", AppDatabase::same_as_horsies_database())])
    else {
        return;
    };
    let Ok(horsies_app) = Horsies::new(AppConfig {
        app_databases,
        ..AppConfig::from_database_url(
            "postgresql://localhost/horsies",
            horsies::OutageTolerance::none(),
            horsies::KeyHorizon::from_days(1).expect("one day is a key horizon"),
        )
    }) else {
        return;
    };
    let Ok(core) = horsies_app.app_database("core") else {
        return;
    };
    let mut caller = NoStatement;
    let mut in_transaction = AppTransaction::new(&mut caller, &core);
    drop(transaction_parameter::send_in(
        &horsies_app,
        &mut in_transaction,
        "billing".to_owned(),
    ));
    drop(
        transaction_parameter::with_options(TaskSendOptions::new()).send_in(
            &horsies_app,
            &mut in_transaction,
            "billing".to_owned(),
        ),
    );
    let _field = transaction_parameter::fields::transaction();
}
