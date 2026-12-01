use horsies::{task, KeyHorizon, TaskError};

#[task("receipt", idempotency_key_horizon = KeyHorizon::from_days(7))]
async fn receipt(_: ()) -> Result<String, TaskError<std::convert::Infallible>> {
    Ok("ok".into())
}

#[horsies::blocking_task("ledger", idempotency_key_horizon = KeyHorizon::from_hours(36))]
fn ledger(_: ()) -> Result<String, TaskError<std::convert::Infallible>> {
    Ok("ok".into())
}

fn main() {
    let _ = receipt::register as fn(&mut horsies::Horsies) -> _;
    let _ = ledger::register as fn(&mut horsies::Horsies) -> _;
}
