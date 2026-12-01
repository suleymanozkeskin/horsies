use horsies::{task, KeyHorizon, TaskError};

#[task("receipt", idempotency_key_horizon = KeyHorizon::from_days(1826))]
async fn receipt(_: ()) -> Result<String, TaskError<std::convert::Infallible>> {
    Ok("ok".into())
}

fn main() {
    let _ = receipt::register as fn(&mut horsies::Horsies) -> _;
}
