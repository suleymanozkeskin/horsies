use super::*;

#[test]
fn a_plain_app_codec_gives_the_no_value_codec_and_a_codec_gives_itself() {
    let plain = value_codec_of(&AppCodec::PlainValues);
    let own: Arc<dyn ValueCodec> = Arc::new(NoValueCodec);
    let given = value_codec_of(&AppCodec::Codec(Arc::clone(&own)));

    assert!(Arc::ptr_eq(&given, &own));
    assert!(!Arc::ptr_eq(&plain, &own));
}

#[test]
fn a_stage_cell_starts_not_connected_and_close_takes_the_stage_once() {
    let cell = StageCell::new();
    assert!(!cell.is_closed());

    assert!(matches!(cell.take_for_close(), ClientStage::NotConnected));
    assert!(cell.is_closed());
    assert!(matches!(cell.take_for_close(), ClientStage::Closed));
}

/// An attempt that ends gives the stage back only when the stage still holds
/// it: a later attempt keeps its place.
#[tokio::test]
async fn the_end_of_an_attempt_gives_back_the_stage_of_this_attempt_alone() {
    let stage = Arc::new(StageCell::new());
    let (_earlier, earlier_result) = watch::channel(ConnectResult::Pending);
    let (_later, later_result) = watch::channel(ConnectResult::Pending);
    *stage.lock() = ClientStage::Connecting(ConnectAttempt {
        stop: CancellationToken::new(),
        task: tokio::spawn(std::future::pending::<AttemptEnd>()),
        result: later_result.clone(),
    });

    drop(RunningAttempt {
        stage: Arc::clone(&stage),
        result: earlier_result,
    });
    assert!(matches!(&*stage.lock(), ClientStage::Connecting(_)));

    drop(RunningAttempt {
        stage: Arc::clone(&stage),
        result: later_result,
    });
    assert!(matches!(&*stage.lock(), ClientStage::NotConnected));
}

#[test]
fn a_wait_of_zero_keeps_the_connect_bound_and_a_longer_wait_shortens_it() {
    assert_eq!(
        ConnectWait::of_wait(Duration::ZERO),
        ConnectWait::ForConnectBound
    );
    let length = Duration::from_millis(250);
    assert_eq!(ConnectWait::of_wait(length), ConnectWait::UpTo(length));
}
