use std::time::Duration;

use perennial::blocking;
use perennial::{
    Attempt, AttemptStop, BlockingTask, BlockingTaskSpec, Execution, OnStopRequest,
    PROCESS_LOSS_CODES, PerennialError, Queue, Retention, Retry, Task, TaskSpec,
};
use serde::{Deserialize, Serialize};

use super::clients::{
    FirmwareDeltaCompressor, FleetClientError, FleetGatewayClient, NativeSigningLibrary,
};
use super::domain::{
    DeltaCompressInput, DeltaCompressOutput, FirmwareSignInput, FirmwareSignOutput,
    TelemetryPingInput, TelemetryPingOutput,
};

pub const FAST_FLEET_QUEUE: Queue = Queue::new("iot.fast_telemetry", 10);
pub const NATIVE_SIGNING_QUEUE: Queue = Queue::new("iot.native_signing", 30);
pub const DELTA_COMPRESS_QUEUE: Queue = Queue::new("iot.delta_compress", 40);

#[derive(Debug, Clone, Serialize, Deserialize, PerennialError)]
pub enum TelemetryError {
    #[perennial(code = "GATEWAY_UNAVAILABLE")]
    GatewayUnavailable { message: String },
}

#[derive(Debug, Clone, Serialize, Deserialize, PerennialError)]
pub enum SigningError {
    #[perennial(code = "HSM_UNAVAILABLE")]
    HsmUnavailable { message: String },
    #[perennial(code = "INVALID_FIRMWARE_IMAGE")]
    InvalidFirmwareImage { detail: String },
}

#[derive(Debug, Clone, Serialize, Deserialize, PerennialError)]
pub enum DeltaError {
    #[perennial(code = "STORAGE_UNAVAILABLE")]
    StorageUnavailable { message: String },
    #[perennial(code = "INVALID_FIRMWARE_IMAGE")]
    InvalidFirmwareImage { detail: String },
}

fn telemetry_error(err: FleetClientError) -> TelemetryError {
    match err {
        FleetClientError::GatewayUnavailable(message)
        | FleetClientError::HsmUnavailable(message)
        | FleetClientError::InvalidFirmwareImage(message) => {
            TelemetryError::GatewayUnavailable { message }
        }
    }
}

fn signing_error(err: FleetClientError) -> SigningError {
    match err {
        FleetClientError::HsmUnavailable(message)
        | FleetClientError::GatewayUnavailable(message) => SigningError::HsmUnavailable { message },
        FleetClientError::InvalidFirmwareImage(detail) => {
            SigningError::InvalidFirmwareImage { detail }
        }
    }
}

fn delta_error(err: FleetClientError) -> DeltaError {
    match err {
        FleetClientError::GatewayUnavailable(message)
        | FleetClientError::HsmUnavailable(message) => DeltaError::StorageUnavailable { message },
        FleetClientError::InvalidFirmwareImage(detail) => {
            DeltaError::InvalidFirmwareImage { detail }
        }
    }
}

/// Fast I/O-bound fleet task running on shared async seats.
pub struct SendTelemetryPing;

#[perennial::task]
impl Task for SendTelemetryPing {
    const NAME: &'static str = "iot.send_telemetry_ping";
    type Input = TelemetryPingInput;
    type Output = TelemetryPingOutput;
    type Error = TelemetryError;

    fn spec() -> TaskSpec<Self> {
        let retry = Retry::exponential(4, Duration::from_secs(2), Duration::from_secs(30))
            .jitter_pct(20)
            .on(TelemetryError::GATEWAY_UNAVAILABLE)
            .on_built_in(PROCESS_LOSS_CODES);
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
            .queue(FAST_FLEET_QUEUE)
            .retry(retry)
            .retention(Retention::days(14))
            .cancel_grace(Duration::from_secs(10))
    }

    async fn run(
        attempt: Attempt,
        input: Self::Input,
    ) -> Result<Self::Output, AttemptStop<Self::Error>> {
        let gateway = FleetGatewayClient::connect();
        gateway
            .ack_device_ping(
                &input.device_id,
                &input.firmware_version,
                attempt.operation_key(),
            )
            .await
            .map_err(|err| AttemptStop::Failed(telemetry_error(err)))
    }
}

/// Native FFI signing task running in its own isolated child process per attempt.
/// Retries ONLY on external HSM unavailability or external process loss (`PROCESS_LOSS_CODES`).
/// Explicitly omits `BuiltInCode::AttemptCrashedItsChildProcess` so a native segfault does not
/// retry unless the policy opts into it.
pub struct SignFirmwareNative;

#[perennial::task]
impl BlockingTask for SignFirmwareNative {
    const NAME: &'static str = "iot.sign_firmware_native";
    type Input = FirmwareSignInput;
    type Output = FirmwareSignOutput;
    type Error = SigningError;

    fn spec() -> BlockingTaskSpec<Self> {
        let retry = Retry::fixed(3, Duration::from_secs(15))
            .on(SigningError::HSM_UNAVAILABLE)
            .on_built_in(PROCESS_LOSS_CODES);
        BlockingTaskSpec::new(Execution::Isolated, Duration::from_secs(180))
            .queue(NATIVE_SIGNING_QUEUE)
            .retry(retry)
            .retention(Retention::days(90))
            .cancel_grace(Duration::from_secs(30))
            .on_stop_request(OnStopRequest::KillAfterGrace)
    }

    fn run(
        attempt: blocking::Attempt,
        input: Self::Input,
    ) -> Result<Self::Output, AttemptStop<Self::Error>> {
        let signer = NativeSigningLibrary::load();
        signer
            .sign_image(&input, attempt.operation_key())
            .map_err(|err| AttemptStop::Failed(signing_error(err)))
    }
}

/// Task migrated from shared-async to isolated execution.
/// Runs already sent before the deploy keep their original shared-async route until finished;
/// newly sent runs use the isolated route declared here.
pub struct CompressFirmwareDelta;

#[perennial::task]
impl Task for CompressFirmwareDelta {
    const NAME: &'static str = "iot.compress_firmware_delta";
    type Input = DeltaCompressInput;
    type Output = DeltaCompressOutput;
    type Error = DeltaError;

    fn spec() -> TaskSpec<Self> {
        let retry = Retry::exponential(3, Duration::from_secs(10), Duration::from_secs(90))
            .jitter_pct(20)
            .on(DeltaError::STORAGE_UNAVAILABLE)
            .on_built_in(PROCESS_LOSS_CODES);
        TaskSpec::new(Execution::Isolated, Duration::from_secs(300))
            .queue(DELTA_COMPRESS_QUEUE)
            .retry(retry)
            .retention(Retention::days(30))
            .cancel_grace(Duration::from_secs(30))
            .on_stop_request(OnStopRequest::KillAfterGrace)
    }

    async fn run(
        attempt: Attempt,
        input: Self::Input,
    ) -> Result<Self::Output, AttemptStop<Self::Error>> {
        let compressor = FirmwareDeltaCompressor::connect();
        compressor
            .build_delta(&input, attempt.operation_key())
            .await
            .map_err(|err| AttemptStop::Failed(delta_error(err)))
    }
}
