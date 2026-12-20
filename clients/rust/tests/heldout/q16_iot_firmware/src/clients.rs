use super::domain::{
    DeltaCompressInput, DeltaCompressOutput, FirmwareSignInput, FirmwareSignOutput,
    TelemetryPingOutput,
};

#[derive(Debug, Clone)]
pub enum FleetClientError {
    GatewayUnavailable(String),
    HsmUnavailable(String),
    InvalidFirmwareImage(String),
}

pub struct FleetGatewayClient;

impl FleetGatewayClient {
    pub fn connect() -> Self {
        Self
    }

    pub async fn ack_device_ping(
        &self,
        device_id: &str,
        firmware_version: &str,
        operation_key: &str,
    ) -> Result<TelemetryPingOutput, FleetClientError> {
        let _ = (firmware_version, operation_key);
        Ok(TelemetryPingOutput {
            device_id: device_id.to_string(),
            acknowledged: true,
        })
    }
}

pub struct NativeSigningLibrary;

impl NativeSigningLibrary {
    pub fn load() -> Self {
        Self
    }

    /// Calls into the native C crypto library using the attempt's operation_key alone.
    pub fn sign_image(
        &self,
        input: &FirmwareSignInput,
        operation_key: &str,
    ) -> Result<FirmwareSignOutput, FleetClientError> {
        let _ = (&input.image_sha256, &input.hardware_model);
        Ok(FirmwareSignOutput {
            release_id: input.release_id.clone(),
            signature_hex: format!("sig:{operation_key}"),
        })
    }
}

pub struct FirmwareDeltaCompressor;

impl FirmwareDeltaCompressor {
    pub fn connect() -> Self {
        Self
    }

    pub async fn build_delta(
        &self,
        input: &DeltaCompressInput,
        operation_key: &str,
    ) -> Result<DeltaCompressOutput, FleetClientError> {
        let _ = (&input.from_version, &input.to_version);
        Ok(DeltaCompressOutput {
            release_id: input.release_id.clone(),
            delta_uri: format!(
                "s3://firmware-deltas/{}/{operation_key}.bin",
                input.release_id
            ),
            compressed_bytes: 0,
        })
    }
}
