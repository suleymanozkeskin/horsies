use crate::domain::{
    CarrierBooking, CarrierBookingInput, CustomsClearance, CustomsClearanceInput,
    HubDispatchInput, HubDispatchReceipt,
};

#[derive(Debug, Clone)]
pub enum LogisticsClientError {
    PartnerUnavailable(String),
    ShipmentRejected(String),
}

pub struct CustomsBrokerClient;

impl CustomsBrokerClient {
    pub fn connect() -> Self {
        Self
    }

    pub async fn clear_shipment(
        &self,
        input: &CustomsClearanceInput,
        operation_key: &str,
    ) -> Result<CustomsClearance, LogisticsClientError> {
        let _ = (&input.origin_country, &input.destination_country);
        Ok(CustomsClearance {
            declaration_id: format!("decl:{operation_key}"),
            tariff_code: "HS-8471".to_string(),
        })
    }
}

pub struct CarrierApiClient;

impl CarrierApiClient {
    pub fn connect() -> Self {
        Self
    }

    pub async fn book_carrier(
        &self,
        input: &CarrierBookingInput,
        operation_key: &str,
    ) -> Result<CarrierBooking, LogisticsClientError> {
        let _ = (
            &input.destination_country,
            input.weight_grams,
            &input.customs_declaration_id,
        );
        Ok(CarrierBooking {
            booking_id: format!("book:{operation_key}"),
            carrier_code: "FAST-AIR".to_string(),
        })
    }
}

pub struct HubDispatchClient;

impl HubDispatchClient {
    pub fn connect() -> Self {
        Self
    }

    pub async fn dispatch_to_hub(
        &self,
        input: &HubDispatchInput,
        operation_key: &str,
    ) -> Result<HubDispatchReceipt, LogisticsClientError> {
        let _ = (&input.booking_id, &input.declaration_id);
        Ok(HubDispatchReceipt {
            hub_code: "HUB-FRA-1".to_string(),
            waybill_id: format!("awb:{operation_key}"),
        })
    }
}
