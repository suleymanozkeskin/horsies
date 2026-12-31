//! How types of this layer stand on the wire.

use crate::workflow_engine::expected_run::ExpectedForm;
use perennial_core_model::wire_choice;

wire_choice!(ExpectedForm {
    ExpectedForm::Any => "ANY",
    ExpectedForm::Graph => "GRAPH",
    ExpectedForm::DurableFunction => "DURABLE_FUNCTION",
});
