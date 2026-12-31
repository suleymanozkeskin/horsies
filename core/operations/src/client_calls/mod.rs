//! What a call of a client needs: its configuration, its connect, its guards and its bounds.

pub mod attempt;
pub mod call_form;
pub mod callback_mark;
pub mod calls;
pub mod checked_settings;
pub mod config;
pub mod connect_stage;
pub mod creating;
pub mod give_up;
pub mod guarded_call;
pub mod guards;
pub mod idle_timeout;
pub mod planner_settings;
pub mod process_role;
pub mod refusal_of;
pub mod server_identity;
