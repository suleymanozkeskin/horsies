//! What a call of a client needs: its configuration, its connect, its guards and its bounds.

pub mod attempt;
pub(crate) mod call_form;
pub mod callback_mark;
pub(crate) mod calls;
pub(crate) mod checked_settings;
pub mod config;
pub mod connect_stage;
pub mod creating;
pub mod give_up;
pub(crate) mod guarded_call;
pub mod guards;
pub(crate) mod idle_timeout;
pub(crate) mod process_role;
pub mod refusal_of;
