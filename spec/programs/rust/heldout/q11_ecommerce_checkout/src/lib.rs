//! q11: e-commerce checkout. The order row and the checkout start commit together in the orders database (an
//! outbox transaction); the payment provider's webhook signals the checkout run; the shop page reads the published
//! checkout stage.

pub mod app;
pub mod clients;
pub mod domain;
pub mod orders;
pub mod tasks;
pub mod webhooks;
pub mod workflow;
