//! Plain domain records of quick-start task. No Perennial name.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WelcomeEmailInput {
    pub user_name: String,
    pub email_address: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WelcomeEmailReceipt {
    pub message_id: String,
}
