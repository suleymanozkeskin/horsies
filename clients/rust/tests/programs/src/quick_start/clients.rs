//! Outside mailer client of quick-start task. The test double answers from its arguments alone, so a worker process
//! and a test runtime give the same answer. No Perennial name.

pub struct MailerClient;

impl MailerClient {
    pub async fn send_welcome(&self, user_name: &str, email_address: &str) -> String {
        let _ = email_address;
        format!("message-{user_name}")
    }
}

pub static MAILER: MailerClient = MailerClient;
