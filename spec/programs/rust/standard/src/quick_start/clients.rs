//! Outside mailer client of quick-start task. Declared, not implemented. No Perennial name.

pub struct MailerClient;

impl MailerClient {
    pub async fn send_welcome(&self, user_name: &str, email_address: &str) -> String {
        let _ = (user_name, email_address);
        todo!("outside client")
    }
}

pub static MAILER: MailerClient = MailerClient;
