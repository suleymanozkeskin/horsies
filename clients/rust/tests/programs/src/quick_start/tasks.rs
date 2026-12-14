//! Queue and welcome-email task of quick-start task.

use std::convert::Infallible;
use std::time::Duration;

use horsies::{Attempt, Execution, Queue, Retention, Retry, Task, TaskDefinitionSpec};

use crate::quick_start::clients::MAILER;
use crate::quick_start::domain::{WelcomeEmailInput, WelcomeEmailReceipt};

pub const EMAILS: Queue = Queue::new("emails", 1);

pub struct SendWelcomeEmail;

impl Task for SendWelcomeEmail {
    const NAME: &'static str = "send_welcome_email";
    type Input = WelcomeEmailInput;
    type Output = WelcomeEmailReceipt;
    type Error = Infallible;

    fn spec() -> TaskDefinitionSpec<Self> {
        let execution = Execution::shared_async(EMAILS, Duration::from_secs(1));
        let retention = Retention::days(7);
        TaskDefinitionSpec::new(execution, Duration::from_secs(30), Retry::none(), retention)
    }

    async fn run(
        _attempt: Attempt,
        input: WelcomeEmailInput,
    ) -> Result<WelcomeEmailReceipt, Infallible> {
        let message_id = MAILER
            .send_welcome(&input.user_name, &input.email_address)
            .await;
        Ok(WelcomeEmailReceipt { message_id })
    }
}
