//! Queue and welcome-email task of quick-start task.

use std::time::Duration;

use perennial::{Attempt, AttemptStop, Execution, NoError, Queue, Retention, Task, TaskSpec};

use crate::quick_start::clients::MAILER;
use crate::quick_start::domain::{WelcomeEmailInput, WelcomeEmailReceipt};

pub const EMAILS: Queue = Queue::new("emails", 1);

pub struct SendWelcomeEmail;

#[perennial::task]
impl Task for SendWelcomeEmail {
    const NAME: &'static str = "send_welcome_email";
    type Input = WelcomeEmailInput;
    type Output = WelcomeEmailReceipt;
    type Error = NoError;

    // The execution word and the timeout are the decisions; no retry is the default (at most one
    // attempt).
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
            .queue(EMAILS)
            .retention(Retention::days(7))
    }

    async fn run(
        _attempt: Attempt,
        input: WelcomeEmailInput,
    ) -> Result<WelcomeEmailReceipt, AttemptStop<NoError>> {
        let message_id = MAILER
            .send_welcome(&input.user_name, &input.email_address)
            .await;
        Ok(WelcomeEmailReceipt { message_id })
    }
}
