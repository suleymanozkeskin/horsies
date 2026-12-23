//! What a background pass does when one of its rows fails. Each pass that uses
//! this module settles every row in a transaction of its own.

use uuid::Uuid;

use crate::broker::error::BrokerError;

/// The rows of one pass that failed for a cause of their own.
///
/// A failure that can clear (a lost connection, a lock wait) and a closed pool
/// end the pass: the next rows meet them too, and the next pass settles those
/// rows. Every other failure belongs to its row: it is logged with the run,
/// and the pass goes on, so one row never holds back the rows after it. The
/// pass then ends with the first such failure.
#[derive(Debug, Default)]
pub(crate) struct FailedRows {
    first: Option<BrokerError>,
}

impl FailedRows {
    /// Records that the row of workflow run `run` failed in `pass`. The caller
    /// rolled its transaction back.
    ///
    /// Errors: `error`, when it ends the pass.
    pub(crate) fn record(
        &mut self,
        pass: &'static str,
        run: Uuid,
        error: BrokerError,
    ) -> Result<(), BrokerError> {
        if error.is_retryable() || error.pool_is_closed() {
            return Err(error);
        }
        tracing::error!(
            pass,
            workflow_run_id = %run,
            %error,
            "the {pass} could not settle workflow run {run} and goes on with the next one: {error}"
        );
        if self.first.is_none() {
            self.first = Some(error);
        }
        Ok(())
    }

    /// Ends the pass with `report`. Errors: the first recorded failure.
    pub(crate) fn finish<Report>(self, report: Report) -> Result<Report, BrokerError> {
        match self.first {
            None => Ok(report),
            Some(failure) => Err(failure),
        }
    }
}

#[cfg(test)]
#[deny(
    clippy::unwrap_used,
    clippy::wildcard_enum_match_arm,
    clippy::match_wildcard_for_single_variants
)]
mod tests {
    use super::*;
    use crate::broker::contract_breach::ContractBreach;

    #[test]
    fn a_row_that_fails_for_good_is_passed_over_and_ends_the_pass_with_its_failure() {
        let mut failed = FailedRows::default();
        for run in ["workflow run 1", "workflow run 2"] {
            let failure = BrokerError::from(ContractBreach::fact_missing(run, "end time"));
            assert!(failed.record("test pass", Uuid::nil(), failure).is_ok());
        }
        match failed.finish(1_u8) {
            Err(BrokerError::ReadContract(breach)) => {
                assert_eq!(breach.subject(), "workflow run 1");
            }
            other => panic!("expected the first failure, got {other:?}"),
        }
    }

    #[test]
    fn a_failure_that_can_clear_ends_the_pass_at_its_row() {
        let mut failed = FailedRows::default();
        let ended = failed.record("test pass", Uuid::nil(), BrokerError::ListenerClosed);
        assert!(matches!(ended, Err(BrokerError::ListenerClosed)));
        assert_eq!(failed.finish(1_u8).ok(), Some(1));
    }
}
