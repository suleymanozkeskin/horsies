//! The window of a feed read: its events decoded into the typed notices of
//! the event contract.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};

use crate::client_calls::refusal_of::database::defect;
use crate::client_calls::refusal_of::RefusalOf;
use crate::operations::commands::support::read_site;
use crate::operations::CallName;
use perennial_core_model::core::id_texts::FeedPositionText;
use perennial_core_model::events::FeedNotice;
use perennial_core_model::refusal::{CoreComponent, DefectCause, Failure, StoredWhat};
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::pools::OpenPools;
use perennial_core_store::feed::decode::{decode_event, needs_of, read_facts, NameCache};
use perennial_core_store::feed::notices::notice_of;
use perennial_core_store::feed::position::FeedPosition;
use perennial_core_store::feed::reader::PositionedEvent;

/// One event of a window with its own position.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FeedEventRead {
    /// The position of this event: a reader that saves it and passes it as
    /// `after` resumes at the next event.
    pub position: FeedPositionText,
    /// When the event happened: the time that its own transaction wrote into
    /// it, the time that the history of the run gives for the same event.
    pub at: DateTime<Utc>,
    /// The event, as the event contract states it.
    pub notice: FeedNotice,
}

/// The events after a position, at least one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FeedWindow {
    pub events: Vec<FeedEventRead>,
    /// The position of the last event of the window.
    pub last_position: FeedPositionText,
}

/// The defect of a stored event that does not decode.
fn undecodable() -> Failure {
    defect(
        DefectCause::StoredValueCorrupt {
            what: StoredWhat::FeedGroup,
        },
        CoreComponent::Conversion,
    )
}

/// Decodes the events of a window: the names that they hold ids of are read
/// in one batch, and each event becomes its notice.
///
/// Errors: the failure of the name read; the defect of an event that does not
/// decode or that the event contract refuses.
pub(super) async fn decode_window(
    pools: &OpenPools,
    on: &Connected,
    events: Vec<PositionedEvent>,
    last_position: FeedPosition,
) -> Result<FeedWindow, Failure> {
    let site = read_site(CallName::ReadFeed);
    let log = on.statement_log();
    let needs = needs_of(events.iter().map(|item| &item.event));
    let facts = read_facts(pools.main(), log, &NameCache::default(), &needs)
        .await
        .map_err(|error| match error {
            perennial_core_store::feed::decode::FactsReadError::Statement(failure) => {
                crate::client_calls::refusal_of::database::database_failure(&failure, &site)
            }
            perennial_core_store::feed::decode::FactsReadError::Unreadable(row) => {
                row.failure(&site)
            }
            perennial_core_store::feed::decode::FactsReadError::IncidentSuspects(_) => {
                undecodable()
            }
        })?;
    let mut decoded = Vec::with_capacity(events.len());
    for item in &events {
        let typed = decode_event(&item.event, &facts).map_err(|_| undecodable())?;
        let notice = notice_of(&typed).map_err(|_| undecodable())?;
        decoded.push(FeedEventRead {
            position: item.position.to_form(),
            at: item.event.at,
            notice,
        });
    }
    Ok(FeedWindow {
        events: decoded,
        last_position: last_position.to_form(),
    })
}
