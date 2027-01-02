//! The fire history of a schedule on the wire: v9 `schedules.fires`. A page
//! holds the runs that fire times made and the fire times that made none,
//! newest first, and the text of the cursor of the next page.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};
pub use perennial_core_store::broker::wire_forms::commands_fires::FiresAfter;

use perennial_core_store::broker::schedules::ScheduleFiresPageRequest;

use crate::operations::commands::ListScheduleFires;
use crate::operations::wire::families::reads::PageSize;

use crate::operations::wire::operation::{
    built, BuildContext, BuildFuture, ReachedFrom, WireCallKind, WireOperation,
};

use perennial_core_model::refusal::{CallField, NameKind, RegisteredName, SubjectTarget};

use perennial_core_model::wire_request;

/// The arguments of `fires`.
pub struct FiresArgs {
    pub name: RegisteredName,
    pub page_size: PageSize,
    pub after: Option<FiresAfter>,
    pub from_at: Option<DateTime<Utc>>,
    pub to_at: Option<DateTime<Utc>>,
}

wire_request!(FiresArgs {
    name: RegisteredName => CallField::Name,
    page_size: PageSize => CallField::PageSize,
    after: Option<FiresAfter> => CallField::After,
    from_at: Option<DateTime<Utc>> => CallField::FromAt,
    to_at: Option<DateTime<Utc>> => CallField::ToAt,
});

impl WireOperation for ListScheduleFires {
    const NAME: &'static str = "list_schedule_fires";
    const REACHED_FROM: ReachedFrom = ReachedFrom::AppOnly;
    type Request = FiresArgs;
    const KIND: WireCallKind = WireCallKind::Read;

    fn target_of(request: &Self::Request) -> SubjectTarget {
        SubjectTarget::named(NameKind::Schedule, &request.name)
    }

    fn build<'a>(request: FiresArgs, _context: &'a BuildContext<'a>) -> BuildFuture<'a, Self> {
        built(ListScheduleFires {
            request: ScheduleFiresPageRequest {
                schedule_name: request.name.as_str().to_owned(),
                size: request.page_size.0,
                from: request.from_at,
                to: request.to_at,
                after: request.after.map(|after| after.0),
            },
        })
    }
}
