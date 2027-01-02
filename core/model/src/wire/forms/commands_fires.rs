//! How types of this layer stand on the wire.

use crate::events::feed_codes::ScheduleRefusalCause;
use crate::wire_choice;

wire_choice!(ScheduleRefusalCause {
    ScheduleRefusalCause::IdRangeClosed => "ID_RANGE_CLOSED",
    ScheduleRefusalCause::RunLimitFull => "RUN_LIMIT_FULL",
    ScheduleRefusalCause::QueueNotServedForTaskMode => "QUEUE_NOT_SERVED_FOR_TASK_MODE",
    ScheduleRefusalCause::ValueOverRegisteredLimit => "VALUE_OVER_REGISTERED_LIMIT",
    ScheduleRefusalCause::FireTimeTakenByAnotherRun => "FIRE_TIME_TAKEN_BY_ANOTHER_RUN",
    ScheduleRefusalCause::LimitKeyInvalid => "LIMIT_KEY_INVALID",
    ScheduleRefusalCause::StoredInputUnreadable => "STORED_INPUT_UNREADABLE",
    ScheduleRefusalCause::TargetIsNotAQueuedTask => "TARGET_IS_NOT_A_QUEUED_TASK",
});
