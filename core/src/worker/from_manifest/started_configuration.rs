//! What the registration of a worker records of its boot plan: the settings of
//! its profile and its times. Pure.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::boot::BootPlan;
use perennial_core_durable::durable::wake_up::WakeUpPolicy;
use perennial_core_model::core::config::worker_profile::{
    IsolatedSetting, SharedAsyncSetting, SharedThreadSetting,
};
use perennial_core_store::broker::registries::{
    ChildrenConfiguration, ModeConfiguration, TurnConfiguration, TurnsConfiguration,
    WorkerConfiguration,
};

/// The resolved settings that a worker of `plan` starts with.
pub(super) fn started_configuration_of(plan: &BootPlan) -> WorkerConfiguration {
    let profile = &plan.selected.profile;
    WorkerConfiguration {
        beat_interval: plan.timing.beat_interval,
        self_stop_after: plan.timing.self_stop_after,
        drain_timeout: profile.drain_timeout.get(),
        claims_past_seats: plan.prefetch_buffer,
        connections: profile.resolved_parent_pool().get(),
        isolated: isolated_of(&profile.isolated),
        shared_async: shared_async_of(&profile.shared_async),
        shared_thread: shared_thread_of(&profile.shared_thread),
        turns: turns_of(plan.wake_up_policy.as_ref()),
    }
}

fn isolated_of(setting: &IsolatedSetting) -> ModeConfiguration {
    match setting {
        IsolatedSetting::NoIsolatedChildren {} => ModeConfiguration::NoChildren,
        IsolatedSetting::IsolatedChildren(children) => {
            ModeConfiguration::Children(ChildrenConfiguration {
                children: children.count.get(),
                seats_per_child: 1,
                connections_per_child: children.pool.max_size.connections.get(),
                replaced_after: children.recycle.after,
                replaced_above: children.recycle.above,
            })
        }
    }
}

fn shared_async_of(setting: &SharedAsyncSetting) -> ModeConfiguration {
    match setting {
        SharedAsyncSetting::NoSharedAsyncChildren {} => ModeConfiguration::NoChildren,
        SharedAsyncSetting::SharedAsyncChildren(children) => {
            ModeConfiguration::Children(ChildrenConfiguration {
                children: children.count.get(),
                seats_per_child: children.seats.get(),
                connections_per_child: children.resolved_max_pool_size().get(),
                replaced_after: children.recycle.after,
                replaced_above: children.recycle.above,
            })
        }
    }
}

fn shared_thread_of(setting: &SharedThreadSetting) -> ModeConfiguration {
    match setting {
        SharedThreadSetting::NoSharedThreadChildren {} => ModeConfiguration::NoChildren,
        SharedThreadSetting::SharedThreadChildren(children) => {
            ModeConfiguration::Children(ChildrenConfiguration {
                children: children.count.get(),
                seats_per_child: children.seats.get(),
                connections_per_child: children.resolved_max_pool_size().get(),
                replaced_after: children.recycle.after,
                replaced_above: children.recycle.above,
            })
        }
    }
}

fn turns_of(policy: Option<&WakeUpPolicy>) -> TurnsConfiguration {
    match policy {
        None => TurnsConfiguration::NoWorkflows,
        Some(policy) => TurnsConfiguration::Turns(TurnConfiguration {
            linger: policy.wake_up_linger,
            time_slice: policy.wake_up_time_slice,
            time_limit: policy.wake_up_time_limit,
            crash_limit: policy.wake_up_crash_limit,
        }),
    }
}
