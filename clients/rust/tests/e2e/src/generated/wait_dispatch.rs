//! Generated dispatch for the heterogeneous wait members of a durable body.

use std::convert::Infallible;
use std::time::Duration;

use perennial::blocking;
use perennial::{SignalArrival, SignalReceived, WorkflowContext, wait_first};

use crate::generated::interpreter::{
    MemberAnswer, Slot, WaitResult, came, only_member, time_reached,
};
use crate::generated::palette_types::{
    GEN_ASK, GEN_NOTE, GEN_TIGHT, KEYED_GEN_ASK, KEYED_GEN_NOTE, KEYED_GEN_TIGHT, PaletteNodeValue,
};

pub fn arrival_member(
    signal: &str,
    match_key: &Option<String>,
) -> SignalArrival<SignalReceived<PaletteNodeValue, Infallible>> {
    match signal {
        "GenNote" => match match_key {
            Some(key) => KEYED_GEN_NOTE.arrival_matching(key),
            None => GEN_NOTE.arrival(),
        },
        "GenTight" => match match_key {
            Some(key) => KEYED_GEN_TIGHT.arrival_matching(key),
            None => GEN_TIGHT.arrival(),
        },
        "GenAsk" => match match_key {
            Some(key) => KEYED_GEN_ASK.arrival_matching(key),
            None => GEN_ASK.arrival(),
        },
        other => panic!("unknown signal {other}"),
    }
}

pub async fn wait_first_async(
    ctx: &WorkflowContext,
    members: &[Slot],
    until: Duration,
) -> WaitResult {
    match members {
        [a] => match a {
            Slot::Step(p0) => only_member(ctx.wait(p0.clone(), until).await),
            Slot::Durable(p0) => only_member(ctx.wait(p0.clone(), until).await),
            Slot::Graph(p0) => only_member(ctx.wait(p0.clone(), until).await),
            Slot::Arrival {
                signal: s0,
                match_key: k0,
            } => only_member(ctx.wait(arrival_member(s0, k0), until).await),
        },
        [a, b] => match (a, b) {
            (Slot::Step(p0), Slot::Step(p1)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Durable(p1)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Graph(p1)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Step(p1)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Durable(p1)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Graph(p1)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Step(p1)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Durable(p1)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Graph(p1)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Step(p1),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Durable(p1),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Graph(p1),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    timeout => time_reached(),
                })
            }
        },
        [a, b, c] => match (a, b, c) {
            (Slot::Step(p0), Slot::Step(p1), Slot::Step(p2)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Step(p1), Slot::Durable(p2)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Step(p1), Slot::Graph(p2)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Step(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Durable(p1), Slot::Step(p2)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Durable(p1), Slot::Durable(p2)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Durable(p1), Slot::Graph(p2)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Durable(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Graph(p1), Slot::Step(p2)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Graph(p1), Slot::Durable(p2)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Graph(p1), Slot::Graph(p2)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Graph(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Step(p2),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Durable(p2),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Graph(p2),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Step(p1), Slot::Step(p2)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Step(p1), Slot::Durable(p2)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Step(p1), Slot::Graph(p2)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Step(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Durable(p1), Slot::Step(p2)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Durable(p1), Slot::Durable(p2)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Durable(p1), Slot::Graph(p2)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Durable(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Graph(p1), Slot::Step(p2)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Graph(p1), Slot::Durable(p2)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Graph(p1), Slot::Graph(p2)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Graph(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Step(p2),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Durable(p2),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Graph(p2),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Step(p1), Slot::Step(p2)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Step(p1), Slot::Durable(p2)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Step(p1), Slot::Graph(p2)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Step(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Durable(p1), Slot::Step(p2)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Durable(p1), Slot::Durable(p2)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Durable(p1), Slot::Graph(p2)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Durable(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Graph(p1), Slot::Step(p2)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Graph(p1), Slot::Durable(p2)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Graph(p1), Slot::Graph(p2)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Graph(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Step(p2),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Durable(p2),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Graph(p2),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Step(p1),
                Slot::Step(p2),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Step(p1),
                Slot::Durable(p2),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Step(p1),
                Slot::Graph(p2),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Step(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Durable(p1),
                Slot::Step(p2),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Durable(p1),
                Slot::Durable(p2),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Durable(p1),
                Slot::Graph(p2),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Durable(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Graph(p1),
                Slot::Step(p2),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Graph(p1),
                Slot::Durable(p2),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Graph(p1),
                Slot::Graph(p2),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Graph(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Step(p2),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Durable(p2),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Graph(p2),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    timeout => time_reached(),
                })
            }
        },
        [a, b, c, d] => match (a, b, c, d) {
            (Slot::Step(p0), Slot::Step(p1), Slot::Step(p2), Slot::Step(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Step(p1), Slot::Step(p2), Slot::Durable(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Step(p1), Slot::Step(p2), Slot::Graph(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Step(p1),
                Slot::Step(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Step(p1), Slot::Durable(p2), Slot::Step(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Step(p1), Slot::Durable(p2), Slot::Durable(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Step(p1), Slot::Durable(p2), Slot::Graph(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Step(p1),
                Slot::Durable(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Step(p1), Slot::Graph(p2), Slot::Step(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Step(p1), Slot::Graph(p2), Slot::Durable(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Step(p1), Slot::Graph(p2), Slot::Graph(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Step(p1),
                Slot::Graph(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Step(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Step(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Step(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Durable(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Step(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Graph(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Step(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Durable(p1), Slot::Step(p2), Slot::Step(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Durable(p1), Slot::Step(p2), Slot::Durable(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Durable(p1), Slot::Step(p2), Slot::Graph(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Durable(p1),
                Slot::Step(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Durable(p1), Slot::Durable(p2), Slot::Step(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Durable(p1), Slot::Durable(p2), Slot::Durable(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Durable(p1), Slot::Durable(p2), Slot::Graph(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Durable(p1),
                Slot::Durable(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Durable(p1), Slot::Graph(p2), Slot::Step(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Durable(p1), Slot::Graph(p2), Slot::Durable(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Durable(p1), Slot::Graph(p2), Slot::Graph(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Durable(p1),
                Slot::Graph(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Durable(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Step(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Durable(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Durable(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Durable(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Graph(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Durable(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Graph(p1), Slot::Step(p2), Slot::Step(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Graph(p1), Slot::Step(p2), Slot::Durable(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Graph(p1), Slot::Step(p2), Slot::Graph(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Graph(p1),
                Slot::Step(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Graph(p1), Slot::Durable(p2), Slot::Step(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Graph(p1), Slot::Durable(p2), Slot::Durable(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Graph(p1), Slot::Durable(p2), Slot::Graph(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Graph(p1),
                Slot::Durable(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Graph(p1), Slot::Graph(p2), Slot::Step(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Graph(p1), Slot::Graph(p2), Slot::Durable(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Graph(p1), Slot::Graph(p2), Slot::Graph(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Graph(p1),
                Slot::Graph(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Graph(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Step(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Graph(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Durable(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Graph(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Graph(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Graph(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Step(p2),
                Slot::Step(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Step(p2),
                Slot::Durable(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Step(p2),
                Slot::Graph(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Step(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Durable(p2),
                Slot::Step(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Durable(p2),
                Slot::Durable(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Durable(p2),
                Slot::Graph(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Durable(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Graph(p2),
                Slot::Step(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Graph(p2),
                Slot::Durable(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Graph(p2),
                Slot::Graph(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Graph(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Step(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Durable(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Graph(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Step(p1), Slot::Step(p2), Slot::Step(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Step(p1), Slot::Step(p2), Slot::Durable(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Step(p1), Slot::Step(p2), Slot::Graph(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Step(p1),
                Slot::Step(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Step(p1), Slot::Durable(p2), Slot::Step(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Step(p1), Slot::Durable(p2), Slot::Durable(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Step(p1), Slot::Durable(p2), Slot::Graph(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Step(p1),
                Slot::Durable(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Step(p1), Slot::Graph(p2), Slot::Step(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Step(p1), Slot::Graph(p2), Slot::Durable(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Step(p1), Slot::Graph(p2), Slot::Graph(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Step(p1),
                Slot::Graph(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Step(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Step(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Step(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Durable(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Step(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Graph(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Step(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Durable(p1), Slot::Step(p2), Slot::Step(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Durable(p1), Slot::Step(p2), Slot::Durable(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Durable(p1), Slot::Step(p2), Slot::Graph(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Durable(p1),
                Slot::Step(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Durable(p1), Slot::Durable(p2), Slot::Step(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Durable(p1), Slot::Durable(p2), Slot::Durable(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Durable(p1), Slot::Durable(p2), Slot::Graph(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Durable(p1),
                Slot::Durable(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Durable(p1), Slot::Graph(p2), Slot::Step(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Durable(p1), Slot::Graph(p2), Slot::Durable(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Durable(p1), Slot::Graph(p2), Slot::Graph(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Durable(p1),
                Slot::Graph(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Durable(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Step(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Durable(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Durable(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Durable(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Graph(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Durable(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Graph(p1), Slot::Step(p2), Slot::Step(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Graph(p1), Slot::Step(p2), Slot::Durable(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Graph(p1), Slot::Step(p2), Slot::Graph(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Graph(p1),
                Slot::Step(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Graph(p1), Slot::Durable(p2), Slot::Step(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Graph(p1), Slot::Durable(p2), Slot::Durable(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Graph(p1), Slot::Durable(p2), Slot::Graph(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Graph(p1),
                Slot::Durable(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Graph(p1), Slot::Graph(p2), Slot::Step(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Graph(p1), Slot::Graph(p2), Slot::Durable(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Graph(p1), Slot::Graph(p2), Slot::Graph(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Graph(p1),
                Slot::Graph(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Graph(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Step(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Graph(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Durable(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Graph(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Graph(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Graph(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Step(p2),
                Slot::Step(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Step(p2),
                Slot::Durable(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Step(p2),
                Slot::Graph(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Step(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Durable(p2),
                Slot::Step(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Durable(p2),
                Slot::Durable(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Durable(p2),
                Slot::Graph(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Durable(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Graph(p2),
                Slot::Step(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Graph(p2),
                Slot::Durable(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Graph(p2),
                Slot::Graph(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Graph(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Step(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Durable(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Graph(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Step(p1), Slot::Step(p2), Slot::Step(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Step(p1), Slot::Step(p2), Slot::Durable(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Step(p1), Slot::Step(p2), Slot::Graph(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Step(p1),
                Slot::Step(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Step(p1), Slot::Durable(p2), Slot::Step(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Step(p1), Slot::Durable(p2), Slot::Durable(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Step(p1), Slot::Durable(p2), Slot::Graph(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Step(p1),
                Slot::Durable(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Step(p1), Slot::Graph(p2), Slot::Step(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Step(p1), Slot::Graph(p2), Slot::Durable(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Step(p1), Slot::Graph(p2), Slot::Graph(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Step(p1),
                Slot::Graph(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Step(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Step(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Step(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Durable(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Step(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Graph(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Step(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Durable(p1), Slot::Step(p2), Slot::Step(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Durable(p1), Slot::Step(p2), Slot::Durable(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Durable(p1), Slot::Step(p2), Slot::Graph(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Durable(p1),
                Slot::Step(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Durable(p1), Slot::Durable(p2), Slot::Step(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Durable(p1), Slot::Durable(p2), Slot::Durable(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Durable(p1), Slot::Durable(p2), Slot::Graph(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Durable(p1),
                Slot::Durable(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Durable(p1), Slot::Graph(p2), Slot::Step(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Durable(p1), Slot::Graph(p2), Slot::Durable(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Durable(p1), Slot::Graph(p2), Slot::Graph(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Durable(p1),
                Slot::Graph(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Durable(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Step(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Durable(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Durable(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Durable(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Graph(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Durable(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Graph(p1), Slot::Step(p2), Slot::Step(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Graph(p1), Slot::Step(p2), Slot::Durable(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Graph(p1), Slot::Step(p2), Slot::Graph(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Graph(p1),
                Slot::Step(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Graph(p1), Slot::Durable(p2), Slot::Step(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Graph(p1), Slot::Durable(p2), Slot::Durable(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Graph(p1), Slot::Durable(p2), Slot::Graph(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Graph(p1),
                Slot::Durable(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Graph(p1), Slot::Graph(p2), Slot::Step(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Graph(p1), Slot::Graph(p2), Slot::Durable(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Graph(p1), Slot::Graph(p2), Slot::Graph(p3)) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Graph(p1),
                Slot::Graph(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Graph(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Step(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Graph(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Durable(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Graph(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Graph(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Graph(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Step(p2),
                Slot::Step(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Step(p2),
                Slot::Durable(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Step(p2),
                Slot::Graph(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Step(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Durable(p2),
                Slot::Step(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Durable(p2),
                Slot::Durable(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Durable(p2),
                Slot::Graph(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Durable(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Graph(p2),
                Slot::Step(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Graph(p2),
                Slot::Durable(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Graph(p2),
                Slot::Graph(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Graph(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Step(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Durable(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Graph(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Step(p1),
                Slot::Step(p2),
                Slot::Step(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Step(p1),
                Slot::Step(p2),
                Slot::Durable(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Step(p1),
                Slot::Step(p2),
                Slot::Graph(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Step(p1),
                Slot::Step(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Step(p1),
                Slot::Durable(p2),
                Slot::Step(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Step(p1),
                Slot::Durable(p2),
                Slot::Durable(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Step(p1),
                Slot::Durable(p2),
                Slot::Graph(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Step(p1),
                Slot::Durable(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Step(p1),
                Slot::Graph(p2),
                Slot::Step(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Step(p1),
                Slot::Graph(p2),
                Slot::Durable(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Step(p1),
                Slot::Graph(p2),
                Slot::Graph(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Step(p1),
                Slot::Graph(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Step(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Step(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Step(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Durable(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Step(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Graph(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Step(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Durable(p1),
                Slot::Step(p2),
                Slot::Step(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Durable(p1),
                Slot::Step(p2),
                Slot::Durable(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Durable(p1),
                Slot::Step(p2),
                Slot::Graph(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Durable(p1),
                Slot::Step(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Durable(p1),
                Slot::Durable(p2),
                Slot::Step(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Durable(p1),
                Slot::Durable(p2),
                Slot::Durable(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Durable(p1),
                Slot::Durable(p2),
                Slot::Graph(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Durable(p1),
                Slot::Durable(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Durable(p1),
                Slot::Graph(p2),
                Slot::Step(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Durable(p1),
                Slot::Graph(p2),
                Slot::Durable(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Durable(p1),
                Slot::Graph(p2),
                Slot::Graph(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Durable(p1),
                Slot::Graph(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Durable(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Step(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Durable(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Durable(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Durable(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Graph(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Durable(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Graph(p1),
                Slot::Step(p2),
                Slot::Step(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Graph(p1),
                Slot::Step(p2),
                Slot::Durable(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Graph(p1),
                Slot::Step(p2),
                Slot::Graph(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Graph(p1),
                Slot::Step(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Graph(p1),
                Slot::Durable(p2),
                Slot::Step(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Graph(p1),
                Slot::Durable(p2),
                Slot::Durable(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Graph(p1),
                Slot::Durable(p2),
                Slot::Graph(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Graph(p1),
                Slot::Durable(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Graph(p1),
                Slot::Graph(p2),
                Slot::Step(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Graph(p1),
                Slot::Graph(p2),
                Slot::Durable(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Graph(p1),
                Slot::Graph(p2),
                Slot::Graph(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Graph(p1),
                Slot::Graph(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Graph(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Step(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Graph(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Durable(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Graph(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Graph(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Graph(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Step(p2),
                Slot::Step(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Step(p2),
                Slot::Durable(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Step(p2),
                Slot::Graph(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Step(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Durable(p2),
                Slot::Step(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Durable(p2),
                Slot::Durable(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Durable(p2),
                Slot::Graph(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Durable(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Graph(p2),
                Slot::Step(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Graph(p2),
                Slot::Durable(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Graph(p2),
                Slot::Graph(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Graph(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Step(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Durable(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Graph(p3),
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
        },
        _ => panic!("a wait_first has 1 to 4 members"),
    }
}

pub async fn wait_all_async(ctx: &WorkflowContext, members: &[Slot]) -> Vec<MemberAnswer> {
    match members {
        [a] => match a {
            Slot::Step(p0) => {
                let (answer,) = ctx.wait_all((p0.clone(),)).await;
                vec![MemberAnswer::from(answer)]
            }
            Slot::Durable(p0) => {
                let (answer,) = ctx.wait_all((p0.clone(),)).await;
                vec![MemberAnswer::from(answer)]
            }
            Slot::Graph(p0) => {
                let (answer,) = ctx.wait_all((p0.clone(),)).await;
                vec![MemberAnswer::from(answer)]
            }
            _ => panic!("a wait_all has only pending members"),
        },
        [a, b] => match (a, b) {
            (Slot::Step(p0), Slot::Step(p1)) => {
                let (a0, a1) = ctx.wait_all((p0.clone(), p1.clone())).await;
                vec![MemberAnswer::from(a0), MemberAnswer::from(a1)]
            }
            (Slot::Step(p0), Slot::Durable(p1)) => {
                let (a0, a1) = ctx.wait_all((p0.clone(), p1.clone())).await;
                vec![MemberAnswer::from(a0), MemberAnswer::from(a1)]
            }
            (Slot::Step(p0), Slot::Graph(p1)) => {
                let (a0, a1) = ctx.wait_all((p0.clone(), p1.clone())).await;
                vec![MemberAnswer::from(a0), MemberAnswer::from(a1)]
            }
            (Slot::Durable(p0), Slot::Step(p1)) => {
                let (a0, a1) = ctx.wait_all((p0.clone(), p1.clone())).await;
                vec![MemberAnswer::from(a0), MemberAnswer::from(a1)]
            }
            (Slot::Durable(p0), Slot::Durable(p1)) => {
                let (a0, a1) = ctx.wait_all((p0.clone(), p1.clone())).await;
                vec![MemberAnswer::from(a0), MemberAnswer::from(a1)]
            }
            (Slot::Durable(p0), Slot::Graph(p1)) => {
                let (a0, a1) = ctx.wait_all((p0.clone(), p1.clone())).await;
                vec![MemberAnswer::from(a0), MemberAnswer::from(a1)]
            }
            (Slot::Graph(p0), Slot::Step(p1)) => {
                let (a0, a1) = ctx.wait_all((p0.clone(), p1.clone())).await;
                vec![MemberAnswer::from(a0), MemberAnswer::from(a1)]
            }
            (Slot::Graph(p0), Slot::Durable(p1)) => {
                let (a0, a1) = ctx.wait_all((p0.clone(), p1.clone())).await;
                vec![MemberAnswer::from(a0), MemberAnswer::from(a1)]
            }
            (Slot::Graph(p0), Slot::Graph(p1)) => {
                let (a0, a1) = ctx.wait_all((p0.clone(), p1.clone())).await;
                vec![MemberAnswer::from(a0), MemberAnswer::from(a1)]
            }
            _ => panic!("a wait_all has only pending members"),
        },
        [a, b, c] => match (a, b, c) {
            (Slot::Step(p0), Slot::Step(p1), Slot::Step(p2)) => {
                let (a0, a1, a2) = ctx.wait_all((p0.clone(), p1.clone(), p2.clone())).await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                ]
            }
            (Slot::Step(p0), Slot::Step(p1), Slot::Durable(p2)) => {
                let (a0, a1, a2) = ctx.wait_all((p0.clone(), p1.clone(), p2.clone())).await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                ]
            }
            (Slot::Step(p0), Slot::Step(p1), Slot::Graph(p2)) => {
                let (a0, a1, a2) = ctx.wait_all((p0.clone(), p1.clone(), p2.clone())).await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                ]
            }
            (Slot::Step(p0), Slot::Durable(p1), Slot::Step(p2)) => {
                let (a0, a1, a2) = ctx.wait_all((p0.clone(), p1.clone(), p2.clone())).await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                ]
            }
            (Slot::Step(p0), Slot::Durable(p1), Slot::Durable(p2)) => {
                let (a0, a1, a2) = ctx.wait_all((p0.clone(), p1.clone(), p2.clone())).await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                ]
            }
            (Slot::Step(p0), Slot::Durable(p1), Slot::Graph(p2)) => {
                let (a0, a1, a2) = ctx.wait_all((p0.clone(), p1.clone(), p2.clone())).await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                ]
            }
            (Slot::Step(p0), Slot::Graph(p1), Slot::Step(p2)) => {
                let (a0, a1, a2) = ctx.wait_all((p0.clone(), p1.clone(), p2.clone())).await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                ]
            }
            (Slot::Step(p0), Slot::Graph(p1), Slot::Durable(p2)) => {
                let (a0, a1, a2) = ctx.wait_all((p0.clone(), p1.clone(), p2.clone())).await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                ]
            }
            (Slot::Step(p0), Slot::Graph(p1), Slot::Graph(p2)) => {
                let (a0, a1, a2) = ctx.wait_all((p0.clone(), p1.clone(), p2.clone())).await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                ]
            }
            (Slot::Durable(p0), Slot::Step(p1), Slot::Step(p2)) => {
                let (a0, a1, a2) = ctx.wait_all((p0.clone(), p1.clone(), p2.clone())).await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                ]
            }
            (Slot::Durable(p0), Slot::Step(p1), Slot::Durable(p2)) => {
                let (a0, a1, a2) = ctx.wait_all((p0.clone(), p1.clone(), p2.clone())).await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                ]
            }
            (Slot::Durable(p0), Slot::Step(p1), Slot::Graph(p2)) => {
                let (a0, a1, a2) = ctx.wait_all((p0.clone(), p1.clone(), p2.clone())).await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                ]
            }
            (Slot::Durable(p0), Slot::Durable(p1), Slot::Step(p2)) => {
                let (a0, a1, a2) = ctx.wait_all((p0.clone(), p1.clone(), p2.clone())).await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                ]
            }
            (Slot::Durable(p0), Slot::Durable(p1), Slot::Durable(p2)) => {
                let (a0, a1, a2) = ctx.wait_all((p0.clone(), p1.clone(), p2.clone())).await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                ]
            }
            (Slot::Durable(p0), Slot::Durable(p1), Slot::Graph(p2)) => {
                let (a0, a1, a2) = ctx.wait_all((p0.clone(), p1.clone(), p2.clone())).await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                ]
            }
            (Slot::Durable(p0), Slot::Graph(p1), Slot::Step(p2)) => {
                let (a0, a1, a2) = ctx.wait_all((p0.clone(), p1.clone(), p2.clone())).await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                ]
            }
            (Slot::Durable(p0), Slot::Graph(p1), Slot::Durable(p2)) => {
                let (a0, a1, a2) = ctx.wait_all((p0.clone(), p1.clone(), p2.clone())).await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                ]
            }
            (Slot::Durable(p0), Slot::Graph(p1), Slot::Graph(p2)) => {
                let (a0, a1, a2) = ctx.wait_all((p0.clone(), p1.clone(), p2.clone())).await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                ]
            }
            (Slot::Graph(p0), Slot::Step(p1), Slot::Step(p2)) => {
                let (a0, a1, a2) = ctx.wait_all((p0.clone(), p1.clone(), p2.clone())).await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                ]
            }
            (Slot::Graph(p0), Slot::Step(p1), Slot::Durable(p2)) => {
                let (a0, a1, a2) = ctx.wait_all((p0.clone(), p1.clone(), p2.clone())).await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                ]
            }
            (Slot::Graph(p0), Slot::Step(p1), Slot::Graph(p2)) => {
                let (a0, a1, a2) = ctx.wait_all((p0.clone(), p1.clone(), p2.clone())).await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                ]
            }
            (Slot::Graph(p0), Slot::Durable(p1), Slot::Step(p2)) => {
                let (a0, a1, a2) = ctx.wait_all((p0.clone(), p1.clone(), p2.clone())).await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                ]
            }
            (Slot::Graph(p0), Slot::Durable(p1), Slot::Durable(p2)) => {
                let (a0, a1, a2) = ctx.wait_all((p0.clone(), p1.clone(), p2.clone())).await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                ]
            }
            (Slot::Graph(p0), Slot::Durable(p1), Slot::Graph(p2)) => {
                let (a0, a1, a2) = ctx.wait_all((p0.clone(), p1.clone(), p2.clone())).await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                ]
            }
            (Slot::Graph(p0), Slot::Graph(p1), Slot::Step(p2)) => {
                let (a0, a1, a2) = ctx.wait_all((p0.clone(), p1.clone(), p2.clone())).await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                ]
            }
            (Slot::Graph(p0), Slot::Graph(p1), Slot::Durable(p2)) => {
                let (a0, a1, a2) = ctx.wait_all((p0.clone(), p1.clone(), p2.clone())).await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                ]
            }
            (Slot::Graph(p0), Slot::Graph(p1), Slot::Graph(p2)) => {
                let (a0, a1, a2) = ctx.wait_all((p0.clone(), p1.clone(), p2.clone())).await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                ]
            }
            _ => panic!("a wait_all has only pending members"),
        },
        [a, b, c, d] => match (a, b, c, d) {
            (Slot::Step(p0), Slot::Step(p1), Slot::Step(p2), Slot::Step(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Step(p0), Slot::Step(p1), Slot::Step(p2), Slot::Durable(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Step(p0), Slot::Step(p1), Slot::Step(p2), Slot::Graph(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Step(p0), Slot::Step(p1), Slot::Durable(p2), Slot::Step(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Step(p0), Slot::Step(p1), Slot::Durable(p2), Slot::Durable(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Step(p0), Slot::Step(p1), Slot::Durable(p2), Slot::Graph(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Step(p0), Slot::Step(p1), Slot::Graph(p2), Slot::Step(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Step(p0), Slot::Step(p1), Slot::Graph(p2), Slot::Durable(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Step(p0), Slot::Step(p1), Slot::Graph(p2), Slot::Graph(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Step(p0), Slot::Durable(p1), Slot::Step(p2), Slot::Step(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Step(p0), Slot::Durable(p1), Slot::Step(p2), Slot::Durable(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Step(p0), Slot::Durable(p1), Slot::Step(p2), Slot::Graph(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Step(p0), Slot::Durable(p1), Slot::Durable(p2), Slot::Step(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Step(p0), Slot::Durable(p1), Slot::Durable(p2), Slot::Durable(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Step(p0), Slot::Durable(p1), Slot::Durable(p2), Slot::Graph(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Step(p0), Slot::Durable(p1), Slot::Graph(p2), Slot::Step(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Step(p0), Slot::Durable(p1), Slot::Graph(p2), Slot::Durable(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Step(p0), Slot::Durable(p1), Slot::Graph(p2), Slot::Graph(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Step(p0), Slot::Graph(p1), Slot::Step(p2), Slot::Step(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Step(p0), Slot::Graph(p1), Slot::Step(p2), Slot::Durable(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Step(p0), Slot::Graph(p1), Slot::Step(p2), Slot::Graph(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Step(p0), Slot::Graph(p1), Slot::Durable(p2), Slot::Step(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Step(p0), Slot::Graph(p1), Slot::Durable(p2), Slot::Durable(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Step(p0), Slot::Graph(p1), Slot::Durable(p2), Slot::Graph(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Step(p0), Slot::Graph(p1), Slot::Graph(p2), Slot::Step(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Step(p0), Slot::Graph(p1), Slot::Graph(p2), Slot::Durable(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Step(p0), Slot::Graph(p1), Slot::Graph(p2), Slot::Graph(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Durable(p0), Slot::Step(p1), Slot::Step(p2), Slot::Step(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Durable(p0), Slot::Step(p1), Slot::Step(p2), Slot::Durable(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Durable(p0), Slot::Step(p1), Slot::Step(p2), Slot::Graph(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Durable(p0), Slot::Step(p1), Slot::Durable(p2), Slot::Step(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Durable(p0), Slot::Step(p1), Slot::Durable(p2), Slot::Durable(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Durable(p0), Slot::Step(p1), Slot::Durable(p2), Slot::Graph(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Durable(p0), Slot::Step(p1), Slot::Graph(p2), Slot::Step(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Durable(p0), Slot::Step(p1), Slot::Graph(p2), Slot::Durable(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Durable(p0), Slot::Step(p1), Slot::Graph(p2), Slot::Graph(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Durable(p0), Slot::Durable(p1), Slot::Step(p2), Slot::Step(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Durable(p0), Slot::Durable(p1), Slot::Step(p2), Slot::Durable(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Durable(p0), Slot::Durable(p1), Slot::Step(p2), Slot::Graph(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Durable(p0), Slot::Durable(p1), Slot::Durable(p2), Slot::Step(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Durable(p0), Slot::Durable(p1), Slot::Durable(p2), Slot::Durable(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Durable(p0), Slot::Durable(p1), Slot::Durable(p2), Slot::Graph(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Durable(p0), Slot::Durable(p1), Slot::Graph(p2), Slot::Step(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Durable(p0), Slot::Durable(p1), Slot::Graph(p2), Slot::Durable(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Durable(p0), Slot::Durable(p1), Slot::Graph(p2), Slot::Graph(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Durable(p0), Slot::Graph(p1), Slot::Step(p2), Slot::Step(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Durable(p0), Slot::Graph(p1), Slot::Step(p2), Slot::Durable(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Durable(p0), Slot::Graph(p1), Slot::Step(p2), Slot::Graph(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Durable(p0), Slot::Graph(p1), Slot::Durable(p2), Slot::Step(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Durable(p0), Slot::Graph(p1), Slot::Durable(p2), Slot::Durable(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Durable(p0), Slot::Graph(p1), Slot::Durable(p2), Slot::Graph(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Durable(p0), Slot::Graph(p1), Slot::Graph(p2), Slot::Step(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Durable(p0), Slot::Graph(p1), Slot::Graph(p2), Slot::Durable(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Durable(p0), Slot::Graph(p1), Slot::Graph(p2), Slot::Graph(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Graph(p0), Slot::Step(p1), Slot::Step(p2), Slot::Step(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Graph(p0), Slot::Step(p1), Slot::Step(p2), Slot::Durable(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Graph(p0), Slot::Step(p1), Slot::Step(p2), Slot::Graph(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Graph(p0), Slot::Step(p1), Slot::Durable(p2), Slot::Step(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Graph(p0), Slot::Step(p1), Slot::Durable(p2), Slot::Durable(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Graph(p0), Slot::Step(p1), Slot::Durable(p2), Slot::Graph(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Graph(p0), Slot::Step(p1), Slot::Graph(p2), Slot::Step(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Graph(p0), Slot::Step(p1), Slot::Graph(p2), Slot::Durable(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Graph(p0), Slot::Step(p1), Slot::Graph(p2), Slot::Graph(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Graph(p0), Slot::Durable(p1), Slot::Step(p2), Slot::Step(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Graph(p0), Slot::Durable(p1), Slot::Step(p2), Slot::Durable(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Graph(p0), Slot::Durable(p1), Slot::Step(p2), Slot::Graph(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Graph(p0), Slot::Durable(p1), Slot::Durable(p2), Slot::Step(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Graph(p0), Slot::Durable(p1), Slot::Durable(p2), Slot::Durable(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Graph(p0), Slot::Durable(p1), Slot::Durable(p2), Slot::Graph(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Graph(p0), Slot::Durable(p1), Slot::Graph(p2), Slot::Step(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Graph(p0), Slot::Durable(p1), Slot::Graph(p2), Slot::Durable(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Graph(p0), Slot::Durable(p1), Slot::Graph(p2), Slot::Graph(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Graph(p0), Slot::Graph(p1), Slot::Step(p2), Slot::Step(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Graph(p0), Slot::Graph(p1), Slot::Step(p2), Slot::Durable(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Graph(p0), Slot::Graph(p1), Slot::Step(p2), Slot::Graph(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Graph(p0), Slot::Graph(p1), Slot::Durable(p2), Slot::Step(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Graph(p0), Slot::Graph(p1), Slot::Durable(p2), Slot::Durable(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Graph(p0), Slot::Graph(p1), Slot::Durable(p2), Slot::Graph(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Graph(p0), Slot::Graph(p1), Slot::Graph(p2), Slot::Step(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Graph(p0), Slot::Graph(p1), Slot::Graph(p2), Slot::Durable(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Graph(p0), Slot::Graph(p1), Slot::Graph(p2), Slot::Graph(p3)) => {
                let (a0, a1, a2, a3) = ctx
                    .wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()))
                    .await;
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            _ => panic!("a wait_all has only pending members"),
        },
        _ => panic!("a wait_all has 1 to 4 members"),
    }
}

pub fn wait_first_blocking(
    ctx: &blocking::WorkflowContext,
    members: &[Slot],
    until: Duration,
) -> WaitResult {
    match members {
        [a] => match a {
            Slot::Step(p0) => only_member(ctx.wait(p0.clone(), until)),
            Slot::Durable(p0) => only_member(ctx.wait(p0.clone(), until)),
            Slot::Graph(p0) => only_member(ctx.wait(p0.clone(), until)),
            Slot::Arrival {
                signal: s0,
                match_key: k0,
            } => only_member(ctx.wait(arrival_member(s0, k0), until)),
        },
        [a, b] => match (a, b) {
            (Slot::Step(p0), Slot::Step(p1)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Durable(p1)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Graph(p1)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Step(p1)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Durable(p1)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Graph(p1)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Step(p1)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Durable(p1)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Graph(p1)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Step(p1),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Durable(p1),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Graph(p1),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    timeout => time_reached(),
                })
            }
        },
        [a, b, c] => match (a, b, c) {
            (Slot::Step(p0), Slot::Step(p1), Slot::Step(p2)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Step(p1), Slot::Durable(p2)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Step(p1), Slot::Graph(p2)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Step(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Durable(p1), Slot::Step(p2)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Durable(p1), Slot::Durable(p2)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Durable(p1), Slot::Graph(p2)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Durable(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Graph(p1), Slot::Step(p2)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Graph(p1), Slot::Durable(p2)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Graph(p1), Slot::Graph(p2)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Graph(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Step(p2),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Durable(p2),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Graph(p2),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Step(p1), Slot::Step(p2)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Step(p1), Slot::Durable(p2)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Step(p1), Slot::Graph(p2)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Step(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Durable(p1), Slot::Step(p2)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Durable(p1), Slot::Durable(p2)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Durable(p1), Slot::Graph(p2)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Durable(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Graph(p1), Slot::Step(p2)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Graph(p1), Slot::Durable(p2)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Graph(p1), Slot::Graph(p2)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Graph(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Step(p2),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Durable(p2),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Graph(p2),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Step(p1), Slot::Step(p2)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Step(p1), Slot::Durable(p2)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Step(p1), Slot::Graph(p2)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Step(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Durable(p1), Slot::Step(p2)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Durable(p1), Slot::Durable(p2)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Durable(p1), Slot::Graph(p2)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Durable(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Graph(p1), Slot::Step(p2)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Graph(p1), Slot::Durable(p2)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Graph(p1), Slot::Graph(p2)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Graph(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Step(p2),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Durable(p2),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Graph(p2),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Step(p1),
                Slot::Step(p2),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Step(p1),
                Slot::Durable(p2),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Step(p1),
                Slot::Graph(p2),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Step(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Durable(p1),
                Slot::Step(p2),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Durable(p1),
                Slot::Durable(p2),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Durable(p1),
                Slot::Graph(p2),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Durable(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Graph(p1),
                Slot::Step(p2),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Graph(p1),
                Slot::Durable(p2),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Graph(p1),
                Slot::Graph(p2),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Graph(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Step(p2),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Durable(p2),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Graph(p2),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    timeout => time_reached(),
                })
            }
        },
        [a, b, c, d] => match (a, b, c, d) {
            (Slot::Step(p0), Slot::Step(p1), Slot::Step(p2), Slot::Step(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Step(p1), Slot::Step(p2), Slot::Durable(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Step(p1), Slot::Step(p2), Slot::Graph(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Step(p1),
                Slot::Step(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Step(p1), Slot::Durable(p2), Slot::Step(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Step(p1), Slot::Durable(p2), Slot::Durable(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Step(p1), Slot::Durable(p2), Slot::Graph(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Step(p1),
                Slot::Durable(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Step(p1), Slot::Graph(p2), Slot::Step(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Step(p1), Slot::Graph(p2), Slot::Durable(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Step(p1), Slot::Graph(p2), Slot::Graph(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Step(p1),
                Slot::Graph(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Step(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Step(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Step(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Durable(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Step(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Graph(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Step(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Durable(p1), Slot::Step(p2), Slot::Step(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Durable(p1), Slot::Step(p2), Slot::Durable(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Durable(p1), Slot::Step(p2), Slot::Graph(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Durable(p1),
                Slot::Step(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Durable(p1), Slot::Durable(p2), Slot::Step(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Durable(p1), Slot::Durable(p2), Slot::Durable(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Durable(p1), Slot::Durable(p2), Slot::Graph(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Durable(p1),
                Slot::Durable(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Durable(p1), Slot::Graph(p2), Slot::Step(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Durable(p1), Slot::Graph(p2), Slot::Durable(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Durable(p1), Slot::Graph(p2), Slot::Graph(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Durable(p1),
                Slot::Graph(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Durable(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Step(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Durable(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Durable(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Durable(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Graph(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Durable(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Graph(p1), Slot::Step(p2), Slot::Step(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Graph(p1), Slot::Step(p2), Slot::Durable(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Graph(p1), Slot::Step(p2), Slot::Graph(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Graph(p1),
                Slot::Step(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Graph(p1), Slot::Durable(p2), Slot::Step(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Graph(p1), Slot::Durable(p2), Slot::Durable(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Graph(p1), Slot::Durable(p2), Slot::Graph(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Graph(p1),
                Slot::Durable(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Graph(p1), Slot::Graph(p2), Slot::Step(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Graph(p1), Slot::Graph(p2), Slot::Durable(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Step(p0), Slot::Graph(p1), Slot::Graph(p2), Slot::Graph(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Graph(p1),
                Slot::Graph(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Graph(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Step(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Graph(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Durable(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Graph(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Graph(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Graph(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Step(p2),
                Slot::Step(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Step(p2),
                Slot::Durable(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Step(p2),
                Slot::Graph(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Step(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Durable(p2),
                Slot::Step(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Durable(p2),
                Slot::Durable(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Durable(p2),
                Slot::Graph(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Durable(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Graph(p2),
                Slot::Step(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Graph(p2),
                Slot::Durable(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Graph(p2),
                Slot::Graph(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Graph(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Step(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Durable(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Graph(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Step(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Step(p1), Slot::Step(p2), Slot::Step(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Step(p1), Slot::Step(p2), Slot::Durable(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Step(p1), Slot::Step(p2), Slot::Graph(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Step(p1),
                Slot::Step(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Step(p1), Slot::Durable(p2), Slot::Step(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Step(p1), Slot::Durable(p2), Slot::Durable(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Step(p1), Slot::Durable(p2), Slot::Graph(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Step(p1),
                Slot::Durable(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Step(p1), Slot::Graph(p2), Slot::Step(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Step(p1), Slot::Graph(p2), Slot::Durable(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Step(p1), Slot::Graph(p2), Slot::Graph(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Step(p1),
                Slot::Graph(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Step(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Step(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Step(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Durable(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Step(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Graph(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Step(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Durable(p1), Slot::Step(p2), Slot::Step(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Durable(p1), Slot::Step(p2), Slot::Durable(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Durable(p1), Slot::Step(p2), Slot::Graph(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Durable(p1),
                Slot::Step(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Durable(p1), Slot::Durable(p2), Slot::Step(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Durable(p1), Slot::Durable(p2), Slot::Durable(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Durable(p1), Slot::Durable(p2), Slot::Graph(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Durable(p1),
                Slot::Durable(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Durable(p1), Slot::Graph(p2), Slot::Step(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Durable(p1), Slot::Graph(p2), Slot::Durable(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Durable(p1), Slot::Graph(p2), Slot::Graph(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Durable(p1),
                Slot::Graph(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Durable(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Step(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Durable(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Durable(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Durable(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Graph(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Durable(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Graph(p1), Slot::Step(p2), Slot::Step(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Graph(p1), Slot::Step(p2), Slot::Durable(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Graph(p1), Slot::Step(p2), Slot::Graph(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Graph(p1),
                Slot::Step(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Graph(p1), Slot::Durable(p2), Slot::Step(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Graph(p1), Slot::Durable(p2), Slot::Durable(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Graph(p1), Slot::Durable(p2), Slot::Graph(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Graph(p1),
                Slot::Durable(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Graph(p1), Slot::Graph(p2), Slot::Step(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Graph(p1), Slot::Graph(p2), Slot::Durable(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Durable(p0), Slot::Graph(p1), Slot::Graph(p2), Slot::Graph(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Graph(p1),
                Slot::Graph(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Graph(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Step(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Graph(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Durable(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Graph(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Graph(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Graph(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Step(p2),
                Slot::Step(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Step(p2),
                Slot::Durable(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Step(p2),
                Slot::Graph(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Step(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Durable(p2),
                Slot::Step(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Durable(p2),
                Slot::Durable(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Durable(p2),
                Slot::Graph(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Durable(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Graph(p2),
                Slot::Step(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Graph(p2),
                Slot::Durable(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Graph(p2),
                Slot::Graph(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Graph(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Step(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Durable(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Graph(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Durable(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Step(p1), Slot::Step(p2), Slot::Step(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Step(p1), Slot::Step(p2), Slot::Durable(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Step(p1), Slot::Step(p2), Slot::Graph(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Step(p1),
                Slot::Step(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Step(p1), Slot::Durable(p2), Slot::Step(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Step(p1), Slot::Durable(p2), Slot::Durable(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Step(p1), Slot::Durable(p2), Slot::Graph(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Step(p1),
                Slot::Durable(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Step(p1), Slot::Graph(p2), Slot::Step(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Step(p1), Slot::Graph(p2), Slot::Durable(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Step(p1), Slot::Graph(p2), Slot::Graph(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Step(p1),
                Slot::Graph(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Step(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Step(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Step(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Durable(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Step(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Graph(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Step(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Durable(p1), Slot::Step(p2), Slot::Step(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Durable(p1), Slot::Step(p2), Slot::Durable(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Durable(p1), Slot::Step(p2), Slot::Graph(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Durable(p1),
                Slot::Step(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Durable(p1), Slot::Durable(p2), Slot::Step(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Durable(p1), Slot::Durable(p2), Slot::Durable(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Durable(p1), Slot::Durable(p2), Slot::Graph(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Durable(p1),
                Slot::Durable(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Durable(p1), Slot::Graph(p2), Slot::Step(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Durable(p1), Slot::Graph(p2), Slot::Durable(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Durable(p1), Slot::Graph(p2), Slot::Graph(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Durable(p1),
                Slot::Graph(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Durable(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Step(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Durable(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Durable(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Durable(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Graph(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Durable(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Graph(p1), Slot::Step(p2), Slot::Step(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Graph(p1), Slot::Step(p2), Slot::Durable(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Graph(p1), Slot::Step(p2), Slot::Graph(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Graph(p1),
                Slot::Step(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Graph(p1), Slot::Durable(p2), Slot::Step(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Graph(p1), Slot::Durable(p2), Slot::Durable(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Graph(p1), Slot::Durable(p2), Slot::Graph(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Graph(p1),
                Slot::Durable(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Graph(p1), Slot::Graph(p2), Slot::Step(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Graph(p1), Slot::Graph(p2), Slot::Durable(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (Slot::Graph(p0), Slot::Graph(p1), Slot::Graph(p2), Slot::Graph(p3)) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Graph(p1),
                Slot::Graph(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Graph(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Step(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Graph(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Durable(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Graph(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Graph(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Graph(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Step(p2),
                Slot::Step(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Step(p2),
                Slot::Durable(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Step(p2),
                Slot::Graph(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Step(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Durable(p2),
                Slot::Step(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Durable(p2),
                Slot::Durable(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Durable(p2),
                Slot::Graph(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Durable(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Graph(p2),
                Slot::Step(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Graph(p2),
                Slot::Durable(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Graph(p2),
                Slot::Graph(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Graph(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Step(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Durable(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Graph(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Graph(p0),
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = p0.clone() => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Step(p1),
                Slot::Step(p2),
                Slot::Step(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Step(p1),
                Slot::Step(p2),
                Slot::Durable(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Step(p1),
                Slot::Step(p2),
                Slot::Graph(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Step(p1),
                Slot::Step(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Step(p1),
                Slot::Durable(p2),
                Slot::Step(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Step(p1),
                Slot::Durable(p2),
                Slot::Durable(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Step(p1),
                Slot::Durable(p2),
                Slot::Graph(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Step(p1),
                Slot::Durable(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Step(p1),
                Slot::Graph(p2),
                Slot::Step(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Step(p1),
                Slot::Graph(p2),
                Slot::Durable(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Step(p1),
                Slot::Graph(p2),
                Slot::Graph(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Step(p1),
                Slot::Graph(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Step(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Step(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Step(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Durable(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Step(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Graph(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Step(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Durable(p1),
                Slot::Step(p2),
                Slot::Step(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Durable(p1),
                Slot::Step(p2),
                Slot::Durable(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Durable(p1),
                Slot::Step(p2),
                Slot::Graph(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Durable(p1),
                Slot::Step(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Durable(p1),
                Slot::Durable(p2),
                Slot::Step(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Durable(p1),
                Slot::Durable(p2),
                Slot::Durable(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Durable(p1),
                Slot::Durable(p2),
                Slot::Graph(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Durable(p1),
                Slot::Durable(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Durable(p1),
                Slot::Graph(p2),
                Slot::Step(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Durable(p1),
                Slot::Graph(p2),
                Slot::Durable(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Durable(p1),
                Slot::Graph(p2),
                Slot::Graph(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Durable(p1),
                Slot::Graph(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Durable(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Step(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Durable(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Durable(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Durable(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Graph(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Durable(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Graph(p1),
                Slot::Step(p2),
                Slot::Step(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Graph(p1),
                Slot::Step(p2),
                Slot::Durable(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Graph(p1),
                Slot::Step(p2),
                Slot::Graph(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Graph(p1),
                Slot::Step(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Graph(p1),
                Slot::Durable(p2),
                Slot::Step(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Graph(p1),
                Slot::Durable(p2),
                Slot::Durable(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Graph(p1),
                Slot::Durable(p2),
                Slot::Graph(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Graph(p1),
                Slot::Durable(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Graph(p1),
                Slot::Graph(p2),
                Slot::Step(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Graph(p1),
                Slot::Graph(p2),
                Slot::Durable(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Graph(p1),
                Slot::Graph(p2),
                Slot::Graph(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Graph(p1),
                Slot::Graph(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Graph(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Step(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Graph(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Durable(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Graph(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Graph(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Graph(p1),
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = p1.clone() => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Step(p2),
                Slot::Step(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Step(p2),
                Slot::Durable(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Step(p2),
                Slot::Graph(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Step(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Durable(p2),
                Slot::Step(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Durable(p2),
                Slot::Durable(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Durable(p2),
                Slot::Graph(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Durable(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Graph(p2),
                Slot::Step(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Graph(p2),
                Slot::Durable(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Graph(p2),
                Slot::Graph(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Graph(p2),
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = p2.clone() => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Step(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Durable(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Graph(p3),
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = p3.clone() => came(3, m3),
                    timeout => time_reached(),
                })
            }
            (
                Slot::Arrival {
                    signal: s0,
                    match_key: k0,
                },
                Slot::Arrival {
                    signal: s1,
                    match_key: k1,
                },
                Slot::Arrival {
                    signal: s2,
                    match_key: k2,
                },
                Slot::Arrival {
                    signal: s3,
                    match_key: k3,
                },
            ) => {
                blocking::wait_first!(ctx, until = until, {
                    m0 = arrival_member(s0, k0) => came(0, m0),
                    m1 = arrival_member(s1, k1) => came(1, m1),
                    m2 = arrival_member(s2, k2) => came(2, m2),
                    m3 = arrival_member(s3, k3) => came(3, m3),
                    timeout => time_reached(),
                })
            }
        },
        _ => panic!("a wait_first has 1 to 4 members"),
    }
}

pub fn wait_all_blocking(ctx: &blocking::WorkflowContext, members: &[Slot]) -> Vec<MemberAnswer> {
    match members {
        [a] => match a {
            Slot::Step(p0) => {
                let (answer,) = ctx.wait_all((p0.clone(),));
                vec![MemberAnswer::from(answer)]
            }
            Slot::Durable(p0) => {
                let (answer,) = ctx.wait_all((p0.clone(),));
                vec![MemberAnswer::from(answer)]
            }
            Slot::Graph(p0) => {
                let (answer,) = ctx.wait_all((p0.clone(),));
                vec![MemberAnswer::from(answer)]
            }
            _ => panic!("a wait_all has only pending members"),
        },
        [a, b] => match (a, b) {
            (Slot::Step(p0), Slot::Step(p1)) => {
                let (a0, a1) = ctx.wait_all((p0.clone(), p1.clone()));
                vec![MemberAnswer::from(a0), MemberAnswer::from(a1)]
            }
            (Slot::Step(p0), Slot::Durable(p1)) => {
                let (a0, a1) = ctx.wait_all((p0.clone(), p1.clone()));
                vec![MemberAnswer::from(a0), MemberAnswer::from(a1)]
            }
            (Slot::Step(p0), Slot::Graph(p1)) => {
                let (a0, a1) = ctx.wait_all((p0.clone(), p1.clone()));
                vec![MemberAnswer::from(a0), MemberAnswer::from(a1)]
            }
            (Slot::Durable(p0), Slot::Step(p1)) => {
                let (a0, a1) = ctx.wait_all((p0.clone(), p1.clone()));
                vec![MemberAnswer::from(a0), MemberAnswer::from(a1)]
            }
            (Slot::Durable(p0), Slot::Durable(p1)) => {
                let (a0, a1) = ctx.wait_all((p0.clone(), p1.clone()));
                vec![MemberAnswer::from(a0), MemberAnswer::from(a1)]
            }
            (Slot::Durable(p0), Slot::Graph(p1)) => {
                let (a0, a1) = ctx.wait_all((p0.clone(), p1.clone()));
                vec![MemberAnswer::from(a0), MemberAnswer::from(a1)]
            }
            (Slot::Graph(p0), Slot::Step(p1)) => {
                let (a0, a1) = ctx.wait_all((p0.clone(), p1.clone()));
                vec![MemberAnswer::from(a0), MemberAnswer::from(a1)]
            }
            (Slot::Graph(p0), Slot::Durable(p1)) => {
                let (a0, a1) = ctx.wait_all((p0.clone(), p1.clone()));
                vec![MemberAnswer::from(a0), MemberAnswer::from(a1)]
            }
            (Slot::Graph(p0), Slot::Graph(p1)) => {
                let (a0, a1) = ctx.wait_all((p0.clone(), p1.clone()));
                vec![MemberAnswer::from(a0), MemberAnswer::from(a1)]
            }
            _ => panic!("a wait_all has only pending members"),
        },
        [a, b, c] => match (a, b, c) {
            (Slot::Step(p0), Slot::Step(p1), Slot::Step(p2)) => {
                let (a0, a1, a2) = ctx.wait_all((p0.clone(), p1.clone(), p2.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                ]
            }
            (Slot::Step(p0), Slot::Step(p1), Slot::Durable(p2)) => {
                let (a0, a1, a2) = ctx.wait_all((p0.clone(), p1.clone(), p2.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                ]
            }
            (Slot::Step(p0), Slot::Step(p1), Slot::Graph(p2)) => {
                let (a0, a1, a2) = ctx.wait_all((p0.clone(), p1.clone(), p2.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                ]
            }
            (Slot::Step(p0), Slot::Durable(p1), Slot::Step(p2)) => {
                let (a0, a1, a2) = ctx.wait_all((p0.clone(), p1.clone(), p2.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                ]
            }
            (Slot::Step(p0), Slot::Durable(p1), Slot::Durable(p2)) => {
                let (a0, a1, a2) = ctx.wait_all((p0.clone(), p1.clone(), p2.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                ]
            }
            (Slot::Step(p0), Slot::Durable(p1), Slot::Graph(p2)) => {
                let (a0, a1, a2) = ctx.wait_all((p0.clone(), p1.clone(), p2.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                ]
            }
            (Slot::Step(p0), Slot::Graph(p1), Slot::Step(p2)) => {
                let (a0, a1, a2) = ctx.wait_all((p0.clone(), p1.clone(), p2.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                ]
            }
            (Slot::Step(p0), Slot::Graph(p1), Slot::Durable(p2)) => {
                let (a0, a1, a2) = ctx.wait_all((p0.clone(), p1.clone(), p2.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                ]
            }
            (Slot::Step(p0), Slot::Graph(p1), Slot::Graph(p2)) => {
                let (a0, a1, a2) = ctx.wait_all((p0.clone(), p1.clone(), p2.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                ]
            }
            (Slot::Durable(p0), Slot::Step(p1), Slot::Step(p2)) => {
                let (a0, a1, a2) = ctx.wait_all((p0.clone(), p1.clone(), p2.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                ]
            }
            (Slot::Durable(p0), Slot::Step(p1), Slot::Durable(p2)) => {
                let (a0, a1, a2) = ctx.wait_all((p0.clone(), p1.clone(), p2.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                ]
            }
            (Slot::Durable(p0), Slot::Step(p1), Slot::Graph(p2)) => {
                let (a0, a1, a2) = ctx.wait_all((p0.clone(), p1.clone(), p2.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                ]
            }
            (Slot::Durable(p0), Slot::Durable(p1), Slot::Step(p2)) => {
                let (a0, a1, a2) = ctx.wait_all((p0.clone(), p1.clone(), p2.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                ]
            }
            (Slot::Durable(p0), Slot::Durable(p1), Slot::Durable(p2)) => {
                let (a0, a1, a2) = ctx.wait_all((p0.clone(), p1.clone(), p2.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                ]
            }
            (Slot::Durable(p0), Slot::Durable(p1), Slot::Graph(p2)) => {
                let (a0, a1, a2) = ctx.wait_all((p0.clone(), p1.clone(), p2.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                ]
            }
            (Slot::Durable(p0), Slot::Graph(p1), Slot::Step(p2)) => {
                let (a0, a1, a2) = ctx.wait_all((p0.clone(), p1.clone(), p2.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                ]
            }
            (Slot::Durable(p0), Slot::Graph(p1), Slot::Durable(p2)) => {
                let (a0, a1, a2) = ctx.wait_all((p0.clone(), p1.clone(), p2.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                ]
            }
            (Slot::Durable(p0), Slot::Graph(p1), Slot::Graph(p2)) => {
                let (a0, a1, a2) = ctx.wait_all((p0.clone(), p1.clone(), p2.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                ]
            }
            (Slot::Graph(p0), Slot::Step(p1), Slot::Step(p2)) => {
                let (a0, a1, a2) = ctx.wait_all((p0.clone(), p1.clone(), p2.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                ]
            }
            (Slot::Graph(p0), Slot::Step(p1), Slot::Durable(p2)) => {
                let (a0, a1, a2) = ctx.wait_all((p0.clone(), p1.clone(), p2.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                ]
            }
            (Slot::Graph(p0), Slot::Step(p1), Slot::Graph(p2)) => {
                let (a0, a1, a2) = ctx.wait_all((p0.clone(), p1.clone(), p2.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                ]
            }
            (Slot::Graph(p0), Slot::Durable(p1), Slot::Step(p2)) => {
                let (a0, a1, a2) = ctx.wait_all((p0.clone(), p1.clone(), p2.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                ]
            }
            (Slot::Graph(p0), Slot::Durable(p1), Slot::Durable(p2)) => {
                let (a0, a1, a2) = ctx.wait_all((p0.clone(), p1.clone(), p2.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                ]
            }
            (Slot::Graph(p0), Slot::Durable(p1), Slot::Graph(p2)) => {
                let (a0, a1, a2) = ctx.wait_all((p0.clone(), p1.clone(), p2.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                ]
            }
            (Slot::Graph(p0), Slot::Graph(p1), Slot::Step(p2)) => {
                let (a0, a1, a2) = ctx.wait_all((p0.clone(), p1.clone(), p2.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                ]
            }
            (Slot::Graph(p0), Slot::Graph(p1), Slot::Durable(p2)) => {
                let (a0, a1, a2) = ctx.wait_all((p0.clone(), p1.clone(), p2.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                ]
            }
            (Slot::Graph(p0), Slot::Graph(p1), Slot::Graph(p2)) => {
                let (a0, a1, a2) = ctx.wait_all((p0.clone(), p1.clone(), p2.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                ]
            }
            _ => panic!("a wait_all has only pending members"),
        },
        [a, b, c, d] => match (a, b, c, d) {
            (Slot::Step(p0), Slot::Step(p1), Slot::Step(p2), Slot::Step(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Step(p0), Slot::Step(p1), Slot::Step(p2), Slot::Durable(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Step(p0), Slot::Step(p1), Slot::Step(p2), Slot::Graph(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Step(p0), Slot::Step(p1), Slot::Durable(p2), Slot::Step(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Step(p0), Slot::Step(p1), Slot::Durable(p2), Slot::Durable(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Step(p0), Slot::Step(p1), Slot::Durable(p2), Slot::Graph(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Step(p0), Slot::Step(p1), Slot::Graph(p2), Slot::Step(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Step(p0), Slot::Step(p1), Slot::Graph(p2), Slot::Durable(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Step(p0), Slot::Step(p1), Slot::Graph(p2), Slot::Graph(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Step(p0), Slot::Durable(p1), Slot::Step(p2), Slot::Step(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Step(p0), Slot::Durable(p1), Slot::Step(p2), Slot::Durable(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Step(p0), Slot::Durable(p1), Slot::Step(p2), Slot::Graph(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Step(p0), Slot::Durable(p1), Slot::Durable(p2), Slot::Step(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Step(p0), Slot::Durable(p1), Slot::Durable(p2), Slot::Durable(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Step(p0), Slot::Durable(p1), Slot::Durable(p2), Slot::Graph(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Step(p0), Slot::Durable(p1), Slot::Graph(p2), Slot::Step(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Step(p0), Slot::Durable(p1), Slot::Graph(p2), Slot::Durable(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Step(p0), Slot::Durable(p1), Slot::Graph(p2), Slot::Graph(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Step(p0), Slot::Graph(p1), Slot::Step(p2), Slot::Step(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Step(p0), Slot::Graph(p1), Slot::Step(p2), Slot::Durable(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Step(p0), Slot::Graph(p1), Slot::Step(p2), Slot::Graph(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Step(p0), Slot::Graph(p1), Slot::Durable(p2), Slot::Step(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Step(p0), Slot::Graph(p1), Slot::Durable(p2), Slot::Durable(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Step(p0), Slot::Graph(p1), Slot::Durable(p2), Slot::Graph(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Step(p0), Slot::Graph(p1), Slot::Graph(p2), Slot::Step(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Step(p0), Slot::Graph(p1), Slot::Graph(p2), Slot::Durable(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Step(p0), Slot::Graph(p1), Slot::Graph(p2), Slot::Graph(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Durable(p0), Slot::Step(p1), Slot::Step(p2), Slot::Step(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Durable(p0), Slot::Step(p1), Slot::Step(p2), Slot::Durable(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Durable(p0), Slot::Step(p1), Slot::Step(p2), Slot::Graph(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Durable(p0), Slot::Step(p1), Slot::Durable(p2), Slot::Step(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Durable(p0), Slot::Step(p1), Slot::Durable(p2), Slot::Durable(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Durable(p0), Slot::Step(p1), Slot::Durable(p2), Slot::Graph(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Durable(p0), Slot::Step(p1), Slot::Graph(p2), Slot::Step(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Durable(p0), Slot::Step(p1), Slot::Graph(p2), Slot::Durable(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Durable(p0), Slot::Step(p1), Slot::Graph(p2), Slot::Graph(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Durable(p0), Slot::Durable(p1), Slot::Step(p2), Slot::Step(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Durable(p0), Slot::Durable(p1), Slot::Step(p2), Slot::Durable(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Durable(p0), Slot::Durable(p1), Slot::Step(p2), Slot::Graph(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Durable(p0), Slot::Durable(p1), Slot::Durable(p2), Slot::Step(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Durable(p0), Slot::Durable(p1), Slot::Durable(p2), Slot::Durable(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Durable(p0), Slot::Durable(p1), Slot::Durable(p2), Slot::Graph(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Durable(p0), Slot::Durable(p1), Slot::Graph(p2), Slot::Step(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Durable(p0), Slot::Durable(p1), Slot::Graph(p2), Slot::Durable(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Durable(p0), Slot::Durable(p1), Slot::Graph(p2), Slot::Graph(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Durable(p0), Slot::Graph(p1), Slot::Step(p2), Slot::Step(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Durable(p0), Slot::Graph(p1), Slot::Step(p2), Slot::Durable(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Durable(p0), Slot::Graph(p1), Slot::Step(p2), Slot::Graph(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Durable(p0), Slot::Graph(p1), Slot::Durable(p2), Slot::Step(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Durable(p0), Slot::Graph(p1), Slot::Durable(p2), Slot::Durable(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Durable(p0), Slot::Graph(p1), Slot::Durable(p2), Slot::Graph(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Durable(p0), Slot::Graph(p1), Slot::Graph(p2), Slot::Step(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Durable(p0), Slot::Graph(p1), Slot::Graph(p2), Slot::Durable(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Durable(p0), Slot::Graph(p1), Slot::Graph(p2), Slot::Graph(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Graph(p0), Slot::Step(p1), Slot::Step(p2), Slot::Step(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Graph(p0), Slot::Step(p1), Slot::Step(p2), Slot::Durable(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Graph(p0), Slot::Step(p1), Slot::Step(p2), Slot::Graph(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Graph(p0), Slot::Step(p1), Slot::Durable(p2), Slot::Step(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Graph(p0), Slot::Step(p1), Slot::Durable(p2), Slot::Durable(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Graph(p0), Slot::Step(p1), Slot::Durable(p2), Slot::Graph(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Graph(p0), Slot::Step(p1), Slot::Graph(p2), Slot::Step(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Graph(p0), Slot::Step(p1), Slot::Graph(p2), Slot::Durable(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Graph(p0), Slot::Step(p1), Slot::Graph(p2), Slot::Graph(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Graph(p0), Slot::Durable(p1), Slot::Step(p2), Slot::Step(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Graph(p0), Slot::Durable(p1), Slot::Step(p2), Slot::Durable(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Graph(p0), Slot::Durable(p1), Slot::Step(p2), Slot::Graph(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Graph(p0), Slot::Durable(p1), Slot::Durable(p2), Slot::Step(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Graph(p0), Slot::Durable(p1), Slot::Durable(p2), Slot::Durable(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Graph(p0), Slot::Durable(p1), Slot::Durable(p2), Slot::Graph(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Graph(p0), Slot::Durable(p1), Slot::Graph(p2), Slot::Step(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Graph(p0), Slot::Durable(p1), Slot::Graph(p2), Slot::Durable(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Graph(p0), Slot::Durable(p1), Slot::Graph(p2), Slot::Graph(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Graph(p0), Slot::Graph(p1), Slot::Step(p2), Slot::Step(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Graph(p0), Slot::Graph(p1), Slot::Step(p2), Slot::Durable(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Graph(p0), Slot::Graph(p1), Slot::Step(p2), Slot::Graph(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Graph(p0), Slot::Graph(p1), Slot::Durable(p2), Slot::Step(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Graph(p0), Slot::Graph(p1), Slot::Durable(p2), Slot::Durable(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Graph(p0), Slot::Graph(p1), Slot::Durable(p2), Slot::Graph(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Graph(p0), Slot::Graph(p1), Slot::Graph(p2), Slot::Step(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Graph(p0), Slot::Graph(p1), Slot::Graph(p2), Slot::Durable(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            (Slot::Graph(p0), Slot::Graph(p1), Slot::Graph(p2), Slot::Graph(p3)) => {
                let (a0, a1, a2, a3) =
                    ctx.wait_all((p0.clone(), p1.clone(), p2.clone(), p3.clone()));
                vec![
                    MemberAnswer::from(a0),
                    MemberAnswer::from(a1),
                    MemberAnswer::from(a2),
                    MemberAnswer::from(a3),
                ]
            }
            _ => panic!("a wait_all has only pending members"),
        },
        _ => panic!("a wait_all has 1 to 4 members"),
    }
}
