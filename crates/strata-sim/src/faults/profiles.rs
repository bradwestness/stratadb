//! Deterministic fault-schedule generators for each [`SimProfile`].

use rand::RngCore;
use rand::rngs::SmallRng;

use crate::log_device::LogFaults;
use crate::object_store::ObjectStoreFaults;
use crate::transport::NetworkFaults;

use super::{FaultEvent, ScheduledFault, SimProfile};

pub(super) fn generate_events(
    profile: SimProfile,
    rng: &mut SmallRng,
    nodes: &[String],
    zones: &[String],
    horizon_ms: u64,
    out: &mut Vec<ScheduledFault>,
) {
    match profile {
        SimProfile::Smoke => gen_smoke(rng, nodes, horizon_ms, out),
        SimProfile::Safe => gen_safe(rng, nodes, horizon_ms, out),
        SimProfile::ZoneCut => gen_zone_cut(rng, zones, horizon_ms, out),
        SimProfile::Degraded => gen_degraded(rng, nodes, zones, horizon_ms, out),
        SimProfile::Split => gen_split(rng, nodes, horizon_ms, out),
        SimProfile::OsDown => gen_os_down(rng, horizon_ms, out),
        SimProfile::Skew => gen_skew(rng, nodes, horizon_ms, out),
        SimProfile::Storage => gen_storage(rng, nodes, horizon_ms, out),
        SimProfile::ProfileSwitch => gen_profile_switch(rng, nodes, horizon_ms, out),
        SimProfile::NightlyFuzz => gen_nightly_fuzz(rng, nodes, zones, horizon_ms, out),
    }
}

fn pick<'a>(rng: &mut SmallRng, items: &'a [String]) -> &'a str {
    let idx = usize::try_from(rng.next_u64() % (items.len() as u64)).unwrap_or(0);
    &items[idx]
}

fn rand_range(rng: &mut SmallRng, low: u64, high: u64) -> u64 {
    if high <= low {
        return low;
    }
    let span = u128::from(high - low) + 1;
    let offset = u64::try_from(u128::from(rng.next_u64()) % span).unwrap_or(0);
    low.saturating_add(offset)
}

fn gen_storage(
    rng: &mut SmallRng,
    nodes: &[String],
    horizon_ms: u64,
    out: &mut Vec<ScheduledFault>,
) {
    out.push(ScheduledFault {
        at_ms: 0,
        event: FaultEvent::SetObjectStoreFaults {
            faults: ObjectStoreFaults {
                unavailable_prob: 0.04,
                throttle_prob: 0.06,
                indeterminate_prob: 0.04,
                outage: false,
                min_latency_ms: 5,
                max_latency_ms: 40,
            },
        },
    });
    let victim = pick(rng, nodes).to_owned();
    let t_crash = rand_range(rng, horizon_ms / 3, horizon_ms / 2);
    let t_restart = (t_crash + 150).min(horizon_ms.saturating_sub(1));
    out.push(ScheduledFault {
        at_ms: t_crash,
        event: FaultEvent::CrashNode {
            node_id: victim.clone(),
            wipe_disk: false,
        },
    });
    out.push(ScheduledFault {
        at_ms: t_restart,
        event: FaultEvent::RestartNode { node_id: victim },
    });
    out.push(ScheduledFault {
        at_ms: horizon_ms.saturating_mul(3) / 4,
        event: FaultEvent::HealAll,
    });
}

fn gen_smoke(rng: &mut SmallRng, nodes: &[String], horizon_ms: u64, out: &mut Vec<ScheduledFault>) {
    let victim = pick(rng, nodes).to_owned();
    let t_crash = rand_range(rng, horizon_ms / 4, horizon_ms / 2);
    let t_restart = (t_crash + 200).min(horizon_ms.saturating_sub(1));
    out.push(ScheduledFault {
        at_ms: t_crash,
        event: FaultEvent::CrashNode {
            node_id: victim.clone(),
            wipe_disk: false,
        },
    });
    out.push(ScheduledFault {
        at_ms: t_restart,
        event: FaultEvent::RestartNode { node_id: victim },
    });
    out.push(ScheduledFault {
        at_ms: horizon_ms.saturating_mul(3) / 4,
        event: FaultEvent::HealAll,
    });
}

fn gen_safe(rng: &mut SmallRng, nodes: &[String], horizon_ms: u64, out: &mut Vec<ScheduledFault>) {
    out.push(ScheduledFault {
        at_ms: 0,
        event: FaultEvent::SetNetworkFaults {
            faults: NetworkFaults {
                min_delay_ms: 1,
                max_delay_ms: 15,
                drop_prob: 0.05,
                duplicate_prob: 0.05,
                stream_break_prob: 0.03,
            },
        },
    });
    out.push(ScheduledFault {
        at_ms: 0,
        event: FaultEvent::SetObjectStoreFaults {
            faults: ObjectStoreFaults {
                unavailable_prob: 0.05,
                throttle_prob: 0.03,
                indeterminate_prob: 0.05,
                outage: false,
                min_latency_ms: 2,
                max_latency_ms: 25,
            },
        },
    });
    for _ in 0..3 {
        let victim = pick(rng, nodes).to_owned();
        let t = rand_range(rng, 50, horizon_ms.saturating_mul(3) / 5);
        out.push(ScheduledFault {
            at_ms: t,
            event: FaultEvent::SetLogFaults {
                node_id: victim.clone(),
                faults: LogFaults {
                    sync_delay_ms: rand_range(rng, 2, 40),
                    io_error_prob: 0.02,
                    corrupt: false,
                },
            },
        });
        out.push(ScheduledFault {
            at_ms: t.saturating_add(30),
            event: FaultEvent::CrashNode {
                node_id: victim.clone(),
                wipe_disk: false,
            },
        });
        out.push(ScheduledFault {
            at_ms: t.saturating_add(180).min(horizon_ms),
            event: FaultEvent::RestartNode { node_id: victim },
        });
    }
    if nodes.len() >= 2 {
        let a = nodes[0].clone();
        let b = nodes[1].clone();
        let t_part = rand_range(rng, horizon_ms / 5, horizon_ms / 2);
        out.push(ScheduledFault {
            at_ms: t_part,
            event: FaultEvent::PartitionLink {
                from: a.clone(),
                to: b.clone(),
            },
        });
        out.push(ScheduledFault {
            at_ms: t_part.saturating_add(250).min(horizon_ms),
            event: FaultEvent::HealLink { from: a, to: b },
        });
    }
    out.push(ScheduledFault {
        at_ms: horizon_ms.saturating_mul(4) / 5,
        event: FaultEvent::HealAll,
    });
}

fn gen_zone_cut(
    rng: &mut SmallRng,
    zones: &[String],
    horizon_ms: u64,
    out: &mut Vec<ScheduledFault>,
) {
    if zones.is_empty() {
        return;
    }
    let zone = pick(rng, zones).to_owned();
    let t_cut = rand_range(rng, horizon_ms / 6, horizon_ms / 3);
    let t_heal = rand_range(rng, horizon_ms / 2, horizon_ms.saturating_mul(3) / 4);
    out.push(ScheduledFault {
        at_ms: t_cut,
        event: FaultEvent::CutZone { zone: zone.clone() },
    });
    out.push(ScheduledFault {
        at_ms: t_heal,
        event: FaultEvent::HealZone { zone },
    });
}

fn gen_degraded(
    rng: &mut SmallRng,
    nodes: &[String],
    zones: &[String],
    horizon_ms: u64,
    out: &mut Vec<ScheduledFault>,
) {
    gen_zone_cut(rng, zones, horizon_ms, out);
    let survivor = pick(rng, nodes).to_owned();
    let t_wipe = rand_range(rng, horizon_ms / 3, horizon_ms / 2);
    out.push(ScheduledFault {
        at_ms: t_wipe,
        event: FaultEvent::CrashNode {
            node_id: survivor.clone(),
            wipe_disk: true,
        },
    });
    out.push(ScheduledFault {
        at_ms: t_wipe.saturating_add(200).min(horizon_ms),
        event: FaultEvent::RestartNode { node_id: survivor },
    });
    out.push(ScheduledFault {
        at_ms: horizon_ms.saturating_mul(4) / 5,
        event: FaultEvent::HealAll,
    });
}

fn gen_split(rng: &mut SmallRng, nodes: &[String], horizon_ms: u64, out: &mut Vec<ScheduledFault>) {
    let victim = pick(rng, nodes).to_owned();
    let t_crash = rand_range(rng, 10, horizon_ms.min(500));
    out.push(ScheduledFault {
        at_ms: t_crash,
        event: FaultEvent::CrashNode {
            node_id: victim.clone(),
            wipe_disk: false,
        },
    });
    out.push(ScheduledFault {
        at_ms: t_crash.saturating_add(150).min(horizon_ms),
        event: FaultEvent::RestartNode { node_id: victim },
    });
}

fn gen_os_down(rng: &mut SmallRng, horizon_ms: u64, out: &mut Vec<ScheduledFault>) {
    let t_down = rand_range(rng, horizon_ms / 5, horizon_ms / 3);
    let t_up = rand_range(rng, horizon_ms / 2, horizon_ms.saturating_mul(3) / 4);
    out.push(ScheduledFault {
        at_ms: t_down,
        event: FaultEvent::SetObjectStoreFaults {
            faults: ObjectStoreFaults {
                outage: true,
                ..ObjectStoreFaults::default()
            },
        },
    });
    out.push(ScheduledFault {
        at_ms: t_up,
        event: FaultEvent::SetObjectStoreFaults {
            faults: ObjectStoreFaults::default(),
        },
    });
}

fn gen_skew(rng: &mut SmallRng, nodes: &[String], horizon_ms: u64, out: &mut Vec<ScheduledFault>) {
    for node_id in nodes {
        let sign = if (rng.next_u64() & 1) == 0 {
            1_i64
        } else {
            -1_i64
        };
        let offset_us = sign * i64::try_from(rand_range(rng, 50_000, 30_000_000)).unwrap_or(0);
        out.push(ScheduledFault {
            at_ms: rand_range(rng, 0, horizon_ms / 3),
            event: FaultEvent::SetWallSkew {
                node_id: node_id.clone(),
                offset_us,
            },
        });
    }
    let paused = pick(rng, nodes).to_owned();
    out.push(ScheduledFault {
        at_ms: rand_range(rng, horizon_ms / 3, horizon_ms / 2),
        event: FaultEvent::VmPause {
            node_id: paused,
            duration_ms: rand_range(rng, 100, 1500),
        },
    });
}

fn gen_profile_switch(
    rng: &mut SmallRng,
    nodes: &[String],
    horizon_ms: u64,
    out: &mut Vec<ScheduledFault>,
) {
    let victim = pick(rng, nodes).to_owned();
    let t_crash = rand_range(rng, horizon_ms / 5, horizon_ms / 2);
    out.push(ScheduledFault {
        at_ms: 0,
        event: FaultEvent::SetObjectStoreFaults {
            faults: ObjectStoreFaults {
                unavailable_prob: 0.03,
                throttle_prob: 0.05,
                indeterminate_prob: 0.03,
                outage: false,
                min_latency_ms: 2,
                max_latency_ms: 15,
            },
        },
    });
    out.push(ScheduledFault {
        at_ms: t_crash,
        event: FaultEvent::CrashNode {
            node_id: victim.clone(),
            wipe_disk: false,
        },
    });
    out.push(ScheduledFault {
        at_ms: t_crash.saturating_add(120).min(horizon_ms),
        event: FaultEvent::RestartNode { node_id: victim },
    });
}

fn gen_nightly_fuzz(
    rng: &mut SmallRng,
    nodes: &[String],
    zones: &[String],
    horizon_ms: u64,
    out: &mut Vec<ScheduledFault>,
) {
    gen_storage(rng, nodes, horizon_ms, out);
    gen_zone_cut(rng, zones, horizon_ms, out);
    gen_skew(rng, nodes, horizon_ms, out);
    out.push(ScheduledFault {
        at_ms: horizon_ms.saturating_mul(4) / 5,
        event: FaultEvent::HealAll,
    });
}
