//! Deterministic fault profiles, fault schedule generation, execution trace hashing,
//! and seeded failure replay artifacts.

use std::collections::BTreeMap;
use std::fmt;

use rand::rngs::SmallRng;
use rand::{RngCore, SeedableRng};
use serde::{Deserialize, Serialize};

use crate::log_device::LogFaults;
use crate::object_store::ObjectStoreFaults;
use crate::transport::NetworkFaults;

/// Named simulation fault profiles matching `docs/simulation.md`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum SimProfile {
    /// Fast sanity profile with light transient faults.
    Smoke,
    /// Mixed crashes, asymmetric/symmetric partitions, and slow disks.
    Safe,
    /// Prolonged zone isolation followed by zone heal.
    ZoneCut,
    /// Zone isolation combined with survivor disk wipe and object-store stress.
    Degraded,
    /// Crashes injected tightly around split seal boundaries.
    Split,
    /// Total object-store outage and recovery (verifying storm guard).
    OsDown,
    /// Wall-clock jumps and VM pauses (verifying HLC drift bounds).
    Skew,
}

impl fmt::Display for SimProfile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = match self {
            Self::Smoke => "smoke",
            Self::Safe => "safe",
            Self::ZoneCut => "zonecut",
            Self::Degraded => "degraded",
            Self::Split => "split",
            Self::OsDown => "osdown",
            Self::Skew => "skew",
        };
        f.write_str(name)
    }
}

/// One injectable fault action applied to a [`crate::SimCluster`] at a virtual timestamp.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case")]
pub enum FaultEvent {
    CrashNode { node_id: String, wipe_disk: bool },
    RestartNode { node_id: String },
    PartitionLink { from: String, to: String },
    HealLink { from: String, to: String },
    PartitionPair { a: String, b: String },
    HealPair { a: String, b: String },
    CutZone { zone: String },
    HealZone { zone: String },
    SetNetworkFaults { faults: NetworkFaults },
    SetObjectStoreFaults { faults: ObjectStoreFaults },
    BlockObjectStoreForNode { node_id: String, blocked: bool },
    SetLogFaults { node_id: String, faults: LogFaults },
    SetWallSkew { node_id: String, offset_us: i64 },
    VmPause { node_id: String, duration_ms: u64 },
    HealAll,
}

/// One timestamped fault in a deterministic [`FaultSchedule`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ScheduledFault {
    /// Virtual monotonic time in milliseconds when this fault triggers.
    pub at_ms: u64,
    pub event: FaultEvent,
}

/// Deterministic timeline of faults generated from `(seed, profile, topology)`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct FaultSchedule {
    #[serde(with = "seed_serde")]
    pub seed: u64,
    pub profile: SimProfile,
    pub horizon_ms: u64,
    pub events: Vec<ScheduledFault>,
}

impl FaultSchedule {
    /// Generates a deterministic fault schedule for `nodes` (`node_id -> zone`) up to `horizon_ms`.
    #[must_use]
    pub fn generate(
        seed: u64,
        profile: SimProfile,
        nodes: &BTreeMap<String, String>,
        horizon_ms: u64,
    ) -> Self {
        let mut rng = SmallRng::seed_from_u64(seed ^ profile_salt(profile));
        let node_ids: Vec<String> = nodes.keys().cloned().collect();
        let mut zones: Vec<String> = nodes.values().cloned().collect();
        zones.sort();
        zones.dedup();

        let mut events = Vec::new();
        if !node_ids.is_empty() && horizon_ms > 0 {
            match profile {
                SimProfile::Smoke => gen_smoke(&mut rng, &node_ids, horizon_ms, &mut events),
                SimProfile::Safe => gen_safe(&mut rng, &node_ids, horizon_ms, &mut events),
                SimProfile::ZoneCut => gen_zone_cut(&mut rng, &zones, horizon_ms, &mut events),
                SimProfile::Degraded => {
                    gen_degraded(&mut rng, &node_ids, &zones, horizon_ms, &mut events);
                }
                SimProfile::Split => gen_split(&mut rng, &node_ids, horizon_ms, &mut events),
                SimProfile::OsDown => gen_os_down(&mut rng, horizon_ms, &mut events),
                SimProfile::Skew => gen_skew(&mut rng, &node_ids, horizon_ms, &mut events),
            }
        }
        events.sort_by_key(|ev| ev.at_ms);

        Self {
            seed,
            profile,
            horizon_ms,
            events,
        }
    }
}

const fn profile_salt(profile: SimProfile) -> u64 {
    match profile {
        SimProfile::Smoke => 0x51A0_0001,
        SimProfile::Safe => 0x51A0_0002,
        SimProfile::ZoneCut => 0x51A0_0003,
        SimProfile::Degraded => 0x51A0_0004,
        SimProfile::Split => 0x51A0_0005,
        SimProfile::OsDown => 0x51A0_0006,
        SimProfile::Skew => 0x51A0_0007,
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

/// One recorded event inside a deterministic [`SimTrace`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TraceEvent {
    pub at_ms: u64,
    pub tag: String,
    pub detail: String,
}

/// Deterministic execution trace with an FNV-1a 64-bit replay hash.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SimTrace {
    pub events: Vec<TraceEvent>,
}

impl SimTrace {
    /// Appends a trace event at virtual time `at_ms`.
    pub fn record(&mut self, at_ms: u64, tag: impl Into<String>, detail: impl Into<String>) {
        self.events.push(TraceEvent {
            at_ms,
            tag: tag.into(),
            detail: detail.into(),
        });
    }

    /// Computes a deterministic 64-bit FNV-1a hash of the entire trace.
    #[must_use]
    pub fn hash(&self) -> u64 {
        let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
        for ev in &self.events {
            fnv_mix(&mut hash, &ev.at_ms.to_le_bytes());
            fnv_mix(&mut hash, ev.tag.as_bytes());
            fnv_mix(&mut hash, &[0xFF]);
            fnv_mix(&mut hash, ev.detail.as_bytes());
            fnv_mix(&mut hash, &[0x00]);
        }
        hash
    }
}

fn fnv_mix(hash: &mut u64, bytes: &[u8]) {
    for &b in bytes {
        *hash ^= u64::from(b);
        *hash = hash.wrapping_mul(0x0000_0100_0000_01B3);
    }
}

/// Self-contained replay artifact emitted when a simulation invariant fails.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct FailureArtifact {
    #[serde(with = "seed_serde")]
    pub seed: u64,
    pub profile: SimProfile,
    pub trace_hash: String,
    pub invariant: String,
    pub message: String,
    pub context: BTreeMap<String, String>,
    pub schedule: FaultSchedule,
    pub trace: SimTrace,
}

impl FailureArtifact {
    /// Renders the failure artifact as deterministic TOML for CI logs or local replay.
    pub fn to_toml(&self) -> Result<String, toml::ser::Error> {
        toml::to_string_pretty(self)
    }

    /// Parses a previously saved TOML failure artifact back into memory.
    pub fn from_toml(raw: &str) -> Result<Self, toml::de::Error> {
        toml::from_str(raw)
    }
}

mod seed_serde {
    use std::fmt;

    use serde::de::{self, Visitor};
    use serde::{Deserializer, Serializer};

    #[allow(clippy::trivially_copy_pass_by_ref)]
    pub(super) fn serialize<S: Serializer>(seed: &u64, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&format!("{seed:#018x}"))
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<u64, D::Error> {
        struct SeedVisitor;

        impl Visitor<'_> for SeedVisitor {
            type Value = u64;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a u64 integer or hex/decimal seed string")
            }

            fn visit_u64<E: de::Error>(self, v: u64) -> Result<u64, E> {
                Ok(v)
            }

            fn visit_i64<E: de::Error>(self, v: i64) -> Result<u64, E> {
                u64::try_from(v).map_err(|_| E::custom("negative seed"))
            }

            fn visit_str<E: de::Error>(self, v: &str) -> Result<u64, E> {
                let trimmed = v.trim();
                if let Some(hex) = trimmed
                    .strip_prefix("0x")
                    .or_else(|| trimmed.strip_prefix("0X"))
                {
                    u64::from_str_radix(hex, 16).map_err(E::custom)
                } else {
                    trimmed.parse::<u64>().map_err(E::custom)
                }
            }
        }

        deserializer.deserialize_any(SeedVisitor)
    }
}
