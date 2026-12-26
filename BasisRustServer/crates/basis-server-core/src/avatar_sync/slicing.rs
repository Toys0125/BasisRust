//! Stable receiver rosters, cycle boundaries and adaptive tick pacing.

use super::{AvatarSyncConfig, AvatarSyncSystem, PeerFrame, PeerIdMap};
use basis_protocol::channels;
use basis_transport::PeerId;
use std::{sync::Arc, time::Instant};

pub(super) const AVATAR_TICK_INTERVAL_MS: u64 = 4;
const MAX_AVATAR_TICK_INTERVAL_MS: u64 = 12;

pub(super) const MAX_SLICE_COUNT: usize = 32;

// Windows socket flushes cost more than Linux's receive/send path. A larger
// work budget avoids cutting receiver cadence while the machine has capacity.
#[cfg(windows)]
pub(crate) const DEFAULT_AVATAR_TICK_BUDGET_MS: f64 = 6.0;
#[cfg(not(windows))]
pub(crate) const DEFAULT_AVATAR_TICK_BUDGET_MS: f64 = 3.0;
#[cfg(target_os = "linux")]
pub(crate) const DEFAULT_AVATAR_RECEIVER_CYCLE_BUDGET_MS: f64 = 35.0;
#[cfg(not(target_os = "linux"))]
pub(crate) const DEFAULT_AVATAR_RECEIVER_CYCLE_BUDGET_MS: f64 = 180.0;

#[derive(Debug, Clone)]
struct ReceiverCycle {
    roster: Vec<(PeerId, u64)>,
    cursor: usize,
    slice_count: usize,
    started_at: Instant,
}

pub(super) struct ReceiverSlicePlan {
    pub(super) receiver_cycle: usize,
    pub(super) tick_period_ms: u64,
    pub(super) receivers: Vec<PeerFrame>,
    pub(super) effective_tick_interval_ms: u64,
    pub(super) bypass_empty: bool,
}

#[derive(Debug, Clone)]
pub(super) struct SliceState {
    slice_count: usize,
    cycle: Option<ReceiverCycle>,
    pub(super) tick_period_ms: u64,
    pub(super) smoothed_tick_micros: u64,
    pub(super) last_completed_cycle_micros: u64,
}

impl Default for SliceState {
    fn default() -> Self {
        Self {
            slice_count: 1,
            cycle: None,
            tick_period_ms: AVATAR_TICK_INTERVAL_MS,
            smoothed_tick_micros: 0,
            last_completed_cycle_micros: 0,
        }
    }
}

impl SliceState {
    pub(super) fn reset_cycle(&mut self) {
        self.cycle = None;
    }

    pub(super) fn active_slice_count(&self) -> usize {
        self.cycle
            .as_ref()
            .map_or(self.slice_count, |cycle| cycle.slice_count)
    }

    pub(super) fn clamp_to(&mut self, config: &AvatarSyncConfig) {
        self.slice_count = self
            .slice_count
            .clamp(config.min_receiver_slices, config.max_receiver_slices);
    }
}

impl AvatarSyncSystem {
    pub(super) fn advance_slice_state(
        &self,
        peer_states: &[PeerFrame],
        config: &AvatarSyncConfig,
    ) -> ReceiverSlicePlan {
        let bypass_empty = self.bypass_reduction_ids.is_empty();
        let mut state = self.slice_state.lock();

        let mut fresh_cycle = false;
        if peer_states.len() <= 1 {
            // There is no recipient work with zero or one authenticated active avatar.
            // Terminate the old roster instead of letting departed peers linger in it.
            state.cycle = None;
        } else if state
            .cycle
            .as_ref()
            .is_none_or(|cycle| cycle.cursor >= cycle.roster.len())
        {
            // Membership is frozen for one bounded cycle. New arrivals join at the next
            // boundary; departures are skipped as their IDs are resolved below.
            let roster = peer_states
                .iter()
                .map(|(peer_id, avatar)| (*peer_id, avatar.incarnation))
                .collect::<Vec<_>>();
            let minimum = config.min_receiver_slices.max(1);
            let maximum = config.max_receiver_slices.max(minimum).min(MAX_SLICE_COUNT);
            state.slice_count = state.slice_count.clamp(minimum, maximum);
            let started_at = Instant::now();
            if let Some(previous) = &state.cycle {
                // Start to start includes the final paced wait and scheduling jitter.
                state.last_completed_cycle_micros =
                    started_at.duration_since(previous.started_at).as_micros() as u64;
            }
            state.cycle = Some(ReceiverCycle {
                roster,
                cursor: 0,
                slice_count: state.slice_count,
                started_at,
            });
            fresh_cycle = true;
        }

        let mut selected = Vec::new();
        let receiver_cycle = if let Some(cycle) = state.cycle.as_mut() {
            if fresh_cycle && cycle.slice_count == 1 {
                cycle.cursor = cycle.roster.len();
                selected = peer_states.to_vec();
            } else {
                let mut current =
                    PeerIdMap::with_capacity_and_hasher(peer_states.len(), Default::default());
                for (index, (peer_id, avatar)) in peer_states.iter().enumerate() {
                    current.insert(*peer_id, (index, avatar.incarnation));
                }
                let selected_indices = select_receiver_cycle_indices(cycle, &current);
                selected.reserve(selected_indices.len());
                for index in selected_indices {
                    selected.push((peer_states[index].0, Arc::clone(&peer_states[index].1)));
                }
            }
            receiver_cycle_length(cycle.roster.len(), cycle.slice_count)
        } else {
            0
        };

        state.tick_period_ms = next_tick_period_ms(
            state.tick_period_ms,
            state.smoothed_tick_micros,
            receiver_cycle,
            bypass_empty,
            config,
        );
        let effective_tick_interval_ms = state
            .tick_period_ms
            .max(state.smoothed_tick_micros.div_ceil(1_000));
        ReceiverSlicePlan {
            receiver_cycle,
            tick_period_ms: state.tick_period_ms,
            receivers: selected,
            effective_tick_interval_ms,
            bypass_empty,
        }
    }

    pub(super) fn adapt_slice_count(
        &self,
        elapsed_micros: u64,
        config: &AvatarSyncConfig,
        finished_at: Instant,
    ) {
        let mut state = self.slice_state.lock();
        state.smoothed_tick_micros = if state.smoothed_tick_micros == 0 {
            elapsed_micros
        } else {
            ((state.smoothed_tick_micros as f64 * 0.85) + (elapsed_micros as f64 * 0.15)) as u64
        };

        let Some(cycle) = state.cycle.as_ref() else {
            return;
        };
        if cycle.cursor < cycle.roster.len() {
            return;
        }

        // Choose the next geometry only once per completed cycle. This keeps the
        // in-flight roster and its slice width stable while adapting from effective
        // receiver-cycle lengths rather than requested slice counts.
        let active_slices = cycle.slice_count;
        let min_slices = config.min_receiver_slices.max(1);
        let max_slices = config
            .max_receiver_slices
            .max(min_slices)
            .min(MAX_SLICE_COUNT);
        let current_target = state.slice_count.clamp(min_slices, max_slices);
        let tick_budget_micros = (config.tick_budget_ms.max(1.0) * 1000.0) as u64;
        let cycle_budget_micros = (config.receiver_cycle_budget_ms.max(1.0) * 1000.0) as u64;
        // The final wait is still ahead of us. Project it for this decision.
        let period_us = state.tick_period_ms * 1_000;
        let cycle_elapsed_micros = (finished_at.duration_since(cycle.started_at).as_micros()
            as u64)
            .saturating_add(period_us.saturating_sub(elapsed_micros));
        // While pacing, let the longer period absorb work before adding slices.
        // Otherwise a full pass over budget and two short halves fight each other.
        let tick_budget_micros = if state.tick_period_ms > AVATAR_TICK_INTERVAL_MS {
            tick_budget_micros.max(period_us)
        } else {
            tick_budget_micros
        };
        // Keep a 10% overshoot margin before reacting and require 20% headroom
        // before relaxing. The measured wall time includes scheduler and send
        // costs that the old smoothed-tick projection missed.
        let next_slice_count = next_slice_target(
            active_slices,
            current_target,
            min_slices,
            max_slices,
            cycle_elapsed_micros,
            cycle_budget_micros,
            elapsed_micros,
            tick_budget_micros,
        );
        state.slice_count = next_slice_count;
    }
}

#[allow(clippy::too_many_arguments)]
fn next_slice_target(
    active_slices: usize,
    current_target: usize,
    min_slices: usize,
    max_slices: usize,
    cycle_elapsed_micros: u64,
    cycle_budget_micros: u64,
    elapsed_micros: u64,
    tick_budget_micros: u64,
) -> usize {
    if cycle_elapsed_micros > cycle_budget_micros.saturating_mul(110) / 100 {
        let proportional_target = ((active_slices as u128)
            .saturating_mul(cycle_budget_micros as u128)
            .div_ceil(cycle_elapsed_micros.max(1) as u128))
        .min(usize::MAX as u128) as usize;
        current_target
            .min(
                proportional_target
                    .max(min_slices)
                    .min(active_slices.saturating_sub(1).max(min_slices)),
            )
            .clamp(min_slices, max_slices)
    } else if cycle_elapsed_micros < cycle_budget_micros.saturating_mul(80) / 100
        && current_target > min_slices
    {
        current_target - 1
    } else if elapsed_micros > tick_budget_micros && current_target < max_slices {
        current_target + 1
    } else {
        current_target
    }
}

// A receiver pass scans every sender even when very few poses are due. Under
// sustained pressure, batch more updates per pass before spending CPU on another
// scan and UDP flush. Keep at least two opportunities per base send interval
// where the 4 ms floor permits it, counting all slices in one receiver visit.
fn next_tick_period_ms(
    current_ms: u64,
    smoothed_work_us: u64,
    receiver_cycle: usize,
    bypass_empty: bool,
    config: &AvatarSyncConfig,
) -> u64 {
    if receiver_cycle == 0 || !bypass_empty {
        return AVATAR_TICK_INTERVAL_MS;
    }
    let cycle_limit_ms =
        (config.default_interval_ms / 2).min(config.receiver_cycle_budget_ms.max(1.0) as u64);
    let limit_ms = (cycle_limit_ms / receiver_cycle as u64)
        .clamp(AVATAR_TICK_INTERVAL_MS, MAX_AVATAR_TICK_INTERVAL_MS);
    let budget_us = (config.tick_budget_ms.max(1.0) * 1_000.0) as u64;
    let next = if smoothed_work_us > budget_us {
        current_ms + 2
    } else if smoothed_work_us < budget_us.saturating_mul(3) / 4 {
        current_ms.saturating_sub(1)
    } else {
        current_ms
    };
    next.clamp(AVATAR_TICK_INTERVAL_MS, limit_ms)
}

fn receiver_cycle_bounds(
    receiver_count: usize,
    slice_count: usize,
    cursor: usize,
) -> (usize, usize) {
    let start = cursor.min(receiver_count);
    let width = receiver_count.div_ceil(slice_count.max(1));
    (start, start.saturating_add(width).min(receiver_count))
}

fn receiver_cycle_length(receiver_count: usize, slice_count: usize) -> usize {
    if receiver_count == 0 {
        0
    } else {
        receiver_count.div_ceil(receiver_count.div_ceil(slice_count.max(1)))
    }
}

fn select_receiver_cycle_indices(
    cycle: &mut ReceiverCycle,
    current: &PeerIdMap<(usize, u64)>,
) -> Vec<usize> {
    let (start, end) = receiver_cycle_bounds(cycle.roster.len(), cycle.slice_count, cycle.cursor);
    cycle.cursor = end;
    cycle.roster[start..end]
        .iter()
        .filter_map(|(peer_id, incarnation)| {
            current
                .get(peer_id)
                .and_then(|(index, current_incarnation)| {
                    (current_incarnation == incarnation).then_some(*index)
                })
        })
        .collect()
}

pub(super) fn advertised_interval_byte(
    cached_interval_byte: u8,
    cached_interval_ms: u64,
    receiver_cycle: usize,
    effective_tick_interval_ms: u64,
    base_interval_ms: u64,
) -> u8 {
    let deliverable_interval_ms = effective_tick_interval_ms
        .max(AVATAR_TICK_INTERVAL_MS)
        .saturating_mul(receiver_cycle.max(1) as u64);
    if deliverable_interval_ms <= cached_interval_ms {
        return cached_interval_byte;
    }

    channels::encode_avatar_interval_byte(
        deliverable_interval_ms.min(i32::MAX as u64) as i32,
        base_interval_ms.max(1).min(i32::MAX as u64) as i32,
    )
}

#[cfg(test)]
mod tests;
