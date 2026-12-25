use crate::observer_sequence::{ObserverSequence, SequenceDecision};
use basis_protocol::avatar::{decode_avatar_bundle, read_position, BitQuality};
use basis_protocol::avatar_delta::apply_delta_into;
use basis_protocol::channels;
use std::collections::HashMap;
use std::path::PathBuf;
use std::time::Duration;
use tracing::debug;

#[derive(Debug, Clone)]
pub(crate) struct AvatarObservationBaseline {
    pub(crate) sequence: u8,
    pub(crate) payload: Vec<u8>,
}

#[derive(Debug, Default)]
pub(crate) struct ObservedAvatarPeer {
    pub(crate) baselines: [Option<AvatarObservationBaseline>; 4],
    pub(crate) last_sequence: Option<u8>,
    pub(crate) sequence_tracker: ObserverSequence,
    pub(crate) last_near_update: Option<std::time::Instant>,
    pub(crate) near_update_count: u64,
    pub(crate) near_gaps_micros: Vec<u64>,
    pub(crate) was_near: bool,
    pub(crate) last_position: Option<[f32; 3]>,
}

// Assign each applied-to-applied gap to the 3-D distance at its later endpoint.
// Keep out-of-radius samples so the all-peer percentile still measures the full population.
const DISTANCE_BANDS: [&str; 5] = ["0_5", "5_10", "10_20", "20_40", "over_40"];

#[derive(Debug)]
struct PeerMotion {
    updates: u64,
    first: [f32; 3],
    moved: bool,
    first_seen: std::time::Instant,
    last_seen: std::time::Instant,
    continuous: bool,
    bands: u8,
}

#[derive(Default, Debug)]
pub(crate) struct MotionObserver {
    peers: HashMap<u16, PeerMotion>,
    gaps: [Vec<u64>; 5],
}

impl MotionObserver {
    fn apply(
        &mut self,
        peer_id: u16,
        position: [f32; 3],
        observer: [f32; 3],
        now: std::time::Instant,
    ) {
        let distance_sq = distance_squared(position, observer);
        let band = [25.0, 100.0, 400.0, 1600.0].partition_point(|bound| distance_sq > *bound);
        let mask = 1 << band;
        let state = match self.peers.entry(peer_id) {
            std::collections::hash_map::Entry::Vacant(entry) => {
                entry.insert(PeerMotion {
                    updates: 1,
                    first: position,
                    moved: false,
                    first_seen: now,
                    last_seen: now,
                    continuous: true,
                    bands: mask,
                });
                return;
            }
            std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
        };
        state.updates += 1;
        state.bands |= mask;
        state.moved |=
            (position[0] - state.first[0]).powi(2) + (position[2] - state.first[2]).powi(2) >= 1.0;
        if state.continuous {
            self.gaps[band].push(now.saturating_duration_since(state.last_seen).as_micros() as u64);
        }
        state.last_seen = now;
        state.continuous = true;
    }

    fn append_csv(&self, csv: &mut String, end: std::time::Instant, expected_peers: usize) {
        use std::fmt::Write;
        let mut all: Vec<_> = self.gaps.iter().flatten().copied().collect();
        let mut max_age = Duration::ZERO;
        let mut min_span = None;
        let mut stale = 0;
        for peer in self.peers.values() {
            let age = end.saturating_duration_since(peer.last_seen);
            let span = peer.last_seen.saturating_duration_since(peer.first_seen);
            max_age = max_age.max(age);
            min_span = Some(min_span.unwrap_or(span).min(span));
            stale += usize::from(age > AvatarObserver::STALE_AFTER);
        }
        writeln!(csv, "motion_observed_peers,{}", self.peers.len()).unwrap();
        writeln!(
            csv,
            "all_peer_missing_expected_peers,{}",
            expected_peers.saturating_sub(self.peers.len())
        )
        .unwrap();
        writeln!(csv, "all_peer_stale_500ms,{stale}").unwrap();
        if let Some(span) = min_span {
            writeln!(
                csv,
                "all_peer_max_end_age_ms,{:.3}",
                max_age.as_secs_f64() * 1000.0
            )
            .unwrap();
            writeln!(
                csv,
                "all_peer_min_observed_span_ms,{:.3}",
                span.as_secs_f64() * 1000.0
            )
            .unwrap();
        }
        writeln!(csv, "all_peer_applied_gaps,{}", all.len()).unwrap();
        writeln!(
            csv,
            "all_peer_gap_p50_ms,{:.3}",
            avatar_gap_percentile(&mut all, 0.50) as f64 / 1000.0
        )
        .unwrap();
        writeln!(
            csv,
            "peers_moved_at_least_one_meter,{}",
            self.peers.values().filter(|p| p.moved).count()
        )
        .unwrap();
        writeln!(
            csv,
            "all_peer_gap_p95_ms,{:.3}",
            avatar_gap_percentile(&mut all, 0.95) as f64 / 1000.0
        )
        .unwrap();
        for (band, label) in DISTANCE_BANDS.iter().enumerate() {
            let mut gaps = self.gaps[band].clone();
            let peers = self
                .peers
                .values()
                .filter(|p| p.bands & (1 << band) != 0)
                .count();
            writeln!(csv, "distance_{label}_peers,{peers}").unwrap();
            writeln!(csv, "distance_{label}_gaps,{}", gaps.len()).unwrap();
            // Omit an undefined percentile for a band with no measured intervals.
            if !gaps.is_empty() {
                writeln!(
                    csv,
                    "distance_{label}_p95_ms,{:.3}",
                    avatar_gap_percentile(&mut gaps, 0.95) as f64 / 1000.0
                )
                .unwrap();
            }
        }
    }
}

#[derive(Debug)]
pub(crate) struct AvatarObserver {
    pub(crate) motion: Option<MotionObserver>,
    pub(crate) radius: f32,
    pub(crate) expected_near_peers: usize,
    pub(crate) peers: HashMap<u16, ObservedAvatarPeer>,
    pub(crate) decode_errors: u64,
    pub(crate) unapplied_deltas: u64,
    pub(crate) observed_channels: HashMap<u8, u64>,
    pub(crate) accepted_avatar_items: u64,
    pub(crate) applied_full_items: u64,
    pub(crate) applied_delta_items: u64,
    pub(crate) malformed_items: u64,
    pub(crate) ignored_channels: u64,
    pub(crate) non_newer_sequences: u64,
    pub(crate) decoded_delta_items: u64,
    pub(crate) discontinuities: u64,
    pub(crate) sequence_ambiguities: u64,
    pub(crate) sequence_resyncs: u64,
    pub(crate) sequence_order_unknown_gaps: u64,
    pub(crate) completed_near_segments: Vec<String>,
    pub(crate) near_segment_started_at: Option<std::time::Instant>,
    pub(crate) start_marker_path: Option<PathBuf>,
    pub(crate) window_duration: Duration,
    pub(crate) window_started_at: Option<std::time::Instant>,
}

impl AvatarObserver {
    pub(crate) const STALE_AFTER: Duration = Duration::from_millis(500);

    pub(crate) fn new(
        radius: f32,
        expected_near_peers: usize,
        start_marker_path: Option<PathBuf>,
        window_duration: Duration,
    ) -> Self {
        Self {
            motion: None,
            radius: if radius.is_finite() {
                radius.max(0.0)
            } else {
                40.0
            },
            expected_near_peers,
            peers: HashMap::new(),
            decode_errors: 0,
            unapplied_deltas: 0,
            observed_channels: HashMap::new(),
            accepted_avatar_items: 0,
            applied_full_items: 0,
            applied_delta_items: 0,
            malformed_items: 0,
            ignored_channels: 0,
            non_newer_sequences: 0,
            decoded_delta_items: 0,
            discontinuities: 0,
            sequence_ambiguities: 0,
            sequence_resyncs: 0,
            sequence_order_unknown_gaps: 0,
            completed_near_segments: Vec::new(),
            near_segment_started_at: None,
            start_marker_path,
            window_duration,
            window_started_at: None,
        }
    }

    fn near_peers(&self) -> Vec<(&u16, &ObservedAvatarPeer)> {
        let mut near = self
            .peers
            .iter()
            .filter(|(_, peer)| peer.was_near)
            .collect::<Vec<_>>();
        near.sort_unstable_by_key(|(peer_id, _)| **peer_id);
        near
    }

    pub(crate) fn mark_discontinuity(&mut self, now: std::time::Instant) {
        let tracking = self
            .window_started_at
            .is_some_and(|start| now.saturating_duration_since(start) <= self.window_duration);
        if tracking {
            if let Some(motion) = &mut self.motion {
                for peer in motion.peers.values_mut() {
                    peer.continuous = false;
                }
            }
            self.discontinuities = self.discontinuities.saturating_add(1);
            let segment = self.completed_near_segments.len();
            let mut rows = String::new();
            for (peer_id, peer) in self.near_peers() {
                rows.push_str(&format!(
                    "{segment},{}",
                    observer_peer_csv(*peer_id, peer, now)
                ));
            }
            self.completed_near_segments.push(rows);
            self.near_segment_started_at = Some(now);
        }
        for peer in self.peers.values_mut() {
            peer.baselines = Default::default();
            peer.last_sequence = None;
            peer.sequence_tracker = ObserverSequence::default();
            if tracking {
                peer.last_near_update = None;
                peer.near_update_count = 0;
                peer.near_gaps_micros.clear();
                peer.was_near = false;
            }
            peer.last_position = None;
        }
    }

    pub(crate) fn accept_sequence(
        &mut self,
        peer_id: u16,
        sequence: u8,
        full: bool,
        now: std::time::Instant,
        tracking: bool,
    ) -> bool {
        let state = self.peers.entry(peer_id).or_default();
        match state
            .sequence_tracker
            .consider(sequence, state.last_sequence, full, now)
        {
            SequenceDecision::Apply => true,
            SequenceDecision::ApplyAfterGap => {
                // An advancing full frame is independently decodable. Keep its arrival
                // cadence, but discard other-quality baselines that may alias after a wrap.
                state.baselines = Default::default();
                if tracking {
                    self.sequence_order_unknown_gaps =
                        self.sequence_order_unknown_gaps.saturating_add(1);
                }
                debug!(peer_id, "avatar observer retained advancing full frame after long gap; byte sequence ordering across gap unknown");
                true
            }
            SequenceDecision::Resynced => {
                if tracking {
                    self.sequence_resyncs = self.sequence_resyncs.saturating_add(1);
                }
                debug!(peer_id, "avatar observer sequence baseline resynchronized; ordering across silence unknown");
                true
            }
            SequenceDecision::Pending { began } => {
                if began {
                    state.baselines = Default::default();
                    if tracking {
                        state.last_near_update = None;
                        if let Some(peer) = self
                            .motion
                            .as_mut()
                            .and_then(|motion| motion.peers.get_mut(&peer_id))
                        {
                            peer.continuous = false;
                        }
                        self.discontinuities = self.discontinuities.saturating_add(1);
                    }
                    debug!(peer_id, "avatar observer sequence ambiguous after silence; awaiting advancing full frames");
                }
                if !full && tracking {
                    self.unapplied_deltas = self.unapplied_deltas.saturating_add(1);
                }
                false
            }
            decision => {
                if tracking {
                    self.non_newer_sequences = self.non_newer_sequences.saturating_add(1);
                    if decision == SequenceDecision::Ambiguous {
                        self.sequence_ambiguities = self.sequence_ambiguities.saturating_add(1);
                    }
                }
                false
            }
        }
    }

    pub(crate) fn begin_window(&mut self, observer_position: [f32; 3], now: std::time::Instant) {
        if let Some(motion) = &mut self.motion {
            *motion = MotionObserver::default();
        }
        self.window_started_at = Some(now);
        self.near_segment_started_at = Some(now);
        self.completed_near_segments.clear();
        self.decode_errors = 0;
        self.unapplied_deltas = 0;
        self.accepted_avatar_items = 0;
        self.applied_full_items = 0;
        self.applied_delta_items = 0;
        self.malformed_items = 0;
        self.ignored_channels = 0;
        self.non_newer_sequences = 0;
        self.decoded_delta_items = 0;
        self.discontinuities = 0;
        self.sequence_ambiguities = 0;
        self.sequence_resyncs = 0;
        self.sequence_order_unknown_gaps = 0;
        self.observed_channels.clear();
        for peer in self.peers.values_mut() {
            peer.near_gaps_micros.clear();
            peer.near_update_count = 0;
            peer.last_near_update = None;
            peer.was_near = peer
                .last_position
                .map(|position| within_avatar_radius(self.radius, position, observer_position))
                .unwrap_or(false);
        }
    }

    pub(crate) fn tracking_window(
        &mut self,
        observer_position: [f32; 3],
        now: std::time::Instant,
    ) -> bool {
        if self.window_started_at.is_none() {
            let should_start = self
                .start_marker_path
                .as_ref()
                .map(|path| path.exists())
                .unwrap_or(true);
            if should_start {
                self.begin_window(observer_position, now);
            }
        }
        self.window_started_at
            .map(|start| now.saturating_duration_since(start) <= self.window_duration)
            .unwrap_or(false)
    }

    pub(crate) fn observe_channel(
        &mut self,
        channel: u8,
        payload: &[u8],
        observer_position: [f32; 3],
        now: std::time::Instant,
    ) {
        let tracking = self.tracking_window(observer_position, now);
        if tracking {
            *self.observed_channels.entry(channel).or_default() += 1;
        }
        if channel == channels::COMPRESSED_AVATAR_BUNDLE {
            match decode_avatar_bundle(payload) {
                Ok(items) => {
                    for item in items {
                        if !self.observe_item(
                            item.original_channel,
                            &item.payload,
                            observer_position,
                            now,
                            tracking,
                        ) && tracking
                        {
                            self.decode_errors = self.decode_errors.saturating_add(1);
                            self.malformed_items = self.malformed_items.saturating_add(1);
                        }
                    }
                }
                Err(_) if tracking => {
                    self.decode_errors = self.decode_errors.saturating_add(1);
                    self.malformed_items = self.malformed_items.saturating_add(1);
                }
                Err(_) => {}
            }
        } else if !self.observe_item(channel, payload, observer_position, now, tracking) && tracking
        {
            self.decode_errors = self.decode_errors.saturating_add(1);
            self.malformed_items = self.malformed_items.saturating_add(1);
        }
    }

    pub(crate) fn observe_item(
        &mut self,
        channel: u8,
        payload: &[u8],
        observer_position: [f32; 3],
        now: std::time::Instant,
        tracking: bool,
    ) -> bool {
        let (quality_index, quality) = if (channels::PLAYER_AVATAR_VERY_LOW
            ..=channels::PLAYER_AVATAR_HIGH_ADDITIONAL)
            .contains(&channel)
            || (channels::PLAYER_AVATAR_VERY_LOW_LARGE
                ..=channels::PLAYER_AVATAR_HIGH_ADDITIONAL_LARGE)
                .contains(&channel)
        {
            let quality_index = channels::quality_from_channel(channel);
            (quality_index, observer_quality(quality_index))
        } else if channel == channels::DELTA_AVATAR {
            if tracking {
                self.decoded_delta_items = self.decoded_delta_items.saturating_add(1);
            }
            return self.observe_delta(payload, observer_position, now, tracking);
        } else {
            if tracking {
                self.ignored_channels = self.ignored_channels.saturating_add(1);
            }
            return true;
        };
        let Some(quality) = quality else {
            return false;
        };
        let id_len: usize = if channels::is_large_player_id_channel(channel) {
            2
        } else {
            1
        };
        let Some(header_len) = id_len.checked_add(2) else {
            return false;
        };
        if payload.len() < header_len + quality.payload_len() {
            return false;
        }
        let peer_id = if id_len == 1 {
            payload[0] as u16
        } else {
            u16::from_le_bytes([payload[0], payload[1]])
        };
        let sequence = payload[id_len + 1];
        let avatar_payload = &payload[header_len..header_len + quality.payload_len()];
        let Some(position) = read_position(avatar_payload) else {
            return false;
        };
        if !self.accept_sequence(peer_id, sequence, true, now, tracking) {
            return true;
        }
        let state = self.peers.entry(peer_id).or_default();
        state.last_sequence = Some(sequence);
        state.sequence_tracker.applied(now);
        state.baselines[quality_index as usize] = Some(AvatarObservationBaseline {
            sequence,
            payload: avatar_payload.to_vec(),
        });
        state.last_position = Some(position);
        if tracking {
            self.accepted_avatar_items = self.accepted_avatar_items.saturating_add(1);
            self.applied_full_items = self.applied_full_items.saturating_add(1);
        }
        if tracking {
            if let Some(motion) = &mut self.motion {
                motion.apply(peer_id, position, observer_position, now);
            }
            record_observer_near_update(self.radius, position, observer_position, state, now);
        }
        true
    }

    pub(crate) fn observe_delta(
        &mut self,
        payload: &[u8],
        observer_position: [f32; 3],
        now: std::time::Instant,
        tracking: bool,
    ) -> bool {
        if payload.is_empty() || payload[0] & channels::DELTA_HEADER_CONTROL_BIT != 0 {
            return true;
        }
        let header = payload[0];
        let quality_index = header & channels::DELTA_HEADER_QUALITY_MASK;
        let Some(quality) = observer_quality(quality_index) else {
            return false;
        };
        let id_len = if header & channels::DELTA_HEADER_LARGE_ID != 0 {
            2
        } else {
            1
        };
        let id_start = 1;
        // Server-bound fanout delta layout is [flags, id, interval, sequence, base, body].
        // The uplink delta omits ID and interval; do not use its shorter offsets here.
        let sequence_offset = id_start + id_len + 1;
        let base_offset = sequence_offset + 1;
        let body_offset = base_offset + 1;
        if payload.len() <= body_offset {
            return false;
        }
        let peer_id = if id_len == 1 {
            payload[id_start] as u16
        } else {
            u16::from_le_bytes([payload[id_start], payload[id_start + 1]])
        };
        let sequence = payload[sequence_offset];
        let base_sequence = payload[base_offset];
        if !self.accept_sequence(peer_id, sequence, false, now, tracking) {
            return true;
        }
        let state = self.peers.entry(peer_id).or_default();
        let Some(baseline) = state.baselines[quality_index as usize]
            .as_ref()
            .filter(|baseline| baseline.sequence == base_sequence)
        else {
            self.unapplied_deltas = self.unapplied_deltas.saturating_add(1);
            return true;
        };
        let mut avatar_payload = [0u8; 256];
        let payload_len = quality.payload_len();
        if apply_delta_into(
            &baseline.payload,
            &payload[body_offset..],
            quality,
            &mut avatar_payload[..payload_len],
        )
        .is_err()
        {
            return false;
        }
        let Some(position) = read_position(&avatar_payload[..payload_len]) else {
            return false;
        };
        state.last_sequence = Some(sequence);
        state.sequence_tracker.applied(now);
        state.last_position = Some(position);
        if tracking {
            self.accepted_avatar_items = self.accepted_avatar_items.saturating_add(1);
            self.applied_delta_items = self.applied_delta_items.saturating_add(1);
        }
        if tracking {
            if let Some(motion) = &mut self.motion {
                motion.apply(peer_id, position, observer_position, now);
            }
            record_observer_near_update(self.radius, position, observer_position, state, now);
        }
        true
    }

    pub(crate) fn summary_and_csv(&self, now: std::time::Instant) -> (String, String) {
        let report_time = self
            .window_started_at
            .map(|start| now.min(start + self.window_duration))
            .unwrap_or(now);
        let observed_ms = self
            .window_started_at
            .map(|start| report_time.saturating_duration_since(start).as_millis())
            .unwrap_or(0);
        let near_segment_ms = self
            .near_segment_started_at
            .map(|start| report_time.saturating_duration_since(start).as_millis())
            .unwrap_or(0);
        let near = self.near_peers();
        let mut gaps = near
            .iter()
            .flat_map(|(_, peer)| peer.near_gaps_micros.iter().copied())
            .collect::<Vec<_>>();
        gaps.sort_unstable();
        let p50 = sorted_gap_percentile(&gaps, 0.50);
        let p95 = sorted_gap_percentile(&gaps, 0.95);
        let stale = near
            .iter()
            .filter(|(_, peer)| {
                peer.last_near_update
                    .map(|last| report_time.saturating_duration_since(last) > Self::STALE_AFTER)
                    .unwrap_or(true)
            })
            .count();
        let missing = self.expected_near_peers.saturating_sub(near.len());
        let summary = format!(
            "avatar observer: window_started={} window_ms={} near_peers={} expected={} missing={} stale_500ms={} applied_gaps={} p50_ms={:.2} p95_ms={:.2} applied_full={} applied_delta={} malformed={} decode_errors={} unapplied_deltas={} non_newer_sequences={} ignored_channels={} discontinuities={} sequence_ambiguities={} sequence_resyncs={} near_segment={} near_segment_ms={} sequence_order_unknown_gaps={}",
            self.window_started_at.is_some(),
            observed_ms,
            near.len(),
            self.expected_near_peers,
            missing,
            stale,
            gaps.len(),
            p50 as f64 / 1000.0,
            p95 as f64 / 1000.0,
            self.applied_full_items,
            self.applied_delta_items,
            self.malformed_items,
            self.decode_errors,
            self.unapplied_deltas,
            self.non_newer_sequences,
            self.ignored_channels,
            self.discontinuities,
            self.sequence_ambiguities,
            self.sequence_resyncs,
            self.completed_near_segments.len(),
            near_segment_ms,
            self.sequence_order_unknown_gaps,
        );
        let mut csv = String::from("metric,value\n");
        let summary_values = format!(
            "{},{},{},{},{},{},{},{:.2},{:.2},{},{},{},{},{},{},{},{},{},{}",
            self.window_started_at.is_some(),
            observed_ms,
            near.len(),
            self.expected_near_peers,
            missing,
            stale,
            gaps.len(),
            p50 as f64 / 1000.0,
            p95 as f64 / 1000.0,
            self.decode_errors,
            self.unapplied_deltas,
            self.accepted_avatar_items,
            self.applied_full_items,
            self.applied_delta_items,
            self.malformed_items,
            self.ignored_channels,
            self.non_newer_sequences,
            self.decoded_delta_items,
            self.observed_channels.values().sum::<u64>(),
        );
        let metrics = [
            "window_started",
            "window_ms",
            "near_peers",
            "expected_near_peers",
            "missing_expected_peers",
            "stale_peers_500ms",
            "applied_gaps",
            "gap_p50_ms",
            "gap_p95_ms",
            "decode_errors",
            "unapplied_deltas",
            "accepted_avatar_items",
            "applied_full_items",
            "applied_delta_items",
            "malformed_items",
            "ignored_channels",
            "non_newer_sequences",
            "decoded_delta_items",
            "observed_channel_packets",
        ];
        for (key, value) in metrics.iter().zip(summary_values.split(',')) {
            csv.push_str(key);
            csv.push(',');
            csv.push_str(value);
            csv.push('\n');
        }
        // Keep the historical near-radius stale count unchanged, while naming its scope
        // explicitly for moving-workload analysis.
        csv.push_str(&format!("near_stale_peers_500ms,{stale}\n"));
        csv.push_str(&format!(
            "discontinuities,{}\nsequence_ambiguities,{}\nsequence_resyncs,{}\n",
            self.discontinuities, self.sequence_ambiguities, self.sequence_resyncs
        ));
        csv.push_str(&format!(
            "near_metrics_scope,current_segment\nnear_segment,{}\nnear_segment_ms,{}\n",
            self.completed_near_segments.len(),
            near_segment_ms
        ));
        csv.push_str(&format!(
            "sequence_order_unknown_gaps,{}\n",
            self.sequence_order_unknown_gaps
        ));
        if let Some(motion) = &self.motion {
            motion.append_csv(&mut csv, report_time, self.expected_near_peers);
        }
        csv.push_str("observed_channel,packets\n");
        let mut observed_channels = self.observed_channels.iter().collect::<Vec<_>>();
        observed_channels.sort_unstable_by_key(|(channel, _)| **channel);
        for (channel, count) in observed_channels {
            csv.push_str(&format!("{channel},{count}\n"));
        }
        if let Some(motion) = &self.motion {
            csv.push_str("all_peer_id,updates\n");
            let mut peers = motion.peers.iter().collect::<Vec<_>>();
            peers.sort_unstable_by_key(|(peer_id, _)| **peer_id);
            for (peer_id, peer) in peers {
                csv.push_str(&format!("{peer_id},{}\n", peer.updates));
            }
        }
        csv.push_str("peer_id,updates,p50_gap_ms,p95_gap_ms,last_near_age_ms,stale_500ms\n");
        for (peer_id, peer) in near {
            csv.push_str(&observer_peer_csv(*peer_id, peer, report_time));
        }
        if !self.completed_near_segments.is_empty() {
            csv.push_str("completed_observer_segment,peer_id,updates,p50_gap_ms,p95_gap_ms,last_near_age_ms,stale_500ms\n");
            for rows in &self.completed_near_segments {
                csv.push_str(rows);
            }
        }
        (summary, csv)
    }
}

pub(crate) fn record_observer_near_update(
    radius: f32,
    position: [f32; 3],
    observer_position: [f32; 3],
    state: &mut ObservedAvatarPeer,
    now: std::time::Instant,
) {
    if !within_avatar_radius(radius, position, observer_position) {
        return;
    }
    state.was_near = true;
    if let Some(last) = state.last_near_update {
        state
            .near_gaps_micros
            .push(now.saturating_duration_since(last).as_micros() as u64);
    }
    state.last_near_update = Some(now);
    state.near_update_count = state.near_update_count.saturating_add(1);
}

pub(crate) fn within_avatar_radius(
    radius: f32,
    position: [f32; 3],
    observer_position: [f32; 3],
) -> bool {
    distance_squared(position, observer_position) <= radius * radius
}

fn distance_squared(position: [f32; 3], observer_position: [f32; 3]) -> f32 {
    (0..3)
        .map(|axis| (position[axis] - observer_position[axis]).powi(2))
        .sum()
}

pub(crate) fn observer_quality(index: u8) -> Option<BitQuality> {
    match index {
        0 => Some(BitQuality::VeryLow),
        1 => Some(BitQuality::Low),
        2 => Some(BitQuality::Medium),
        3 => Some(BitQuality::High),
        _ => None,
    }
}

pub(crate) fn sorted_gap_percentile(sorted_gaps_micros: &[u64], percentile: f64) -> u64 {
    if sorted_gaps_micros.is_empty() {
        return 0;
    }
    let index = ((sorted_gaps_micros.len() as f64 * percentile).ceil() as usize)
        .saturating_sub(1)
        .min(sorted_gaps_micros.len() - 1);
    sorted_gaps_micros[index]
}

pub(crate) fn avatar_gap_percentile(gaps_micros: &mut [u64], percentile: f64) -> u64 {
    if gaps_micros.is_empty() {
        return 0;
    }
    gaps_micros.sort_unstable();
    sorted_gap_percentile(gaps_micros, percentile)
}

pub(crate) fn observer_peer_csv(
    peer_id: u16,
    peer: &ObservedAvatarPeer,
    report_time: std::time::Instant,
) -> String {
    let last_age = peer
        .last_near_update
        .map(|last| report_time.saturating_duration_since(last).as_millis())
        .unwrap_or(u128::MAX);
    let mut sorted_gaps = peer.near_gaps_micros.clone();
    sorted_gaps.sort_unstable();
    let p50 = sorted_gap_percentile(&sorted_gaps, 0.50);
    let p95 = sorted_gap_percentile(&sorted_gaps, 0.95);
    format!(
        "{peer_id},{},{:.2},{:.2},{last_age},{}\n",
        peer.near_update_count,
        p50 as f64 / 1000.0,
        p95 as f64 / 1000.0,
        last_age > AvatarObserver::STALE_AFTER.as_millis()
    )
}

#[cfg(test)]
mod motion_tests {
    use super::*;

    #[test]
    fn csv_sorts_peer_tables_by_numeric_id_in_each_observer_segment() {
        let mut observer = AvatarObserver::new(40.0, 3, None, Duration::from_secs(1));
        observer.motion = Some(MotionObserver::default());
        let now = std::time::Instant::now();
        let payload = vec![0; BitQuality::High.payload_len()];
        for sequence in [1, 2] {
            if sequence == 2 {
                observer.mark_discontinuity(now);
            }
            for peer in [300, 20, 1] {
                let (channel, full) = crate::tests::observer_full_frame(peer, sequence, &payload);
                observer.observe_channel(channel, &full, [0.0; 3], now);
            }
        }
        let (_, csv) = observer.summary_and_csv(now);
        for (header, column) in [
            ("all_peer_id,updates", 0),
            ("peer_id,updates,", 0),
            ("completed_observer_segment,peer_id,", 1),
        ] {
            let rows = csv
                .lines()
                .skip_while(|row| !row.starts_with(header))
                .skip(1);
            let ids: Vec<_> = rows
                .take(3)
                .map(|row| row.split(',').nth(column).unwrap())
                .collect();
            assert_eq!(ids, ["1", "20", "300"], "{csv}");
        }
    }

    #[test]
    fn motion_counts_include_peers_that_leave_or_never_enter_the_radius() {
        let mut observer = AvatarObserver::new(40.0, 2, None, Duration::from_secs(1));
        observer.motion = Some(MotionObserver::default());
        let now = std::time::Instant::now();
        let payload = vec![0; BitQuality::High.payload_len()];
        for (peer, sequence, distance) in [(7, 1, 0.0), (7, 2, 80.0), (8, 1, 80.0)] {
            let (channel, full) = crate::tests::observer_full_frame(peer, sequence, &payload);
            observer.observe_channel(channel, &full, [distance, 0.0, 0.0], now);
        }
        let (_, csv) = observer.summary_and_csv(now);
        let (_, rows) = csv.split_once("all_peer_id,updates\n").unwrap();
        let (all, near) = rows.split_once("peer_id,updates,").unwrap();
        assert!(all.lines().any(|line| line == "7,2"));
        assert!(all.lines().any(|line| line == "8,1"));
        assert!(near.lines().any(|line| line.starts_with("7,1,")));
        assert!(!near.lines().any(|line| line.starts_with("8,")));
    }

    #[test]
    fn leaving_and_reentering_radius_is_diagnostic_but_stopping_outside_is_stale() {
        let now = std::time::Instant::now();
        let observer = [0.0, 0.0, 0.0];
        let mut near = ObservedAvatarPeer::default();
        let mut moving = MotionObserver::default();

        // Applied frames continue after leaving the near radius. The near diagnostic sees
        // its last in-radius update as old; all-frame staleness remains zero.
        record_observer_near_update(10.0, [0.0, 0.0, 0.0], observer, &mut near, now);
        moving.apply(7, [0.0, 0.0, 0.0], observer, now);
        moving.apply(
            7,
            [20.0, 0.0, 0.0],
            observer,
            now + Duration::from_millis(200),
        );
        moving.apply(
            7,
            [21.0, 0.0, 0.0],
            observer,
            now + Duration::from_millis(700),
        );
        let mut csv = String::new();
        moving.append_csv(&mut csv, now + Duration::from_millis(800), 1);
        assert!(csv.lines().any(|line| line == "all_peer_stale_500ms,0"));
        assert_eq!(
            observer_peer_csv(7, &near, now + Duration::from_millis(800))
                .trim_end()
                .split(',')
                .next_back(),
            Some("true")
        );

        // Re-entry records the original near gap, while subsequent applied frames outside
        // radius still keep the all-frame receiver fresh.
        record_observer_near_update(
            10.0,
            [1.0, 0.0, 0.0],
            observer,
            &mut near,
            now + Duration::from_millis(900),
        );
        assert_eq!(near.near_gaps_micros, vec![900_000]);
        moving.apply(
            7,
            [1.0, 0.0, 0.0],
            observer,
            now + Duration::from_millis(900),
        );
        moving.apply(
            7,
            [22.0, 0.0, 0.0],
            observer,
            now + Duration::from_millis(1_100),
        );
        let mut csv = String::new();
        moving.append_csv(&mut csv, now + Duration::from_millis(1_200), 1);
        assert!(csv.lines().any(|line| line == "all_peer_stale_500ms,0"));

        // Once the stream actually stops while outside the radius, all-frame staleness catches
        // it even though the near-radius diagnostic had already gone stale earlier.
        let mut stopped = MotionObserver::default();
        stopped.apply(9, [20.0, 0.0, 0.0], observer, now);
        let mut csv = String::new();
        stopped.append_csv(&mut csv, now + Duration::from_millis(501), 2);
        assert!(csv.lines().any(|line| line == "all_peer_stale_500ms,1"));
        assert!(csv
            .lines()
            .any(|line| line == "all_peer_missing_expected_peers,1"));
    }

    #[test]
    fn applied_gaps_use_receiver_distance_and_separate_horizontal_motion_from_height() {
        let now = std::time::Instant::now();
        let mut motion = MotionObserver::default();
        let observer = [100.0, 0.0, 0.0];
        for (ms, offset) in [
            (0, 0.0),
            (10, 5.0),
            (30, 10.0),
            (60, 20.0),
            (100, 40.0),
            (150, 41.0),
        ] {
            motion.apply(
                7,
                [observer[0] + offset, 0.0, 0.0],
                observer,
                now + Duration::from_millis(ms),
            );
        }
        motion.apply(8, observer, observer, now);
        motion.apply(
            8,
            [100.0, 2.0, 0.0],
            observer,
            now + Duration::from_millis(75),
        );
        let mut csv = String::new();
        motion.append_csv(&mut csv, now + Duration::from_millis(600), 3);
        for row in [
            "motion_observed_peers,2",
            "all_peer_missing_expected_peers,1",
            "all_peer_stale_500ms,1",
            "all_peer_max_end_age_ms,525.000",
            "all_peer_min_observed_span_ms,75.000",
            "all_peer_applied_gaps,6",
            "all_peer_gap_p50_ms,30.000",
            "peers_moved_at_least_one_meter,1",
            "distance_0_5_peers,2",
            "distance_0_5_gaps,2",
            "distance_0_5_p95_ms,75.000",
            "distance_5_10_p95_ms,20.000",
            "distance_10_20_p95_ms,30.000",
            "distance_20_40_p95_ms,40.000",
            "distance_over_40_p95_ms,50.000",
            "all_peer_gap_p95_ms,75.000",
        ] {
            assert!(csv.lines().any(|line| line == row), "{row}");
        }
    }
}
