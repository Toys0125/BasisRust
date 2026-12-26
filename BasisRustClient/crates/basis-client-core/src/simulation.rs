use crate::client::BasisClient;
use crate::shutdown::Shutdown;
use crate::ClientOptions;
use basis_protocol::channels;
use rand::Rng;
use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, SystemTime};
use tokio::sync::Mutex;
use tokio::time;
use tracing::trace;

#[derive(Debug, Clone, Copy)]
pub(crate) struct SpawnLayout {
    pub(crate) group_size: usize,
    pub(crate) group_spacing: f32,
    pub(crate) no_spread: bool,
    pub(crate) fixed_positions: bool,
}

impl SpawnLayout {
    pub(crate) fn disabled() -> Self {
        Self {
            group_size: 0,
            group_spacing: 0.0,
            no_spread: false,
            fixed_positions: false,
        }
    }

    pub(crate) fn new(group_size: usize, group_spacing: f32) -> Self {
        if group_size == 0 {
            Self::disabled()
        } else {
            Self {
                group_size,
                group_spacing,
                no_spread: false,
                fixed_positions: false,
            }
        }
    }

    pub(crate) fn with_no_spread(mut self, no_spread: bool) -> Self {
        self.no_spread = no_spread;
        self
    }

    pub(crate) fn with_fixed_positions(mut self, fixed_positions: bool) -> Self {
        self.fixed_positions = fixed_positions;
        self
    }

    pub(crate) fn base_for_client(self, index: usize) -> [f32; 3] {
        if self.no_spread {
            return [0.0; 3];
        }
        let group_offset = index
            .checked_div(self.group_size)
            .map(|group| group as f32 * self.group_spacing)
            .unwrap_or(0.0);
        if self.fixed_positions {
            return [group_offset, 0.0, 0.0];
        }
        let mut rng = rand::thread_rng();
        [
            group_offset + rng.gen_range(-0.25..=0.25),
            rng.gen_range(-0.25..=0.25),
            rng.gen_range(-0.25..=0.25),
        ]
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct CadenceOptions {
    pub(crate) sync_batching: bool,
    pub(crate) unity_avatar_policy: bool,
    pub(crate) unity_frame_rate: u32,
    pub(crate) unity_pose_amplitude_radians: f32,
    pub(crate) movement_interval: Duration,
    pub(crate) mixed_avatar_cadence: bool,
    pub(crate) movement_jitter_percent: u8,
    pub(crate) voice_jitter_percent: u8,
    pub(crate) allow_position_drift: bool,
    pub(crate) additional_avatar_bytes: u8,
}

impl From<&ClientOptions> for CadenceOptions {
    fn from(args: &ClientOptions) -> Self {
        Self {
            sync_batching: args.sync_batching,
            additional_avatar_bytes: args.additional_avatar_bytes,
            unity_avatar_policy: args.unity_avatar_policy,
            unity_frame_rate: args.unity_frame_rate,
            unity_pose_amplitude_radians: args.unity_pose_amplitude_degrees.to_radians(),
            movement_interval: Duration::from_millis(args.movement_interval_ms),
            mixed_avatar_cadence: args.mixed_avatar_cadence,
            movement_jitter_percent: args.movement_jitter_percent,
            voice_jitter_percent: args.voice_jitter_percent,
            allow_position_drift: !args.no_spread,
        }
    }
}

impl CadenceOptions {
    pub(crate) fn interval_for(self, index: usize) -> Duration {
        match (self.mixed_avatar_cadence, index % 20) {
            (true, 1) => Duration::from_millis(20),
            (true, 2) => Duration::from_millis(50),
            _ => self.movement_interval,
        }
    }
}

pub(crate) fn worker_phase_offset(
    interval: Duration,
    worker: usize,
    worker_count: usize,
) -> Duration {
    let worker_count = worker_count.max(1) as u128;
    let micros = interval.as_micros().saturating_mul(worker as u128) / worker_count;
    Duration::from_micros(micros.min(u64::MAX as u128) as u64)
}

pub(crate) fn cadence_seed(index: usize, stream: u64) -> u64 {
    let mut x = (index as u64)
        .wrapping_add(0x9e37_79b9_7f4a_7c15)
        .wrapping_add(stream.rotate_left(17));
    x ^= x >> 30;
    x = x.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x ^= x >> 27;
    x = x.wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

pub(crate) fn cadence_next(state: &mut u64) -> u64 {
    let mut x = *state;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    *state = x;
    x
}

pub(crate) fn jittered_duration(base: Duration, jitter_percent: u8, state: &mut u64) -> Duration {
    let base_us = base.as_micros().max(1) as u64;
    let jitter = jitter_percent.min(95) as u64;
    if jitter == 0 {
        return Duration::from_micros(base_us);
    }
    let max_delta = base_us.saturating_mul(jitter) / 100;
    let span = max_delta.saturating_mul(2).saturating_add(1);
    let offset = cadence_next(state) % span;
    Duration::from_micros(
        base_us
            .saturating_sub(max_delta)
            .saturating_add(offset)
            .max(1),
    )
}

async fn send_random_movement(client: &BasisClient, start: SystemTime, cadence: CadenceOptions) {
    // Transport acceptance precedes the optional DID challenge. Both synthetic
    // schedulers must wait for post-login metadata before emitting movement.
    if !client.transport.connected.load(Ordering::Relaxed) || client.metadata_state().is_none() {
        return;
    }
    let sequence = client
        .avatar
        .movement_sequence
        .fetch_add(1, Ordering::Relaxed);
    let mut pose = client.avatar.pose.lock().await;
    let datagram = pose.write_movement_datagram_with_additional(
        sequence,
        start,
        cadence.allow_position_drift,
        cadence.additional_avatar_bytes,
    );
    if let Some(diagnostics) = &client.hooks.avatar_diagnostics {
        diagnostics
            .movement_frame_visits
            .fetch_add(1, Ordering::Relaxed);
    }
    send_movement(client, datagram, false, Some(sequence), "movement").await;
}

async fn send_unity_movement(
    client: &BasisClient,
    frame_delta: f64,
    elapsed: f64,
    cadence: CadenceOptions,
) {
    if !client.transport.connected.load(Ordering::Relaxed) {
        return;
    }
    if let Some(diagnostics) = &client.hooks.avatar_diagnostics {
        diagnostics
            .movement_frame_visits
            .fetch_add(1, Ordering::Relaxed);
    }
    let Some(metadata) = *client.metadata_state() else {
        return;
    };
    let force = client.avatar.force_avatar_keyframe.load(Ordering::Acquire);
    let mut pose = client.avatar.pose.lock().await;
    let Some(datagram) = pose.write_unity_avatar_datagram_with_additional(
        frame_delta,
        elapsed,
        metadata,
        force,
        cadence.unity_pose_amplitude_radians,
        cadence.additional_avatar_bytes,
    ) else {
        return;
    };
    let channel = datagram.get(1).copied().unwrap_or_default();
    let sequence = match channel {
        channels::PLAYER_AVATAR_HIGH | channels::PLAYER_AVATAR_HIGH_ADDITIONAL => {
            if force {
                client
                    .avatar
                    .force_avatar_keyframe
                    .store(false, Ordering::Release);
            }
            datagram.get(2).copied()
        }
        channels::DELTA_AVATAR => datagram.get(3).copied(),
        _ => None,
    };
    send_movement(
        client,
        datagram,
        channel == channels::DELTA_AVATAR,
        sequence,
        "Unity-policy avatar",
    )
    .await;
}

// The datagram borrows the worker's pose buffer through the socket send.
async fn send_movement(
    client: &BasisClient,
    datagram: &[u8],
    delta: bool,
    sequence: Option<u8>,
    label: &str,
) {
    if let (Some(d), Some(sequence)) = (&client.hooks.avatar_diagnostics, sequence) {
        d.last_sequence.store(sequence, Ordering::Relaxed);
        let generated = if delta {
            &d.generated_delta
        } else {
            &d.generated_full
        };
        generated.fetch_add(1, Ordering::Relaxed);
    }
    let result = client.send_connected(datagram).await;
    if let Some(d) = &client.hooks.avatar_diagnostics {
        let counter = if result.is_err() {
            &d.send_errors
        } else if delta {
            &d.socket_sent_delta
        } else {
            &d.socket_sent_full
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }
    if let Err(err) = result {
        trace!("{label} send failed for {}: {err}", client.index);
    }
}

pub(crate) async fn movement_workers(
    clients: Arc<Mutex<Vec<Arc<BasisClient>>>>,
    shutdown: Shutdown,
    cadence: CadenceOptions,
) {
    let initial = clients.lock().await.clone();
    let count = num_cpus::get().max(1).min(initial.len().max(1));
    let start = SystemTime::now();
    for slot in 0..count {
        let worker = MovementWorker {
            clients: clients.clone(),
            snapshot: initial.clone(),
            slot,
            count,
            start,
            cadence,
        };
        let stop = shutdown.clone();
        tokio::spawn(async move {
            // One subscription for the worker's lifetime, even for long phases.
            tokio::select! {
                biased;
                _ = stop.cancelled() => {}
                _ = worker.run() => {}
            }
        });
    }
}

struct MovementWorker {
    clients: Arc<Mutex<Vec<Arc<BasisClient>>>>,
    snapshot: Vec<Arc<BasisClient>>,
    slot: usize,
    count: usize,
    start: SystemTime,
    cadence: CadenceOptions,
}

impl MovementWorker {
    async fn run(mut self) {
        if self.cadence.unity_avatar_policy {
            self.unity_frames().await;
        } else if self.cadence.sync_batching {
            self.synchronized_batches().await;
        } else {
            self.randomized_deadlines().await;
        }
    }

    async fn unity_frames(&mut self) {
        let fps = self.cadence.unity_frame_rate;
        let interval = Duration::from_secs_f64(1.0 / fps.max(1) as f64);
        let mut ticker = time::interval_at(time::Instant::now() + interval, interval);
        ticker.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
        let mut previous_frame = time::Instant::now();
        let mut refresh_ticks = 0u8;
        loop {
            ticker.tick().await;
            let now = time::Instant::now();
            let frame_delta = now.saturating_duration_since(previous_frame).as_secs_f64();
            previous_frame = now;
            refresh_ticks = refresh_ticks.wrapping_add(1);
            if refresh_ticks >= fps.min(255) as u8 {
                self.snapshot = self.clients.lock().await.clone();
                refresh_ticks = 0;
            }
            let elapsed = self.start.elapsed().unwrap_or_default().as_secs_f64();
            for client in self.snapshot.iter().skip(self.slot).step_by(self.count) {
                send_unity_movement(client, frame_delta, elapsed, self.cadence).await;
            }
        }
    }

    async fn synchronized_batches(&mut self) {
        let interval = self.cadence.movement_interval;
        time::sleep(worker_phase_offset(interval, self.slot, self.count)).await;
        let mut ticker = time::interval(interval);
        ticker.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
        let mut refresh_ticks = 0u8;
        loop {
            ticker.tick().await;
            refresh_ticks += 1;
            if refresh_ticks >= 10 {
                self.snapshot = self.clients.lock().await.clone();
                refresh_ticks = 0;
            }
            for client in self.snapshot.iter().skip(self.slot).step_by(self.count) {
                send_random_movement(client, self.start, self.cadence).await;
            }
        }
    }

    async fn randomized_deadlines(&mut self) {
        // Random phases make deadlines dense. The min-heap preserves existing
        // phases when new clients join the schedule on a snapshot refresh.
        let mut deadlines = BinaryHeap::<Reverse<(time::Instant, usize, u64)>>::with_capacity(
            self.snapshot.len().div_ceil(self.count),
        );
        let mut scheduled_len = 0;
        let mut next_refresh = time::Instant::now();
        loop {
            let wake_at = deadlines
                .peek()
                .map(|Reverse((deadline, _, _))| (*deadline).min(next_refresh))
                .unwrap_or(next_refresh);
            time::sleep_until(wake_at).await;
            let current = time::Instant::now();
            if current >= next_refresh {
                self.snapshot = self.clients.lock().await.clone();
                for index in scheduled_len..self.snapshot.len() {
                    if index % self.count != self.slot {
                        continue;
                    }
                    let mut state = cadence_seed(index, 0x4d4f_5645_4d45_4e54);
                    let interval_us = self.cadence.interval_for(index).as_micros() as u64;
                    let phase_us = cadence_next(&mut state) % interval_us.max(1);
                    deadlines.push(Reverse((
                        current + Duration::from_micros(phase_us),
                        index,
                        state,
                    )));
                }
                scheduled_len = self.snapshot.len();
                next_refresh = current + Duration::from_secs(1);
            }

            while let Some(Reverse((next, _, _))) = deadlines.peek() {
                if *next > current {
                    break;
                }
                let Reverse((scheduled, index, mut state)) = deadlines
                    .pop()
                    .expect("movement deadline heap was non-empty");
                if let Some(client) = self.snapshot.get(index) {
                    send_random_movement(client, self.start, self.cadence).await;
                }
                let interval = jittered_duration(
                    self.cadence.interval_for(index),
                    self.cadence.movement_jitter_percent,
                    &mut state,
                );
                let mut next = scheduled + interval;
                if next < current {
                    next = current + interval;
                }
                deadlines.push(Reverse((next, index, state)));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn unity_frame_counters_distinguish_visits_keyframes_and_deltas() {
        use crate::avatar::ServerAvatarMetadata;
        use crate::diagnostics::ClientAvatarDiagnostics;

        let server = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let mut client = crate::tests::test_client(1, server.local_addr().unwrap()).await;
        let counters = Arc::new(ClientAvatarDiagnostics::default());
        Arc::get_mut(&mut client).unwrap().hooks.avatar_diagnostics = Some(counters.clone());
        let cadence = CadenceOptions::from(&ClientOptions {
            unity_avatar_policy: true,
            no_spread: true,
            additional_avatar_bytes: 2,
            ..ClientOptions::default()
        });
        client
            .avatar
            .force_avatar_keyframe
            .store(true, Ordering::Release);
        send_unity_movement(&client, 0.02, 0.0, cadence).await;
        assert_eq!(counters.movement_frame_visits.load(Ordering::Relaxed), 1);
        assert_eq!(counters.generated_full.load(Ordering::Relaxed), 0);
        assert!(client.avatar.force_avatar_keyframe.load(Ordering::Acquire));
        *client.metadata_state() = Some(ServerAvatarMetadata {
            sync_interval_ms: 20,
            base_multiplier: 1.0,
            increase_rate: 0.0,
            slowest_send_rate_secs: 2.5,
            uplink_delta_enabled: true,
        });
        for frame in 1..=10 {
            send_unity_movement(&client, 0.02, frame as f64 * 0.02, cadence).await;
        }
        assert!(!client.avatar.force_avatar_keyframe.load(Ordering::Acquire));
        assert_eq!(counters.movement_frame_visits.load(Ordering::Relaxed), 11);
        assert_eq!(counters.generated_full.load(Ordering::Relaxed), 1);
        assert_eq!(counters.socket_sent_full.load(Ordering::Relaxed), 1);
        let deltas = counters.generated_delta.load(Ordering::Relaxed);
        assert!(deltas > 0);
        assert_eq!(counters.socket_sent_delta.load(Ordering::Relaxed), deltas);
        assert_eq!(counters.send_errors.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn mixed_intervals_repeat_for_each_group_and_default_to_the_configured_base() {
        let mut args = ClientOptions {
            movement_interval_ms: 73,
            ..ClientOptions::default()
        };
        let uniform = CadenceOptions::from(&args);
        args.mixed_avatar_cadence = true;
        let mixed = CadenceOptions::from(&args);
        for offset in [0, 20, 40] {
            for (index, ms) in [(0, 73), (1, 20), (2, 50), (3, 73), (19, 73)] {
                assert_eq!(
                    uniform.interval_for(offset + index),
                    Duration::from_millis(73)
                );
                assert_eq!(
                    mixed.interval_for(offset + index),
                    Duration::from_millis(ms)
                );
            }
        }
    }
}
