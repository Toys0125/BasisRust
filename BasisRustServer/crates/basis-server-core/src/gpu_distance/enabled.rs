//! Two immutable distance buckets; GPU waits are confined to a worker thread.
use super::backend::GpuDistanceBackend;
use super::distance_sq_position;
use super::policy::{
    ReductionDecision, ReductionPolicy, DECISION_CORRECTION_FLAG, DECISION_VALUE_MASK,
};
use super::{DistancePeer, GpuDistanceStats, OffloadSettings};
use std::{
    panic::{catch_unwind, AssertUnwindSafe},
    sync::{mpsc, Arc},
    thread,
};

#[derive(Debug)]
pub(crate) struct DistanceBucket {
    pub epoch: u64,
    submitted_tick: u64,
    peers: Vec<DistancePeer>,
    indices: Vec<Option<(u64, usize)>>,
    decisions: Vec<u16>,
    interval_ms: [u64; 256],
    corrected_pairs: u64,
    worker_micros: u64,
}

impl DistanceBucket {
    #[cfg(test)]
    pub(crate) fn for_test(
        epoch: u64,
        peers: Vec<DistancePeer>,
        distances: Vec<f32>,
        policy: ReductionPolicy,
    ) -> Self {
        let decisions = distances
            .into_iter()
            .map(|distance| policy.decide(distance).packed())
            .collect();
        Self::for_test_packed(epoch, peers, decisions, policy)
    }
    #[cfg(test)]
    pub(crate) fn for_test_packed(
        epoch: u64,
        peers: Vec<DistancePeer>,
        decisions: Vec<u16>,
        policy: ReductionPolicy,
    ) -> Self {
        Self::new(
            Job {
                bucket: 0,
                epoch,
                submitted_tick: 0,
                peers,
                policy,
            },
            decisions,
        )
        .unwrap()
    }
    fn new(job: Job, mut decisions: Vec<u16>) -> Result<Self, String> {
        let count = job.peers.len();
        if count.checked_mul(count) != Some(decisions.len()) {
            return Err("GPU decision matrix has the wrong size".into());
        }
        if !job.policy.validate() {
            return Err("GPU reduction policy is unsupported".into());
        }
        // Only the worker repairs flagged decisions. Receiver ticks consume
        // completed bytes and never repeat floating-point boundary checks.
        let mut corrected_pairs = 0;
        for (index, decision) in decisions.iter_mut().enumerate() {
            if *decision & !(DECISION_VALUE_MASK | DECISION_CORRECTION_FLAG) != 0 {
                return Err("GPU decision matrix contains invalid data".into());
            }
            if *decision & DECISION_CORRECTION_FLAG != 0 {
                corrected_pairs += 1;
                let receiver = job.peers[index / count].position;
                let sender = job.peers[index % count].position;
                *decision = job
                    .policy
                    .decide(distance_sq_position(receiver, sender))
                    .packed();
            }
        }
        let mut indices = vec![
            None;
            job.peers
                .iter()
                .map(|p| p.id as usize + 1)
                .max()
                .unwrap_or(0)
        ];
        for (index, peer) in job.peers.iter().enumerate() {
            if indices[peer.id as usize]
                .replace((peer.incarnation, index))
                .is_some()
            {
                return Err("GPU distance roster contains a duplicate peer".into());
            }
        }
        Ok(Self {
            epoch: job.epoch,
            submitted_tick: job.submitted_tick,
            peers: job.peers,
            indices,
            decisions,
            interval_ms: job.policy.interval_table(),
            corrected_pairs,
            worker_micros: 0,
        })
    }

    fn index(&self, peer: &DistancePeer) -> Option<usize> {
        self.indices
            .get(peer.id as usize)
            .copied()
            .flatten()
            .and_then(|(incarnation, index)| (incarnation == peer.incarnation).then_some(index))
    }

    pub fn sender_indices(&self, peers: &[DistancePeer]) -> Vec<Option<usize>> {
        peers.iter().map(|peer| self.index(peer)).collect()
    }

    pub fn row<'a>(
        &'a self,
        peer: &DistancePeer,
        sender_indices: &'a [Option<usize>],
    ) -> Option<DistanceRow<'a>> {
        let index = self.index(peer)?;
        let width = self.peers.len();
        Some(DistanceRow {
            epoch: self.epoch,
            decisions: &self.decisions[index * width..(index + 1) * width],
            sender_indices,
            interval_ms: &self.interval_ms,
            #[cfg(test)]
            receiver_position: self.peers[index].position,
            #[cfg(test)]
            peers: &self.peers,
        })
    }
}

#[derive(Clone, Copy)]
pub(crate) struct DistanceRow<'a> {
    pub epoch: u64,
    decisions: &'a [u16],
    sender_indices: &'a [Option<usize>],
    interval_ms: &'a [u64; 256],
    #[cfg(test)]
    receiver_position: [f32; 4],
    #[cfg(test)]
    peers: &'a [DistancePeer],
}

impl DistanceRow<'_> {
    pub fn get(&self, sender_index: usize) -> Option<ReductionDecision> {
        let index = self.sender_indices.get(sender_index).copied().flatten()?;
        let packed = *self.decisions.get(index)?;
        let interval_byte = packed as u8;
        Some(ReductionDecision {
            quality: (packed >> 8) as u8,
            interval_byte,
            interval_ms: self.interval_ms[interval_byte as usize],
        })
    }

    #[cfg(test)]
    pub fn exact_snapshot_distance(&self, sender_index: usize) -> Option<f32> {
        let index = self.sender_indices.get(sender_index).copied().flatten()?;
        let sender = self.peers.get(index)?.position;
        Some(distance_sq_position(self.receiver_position, sender))
    }
}

#[derive(Debug)]
struct Job {
    bucket: usize,
    epoch: u64,
    submitted_tick: u64,
    peers: Vec<DistancePeer>,
    policy: ReductionPolicy,
}
#[derive(Debug)]
enum WorkerEvent {
    Initialized(String),
    Completed(usize, Result<Arc<DistanceBucket>, String>),
}
#[derive(Debug)]
struct WorkerLink {
    jobs: mpsc::SyncSender<Job>,
    events: mpsc::Receiver<WorkerEvent>,
}

fn spawn_worker(device: String) -> Result<(WorkerLink, thread::JoinHandle<()>), String> {
    let (jobs, rx) = mpsc::sync_channel::<Job>(1);
    let (events, event_rx) = mpsc::channel();
    let thread = thread::Builder::new()
        .name("BSR-GPU-Distance".into())
        .spawn(move || {
            let run = || -> Result<(), String> {
                let mut backend = GpuDistanceBackend::new(&device).map_err(|e| e.to_string())?;
                events
                    .send(WorkerEvent::Initialized(backend.adapter_name().into()))
                    .map_err(|e| e.to_string())?;
                let mut positions = Vec::new();
                while let Ok(job) = rx.recv() {
                    let started = std::time::Instant::now();
                    let bucket = job.bucket;
                    positions.clear();
                    positions.extend(job.peers.iter().map(|peer| peer.position));
                    let result = backend
                        .compute(bucket, &positions, &job.policy)
                        .map_err(|e| e.to_string())
                        .and_then(|decisions| DistanceBucket::new(job, decisions))
                        .map(|mut result| {
                            result.worker_micros = started.elapsed().as_micros() as u64;
                            Arc::new(result)
                        });
                    let failed = result.is_err();
                    if events.send(WorkerEvent::Completed(bucket, result)).is_err() {
                        return Ok(());
                    }
                    if failed {
                        return Ok(());
                    }
                }
                Ok(())
            };
            let result = catch_unwind(AssertUnwindSafe(run));
            let error = match result {
                Ok(Err(error)) => Some(error),
                Err(_) => Some("GPU distance worker panicked".into()),
                _ => None,
            };
            if let Some(error) = error {
                let _ = events.send(WorkerEvent::Completed(0, Err(error)));
            }
        })
        .map_err(|e| e.to_string())?;
    Ok((
        WorkerLink {
            jobs,
            events: event_rx,
        },
        thread,
    ))
}

#[derive(Debug, Default)]
pub(crate) struct DistanceOffload {
    stopped: bool,
    settings: Option<OffloadSettings>,
    worker: Option<WorkerLink>,
    threads: Vec<thread::JoinHandle<()>>,
    initialized: bool,
    failed: bool,
    tick: u64,
    next_epoch: u64,
    active: Option<usize>,
    pending: Option<(usize, u64, u64)>,
    buckets: [Option<Arc<DistanceBucket>>; 2],
    stats: GpuDistanceStats,
}

impl DistanceOffload {
    pub fn stop(&mut self) -> Vec<thread::JoinHandle<()>> {
        self.stopped = true;
        self.worker = None;
        self.active = None;
        self.pending = None;
        self.buckets = [None, None];
        self.stats.enabled = false;
        self.stats.active_epoch = None;
        std::mem::take(&mut self.threads)
    }
    pub fn stats(&self) -> GpuDistanceStats {
        self.stats.clone()
    }

    fn fail(&mut self, error: String) {
        tracing::warn!(%error, "GPU distance offload disabled; using CPU distances");
        self.stats.last_error = Some(error);
        self.stats.active_epoch = None;
        self.worker = None;
        self.failed = true;
        self.initialized = false;
        self.active = None;
        self.pending = None;
        self.buckets = [None, None];
    }

    pub fn advance(
        &mut self,
        mut settings: OffloadSettings,
        peers: &[DistancePeer],
    ) -> Option<Arc<DistanceBucket>> {
        if self.stopped {
            return None;
        }
        // Retain retiring workers until they finish; shutdown joins any still
        // releasing GPU resources before process teardown. No tick waits here.
        self.threads.retain(|thread| !thread.is_finished());
        settings.interval_ticks = settings.interval_ticks.max(1);
        if self.settings.as_ref() != Some(&settings) {
            self.worker = None; // Dropping channels never joins or waits for GPU work.
            self.initialized = false;
            self.failed = false;
            self.tick = 0;
            self.active = None;
            self.pending = None;
            self.buckets = [None, None];
            self.stats.enabled = settings.enabled;
            self.stats.interval_ticks = settings.interval_ticks;
            self.stats.adapter = None;
            self.stats.active_epoch = None;
            self.stats.last_error = None;
            self.settings = Some(settings.clone());
        }
        self.tick = self.tick.saturating_add(1);
        if !settings.enabled || self.failed {
            return None;
        }
        if !settings.policy.validate() {
            self.fail("GPU reduction policy is unsupported".into());
            return None;
        }
        if self.worker.is_none() && peers.len() > 1 {
            match spawn_worker(settings.device.clone()) {
                Ok((worker, thread)) => {
                    self.worker = Some(worker);
                    self.threads.push(thread);
                }
                Err(error) => self.fail(error),
            }
        }
        loop {
            let event = self.worker.as_ref().map(|w| w.events.try_recv());
            match event {
                Some(Ok(WorkerEvent::Initialized(adapter))) => {
                    tracing::info!(%adapter, "GPU distance offload ready");
                    self.stats.adapter = Some(adapter);
                    self.initialized = true;
                }
                Some(Ok(WorkerEvent::Completed(bucket, Ok(result)))) => {
                    if self.pending == Some((bucket, result.epoch, result.submitted_tick)) {
                        self.stats.computed_pairs += result.decisions.len() as u64;
                        self.stats.corrected_pairs += result.corrected_pairs;
                        self.stats.last_worker_micros = result.worker_micros;
                        self.stats.max_worker_micros =
                            self.stats.max_worker_micros.max(result.worker_micros);
                        self.buckets[bucket] = Some(result);
                    }
                }
                Some(Ok(WorkerEvent::Completed(_, Err(error)))) => {
                    self.fail(error);
                    break;
                }
                Some(Err(mpsc::TryRecvError::Disconnected)) => {
                    self.fail("GPU distance worker disconnected".into());
                    break;
                }
                _ => break,
            }
        }
        if self.failed {
            return None;
        }
        self.advance_buckets(settings.interval_ticks);
        let boundary = self.tick.is_multiple_of(settings.interval_ticks);
        if self.initialized
            && self.pending.is_none()
            && peers.len() > 1
            && (boundary || self.active.is_none())
        {
            let bucket = self.active.map_or(0, |active| 1 - active);
            self.next_epoch = self.next_epoch.saturating_add(1);
            let epoch = self.next_epoch;
            let job = Job {
                bucket,
                epoch,
                submitted_tick: self.tick,
                peers: peers.to_vec(),
                policy: settings.policy,
            };
            match self
                .worker
                .as_ref()
                .expect("initialized worker")
                .jobs
                .try_send(job)
            {
                Ok(()) => {
                    self.buckets[bucket] = None;
                    self.pending = Some((bucket, epoch, self.tick));
                    self.stats.submissions += 1;
                }
                Err(mpsc::TrySendError::Disconnected(_)) => {
                    self.fail("GPU job queue disconnected".into())
                }
                Err(mpsc::TrySendError::Full(_)) => {}
            }
        }
        self.active
            .and_then(|index| self.buckets[index].as_ref().map(Arc::clone))
    }

    fn advance_buckets(&mut self, period: u64) {
        let max_age = period.saturating_mul(2);
        if self.tick.is_multiple_of(period) {
            if let Some((bucket, _, submitted)) = self.pending {
                if self.buckets[bucket].is_some() {
                    self.pending = None;
                    if self.tick.saturating_sub(submitted) <= max_age {
                        self.active = Some(bucket);
                        self.stats.active_epoch = self.buckets[bucket].as_ref().map(|b| b.epoch);
                        self.stats.swaps += 1;
                    } else {
                        self.buckets[bucket] = None;
                        self.stats.stale_fallbacks += 1;
                    }
                } else {
                    self.stats.missed_swaps += 1;
                }
            }
        }
        if let Some(index) = self.active {
            if self.buckets[index]
                .as_ref()
                .is_some_and(|bucket| self.tick.saturating_sub(bucket.submitted_tick) > max_age)
            {
                self.active = None;
                self.stats.active_epoch = None;
                self.stats.stale_fallbacks += 1;
                // Keep the allocation alive only if another tick still owns its Arc.
                self.buckets[index] = None;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn peers() -> Vec<DistancePeer> {
        vec![
            DistancePeer {
                id: 1,
                incarnation: 10,
                position: [0.0; 4],
            },
            DistancePeer {
                id: 7,
                incarnation: 20,
                position: [15.0, 0.0, 0.0, 0.0],
            },
        ]
    }
    fn mock() -> (
        DistanceOffload,
        OffloadSettings,
        mpsc::Receiver<Job>,
        mpsc::Sender<WorkerEvent>,
    ) {
        let settings = OffloadSettings {
            enabled: true,
            device: "mock".into(),
            interval_ticks: 32,
            policy: ReductionPolicy::default(),
        };
        let (jobs, rx) = mpsc::sync_channel(1);
        let (tx, events) = mpsc::channel();
        let offload = DistanceOffload {
            settings: Some(settings.clone()),
            worker: Some(WorkerLink { jobs, events }),
            stats: GpuDistanceStats {
                enabled: true,
                interval_ticks: 32,
                ..Default::default()
            },
            ..Default::default()
        };
        tx.send(WorkerEvent::Initialized("mock adapter".into()))
            .unwrap();
        (offload, settings, rx, tx)
    }
    fn complete(tx: &mpsc::Sender<WorkerEvent>, job: Job, value: f32) {
        let bucket = job.bucket;
        let packed = job.policy.decide(value).packed();
        let zero = job.policy.decide(0.0).packed();
        let result = DistanceBucket::new(job, vec![zero, packed, packed, zero]);
        tx.send(WorkerEvent::Completed(bucket, result.map(Arc::new)))
            .unwrap();
    }

    #[test]
    fn completed_inactive_bucket_is_only_published_every_32_ticks() {
        let (mut pipeline, settings, jobs, tx) = mock();
        let peers = peers();
        assert!(pipeline.advance(settings.clone(), &peers).is_none());
        let first = jobs.try_recv().unwrap();
        assert_eq!(first.bucket, 0);
        complete(&tx, first, 225.0);
        for _ in 2..32 {
            assert!(pipeline.advance(settings.clone(), &peers).is_none());
        }
        let held = pipeline.advance(settings.clone(), &peers).unwrap();
        let indices = held.sender_indices(&peers);
        assert_eq!(
            held.row(&peers[0], &indices)
                .unwrap()
                .get(1)
                .unwrap()
                .quality,
            2
        );
        let second = jobs.try_recv().unwrap();
        assert_eq!(second.bucket, 1);
        complete(&tx, second, 900.0);
        for _ in 33..64 {
            assert_eq!(
                pipeline.advance(settings.clone(), &peers).unwrap().epoch,
                held.epoch
            );
        }
        let next = pipeline.advance(settings.clone(), &peers).unwrap();
        assert_ne!(next.epoch, held.epoch);
        assert_eq!(
            next.row(&peers[0], &indices)
                .unwrap()
                .get(1)
                .unwrap()
                .quality,
            1
        );
        assert_eq!(
            held.row(&peers[0], &indices)
                .unwrap()
                .get(1)
                .unwrap()
                .quality,
            2
        );
        let third = jobs.try_recv().unwrap();
        assert_eq!(third.bucket, 0);
        // Reusing a former active bucket must clear its old ready result.
        for _ in 65..=96 {
            pipeline.advance(settings.clone(), &peers);
        }
        assert_eq!(pipeline.stats.swaps, 2);
        assert_eq!(pipeline.pending.unwrap().1, third.epoch);
        assert_eq!(pipeline.stats.missed_swaps, 1);
    }

    #[test]
    fn late_gpu_never_blocks_tick_and_stale_snapshots_fall_back() {
        let (mut pipeline, settings, jobs, tx) = mock();
        let peers = peers();
        pipeline.advance(settings.clone(), &peers);
        complete(&tx, jobs.try_recv().unwrap(), 225.0);
        for _ in 2..=32 {
            pipeline.advance(settings.clone(), &peers);
        }
        let delayed = jobs.try_recv().unwrap();
        for _ in 33..=65 {
            assert!(pipeline.advance(settings.clone(), &peers).is_some());
        }
        assert!(pipeline.advance(settings.clone(), &peers).is_none());
        assert_eq!(pipeline.stats.stale_fallbacks, 1);
        for _ in 67..=98 {
            assert!(pipeline.advance(settings.clone(), &peers).is_none());
        }
        complete(&tx, delayed, 900.0);
        for _ in 99..=128 {
            assert!(pipeline.advance(settings.clone(), &peers).is_none());
        }
        assert_eq!(pipeline.stats.swaps, 1);
        assert!(pipeline.stats.missed_swaps >= 2);
        assert_eq!(pipeline.stats.stale_fallbacks, 2);
        assert!(jobs.try_recv().is_ok());
    }

    #[test]
    fn snapshot_identity_survives_reorder_join_and_peer_id_reuse() {
        let peers = peers();
        let bucket = DistanceBucket::new(
            Job {
                bucket: 0,
                epoch: 1,
                submitted_tick: 1,
                peers: peers.clone(),
                policy: ReductionPolicy::default(),
            },
            vec![0x0300, 0x0216, 0x0216, 0x0300],
        )
        .unwrap();
        let mut current = vec![
            peers[1],
            peers[0],
            DistancePeer {
                id: 9,
                incarnation: 30,
                position: [0.0; 4],
            },
        ];
        let indices = bucket.sender_indices(&current);
        assert_eq!(indices, vec![Some(1), Some(0), None]);
        let row = bucket.row(&current[1], &indices).unwrap();
        assert_eq!(row.get(0).unwrap().quality, 2);
        assert_eq!(row.get(2), None);
        current[0].incarnation += 1;
        let indices = bucket.sender_indices(&current);
        assert_eq!(indices[0], None);
        assert!(bucket.row(&current[0], &indices).is_none());
    }

    #[test]
    fn gpu_error_and_disable_clear_active_bucket_without_joining_worker() {
        let (mut pipeline, mut settings, jobs, tx) = mock();
        let peers = peers();
        pipeline.advance(settings.clone(), &peers);
        complete(&tx, jobs.try_recv().unwrap(), 225.0);
        for _ in 2..=32 {
            pipeline.advance(settings.clone(), &peers);
        }
        tx.send(WorkerEvent::Completed(1, Err("device lost".into())))
            .unwrap();
        assert!(pipeline.advance(settings.clone(), &peers).is_none());
        assert_eq!(pipeline.stats.last_error.as_deref(), Some("device lost"));
        assert!(pipeline.failed);
        settings.enabled = false;
        assert!(pipeline.advance(settings, &peers).is_none());
        assert!(!pipeline.stats.enabled);
        assert!(pipeline.stats.last_error.is_none());
    }

    #[test]
    fn malformed_and_duplicate_rosters_are_rejected() {
        assert!(DistanceBucket::new(
            Job {
                bucket: 0,
                epoch: 1,
                submitted_tick: 0,
                policy: ReductionPolicy::default(),
                peers: peers()
            },
            vec![0]
        )
        .is_err());
        let peer = peers()[0];
        assert!(DistanceBucket::new(
            Job {
                bucket: 0,
                epoch: 1,
                submitted_tick: 0,
                policy: ReductionPolicy::default(),
                peers: vec![peer, peer]
            },
            vec![0; 4]
        )
        .is_err());
    }

    #[test]
    fn policy_change_invalidates_active_and_inflight_buckets() {
        let (mut pipeline, mut settings, jobs, tx) = mock();
        let peers = peers();
        pipeline.advance(settings.clone(), &peers);
        complete(&tx, jobs.try_recv().unwrap(), 225.0);
        let mut held = None;
        for _ in 2..=32 {
            held = pipeline.advance(settings.clone(), &peers);
        }
        let held = held.unwrap();
        let _inflight = jobs.try_recv().unwrap();
        settings.policy.high_distance_sq = 900.0;
        // No peers prevents a hardware worker from being created in this test.
        assert!(pipeline.advance(settings, &[]).is_none());
        assert!(pipeline.pending.is_none());
        assert!(pipeline.active.is_none());
        assert!(pipeline.stats.active_epoch.is_none());
        assert!(tx.send(WorkerEvent::Initialized("retired".into())).is_err());
        assert!(matches!(
            jobs.try_recv(),
            Err(mpsc::TryRecvError::Disconnected)
        ));
        let indices = held.sender_indices(&peers);
        assert_eq!(
            held.row(&peers[0], &indices)
                .unwrap()
                .get(1)
                .unwrap()
                .quality,
            2
        );
    }

    #[test]
    fn unsupported_policy_fallback_is_sticky_even_for_nan() {
        let (mut pipeline, mut settings, jobs, _tx) = mock();
        settings.policy.increase_rate = f32::NAN;
        assert!(pipeline.advance(settings.clone(), &peers()).is_none());
        assert!(pipeline.failed);
        assert!(pipeline.worker.is_none());
        assert!(matches!(
            jobs.try_recv(),
            Err(mpsc::TryRecvError::Disconnected)
        ));
        assert!(pipeline.advance(settings.clone(), &peers()).is_none());
        assert!(pipeline.failed);
        assert_eq!(pipeline.tick, 2);
        settings.enabled = false;
        assert!(pipeline.advance(settings, &peers()).is_none());
        assert!(!pipeline.failed);
        assert!(pipeline.stats.last_error.is_none());
    }

    #[test]
    fn invalid_decision_flags_are_rejected_before_publication() {
        for invalid in [0x0800, 0x1000, 0xffff] {
            assert!(DistanceBucket::new(
                Job {
                    bucket: 0,
                    epoch: 1,
                    submitted_tick: 0,
                    peers: peers(),
                    policy: ReductionPolicy::default(),
                },
                vec![0, invalid, 0, 0]
            )
            .is_err());
        }
    }

    #[test]
    fn shutdown_drops_channels_and_cannot_restart_worker() {
        let (mut pipeline, settings, jobs, _tx) = mock();
        let (release, wait) = mpsc::channel::<()>();
        pipeline.threads.push(thread::spawn(move || {
            let _ = wait.recv();
        }));
        pipeline.advance(settings.clone(), &peers());
        let _inflight = jobs.try_recv().unwrap();
        let threads = pipeline.stop();
        assert_eq!(threads.len(), 1);
        assert!(pipeline.threads.is_empty());
        assert!(matches!(
            jobs.try_recv(),
            Err(mpsc::TryRecvError::Disconnected)
        ));
        assert!(pipeline.advance(settings, &peers()).is_none());
        assert!(pipeline.worker.is_none());
        assert!(!pipeline.stats.enabled);
        drop(release);
        threads.into_iter().next().unwrap().join().unwrap();
    }

    #[test]
    fn ambiguous_gpu_decisions_are_corrected_before_publication() {
        let policy = ReductionPolicy::default();
        for position in [[6.0, 8.0, 0.0, 0.0], [30.0, 0.0, 0.0, 0.0]] {
            let captured = vec![
                DistancePeer {
                    id: 1,
                    incarnation: 1,
                    position: [0.0; 4],
                },
                DistancePeer {
                    id: 2,
                    incarnation: 2,
                    position,
                },
            ];
            let wrong_gpu_decision = 255 | DECISION_CORRECTION_FLAG;
            let bucket = DistanceBucket::for_test_packed(
                1,
                captured.clone(),
                vec![0, wrong_gpu_decision, wrong_gpu_decision, 0],
                policy,
            );
            let mut live = captured;
            live[1].position[0] = 50.0;
            let indices = bucket.sender_indices(&live);
            let decision = bucket.row(&live[0], &indices).unwrap().get(1).unwrap();
            let expected = distance_sq_position([0.0; 4], position);
            assert_eq!(decision, policy.decide(expected));
        }
    }

    /// Isolate distance consumption from transport, scheduling, and GPU waits.
    #[test]
    #[ignore = "manual release-mode performance experiment; requires hardware GPU"]
    fn profile_gpu_distance_consumption() {
        use basis_transport::PeerId;
        use std::hint::black_box;
        use std::time::Instant;
        const COUNT: usize = 2000;
        let policy = ReductionPolicy::default();
        let mut backend = GpuDistanceBackend::new("").unwrap();
        println!("DISTANCE_PROFILE adapter={}", backend.adapter_name());
        for phase in [0.0_f32, 0.8, 2.0, 4.0] {
            let peers = (0..COUNT)
                .map(|i| {
                    let group = i / 500;
                    let motion = if group == 0 { 0.0 } else { 7.0 * phase.sin() };
                    DistancePeer {
                        id: i as PeerId,
                        incarnation: i as u64 + 1,
                        position: [group as f32 * 15.0 + motion, 0.0, 0.0, 0.0],
                    }
                })
                .collect::<Vec<_>>();
            let positions = peers.iter().map(|p| p.position).collect::<Vec<_>>();
            let matrix = backend.compute(0, &positions, &policy).unwrap();
            let bucket = DistanceBucket::for_test_packed(1, peers.clone(), matrix, policy);
            let indices = bucket.sender_indices(&peers);
            // All modes share the same captured positions, GPU output, policy,
            // roster mapping, and decision count. Timing excludes computation,
            // transfer, allocation, and one-off correctness comparison.
            let pass = |mode: usize, policy: &ReductionPolicy| {
                let mut checksum = 0_u64;
                for (receiver_index, receiver) in peers.iter().enumerate() {
                    let row = bucket.row(receiver, &indices).unwrap();
                    for (sender_index, sender) in peers.iter().enumerate() {
                        if receiver_index == sender_index {
                            continue;
                        }
                        let decision = if mode == 1 {
                            row.get(sender_index).unwrap()
                        } else {
                            let distance = if mode == 0 {
                                distance_sq_position(receiver.position, sender.position)
                            } else {
                                row.exact_snapshot_distance(sender_index).unwrap()
                            };
                            policy.decide(distance)
                        };
                        let quality = decision.quality;
                        let byte = decision.interval_byte;
                        let interval = decision.interval_ms;
                        checksum = checksum.wrapping_add(
                            ((quality as u64) << 32) + ((byte as u64) << 24) + interval,
                        );
                    }
                }
                black_box(checksum)
            };
            let expected = pass(0, &policy);
            assert_eq!(pass(2, &policy), expected);
            assert_eq!(pass(1, &policy), expected);
            println!(
                "DISTANCE_PROFILE phase={phase} raw_checksum_matches={}",
                pass(1, &policy) == expected
            );
            for round in 0..8 {
                let order = if round % 2 == 0 { [0, 1, 2] } else { [2, 1, 0] };
                for mode in order {
                    let started = Instant::now();
                    let checksum = pass(black_box(mode), black_box(&policy));
                    println!(
                        "DISTANCE_PROFILE phase={phase} round={round} mode={mode} pairs={} elapsed_us={} checksum={checksum}",
                        COUNT * (COUNT - 1),
                        started.elapsed().as_micros()
                    );
                }
            }
        }
    }
}
