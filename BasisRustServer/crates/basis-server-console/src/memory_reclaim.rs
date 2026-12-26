//! Request allocator collection on each Tokio and Rayon heap owner after an idle transition.
use anyhow::{Context, Result};
use basis_server_core::memory_reclaim::{IdleMemoryReclaimPolicy, MemoryReclaimEpoch};
use basis_server_core::ServerState;
use std::{
    cell::Cell,
    sync::{
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
        Arc,
    },
    thread,
    time::{Duration, Instant},
};
use tokio::runtime::Builder;
use tracing::{info, warn};

// Use mimalloc for burst allocation; idle reclamation runs on each heap owner.
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

extern "C" {
    fn mi_collect(force: bool);
}

thread_local! {
    static TOKIO_WORKER_ID: Cell<usize> = const { Cell::new(usize::MAX) };
}

fn current_tokio_worker_id(worker_count: usize, next_worker_id: &AtomicUsize) -> Option<usize> {
    TOKIO_WORKER_ID.with(|id| {
        let current = id.get();
        if current != usize::MAX {
            return (current < worker_count).then_some(current);
        }
        let assigned = next_worker_id.fetch_add(1, Ordering::Relaxed);
        id.set(assigned);
        (assigned < worker_count).then_some(assigned)
    })
}

pub(crate) struct MemoryReclaim {
    pub(crate) epoch: MemoryReclaimEpoch,
    worker_epochs: Vec<AtomicU64>,
    next_worker_id: AtomicUsize,
}

impl MemoryReclaim {
    pub(crate) fn configure_runtime(builder: &mut Builder) -> Result<Arc<Self>> {
        let worker_count = if let Ok(value) = std::env::var("TOKIO_WORKER_THREADS") {
            let count = value
                .parse::<usize>()
                .context("parsing TOKIO_WORKER_THREADS")?;
            anyhow::ensure!(count > 0, "TOKIO_WORKER_THREADS must be greater than zero");
            count
        } else {
            thread::available_parallelism()
                .map(|count| count.get())
                .unwrap_or(1)
                .max(1)
        };
        let epoch = MemoryReclaimEpoch::new(Arc::new(|| {
            // SAFETY: mimalloc is the global allocator. Each callback collects the calling thread's heap.
            unsafe { mi_collect(true) };
        }));
        let reclaim = Self::new(epoch, worker_count);
        reclaim.install_hooks(builder);
        Ok(reclaim)
    }

    fn new(epoch: MemoryReclaimEpoch, worker_count: usize) -> Arc<Self> {
        Arc::new(Self {
            epoch,
            worker_epochs: (0..worker_count).map(|_| AtomicU64::new(0)).collect(),
            next_worker_id: AtomicUsize::new(0),
        })
    }

    fn install_hooks(self: &Arc<Self>, builder: &mut Builder) {
        let parked = Arc::clone(self);
        let unparked = Arc::clone(self);
        builder
            .worker_threads(self.worker_epochs.len())
            .enable_all()
            .on_thread_park(move || parked.poll_worker())
            .on_thread_unpark(move || unparked.poll_worker());
    }

    fn poll_worker(&self) {
        let worker_id = current_tokio_worker_id(self.worker_epochs.len(), &self.next_worker_id);
        if self.epoch.poll_current_thread() {
            if let Some(worker_epoch) = worker_id.and_then(|id| self.worker_epochs.get(id)) {
                worker_epoch.store(self.epoch.requested_epoch(), Ordering::Release);
            }
        }
    }

    pub(crate) async fn run(self: Arc<Self>, server: ServerState, running: Arc<AtomicBool>) {
        let worker_count = self.worker_epochs.len();
        let mut policy = IdleMemoryReclaimPolicy::default();
        let mut interval = tokio::time::interval(Duration::from_secs(1));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        while running.load(Ordering::Relaxed) {
            interval.tick().await;
            if !running.load(Ordering::Relaxed) {
                break;
            }

            let players = server.player_count();
            let peak = {
                let config = server.config.read();
                policy.observe(
                    Instant::now(),
                    config.idle_memory_reclaim_enabled,
                    players,
                    config.idle_memory_reclaim_settle_seconds,
                    config.idle_memory_reclaim_minimum_peak,
                )
            };
            let Some(peak) = peak else {
                continue;
            };

            // Rayon broadcast is synchronous, so keep its wait off a Tokio worker.
            // The blocking-pool owner participates after the broadcast as well.
            let server_for_reclaim = server.clone();
            let epoch_for_reclaim = self.epoch.clone();
            let Ok((requested_epoch, rayon_workers, rayon_worker_count, blocking_owner_collected)) =
                tokio::task::spawn_blocking(move || {
                    server_for_reclaim.avatar_sync.reclaim_idle_capacity();
                    let requested_epoch = epoch_for_reclaim.request_reclaim();
                    let rayon_results =
                        rayon::broadcast(|_| usize::from(epoch_for_reclaim.poll_current_thread()));
                    let rayon_worker_count = rayon_results.len();
                    let rayon_workers = rayon_results.into_iter().sum::<usize>();
                    let blocking_owner_collected = epoch_for_reclaim.poll_current_thread();
                    (
                        requested_epoch,
                        rayon_workers,
                        rayon_worker_count,
                        blocking_owner_collected,
                    )
                })
                .await
            else {
                warn!("idle memory reclaim cache/worker pass failed to join");
                continue;
            };
            let tokio_workers = self.collect_tokio_workers(requested_epoch).await;
            policy.complete_pass(server.player_count());
            info!(
                peak_players = peak,
                current_players = players,
                epoch = requested_epoch,
                rayon_workers,
                expected_rayon_workers = rayon_worker_count,
                tokio_workers,
                expected_tokio_workers = worker_count,
                blocking_owner_collected,
                "idle memory reclaim completed"
            );
            if tokio_workers < worker_count {
                warn!(
                    reached_tokio_workers = tokio_workers,
                    expected_tokio_workers = worker_count,
                    "idle memory reclaim did not reach every Tokio worker; remaining workers will collect on a later park or unpark"
                );
            }
            if rayon_workers < rayon_worker_count {
                warn!(
                    reached_rayon_workers = rayon_workers,
                    expected_rayon_workers = rayon_worker_count,
                    "idle memory reclaim did not reach every Rayon worker"
                );
            }
        }
    }

    async fn collect_tokio_workers(self: &Arc<Self>, requested_epoch: u64) -> usize {
        let worker_count = self.worker_epochs.len();
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut reached = 0;
        let handle = tokio::runtime::Handle::current();
        for _ in 0..16 {
            reached = self
                .worker_epochs
                .iter()
                .filter(|seen| seen.load(Ordering::Acquire) >= requested_epoch)
                .count();
            if reached == worker_count || Instant::now() >= deadline {
                break;
            }

            // Inject from outside the runtime worker so Tokio uses its global
            // queue and wakes idle workers, rather than filling one worker's LIFO
            // local queue with tasks that can all run on that same hot worker.
            let reclaim = Arc::clone(self);
            let handle_for_wave = handle.clone();
            let wave = tokio::task::spawn_blocking(move || {
                (0..worker_count.saturating_mul(64).max(64))
                    .map(|_| {
                        let reclaim = Arc::clone(&reclaim);
                        handle_for_wave.spawn(async move {
                            // Timer expiry gives the I/O driver local work too. It can
                            // otherwise remain inside Tokio's park loop while other
                            // workers consume every task from the injection queue.
                            tokio::time::sleep(Duration::from_millis(1)).await;
                            for _ in 0..8 {
                                reclaim.poll_worker();
                                tokio::task::yield_now().await;
                            }
                        })
                    })
                    .collect::<Vec<_>>()
            });
            let Ok(Ok(tasks)) =
                tokio::time::timeout_at(tokio::time::Instant::from_std(deadline), wave).await
            else {
                break;
            };
            for task in tasks {
                if tokio::time::timeout_at(tokio::time::Instant::from_std(deadline), task)
                    .await
                    .is_err()
                {
                    break;
                }
            }
        }
        self.worker_epochs
            .iter()
            .filter(|seen| seen.load(Ordering::Acquire) >= requested_epoch)
            .count()
            .max(reached.min(worker_count))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn bounded_sweep_reports_deferred_owner_then_collects_on_later_poll() {
        // This current-thread runtime can service only one allocator owner.
        // Reserve the other slot for an owner that resumes after the sweep.
        let collected = Arc::new(AtomicUsize::new(0));
        let collected_by_owner = collected.clone();
        let epoch = MemoryReclaimEpoch::new(Arc::new(move || {
            collected_by_owner.fetch_add(1, Ordering::Relaxed);
        }));
        let reclaim = MemoryReclaim::new(epoch, 2);
        let requested = reclaim.epoch.request_reclaim();
        let reached = tokio::time::timeout(
            Duration::from_secs(6),
            reclaim.collect_tokio_workers(requested),
        )
        .await
        .unwrap();
        assert_eq!(reached, 1);
        assert_eq!(collected.load(Ordering::Relaxed), 1);
        assert_eq!(reclaim.worker_epochs[1].load(Ordering::Acquire), 0);
        let resumed = Arc::clone(&reclaim);
        thread::spawn(move || {
            resumed.poll_worker();
            resumed.poll_worker();
        })
        .join()
        .unwrap();
        assert!(reclaim
            .worker_epochs
            .iter()
            .all(|seen| seen.load(Ordering::Acquire) == requested));
        assert_eq!(collected.load(Ordering::Relaxed), 2); // Once for each owner.
    }

    #[test]
    fn bounded_sweep_reports_actual_tokio_worker_coverage() {
        let collected = Arc::new(AtomicUsize::new(0));
        let collected_by_owner = Arc::clone(&collected);
        let epoch = MemoryReclaimEpoch::new(Arc::new(move || {
            collected_by_owner.fetch_add(1, Ordering::Relaxed);
        }));
        let worker_count = 16;
        let reclaim = MemoryReclaim::new(epoch, worker_count);
        let mut builder = Builder::new_multi_thread();
        reclaim.install_hooks(&mut builder);
        let runtime = builder.build().unwrap();
        let (reached, requested) = runtime.block_on(async {
            tokio::time::sleep(Duration::from_millis(100)).await;
            let requested = reclaim.epoch.request_reclaim();
            let reached = reclaim.collect_tokio_workers(requested).await;
            (reached, requested)
        });
        drop(runtime);
        let acknowledged = reclaim
            .worker_epochs
            .iter()
            .filter(|seen| seen.load(Ordering::Acquire) >= requested)
            .count();
        // Wake waves cannot guarantee that every owner leaves its park loop.
        // Coverage may increase later, but the sweep must never invent an ACK.
        assert!(reached > 0 && reached <= acknowledged && acknowledged <= worker_count);
        assert_eq!(collected.load(Ordering::Relaxed), acknowledged);
        assert!(reclaim.next_worker_id.load(Ordering::Relaxed) <= worker_count);
    }
}
