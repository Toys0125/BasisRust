//! Like the C# reduction send pass, size work in sender/receiver pairs per
//! busy millisecond. A worker is a concurrent job on the existing Rayon pool.
use std::time::{Duration, Instant};

const STEP: Duration = Duration::from_millis(100);
const RETRY: Duration = Duration::from_secs(30);
const TRIAL_PASSES: u32 = 24;
const GROWTH_CPU_LIMIT: f64 = 0.70;
// Keep contention on the one UDP socket bounded even in a wide build pool.
const MAX_AUTO_FLUSH_LANES: usize = 3;
/// Automatic send worker ceiling for a single UDP socket.
pub const WORKERS_PER_SOCKET: usize = 8;

#[derive(Clone, Copy, Debug, Default)]
pub struct SendWorkerStats {
    pub workers: usize,
    pub cap: usize,
    pub budget_percent: i32,
    pub duty: f64,
    pub pairs_per_worker_ms: f64,
    pub cpu_fraction: f64,
    pub cores: usize,
}

#[derive(Debug)]
struct Trial {
    from: usize,
    rate: f64,
    samples: u32,
}

#[derive(Debug)]
struct Ceiling {
    players: usize,
    rate: f64,
    until: Instant,
}

#[derive(Debug)]
pub(super) struct SendWorkers {
    stats: SendWorkerStats,
    floor: usize,
    limit: usize,
    aggregate_rate: f64,
    flush_duty: f64,
    flush_lanes: usize,
    untimed_passes: u32,
    trial: Option<Trial>,
    ceiling: Option<Ceiling>,
    last_step: Option<Instant>,
    last_cpu: Option<(Instant, Duration)>,
}

impl SendWorkers {
    pub fn new(degree: i32, budget: i32) -> Self {
        let cores = std::thread::available_parallelism().map_or(1, usize::from);
        Self::with_capacity(cores, rayon::current_num_threads(), degree, budget)
    }

    fn with_capacity(cores: usize, pool: usize, degree: i32, budget: i32) -> Self {
        let available = cores.min(pool).max(1);
        let (floor, limit) = if degree > 0 {
            let pinned = available.min(degree as usize);
            (pinned, pinned)
        } else {
            // One send socket. Reserve room for the tick and transport threads
            // and split the remaining small-host allowance with peer updates.
            // Rust has no shared core lease, so spare capacity above that floor
            // must earn its keep in a timed trial.
            let spare = cores.saturating_sub(2.min(cores / 2)).max(1);
            let limit = available.min(spare).min(WORKERS_PER_SOCKET);
            ((spare / 2).clamp(1, 4).min(limit), limit)
        };
        Self {
            stats: SendWorkerStats {
                workers: floor,
                cap: limit,
                cores,
                budget_percent: if budget <= 0 {
                    60
                } else {
                    budget.clamp(20, 85)
                },
                ..Default::default()
            },
            floor,
            limit,
            aggregate_rate: 0.0,
            flush_duty: 0.0,
            flush_lanes: 1,
            untimed_passes: 0,
            trial: None,
            ceiling: None,
            last_step: None,
            last_cpu: None,
        }
    }

    pub fn stats(&self) -> SendWorkerStats {
        self.stats
    }

    fn budget_ms(&self, period_ms: u64) -> f64 {
        period_ms.max(1) as f64 * f64::from(self.stats.budget_percent) / 100.0
    }

    pub fn begin(&mut self, now: Instant, players: usize, slices: usize, period_ms: u64) -> usize {
        if self
            .last_step
            .is_none_or(|last| now.duration_since(last) >= STEP)
        {
            self.last_step = Some(now);
            if let Some(cpu) = process_cpu_time() {
                self.sample_cpu(now, cpu);
            }
            self.tune(now, players, slices, period_ms);
            self.tune_flush(players);
        }
        self.stats.workers
    }

    pub(super) fn flush_lanes(&self) -> usize {
        self.flush_lanes
    }

    fn tune_flush(&mut self, players: usize) {
        if players <= 1 || self.untimed_passes >= TRIAL_PASSES {
            self.flush_lanes = 1;
            self.flush_duty = 0.0;
            return;
        }
        // A serial socket flush can exhaust the whole send budget regardless
        // of build parallelism. Widen only under sustained send pressure and
        // leave headroom before giving lanes back to avoid oscillating.
        if self.stats.cpu_fraction > GROWTH_CPU_LIMIT || self.flush_duty < 0.5 {
            self.flush_lanes = self.flush_lanes.saturating_sub(1).max(1);
        } else if self.flush_duty > 1.0 {
            self.flush_lanes = (self.flush_lanes + 1).min(MAX_AUTO_FLUSH_LANES);
        }
        self.flush_lanes = self.flush_lanes.min(self.stats.workers);
    }

    fn sample_cpu(&mut self, now: Instant, cpu: Duration) {
        if let Some((last, before)) = self.last_cpu.replace((now, cpu)) {
            let capacity = now.duration_since(last).as_secs_f64() * self.stats.cores as f64;
            if capacity > 0.0 {
                let usage = cpu.saturating_sub(before).as_secs_f64() / capacity;
                smooth(&mut self.stats.cpu_fraction, usage.min(1.0), 0.3);
            }
        }
    }

    fn tune(&mut self, now: Instant, players: usize, slices: usize, period_ms: u64) {
        // If a busy room goes quiet, a trial can otherwise wait indefinitely
        // for its remaining timeable passes and keep unnecessary workers.
        if players <= 1 || self.untimed_passes >= TRIAL_PASSES {
            self.trial = None;
            self.ceiling = None;
            self.stats.cap = self.limit;
            self.stats.workers = if players <= 1 {
                self.floor
            } else {
                self.stats.workers.saturating_sub(1).max(self.floor)
            };
            self.stats.pairs_per_worker_ms = 0.0;
            if players <= 1 {
                self.stats.duty = 0.0;
            }
            self.aggregate_rate = 0.0;
            return;
        }
        // A failed trial during the join ramp can otherwise pin a busy room
        // to one worker for 30 seconds. Retry when throughput has halved and
        // the smoothed send pass alone takes at least two tick periods.
        let cpu_available = self.stats.cpu_fraction <= GROWTH_CPU_LIMIT;
        let overloaded = self.stats.duty * f64::from(self.stats.budget_percent) >= 200.0;
        if self.ceiling.as_ref().is_some_and(|c| {
            now >= c.until
                || players.abs_diff(c.players) * 4 > c.players
                || (cpu_available && overloaded && self.aggregate_rate <= c.rate * 0.5)
        }) {
            self.ceiling = None;
            self.stats.cap = self.limit;
        }

        if let Some(trial) = &self.trial {
            if trial.samples < TRIAL_PASSES {
                return;
            }
            if self.aggregate_rate < trial.rate * 1.05 {
                self.ceiling = Some(Ceiling {
                    players,
                    rate: self.aggregate_rate,
                    until: now + RETRY,
                });
                self.stats.cap = trial.from;
                self.stats.workers = trial.from;
            }
            self.trial = None;
        }

        let rate = self.stats.pairs_per_worker_ms;
        if rate <= 0.0 || self.floor == self.stats.cap {
            return;
        }
        let pairs = players.div_ceil(slices.max(1)) as f64 * players as f64;
        let needed = (pairs / (rate * self.budget_ms(period_ms))).ceil() as usize;
        let target = needed.clamp(self.floor, self.stats.cap);
        let current = self.stats.workers;
        if target < current {
            self.stats.workers -= 1;
        } else if target > current && cpu_available {
            self.trial = Some(Trial {
                from: current,
                rate: self.aggregate_rate,
                samples: 0,
            });
            self.stats.workers = target.min(current * 2);
        }
    }

    #[cfg(test)]
    pub fn record(&mut self, pairs: u64, jobs: usize, period_ms: u64, elapsed: Duration) {
        self.record_phases(pairs, jobs, jobs, period_ms, elapsed, Duration::ZERO);
    }

    pub fn record_phases(
        &mut self,
        pairs: u64,
        build_jobs: usize,
        flush_jobs: usize,
        period_ms: u64,
        build_elapsed: Duration,
        flush_elapsed: Duration,
    ) {
        let build_ms = build_elapsed.as_secs_f64() * 1000.0;
        let flush_ms = flush_elapsed.as_secs_f64() * 1000.0;
        let busy_ms = build_ms + flush_ms;
        let budget_ms = self.budget_ms(period_ms);
        let duty = busy_ms / budget_ms;
        // Bound the influence of a single scheduler stall on the moving average.
        self.flush_duty = self.flush_duty * 0.9 + (flush_ms / budget_ms).min(2.0) * 0.1;
        smooth(&mut self.stats.duty, duty, 0.1);
        if pairs == 0 || build_jobs == 0 || busy_ms < 0.25 {
            self.untimed_passes = self.untimed_passes.saturating_add(1);
            return;
        }
        self.untimed_passes = 0;
        let rate = pairs as f64 / busy_ms;
        let flush_width = flush_jobs.max(1) as f64;
        let worker_ms = build_ms * build_jobs as f64 + flush_ms * flush_width;
        let per_worker_rate = pairs as f64 / worker_ms.max(busy_ms);
        smooth(&mut self.aggregate_rate, rate, 0.1);
        smooth(&mut self.stats.pairs_per_worker_ms, per_worker_rate, 0.1);
        if let Some(trial) = &mut self.trial {
            trial.samples += 1;
        }
    }
}

fn smooth(average: &mut f64, sample: f64, weight: f64) {
    if *average == 0.0 {
        *average = sample;
    } else {
        *average += weight * (sample - *average);
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn process_cpu_time() -> Option<Duration> {
    use rustix::time::{clock_gettime_dynamic, ClockId, DynamicClockId};
    let time = clock_gettime_dynamic(DynamicClockId::Known(ClockId::ProcessCPUTime)).ok()?;
    Some(Duration::new(time.tv_sec as u64, time.tv_nsec as u32))
}

#[cfg(windows)]
fn process_cpu_time() -> Option<Duration> {
    use windows_sys::Win32::{
        Foundation::FILETIME,
        System::Threading::{GetCurrentProcess, GetProcessTimes},
    };
    let mut created = FILETIME {
        dwLowDateTime: 0,
        dwHighDateTime: 0,
    };
    let (mut exited, mut kernel, mut user) = (created, created, created);
    // SAFETY: the current process pseudo-handle is valid for this call and
    // each FILETIME points to separate, writable storage.
    let ok = unsafe {
        GetProcessTimes(
            GetCurrentProcess(),
            &mut created,
            &mut exited,
            &mut kernel,
            &mut user,
        )
    };
    let ticks = |t: FILETIME| (u64::from(t.dwHighDateTime) << 32) | u64::from(t.dwLowDateTime);
    (ok != 0).then(|| Duration::from_nanos((ticks(kernel) + ticks(user)) * 100))
}

#[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
fn process_cpu_time() -> Option<Duration> {
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn socket_pressure_scales_flush_independently_of_build_time() {
        let mut controller = SendWorkers::with_capacity(8, 8, 4, 50);
        let mut now = Instant::now();
        let mut step = |passes: u32, build_ms, flush_ms| {
            for _ in 0..passes {
                controller.record_phases(
                    40_000,
                    4,
                    controller.flush_lanes(),
                    10,
                    Duration::from_millis(build_ms),
                    Duration::from_millis(flush_ms),
                );
            }
            now += STEP;
            controller.begin(now, 200, 1, 10);
            controller.flush_lanes()
        };
        assert_eq!(step(40, 12, 1), 1); // Only the build is slow.
        assert_eq!(step(1, 1, 1000), 1); // One long stall.
        assert_eq!(step(40, 1, 9), 2);
        assert_eq!(step(40, 1, 9), 3);
        assert_eq!(step(40, 1, 9), 3);
        assert_eq!(step(40, 1, 4), 3); // Hold inside the dead band.
        assert_eq!(step(40, 1, 1), 2);
        assert_eq!(step(40, 1, 1), 1);
    }

    #[test]
    fn automatic_flush_respects_worker_cpu_and_idle_limits() {
        let mut controller = SendWorkers::with_capacity(8, 2, 0, 0);
        controller.flush_duty = 2.0;
        controller.tune_flush(200);
        controller.tune_flush(200);
        assert_eq!(controller.flush_lanes(), 2);
        controller.stats.cpu_fraction = 0.8;
        controller.tune_flush(200);
        assert_eq!(controller.flush_lanes(), 1);
        controller.stats.cpu_fraction = 0.5;
        controller.tune_flush(200);
        assert_eq!(controller.flush_lanes(), 2);
        for _ in 0..TRIAL_PASSES {
            controller.record(0, 0, 10, Duration::ZERO);
        }
        controller.tune_flush(200);
        assert_eq!(controller.flush_lanes(), 1);
        assert_eq!(controller.flush_duty, 0.0);

        controller.record(40_000, 2, 10, Duration::from_millis(4));
        controller.flush_duty = 2.0;
        controller.tune_flush(200);
        assert_eq!(controller.flush_lanes(), 2);
        controller.tune_flush(1);
        assert_eq!(controller.flush_lanes(), 1);
        assert_eq!(controller.flush_duty, 0.0);
    }

    #[test]
    fn core_and_pool_limits_apply_to_auto_and_pinned_widths() {
        for (cores, pool, degree, floor, cap) in [
            (1, 8, 0, 1, 1),
            (2, 2, 0, 1, 1),
            (4, 4, 0, 1, 2),
            (8, 8, -1, 3, 6),
            (32, 32, 0, 4, 8),
            (32, 2, 0, 2, 2),
            (4, 8, 99, 4, 4),
            (32, 8, 16, 8, 8),
            (32, 32, 12, 12, 12),
        ] {
            let mut controller = SendWorkers::with_capacity(cores, pool, degree, 0);
            let stats = controller.stats();
            assert_eq!((stats.workers, stats.cap), (floor, cap));
            assert_eq!(stats.budget_percent, 60);
            controller.tune(Instant::now(), 5000, 1, 4);
            assert_eq!(controller.stats.workers, floor, "no timed pass yet");
            if degree > 0 {
                controller.record(500, 1, 4, Duration::from_millis(20));
                controller.tune(Instant::now(), 5000, 1, 4);
                assert_eq!(controller.stats.workers, floor);
            }
        }
        for (setting, expected) in [(-1, 60), (1, 20), (57, 57), (90, 85)] {
            let controller = SendWorkers::with_capacity(4, 4, 0, setting);
            assert_eq!(controller.stats.budget_percent, expected);
        }
    }

    #[test]
    fn budget_uses_actual_jobs_and_paced_period_and_sizes_the_next_slice() {
        let mut controller = SendWorkers::with_capacity(4, 4, 0, 50);
        let now = Instant::now();
        controller.record(1_000, 1, 12, Duration::from_micros(249));
        assert_eq!(controller.stats.pairs_per_worker_ms, 0.0);
        controller.record(12_000, 2, 12, Duration::from_millis(6));
        assert_eq!(controller.stats.pairs_per_worker_ms, 1_000.0);
        assert_eq!(controller.aggregate_rate, 2_000.0);
        controller.tune(now, 100, 2, 12);
        assert_eq!(controller.stats.workers, 1);
        controller.tune(now, 100, 1, 12);
        assert_eq!(controller.stats.workers, 2);
    }

    #[test]
    fn process_cpu_is_normalized_and_saturation_prevents_widening() {
        let mut controller = SendWorkers::with_capacity(4, 4, 0, 0);
        let now = Instant::now();
        controller.record(10_000, 1, 12, Duration::from_millis(9));
        controller.sample_cpu(now, Duration::ZERO);
        controller.sample_cpu(now + STEP, Duration::from_millis(320));
        assert!((controller.stats.cpu_fraction - 0.8).abs() < 1e-6);
        controller.tune(now + STEP, 100, 1, 12);
        assert_eq!(controller.stats.workers, 1);
        controller.sample_cpu(now + STEP * 2, Duration::from_millis(400));
        assert!((controller.stats.cpu_fraction - 0.62).abs() < 1e-6);
        controller.tune(now + STEP * 2, 100, 1, 12);
        assert_eq!(controller.stats.workers, 2);
    }

    #[test]
    fn productive_widening_stays_and_a_lighter_pass_returns_one_worker_at_a_time() {
        let now = Instant::now();
        let mut controller = SendWorkers::with_capacity(32, 32, 0, 0);
        controller.record(40_000, 4, 12, Duration::from_millis(15));
        assert!((controller.stats.duty - 15.0 / 7.2).abs() < 1e-6);
        controller.tune(now, 200, 1, 12);
        assert_eq!(controller.stats.workers, 8);
        for _ in 0..TRIAL_PASSES {
            controller.record(40_000, 8, 12, Duration::from_millis(8));
        }
        controller.tune(now + STEP, 200, 1, 12);
        assert_eq!(controller.stats.workers, 8);
        assert!(controller.trial.is_none());
        controller.tune(now + STEP * 2, 100, 1, 12);
        assert_eq!(controller.stats.workers, 7);
    }

    #[test]
    fn unproductive_widening_is_rolled_back_until_population_change_or_retry() {
        for (players, wait) in [(126, STEP), (100, RETRY)] {
            let now = Instant::now();
            let mut controller = SendWorkers::with_capacity(4, 4, 0, 0);
            controller.record(10_000, 1, 12, Duration::from_millis(9));
            controller.tune(now, 100, 1, 12);
            for _ in 1..TRIAL_PASSES {
                controller.record(10_000, 2, 12, Duration::from_millis(9));
            }
            controller.tune(now + STEP, 100, 1, 12);
            assert_eq!(controller.stats.workers, 2);
            controller.record(10_000, 2, 12, Duration::from_millis(9));
            let settled = now + STEP * 2;
            controller.tune(settled, 100, 1, 12);
            assert_eq!((controller.stats.workers, controller.stats.cap), (1, 1));
            controller.tune(settled + STEP, 125, 1, 12);
            assert_eq!(controller.stats.workers, 1);
            controller.tune(settled + wait, players, 1, 12);
            assert_eq!((controller.stats.workers, controller.stats.cap), (2, 2));
        }
    }

    #[test]
    fn sustained_slowdown_can_reopen_a_trial_at_constant_population() {
        let now = Instant::now();
        let mut controller = SendWorkers::with_capacity(4, 4, 0, 0);
        controller.record(10_000, 1, 12, Duration::from_millis(9));
        controller.tune(now, 100, 1, 12);
        for _ in 0..TRIAL_PASSES {
            controller.record(10_000, 2, 12, Duration::from_millis(9));
        }
        controller.tune(now + STEP, 100, 1, 12);
        assert_eq!(controller.stats.cap, 1);

        // One long flush should not undo the backoff.
        controller.record(10_000, 1, 12, Duration::from_millis(60));
        controller.tune(now + 2 * STEP, 100, 1, 12);
        assert_eq!(controller.stats.cap, 1);
        for _ in 0..TRIAL_PASSES {
            controller.record(10_000, 1, 12, Duration::from_millis(40));
        }
        controller.stats.cpu_fraction = 0.8;
        controller.tune(now + 3 * STEP, 100, 1, 12);
        assert_eq!(controller.stats.cap, 1);
        controller.stats.cpu_fraction = 0.6;
        controller.tune(now + 4 * STEP, 100, 1, 12);
        assert_eq!((controller.stats.workers, controller.stats.cap), (2, 2));

        // If widening still fails, compare against the new, slower rate.
        for _ in 0..TRIAL_PASSES {
            controller.record(10_000, 2, 12, Duration::from_millis(40));
        }
        controller.tune(now + 5 * STEP, 100, 1, 12);
        controller.tune(now + 6 * STEP, 100, 1, 12);
        assert_eq!((controller.stats.workers, controller.stats.cap), (1, 1));
    }

    #[test]
    fn short_passes_and_empty_rooms_do_not_pin_an_unfinished_trial() {
        let now = Instant::now();
        let mut controller = SendWorkers::with_capacity(4, 4, 0, 0);
        controller.record(10_000, 1, 12, Duration::from_millis(9));
        assert_eq!(controller.begin(now, 100, 1, 12), 2);
        for _ in 0..TRIAL_PASSES {
            controller.record(100, 2, 4, Duration::from_micros(100));
        }
        assert_eq!(controller.begin(now + STEP / 2, 10, 1, 4), 2);
        assert_eq!(controller.begin(now + STEP, 10, 1, 4), 1);
        assert!(controller.trial.is_none());
        assert_eq!(controller.stats.pairs_per_worker_ms, 0.0);
        controller.tune(now + STEP * 2, 0, 0, 4);
        assert_eq!(controller.stats.duty, 0.0);
    }

    #[test]
    fn duty_counts_elapsed_time_and_capacity_weights_each_phase() {
        let mut controller = SendWorkers::with_capacity(4, 4, 0, 50);
        // Two builders for 4 ms, then one sender for 2 ms.
        controller.record_phases(
            12_000,
            2,
            1,
            12,
            Duration::from_millis(4),
            Duration::from_millis(2),
        );
        assert_eq!(controller.stats.duty, 1.0);
        assert_eq!(controller.aggregate_rate, 2_000.0);
        assert_eq!(controller.stats.pairs_per_worker_ms, 1_200.0);
    }

    #[test]
    fn serial_flush_phase_does_not_pin_unnecessary_build_workers() {
        let now = Instant::now();
        let mut controller = SendWorkers::with_capacity(4, 4, 0, 60);
        // Seed at 2 workers after a heavy tick.
        controller.record_phases(
            10_000,
            1,
            1,
            12,
            Duration::from_millis(5),
            Duration::from_millis(4),
        );
        controller.tune(now, 100, 1, 12);
        assert_eq!(controller.stats.workers, 2);
        // Complete trial with a faster build and serial flush (1 lane).
        for _ in 0..TRIAL_PASSES {
            controller.record_phases(
                10_000,
                2,
                1,
                12,
                Duration::from_millis(1),
                Duration::from_millis(4),
            );
        }
        // Single-worker cost is 2*1ms + 4ms = 6ms <= 7.2ms budget, so it scales back to 1.
        controller.tune(now + STEP, 100, 1, 12);
        assert_eq!(controller.stats.workers, 1);
    }
}
