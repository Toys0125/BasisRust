//! Shared refill clock for per-peer action and bandwidth limits.
use std::time::Instant;

/// The policy is supplied on every admission so live edits keep existing debt.
#[derive(Clone, Copy)]
pub(crate) struct RateLimit {
    per_second: f64,
    burst: f64,
}

impl RateLimit {
    pub(crate) const fn new(per_second: f64, burst: f64) -> Self {
        Self { per_second, burst }
    }

    pub(crate) fn bandwidth(megabits_per_second: f64) -> Self {
        let bytes_per_second = megabits_per_second.max(0.0) * 125_000.0;
        Self::new(bytes_per_second, bytes_per_second * 2.0)
    }

    /// Apply the enforcement factor after converting to bytes. Scaling the
    /// megabit input first can leave fractional credit after an exact burst,
    /// which would admit another whole packet.
    pub(crate) fn with_headroom(self, percent: i32) -> Self {
        let factor = f64::from(percent.max(100)) / 100.0;
        Self::new(self.per_second * factor, self.burst * factor)
    }

    pub(crate) fn enabled(self) -> bool {
        self.per_second > 0.0
    }

    pub(crate) fn full_bucket(self, now: Instant) -> TokenBucket {
        TokenBucket {
            tokens: self.burst,
            last_refill: now,
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct TokenBucket {
    tokens: f64,
    last_refill: Instant,
}

impl TokenBucket {
    #[cfg(test)]
    pub(crate) fn last_refill(&self) -> Instant {
        self.last_refill
    }

    pub(crate) fn refill(&mut self, limit: RateLimit, now: Instant) {
        // Callers may capture time before another task wins the bucket lock.
        // Never rewind the clock and give credit for the same interval twice.
        let elapsed = now
            .saturating_duration_since(self.last_refill)
            .as_secs_f64();
        self.last_refill = self.last_refill.max(now);
        self.tokens = (self.tokens + limit.per_second * elapsed).min(limit.burst);
    }

    /// Actions require a full token and can never borrow against a future refill.
    pub(crate) fn consume_one(&mut self, limit: RateLimit, now: Instant) -> bool {
        self.refill(limit, now);
        if self.tokens < 1.0 {
            return false;
        }
        self.tokens -= 1.0;
        true
    }

    pub(crate) fn consume_packet(&mut self, limit: RateLimit, now: Instant, bytes: u64) -> bool {
        self.refill(limit, now);
        self.charge_packet(bytes)
    }

    /// Charge one packet after refilling once for the batch. Any credit admits
    /// the whole packet, even if its fan-out exceeds the burst.
    pub(crate) fn charge_packet(&mut self, bytes: u64) -> bool {
        if self.tokens <= 0.0 {
            return false;
        }
        self.tokens -= bytes as f64;
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn stale_time_never_replays_action_credit_or_advances_eviction_age() {
        let start = Instant::now();
        let later = start + Duration::from_secs(1);
        let actions = RateLimit::new(1.0, 1.0);
        let mut bucket = actions.full_bucket(start);
        assert!(bucket.consume_one(actions, start));
        assert!(!bucket.consume_one(actions, start + Duration::from_millis(500)));
        assert!(bucket.consume_one(actions, later));
        assert!(!bucket.consume_one(actions, start));
        assert_eq!(bucket.last_refill(), later);
        assert!(!bucket.consume_one(actions, later));
    }

    #[test]
    fn bandwidth_caps_idle_credit_and_preserves_debt_across_stale_time_and_rate_edits() {
        let start = Instant::now();
        let later = start + Duration::from_secs(10);
        let slow = RateLimit::bandwidth(1.0);
        let fast = RateLimit::bandwidth(2.0);
        let mut bucket = fast.full_bucket(start);
        assert!(bucket.consume_packet(slow, later, 500_000));
        assert!(!bucket.consume_packet(fast, start, 1));
        assert!(!bucket.consume_packet(fast, later + Duration::from_secs(1), 1));
        assert!(bucket.consume_packet(fast, later + Duration::from_millis(1001), 1));
    }
}
