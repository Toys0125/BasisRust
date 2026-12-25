//! Per-DID admission, including a bounded shared allowance for owner churn.
use super::domain::{is_write, reply};
use basis_protocol::storage::{
    StorageOp, StorageReply, StorageRequest, StorageStatus, DEFAULT_BYTES_PER_PLAYER,
    MAX_BYTES_PER_PLAYER,
};
use std::{collections::HashMap, time::Instant};

#[derive(Debug)]
struct RateBudget {
    last: Instant,
    reads: f64,
    writes: f64,
    bytes: f64,
    byte_limit: usize,
}

impl RateBudget {
    fn new(limit: usize) -> Self {
        Self {
            last: Instant::now(),
            reads: 60.0,
            writes: 10.0,
            bytes: (limit * 2) as f64,
            byte_limit: limit,
        }
    }
    fn fully_refilled(&self, now: Instant) -> bool {
        let delta = now.saturating_duration_since(self.last).as_secs_f64();
        self.reads + delta * 20.0 >= 60.0
            && self.writes + delta * 2.0 >= 10.0
            && self.bytes + delta * self.byte_limit as f64 / 2.0 >= (self.byte_limit * 2) as f64
    }

    fn consume(&mut self, write: bool, bytes: usize, limit: usize) -> bool {
        self.consume_at(write, bytes, limit, Instant::now())
    }

    fn consume_at(&mut self, write: bool, bytes: usize, limit: usize, now: Instant) -> bool {
        let delta = now.saturating_duration_since(self.last).as_secs_f64();
        self.last = now;
        self.reads = (self.reads + delta * 20.0).min(60.0);
        self.writes = (self.writes + delta * 2.0).min(10.0);
        let old_capacity = (self.byte_limit * 2) as f64;
        self.bytes = (self.bytes + delta * self.byte_limit as f64 / 2.0).min(old_capacity);
        let capacity = (limit * 2) as f64;
        // Preserve outstanding byte debt across live quota changes. A completely
        // refilled bucket can adopt the new capacity without creating a bypass.
        self.bytes = if self.bytes >= old_capacity {
            capacity
        } else {
            self.bytes.min(capacity)
        };
        self.byte_limit = limit;
        let available = if write {
            &mut self.writes
        } else {
            &mut self.reads
        };
        // A shrinking write after a quota reduction can exceed the entire new
        // bucket. Admit one from a full bucket and retain its complete byte debt,
        // rather than making it impossible forever or undercharging its payload.
        let oversized_from_full = bytes as f64 > capacity && self.bytes == capacity;
        if *available < 1.0
            || (write && bytes > 0 && self.bytes < bytes as f64 && !oversized_from_full)
        {
            return false;
        }
        *available -= 1.0;
        if write {
            self.bytes -= bytes as f64;
        }
        true
    }
}

#[derive(Debug)]
pub(crate) struct RateLimiter {
    owners: HashMap<String, RateBudget>,
    overflow: RateBudget,
}

impl Default for RateLimiter {
    fn default() -> Self {
        Self {
            owners: HashMap::new(),
            overflow: RateBudget::new(DEFAULT_BYTES_PER_PLAYER),
        }
    }
}

impl RateLimiter {
    const MAX_OWNERS: usize = 8192;

    pub(crate) fn admit(
        &mut self,
        owner: &str,
        request: &StorageRequest,
        per_player_limit: usize,
    ) -> Result<usize, StorageReply> {
        let limit = per_player_limit.clamp(1, MAX_BYTES_PER_PLAYER);
        if owner.is_empty() || owner.len() > 4096 {
            return Err(reply(request, limit, StorageStatus::Denied));
        }
        let bytes = if request.op == StorageOp::Set {
            request.value.len()
        } else {
            0
        };
        if !self.consume(owner, is_write(request.op), bytes, limit) {
            return Err(reply(request, limit, StorageStatus::RateLimited));
        }
        Ok(limit)
    }

    fn consume(&mut self, owner: &str, write: bool, bytes: usize, limit: usize) -> bool {
        if let Some(budget) = self.owners.get_mut(owner) {
            return budget.consume(write, bytes, limit);
        }
        let now = Instant::now();
        // An untracked owner may already owe tokens to the shared allowance.
        // Do not promote it to a fresh bucket until that debt has refilled.
        if self.overflow.fully_refilled(now) {
            if self.owners.len() >= Self::MAX_OWNERS {
                self.owners.retain(|_, budget| !budget.fully_refilled(now));
            }
            if self.owners.len() < Self::MAX_OWNERS {
                return self
                    .owners
                    .entry(owner.to_owned())
                    .or_insert_with(|| RateBudget::new(limit))
                    .consume(write, bytes, limit);
            }
        }
        // Keep memory bounded without permanently excluding new owners when
        // all tracked buckets are busy. Sharing can only tighten their limits.
        self.overflow.consume(write, bytes, limit)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn byte_tokens_refill_and_do_not_block_reads_or_cleanup() {
        let limit = DEFAULT_BYTES_PER_PLAYER;
        let mut budget = RateBudget::new(limit);
        let now = budget.last;
        assert!(budget.consume_at(true, 16_300, limit, now));
        assert!(budget.consume_at(true, 16_300, limit, now));
        assert!(!budget.consume_at(true, 16_300, limit, now));
        assert_eq!(
            budget.writes, 8.0,
            "rejections must not consume operation tokens"
        );
        assert!(budget.consume_at(false, 0, limit, now));
        assert!(budget.consume_at(true, 0, limit, now));
        assert!(budget.consume_at(true, 8_192, limit, now + Duration::from_secs(1)));
        assert!(!budget.consume_at(true, 16_300, limit, now + Duration::from_secs(1)));
        assert!(!budget.fully_refilled(now + Duration::from_secs(1)));
    }

    #[test]
    fn oversized_writes_keep_full_byte_debt_and_eventually_refill() {
        let mut budget = RateBudget::new(16);
        let now = budget.last;
        assert!(budget.consume_at(true, 100, 16, now));
        assert_eq!(budget.bytes, -68.0);
        assert!(!budget.consume_at(true, 100, 16, now));
        assert!(
            budget.consume_at(true, 0, 16, now),
            "cleanup must not require byte tokens"
        );
        assert!(budget.consume_at(false, 0, 16, now));
        assert!(!budget.consume_at(true, 100, 16, now + Duration::from_secs(12)));
        assert!(budget.consume_at(true, 100, 16, now + Duration::from_secs(13)));
    }

    #[test]
    fn quota_changes_and_owner_churn_preserve_byte_debt() {
        let limit = DEFAULT_BYTES_PER_PLAYER;
        let mut limiter = RateLimiter::default();
        for owner in 0..RateLimiter::MAX_OWNERS {
            let mut budget = RateBudget::new(limit);
            assert!(budget.consume(true, limit * 2, limit));
            limiter.owners.insert(owner.to_string(), budget);
        }
        assert!(limiter.consume("overflow", true, limit * 2, limit));
        assert!(!limiter.consume("overflow", true, 1, limit));
        limiter.owners.remove("0");
        assert!(!limiter.consume("overflow", true, 1, limit));
        assert!(!limiter.owners.contains_key("overflow"));
        assert!(
            !limiter.consume("1", true, limit, limit * 2),
            "raising a quota must not erase debt"
        );
        limiter.overflow.last = Instant::now() - Duration::from_secs(5);
        assert!(limiter.consume("overflow", true, 1, limit));
        assert!(limiter.owners.contains_key("overflow"));
    }

    #[test]
    fn full_budget_bookkeeping_admits_new_owners_without_resetting_active_limits() {
        let mut budgets = RateLimiter::default();
        for owner in 0..8192 {
            budgets
                .owners
                .insert(owner.to_string(), RateBudget::new(DEFAULT_BYTES_PER_PLAYER));
        }
        assert!(budgets.consume("new", false, 0, DEFAULT_BYTES_PER_PLAYER));
        assert!(budgets.owners.len() <= RateLimiter::MAX_OWNERS);
        for _ in 0..59 {
            assert!(budgets.consume("new", false, 0, DEFAULT_BYTES_PER_PLAYER));
        }
        assert!(!budgets.consume("new", false, 0, DEFAULT_BYTES_PER_PLAYER));
    }

    #[test]
    fn owner_churn_preserves_depleted_budgets_and_shared_overflow_debt() {
        let mut limiter = RateLimiter::default();
        for owner in 0..RateLimiter::MAX_OWNERS {
            limiter.owners.insert(
                owner.to_string(),
                RateBudget {
                    last: Instant::now(),
                    reads: 0.0,
                    writes: 0.0,
                    bytes: 0.0,
                    byte_limit: DEFAULT_BYTES_PER_PLAYER,
                },
            );
        }
        assert!(!limiter.consume("0", true, 0, DEFAULT_BYTES_PER_PLAYER));
        for owner in RateLimiter::MAX_OWNERS..RateLimiter::MAX_OWNERS + 10 {
            assert!(limiter.consume(&owner.to_string(), true, 0, DEFAULT_BYTES_PER_PLAYER));
        }
        assert!(!limiter.consume("another", true, 0, DEFAULT_BYTES_PER_PLAYER));
        assert!(
            !limiter.consume("0", true, 0, DEFAULT_BYTES_PER_PLAYER),
            "churn reset a depleted owner"
        );
        assert_eq!(limiter.owners.len(), RateLimiter::MAX_OWNERS);

        // A free slot must not give an overflow owner a fresh write allowance.
        limiter.owners.remove("1");
        let overflow_owner = RateLimiter::MAX_OWNERS.to_string();
        assert!(!limiter.consume(&overflow_owner, true, 0, DEFAULT_BYTES_PER_PLAYER));
        assert!(!limiter.owners.contains_key(&overflow_owner));
        limiter.overflow.last = Instant::now() - Duration::from_secs(6);
        assert!(limiter.consume(&overflow_owner, true, 0, DEFAULT_BYTES_PER_PLAYER));
        assert!(limiter.owners.contains_key(&overflow_owner));
    }

    #[test]
    fn evicts_only_budgets_whose_read_and_write_tokens_have_refilled() {
        let mut limiter = RateLimiter::default();
        for owner in 0..RateLimiter::MAX_OWNERS {
            limiter.owners.insert(
                owner.to_string(),
                RateBudget {
                    last: Instant::now(),
                    reads: 0.0,
                    writes: 0.0,
                    bytes: 0.0,
                    byte_limit: DEFAULT_BYTES_PER_PLAYER,
                },
            );
        }
        let refill_time = Instant::now() - Duration::from_secs(6);
        limiter.owners.get_mut("0").unwrap().last = refill_time;
        assert!(limiter.consume("new", true, 0, DEFAULT_BYTES_PER_PLAYER));
        assert!(!limiter.owners.contains_key("0"));
        assert!(limiter.owners.contains_key("1"));
        assert_eq!(limiter.owners.len(), RateLimiter::MAX_OWNERS);
    }
}
