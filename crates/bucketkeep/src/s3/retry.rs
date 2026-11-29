//! When and how long to wait before retrying a failed request.

/// Exponential backoff with jitter. Only retryable failures (transport errors, throttling,
/// 5xx) of requests that are safe to repeat are retried.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetryPolicy {
    /// Total attempts, including the first (1 disables retries).
    pub max_attempts: u32,
    /// Delay before the second attempt.
    pub base_delay_ms: u64,
    /// Cap on any single delay.
    pub max_delay_ms: u64,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_attempts: 4,
            base_delay_ms: 100,
            max_delay_ms: 5_000,
        }
    }
}

fn mix(mut z: u64) -> u64 {
    // splitmix64: a cheap, well-spread hash of the seed.
    z = z.wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

impl RetryPolicy {
    /// Delay after failed attempt `attempt` (1-based): `base * 2^(attempt-1)`, capped, then
    /// drawn from `[full/2, full]` by `seed` (seed 0 means no jitter).
    pub fn delay_ms(&self, attempt: u32, seed: u64) -> u64 {
        let shift = attempt.saturating_sub(1).min(63);
        let full = self
            .base_delay_ms
            .saturating_mul(1u64 << shift)
            .min(self.max_delay_ms);
        if seed == 0 {
            return full;
        }
        let low = full / 2;
        low + mix(seed) % (full - low + 1)
    }
}

/// Waits between attempts. Hosts without threads (WASM) supply their own or use [`NoSleep`].
pub trait Sleeper: Send {
    /// Block for `ms` milliseconds.
    fn sleep_ms(&mut self, ms: u64);
}

/// Does not wait (tests, and hosts that pace retries themselves).
#[derive(Debug, Clone, Copy, Default)]
pub struct NoSleep;

impl Sleeper for NoSleep {
    fn sleep_ms(&mut self, _ms: u64) {}
}

/// Sleeps the current thread.
#[cfg(not(target_arch = "wasm32"))]
#[derive(Debug, Clone, Copy, Default)]
pub struct ThreadSleeper;

#[cfg(not(target_arch = "wasm32"))]
impl Sleeper for ThreadSleeper {
    fn sleep_ms(&mut self, ms: u64) {
        std::thread::sleep(std::time::Duration::from_millis(ms));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn grows_delay_exponentially_when_attempts_increase() {
        // Arrange
        let p = RetryPolicy {
            max_attempts: 5,
            base_delay_ms: 100,
            max_delay_ms: 1_000,
        };
        // Act
        let delays: Vec<u64> = (1..5).map(|a| p.delay_ms(a, 0)).collect();
        // Assert
        assert_eq!(delays, [100, 200, 400, 800]);
    }

    #[test]
    fn caps_delay_when_backoff_exceeds_max() {
        // Arrange
        let p = RetryPolicy {
            max_attempts: 10,
            base_delay_ms: 100,
            max_delay_ms: 1_000,
        };
        // Act
        let d = p.delay_ms(9, 0);
        // Assert
        assert_eq!(d, 1_000);
    }

    #[test]
    fn jitters_within_half_when_seed_varies() {
        // Arrange
        let p = RetryPolicy::default();
        // Act
        let delays: Vec<u64> = (0..50).map(|seed| p.delay_ms(2, seed)).collect();
        // Assert
        let full = p.delay_ms(2, 0);
        assert!(delays.iter().all(|&d| d >= full / 2 && d <= full));
        assert!(delays.iter().any(|&d| d != full));
    }
}
