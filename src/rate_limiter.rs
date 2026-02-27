// rate_limiter.rs — Token bucket rate limiter.
//
// Prevents any single user from flooding the server with messages.
// Uses the "token bucket" algorithm, which is the industry standard
// (used by AWS API Gateway, Stripe, Discord, etc.)
//
// HOW IT WORKS:
//   - Each user gets a bucket with `max_tokens` tokens (e.g., 10).
//   - Each action consumes 1 token.
//   - Tokens refill at `refill_rate` per second (e.g., 3.0).
//   - If the bucket is empty, the action is rejected.
//
//   This allows bursts (10 rapid messages) while enforcing a sustained
//   rate (3 messages/sec). Perfect for chat: you can paste a few lines
//   quickly, but can't flood the channel.
//
// WHY std::sync::Mutex (not tokio::sync):
//   Every check mutates the bucket (refill + consume), so we always need
//   exclusive access. The lock is held for ~100ns (a few arithmetic ops),
//   so an async-aware lock would be overkill. tokio docs explicitly say:
//   "use std::sync::Mutex for short critical sections."
//
// SCALING NOTE:
//   In a multi-node deployment, rate limiting must move to Redis
//   (using INCR + EXPIRE for a sliding window). This module would become
//   a thin client calling Redis instead of managing local buckets.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::Instant;

/// A per-user token bucket.
struct TokenBucket {
    tokens: f64,
    last_refill: Instant,
}

/// Thread-safe rate limiter using token bucket algorithm.
pub struct RateLimiter {
    buckets: Mutex<HashMap<String, TokenBucket>>,
    max_tokens: f64,
    refill_rate: f64,
}

impl RateLimiter {
    /// Create a new rate limiter.
    ///
    /// - `max_tokens`: Maximum burst size (e.g., 10 = allow 10 rapid messages)
    /// - `refill_rate`: Tokens per second (e.g., 3.0 = 3 sustained messages/sec)
    pub fn new(max_tokens: u32, refill_rate: f64) -> Self {
        Self {
            buckets: Mutex::new(HashMap::new()),
            max_tokens: max_tokens as f64,
            refill_rate,
        }
    }

    /// Check if a user may perform an action.
    /// Returns `true` and consumes a token if allowed, `false` if rate-limited.
    pub fn check(&self, key: &str) -> bool {
        let mut buckets = self.buckets.lock().unwrap();
        let bucket = buckets.entry(key.to_string()).or_insert(TokenBucket {
            tokens: self.max_tokens,
            last_refill: Instant::now(),
        });

        // Refill tokens proportional to elapsed time
        let now = Instant::now();
        let elapsed = now.duration_since(bucket.last_refill).as_secs_f64();
        bucket.tokens = (bucket.tokens + elapsed * self.refill_rate).min(self.max_tokens);
        bucket.last_refill = now;

        // Attempt to consume one token
        if bucket.tokens >= 1.0 {
            bucket.tokens -= 1.0;
            true
        } else {
            false
        }
    }

    /// Remove a user's bucket when they disconnect (prevents memory leak).
    pub fn remove(&self, key: &str) {
        let mut buckets = self.buckets.lock().unwrap();
        buckets.remove(key);
    }
}
