//! 53-bit snowflake IDs: 41 bits of milliseconds since 2026-01-01 and 12 bits
//! of sequence. Fits a JS `Number` exactly, sorts by creation time, and needs
//! no coordination beyond one atomic.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

pub const EPOCH_MS: u64 = 1_767_225_600_000; // 2026-01-01T00:00:00Z
const SEQ_BITS: u64 = 12;

pub struct IdGen {
    last: AtomicU64,
}

impl Default for IdGen {
    fn default() -> Self {
        Self {
            last: AtomicU64::new(0),
        }
    }
}

impl IdGen {
    pub fn next(&self) -> u64 {
        let now = (SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64)
            .saturating_sub(EPOCH_MS)
            << SEQ_BITS;
        // Monotonic: take max(now, last + 1). If >4096 ids are made in one ms
        // the clock part simply runs a little ahead; ids stay unique.
        let mut prev = self.last.load(Ordering::Relaxed);
        loop {
            let next = now.max(prev + 1);
            match self
                .last
                .compare_exchange_weak(prev, next, Ordering::Relaxed, Ordering::Relaxed)
            {
                Ok(_) => return next,
                Err(p) => prev = p,
            }
        }
    }

    /// Never hand out an id at or below `id` (used after loading the DB).
    pub fn observe(&self, id: u64) {
        self.last.fetch_max(id, Ordering::Relaxed);
    }
}

pub fn timestamp_ms(id: u64) -> u64 {
    (id >> SEQ_BITS) + EPOCH_MS
}

#[cfg(test)]
mod tests {
    #[test]
    fn unique_monotonic_js_safe() {
        let g = super::IdGen::default();
        let mut last = 0;
        for _ in 0..100_000 {
            let id = g.next();
            assert!(id > last);
            assert!(id < (1u64 << 53));
            last = id;
        }
    }
}
