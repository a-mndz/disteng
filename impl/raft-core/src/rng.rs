//! Deterministic xorshift64* RNG shared by node and harness.
//!
//! Cross-platform reproducible: no OS entropy, no time, identical output for a
//! given seed on every target (PROJECT_BIBLE Axiom 4 — deterministic simulation).
#[derive(Debug, Clone)]
pub struct Rng {
    state: u64,
}

impl Rng {
    /// A zero seed degenerates the generator, so remap it to a nonzero constant.
    pub fn seed(seed: u64) -> Self {
        Rng {
            state: if seed == 0 {
                0x9E37_79B9_7F4A_7C15
            } else {
                seed
            },
        }
    }

    pub fn next_u64(&mut self) -> u64 {
        let mut x = self.state;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.state = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    /// Uniform-ish value in `[0, n)`. `n == 0` yields 0.
    pub fn next_range(&mut self, n: u64) -> u64 {
        if n == 0 {
            0
        } else {
            self.next_u64() % n
        }
    }

    /// True with probability `permille` per mille (e.g. 300 == 30%).
    pub fn next_permille(&mut self, permille: u32) -> bool {
        (self.next_u64() % 1000) < u64::from(permille)
    }

    pub fn fill_bytes(&mut self, buf: &mut [u8]) {
        for chunk in buf.chunks_mut(8) {
            let v = self.next_u64().to_le_bytes();
            chunk.copy_from_slice(&v[..chunk.len()]);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::Rng;

    #[test]
    fn deterministic_given_seed() {
        let mut a = Rng::seed(42);
        let mut b = Rng::seed(42);
        for _ in 0..100 {
            assert_eq!(a.next_u64(), b.next_u64());
        }
    }

    #[test]
    fn zero_seed_does_not_stick() {
        let mut r = Rng::seed(0);
        let a = r.next_u64();
        let b = r.next_u64();
        assert_ne!(a, 0);
        assert_ne!(a, b);
    }

    #[test]
    fn range_respects_bound() {
        let mut r = Rng::seed(7);
        for _ in 0..1000 {
            assert!(r.next_range(5) < 5);
        }
    }

    #[test]
    fn fill_bytes_covers_every_byte() {
        let mut r = Rng::seed(9);
        let mut buf = [0u8; 37]; // deliberately not 8-aligned
        r.fill_bytes(&mut buf);
        assert!(buf.iter().any(|&b| b != 0));
    }
}
