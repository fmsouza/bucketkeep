//! SplitMix64: a tiny deterministic generator for tables and test data (never for secrets).

/// SplitMix64 (Steele, Lea, Flood 2014).
#[derive(Debug, Clone)]
pub(crate) struct SplitMix64(u64);

impl SplitMix64 {
    /// A generator starting at `seed`.
    pub(crate) const fn new(seed: u64) -> Self {
        Self(seed)
    }

    /// The next value.
    pub(crate) const fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn repeats_sequence_when_seed_is_the_same() {
        // Arrange
        let mut a = SplitMix64::new(7);
        let mut b = SplitMix64::new(7);
        // Act
        let xs: Vec<u64> = (0..4).map(|_| a.next_u64()).collect();
        let ys: Vec<u64> = (0..4).map(|_| b.next_u64()).collect();
        // Assert
        assert_eq!(xs, ys);
        assert_ne!(xs[0], xs[1]);
    }

    #[test]
    fn matches_reference_output_when_seed_is_zero() {
        // Arrange
        let mut g = SplitMix64::new(0);
        // Act
        let first = g.next_u64();
        // Assert
        assert_eq!(first, 0xE220_A839_7B1D_CDAF);
    }
}
