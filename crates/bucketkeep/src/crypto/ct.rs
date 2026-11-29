//! Constant-time comparison.

/// Compare two byte strings without an early exit on the first difference. Lengths are not
/// secret (a MAC or signature has a fixed, public length), so unequal lengths return at once.
pub fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b) {
        diff |= x ^ y;
    }
    core::hint::black_box(diff) == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn returns_true_when_slices_are_equal() {
        // Arrange / Act
        let same = ct_eq(b"signature", b"signature");
        // Assert
        assert!(same);
    }

    #[test]
    fn returns_false_when_last_byte_differs() {
        // Arrange / Act
        let same = ct_eq(b"signature", b"signaturf");
        // Assert
        assert!(!same);
    }

    #[test]
    fn returns_false_when_lengths_differ() {
        // Arrange / Act
        let same = ct_eq(b"sig", b"signature");
        // Assert
        assert!(!same);
    }
}
