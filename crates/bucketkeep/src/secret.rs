//! A byte string that must not leak: redacted in `Debug`, compared in constant time, wiped on drop.

use std::fmt;
use std::sync::atomic::{Ordering, compiler_fence};

use crate::crypto::ct_eq;

/// Secret bytes (a secret access key, a session token, an encryption key).
///
/// - `Debug` prints `Secret(**redacted**)`; there is no `Display`.
/// - Equality is constant-time.
/// - The buffer is overwritten with zeros on drop. The bytes are never moved or grown after
///   construction, so no stale copy is left behind by reallocation.
#[derive(Clone)]
pub struct Secret(Vec<u8>);

impl Secret {
    /// Wrap bytes.
    pub fn new(bytes: Vec<u8>) -> Self {
        Self(bytes)
    }

    /// The secret bytes. Every call site is a place the secret can leak; keep them few.
    pub fn expose(&self) -> &[u8] {
        &self.0
    }

    /// Whether the secret is empty.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl From<&str> for Secret {
    fn from(s: &str) -> Self {
        Self(s.as_bytes().to_vec())
    }
}

impl From<String> for Secret {
    fn from(s: String) -> Self {
        Self(s.into_bytes())
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Secret(**redacted**)")
    }
}

impl PartialEq for Secret {
    fn eq(&self, other: &Self) -> bool {
        ct_eq(&self.0, &other.0)
    }
}

impl Eq for Secret {}

impl Drop for Secret {
    fn drop(&mut self) {
        for b in self.0.iter_mut() {
            *b = 0;
        }
        core::hint::black_box(&mut self.0);
        compiler_fence(Ordering::SeqCst);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hides_contents_when_debug_formatted() {
        // Arrange
        let secret = Secret::from("wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY");
        // Act
        let text = format!("{secret:?}");
        // Assert
        assert_eq!(text, "Secret(**redacted**)");
    }

    #[test]
    fn exposes_bytes_when_asked_explicitly() {
        // Arrange
        let secret = Secret::new(vec![1, 2, 3]);
        // Act
        let bytes = secret.expose();
        // Assert
        assert_eq!(bytes, &[1, 2, 3]);
    }

    #[test]
    fn compares_equal_when_bytes_match() {
        // Arrange
        let (a, b) = (Secret::from("k"), Secret::from("k"));
        // Act / Assert
        assert_eq!(a, b);
        assert_ne!(a, Secret::from("j"));
    }
}
