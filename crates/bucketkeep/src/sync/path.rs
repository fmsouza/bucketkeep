//! Logical paths: the names apps and file trees use, validated to be portable and safe.

use std::fmt;

use crate::{Error, Result};

/// Longest path, in bytes (S3's key limit).
pub const MAX_PATH_BYTES: usize = 1024;
/// The engine's own folder; no logical path may start with it.
pub const RESERVED_ROOT: &str = ".bucketkeep";

/// A validated path: `/`-separated, relative, no empty, `.` or `..` segments, no control
/// characters or backslashes, at most 1024 bytes, not under `.bucketkeep`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct LogicalPath(String);

impl std::borrow::Borrow<str> for LogicalPath {
    // Sound: `Eq`, `Ord` and `Hash` are derived from the inner `String`, as `str`'s are.
    fn borrow(&self) -> &str {
        &self.0
    }
}

impl LogicalPath {
    /// Validate a path.
    pub fn new(path: &str) -> Result<Self> {
        let bad = |why: &str| Error::invalid("path", format!("`{}`: {why}", path.escape_debug()));
        if path.is_empty() || path.len() > MAX_PATH_BYTES {
            return Err(bad("must be 1 to 1024 bytes"));
        }
        if path.chars().any(|c| c.is_control() || c == '\\') {
            return Err(bad("must not hold control characters or backslashes"));
        }
        for (i, seg) in path.split('/').enumerate() {
            if seg.is_empty() {
                return Err(bad("must be relative with no empty segments"));
            }
            if seg == "." || seg == ".." {
                return Err(bad("must not hold `.` or `..` segments"));
            }
            if i == 0 && seg == RESERVED_ROOT {
                return Err(bad("`.bucketkeep` is reserved"));
            }
        }
        Ok(Self(path.to_string()))
    }

    /// The path.
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// The segments.
    pub fn segments(&self) -> impl Iterator<Item = &str> {
        self.0.split('/')
    }

    /// The last segment.
    pub fn file_name(&self) -> &str {
        self.0.rsplit('/').next().unwrap_or(&self.0)
    }

    /// The containing directory, or `None` at the top level.
    pub fn parent(&self) -> Option<Self> {
        self.0.rsplit_once('/').map(|(p, _)| Self(p.to_string()))
    }

    /// `self/name`.
    pub fn join(&self, name: &str) -> Result<Self> {
        Self::new(&format!("{}/{name}", self.0))
    }

    /// Whether this path is strictly inside directory `dir`.
    pub fn is_inside(&self, dir: &Self) -> bool {
        self.0
            .strip_prefix(dir.as_str())
            .is_some_and(|rest| rest.starts_with('/'))
    }

    /// The path lower-cased (Unicode), for finding names that collide on case-insensitive file
    /// systems.
    pub fn fold_case(&self) -> String {
        self.0.to_lowercase()
    }
}

impl fmt::Display for LogicalPath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_path_when_it_is_unsafe_or_unportable() {
        // Arrange
        let long = "a".repeat(1025);
        let bad = [
            "",
            "/a",
            "a/",
            "a//b",
            "..",
            "a/../b",
            "./a",
            "a\0b",
            "a\nb",
            "a\\b",
            &long,
            ".bucketkeep/x",
            ".bucketkeep",
        ];
        // Act / Assert
        for b in bad {
            assert!(LogicalPath::new(b).is_err(), "{b:?}");
        }
    }

    #[test]
    fn accepts_path_when_segments_are_ordinary() {
        // Arrange
        let good = [
            "a",
            "notes/a.md",
            "ü dir/日本.txt",
            ".env",
            "a/.hidden/b",
            "...x",
            &"a".repeat(1024),
        ];
        // Act / Assert
        for g in good {
            assert_eq!(LogicalPath::new(g).unwrap().as_str(), g);
        }
    }

    #[test]
    fn splits_parent_and_name_when_path_is_nested() {
        // Arrange
        let p = LogicalPath::new("a/b/c.txt").unwrap();
        // Act
        let parent = p.parent().unwrap();
        // Assert
        assert_eq!(parent.as_str(), "a/b");
        assert_eq!(p.file_name(), "c.txt");
        assert!(LogicalPath::new("top").unwrap().parent().is_none());
        assert!(p.is_inside(&LogicalPath::new("a").unwrap()));
        assert!(
            !LogicalPath::new("ab/c")
                .unwrap()
                .is_inside(&LogicalPath::new("a").unwrap())
        );
    }

    #[test]
    fn folds_case_when_comparing_for_collisions() {
        // Arrange
        let a = LogicalPath::new("Docs/Straße.TXT").unwrap();
        let b = LogicalPath::new("docs/straße.txt").unwrap();
        // Act / Assert
        assert_eq!(a.fold_case(), b.fold_case());
    }
}
