//! An ordered, case-insensitive header map.

/// Ordered HTTP headers; names compare ASCII-case-insensitively.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Headers(Vec<(String, String)>);

impl Headers {
    /// No headers.
    pub fn new() -> Self {
        Self(Vec::new())
    }

    /// First value for `name`.
    pub fn get(&self, name: &str) -> Option<&str> {
        self.0
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }

    /// Every value for `name`, in order.
    pub fn get_all<'a>(&'a self, name: &'a str) -> impl Iterator<Item = &'a str> + 'a {
        self.0
            .iter()
            .filter(move |(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }

    /// Replace every value for `name` with `value`.
    pub fn set(&mut self, name: impl Into<String>, value: impl Into<String>) {
        let name = name.into();
        self.remove(&name);
        self.0.push((name, value.into()));
    }

    /// Add a value, keeping existing ones.
    pub fn append(&mut self, name: impl Into<String>, value: impl Into<String>) {
        self.0.push((name.into(), value.into()));
    }

    /// Drop every value for `name`.
    pub fn remove(&mut self, name: &str) {
        self.0.retain(|(k, _)| !k.eq_ignore_ascii_case(name));
    }

    /// Whether `name` is present.
    pub fn contains(&self, name: &str) -> bool {
        self.get(name).is_some()
    }

    /// Number of header lines.
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Whether there are none.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// `(name, value)` pairs in order.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &str)> {
        self.0.iter().map(|(k, v)| (k.as_str(), v.as_str()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn finds_header_when_case_differs() {
        // Arrange
        let mut h = Headers::new();
        h.set("Content-Type", "text/plain");
        // Act
        let v = h.get("content-type");
        // Assert
        assert_eq!(v, Some("text/plain"));
    }

    #[test]
    fn replaces_value_when_set_twice() {
        // Arrange
        let mut h = Headers::new();
        h.set("ETag", "a");
        // Act
        h.set("etag", "b");
        // Assert
        assert_eq!(h.get("ETAG"), Some("b"));
        assert_eq!(h.len(), 1);
    }

    #[test]
    fn keeps_every_value_when_appended() {
        // Arrange
        let mut h = Headers::new();
        h.append("x-amz-meta-a", "1");
        h.append("X-Amz-Meta-A", "2");
        // Act
        let all: Vec<&str> = h.get_all("x-amz-meta-a").collect();
        // Assert
        assert_eq!(all, ["1", "2"]);
    }

    #[test]
    fn drops_header_when_removed() {
        // Arrange
        let mut h = Headers::new();
        h.set("Range", "bytes=0-1");
        // Act
        h.remove("range");
        // Assert
        assert!(h.get("Range").is_none());
    }
}
