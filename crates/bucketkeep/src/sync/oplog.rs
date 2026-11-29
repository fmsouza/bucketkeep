//! The optional operation log: what the engine did on a connection, as JSON lines.

use std::sync::{Arc, Mutex, PoisonError};

use crate::json::Value;
use crate::s3::OpEvent;

#[derive(Debug, Default)]
struct Inner {
    lines: Vec<String>,
    skip_prefix: String,
}

/// A buffer of operation records, shared with the S3 client's observer.
#[derive(Debug, Clone, Default)]
pub struct OpLog(Arc<Mutex<Inner>>);

impl OpLog {
    /// An empty log.
    pub fn new() -> Self {
        Self::default()
    }

    fn with<R>(&self, f: impl FnOnce(&mut Inner) -> R) -> R {
        f(&mut self.0.lock().unwrap_or_else(PoisonError::into_inner))
    }

    /// Ignore S3 calls on keys under `prefix` (the log's own writes).
    pub fn set_skip_prefix(&self, prefix: &str) {
        self.with(|i| i.skip_prefix = prefix.to_string());
    }

    /// Record one S3 attempt: operation, key, status, sizes, timing. Never headers or bodies.
    pub fn record_s3(&self, e: &OpEvent) {
        self.with(|i| {
            if !i.skip_prefix.is_empty() && e.key.starts_with(&i.skip_prefix) {
                return;
            }
            let line = Value::object([
                ("t", Value::from(e.started_ms)),
                ("kind", Value::from("s3")),
                ("op", Value::from(e.op)),
                ("key", Value::from(e.key.as_str())),
                ("attempt", Value::from(e.attempt)),
                (
                    "status",
                    e.status.map_or(Value::Null, |s| Value::from(u32::from(s))),
                ),
                ("bytes_out", Value::from(e.bytes_out)),
                ("bytes_in", Value::from(e.bytes_in)),
                ("ms", Value::from(e.duration_ms)),
                ("error", e.error.as_deref().map_or(Value::Null, Value::from)),
            ]);
            i.lines.push(line.to_json());
        });
    }

    /// Record one engine operation on a path.
    pub fn record_engine(&self, t_ms: u64, op: &str, path: &str) {
        let line = Value::object([
            ("t", Value::from(t_ms)),
            ("kind", Value::from("engine")),
            ("op", Value::from(op)),
            ("path", Value::from(path)),
        ]);
        self.with(|i| i.lines.push(line.to_json()));
    }

    /// Everything recorded since the last drain, as JSON lines, or `None` if nothing was.
    pub fn drain_segment(&self) -> Option<String> {
        self.with(|i| {
            if i.lines.is_empty() {
                return None;
            }
            let mut out = i.lines.join("\n");
            out.push('\n');
            i.lines.clear();
            Some(out)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::s3::OpEvent;

    #[test]
    fn writes_one_json_line_when_events_are_drained() {
        // Arrange
        let log = OpLog::new();
        log.record_s3(&OpEvent {
            op: "PutObject",
            key: "k".into(),
            attempt: 1,
            started_ms: 5,
            duration_ms: 2,
            status: Some(200),
            bytes_out: 3,
            bytes_in: 0,
            error: None,
        });
        log.record_engine(6, "put", "notes/a.md");
        // Act
        let segment = log.drain_segment().unwrap();
        // Assert
        let lines: Vec<&str> = segment.lines().collect();
        assert_eq!(lines.len(), 2);
        assert!(lines[0].contains(r#""op":"PutObject""#));
        assert!(lines[1].contains(r#""op":"put""#));
        for l in lines {
            crate::json::parse(l).unwrap();
        }
        assert!(log.drain_segment().is_none());
    }

    #[test]
    fn skips_own_writes_when_events_target_the_log_folder() {
        // Arrange
        let log = OpLog::new();
        log.set_skip_prefix(".bucketkeep/logs/");
        // Act
        log.record_s3(&OpEvent {
            op: "PutObject",
            key: ".bucketkeep/logs/a/s/1.jsonl".into(),
            attempt: 1,
            started_ms: 5,
            duration_ms: 2,
            status: Some(200),
            bytes_out: 3,
            bytes_in: 0,
            error: None,
        });
        // Assert
        assert!(log.drain_segment().is_none());
    }
}
