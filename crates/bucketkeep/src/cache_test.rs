use std::fs;
use std::path::{Path, PathBuf};

use super::*;
use crate::time::FixedClock;

fn dir(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("bucketkeep-cache-test-{name}"));
    let _ = fs::remove_dir_all(&d);
    fs::create_dir_all(&d).unwrap();
    d
}

/// Write `size` bytes at `dir/key` and describe it as an entry.
fn file_entry(dir: &Path, key: &str, size: u64, last_used_ms: u64) -> Entry {
    let path = dir.join(key);
    fs::write(&path, vec![b'x'; usize::try_from(size).unwrap()]).unwrap();
    Entry::new(key, path, size, last_used_ms)
}

/// An entry whose file is not on disk (for the pure plan).
fn entry(key: &str, size: u64, last_used_ms: u64) -> Entry {
    Entry::new(key, PathBuf::from(key), size, last_used_ms)
}

fn keys<'a>(entries: &[&'a Entry]) -> Vec<&'a str> {
    entries.iter().map(|e| e.key.as_str()).collect()
}

fn allow(_: &Entry) -> std::result::Result<(), String> {
    Ok(())
}

#[test]
fn orders_least_recently_used_first_when_planning_removal() {
    // Arrange
    let entries = [
        entry("new", 10, 300),
        entry("old", 10, 100),
        entry("mid", 10, 200),
    ];
    // Act
    let order = removal_order(&entries);
    // Assert
    assert_eq!(keys(&order), ["old", "mid", "new"]);
}

#[test]
fn leaves_out_pinned_entries_when_planning_removal() {
    // Arrange
    let entries = [
        entry("pinned", 10, 1).pinned(true),
        entry("a", 10, 2),
        entry("b", 10, 3),
    ];
    // Act
    let order = plan(&entries, 0);
    // Assert
    assert_eq!(keys(&order), ["a", "b"]);
}

#[test]
fn stops_the_plan_when_the_total_fits_the_budget() {
    // Arrange
    let entries = [entry("a", 40, 1), entry("b", 40, 2), entry("c", 40, 3)];
    // Act
    let order = plan(&entries, 80);
    // Assert
    assert_eq!(keys(&order), ["a"]);
}

#[test]
fn plans_nothing_when_the_total_already_fits() {
    // Arrange
    let entries = [entry("a", 40, 1), entry("b", 40, 2)];
    // Act
    let order = plan(&entries, 80);
    // Assert
    assert!(order.is_empty());
}

#[test]
fn counts_pinned_bytes_toward_the_total_when_planning() {
    // Arrange
    let entries = [
        entry("pinned", 70, 1).pinned(true),
        entry("a", 20, 2),
        entry("b", 20, 3),
    ];
    // Act
    let order = plan(&entries, 90);
    // Assert
    assert_eq!(keys(&order), ["a"]);
}

#[test]
fn trims_least_recently_used_files_when_over_budget() {
    // Arrange
    let d = dir("trim-lru");
    let entries = [
        file_entry(&d, "new", 10, 300),
        file_entry(&d, "old", 10, 100),
        file_entry(&d, "mid", 10, 200),
    ];
    let mut usage = UsageRecord::default();

    // Act
    let report = trim(&entries, 20, &mut usage, allow);

    // Assert
    assert_eq!(report.removed_keys(), ["old"]);
    assert!(!d.join("old").exists());
    assert!(d.join("mid").exists() && d.join("new").exists());
    assert_eq!((report.bytes_left, report.files_left), (20, 2));
}

#[test]
fn stops_trimming_when_the_total_fits() {
    // Arrange
    let d = dir("trim-stop");
    let entries = [
        file_entry(&d, "a", 10, 1),
        file_entry(&d, "b", 10, 2),
        file_entry(&d, "c", 10, 3),
    ];
    let mut asked = Vec::new();

    // Act
    let report = trim(&entries, 20, &mut UsageRecord::default(), |e| {
        asked.push(e.key.clone());
        Ok(())
    });

    // Assert
    assert_eq!(asked, ["a"]);
    assert_eq!(report.removed_keys(), ["a"]);
}

#[test]
fn never_removes_pinned_files_when_trimming_to_zero() {
    // Arrange
    let d = dir("trim-pinned");
    let entries = [
        file_entry(&d, "keep", 10, 1).pinned(true),
        file_entry(&d, "go", 10, 2),
    ];

    // Act
    let report = trim(&entries, 0, &mut UsageRecord::default(), allow);

    // Assert
    assert!(d.join("keep").exists());
    assert_eq!(report.removed_keys(), ["go"]);
    assert_eq!((report.bytes_left, report.files_left), (10, 1));
}

#[test]
fn keeps_a_refused_entry_with_its_reason_and_tries_the_next_when_trimming() {
    // Arrange
    let d = dir("trim-refused");
    let entries = [
        file_entry(&d, "a", 10, 1),
        file_entry(&d, "b", 10, 2),
        file_entry(&d, "c", 10, 3),
    ];
    let mut usage = UsageRecord::default();
    usage.set_last_used("a", 1);

    // Act
    let report = trim(&entries, 20, &mut usage, |e| {
        if e.key == "a" {
            Err("not in the bucket".to_string())
        } else {
            Ok(())
        }
    });

    // Assert
    assert!(d.join("a").exists());
    assert_eq!(report.removed_keys(), ["b"]);
    assert_eq!(report.kept.len(), 1);
    assert_eq!(report.kept[0].key, "a");
    assert_eq!(report.kept[0].reason, "not in the bucket");
    assert_eq!(usage.last_used("a"), Some(1), "a kept entry stays recorded");
}

#[test]
fn keeps_a_file_whose_size_changed_when_trimming() {
    // Arrange
    let d = dir("trim-resized");
    let entries = [file_entry(&d, "a", 10, 1)];
    fs::write(d.join("a"), b"grown since the entry was listed").unwrap();

    // Act
    let report = trim(&entries, 0, &mut UsageRecord::default(), allow);

    // Assert
    assert!(d.join("a").exists());
    assert!(report.removed.is_empty());
    assert_eq!(report.kept.len(), 1);
    assert!(
        report.kept[0].reason.contains("size"),
        "{}",
        report.kept[0].reason
    );
}

#[test]
fn forgets_an_already_missing_file_and_counts_it_removed_when_trimming() {
    // Arrange
    let d = dir("trim-missing");
    let entries = [file_entry(&d, "gone", 10, 1), file_entry(&d, "here", 10, 2)];
    fs::remove_file(d.join("gone")).unwrap();
    let mut usage = UsageRecord::default();
    usage.set_last_used("gone", 1);

    // Act
    let report = trim(&entries, 10, &mut usage, allow);

    // Assert
    assert_eq!(report.removed_keys(), ["gone"]);
    assert_eq!(usage.last_used("gone"), None);
    assert!(d.join("here").exists());
    assert_eq!((report.bytes_left, report.files_left), (10, 1));
}

#[test]
fn forgets_the_usage_of_a_removed_file_when_trimming() {
    // Arrange
    let d = dir("trim-forget");
    let entries = [file_entry(&d, "a", 10, 1), file_entry(&d, "b", 10, 2)];
    let mut usage = UsageRecord::default();
    usage.set_last_used("a", 1);
    usage.set_last_used("b", 2);

    // Act
    trim(&entries, 10, &mut usage, allow);

    // Assert
    assert_eq!(usage.last_used("a"), None);
    assert_eq!(usage.last_used("b"), Some(2));
}

#[test]
fn reports_each_visited_entry_to_the_progress_callback_when_trimming() {
    // Arrange
    let d = dir("trim-progress");
    let entries = [file_entry(&d, "a", 10, 1), file_entry(&d, "b", 10, 2)];
    let mut seen = Vec::new();

    // Act
    trim_with_progress(&entries, 0, &mut UsageRecord::default(), allow, |e| {
        seen.push(e.key.clone());
    });

    // Assert
    assert_eq!(seen, ["a", "b"]);
}

#[test]
fn round_trips_when_the_usage_record_is_saved_and_loaded() {
    // Arrange
    let d = dir("usage-roundtrip");
    let path = d.join("sub").join("usage.json");
    let clock = FixedClock::new(5_000);
    let mut usage = UsageRecord::default();
    usage.touch("a", &clock);
    clock.advance(10);
    usage.touch("b/c", &clock);

    // Act
    usage.save(&path, &clock).unwrap();
    let loaded = UsageRecord::load(&path);

    // Assert
    assert_eq!(loaded, usage);
    assert_eq!(loaded.last_used("a"), Some(5_000));
    assert_eq!(loaded.last_used("b/c"), Some(5_010));
}

#[test]
fn reads_as_empty_when_the_usage_record_is_damaged() {
    // Arrange
    let d = dir("usage-damaged");
    let path = d.join("usage.json");
    fs::write(&path, b"{ not json").unwrap();

    // Act
    let loaded = UsageRecord::load(&path);

    // Assert
    assert!(loaded.is_empty());
}

#[test]
fn reads_as_empty_when_the_usage_record_is_missing() {
    // Arrange
    let path = dir("usage-missing").join("usage.json");
    // Act
    let loaded = UsageRecord::load(&path);
    // Assert
    assert!(loaded.is_empty());
}

#[test]
fn reads_as_empty_when_the_usage_record_exceeds_the_size_cap() {
    // Arrange
    let d = dir("usage-cap");
    let path = d.join("usage.json");
    let clock = FixedClock::new(1);
    let mut usage = UsageRecord::default();
    usage.touch("a", &clock);
    usage.save(&path, &clock).unwrap();

    // Act
    let loaded = UsageRecord::load_capped(&path, 4);

    // Assert
    assert!(loaded.is_empty());
}

#[test]
fn skips_malformed_times_when_the_usage_record_has_other_entries() {
    // Arrange
    let d = dir("usage-partial");
    let path = d.join("usage.json");
    fs::write(&path, br#"{"version":1,"used":{"a":7,"b":"soon","c":-1}}"#).unwrap();

    // Act
    let loaded = UsageRecord::load(&path);

    // Assert
    assert_eq!(loaded.last_used("a"), Some(7));
    assert_eq!(loaded.last_used("b"), None);
    assert_eq!(loaded.last_used("c"), None);
}

#[test]
fn touch_moves_the_time_and_forget_drops_it_when_the_clock_advances() {
    // Arrange
    let clock = FixedClock::new(100);
    let mut usage = UsageRecord::default();
    usage.touch("a", &clock);
    clock.advance(50);

    // Act
    usage.touch("a", &clock);
    let after_touch = usage.last_used("a");
    usage.forget("a");

    // Assert
    assert_eq!(after_touch, Some(150));
    assert_eq!(usage.last_used("a"), None);
}

#[test]
fn lists_entries_with_recorded_times_when_building_from_usage() {
    // Arrange
    let mut usage = UsageRecord::default();
    usage.set_last_used("a", 42);
    let files = [
        ("a", PathBuf::from("a"), 5u64),
        ("b", PathBuf::from("b"), 6),
    ];

    // Act
    let entries = usage.entries(files);

    // Assert
    assert_eq!(entries[0].last_used_ms, 42);
    assert_eq!(entries[1].last_used_ms, 0, "never used reads as the oldest");
}
