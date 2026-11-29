use super::*;
use crate::fs::windows_safe_segment;

#[test]
fn escapes_the_characters_windows_forbids_when_a_segment_holds_them() {
    // Arrange
    let cases = [
        ("d<e>", "d%3Ce%3E"),
        ("a:b", "a%3Ab"),
        ("say \"hi\"", "say %22hi%22"),
        ("x|y?z*", "x%7Cy%3Fz%2A"),
        ("tab\there", "tab%09here"),
    ];
    // Act / Assert
    for (key, name) in cases {
        let got = escape_segment(key);
        assert_eq!(got, name, "{key:?}");
    }
}

#[test]
fn leaves_the_name_alone_when_the_segment_is_storable() {
    // Arrange
    let keys = [
        "plain",
        "b & c",
        "a%20b",
        "100%",
        "%41",
        "%3c",
        "na\u{ef}ve",
        "a.b",
        " lead",
        "a.b.c",
        "console",
        "com10",
        "a%2",
    ];
    // Act / Assert
    for key in keys {
        let got = escape_segment(key);
        assert_eq!(got, key);
    }
}

#[test]
fn escapes_a_percent_only_when_it_would_read_as_an_escape() {
    // Arrange
    let cases = [("%3C", "%253C"), ("%25", "%2525"), ("a%7Cb", "a%257Cb")];
    // Act / Assert
    for (key, name) in cases {
        let got = escape_segment(key);
        assert_eq!(got, name, "{key:?}");
    }
}

#[test]
fn escapes_the_last_dot_or_space_when_windows_would_strip_it() {
    // Arrange
    let cases = [
        ("a.", "a%2E"),
        ("a ", "a%20"),
        ("a.. ", "a..%20"),
        ("a%20", "a%2520"),
        ("a%2E", "a%252E"),
        ("a%20b", "a%20b"),
    ];
    // Act / Assert
    for (key, name) in cases {
        let got = escape_segment(key);
        assert_eq!(got, name, "{key:?}");
    }
}

#[test]
fn escapes_the_first_letter_when_the_segment_is_a_device_name() {
    // Arrange
    let cases = [
        ("con", "%63on"),
        ("NUL.txt", "%4EUL.txt"),
        ("com1", "%63om1"),
        ("LPT9.log", "%4CPT9.log"),
        ("aux ", "%61ux%20"),
    ];
    // Act / Assert
    for (key, name) in cases {
        let got = escape_segment(key);
        assert_eq!(got, name, "{key:?}");
    }
}

#[test]
fn keeps_a_literal_device_escape_distinct_when_the_key_spells_one() {
    // Arrange: `%63on` as a key must not read back as `con`.
    let key = "%63on";
    // Act
    let name = escape_segment(key);
    // Assert
    assert_ne!(name, escape_segment("con"));
    assert_eq!(unescape_segment(&name), key);
}

/// Every string up to `len` characters over `alphabet`.
fn strings_over(alphabet: &[char], len: usize) -> Vec<String> {
    let mut all = vec![String::new()];
    let mut layer = vec![String::new()];
    for _ in 0..len {
        let mut next = Vec::new();
        for s in &layer {
            for c in alphabet {
                next.push(format!("{s}{c}"));
            }
        }
        all.extend(next.iter().cloned());
        layer = next;
    }
    all
}

const HOSTILE: [char; 15] = [
    '%', '2', '5', '3', 'C', 'c', 'o', 'n', '.', ' ', '<', '6', 'E', 'A', 'x',
];

#[test]
fn reads_every_name_back_as_its_key_when_segments_are_hostile() {
    // Arrange
    let keys = strings_over(&HOSTILE, 5);
    // Act / Assert
    for key in keys {
        let name = escape_segment(&key);
        assert_eq!(unescape_segment(&name), key, "{key:?} became {name:?}");
    }
}

#[test]
fn writes_only_names_windows_can_store_when_segments_are_hostile() {
    // Arrange
    let keys = strings_over(&HOSTILE, 5);
    // Act / Assert
    for key in keys.iter().filter(|k| !k.is_empty()) {
        let name = escape_segment(key);
        assert!(windows_safe_segment(&name), "{key:?} became {name:?}");
    }
}

#[test]
fn treats_a_name_as_foreign_when_escaping_its_reading_gives_another_name() {
    // Arrange: files other tools made, not names this module writes.
    let foreign = ["%25", "d<e>", "con", "a."];
    let native = ["%2525", "%3C", "d%3Ce", "%63on", "a%2E", "plain"];
    // Act / Assert
    for name in foreign {
        assert_ne!(escape_segment(&unescape_segment(name)), name, "{name:?}");
    }
    for name in native {
        assert_eq!(escape_segment(&unescape_segment(name)), name, "{name:?}");
    }
}
