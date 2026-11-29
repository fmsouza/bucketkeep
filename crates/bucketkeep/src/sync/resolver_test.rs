use super::*;
use crate::sync::testkit::{file, tomb};

fn path(p: &str) -> LogicalPath {
    LogicalPath::new(p).unwrap()
}

/// Run `resolver` on a conflict between `heads` at `p`.
fn decide(resolver: &mut dyn ConflictResolver, p: &str, heads: &[Revision]) -> Decision {
    let path = path(p);
    let mut read = |_: &RevId| Ok(Vec::new());
    let ctx = ConflictContext::new(&path, heads, None, &mut read).unwrap();
    resolver.resolve(&ctx).unwrap()
}

#[test]
fn matches_one_segment_when_glob_has_a_star() {
    // Arrange
    let pattern = "photos/*/deleted";
    // Act
    let hit = glob_matches(pattern, "photos/a1/deleted");
    let too_deep = glob_matches(pattern, "photos/a1/b/deleted");
    let too_shallow = glob_matches(pattern, "photos/deleted");
    // Assert
    assert!(hit);
    assert!(!too_deep);
    assert!(!too_shallow);
}

#[test]
fn matches_inside_a_segment_when_star_has_neighbours() {
    // Arrange
    let pattern = "notes/*.json";
    // Act
    let hit = glob_matches(pattern, "notes/a.json");
    let bare = glob_matches(pattern, "notes/.json");
    let miss = glob_matches(pattern, "notes/a.txt");
    let nested = glob_matches(pattern, "notes/x/a.json");
    // Assert
    assert!(hit);
    assert!(bare);
    assert!(!miss);
    assert!(!nested);
}

#[test]
fn matches_any_depth_when_glob_has_a_double_star() {
    // Arrange
    let pattern = "photos/**/develop.json";
    // Act
    let direct = glob_matches(pattern, "photos/develop.json");
    let deep = glob_matches(pattern, "photos/a/b/develop.json");
    let other = glob_matches(pattern, "photos/a/b/other.json");
    // Assert
    assert!(direct);
    assert!(deep);
    assert!(!other);
}

#[test]
fn matches_one_character_when_glob_has_a_question_mark() {
    // Arrange
    let pattern = "a?c";
    // Act
    let hit = glob_matches(pattern, "abc");
    let miss = glob_matches(pattern, "ac");
    let slash = glob_matches(pattern, "a/c");
    // Assert
    assert!(hit);
    assert!(!miss);
    assert!(!slash);
}

#[test]
fn matches_whole_folders_when_prefix_is_used() {
    // Arrange
    let m = Matcher::Prefix("photos".into());
    // Act
    let inside = m.matches(&path("photos/a/b"));
    let same = m.matches(&path("photos"));
    let sibling = m.matches(&path("photosets/a"));
    // Assert
    assert!(inside);
    assert!(same);
    assert!(!sibling);
}

#[test]
fn keeps_newest_head_when_resolver_is_lww() {
    // Arrange
    let old = file("c1", 2, "p", b"old", &[]);
    let new = tomb("c2", 9, "p", &[]);
    // Act
    let d = decide(&mut lww(), "p", &[old, new.clone()]);
    // Assert
    assert_eq!(d, Decision::Keep(new.rev));
}

#[test]
fn keeps_newest_edit_when_resolver_prefers_edit() {
    // Arrange
    let edit = file("c1", 2, "p", b"edit", &[]);
    let del = tomb("c2", 9, "p", &[]);
    // Act
    let d = decide(&mut prefer_edit(), "p", &[edit.clone(), del]);
    // Assert
    assert_eq!(d, Decision::Keep(edit.rev));
}

#[test]
fn deletes_when_resolver_prefers_delete_and_a_head_deletes() {
    // Arrange
    let edit = file("c1", 9, "p", b"edit", &[]);
    let del = tomb("c2", 2, "p", &[]);
    // Act
    let d = decide(&mut prefer_delete(), "p", &[edit, del]);
    // Assert
    assert_eq!(d, Decision::Delete);
}

#[test]
fn keeps_newest_when_resolver_prefers_delete_and_nothing_deletes() {
    // Arrange
    let a = file("c1", 2, "p", b"a", &[]);
    let b = file("c2", 9, "p", b"b", &[]);
    // Act
    let d = decide(&mut prefer_delete(), "p", &[a, b.clone()]);
    // Assert
    assert_eq!(d, Decision::Keep(b.rev));
}

#[test]
fn asks_for_both_when_resolver_keeps_both() {
    // Arrange
    let a = file("c1", 2, "p", b"a", &[]);
    let b = file("c2", 9, "p", b"b", &[]);
    // Act
    let d = decide(&mut keep_both(), "p", &[a, b]);
    // Assert
    assert_eq!(d, Decision::KeepBoth);
}

#[test]
fn defers_when_resolver_is_manual() {
    // Arrange
    let a = file("c1", 2, "p", b"a", &[]);
    let b = file("c2", 9, "p", b"b", &[]);
    // Act
    let d = decide(&mut manual(), "p", &[a, b]);
    // Assert
    assert_eq!(d, Decision::Defer);
}

#[test]
fn routes_to_first_matching_rule_when_several_match() {
    // Arrange
    let a = file("c1", 2, "photos/x/deleted", b"a", &[]);
    let b = tomb("c2", 1, "photos/x/deleted", &[]);
    let mut routes = Resolvers::new()
        .on("photos/*/deleted", prefer_delete())
        .on_prefix("photos", manual())
        .fallback(keep_both());
    // Act
    let d = decide(&mut routes, "photos/x/deleted", &[a, b]);
    // Assert
    assert_eq!(d, Decision::Delete);
}

#[test]
fn routes_to_prefix_rule_when_no_glob_matches() {
    // Arrange
    let a = file("c1", 2, "photos/x/develop.json", b"a", &[]);
    let b = file("c2", 3, "photos/x/develop.json", b"b", &[]);
    let mut routes = Resolvers::new()
        .on("photos/*/deleted", prefer_delete())
        .on_prefix("photos", manual());
    // Act
    let d = decide(&mut routes, "photos/x/develop.json", &[a, b]);
    // Assert
    assert_eq!(d, Decision::Defer);
}

#[test]
fn routes_to_fallback_when_nothing_matches() {
    // Arrange
    let a = file("c1", 2, "other", b"a", &[]);
    let b = file("c2", 3, "other", b"b", &[]);
    let mut routes = Resolvers::new()
        .on_prefix("photos", manual())
        .fallback(keep_both());
    // Act
    let d = decide(&mut routes, "other", &[a, b]);
    // Assert
    assert_eq!(d, Decision::KeepBoth);
}

#[test]
fn keeps_newest_when_router_has_no_fallback() {
    // Arrange
    let a = file("c1", 2, "other", b"a", &[]);
    let b = file("c2", 3, "other", b"b", &[]);
    let mut routes = Resolvers::new().on_prefix("photos", manual());
    // Act
    let d = decide(&mut routes, "other", &[a, b.clone()]);
    // Assert
    assert_eq!(d, Decision::Keep(b.rev));
}

#[test]
fn runs_closure_when_it_is_used_as_a_resolver() {
    // Arrange
    let a = file("c1", 2, "p", b"a", &[]);
    let b = file("c2", 3, "p", b"b", &[]);
    let mut r = |_: &ConflictContext<'_>| Ok(Decision::Defer);
    // Act
    let d = decide(&mut r, "p", &[a, b]);
    // Assert
    assert_eq!(d, Decision::Defer);
}

#[test]
fn picks_latest_clock_then_client_when_breaking_a_tie() {
    // Arrange
    let a = file("aaa", 5, "p", b"1", &[]);
    let b = file("zzz", 5, "p", b"2", &[]);
    let heads = [b.clone(), a];
    let p = path("p");
    let mut read = |_: &RevId| Ok(Vec::new());
    // Act
    let ctx = ConflictContext::new(&p, &heads, None, &mut read).unwrap();
    // Assert
    assert_eq!(ctx.deterministic_tiebreak().rev, b.rev);
}

#[test]
fn refuses_context_when_there_are_no_heads() {
    // Arrange
    let p = path("p");
    let mut read = |_: &RevId| Ok(Vec::new());
    // Act
    let ctx = ConflictContext::new(&p, &[], None, &mut read);
    // Assert
    assert!(ctx.is_err());
}

#[test]
fn reads_content_through_the_reader_when_asked() {
    // Arrange
    let a = file("c1", 2, "p", b"a", &[]);
    let p = path("p");
    let heads = [a.clone()];
    let mut read = |id: &RevId| Ok(id.to_string().into_bytes());
    let ctx = ConflictContext::new(&p, &heads, None, &mut read).unwrap();
    // Act
    let bytes = ctx.content(&a.rev).unwrap();
    // Assert
    assert_eq!(bytes, a.rev.to_string().into_bytes());
}

#[test]
fn refuses_extra_write_when_path_is_reserved() {
    // Arrange
    let reserved = format!("{}/x", crate::sync::RESERVED_ROOT);
    // Act
    let w = ExtraWrite::new(&reserved, b"x".to_vec());
    // Assert
    assert!(w.is_err());
}
