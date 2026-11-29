//! Folding commits into per-path heads. Order-independent: any order of the same commits gives
//! the same state, which is what makes replicas converge.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

use super::{Commit, Kind, LogicalPath, RevId, Revision};

/// A path with more than one head whose contents differ.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Conflict {
    /// Path.
    pub path: LogicalPath,
    /// The heads, oldest first by `(hlc, client)`.
    pub heads: Vec<RevId>,
}

/// Every revision seen, and each path's heads.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct State {
    revisions: BTreeMap<RevId, Revision>,
    /// Ids some revision names as a parent (they can never be heads again).
    superseded: BTreeSet<RevId>,
    heads: BTreeMap<LogicalPath, BTreeSet<RevId>>,
    history: BTreeMap<LogicalPath, BTreeSet<RevId>>,
}

/// Last-writer order: clock, then client id.
pub(crate) fn lww_order(a: &Revision, b: &Revision) -> Ordering {
    (a.hlc, &a.client).cmp(&(b.hlc, &b.client))
}

/// Whether two revisions leave the path in the same state.
pub(crate) fn equivalent(a: &Revision, b: &Revision) -> bool {
    a.kind == b.kind
        && match a.kind {
            Kind::File => a.content_hash.is_some() && a.content_hash == b.content_hash,
            Kind::Symlink => a.target == b.target,
            Kind::Dir | Kind::Tombstone => true,
        }
}

/// The head that shows: the last writer, or with `prefer_edit` the last writer that did not
/// delete (when any did not).
pub(crate) fn winner<'a>(heads: &[&'a Revision], prefer_edit: bool) -> Option<&'a Revision> {
    let edits = heads.iter().filter(|r| r.kind != Kind::Tombstone);
    let best_edit = edits.max_by(|a, b| lww_order(a, b)).copied();
    let best = heads.iter().max_by(|a, b| lww_order(a, b)).copied();
    if prefer_edit {
        best_edit.or(best)
    } else {
        best
    }
}

impl State {
    /// Fold one commit in. Applying a revision twice changes nothing.
    pub fn apply(&mut self, commit: &Commit) {
        for r in &commit.revisions {
            self.insert(r.clone());
        }
    }

    /// Fold one revision in.
    pub fn insert(&mut self, r: Revision) {
        if self.revisions.contains_key(&r.rev) {
            return;
        }
        for p in &r.parents {
            self.superseded.insert(p.clone());
            if let Some(parent_path) = self.revisions.get(p).map(|pr| pr.path.clone())
                && let Some(set) = self.heads.get_mut(&parent_path)
            {
                set.remove(p);
                if set.is_empty() {
                    self.heads.remove(&parent_path);
                }
            }
        }
        if !self.superseded.contains(&r.rev) {
            self.heads
                .entry(r.path.clone())
                .or_default()
                .insert(r.rev.clone());
        }
        self.history
            .entry(r.path.clone())
            .or_default()
            .insert(r.rev.clone());
        self.revisions.insert(r.rev.clone(), r);
    }

    /// A revision by id.
    pub fn get(&self, rev: &RevId) -> Option<&Revision> {
        self.revisions.get(rev)
    }

    /// Number of revisions held.
    pub fn len(&self) -> usize {
        self.revisions.len()
    }

    /// Whether no revision is held.
    pub fn is_empty(&self) -> bool {
        self.revisions.is_empty()
    }

    /// Every revision, by id.
    pub fn revisions(&self) -> impl Iterator<Item = &Revision> {
        self.revisions.values()
    }

    /// `path` and every path inside it that has heads, by path.
    pub fn paths_within<'a>(
        &'a self,
        path: &'a LogicalPath,
    ) -> impl Iterator<Item = &'a LogicalPath> + 'a {
        use std::ops::Bound::{Included, Unbounded};
        let dir = format!("{path}/");
        let exact = self.heads.get_key_value(path).map(|(p, _)| p);
        // Everything inside `path` starts with `path/`, and those names sort together.
        let inside = self
            .heads
            .range::<str, _>((Included(dir.as_str()), Unbounded))
            .map(|(p, _)| p)
            .take_while(move |p| p.as_str().starts_with(&dir));
        exact.into_iter().chain(inside)
    }

    /// A path's heads, oldest first.
    pub fn heads(&self, path: &LogicalPath) -> Vec<&Revision> {
        let mut out: Vec<&Revision> = self
            .heads
            .get(path)
            .into_iter()
            .flatten()
            .filter_map(|id| self.revisions.get(id))
            .collect();
        out.sort_by(|a, b| lww_order(a, b));
        out
    }

    /// The head that shows for `path` (last writer, edits beating deletes).
    pub fn current(&self, path: &LogicalPath) -> Option<&Revision> {
        winner(&self.heads(path), true)
    }

    /// Like [`State::current`], choosing whether edits beat deletes.
    pub fn current_with(&self, path: &LogicalPath, prefer_edit: bool) -> Option<&Revision> {
        winner(&self.heads(path), prefer_edit)
    }

    /// Paths with heads.
    pub fn paths(&self) -> impl Iterator<Item = &LogicalPath> {
        self.heads.keys()
    }

    /// The showing head of every path that exists (not deleted), by path.
    pub fn live_entries(&self) -> Vec<&Revision> {
        self.heads
            .keys()
            .filter_map(|p| self.current(p))
            .filter(|r| r.kind != Kind::Tombstone)
            .collect()
    }

    /// Paths whose heads disagree.
    pub fn conflicts(&self) -> Vec<Conflict> {
        self.heads
            .keys()
            .filter_map(|path| {
                let heads = self.heads(path);
                let first = heads.first()?;
                if heads.iter().all(|h| equivalent(first, h)) {
                    return None;
                }
                Some(Conflict {
                    path: path.clone(),
                    heads: heads.iter().map(|h| h.rev.clone()).collect(),
                })
            })
            .collect()
    }

    /// The newest revision both of `heads` descend from, if the history holds one: the base of a
    /// three-way merge. Among several candidates that are not ancestors of each other, the last
    /// writer (by clock, then client) is picked, so every replica names the same base.
    pub fn common_ancestor(&self, heads: &[RevId]) -> Option<&Revision> {
        let mut shared: Option<BTreeSet<&RevId>> = None;
        for head in heads {
            let ancestors = self.ancestors_of(std::iter::once(head));
            shared = Some(match shared {
                None => ancestors,
                Some(s) => s.intersection(&ancestors).copied().collect(),
            });
        }
        let shared = shared?;
        // A candidate that another candidate descends from is not the nearest one.
        let covered = self.ancestors_of(shared.iter().copied());
        shared
            .into_iter()
            .filter(|id| !covered.contains(id))
            .filter_map(|id| self.revisions.get(id))
            .max_by(|a, b| lww_order(a, b))
    }

    /// Every revision strictly above `starts` in the history, by id.
    fn ancestors_of<'a>(&'a self, starts: impl Iterator<Item = &'a RevId>) -> BTreeSet<&'a RevId> {
        let mut seen: BTreeSet<&RevId> = BTreeSet::new();
        let mut stack: Vec<&RevId> = starts
            .filter_map(|id| self.revisions.get(id))
            .flat_map(|r| r.parents.iter())
            .collect();
        while let Some(id) = stack.pop() {
            if !self.revisions.contains_key(id) || !seen.insert(id) {
                continue;
            }
            if let Some(r) = self.revisions.get(id) {
                stack.extend(r.parents.iter());
            }
        }
        seen
    }

    /// Every revision of `path`, newest first.
    pub fn history(&self, path: &LogicalPath) -> Vec<&Revision> {
        let mut out: Vec<&Revision> = self
            .history
            .get(path)
            .into_iter()
            .flatten()
            .filter_map(|id| self.revisions.get(id))
            .collect();
        out.sort_by(|a, b| lww_order(b, a));
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sync::testkit::{commit, file, tomb};

    #[test]
    fn keeps_one_head_when_history_is_linear() {
        // Arrange
        let a = file("c1", 1, "p", b"1", &[]);
        let b = file("c1", 2, "p", b"2", &[&a]);
        let mut s = State::default();
        // Act
        s.apply(&commit("c1", 1, vec![a.clone()]));
        s.apply(&commit("c1", 2, vec![b.clone()]));
        // Assert
        let heads: Vec<&RevId> = s.heads(&b.path).iter().map(|r| &r.rev).collect();
        assert_eq!(heads, [&b.rev]);
        assert!(s.conflicts().is_empty());
        assert_eq!(s.current(&b.path).map(|r| &r.rev), Some(&b.rev));
    }

    #[test]
    fn reports_conflict_when_history_forks() {
        // Arrange
        let a = file("c1", 1, "p", b"1", &[]);
        let b = file("c1", 2, "p", b"2", &[&a]);
        let c = file("c2", 3, "p", b"3", &[&a]);
        let mut s = State::default();
        // Act
        for (n, r) in [&a, &b, &c].into_iter().enumerate() {
            s.apply(&commit(r.client.as_str(), n as u64 + 1, vec![r.clone()]));
        }
        // Assert
        let conflicts = s.conflicts();
        assert_eq!(conflicts.len(), 1);
        assert_eq!(conflicts[0].path, a.path);
        assert_eq!(conflicts[0].heads, [b.rev.clone(), c.rev.clone()]);
    }

    #[test]
    fn closes_conflict_when_merge_names_both_heads() {
        // Arrange
        let a = file("c1", 1, "p", b"1", &[]);
        let b = file("c1", 2, "p", b"2", &[&a]);
        let c = file("c2", 3, "p", b"3", &[&a]);
        let m = file("c1", 4, "p", b"m", &[&b, &c]);
        let mut s = State::default();
        // Act
        s.apply(&commit("c1", 1, vec![a, b]));
        s.apply(&commit("c2", 1, vec![c]));
        s.apply(&commit("c1", 2, vec![m.clone()]));
        // Assert
        assert!(s.conflicts().is_empty());
        assert_eq!(s.current(&m.path).map(|r| &r.rev), Some(&m.rev));
    }

    #[test]
    fn reaches_same_heads_when_commits_arrive_in_any_order() {
        // Arrange
        let a = file("c1", 1, "p", b"1", &[]);
        let b = file("c2", 2, "p", b"2", &[&a]);
        let c = file("c3", 3, "p", b"3", &[&a]);
        let d = file("c1", 4, "p", b"4", &[&b]);
        let commits = [
            commit("c1", 1, vec![a]),
            commit("c2", 1, vec![b]),
            commit("c3", 1, vec![c]),
            commit("c1", 2, vec![d]),
        ];
        let orders = [[0, 1, 2, 3], [3, 2, 1, 0], [1, 3, 0, 2], [2, 0, 3, 1]];
        // Act
        let results: Vec<Vec<Conflict>> = orders
            .iter()
            .map(|o| {
                let mut s = State::default();
                for &i in o {
                    s.apply(&commits[i]);
                }
                s.conflicts()
            })
            .collect();
        // Assert
        assert!(results.windows(2).all(|w| w[0] == w[1]));
        assert_eq!(results[0][0].heads.len(), 2);
    }

    #[test]
    fn ignores_fork_when_heads_hold_identical_content() {
        // Arrange
        let a = file("c1", 1, "p", b"1", &[]);
        let b = file("c1", 2, "p", b"same", &[&a]);
        let c = file("c2", 3, "p", b"same", &[&a]);
        let mut s = State::default();
        // Act
        s.apply(&commit("c1", 1, vec![a, b]));
        s.apply(&commit("c2", 1, vec![c]));
        // Assert
        assert!(s.conflicts().is_empty());
    }

    #[test]
    fn applies_once_when_the_same_commit_is_applied_twice() {
        // Arrange
        let a = file("c1", 1, "p", b"1", &[]);
        let c = commit("c1", 1, vec![a.clone()]);
        let mut s = State::default();
        // Act
        s.apply(&c);
        s.apply(&c);
        // Assert
        assert_eq!(s.history(&a.path).len(), 1);
    }

    #[test]
    fn hides_path_when_head_is_a_tombstone() {
        // Arrange
        let a = file("c1", 1, "dir/p", b"1", &[]);
        let t = tomb("c1", 2, "dir/p", &[&a]);
        let mut s = State::default();
        // Act
        s.apply(&commit("c1", 1, vec![a.clone(), t]));
        // Assert
        assert!(s.live_entries().is_empty());
        assert_eq!(s.history(&a.path).len(), 2);
    }

    #[test]
    fn lists_newest_first_when_history_is_read() {
        // Arrange
        let a = file("c1", 1, "p", b"1", &[]);
        let b = file("c1", 2, "p", b"2", &[&a]);
        let mut s = State::default();
        // Act
        s.apply(&commit("c1", 1, vec![a.clone(), b.clone()]));
        // Assert
        let revs: Vec<&RevId> = s.history(&a.path).iter().map(|r| &r.rev).collect();
        assert_eq!(revs, [&b.rev, &a.rev]);
    }

    #[test]
    fn finds_nearest_shared_revision_when_history_forks() {
        // Arrange
        let a = file("c1", 1, "p", b"1", &[]);
        let b = file("c1", 2, "p", b"2", &[&a]);
        let c = file("c1", 3, "p", b"3", &[&b]);
        let d = file("c2", 4, "p", b"4", &[&b]);
        let mut s = State::default();
        for (n, r) in [&a, &b, &c, &d].into_iter().enumerate() {
            s.apply(&commit(r.client.as_str(), n as u64 + 1, vec![r.clone()]));
        }
        // Act
        let base = s.common_ancestor(&[c.rev.clone(), d.rev.clone()]);
        // Assert
        assert_eq!(base.map(|r| &r.rev), Some(&b.rev));
    }

    #[test]
    fn finds_nothing_when_heads_share_no_history() {
        // Arrange
        let a = file("c1", 1, "p", b"1", &[]);
        let b = file("c2", 2, "p", b"2", &[]);
        let mut s = State::default();
        s.apply(&commit("c1", 1, vec![a.clone()]));
        s.apply(&commit("c2", 1, vec![b.clone()]));
        // Act
        let base = s.common_ancestor(&[a.rev, b.rev]);
        // Assert
        assert!(base.is_none());
    }

    #[test]
    fn finds_shared_revision_when_three_heads_fork_from_it() {
        // Arrange
        let a = file("c1", 1, "p", b"1", &[]);
        let x = file("c1", 2, "p", b"x", &[&a]);
        let y = file("c2", 3, "p", b"y", &[&a]);
        let z = file("c3", 4, "p", b"z", &[&a]);
        let mut s = State::default();
        for (n, r) in [&a, &x, &y, &z].into_iter().enumerate() {
            s.apply(&commit(r.client.as_str(), n as u64 + 1, vec![r.clone()]));
        }
        // Act
        let base = s.common_ancestor(&[x.rev, y.rev, z.rev]);
        // Assert
        assert_eq!(base.map(|r| &r.rev), Some(&a.rev));
    }
}
