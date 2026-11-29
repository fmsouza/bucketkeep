//! Pluggable conflict resolution: the app decides what a concurrent edit becomes.
//!
//! Install a [`ConflictResolver`] in [`ReplicaOptions::resolver`] and a pull asks it about every
//! path whose heads disagree. [`Resolvers`] routes paths to different resolvers by glob or
//! folder, and [`lww`], [`keep_both`], [`prefer_delete`], [`prefer_edit`] and [`manual`] are the
//! built-in policies as resolvers, to use alone or as building blocks.
//!
//! # Convergence
//!
//! Every replica that pulls the same revisions asks its resolver the same question, so a
//! resolver must be **deterministic** in the heads, their content and `base`: no wall clock, no
//! randomness, no state that differs between replicas. Then every replica reaches the same
//! decision. The engine turns a decision into at most one settlement commit:
//!
//! * [`Decision::Keep`] and [`Decision::Delete`] write nothing when the outcome is what every
//!   replica already computes from the heads (the last writer, with
//!   [`ReplicaOptions::prefer_edit`] deciding between an edit and a delete); otherwise they
//!   write one revision whose parents are all the heads.
//! * [`Decision::Write`] writes one revision whose parents are all the heads. Replicas that
//!   settle the same heads at the same time each write one; when the content agrees the path
//!   shows one state, and when it does not (a non-deterministic resolver) the two settlements
//!   are a conflict again and the resolver sees them as heads.
//! * [`ExtraWrite`]s go in the same commit. One whose path already shows the same content is
//!   skipped, so replicas that settle the same way do not pile up copies.
//!
//! `base` is the nearest common ancestor *this replica's history holds*: one that loaded a
//! snapshot or compacted old history may see none where another sees one, so a merge should cope
//! with `base` being `None`.
//!
//! Globs match whole folder levels of the logical path, with no leading or trailing `/` and no
//! way to escape `*` or `?`.
//!
//! [`ReplicaOptions::resolver`]: super::ReplicaOptions::resolver
//! [`ReplicaOptions::prefer_edit`]: super::ReplicaOptions::prefer_edit

use std::cell::RefCell;

use crate::{Error, Result};

use super::fold::lww_order;
use super::{LogicalPath, RevId, Revision};

/// What to do about one conflict.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Decision {
    /// One head wins and the path keeps its content.
    Keep(RevId),
    /// This content becomes the new revision of the path (a merge).
    Write(Vec<u8>),
    /// A delete wins: the path ends deleted.
    Delete,
    /// The last writer keeps the path and every other edit becomes a conflict copy beside it
    /// ([`Policy::KeepBoth`](super::Policy::KeepBoth)).
    KeepBoth,
    /// Leave the conflict open: it stays in [`Replica::conflicts`](super::Replica::conflicts)
    /// until the app settles it with [`Replica::resolve`](super::Replica::resolve), and the
    /// resolver is asked again on the next pull.
    Defer,
    /// The first decision, plus these writes made in the same commit (for instance the loser
    /// kept under `versions/…`).
    With(Box<Decision>, Vec<ExtraWrite>),
}

impl Decision {
    /// This decision plus `writes` made in the same commit.
    #[must_use]
    pub fn with(self, writes: Vec<ExtraWrite>) -> Self {
        Self::With(Box::new(self), writes)
    }

    /// The decision proper and every extra write, flattening nested [`Decision::With`].
    pub(crate) fn split(self) -> (Self, Vec<ExtraWrite>) {
        match self {
            Self::With(inner, mut extra) => {
                let (core, mut inner_extra) = inner.split();
                inner_extra.append(&mut extra);
                (core, inner_extra)
            }
            other => (other, Vec::new()),
        }
    }
}

/// A file written in the same commit as a decision.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExtraWrite {
    /// Where to write. Never the conflicted path itself.
    pub path: LogicalPath,
    /// The content.
    pub data: Vec<u8>,
}

impl ExtraWrite {
    /// A write of `data` at `path`; fails when `path` is not a valid logical path.
    pub fn new(path: &str, data: impl Into<Vec<u8>>) -> Result<Self> {
        Ok(Self {
            path: LogicalPath::new(path)?,
            data: data.into(),
        })
    }
}

/// One decision the pull made, for the app to update its own model.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Settled {
    /// The conflicted path.
    pub path: LogicalPath,
    /// What the resolver decided, as it returned it.
    pub decision: Decision,
    /// The revision the path shows after the decision: the head that was kept, the revision
    /// that holds the merged content, or the delete. Replicas that decided alike may name
    /// different (equal-content) revisions when each wrote its own.
    pub winner: RevId,
    /// The other heads that were in conflict.
    pub losers: Vec<RevId>,
}

/// Reads a revision's content for a resolver.
type Reader<'a> = &'a mut dyn FnMut(&RevId) -> Result<Vec<u8>>;

/// Everything a resolver may look at to decide one conflict.
pub struct ConflictContext<'a> {
    /// The conflicted path.
    pub path: &'a LogicalPath,
    /// Every head, oldest first by clock, then client id. Each carries its kind (file,
    /// directory, symlink or tombstone), clock, client, size, metadata and content hash.
    pub heads: &'a [Revision],
    /// The newest revision every head descends from, when the history holds one: the base of a
    /// three-way merge. It can be a delete, or absent when the heads were written apart.
    pub base: Option<&'a Revision>,
    newest: &'a Revision,
    reader: RefCell<Reader<'a>>,
}

impl std::fmt::Debug for ConflictContext<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConflictContext")
            .field("path", &self.path)
            .field("heads", &self.heads.len())
            .field("base", &self.base.map(|b| &b.rev))
            .finish_non_exhaustive()
    }
}

impl<'a> ConflictContext<'a> {
    /// A context for `heads` (at least one), reading content through `reader`. The engine builds
    /// these; apps build them to test a resolver.
    pub fn new(
        path: &'a LogicalPath,
        heads: &'a [Revision],
        base: Option<&'a Revision>,
        reader: Reader<'a>,
    ) -> Result<Self> {
        let newest = heads
            .iter()
            .max_by(|a, b| lww_order(a, b))
            .ok_or_else(|| Error::invalid("conflict", "a conflict has at least one head"))?;
        Ok(Self {
            path,
            heads,
            base,
            newest,
            reader: RefCell::new(reader),
        })
    }

    /// The content of a head (or of [`ConflictContext::base`]), read when asked and checked
    /// against its record. Fails for a revision that is not a file (a delete, a directory or a
    /// symlink has no content), so check `kind` first.
    pub fn content(&self, rev: &RevId) -> Result<Vec<u8>> {
        let mut read = self
            .reader
            .try_borrow_mut()
            .map_err(|_| Error::invalid("content", "a read is already in progress"))?;
        (*read)(rev)
    }

    /// The head every replica agrees is newest: the latest clock, then the greatest client id.
    /// The usual tiebreak when nothing else decides.
    pub fn deterministic_tiebreak(&self) -> &'a Revision {
        self.newest
    }

    /// The newest head that is not a delete, if any is.
    pub fn newest_edit(&self) -> Option<&'a Revision> {
        self.heads
            .iter()
            .filter(|h| h.kind != super::Kind::Tombstone)
            .max_by(|a, b| lww_order(a, b))
    }
}

/// Decides conflicts. Called during a pull for every path with more than one head whose
/// contents differ.
///
/// The decision must be deterministic given the same heads, their content and base (see the
/// [module docs](self)). Any `FnMut(&ConflictContext<'_>) -> Result<Decision>` that is `Send`
/// is a resolver.
///
/// An error fails the whole pull: nothing is saved and the next pull asks again. Return
/// [`Decision::Defer`] for a conflict that cannot be decided, and keep errors for real failures
/// (a content read that failed, say).
pub trait ConflictResolver: Send {
    /// Decide one conflict.
    fn resolve(&mut self, c: &ConflictContext<'_>) -> Result<Decision>;
}

impl<F> ConflictResolver for F
where
    F: FnMut(&ConflictContext<'_>) -> Result<Decision> + Send,
{
    fn resolve(&mut self, c: &ConflictContext<'_>) -> Result<Decision> {
        self(c)
    }
}

impl ConflictResolver for Box<dyn ConflictResolver> {
    fn resolve(&mut self, c: &ConflictContext<'_>) -> Result<Decision> {
        (**self).resolve(c)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Rule {
    Lww,
    KeepBoth,
    PreferDelete,
    PreferEdit,
    Manual,
}

/// A built-in policy as a resolver. Made by [`lww`], [`keep_both`], [`prefer_delete`],
/// [`prefer_edit`] and [`manual`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Builtin(Rule);

impl ConflictResolver for Builtin {
    fn resolve(&mut self, c: &ConflictContext<'_>) -> Result<Decision> {
        let newest = c.deterministic_tiebreak();
        Ok(match self.0 {
            Rule::Lww => Decision::Keep(newest.rev.clone()),
            Rule::KeepBoth => Decision::KeepBoth,
            Rule::Manual => Decision::Defer,
            Rule::PreferEdit => Decision::Keep(c.newest_edit().unwrap_or(newest).rev.clone()),
            Rule::PreferDelete => {
                if c.heads.iter().any(|h| h.kind == super::Kind::Tombstone) {
                    Decision::Delete
                } else {
                    Decision::Keep(newest.rev.clone())
                }
            }
        })
    }
}

/// The last writer (by clock, then client id) wins, whatever it did, a delete included.
pub fn lww() -> Builtin {
    Builtin(Rule::Lww)
}

/// The last writer keeps the path; every other edit becomes a conflict copy beside it.
pub fn keep_both() -> Builtin {
    Builtin(Rule::KeepBoth)
}

/// A delete beats a concurrent edit; without one, the last writer wins.
pub fn prefer_delete() -> Builtin {
    Builtin(Rule::PreferDelete)
}

/// The last edit beats a concurrent delete; with only deletes, the last writer wins.
pub fn prefer_edit() -> Builtin {
    Builtin(Rule::PreferEdit)
}

/// Leave every conflict open for the app.
pub fn manual() -> Builtin {
    Builtin(Rule::Manual)
}

/// Which paths a route takes.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Matcher {
    /// A glob: `*` is any run of characters inside one folder level, `?` one character, and a
    /// whole `**` level any number of levels (none included).
    Glob(String),
    /// A folder: the path itself and everything under it.
    Prefix(String),
}

impl Matcher {
    fn matches(&self, path: &LogicalPath) -> bool {
        match self {
            Self::Glob(pattern) => glob_matches(pattern, path.as_str()),
            Self::Prefix(prefix) => {
                let prefix = prefix.trim_matches('/');
                prefix.is_empty()
                    || path.as_str() == prefix
                    || path
                        .as_str()
                        .strip_prefix(prefix)
                        .is_some_and(|rest| rest.starts_with('/'))
            }
        }
    }
}

fn glob_matches(pattern: &str, path: &str) -> bool {
    let pattern: Vec<&str> = pattern.split('/').collect();
    let levels: Vec<&str> = path.split('/').collect();
    levels_match(&pattern, &levels)
}

fn levels_match(pattern: &[&str], levels: &[&str]) -> bool {
    match pattern.split_first() {
        None => levels.is_empty(),
        Some((&"**", rest)) => (0..=levels.len())
            .filter_map(|skip| levels.get(skip..))
            .any(|tail| levels_match(rest, tail)),
        Some((head, rest)) => levels
            .split_first()
            .is_some_and(|(level, tail)| level_matches(head, level) && levels_match(rest, tail)),
    }
}

/// `*` and `?` inside one folder level, by backtracking to the last `*`.
fn level_matches(pattern: &str, text: &str) -> bool {
    let p: Vec<char> = pattern.chars().collect();
    let t: Vec<char> = text.chars().collect();
    let (mut pi, mut ti) = (0, 0);
    let mut star: Option<(usize, usize)> = None;
    while ti < t.len() {
        match p.get(pi) {
            Some('*') => {
                star = Some((pi, ti));
                pi += 1;
            }
            Some(c) if *c == '?' || t.get(ti) == Some(c) => {
                pi += 1;
                ti += 1;
            }
            _ => match star {
                Some((star_pi, star_ti)) => {
                    pi = star_pi + 1;
                    ti = star_ti + 1;
                    star = Some((star_pi, star_ti + 1));
                }
                None => return false,
            },
        }
    }
    p.get(pi..)
        .is_some_and(|rest| rest.iter().all(|c| *c == '*'))
}

/// Sends each conflict to the resolver of the first route that matches its path, or to the
/// fallback ([`lww`] unless set).
///
/// ```
/// use bucketkeep::sync::resolver::{Resolvers, lww, prefer_delete};
///
/// let resolver = Resolvers::new()
///     .on("photos/*/deleted", prefer_delete())
///     .on_prefix("photos", lww())
///     .fallback(lww());
/// # let _ = resolver;
/// ```
#[derive(Default)]
pub struct Resolvers {
    routes: Vec<(Matcher, Box<dyn ConflictResolver>)>,
    fallback: Option<Box<dyn ConflictResolver>>,
}

impl std::fmt::Debug for Resolvers {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Resolvers")
            .field(
                "routes",
                &self.routes.iter().map(|(m, _)| m).collect::<Vec<_>>(),
            )
            .field("fallback", &self.fallback.is_some())
            .finish()
    }
}

impl Resolvers {
    /// No routes yet: everything goes to the fallback.
    pub fn new() -> Self {
        Self::default()
    }

    /// Paths matching `glob` (`*` inside one folder level, `?` one character, `**` any number of
    /// levels) go to `resolver`. Routes are tried in the order they were added.
    #[must_use]
    pub fn on(mut self, glob: &str, resolver: impl ConflictResolver + 'static) -> Self {
        self.routes
            .push((Matcher::Glob(glob.to_string()), Box::new(resolver)));
        self
    }

    /// Paths inside the folder `prefix` (and the path itself) go to `resolver`.
    #[must_use]
    pub fn on_prefix(mut self, prefix: &str, resolver: impl ConflictResolver + 'static) -> Self {
        self.routes
            .push((Matcher::Prefix(prefix.to_string()), Box::new(resolver)));
        self
    }

    /// Where paths no route takes go (the last writer wins when never set).
    #[must_use]
    pub fn fallback(mut self, resolver: impl ConflictResolver + 'static) -> Self {
        self.fallback = Some(Box::new(resolver));
        self
    }
}

impl ConflictResolver for Resolvers {
    fn resolve(&mut self, c: &ConflictContext<'_>) -> Result<Decision> {
        for (matcher, resolver) in &mut self.routes {
            if matcher.matches(c.path) {
                return resolver.resolve(c);
            }
        }
        match &mut self.fallback {
            Some(resolver) => resolver.resolve(c),
            None => lww().resolve(c),
        }
    }
}

#[cfg(test)]
#[path = "resolver_test.rs"]
mod tests;
