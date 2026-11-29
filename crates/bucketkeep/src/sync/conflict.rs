//! Conflict policies: which head wins, and which losers are kept as conflict copies.

use crate::time::Timestamp;
use crate::{Error, Result};

use super::fold::{State, equivalent, winner};
use super::{ClientId, Conflict, Hlc, Kind, LogicalPath, MAX_PATH_BYTES, RevId};

/// How conflicts are settled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Policy {
    /// The last writer (by clock, then client id) shows; nothing is written, losers stay in
    /// history.
    LastWriterWins,
    /// The last writer keeps the path; every other edit is kept as a conflict copy beside it.
    KeepBoth,
    /// Conflicts wait for [`Resolution`]s from the app.
    Manual,
}

/// What settling one conflict takes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Resolution {
    /// Path.
    pub path: LogicalPath,
    /// The head whose content the path keeps.
    pub winner: RevId,
    /// Every head (a merge revision names them all as parents).
    pub parents: Vec<RevId>,
    /// Losers to re-commit at a new path.
    pub copies: Vec<(RevId, LogicalPath)>,
    /// Whether a merge revision must be written to close the conflict.
    pub write_merge: bool,
}

fn two(n: u32) -> String {
    format!("{n:02}")
}

fn floor_char_boundary(s: &str, max: usize) -> &str {
    let mut end = max.min(s.len());
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

pub(crate) fn copy_name(
    path: &LogicalPath,
    client: &ClientId,
    hlc: Hlc,
    n: u32,
) -> Result<LogicalPath> {
    let c = Timestamp::from_ms(hlc.physical_ms).to_civil();
    let counter = if n > 1 {
        format!(" {n}")
    } else {
        String::new()
    };
    let suffix = format!(
        " (conflict {client} {:04}-{}-{} {}-{}-{}{counter})",
        c.year,
        two(c.month),
        two(c.day),
        two(c.hour),
        two(c.minute),
        two(c.second)
    );
    let name = path.file_name();
    let (stem, ext) = match name.rfind('.') {
        Some(i) if i > 0 => name.split_at(i),
        _ => (name, ""),
    };
    let dir = path.parent().map(|p| format!("{p}/")).unwrap_or_default();
    let room = MAX_PATH_BYTES
        .checked_sub(dir.len() + suffix.len())
        .ok_or_else(|| Error::invalid("path", "too deep to hold a conflict copy"))?;
    let ext = floor_char_boundary(ext, room / 2);
    let stem = floor_char_boundary(stem, room - ext.len());
    LogicalPath::new(&format!("{dir}{stem}{suffix}{ext}"))
}

/// `name (conflict <client> <yyyy-mm-dd hh-mm-ss>).ext` beside `path`, in UTC, shortened to fit
/// the path limit. Every replica computes the same name for the same loser.
pub fn conflict_copy_name(path: &LogicalPath, client: &ClientId, hlc: Hlc) -> Result<LogicalPath> {
    copy_name(path, client, hlc, 1)
}

/// How `policy` settles `conflict`, or `None` when the app must decide (`Manual`).
pub fn plan(
    conflict: &Conflict,
    state: &State,
    policy: Policy,
    prefer_edit: bool,
) -> Option<Resolution> {
    let heads = state.heads(&conflict.path);
    let win = winner(&heads, prefer_edit)?;
    let parents = heads.iter().map(|h| h.rev.clone()).collect();
    match policy {
        Policy::Manual => None,
        Policy::LastWriterWins => Some(Resolution {
            path: conflict.path.clone(),
            winner: win.rev.clone(),
            parents,
            copies: Vec::new(),
            write_merge: false,
        }),
        Policy::KeepBoth => {
            let mut copies: Vec<(RevId, LogicalPath)> = Vec::new();
            for loser in heads.iter().filter(|h| h.rev != win.rev) {
                if !matches!(loser.kind, Kind::File | Kind::Symlink) || equivalent(loser, win) {
                    continue;
                }
                if copies
                    .iter()
                    .any(|(r, _)| state.get(r).is_some_and(|o| equivalent(o, loser)))
                {
                    continue;
                }
                let mut n = 1;
                let name = loop {
                    let Ok(candidate) = copy_name(&conflict.path, &loser.client, loser.hlc, n)
                    else {
                        break None;
                    };
                    let taken_here = copies.iter().any(|(_, p)| *p == candidate);
                    let taken_there = state
                        .current(&candidate)
                        .is_some_and(|r| r.kind != Kind::Tombstone && !equivalent(r, loser));
                    if !taken_here && !taken_there {
                        break Some(candidate);
                    }
                    n += 1;
                };
                if let Some(name) = name {
                    copies.push((loser.rev.clone(), name));
                }
            }
            Some(Resolution {
                path: conflict.path.clone(),
                winner: win.rev.clone(),
                parents,
                copies,
                write_merge: true,
            })
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::sync::fold::State;
    use crate::sync::testkit::{at, commit, file, tomb};
    use crate::sync::{ClientId, Hlc, LogicalPath};

    fn forked(b: crate::sync::Revision, c: crate::sync::Revision) -> State {
        let mut s = State::default();
        let (bc, cc) = (b.client.to_string(), c.client.to_string());
        s.apply(&commit(&bc, 1, vec![b]));
        s.apply(&commit(&cc, 1, vec![c]));
        s
    }

    #[test]
    fn picks_latest_clock_when_last_writer_wins() {
        // Arrange
        let b = file("c1", 2, "p", b"old", &[]);
        let c = file("c2", 9, "p", b"new", &[]);
        let s = forked(b, c.clone());
        // Act
        let r = plan(&s.conflicts()[0], &s, Policy::LastWriterWins, true).unwrap();
        // Assert
        assert_eq!(r.winner, c.rev);
        assert!(r.copies.is_empty());
        assert!(!r.write_merge);
    }

    #[test]
    fn breaks_tie_by_client_id_when_clocks_are_equal() {
        // Arrange
        let b = file("aaa", 5, "p", b"1", &[]);
        let c = file("zzz", 5, "p", b"2", &[]);
        let s = forked(b, c.clone());
        // Act
        let r = plan(&s.conflicts()[0], &s, Policy::LastWriterWins, true).unwrap();
        // Assert
        assert_eq!(r.winner, c.rev);
    }

    #[test]
    fn keeps_edit_when_delete_is_later_and_prefer_edit_is_on() {
        // Arrange
        let edit = file("c1", 2, "p", b"edit", &[]);
        let del = tomb("c2", 9, "p", &[]);
        let s = forked(edit.clone(), del.clone());
        // Act
        let on = plan(&s.conflicts()[0], &s, Policy::LastWriterWins, true).unwrap();
        let off = plan(&s.conflicts()[0], &s, Policy::LastWriterWins, false).unwrap();
        // Assert
        assert_eq!(on.winner, edit.rev);
        assert_eq!(off.winner, del.rev);
    }

    #[test]
    fn copies_loser_when_policy_keeps_both() {
        // Arrange
        let b = file("c1", 2, "notes/a.txt", b"mine", &[]);
        let c = file("c2", 9, "notes/a.txt", b"theirs", &[]);
        let s = forked(b.clone(), c.clone());
        // Act
        let r = plan(&s.conflicts()[0], &s, Policy::KeepBoth, true).unwrap();
        // Assert
        assert_eq!(r.winner, c.rev);
        assert_eq!(r.copies.len(), 1);
        assert_eq!(r.copies[0].0, b.rev);
        assert_eq!(
            r.copies[0].1,
            conflict_copy_name(&b.path, &b.client, b.hlc).unwrap()
        );
        assert!(r.write_merge);
        assert_eq!(r.parents.len(), 2);
    }

    #[test]
    fn skips_copy_when_loser_is_a_delete() {
        // Arrange
        let edit = file("c1", 2, "p", b"edit", &[]);
        let del = tomb("c2", 9, "p", &[]);
        let s = forked(edit, del);
        // Act
        let r = plan(&s.conflicts()[0], &s, Policy::KeepBoth, true).unwrap();
        // Assert
        assert!(r.copies.is_empty());
    }

    #[test]
    fn leaves_conflict_open_when_policy_is_manual() {
        // Arrange
        let s = forked(file("c1", 2, "p", b"1", &[]), file("c2", 3, "p", b"2", &[]));
        // Act
        let r = plan(&s.conflicts()[0], &s, Policy::Manual, true);
        // Assert
        assert!(r.is_none());
    }

    #[test]
    fn names_copy_with_client_and_time_when_file_has_extension() {
        // Arrange
        let path = LogicalPath::new("docs/a.txt").unwrap();
        let hlc = Hlc {
            physical_ms: at(2026, 11, 29, 10, 0, 0),
            logical: 3,
        };
        let client = ClientId::new("c2").unwrap();
        // Act
        let name = conflict_copy_name(&path, &client, hlc).unwrap();
        // Assert
        assert_eq!(
            name.as_str(),
            "docs/a (conflict c2 2026-11-29 10-00-00).txt"
        );
    }

    #[test]
    fn appends_suffix_when_file_has_no_extension_or_is_a_dotfile() {
        // Arrange
        let hlc = Hlc {
            physical_ms: at(2026, 1, 2, 3, 4, 5),
            logical: 0,
        };
        let client = ClientId::new("c2").unwrap();
        // Act
        let plain =
            conflict_copy_name(&LogicalPath::new("Makefile").unwrap(), &client, hlc).unwrap();
        let dot = conflict_copy_name(&LogicalPath::new("cfg/.env").unwrap(), &client, hlc).unwrap();
        // Assert
        assert_eq!(plain.as_str(), "Makefile (conflict c2 2026-01-02 03-04-05)");
        assert_eq!(dot.as_str(), "cfg/.env (conflict c2 2026-01-02 03-04-05)");
    }

    #[test]
    fn shortens_name_when_copy_would_exceed_path_limit() {
        // Arrange
        let long = format!("{}.txt", "é".repeat(508));
        let path = LogicalPath::new(&long).unwrap();
        let client = ClientId::new(&"c".repeat(64)).unwrap();
        // Act
        let name = conflict_copy_name(&path, &client, Hlc::ZERO).unwrap();
        // Assert
        assert!(name.as_str().len() <= crate::sync::MAX_PATH_BYTES);
        assert!(name.as_str().ends_with(").txt"));
    }
}
