//! Progress and cancellation plumbing for [`Replica`]: the options a call runs with and the
//! wrapper that makes every operation report and stop.

use crate::http::Transport;
use crate::{CallOptions, Phase, Result};

use super::{PutOptions, Replica, RevId, StateStore};

impl<T: Transport, S: StateStore> Replica<T, S> {
    /// The progress receiver and cancel token operations currently run with.
    pub fn call_options(&self) -> CallOptions {
        self.opts.call.clone()
    }

    /// Replace the progress receiver and cancel token (for example with a fresh token after a
    /// cancellation). The token also reaches the replica's S3 client, next to the client's own.
    pub fn set_call_options(&mut self, call: CallOptions) {
        self.s3.set_cancel(self.client_cancel.or(&call.cancel));
        self.opts.call = call;
    }

    /// Run `f` with `call` in place of the replica's own progress receiver and cancel token, for
    /// one transfer an app tracks apart from the rest. The replica's own are back afterwards
    /// (not if `f` panics). Only the replica's reports and token change: events for the
    /// requests themselves still go to the S3 client's own receiver.
    pub fn with_call<R>(&mut self, call: &CallOptions, f: impl FnOnce(&mut Self) -> R) -> R {
        let saved = self.call_options();
        self.set_call_options(call.clone());
        let out = f(self);
        self.set_call_options(saved);
        out
    }

    /// [`Replica::get`] with `call`'s receiver and token for this call only.
    pub fn get_with(&mut self, path: &str, call: &CallOptions) -> Result<Vec<u8>> {
        self.with_call(call, |r| r.get(path))
    }

    /// [`Replica::put`] with `call`'s receiver and token for this call only.
    pub fn put_with(
        &mut self,
        path: &str,
        data: &[u8],
        opts: PutOptions,
        call: &CallOptions,
    ) -> Result<RevId> {
        self.with_call(call, |r| r.put(path, data, opts))
    }

    /// Run `f` with the S3 client's cancellation off, for cleanup that must finish after a
    /// cancellation (releasing a lease, recording what is staged, flushing the log).
    pub(super) fn uncancellable<R>(&mut self, f: impl FnOnce(&mut Self) -> R) -> R {
        let saved = self.s3.call_options().cancel.clone();
        self.s3.set_cancel(crate::CancelToken::new());
        let out = f(self);
        self.s3.set_cancel(saved);
        out
    }

    /// Report one event to the replica's receiver.
    pub(super) fn say(
        &self,
        op: &'static str,
        path: &str,
        phase: Phase,
        done: u64,
        total: Option<u64>,
    ) {
        self.opts.call.report(op, path, phase, done, total);
    }

    /// `Err(Error::Cancelled)` while the replica's token is raised.
    pub(super) fn cancel_check(&self) -> Result<()> {
        self.opts.call.cancel.check()
    }

    /// Run `f` as one reported operation: refuse to start when the token is raised, report that
    /// it began, and when it succeeds report how many bytes of content and metadata it moved.
    pub(super) fn operation<R>(
        &mut self,
        op: &'static str,
        path: &str,
        phase: Phase,
        f: impl FnOnce(&mut Self) -> Result<R>,
    ) -> Result<R> {
        self.cancel_check()?;
        let before = self.moved;
        self.say(op, path, phase, 0, None);
        let out = f(self)?;
        let moved = self.moved.saturating_sub(before);
        self.say(op, path, phase, moved, Some(moved));
        Ok(out)
    }
}
