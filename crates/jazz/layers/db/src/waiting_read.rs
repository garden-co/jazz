//! Reads that wait for the server, and what the runtime above the database
//! does between their runs (`SPEC/E2EE_CORE_HOOKS.md`, "Waiting reads").
//!
//! A read that waits for the server (a `Remote` read, a first load that
//! waits for it, a subscription whose opening waits for it) may leave out
//! rows the device could still open by waiting: the keys they need are
//! not held yet. The binding entry points (`binding_host::Binding`,
//! `JazzClient`) hand such a read to the [`WaitingReader`] a runtime
//! registered with them: it runs the read, establishes what the run left
//! out within the read's own deadline, and runs it once more. The database
//! itself never calls the runtime and never awaits it.

use futures::future::LocalBoxFuture;
use web_time::Instant;

use super::{Db, SerializedReadResult, SubscriptionStream, UnreadableRow};
use crate::options::{Error, FirstLoad, ReadOpts, ReadTier};
use crate::storage::SqlConnection;

/// A one-shot read's answer: its rows and the rows it left out.
pub type WaitingAnswer = (SerializedReadResult, Vec<UnreadableRow>);

/// A run of a waiting one-shot read: `false` for its first run, `true`
/// for the one more run after a wait, whose own wait for the server ends
/// with the read's deadline.
pub type WaitingRun<'a> = dyn Fn(bool) -> LocalBoxFuture<'a, Result<WaitingAnswer, Error>> + 'a;

/// What a runtime above the database does for a read that waits for the
/// server, between the read's runs: the encryption runtime acquires the
/// keys of the rows a run left out. Registered with the binding entry
/// points; without one, waiting reads behave as any other read.
pub trait WaitingReader {
    /// A waiting one-shot read of the runtime's database: run it with
    /// `run`, wait for what the run left out while
    /// [`Db::may_keep_waiting`] (until `deadline`, `None` for none), and
    /// run it once more if anything may have changed. Answers what is
    /// established by then, with the rest left out and named.
    fn read<'a>(
        &'a self,
        deadline: Option<Instant>,
        run: &'a WaitingRun<'a>,
    ) -> LocalBoxFuture<'a, Result<WaitingAnswer, Error>>;

    /// What holds a waiting subscription's opening back while the runtime
    /// establishes what it left out, until `deadline` (`None`: none) at
    /// most ([`SubscriptionStream::hold_opening`]).
    fn hold_opening(&self, deadline: Option<Instant>) -> Box<dyn OpeningHold>;
}

/// Holds a waiting subscription's opening back. The stream asks it each
/// time it is tried with its opening ready, never while the store is busy:
/// it must not block, and it drives its own work from these calls (the
/// host tries the stream again after every tick).
pub trait OpeningHold {
    /// Whether to hold the opening back still. `unreadable` names the rows
    /// the current result leaves out: the opening's at first, then as the
    /// result changes. Once it answers `false` it is not asked again, and
    /// the opening lists the result as it is then.
    fn holds(&mut self, unreadable: &[UnreadableRow]) -> bool;
}

impl ReadOpts {
    /// Whether a read with these options waits for the server, and until
    /// when: `Some(None)` for a `Remote` read (as long as it takes),
    /// `Some(Some(t))` for a first load that waits for it until `t`
    /// (counted from now), `None` for a read that does not wait (local,
    /// or local first without a wait).
    pub fn waiting_deadline(&self) -> Option<Option<Instant>> {
        match (self.tier, &self.first_load) {
            (ReadTier::Remote, _) => Some(None),
            (ReadTier::LocalFirst, FirstLoad::WaitForRemote { timeout_ms }) if *timeout_ms > 0 => {
                Some(Some(
                    Instant::now() + std::time::Duration::from_millis(*timeout_ms),
                ))
            }
            _ => None,
        }
    }
}

impl<Driver: SqlConnection + Send> Db<Driver> {
    /// Whether a waiting read may keep waiting between its runs: `deadline`
    /// (`None`: none) has not passed and the link may still answer, as for
    /// the read's server answer. While it may, the host is asked to tick at
    /// the deadline and when the link's attempt window ends, so the read is
    /// tried again then.
    pub fn may_keep_waiting(&self, deadline: Option<Instant>) -> bool {
        self.inner.may_keep_waiting(deadline)
    }
}

impl<Driver: SqlConnection + Send> SubscriptionStream<Driver> {
    /// Hold this subscription's opening back with `hold`
    /// ([`WaitingReader::hold_opening`]). Only an opening that waits for
    /// the server is held: on any other subscription this does nothing, so
    /// a plain live read opens at once and adds rows later.
    pub fn hold_opening(&mut self, hold: Box<dyn OpeningHold>) {
        if self.gate.is_some() {
            self.hold = Some(hold);
        }
    }
}
