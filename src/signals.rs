//! Stopping on SIGINT and SIGTERM (`docs/spec.md`, "Writing" and "Exit codes").
//!
//! A [`Stop`] is a flag the signal handlers set and the run checks: once the footers are read,
//! once the plan is made, and in `write` at every chunk boundary, within long copies, and
//! between stages. The handlers are installed when the run starts, in `plan` as in `write`. On
//! the flag, the run stops, removes its temp files, and exits 130 (SIGINT) or 143 (SIGTERM). A second signal while the first is being handled ends
//! the process at once with the same code, for a caller who doesn't want to wait for the
//! cleanup.
//!
//! [`Stop::new`] makes a flag no signal sets, for tests and library callers; [`Stop::request`]
//! sets it by hand.
//!
//! [`Stop::abortable`] makes a flag for work done at once (pass 1's decode runs): the same
//! signals set it, and so does [`Stop::abort`], which the first part to fail calls so the
//! others stop too. They then fail with [`Error::Aborted`], which is never what the run
//! reports: the failure that aborted them is.

use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use signal_hook::consts::{SIGINT, SIGTERM};

use crate::error::{Error, Result, Signal};

/// Whether, and by which signal, the run has been asked to stop. Cloning shares the flag.
#[derive(Debug, Clone, Default)]
pub struct Stop {
    /// Set by the first signal; a second one ends the process.
    requested: Arc<AtomicBool>,
    /// The signal's number, 0 until one arrives.
    signal: Arc<AtomicUsize>,
    /// Set by [`Stop::abort`]; shared by the clones of one [`Stop::abortable`] flag only.
    aborted: Arc<AtomicBool>,
}

impl Stop {
    /// A flag that only [`Stop::request`] sets.
    pub fn new() -> Self {
        Stop::default()
    }

    /// A flag that SIGINT and SIGTERM set. Installs the process's handlers for both: the first
    /// signal sets the flag, and a second, while the flag is set, exits at once with 128 + its
    /// number.
    pub fn install() -> io::Result<Self> {
        let stop = Stop::new();
        for (signal, code) in [(SIGINT, 130), (SIGTERM, 143)] {
            // Registered first, so it runs before the flag is set: it exits only on a signal
            // that arrives once the flag already is.
            signal_hook::flag::register_conditional_shutdown(
                signal,
                code,
                Arc::clone(&stop.requested),
            )?;
            signal_hook::flag::register_usize(signal, Arc::clone(&stop.signal), signal as usize)?;
            signal_hook::flag::register(signal, Arc::clone(&stop.requested))?;
        }
        Ok(stop)
    }

    /// Asks the run to stop, as `signal` would.
    pub fn request(&self, signal: Signal) {
        let number = match signal {
            Signal::Interrupt => SIGINT,
            Signal::Terminate => SIGTERM,
        };
        self.signal.store(number as usize, Ordering::SeqCst);
        self.requested.store(true, Ordering::SeqCst);
    }

    /// The signal that asked the run to stop, if one has.
    pub fn requested(&self) -> Option<Signal> {
        if !self.requested.load(Ordering::SeqCst) {
            return None;
        }
        Some(match self.signal.load(Ordering::SeqCst) {
            n if n == SIGINT as usize => Signal::Interrupt,
            _ => Signal::Terminate,
        })
    }

    /// A flag the same signals set, with an abort of its own ([`Stop::abort`]), which `self`
    /// doesn't see.
    pub fn abortable(&self) -> Self {
        Stop {
            requested: Arc::clone(&self.requested),
            signal: Arc::clone(&self.signal),
            aborted: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Asks everything holding this flag (or a clone) to stop, because another part of the
    /// work failed.
    pub fn abort(&self) {
        self.aborted.store(true, Ordering::SeqCst);
    }

    /// Whether a signal or an abort has asked the run to stop.
    pub fn stopping(&self) -> bool {
        self.requested.load(Ordering::SeqCst) || self.aborted.load(Ordering::SeqCst)
    }

    /// `Err(Interrupted)` once a stop has been asked for, else `Err(Aborted)` once an abort
    /// has.
    pub fn check(&self) -> Result<()> {
        match self.requested() {
            Some(signal) => Err(Error::Interrupted(signal)),
            None if self.aborted.load(Ordering::SeqCst) => Err(Error::Aborted),
            None => Ok(()),
        }
    }

    /// `error`, unless a stop or an abort has been asked for, in which case that is the
    /// reason: a reader or writer that sees the flag fails with an I/O error, which this turns
    /// back into [`Error::Interrupted`] or [`Error::Aborted`].
    pub fn explain(&self, error: Error) -> Error {
        match self.check() {
            Err(stopped) => stopped,
            Ok(()) => error,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_request_stops_with_its_signal() {
        let stop = Stop::new();
        assert!(stop.check().is_ok());
        let shared = stop.clone();
        shared.request(Signal::Interrupt);
        assert!(matches!(
            stop.check(),
            Err(Error::Interrupted(Signal::Interrupt))
        ));
        let stop = Stop::new();
        stop.request(Signal::Terminate);
        assert_eq!(stop.check().unwrap_err().exit_code(), 143);
    }

    #[test]
    fn an_abort_stops_its_own_flag_and_a_signal_both() {
        let stop = Stop::new();
        let task = stop.abortable();
        let clone = task.clone();
        assert!(!task.stopping() && task.check().is_ok());
        clone.abort();
        assert!(task.stopping());
        assert!(matches!(task.check(), Err(Error::Aborted)));
        assert!(matches!(
            task.explain(Error::Refused(String::new())),
            Error::Aborted
        ));
        // The flag it was made from doesn't see the abort.
        assert!(!stop.stopping() && stop.check().is_ok());
        // A signal is the reason over an abort.
        stop.request(Signal::Interrupt);
        assert!(matches!(
            task.check(),
            Err(Error::Interrupted(Signal::Interrupt))
        ));
    }
}
