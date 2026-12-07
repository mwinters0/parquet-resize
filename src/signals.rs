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

    /// `Err(Interrupted)` once a stop has been asked for.
    pub fn check(&self) -> Result<()> {
        match self.requested() {
            Some(signal) => Err(Error::Interrupted(signal)),
            None => Ok(()),
        }
    }

    /// `error`, unless a stop has been asked for, in which case the stop is the reason: a
    /// reader that sees the flag fails with an I/O error, which this turns back into
    /// [`Error::Interrupted`].
    pub fn explain(&self, error: Error) -> Error {
        match self.requested() {
            Some(signal) => Error::Interrupted(signal),
            None => error,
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
}
