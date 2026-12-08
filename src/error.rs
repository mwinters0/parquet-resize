//! The crate's error type. Each variant is one of the spec's exit codes (`docs/spec.md`, "Exit
//! codes"); its message names what failed (the input, row group or column) and, where there is
//! one, what to do about it.

use std::io;
use std::path::Path;

/// The result type used throughout the crate.
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Why a run stopped.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The command line is invalid (exit 2).
    #[error("{0}")]
    Usage(String),

    /// The inputs can't be handled as given: order, schema, metadata disagreement, nulls or
    /// missing statistics in a sort column, a page too large for the memory budget, encryption,
    /// or a file that isn't readable Parquet (exit 3).
    #[error("{0}")]
    Refused(String),

    /// An output failed verification (exit 4).
    #[error("verification failed: {0}")]
    Verification(String),

    /// An operating-system I/O error, including running out of space (exit 5). `context` says
    /// what was being done, and to which file.
    #[error("{context}: {error}")]
    Io { context: String, error: io::Error },

    /// The run was stopped by a signal (exit 128 + the signal's number).
    #[error("interrupted by {0}")]
    Interrupted(Signal),

    /// This part of the work stopped because another, done at the same time, failed
    /// ([`crate::signals::Stop::abort`]). Never what a run reports: the failure that caused it
    /// is. Exit 1 if it ever were.
    #[error("stopped because other work failed")]
    Aborted,
}

/// The signals that stop a run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Signal {
    /// SIGINT (exit 130).
    Interrupt,
    /// SIGTERM (exit 143).
    Terminate,
}

impl std::fmt::Display for Signal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Signal::Interrupt => "SIGINT",
            Signal::Terminate => "SIGTERM",
        })
    }
}

impl Error {
    /// The process exit code for this error.
    pub fn exit_code(&self) -> u8 {
        match self {
            Error::Usage(_) => 2,
            Error::Refused(_) => 3,
            Error::Verification(_) => 4,
            Error::Io { .. } => 5,
            Error::Interrupted(Signal::Interrupt) => 130,
            Error::Interrupted(Signal::Terminate) => 143,
            Error::Aborted => 1,
        }
    }

    /// An I/O error while doing `what` to `path`.
    pub fn io(what: &str, path: &Path, error: io::Error) -> Self {
        let context = if error.kind() == io::ErrorKind::StorageFull {
            format!("{what} {}: out of space", path.display())
        } else {
            format!("{what} {}", path.display())
        };
        Error::Io { context, error }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exit_codes_follow_the_spec() {
        assert_eq!(Error::Usage(String::new()).exit_code(), 2);
        assert_eq!(Error::Refused(String::new()).exit_code(), 3);
        assert_eq!(Error::Verification(String::new()).exit_code(), 4);
        let io = Error::io("reading", Path::new("x"), io::Error::other("boom"));
        assert_eq!(io.exit_code(), 5);
        assert_eq!(Error::Interrupted(Signal::Interrupt).exit_code(), 130);
        assert_eq!(Error::Interrupted(Signal::Terminate).exit_code(), 143);
    }

    #[test]
    fn io_messages_name_the_file_and_out_of_space() {
        let e = Error::io(
            "writing",
            Path::new("/out/a.parquet"),
            io::Error::from(io::ErrorKind::StorageFull),
        );
        let msg = e.to_string();
        assert!(
            msg.starts_with("writing /out/a.parquet: out of space"),
            "{msg}"
        );
    }
}
