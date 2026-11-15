//! Domain error type shared by every smeltd crate.
//!
//! Libraries return [`Error`]. Only the `smeltd` binary turns it into
//! `anyhow::Error`, and the server maps each variant to an HTTP status.

use thiserror::Error;

use crate::diagnostic::{Diagnostic, Diagnostics};

/// Every failure a library crate can report. Variants are coarse on purpose:
/// callers branch on the *kind* of failure (bad input, missing feature, I/O),
/// and the payload carries the detail for humans.
#[derive(Debug, Error)]
pub enum Error {
    /// The definition can't run: bad YAML, wrong shape, broken rules or unknown
    /// step types. Carries every problem found (warnings included), so users
    /// can fix them all in one pass. Display shows the first error's summary.
    #[error("{0}")]
    InvalidDefinition(Diagnostics),

    /// The spec has this feature, but the code doesn't implement it yet.
    #[error("not implemented yet: {0}")]
    NotImplemented(&'static str),

    /// Filesystem or other OS-level I/O failure.
    #[error(transparent)]
    Io(#[from] std::io::Error),
}

impl From<Diagnostic> for Error {
    /// A single problem as an [`Error::InvalidDefinition`].
    fn from(d: Diagnostic) -> Self {
        Self::InvalidDefinition(d.into())
    }
}

/// Shorthand `Result` with [`Error`] as the default error type.
pub type Result<T, E = Error> = std::result::Result<T, E>;

#[cfg(test)]
mod tests {
    use super::*;

    /// Messages are user-facing (CLI + API), so their wording is part of the contract.
    #[test]
    fn display_messages_are_stable() {
        assert_eq!(
            Error::from(Diagnostic::error("Node \"a\" is missing")).to_string(),
            "Node \"a\" is missing"
        );
        assert_eq!(
            Error::NotImplemented("preview").to_string(),
            "not implemented yet: preview"
        );
    }

    /// `?` on an `io::Error` must land in `Error::Io` and keep the OS message.
    #[test]
    fn io_errors_convert_transparently() {
        let io = std::io::Error::new(std::io::ErrorKind::NotFound, "missing.yaml");
        let err: Error = io.into();
        assert!(matches!(err, Error::Io(_)));
        assert_eq!(err.to_string(), "missing.yaml");
    }
}
