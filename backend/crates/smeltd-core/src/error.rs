//! Domain error type shared by every smeltd crate.
//!
//! Libraries return [`Error`]. Only the `smeltd` binary turns it into
//! `anyhow::Error`, and the server maps each variant to an HTTP status.

use thiserror::Error;

/// Every failure a library crate can report. Variants are coarse on purpose:
/// callers branch on the *kind* of failure (bad input, missing feature, I/O),
/// and the message carries the detail for humans.
#[derive(Debug, Error)]
pub enum Error {
    /// The definition is malformed or breaks a structural rule
    /// (bad YAML, wrong `apiVersion`, duplicate ids, dangling links).
    #[error("invalid definition: {0}")]
    InvalidDefinition(String),

    /// A node or task `type` is not in the registry.
    #[error("unknown node type `{0}`")]
    UnknownNodeType(String),

    /// The spec has this feature, but the code doesn't implement it yet.
    #[error("not implemented yet: {0}")]
    NotImplemented(&'static str),

    /// Filesystem or other OS-level I/O failure.
    #[error(transparent)]
    Io(#[from] std::io::Error),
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
            Error::InvalidDefinition("x".into()).to_string(),
            "invalid definition: x"
        );
        assert_eq!(
            Error::UnknownNodeType("foo".into()).to_string(),
            "unknown node type `foo`"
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
