//! Process exit codes of the `smeltd` binary, so scripts and schedulers can
//! tell a failed run from a broken file or a cancelled one.
//!
//! | Code | Meaning |
//! |---|---|
//! | 0 | Success |
//! | 1 | The run failed, or anything else went wrong (I/O, secret store, server) |
//! | 2 | A definition, environment file or parameter is invalid (also bad CLI usage) |
//! | 124 | The run took longer than its timeout and was stopped |
//! | 130 | The run was cancelled (Ctrl-C) |

use std::fmt;

/// Exit status of a failure; `Failed` is the default for any other error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Exit {
    /// The run failed or something else went wrong.
    Failed = 1,
    /// A definition, environment file or parameter is invalid.
    Invalid = 2,
    /// The run took longer than its timeout (same code as `timeout(1)`).
    TimedOut = 124,
    /// The run was cancelled.
    Cancelled = 130,
}

/// An error that picks its exit code. Its message is the error's top line;
/// other errors in the chain keep theirs.
#[derive(Debug)]
pub struct Failure {
    /// Exit code to end with.
    pub exit: Exit,
    /// What went wrong, worded for the user.
    message: String,
}

impl Failure {
    /// A failure with `exit` and `message`, as an [`anyhow::Error`].
    pub fn error(exit: Exit, message: impl Into<String>) -> anyhow::Error {
        anyhow::Error::new(Self {
            exit,
            message: message.into(),
        })
    }
}

impl fmt::Display for Failure {
    /// Writes the message.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for Failure {}

/// Exit code for the outcome of a command: 0 on success, the code of the
/// first [`Failure`] in the error chain, else 1.
pub fn code(result: &anyhow::Result<()>) -> u8 {
    match result {
        Ok(()) => 0,
        Err(e) => e
            .chain()
            .find_map(|c| c.downcast_ref::<Failure>())
            .map_or(Exit::Failed, |f| f.exit) as u8,
    }
}

#[cfg(test)]
mod tests {
    use anyhow::Context;

    use super::*;

    /// Success is 0, plain errors 1, failures their own code even under context.
    #[test]
    fn codes() {
        assert_eq!(code(&Ok(())), 0);
        assert_eq!(code(&Err(anyhow::anyhow!("x"))), 1);
        assert_eq!(code(&Err(Failure::error(Exit::Invalid, "bad"))), 2);
        assert_eq!(code(&Err(Failure::error(Exit::Cancelled, "stop"))), 130);
        assert_eq!(code(&Err(Failure::error(Exit::TimedOut, "slow"))), 124);
        let wrapped: anyhow::Result<()> =
            Err(Failure::error(Exit::Invalid, "bad")).context("Can't run x");
        assert_eq!(code(&wrapped), 2);
    }

    /// A failure reads as its message.
    #[test]
    fn displays_message() {
        assert_eq!(Failure::error(Exit::Failed, "boom").to_string(), "boom");
    }
}
