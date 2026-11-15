//! Core types shared by every smeltd crate: values, schemas, diagnostics and the
//! domain error.
//!
//! No I/O and no async runtime here, so every other crate can depend on it cheaply.

pub mod diagnostic;
pub mod error;
pub mod value;

pub use diagnostic::{Diagnostic, Diagnostics, KeyPath, Location, PathSegment, Severity};
pub use error::{Error, Result};
pub use value::{Field, Schema, Value, ValueType};

/// Version of the smeltd binary and API, taken from the workspace manifest.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

#[cfg(test)]
mod tests {
    /// The version must be a three-part semver string (`MAJOR.MINOR.PATCH`).
    #[test]
    fn version_is_semver() {
        assert_eq!(super::VERSION.split('.').count(), 3);
    }
}
