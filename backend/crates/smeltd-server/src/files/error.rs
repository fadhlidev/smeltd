//! What can go wrong in the file API, and the HTTP answer for each.

use std::io;

use axum::http::StatusCode;

use crate::error::ApiError;

/// A file API failure. Each maps to one status and stable `code`.
#[derive(Debug)]
pub enum FileError {
    /// The path breaks a rule of [`super::path::RelPath`] (400).
    InvalidPath(String),
    /// No file, folder or revision at the path (404).
    NotFound(String),
    /// A file was asked for but the path is a folder (400).
    IsDirectory(String),
    /// The target of a create or rename already exists (409).
    AlreadyExists(String),
    /// A folder still holds files and `recursive` wasn't set (409).
    NotEmpty(String),
    /// `If-Match`/`If-None-Match` doesn't hold: someone else changed the
    /// file since the client read it (412).
    PreconditionFailed(String),
    /// Overwriting or deleting a file needs `If-Match` (428).
    PreconditionRequired(String),
    /// The filesystem refused, e.g. a symlink leading outside the project (403).
    Forbidden(String),
    /// Any other filesystem error (500).
    Io(io::Error),
}

impl std::fmt::Display for FileError {
    /// The human message sent to the client.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidPath(m)
            | Self::NotFound(m)
            | Self::IsDirectory(m)
            | Self::AlreadyExists(m)
            | Self::NotEmpty(m)
            | Self::PreconditionFailed(m)
            | Self::PreconditionRequired(m)
            | Self::Forbidden(m) => f.write_str(m),
            Self::Io(e) => write!(f, "File system error: {e}"),
        }
    }
}

impl FileError {
    /// Turns an I/O error on `path` into the matching variant, so a missing
    /// file is a 404 and a sandbox escape a 403 rather than a 500.
    pub fn io(path: &str, e: io::Error) -> Self {
        match e.kind() {
            io::ErrorKind::NotFound => Self::NotFound(format!("\"{path}\" doesn't exist.")),
            io::ErrorKind::IsADirectory => Self::IsDirectory(format!("\"{path}\" is a folder.")),
            io::ErrorKind::NotADirectory => {
                Self::InvalidPath(format!("A folder in \"{path}\" is a file."))
            }
            io::ErrorKind::AlreadyExists => {
                Self::AlreadyExists(format!("\"{path}\" already exists."))
            }
            io::ErrorKind::DirectoryNotEmpty => Self::NotEmpty(format!(
                "\"{path}\" isn't empty; delete with recursive=true to remove its files."
            )),
            io::ErrorKind::PermissionDenied => {
                Self::Forbidden(format!("\"{path}\" can't be accessed: {e}."))
            }
            _ => Self::Io(e),
        }
    }
}

impl From<FileError> for ApiError {
    /// Status and code per variant; see the variant docs.
    fn from(e: FileError) -> Self {
        let (status, code) = match &e {
            FileError::InvalidPath(_) => (StatusCode::BAD_REQUEST, "invalid_path"),
            FileError::NotFound(_) => (StatusCode::NOT_FOUND, "not_found"),
            FileError::IsDirectory(_) => (StatusCode::BAD_REQUEST, "is_directory"),
            FileError::AlreadyExists(_) => (StatusCode::CONFLICT, "already_exists"),
            FileError::NotEmpty(_) => (StatusCode::CONFLICT, "not_empty"),
            FileError::PreconditionFailed(_) => {
                (StatusCode::PRECONDITION_FAILED, "precondition_failed")
            }
            FileError::PreconditionRequired(_) => {
                (StatusCode::PRECONDITION_REQUIRED, "precondition_required")
            }
            FileError::Forbidden(_) => (StatusCode::FORBIDDEN, "forbidden"),
            FileError::Io(_) => (StatusCode::INTERNAL_SERVER_ERROR, "internal"),
        };
        Self {
            status,
            code,
            message: e.to_string(),
            issues: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// I/O kinds map to the variants clients can act on.
    #[test]
    fn maps_io_kinds() {
        use io::ErrorKind as K;
        let cases = [
            (K::NotFound, 404, "not_found"),
            (K::IsADirectory, 400, "is_directory"),
            (K::NotADirectory, 400, "invalid_path"),
            (K::AlreadyExists, 409, "already_exists"),
            (K::DirectoryNotEmpty, 409, "not_empty"),
            (K::PermissionDenied, 403, "forbidden"),
            (K::Other, 500, "internal"),
        ];
        for (kind, status, code) in cases {
            let api = ApiError::from(FileError::io("a.yaml", io::Error::new(kind, "x")));
            assert_eq!((api.status.as_u16(), api.code), (status, code), "{kind:?}");
            assert!(api.issues.is_none());
        }
    }

    /// The remaining variants keep their message.
    #[test]
    fn maps_plain_variants() {
        let cases = [
            (
                FileError::PreconditionFailed("m".into()),
                412,
                "precondition_failed",
            ),
            (
                FileError::PreconditionRequired("m".into()),
                428,
                "precondition_required",
            ),
        ];
        for (e, status, code) in cases {
            let api = ApiError::from(e);
            assert_eq!(
                (api.status.as_u16(), api.code, api.message.as_str()),
                (status, code, "m")
            );
        }
        let io = FileError::Io(io::Error::other("disk"));
        assert_eq!(io.to_string(), "File system error: disk");
    }
}
