//! Error types for `libfswatch` with stable machine-readable error codes.

use std::fmt;
use std::io::ErrorKind;

/// Stable error code for capability or access denials.
pub const ERR_ACCESS_DENIED: &str = "ERR_ACCESS_DENIED";

/// Error returned by filesystem watching operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WatcherError {
    /// Capability check or symlink boundary rejected the watched path.
    AccessDenied {
        /// Human-readable reason.
        message: String,
        /// Requested path string.
        path: String,
    },
    /// Target path does not exist.
    NotFound {
        /// Human-readable reason.
        message: String,
        /// Requested path string.
        path: String,
    },
    /// Invalid watch path, glob pattern, or option value.
    InvalidInput(String),
    /// The watcher instance has already been closed.
    Closed,
    /// Underlying filesystem or OS watcher error.
    Io {
        /// Human-readable message.
        message: String,
        /// Node-compatible error code (`EACCES`, `ENOENT`, `EIO`, ...).
        code: &'static str,
    },
}

impl WatcherError {
    /// Returns the stable error code associated with this error.
    pub fn code(&self) -> &'static str {
        match self {
            Self::AccessDenied { .. } => ERR_ACCESS_DENIED,
            Self::NotFound { .. } => "ENOENT",
            Self::InvalidInput(_) => "EINVAL",
            Self::Closed => "ERR_WATCHER_CLOSED",
            Self::Io { code, .. } => code,
        }
    }
}

impl fmt::Display for WatcherError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AccessDenied { message, .. }
            | Self::NotFound { message, .. }
            | Self::InvalidInput(message)
            | Self::Io { message, .. } => f.write_str(message),
            Self::Closed => f.write_str("file watcher has been closed"),
        }
    }
}

impl std::error::Error for WatcherError {}

/// Maps a [`std::io::Error`] to a stable POSIX / Node-compatible error code string.
pub fn io_error_code(error: &std::io::Error) -> &'static str {
    match error.kind() {
        ErrorKind::NotFound => "ENOENT",
        ErrorKind::PermissionDenied => "EACCES",
        ErrorKind::AlreadyExists => "EEXIST",
        ErrorKind::InvalidInput => "EINVAL",
        ErrorKind::NotADirectory => "ENOTDIR",
        ErrorKind::IsADirectory => "EISDIR",
        ErrorKind::DirectoryNotEmpty => "ENOTEMPTY",
        ErrorKind::StorageFull => "ENOSPC",
        ErrorKind::ReadOnlyFilesystem => "EROFS",
        ErrorKind::TooManyLinks => "EMLINK",
        ErrorKind::BrokenPipe => "EPIPE",
        ErrorKind::TimedOut => "ETIMEDOUT",
        ErrorKind::Interrupted => "EINTR",
        ErrorKind::WouldBlock => "EAGAIN",
        ErrorKind::ResourceBusy => "EBUSY",
        ErrorKind::CrossesDevices => "EXDEV",
        ErrorKind::FileTooLarge => "EFBIG",
        ErrorKind::InvalidFilename => "ENAMETOOLONG",
        ErrorKind::Unsupported => "ENOTSUP",
        _ => "EIO",
    }
}

impl From<std::io::Error> for WatcherError {
    fn from(error: std::io::Error) -> Self {
        let code = io_error_code(&error);
        Self::Io {
            message: error.to_string(),
            code,
        }
    }
}

impl From<notify::Error> for WatcherError {
    fn from(error: notify::Error) -> Self {
        match error.kind {
            notify::ErrorKind::PathNotFound => Self::NotFound {
                message: error.to_string(),
                path: error
                    .paths
                    .first()
                    .map(|p| p.to_string_lossy().into_owned())
                    .unwrap_or_default(),
            },
            notify::ErrorKind::Io(io_err) => Self::from(io_err),
            notify::ErrorKind::InvalidConfig(_) => Self::InvalidInput(error.to_string()),
            notify::ErrorKind::MaxFilesWatch => Self::Io {
                message: error.to_string(),
                code: "ENOSPC",
            },
            _ => Self::Io {
                message: error.to_string(),
                code: "EIO",
            },
        }
    }
}

#[cfg(feature = "nsh")]
impl From<WatcherError> for nsh_core::element::JsError {
    fn from(error: WatcherError) -> Self {
        use nsh_core::element::JsError;

        match error {
            WatcherError::AccessDenied { message, path } => JsError::access_denied(message, "fs", path),
            WatcherError::NotFound { message, path } => {
                JsError::Error(message).with_code("ENOENT").with("path", path)
            },
            WatcherError::InvalidInput(message) => JsError::Type(message).with_code("EINVAL"),
            WatcherError::Closed => {
                JsError::Error("file watcher has been closed".to_owned()).with_code("ERR_WATCHER_CLOSED")
            },
            WatcherError::Io { message, code } => JsError::Error(message).with_code(code),
        }
    }
}
