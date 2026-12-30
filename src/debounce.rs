//! Event mapping and debouncing/coalescing for filesystem watcher streams.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use notify::event::{EventKind, ModifyKind};
use serde::{Deserialize, Serialize};

/// High-level filesystem event kind exposed to Rust and optional JS/TSX consumers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "nsh", derive(nsh_core::element::PropEnum))]
#[serde(rename_all = "camelCase")]
pub enum WatchEventKind {
    /// A file or directory was created.
    Created,
    /// A file or directory's contents or metadata were modified.
    Modified,
    /// A file or directory was removed.
    Removed,
    /// A file or directory was renamed or moved.
    Renamed,
    /// Backend indicated events may have been dropped and the watched target should be rescanned.
    Rescan,
    /// Backend reported a non-fatal watch error (for example an unreadable subdirectory).
    Error,
    /// Any other mutating filesystem event.
    Other,
}

/// A debounced filesystem change event delivered to listeners.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "nsh", derive(nsh_core::element::JsObject))]
pub struct FileEvent {
    /// Kind of change observed.
    pub kind: WatchEventKind,
    /// Affected absolute paths (UTF-8; lossy display strings when `raw_paths` is populated).
    pub paths: Vec<String>,
    /// Exact native OS-encoded path bytes, populated when any path in `paths` is not valid UTF-8.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raw_paths: Option<Vec<Vec<u8>>>,
    /// Human-readable error description when `kind` is [`WatchEventKind::Error`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// Stable error code (for example `EACCES` or `ENOSPC`) when `kind` is [`WatchEventKind::Error`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_code: Option<String>,
    /// Unix epoch timestamp in milliseconds when the event was recorded.
    pub timestamp_ms: f64,
}

/// Encodes a [`Path`] into its exact native OS byte representation without lossy conversion.
pub fn encode_native_path_bytes(path: &Path) -> Vec<u8> {
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt;
        path.as_os_str().as_bytes().to_vec()
    }
    #[cfg(not(unix))]
    {
        path.as_os_str().as_encoded_bytes().to_vec()
    }
}

/// Maps a [`notify::EventKind`] to [`WatchEventKind`], returning `None` for non-mutating
/// access events so read-only opens/closes do not create noise.
pub fn map_notify_kind(kind: EventKind) -> Option<WatchEventKind> {
    match kind {
        EventKind::Access(_) => None,
        EventKind::Create(_) => Some(WatchEventKind::Created),
        EventKind::Modify(ModifyKind::Name(_)) => Some(WatchEventKind::Renamed),
        EventKind::Modify(_) => Some(WatchEventKind::Modified),
        EventKind::Remove(_) => Some(WatchEventKind::Removed),
        EventKind::Any | EventKind::Other => Some(WatchEventKind::Other),
    }
}

#[derive(Debug)]
struct PendingEntry {
    timestamp_ms: f64,
    error: Option<(String, String)>,
}

/// Coalesces repeated `(kind, paths)` notifications inside a configured debounce window.
#[derive(Debug)]
pub struct EventCoalescer {
    pending: BTreeMap<(WatchEventKind, Vec<PathBuf>), PendingEntry>,
    last_event_at: Option<Instant>,
    debounce: std::time::Duration,
}

impl EventCoalescer {
    /// Creates a new coalescer with explicit debounce duration.
    pub fn new(debounce: std::time::Duration) -> Self {
        Self {
            pending: BTreeMap::new(),
            last_event_at: None,
            debounce,
        }
    }

    /// Records a filtered event batch into the pending coalesced map using native OS paths as keys.
    pub fn push(&mut self, kind: WatchEventKind, paths: Vec<PathBuf>, now: Instant) {
        if paths.is_empty() {
            return;
        }
        let timestamp_ms = unix_timestamp_ms();
        if kind == WatchEventKind::Renamed && paths.len() > 1 {
            self.pending.insert(
                (kind, paths),
                PendingEntry {
                    timestamp_ms,
                    error: None,
                },
            );
        } else {
            for path in paths {
                self.pending.insert(
                    (kind, vec![path]),
                    PendingEntry {
                        timestamp_ms,
                        error: None,
                    },
                );
            }
        }
        self.last_event_at = Some(self.last_event_at.map_or(now, |prev| prev.max(now)));
    }

    /// Records a watcher error event associated with `paths` into the pending map.
    pub fn push_error(&mut self, paths: Vec<PathBuf>, message: String, code: String, now: Instant) {
        if paths.is_empty() {
            return;
        }
        let timestamp_ms = unix_timestamp_ms();
        self.pending.insert(
            (WatchEventKind::Error, paths),
            PendingEntry {
                timestamp_ms,
                error: Some((message, code)),
            },
        );
        self.last_event_at = Some(self.last_event_at.map_or(now, |prev| prev.max(now)));
    }

    /// Retracts any pending coalesced event matching `(kind, paths)` before flush.
    pub fn remove(&mut self, kind: WatchEventKind, paths: &[PathBuf]) {
        self.pending.remove(&(kind, paths.to_vec()));
    }

    /// Retracts any pending coalesced event of `kind` whose path list includes `path`
    /// (matching both single-path events and two-path `Renamed([from, to])` pairs).
    pub(crate) fn remove_for_path(&mut self, kind: WatchEventKind, path: &Path) {
        self.pending
            .retain(|(k, ps), _| *k != kind || !ps.iter().any(|p| p == path));
    }

    /// Returns `true` if there are queued events ready to flush.
    pub fn has_pending(&self) -> bool {
        !self.pending.is_empty()
    }

    /// Returns how long to wait until the current debounce window expires.
    pub fn time_until_flush(&self, now: Instant) -> Option<std::time::Duration> {
        let last = self.last_event_at?;
        if self.pending.is_empty() {
            return None;
        }
        Some(self.debounce.saturating_sub(now.saturating_duration_since(last)))
    }

    /// Returns `true` if the debounce window has elapsed since the most recent event.
    pub fn should_flush(&self, now: Instant) -> bool {
        self.time_until_flush(now)
            .is_some_and(|remaining| remaining.is_zero())
    }

    /// Drains all coalesced events into an ordered `Vec<FileEvent>`.
    pub fn flush(&mut self) -> Vec<FileEvent> {
        if self.pending.is_empty() {
            return Vec::new();
        }
        let entries = std::mem::take(&mut self.pending);
        self.last_event_at = None;
        entries
            .into_iter()
            .map(|((kind, native_paths), entry)| {
                let has_non_utf8 = native_paths.iter().any(|p| p.to_str().is_none());
                let paths = native_paths
                    .iter()
                    .map(|p| p.to_string_lossy().into_owned())
                    .collect();
                let raw_paths =
                    has_non_utf8.then(|| native_paths.iter().map(|p| encode_native_path_bytes(p)).collect());
                let (error, error_code) = match entry.error {
                    Some((message, code)) => (Some(message), Some(code)),
                    None => (None, None),
                };
                FileEvent {
                    kind,
                    paths,
                    raw_paths,
                    error,
                    error_code,
                    timestamp_ms: entry.timestamp_ms,
                }
            })
            .collect()
    }
}

fn unix_timestamp_ms() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64() * 1000.0)
        .unwrap_or(0.0)
}
